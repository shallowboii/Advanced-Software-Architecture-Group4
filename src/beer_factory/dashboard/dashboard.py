"""Beer factory control panel (Tkinter): machines, scheduler, Redis, heartbeats.

    python dashboard/dashboard.py

Needs only Python (with Tkinter) and kubectl pointed at the cluster. Refreshes
every 3 seconds.

Machine table, one row per Pod:
- Pod:        Kubernetes state (Ready, ImagePullBackOff, Init: wait-for-topics...)
- Joined:     the machine publishes on "heartbeat": it has joined Kafka and can
              get work (machines publish on "register" until then)
- Work:       from the scheduler log: Working / Starting / Idle / last failure,
              or the recovery step (quarantined, FLUSH sent, STOP sent), or
              Quarantined / Stopped (Redis), or why it has not joined yet
- Heartbeat:  when we last heard it on MQTT ourselves (own listener, works
              without a scheduler)
- Sched. saw: when the scheduler last recorded its heartbeat in Redis. If this
              falls behind "Heartbeat", no scheduler is listening.

Simulate (on the selected Pod): operator STOP / resume through the scheduler's
MQTT "control" topic, and "Freeze heartbeats", which pauses the container for
40 s so the scheduler quarantines it and FLUSHes it when it is back.

Tabs on the right: scheduler log (with filter; "recovery" shows quarantine,
FLUSH, STOP and RESTARTED lines), heartbeat/register/accept traffic together
with the scheduler's recovery steps, Redis keys and log, the selected machine's
log, Kubernetes events.
"""
import calendar
import concurrent.futures
import json
import os
import queue
import re
import secrets
import shutil
import socket
import struct
import subprocess
import threading
import time
import tkinter as tk
from tkinter import messagebox, ttk

NAMESPACE = "beer-factory"
MACHINES = "app.kubernetes.io/component=machine"
TYPES = ["mashing", "lautering", "boiling", "whirlpooling",
         "fermentation-maturation", "filtering"]
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # src/beer_factory
DEPLOY_DIR = os.path.join(PROJECT_DIR, "deploy")
MQTT_LOCAL_PORT = 18830  # our own port-forward to RabbitMQ's MQTT port
SILENT_S = 30            # the schedulers' silence limit
FREEZE_S = 40            # > SILENT_S (quarantine), < Kafka's 45 s session and MQTT's 90 s keep-alive
MINIKUBE_PROFILE = os.environ.get("MINIKUBE_PROFILE", "beer-factory")
POLL_S = 3
LOG_LINES = 500          # lines shown in each log tab
REDIS_HASHES = ["brewery:done_count", "brewery:last_started", "brewery:last_error"]
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)  # no console pop-ups on Windows


def kubectl(*args, stdin=None, timeout=30):
    """Run kubectl in the factory namespace. Returns (ok, output)."""
    try:
        r = subprocess.run(["kubectl", "-n", NAMESPACE, *args], input=stdin,
                           capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=timeout, creationflags=NO_WINDOW)
    except (OSError, subprocess.TimeoutExpired) as error:
        return False, str(error)
    return r.returncode == 0, (r.stdout if r.returncode == 0 else r.stderr).strip()


def kubectl_out(*args, **kw):
    ok, out = kubectl(*args, **kw)
    return out if ok else ""


def publish_control(command):
    """Publish an operator command such as "stop BOILING-0" on the MQTT "control"
    topic (QoS 1) through the listener's port-forward. The scheduler logs the result."""
    with socket.create_connection(("127.0.0.1", MQTT_LOCAL_PORT), timeout=5) as sock:
        client_id = "dashboard-control-" + secrets.token_hex(4)
        sock.sendall(mqtt_packet(0x10, b"\x00\x04MQTT\x04\xc2\x00\x00"
                                 + mqtt_string(client_id) + mqtt_string("admin")
                                 + mqtt_string("admin123")))
        connack = read_exact(sock, 4)
        if connack[0] != 0x20 or connack[3] != 0:
            raise ConnectionError(f"RabbitMQ refused the connection ({connack[3]})")
        # PUBLISH, QoS 1, packet id 1; then wait for its PUBACK
        sock.sendall(mqtt_packet(0x32, mqtt_string("control") + b"\x00\x01" + command.encode()))
        if read_exact(sock, 4)[0] != 0x40:
            raise ConnectionError("no PUBACK")
        sock.sendall(b"\xe0\x00")  # DISCONNECT
    return f'sent "{command}"; see the event list for the scheduler\'s answer'


def pause_pod(pod, pause):
    """Freeze (or thaw) the machine's container inside minikube: the process stops,
    so it sends no heartbeats, as if it hung. Nothing in the cluster is changed."""
    ok, container = kubectl("get", "pod", pod, "-o",
                            "jsonpath={.status.containerStatuses[0].containerID}")
    if not ok or "://" not in container:
        return f"no container for {pod}: {container}"
    runtime, cid = container.split("://", 1)
    if runtime == "docker":
        command = ["docker", "pause" if pause else "unpause", cid]
    elif runtime == "containerd":
        command = ["sudo", "ctr", "-n", "k8s.io", "task", "pause" if pause else "resume", cid]
    else:
        return f"pausing is not supported for the {runtime} runtime"
    try:
        r = subprocess.run(["minikube", "-p", MINIKUBE_PROFILE, "ssh", "--", *command],
                           capture_output=True, text=True, timeout=60, creationflags=NO_WINDOW)
    except (OSError, subprocess.TimeoutExpired) as error:
        return f"failed: {error}"
    return "done" if r.returncode == 0 else f"failed: {(r.stderr or r.stdout).strip()}"


def machine_name(pod):
    """Pod "fermentation-maturation-3" -> scheduler name "FERMENTATION_MATURATION-3"."""
    machine_type, _, index = pod.rpartition("-")
    return machine_type.replace("-", "_").upper() + "-" + index


# ---- MQTT: listen to heartbeats, registers and accepts ourselves -------------

def mqtt_packet(header, body):
    length, size = b"", len(body)
    while True:
        byte, size = size % 128, size // 128
        length += bytes([byte | (128 if size else 0)])
        if not size:
            return bytes([header]) + length + body


def mqtt_string(text):
    return struct.pack("!H", len(text)) + text.encode()


def read_exact(sock, count):
    data = b""
    while len(data) < count:
        chunk = sock.recv(count - len(data))
        if not chunk:
            raise ConnectionError("closed")
        data += chunk
    return data


class HeartbeatListener:
    """Subscribes to "heartbeat", "register" and "accept/#" through a kubectl
    port-forward. A machine registers until it has joined Kafka, then heartbeats."""

    def __init__(self):
        self.heard = {}          # BOILING-1 -> when we last heard it (either topic)
        self.topic = {}          # BOILING-1 -> "register" or "heartbeat", the last one
        self.accepted = set()    # accepted since it last started registering
        self.counts = {"heartbeat": 0, "register": 0, "accept": 0}
        self.events = queue.Queue()
        self.state = "connecting..."
        self.show_all = False
        self.forward = None

    def event(self, text):
        self.events.put(time.strftime("%H:%M:%S ") + text)

    def run(self):
        while True:
            try:
                if self.forward is None or self.forward.poll() is not None:
                    self.forward = subprocess.Popen(
                        ["kubectl", "-n", NAMESPACE, "port-forward", "service/rabbitmq",
                         f"{MQTT_LOCAL_PORT}:1883"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                        creationflags=NO_WINDOW)
                    time.sleep(3)
                with socket.create_connection(("127.0.0.1", MQTT_LOCAL_PORT), timeout=5) as sock:
                    self.listen(sock)
            except Exception as error:
                self.state = f"not connected ({error}); retrying"
                time.sleep(3)

    def listen(self, sock):
        client_id = "dashboard-" + secrets.token_hex(4)
        # CONNECT: MQTT 3.1.1, clean session, user + password, no keep-alive
        sock.sendall(mqtt_packet(0x10, b"\x00\x04MQTT\x04\xc2\x00\x00"
                                 + mqtt_string(client_id) + mqtt_string("admin")
                                 + mqtt_string("admin123")))
        # SUBSCRIBE (packet id 1) to "heartbeat", "register" and "accept/#", all QoS 0
        sock.sendall(mqtt_packet(0x82, b"\x00\x01"
                                 + mqtt_string("heartbeat") + b"\x00"
                                 + mqtt_string("register") + b"\x00"
                                 + mqtt_string("accept/#") + b"\x00"))
        sock.settimeout(None)
        self.state = "connected"
        self.event("listener connected to RabbitMQ")
        while True:
            header = read_exact(sock, 1)[0]
            size, shift = 0, 0
            while True:
                byte = read_exact(sock, 1)[0]
                size += (byte & 127) << shift
                shift += 7
                if byte < 128:
                    break
            body = read_exact(sock, size)
            if header >> 4 != 3:  # only PUBLISH matters
                continue
            topic_end = 2 + struct.unpack("!H", body[:2])[0]
            topic = body[2:topic_end].decode(errors="replace")
            payload = body[topic_end + (2 if header & 6 else 0):]
            name = payload[4:36].rstrip(b"\0").decode(errors="replace")
            if topic == "heartbeat":
                self.on_heartbeat(name)
            elif topic == "register":
                self.on_register(name)
            elif topic.startswith("accept/"):
                self.on_accept(topic[len("accept/"):])

    def on_heartbeat(self, name):
        now = time.time()
        last = self.heard.get(name)
        self.heard[name] = now
        self.counts["heartbeat"] += 1
        if self.topic.get(name) != "heartbeat":
            self.event(f"{name} joined (heartbeats now)")
        self.topic[name] = "heartbeat"
        if last is None:
            self.event(f"first heartbeat from {name}")
        elif now - last > SILENT_S:
            self.event(f"{name} is back after {int(now - last)} s of silence")
        elif self.show_all:
            self.event(f"heartbeat  {name}")

    def on_register(self, name):
        self.heard[name] = time.time()
        self.counts["register"] += 1
        previous = self.topic.get(name)
        self.topic[name] = "register"
        if previous == "heartbeat":
            self.accepted.discard(name)
            self.event(f"{name} registers again: it restarted")
        elif previous is None:
            self.event(f"{name} registers")
        elif self.show_all:
            self.event(f"register  {name}")

    def on_accept(self, name):
        self.counts["accept"] += 1
        if name not in self.accepted:
            self.accepted.add(name)
            self.event(f"scheduler accepted {name} (first accept seen)")
        elif self.show_all:
            self.event(f"accept  ->  {name}")


# ---- reading the cluster -------------------------------------------------------

LOG_HOUR = re.compile(r"^h\s*(\d+): ")
LOG_MACHINE = re.compile(r"^h\s*\d+: (\w+)\s+machine (\d+) (START sent|running|done)"
                         r"(?: \(batch (\d+)\))?")
LOG_ERROR = re.compile(r"^h\s*\d+: ERROR (\w+) machine (\d+) \(batch (\d+)\): (\S+)")
# Recovery lines (HeartbeatMonitor, PendingMachineCommand) -> Work column text;
# None = recovered. They name machines by ID: BOILING-1.
RECOVERY = [
    (re.compile(r"^heartbeat: (\S+) missed \d+ heartbeats; quarantined"), "Quarantined, FLUSH when back"),
    (re.compile(r"^heartbeat: restored pending FLUSH for (\S+) from Redis"), "Quarantined, FLUSH when back"),
    (re.compile(r"^heartbeat: (\S+) is back; FLUSH required"), "Back, FLUSH required"),
    (re.compile(r"^control: (\S+) FLUSH sent"), "FLUSH sent, waiting for IDLE"),
    (re.compile(r"^control: (\S+) STOP sent"), "STOP sent, waiting for STOP_ACK"),
    (re.compile(r"^control: (\S+) (?:FLUSH|STOP) failed"), "Command not delivered, retrying"),
    (re.compile(r"^heartbeat: (\S+) FLUSH complete; available"), None),
    (re.compile(r"^control: (\S+) STOP_ACK received; stopped"), None),
    (re.compile(r"^operator: resume (\S+) -> ENABLED"), None),
]
# Operator answers go to the event list only.
OPERATOR = re.compile(r"^operator: ")
RECOVERY_FILTER = "quarantined|FLUSH|STOP|control:|operator:|RESTARTED"


def split_timestamps(log):
    """kubectl logs --timestamps -> [(UTC "YYYY-MM-DDTHH:MM:SS", line)]."""
    result = []
    for raw in log.splitlines():
        stamp, _, line = raw.partition(" ")
        result.append((stamp[:19], line))
    return result


def read_scheduler_log(lines):
    """Per machine ("boiling", 0) -> (state, batch), plus run summary and the
    recovery state per machine ("BOILING-1" -> text). The log numbers machines
    from 1 (machine ID + 1, with MACHINE_ID_BASE 0)."""
    work = {}
    summary = {"hour": 0, "finished": 0, "failed": 0, "over": False, "recovery": {}}
    for _stamp, line in lines:
        for pattern, text in RECOVERY:
            if m := pattern.match(line):
                summary["recovery"][m.group(1)] = text
        if m := LOG_HOUR.match(line):
            summary["hour"] = int(m.group(1))
        if m := LOG_MACHINE.match(line):
            step, machine, what, batch = m.groups()
            state = {"START sent": "Starting", "running": "Working", "done": "Idle"}[what]
            work[(step, int(machine) - 1)] = (state, batch)
        elif m := LOG_ERROR.match(line):
            step, machine, batch, code = m.groups()
            work[(step, int(machine) - 1)] = (f"Idle (batch {batch} failed: {code})", None)
            summary["failed"] += 1
        elif re.search(r"batch \d+ is finished", line):
            summary["finished"] += 1
        elif line.startswith(("Actual:", "Planned makespan:")):
            summary["over"] = True
    return work, summary


def read_redis():
    """One kubectl exec for all keys: {"key": {field: value}} + plain values."""
    script = "; ".join(
        [f'echo "== {k}"; redis-cli hgetall {k}' for k in REDIS_HASHES + ["brewery:heartbeat"]]
        + ['echo "== brewery:last_done_type"; redis-cli get brewery:last_done_type',
           'echo "== brewery:batch_tank"; redis-cli hlen brewery:batch_tank',
           'echo "== brewery:stale_machines"; redis-cli smembers brewery:stale_machines',
           'echo "== brewery:stopped_machines"; redis-cli smembers brewery:stopped_machines'])
    out = kubectl_out("exec", "redis-0", "--", "sh", "-c", script)
    result, key, lines = {}, None, []
    for line in out.splitlines() + ["== end"]:
        if line.startswith("== "):
            if key is not None:
                result[key] = lines
            key, lines = line[3:], []
        elif line.strip():
            lines.append(line)
    hashes = {k: dict(zip(v[::2], v[1::2])) for k, v in result.items()
              if k in REDIS_HASHES or k == "brewery:heartbeat"}
    hashes["brewery:last_done_type"] = (result.get("brewery:last_done_type") or ["-"])[0]
    hashes["brewery:batch_tank"] = (result.get("brewery:batch_tank") or ["0"])[0]
    # Quarantined after missed heartbeats (FLUSH pending) / stopped by an operator
    hashes["stale"] = set(result.get("brewery:stale_machines") or [])
    hashes["stopped"] = set(result.get("brewery:stopped_machines") or [])
    return hashes


def pod_status(pod):
    if pod["metadata"].get("deletionTimestamp"):
        return "Stopping"
    container = (pod["status"].get("containerStatuses") or [{}])[0]
    if container.get("ready"):
        return "Ready"
    for init in pod["status"].get("initContainerStatuses") or []:
        state = init.get("state") or {}
        if "running" in state:
            return f"Init: {init['name']}"
        reason = (state.get("waiting") or {}).get("reason", "")
        if reason and reason != "PodInitializing":
            return f"Init: {reason}"
    reason = ((container.get("state") or {}).get("waiting") or {}).get("reason")
    if reason:
        return reason
    phase = pod["status"].get("phase", "?")
    return "Starting" if phase == "Running" else phase


def take_snapshot(selected_pod, tab):
    """Everything the window shows, read in parallel (kubectl is slow)."""
    jobs = {
        "pods": lambda: kubectl_out("get", "pods", "-l", MACHINES, "-o", "json"),
        "sets": lambda: kubectl_out("get", "statefulsets", "-l", MACHINES, "-o", "json"),
        "backend": lambda: kubectl_out("get", "pod", "backend", "-o", "json"),
        "log": lambda: kubectl_out("logs", "pod/backend", "-c", "backend", "--timestamps",
                                   timeout=20),
        "redis": read_redis,
    }
    if tab == "Redis":
        jobs["redis_log"] = lambda: kubectl_out("logs", "redis-0", "--tail=100")
    if tab == "Machine log" and selected_pod:
        jobs["pod_log"] = lambda: kubectl_out("logs", f"pod/{selected_pod}", "--tail=300")
    if tab == "Kubernetes events":
        jobs["events"] = lambda: kubectl_out("get", "events", "--sort-by=.lastTimestamp")
    with concurrent.futures.ThreadPoolExecutor(len(jobs)) as pool:
        futures = {name: pool.submit(job) for name, job in jobs.items()}
        snap = {name: f.result() for name, f in futures.items()}
    snap["pods"] = json.loads(snap["pods"] or '{"items": []}')["items"]
    snap["sets"] = {s["metadata"]["name"]: s for s in
                    json.loads(snap["sets"] or '{"items": []}')["items"]}
    snap["backend"] = json.loads(snap["backend"]) if snap["backend"] else None
    snap["log"] = split_timestamps(snap["log"])
    snap["selected_pod"] = selected_pod
    return snap


# ---- the buttons -------------------------------------------------------------

def scale(machine_type, change):
    replicas = int(kubectl_out("get", "statefulset", machine_type,
                               "-o", "jsonpath={.spec.replicas}") or 0)
    replicas = min(64, max(0, replicas + change))
    return kubectl("scale", f"statefulset/{machine_type}", f"--replicas={replicas}")[1]


def new_run():
    """Recreate only the backend Pod, so added or removed instances stay."""
    kubectl("delete", "pod", "backend", "--ignore-not-found")
    ok, manifests = kubectl("kustomize", DEPLOY_DIR)
    if not ok:
        return manifests
    for doc in manifests.split("\n---\n"):
        if re.search(r"^kind: Pod$", doc, re.M) and re.search(r"^  name: backend$", doc, re.M):
            return kubectl("apply", "-f", "-", stdin=doc)[1]
    return "backend Pod not found in the manifests"


def load_images():
    sh = shutil.which("sh")
    if sh is None:
        return "no 'sh' on PATH; run: sh deploy/scripts/images.sh load-minikube"
    r = subprocess.run([sh, "deploy/scripts/images.sh", "load-minikube"], cwd=PROJECT_DIR,
                       capture_output=True, text=True, creationflags=NO_WINDOW)
    return "images loaded" if r.returncode == 0 else r.stderr.strip()[-300:]


def shut_down():
    kubectl("delete", "pod", "backend", "--ignore-not-found", "--wait=false")
    return kubectl("scale", "statefulset", "-l", MACHINES, "--replicas=0")[1]


# ---- the window --------------------------------------------------------------

def ago(when, now):
    return "never" if when is None else f"{int(now - when)} s ago"


class Dashboard:
    COLUMNS = [("id", "ID", 40), ("pod", "Pod", 150), ("restarts", "Restarts", 65),
               ("joined", "Joined", 60), ("work", "Work", 210),
               ("heartbeat", "Heartbeat", 85), ("saw", "Sched. saw", 85)]

    def __init__(self, root):
        self.root = root
        self.snapshots = queue.Queue()
        self.messages = queue.Queue()
        self.selected_pod = None
        self.tab = "Scheduler log"
        self.last_counts = (time.time(), {"heartbeat": 0, "register": 0, "accept": 0})
        self.silent_reported = set()
        self.scheduler_log = []   # [(UTC time, line)]
        self.recovery_seen = (None, 0)  # (first log line, lines already reported)
        self.frozen = {}  # Pod -> when the dashboard unfreezes it

        self.listener = HeartbeatListener()
        threading.Thread(target=self.listener.run, daemon=True).start()

        root.title("Beer factory")
        root.geometry("1500x850")
        self.build_top()
        self.build_body()
        self.status = tk.StringVar(value="Reading the cluster...")
        ttk.Label(root, textvariable=self.status, anchor="w", relief="sunken"
                  ).pack(side="bottom", fill="x")

        threading.Thread(target=self.poll_forever, daemon=True).start()
        self.root.after(200, self.drain)

    # -- layout --
    def build_top(self):
        top = ttk.Frame(self.root, padding=6)
        top.pack(side="top", fill="x")
        self.summary = tk.StringVar(value="Scheduler: ?")
        self.mqtt = tk.StringVar(value="MQTT: connecting...")
        ttk.Label(top, textvariable=self.summary, font=("Segoe UI", 11, "bold")).pack(anchor="w")
        ttk.Label(top, textvariable=self.mqtt).pack(anchor="w")
        buttons = ttk.Frame(top)
        buttons.pack(anchor="w", pady=(4, 0))
        for label, fn in [("Start everything (kubectl apply)",
                           lambda: kubectl("apply", "-k", DEPLOY_DIR, timeout=120)[1]),
                          ("New run (restart scheduler)", new_run),
                          ("Load images into minikube", load_images)]:
            ttk.Button(buttons, text=label,
                       command=lambda l=label, f=fn: self.do(l, f)).pack(side="left", padx=2)
        tk.Button(buttons, text="SHUT DOWN EVERYTHING", bg="#c00", fg="white",
                  font=("Segoe UI", 9, "bold"), command=self.shut_down
                  ).pack(side="left", padx=12)

    def build_body(self):
        panes = ttk.PanedWindow(self.root, orient="horizontal")
        panes.pack(fill="both", expand=True, padx=6)

        left = ttk.Frame(panes)
        panes.add(left, weight=3)
        actions = ttk.Frame(left)
        actions.pack(fill="x", pady=(0, 4))
        ttk.Button(actions, text="+ Add instance", command=lambda: self.scale(1)).pack(side="left")
        ttk.Button(actions, text="- Remove last instance",
                   command=lambda: self.scale(-1)).pack(side="left", padx=4)
        ttk.Button(actions, text="Restart selected Pod", command=self.restart).pack(side="left")
        ttk.Label(actions, text="  (select a machine type or Pod first)").pack(side="left")
        # Simulate the recovery paths on the selected Pod.
        tests = ttk.Frame(left)
        tests.pack(fill="x", pady=(0, 4))
        ttk.Label(tests, text="Simulate:").pack(side="left")
        ttk.Button(tests, text="Operator STOP", command=lambda: self.control("stop")
                   ).pack(side="left", padx=2)
        ttk.Button(tests, text="Operator resume", command=lambda: self.control("resume")
                   ).pack(side="left", padx=2)
        ttk.Button(tests, text=f"Freeze heartbeats {FREEZE_S} s", command=self.freeze
                   ).pack(side="left", padx=2)

        self.tree = ttk.Treeview(left, columns=[c[0] for c in self.COLUMNS])
        self.tree.heading("#0", text="Machine")
        self.tree.column("#0", width=210)
        for key, title, width in self.COLUMNS:
            self.tree.heading(key, text=title)
            self.tree.column(key, width=width, stretch=key == "work")
        self.tree.tag_configure("type", font=("Segoe UI", 9, "bold"))
        self.tree.tag_configure("working", background="#d9f7d9")
        self.tree.tag_configure("idle", foreground="#555")
        self.tree.tag_configure("waiting", background="#fff1cc")
        self.tree.tag_configure("bad", background="#ffd6d6")
        scroll = ttk.Scrollbar(left, command=self.tree.yview)
        self.tree.configure(yscrollcommand=scroll.set)
        scroll.pack(side="right", fill="y")
        self.tree.pack(fill="both", expand=True)
        self.tree.bind("<<TreeviewSelect>>", self.on_select)
        for machine_type in TYPES:
            self.tree.insert("", "end", iid=machine_type, text=machine_type, open=True,
                             tags=("type",))

        right = ttk.Notebook(panes)
        panes.add(right, weight=2)
        self.notebook = right
        right.bind("<<NotebookTabChanged>>",
                   lambda e: setattr(self, "tab", right.tab(right.select(), "text")))

        sched = ttk.Frame(right)
        right.add(sched, text="Scheduler log")
        bar = ttk.Frame(sched)
        bar.pack(fill="x")
        ttk.Label(bar, text="Filter:").pack(side="left")
        self.filter = tk.StringVar()
        self.filter.trace_add("write", lambda *a: self.show_scheduler_log())
        ttk.Entry(bar, textvariable=self.filter, width=30).pack(side="left", padx=4)
        for word, words in (("ERROR", "ERROR"), ("heartbeat", "heartbeat"),
                            ("recovery", RECOVERY_FILTER), ("finished", "finished")):
            ttk.Button(bar, text=word, width=9,
                       command=lambda w=words: self.filter.set(w)).pack(side="left")
        ttk.Button(bar, text="clear", width=6,
                   command=lambda: self.filter.set("")).pack(side="left")
        self.sched_text = self.text_box(sched)

        beats = ttk.Frame(right)
        right.add(beats, text="Heartbeats")
        bar = ttk.Frame(beats)
        bar.pack(fill="x")
        self.show_all = tk.BooleanVar(value=False)
        ttk.Checkbutton(bar, text="show every heartbeat, register and accept", variable=self.show_all,
                        command=lambda: setattr(self.listener, "show_all",
                                                self.show_all.get())).pack(side="left")
        self.beat_text = self.text_box(beats)

        redis = ttk.Frame(right)
        right.add(redis, text="Redis")
        self.redis_text = self.text_box(redis)

        pod = ttk.Frame(right)
        right.add(pod, text="Machine log")
        self.pod_title = tk.StringVar(value="Select a Pod in the table.")
        ttk.Label(pod, textvariable=self.pod_title).pack(anchor="w")
        self.pod_text = self.text_box(pod)

        events = ttk.Frame(right)
        right.add(events, text="Kubernetes events")
        self.events_text = self.text_box(events)

    def text_box(self, parent):
        frame = ttk.Frame(parent)
        frame.pack(fill="both", expand=True)
        text = tk.Text(frame, wrap="none", font=("Consolas", 9), bg="#111", fg="#ddd",
                       insertbackground="#ddd")
        scroll = ttk.Scrollbar(frame, command=text.yview)
        text.configure(yscrollcommand=scroll.set, state="disabled")
        scroll.pack(side="right", fill="y")
        text.pack(fill="both", expand=True)
        text.tag_configure("error", foreground="#ff7070")
        return text

    # -- text helpers --
    @staticmethod
    def set_text(widget, content):
        if widget.get("1.0", "end-1c") == content:
            return
        at_bottom = widget.yview()[1] >= 0.999
        widget.configure(state="normal")
        widget.delete("1.0", "end")
        widget.insert("1.0", content)
        for i, line in enumerate(content.splitlines(), start=1):
            if "ERROR" in line or "silent" in line or "failed" in line.lower():
                widget.tag_add("error", f"{i}.0", f"{i}.end")
        widget.configure(state="disabled")
        if at_bottom:
            widget.see("end")

    @staticmethod
    def append_text(widget, line):
        at_bottom = widget.yview()[1] >= 0.999
        widget.configure(state="normal")
        bad = any(word in line for word in ("silent", "quarantined", "RESTARTED", "failed"))
        widget.insert("end", line + "\n", ("error",) if bad else ())
        if int(widget.index("end-1c").split(".")[0]) > 3000:
            widget.delete("1.0", "1000.0")
        widget.configure(state="disabled")
        if at_bottom:
            widget.see("end")

    def show_scheduler_log(self):
        words = self.filter.get().strip()
        # Show the real (UTC) time next to the simulated hour.
        lines = [f"{stamp[11:19]}  {line}" for stamp, line in self.scheduler_log]
        if words:  # "a|b" shows lines containing a or b
            options = [w for w in words.lower().split("|") if w]
            lines = [l for l in lines if any(w in l.lower() for w in options)]
        self.set_text(self.sched_text, "\n".join(lines[-LOG_LINES:]) or "(no log)")

    # -- background work --
    def poll_forever(self):
        while True:
            try:
                self.snapshots.put(take_snapshot(self.selected_pod, self.tab))
            except Exception as error:
                self.messages.put(f"refresh failed: {error}")
            time.sleep(POLL_S)

    def do(self, label, fn):
        self.status.set(f"{label}...")

        def work():
            try:
                result = fn()
            except Exception as error:
                result = f"failed: {error}"
            self.messages.put(f"{label}: {result or 'done'}")
        threading.Thread(target=work, daemon=True).start()

    def drain(self):
        while not self.messages.empty():
            self.status.set(self.messages.get())
        while not self.listener.events.empty():
            self.append_text(self.beat_text, self.listener.events.get())
        snap = None
        while not self.snapshots.empty():
            snap = self.snapshots.get()
        if snap is not None:
            self.show(snap)
        self.root.after(200, self.drain)

    # -- showing a snapshot --
    def show(self, snap):
        now = time.time()
        self.report_recovery(snap["log"])
        self.scheduler_log = snap["log"]
        work, summary = read_scheduler_log(snap["log"])
        self.show_summary(snap, summary, now)
        backend = snap["backend"]
        scheduler_up = backend is not None and backend["status"].get("phase") == "Running"
        self.show_machines(snap, work if scheduler_up else {},
                           summary["recovery"] if scheduler_up else {}, now, scheduler_up)
        self.show_scheduler_log()
        self.show_redis(snap, now)
        if "pod_log" in snap and snap["selected_pod"] == self.selected_pod:
            self.set_text(self.pod_text, snap["pod_log"] or "(no log)")
        if "events" in snap:
            self.set_text(self.events_text, "\n".join(snap["events"].splitlines()[-200:]))
        self.report_silence(now)
        if self.status.get() == "Reading the cluster...":
            self.status.set("Ready.")

    def show_summary(self, snap, summary, now):
        backend = snap["backend"]
        if backend is None:
            state = "not running"
        else:
            container = (backend["status"].get("containerStatuses") or [{}])[0]
            state = pod_status(backend)
            if container.get("restartCount"):
                state += f", {container['restartCount']} restarts"
        run = "run over" if summary["over"] else f"sim hour {summary['hour']}"
        self.summary.set(f"Scheduler (backend Pod): {state}   |   {run}   |   "
                         f"batches finished: {summary['finished']}   failed: {summary['failed']}")
        then, counts = self.last_counts
        rate = {k: (v - counts[k]) / max(now - then, 0.1)
                for k, v in self.listener.counts.items()}
        self.last_counts = (now, dict(self.listener.counts))
        self.mqtt.set(f"MQTT listener: {self.listener.state}   |   heartbeats {rate['heartbeat']:.1f}/s"
                      f"   registers {rate['register']:.1f}/s   accepts {rate['accept']:.1f}/s")

    def show_machines(self, snap, work, recovery, now, scheduler_up):
        saw = {name: int(t) for name, t in snap["redis"].get("brewery:heartbeat", {}).items()
               if t.isdigit()}
        seen = set()
        for machine_type in TYPES:
            pods = sorted((p for p in snap["pods"]
                           if p["metadata"]["labels"].get("app.kubernetes.io/name") == machine_type),
                          key=lambda p: int(p["metadata"]["name"].rsplit("-", 1)[1]))
            step = machine_type.replace("-", "_")
            busy = 0
            for index, pod in enumerate(pods):
                name = pod["metadata"]["name"]
                machine_id = int(name.rsplit("-", 1)[1])
                heartbeat_name = step.upper() + "-" + str(machine_id)
                status = pod_status(pod)
                restarts = (pod["status"].get("containerStatuses") or [{}])[0].get("restartCount", 0)
                state, batch = work.get((step, machine_id), (None, None))
                heard = self.listener.heard.get(heartbeat_name)
                topic = self.listener.topic.get(heartbeat_name)
                silent = heard is None or now - heard > SILENT_S
                # Machines register until they have joined Kafka, then heartbeat.
                joined = topic == "heartbeat" and not silent
                problem = True
                if name in self.frozen:
                    text = f"Frozen by the dashboard ({int(self.frozen[name] - now)} s left)"
                elif recovery.get(heartbeat_name):  # the scheduler's latest recovery step
                    text = recovery[heartbeat_name]
                elif heartbeat_name in snap["redis"].get("stopped", ()):
                    text = "Stopped by operator"
                elif heartbeat_name in snap["redis"].get("stale", ()):
                    text = "Quarantined (FLUSH pending)"
                elif topic is None:
                    text = "Not heard on MQTT yet"
                elif silent:
                    text = f"Silent (last on {topic})"
                else:
                    problem = False
                    if not joined:
                        text = ("Accepted, joining Kafka" if heartbeat_name in self.listener.accepted
                                else "Registering, waiting for accept")
                    elif not scheduler_up:
                        text = "Idle (no scheduler running)"
                    else:
                        text = (state or "Idle") + (f" (batch {batch})" if batch and state != "Idle" else "")
                if status != "Ready" or problem:
                    tag = "bad"
                elif not joined:
                    tag = "waiting"
                elif scheduler_up and state in ("Working", "Starting"):
                    tag, busy = "working", busy + 1
                else:
                    tag = "idle"
                values = (machine_id, status, restarts, "yes" if joined else "no", text,
                          ago(heard, now), ago(saw.get(heartbeat_name), now))
                if self.tree.exists(name):
                    self.tree.item(name, values=values, tags=(tag,))
                else:
                    self.tree.insert(machine_type, "end", iid=name, text=name,
                                     values=values, tags=(tag,))
                self.tree.move(name, machine_type, index)
                seen.add(name)
            spec = snap["sets"].get(machine_type, {})
            wanted = spec.get("spec", {}).get("replicas", 0)
            ready = spec.get("status", {}).get("readyReplicas", 0)
            self.tree.item(machine_type, text=f"{machine_type}  ({ready}/{wanted} ready, {busy} working)")
        for machine_type in TYPES:
            for child in self.tree.get_children(machine_type):
                if child not in seen:
                    self.tree.delete(child)

    def show_redis(self, snap, now):
        redis = snap["redis"]
        lines = ["Values the scheduler keeps in Redis", ""]
        lines.append("Done per output type (brewery:done_count):")
        for k, v in sorted(redis.get("brewery:done_count", {}).items()):
            lines.append(f"    {k:<24} {v}")
        lines.append(f"Last done type: {redis.get('brewery:last_done_type', '-')}")
        lines.append(f"Batches with a tank (brewery:batch_tank): {redis.get('brewery:batch_tank', 0)}")
        for key, title in (("brewery:last_started", "Last START"),
                           ("brewery:last_error", "Last ERROR")):
            values = redis.get(key, {})
            if "real_time" in values and values["real_time"].isdigit():
                values = dict(values, real_time=ago(int(values["real_time"]), now))
            lines.append(f"{title} ({key}):")
            lines += [f"    {k:<10} {v}" for k, v in values.items()] or ["    -"]
        for key, title in (("stale", "Quarantined, FLUSH pending (brewery:stale_machines)"),
                           ("stopped", "Stopped by operator (brewery:stopped_machines)")):
            lines.append(f"{title}: {', '.join(sorted(redis.get(key, ()))) or '-'}")
        beats = redis.get("brewery:heartbeat", {})
        lines.append(f"Heartbeats recorded (brewery:heartbeat): {len(beats)} machines")
        for name, t in sorted(beats.items()):
            lines.append(f"    {name:<28} {ago(int(t), now) if t.isdigit() else t}")
        if "redis_log" in snap:
            lines += ["", "---- redis-0 log (last 100 lines) ----", snap["redis_log"]]
        self.set_text(self.redis_text, "\n".join(lines))

    def report_recovery(self, log):
        """Copy the scheduler's new recovery lines into the event list, next to
        what the listener hears. A log with another first line is a new run."""
        if not log:
            return  # no scheduler, or kubectl failed: keep what was reported
        first, count = self.recovery_seen
        start = count if log[0] == first and len(log) >= count else 0
        self.recovery_seen = (log[0], len(log))
        for stamp, line in log[start:]:
            if (any(pattern.match(line) for pattern, _ in RECOVERY) or OPERATOR.match(line)
                    or "RESTARTED" in line):
                try:  # kubectl stamps are UTC; the event list uses local time
                    when = time.strftime("%H:%M:%S", time.localtime(
                        calendar.timegm(time.strptime(stamp, "%Y-%m-%dT%H:%M:%S"))))
                except ValueError:
                    when = stamp[11:19]
                self.listener.events.put(f"{when} scheduler: {line}")

    def report_silence(self, now):
        for name, when in list(self.listener.heard.items()):
            if now - when > SILENT_S and name not in self.silent_reported:
                self.silent_reported.add(name)
                self.listener.event(f"{name} silent for {int(now - when)} s")
            elif now - when <= SILENT_S:
                self.silent_reported.discard(name)

    # -- user actions --
    def on_select(self, _event):
        selection = self.tree.selection()
        if selection and selection[0] not in TYPES:
            self.selected_pod = selection[0]
            self.pod_title.set(f"Log of {self.selected_pod} (last 300 lines)")
            self.set_text(self.pod_text, "loading...")

    def selected_type(self):
        selection = self.tree.selection()
        if not selection:
            return None
        item = selection[0]
        return item if item in TYPES else self.tree.parent(item)

    def scale(self, change):
        machine_type = self.selected_type()
        if machine_type is None:
            self.status.set("Select a machine type (or one of its Pods) first.")
            return
        self.do(f"{'Add to' if change > 0 else 'Remove from'} {machine_type}",
                lambda: scale(machine_type, change))

    def restart(self):
        selection = self.tree.selection()
        if not selection or selection[0] in TYPES:
            self.status.set("Select a Pod first.")
            return
        pod = selection[0]
        self.do(f"Restart {pod}", lambda: kubectl("delete", "pod", pod, "--wait=false")[1])

    def selected_pod_or_hint(self):
        selection = self.tree.selection()
        if not selection or selection[0] in TYPES:
            self.status.set("Select a Pod first.")
            return None
        return selection[0]

    def control(self, action):
        """Operator STOP / resume through the scheduler's MQTT "control" topic."""
        pod = self.selected_pod_or_hint()
        if pod:
            command = f"{action} {machine_name(pod)}"
            self.do(command, lambda: publish_control(command))

    def freeze(self):
        """Pause the Pod's container for FREEZE_S seconds: the scheduler quarantines
        the machine after SILENT_S, and sends it a FLUSH when it is heard again."""
        pod = self.selected_pod_or_hint()
        if not pod or pod in self.frozen:
            return

        def freeze_and_thaw():
            result = pause_pod(pod, True)
            if result != "done":
                return result
            self.frozen[pod] = time.time() + FREEZE_S
            self.listener.event(f"{machine_name(pod)} frozen by the dashboard for {FREEZE_S} s")
            time.sleep(FREEZE_S)
            result = pause_pod(pod, False)
            self.frozen.pop(pod, None)
            self.listener.event(f"{machine_name(pod)} unfrozen: {result}")
            return f"frozen for {FREEZE_S} s, then unfrozen ({result})"
        self.do(f"Freeze {pod}", freeze_and_thaw)

    def shut_down(self):
        if messagebox.askyesno("Shut down", "Stop the scheduler and all machines?"):
            self.do("Shut down", shut_down)


def main():
    root = tk.Tk()
    dashboard = Dashboard(root)
    try:
        root.mainloop()
    finally:
        if dashboard.listener.forward is not None:
            dashboard.listener.forward.terminate()


if __name__ == "__main__":
    main()
