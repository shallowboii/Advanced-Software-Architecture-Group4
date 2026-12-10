"""Beer factory control panel (Tkinter): machines, scheduler, plant state, events.

    python dashboard/dashboard.py

Needs only Python (with Tkinter) and kubectl pointed at the cluster. It has two
sources:
- the scheduler's HTTP API (dashboard -> backend -> Kafka -> machines), reached
  through our own kubectl port-forward to service/backend-api and read 4 times a
  second: every machine state change and Kafka message (/api/events), what each
  machine works on, and every second batches and inventory. Operator STOP /
  resume, for one machine or all, are POSTs to it. The API lives in the
  scheduler, so it answers only during a run.
- kubectl every 3 seconds for the cluster itself: Pods, scaling, restarts, logs,
  events, and freezing a container.

Machine table, one row per Pod:
- Pod:        Kubernetes state (Ready, ImagePullBackOff, Init: wait-for-topics...)
- Joined:     the scheduler hears its heartbeats: it has joined Kafka and can
              get work
- Work:       the scheduler's view: Working / Starting / Idle / last failure,
              or the recovery state (quarantined, FLUSH sent, stopped)
- Heartbeat:  when the scheduler last heard it

Simulate (on the selected Pod): operator STOP / resume through the API, and
"Freeze heartbeats", which pauses the container for 20 s so the scheduler
quarantines it and FLUSHes it when it is back. EMERGENCY STOP ALL / Resume all
do the same for every machine.

Tabs on the right: scheduler log (with filter; "recovery" shows quarantine,
FLUSH, STOP and RESTARTED lines), status changes (every machine state change and
how long it took to reach the screen), communication (dashboard <-> scheduler
over HTTP, scheduler <-> machines over Kafka, and how long each emergency stop
took), plant state (inventory, batches, Redis records), the selected machine's
log, Kubernetes events.
"""
import collections
import concurrent.futures
import datetime
import http.client
import json
import os
import queue
import re
import shutil
import subprocess
import threading
import time
import tkinter as tk
import urllib.error
import urllib.request
from tkinter import messagebox, ttk

NAMESPACE = "beer-factory"
MACHINES = "app.kubernetes.io/component=machine"
TYPES = ["mashing", "lautering", "boiling", "whirlpooling",
         "fermentation-maturation", "filtering"]
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # src/beer_factory
DEPLOY_DIR = os.path.join(PROJECT_DIR, "deploy")
API_PORT = 8080          # service/backend-api, the scheduler's HTTP API
API_LOCAL_PORT = 18080   # our own port-forward to it
SILENT_S = 10            # the scheduler's silence limit: HEARTBEAT_MISSED_LIMIT=2 x 5 s
FREEZE_S = 20            # > SILENT_S (quarantine), < Kafka's 45 s session and MQTT's 90 s keep-alive
MINIKUBE_PROFILE = os.environ.get("MINIKUBE_PROFILE", "beer-factory")
POLL_S = 3               # kubectl: Pods, logs, Kubernetes events
API_POLL_S = 0.25        # the scheduler's API: events and machines; status every 4th time
DRAIN_MS = 50            # how often the window takes in new data
SHOWN_WITHIN_S = 1.0     # requirement: a status change is on the screen within 1 s
STOP_WAIT_S = 30         # an emergency stop still missing STOP_ACKs is reported after this
LOG_LINES = 500          # lines shown in each log tab
FEED_LINES = 3000        # lines kept in the Status changes and Communication tabs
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


# ---- the scheduler's HTTP API ------------------------------------------------

class BackendApi:
    """The scheduler's HTTP API through our own kubectl port-forward to
    service/backend-api. Endpoints: see dashboard/README.md."""

    def __init__(self):
        self.forward = None
        self.state = "connecting..."
        self.last_answer = None  # time.time() of the last answer
        self.calls = 0           # answers so far, for the requests/s figure
        self.round_trip = None   # seconds the last request took

    def keep_forwarding(self):
        """Restart the port-forward whenever it ends: after "New run" replaced the
        scheduler Pod, or while there is no scheduler Pod to forward to."""
        while True:
            if self.forward is None or self.forward.poll() is not None:
                self.forward = subprocess.Popen(
                    ["kubectl", "-n", NAMESPACE, "port-forward", "service/backend-api",
                     f"{API_LOCAL_PORT}:{API_PORT}"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    creationflags=NO_WINDOW)
            time.sleep(3)

    def call(self, method, path):
        """Returns (HTTP status, decoded JSON). Status 0: the API was not reachable."""
        began = time.time()
        request = urllib.request.Request(f"http://127.0.0.1:{API_LOCAL_PORT}{path}",
                                         method=method)
        try:
            # A stop/resume waits up to 5 s for the scheduler thread.
            with urllib.request.urlopen(request, timeout=8) as response:
                status, body = response.status, response.read()
        except urllib.error.HTTPError as error:  # 4xx/5xx still carry {"error": ...}
            status, body = error.code, error.read()
        except (OSError, http.client.HTTPException) as error:
            self.state = "not reachable (no scheduler run, or the port-forward is starting)"
            return 0, {"error": f"scheduler API not reachable: {error}"}
        self.state = "connected"
        self.last_answer = time.time()
        self.round_trip = self.last_answer - began
        self.calls += 1
        try:
            return status, json.loads(body)
        except ValueError:
            return status, {"error": body.decode(errors="replace")[:200]}


# API machine state -> (Work column text, row colour)
WORK = {
    "WORKING": ("Working", "working"),
    "STARTING": ("Starting", "working"),
    "IDLE": ("Idle", "idle"),
    "JOINING": ("Accepted, joining Kafka", "waiting"),
    "QUARANTINED": ("Quarantined: missed heartbeats, FLUSH when back", "bad"),
    "FLUSHING": ("Back, FLUSH sent, waiting for IDLE", "bad"),
    "STOPPING": ("Stopped by operator, waiting for STOP_ACK", "bad"),
    "STOPPED": ("Stopped by operator", "bad"),
}
def describe(machine):
    """An API machine as text: "Working (batch 3)", "Idle (batch 2 failed: RESTARTED)"."""
    text = WORK.get(machine["state"], (machine["state"], "bad"))[0]
    if machine["batch"] is not None:
        text += f" (batch {machine['batch']})"
    elif machine["lastFailure"]:
        text += f" ({machine['lastFailure']})"
    return text


# ---- reading the cluster -------------------------------------------------------

RECOVERY_FILTER = "quarantined|FLUSH|STOP|control:|operator:|RESTARTED"


def split_timestamps(log):
    """kubectl logs --timestamps -> [(UTC "YYYY-MM-DDTHH:MM:SS", line)]."""
    result = []
    for raw in log.splitlines():
        stamp, _, line = raw.partition(" ")
        result.append((stamp[:19], line))
    return result


def local_clock(utc_stamp):
    """UTC "2026-12-10T10:59:26..." as kubectl prints it -> local "11:59:26"."""
    try:
        moment = datetime.datetime.strptime(utc_stamp[:19], "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return "--:--:--"
    return moment.replace(tzinfo=datetime.timezone.utc).astimezone().strftime("%H:%M:%S")


def format_events(raw):
    """kubectl get events -o json -> one line per event, oldest first, in local time:
    "12:03:05  Warning  pod/boiling-0  BackOff: Back-off restarting ... (x4)".
    No relative "LAST SEEN" column, so the text only changes when an event comes."""
    def when(event):  # some components set only eventTime
        return (event.get("lastTimestamp") or event.get("eventTime")
                or event["metadata"].get("creationTimestamp") or "")[:19]
    lines = []
    for event in sorted(json.loads(raw or '{"items": []}')["items"], key=when):
        target = event.get("involvedObject") or {}
        count = event.get("count") or 1
        lines.append(f"{local_clock(when(event))}  {event.get('type', ''):<7}  "
                     f"{target.get('kind', '').lower()}/{target.get('name', '')}  "
                     f"{event.get('reason', '')}: {(event.get('message') or '').strip()}"
                     + (f" (x{count})" if count > 1 else ""))
    return "\n".join(lines[-LOG_LINES:]) or "(no events in the last hour)"


def clock(epoch_s):
    """Local "HH:MM:SS.mmm"."""
    return time.strftime("%H:%M:%S", time.localtime(epoch_s)) + f".{int(epoch_s * 1000) % 1000:03d}"


BAD_WORDS = ("ERROR", "Warning", "silent", "QUARANTINED", "quarantined", "FLUSH", "STOP",
             "REFUSED", "refused", "not reachable", "LATE")


def is_bad(line):
    """Lines shown in red."""
    return any(word in line for word in BAD_WORDS) or "failed" in line.lower()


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
    """What the window shows of the cluster, read in parallel (kubectl is slow)."""
    jobs = {
        "pods": lambda: kubectl_out("get", "pods", "-l", MACHINES, "-o", "json"),
        "sets": lambda: kubectl_out("get", "statefulsets", "-l", MACHINES, "-o", "json"),
        "backend": lambda: kubectl_out("get", "pod", "backend", "-o", "json"),
    }
    if tab == "Scheduler log":
        jobs["log"] = lambda: kubectl_out("logs", "pod/backend", "-c", "backend", "--timestamps",
                                          timeout=20)
    if tab == "Machine log" and selected_pod:
        jobs["pod_log"] = lambda: kubectl_out("logs", f"pod/{selected_pod}", "--tail=300")
    if tab == "Kubernetes events":
        jobs["events"] = lambda: format_events(kubectl_out("get", "events", "-o", "json"))
    with concurrent.futures.ThreadPoolExecutor(len(jobs)) as pool:
        futures = {name: pool.submit(job) for name, job in jobs.items()}
        snap = {name: f.result() for name, f in futures.items()}
    snap["pods"] = json.loads(snap["pods"] or '{"items": []}')["items"]
    snap["sets"] = {s["metadata"]["name"]: s for s in
                    json.loads(snap["sets"] or '{"items": []}')["items"]}
    snap["backend"] = json.loads(snap["backend"]) if snap["backend"] else None
    if "log" in snap:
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


class Feed:
    """A tab of lines, newest last, each with its machine (None: about everything).
    New lines are appended; all are drawn again only when the filter changes."""

    def __init__(self, parent, about):
        ttk.Label(parent, text=about, wraplength=600, justify="left").pack(anchor="w")
        bar = ttk.Frame(parent)
        bar.pack(fill="x")
        self.summary = tk.StringVar()
        ttk.Label(bar, textvariable=self.summary, font=("Segoe UI", 9, "bold")).pack(side="left")
        self.only_selected = tk.BooleanVar(value=False)
        ttk.Checkbutton(bar, text="Selected machine only", variable=self.only_selected
                        ).pack(side="right")
        self.text = Dashboard.text_box(parent)
        self.lines = collections.deque(maxlen=FEED_LINES)
        self.new = []
        self.machine = None  # whose lines are drawn; None: everyone's

    def add(self, machine, line):
        self.lines.append((machine, line))
        if self.machine is None or machine in (None, self.machine):
            self.new.append(line)

    def show(self, selected):
        machine = selected if self.only_selected.get() else None
        if machine != self.machine:
            self.machine = machine
            Dashboard.set_text(self.text, "".join(
                line + "\n" for owner, line in self.lines if machine is None or owner in (None, machine)))
        elif self.new:
            Dashboard.append_lines(self.text, self.new)
        self.new = []


class Dashboard:
    COLUMNS = [("id", "ID", 40), ("pod", "Pod", 150), ("restarts", "Restarts", 65),
               ("joined", "Joined", 60), ("work", "Work", 260),
               ("heartbeat", "Heartbeat", 85)]

    def __init__(self, root):
        self.root = root
        self.snapshots = queue.Queue()    # kubectl snapshots, every POLL_S
        self.api_updates = queue.Queue()  # API answers, every API_POLL_S
        self.messages = queue.Queue()     # status bar lines, from any thread
        self.ui_calls = queue.Queue()     # work for the window's thread (later)
        self.selected_pod = None
        self.tab = "Scheduler log"
        self.scheduler_log = []   # [(UTC time, line)]
        self.cluster = None       # the last kubectl snapshot
        self.machines = None      # name -> API machine; None: the API does not answer
        self.plant = None         # the last /api/status answer
        self.api_up = None        # None: not asked yet
        self.states = {}          # machine name -> its state text in the last event
        self.delays = []          # seconds from each status change to this screen
        self.stop_acks = {}       # machine name -> when it sent its last STOP_ACK (ms)
        self.stopped = {}         # machine name -> (STOPPED event time ms, when it was shown)
        self.trials = []          # emergency stops still being timed
        self.stop_times = {"one": [], "all": []}  # click -> safe state, seconds
        self.rate = (time.time(), 0, 0.0)  # (since, calls then, requests/s)
        self.frozen = {}  # Pod -> when the dashboard unfreezes it

        self.api = BackendApi()
        threading.Thread(target=self.api.keep_forwarding, daemon=True).start()

        root.title("Beer factory")
        root.geometry("1500x850")
        self.build_top()
        self.build_body()
        self.status = tk.StringVar(value="Reading the cluster...")
        ttk.Label(root, textvariable=self.status, anchor="w", relief="sunken"
                  ).pack(side="bottom", fill="x")
        self.show_delays()
        self.show_stop_times()

        threading.Thread(target=self.poll_forever, daemon=True).start()
        threading.Thread(target=self.poll_api_forever, daemon=True).start()
        self.root.after(DRAIN_MS, self.drain)

    # -- layout --
    def build_top(self):
        top = ttk.Frame(self.root, padding=6)
        top.pack(side="top", fill="x")
        self.summary = tk.StringVar(value="Scheduler: ?")
        self.api_line = tk.StringVar(value="Scheduler API: connecting...")
        ttk.Label(top, textvariable=self.summary, font=("Segoe UI", 11, "bold")).pack(anchor="w")
        ttk.Label(top, textvariable=self.api_line).pack(anchor="w")
        buttons = ttk.Frame(top)
        buttons.pack(anchor="w", pady=(4, 0))
        for label, fn in [("Start everything (kubectl apply)",
                           lambda: kubectl("apply", "-k", DEPLOY_DIR, timeout=120)[1]),
                          ("New run (restart scheduler)", new_run),
                          ("Load images into minikube", load_images)]:
            ttk.Button(buttons, text=label,
                       command=lambda l=label, f=fn: self.do(l, f)).pack(side="left", padx=2)
        # No "are you sure": an emergency stop must be one click. Resume all undoes it.
        tk.Button(buttons, text="EMERGENCY STOP ALL", bg="#c00", fg="white",
                  font=("Segoe UI", 9, "bold"), command=self.stop_all
                  ).pack(side="left", padx=(12, 2))
        ttk.Button(buttons, text="Resume all", command=self.resume_all).pack(side="left", padx=2)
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

        changes = ttk.Frame(right)
        right.add(changes, text="Status changes")
        self.changes = Feed(changes, "Every machine state change the scheduler reports "
                            "(/api/events), and how long it took to reach this screen: at most "
                            "the change's age at the scheduler plus this dashboard's request "
                            "and drawing time. Changes before the dashboard connected are not timed.")

        comms = ttk.Frame(right)
        right.add(comms, text="Communication")
        self.comms = Feed(comms, "dashboard <-> scheduler over HTTP (commands; the reads, 4 times "
                          "a second, are not listed) and scheduler <-> machines over Kafka. "
                          "Kafka times are the cluster's clock. An emergency stop is timed from "
                          "the click to the machine's STOP_ACK, sent once it is in its safe state.")

        plant = ttk.Frame(right)
        right.add(plant, text="Plant state")
        self.plant_text = self.text_box(plant)

        pod = ttk.Frame(right)
        right.add(pod, text="Machine log")
        self.pod_title = tk.StringVar(value="Select a Pod in the table.")
        ttk.Label(pod, textvariable=self.pod_title).pack(anchor="w")
        self.pod_text = self.text_box(pod)

        events = ttk.Frame(right)
        right.add(events, text="Kubernetes events")
        ttk.Label(events, text="Last hour, oldest first, local time; Warning in red.").pack(anchor="w")
        self.events_text = self.text_box(events, wrap="word")  # long messages wrap

    @staticmethod
    def text_box(parent, wrap="none"):
        frame = ttk.Frame(parent)
        frame.pack(fill="both", expand=True)
        text = tk.Text(frame, wrap=wrap, font=("Consolas", 9), bg="#111", fg="#ddd",
                       insertbackground="#ddd")
        scroll = ttk.Scrollbar(frame, command=text.yview)
        text.configure(yscrollcommand=scroll.set, state="disabled")
        scroll.pack(side="right", fill="y")
        text.pack(fill="both", expand=True)
        text.tag_configure("error", foreground="#ff7070")
        return text

    # -- text helpers --
    @staticmethod
    def following(widget, log=True):
        """The reader is at the end. A log box in a tab never shown yet is only one
        pixel high (its view looks scrolled up), so it counts as at the end."""
        return (log and widget.winfo_height() <= 1) or widget.yview()[1] >= 0.999

    @staticmethod
    def set_text(widget, content, log=True):
        """Replace the text but keep the reader's place: at the end it follows new
        lines; scrolled up, the same lines stay in view. It never scrolls sideways.
        A page (log=False) opens at the top."""
        if widget.get("1.0", "end-1c") == content:
            return
        following = Dashboard.following(widget, log)
        top = int(widget.index("@0,0").split(".")[0])
        anchor = widget.get(f"{top}.0", f"{top}.end")  # the line the reader sees on top
        left = widget.xview()[0]
        widget.configure(state="normal")
        widget.delete("1.0", "end")
        widget.insert("1.0", content)
        lines = content.splitlines()
        for i, line in enumerate(lines, start=1):
            if is_bad(line):
                widget.tag_add("error", f"{i}.0", f"{i}.end")
        widget.configure(state="disabled")
        if following:
            widget.yview_moveto(1.0)
        else:  # the same line on top, nearest to where it was (old log lines drop out)
            same = [i for i, line in enumerate(lines, start=1) if anchor and line == anchor]
            widget.yview(f"{min(same, key=lambda i: abs(i - top)) if same else top}.0")
        widget.xview_moveto(left)

    @staticmethod
    def append_lines(widget, lines):
        """Add lines at the end (for tabs that only grow), keeping FEED_LINES."""
        following = Dashboard.following(widget)
        widget.configure(state="normal")
        for line in lines:
            widget.insert("end", line + "\n", ("error",) if is_bad(line) else ())
        extra = int(widget.index("end-1c").split(".")[0]) - 1 - FEED_LINES
        if extra > 0:
            widget.delete("1.0", f"{extra + 1}.0")
        widget.configure(state="disabled")
        if following:
            widget.yview_moveto(1.0)

    def show_scheduler_log(self):
        words = self.filter.get().strip()
        lines = self.scheduler_log
        if words:  # "a|b" shows lines containing a or b
            options = [w for w in words.lower().split("|") if w]
            lines = [(stamp, l) for stamp, l in lines if any(w in l.lower() for w in options)]
        # The real (local) time next to the simulated hour, as in the other tabs.
        text = "\n".join(f"{local_clock(stamp)}  {line}" for stamp, line in lines[-LOG_LINES:])
        self.set_text(self.sched_text, text or "(no log)")

    def later(self, work):
        """Run work on the window's thread (Tk must only be used from there)."""
        self.ui_calls.put(work)

    # -- background work --
    def poll_forever(self):
        """kubectl, every POLL_S: Pods, StatefulSets, the backend Pod, the open tab's log."""
        while True:
            try:
                self.snapshots.put(take_snapshot(self.selected_pod, self.tab))
            except Exception as error:
                self.messages.put(f"refresh failed: {error}")
            time.sleep(POLL_S)

    def poll_api_forever(self):
        """The scheduler's API, every API_POLL_S: the new events, then the machines (so
        they already show every listed change), and the status every 4th time."""
        run, after, passes = 0, 0, 0
        while True:
            sent = time.time()
            update = {"sent": sent, "reachable": False}
            code, page = self.api.call("GET", f"/api/events?run={run}&after={after}")
            if code == 200:
                # Another run (or our first answer): it lists all its events again.
                update.update(reachable=True, run=page["run"], now=page["now"],
                              events=page["events"], history=page["run"] != run,
                              machines=None, status=None)
                run = page["run"]
                if page["events"]:
                    after = page["events"][-1]["seq"]
                code, machines = self.api.call("GET", "/api/machines")
                if code == 200:
                    update["machines"] = {machine["name"]: machine for machine in machines}
                if passes % 4 == 0:
                    code, status = self.api.call("GET", "/api/status")
                    if code == 200:
                        update["status"] = status
            self.api_updates.put(update)
            passes += 1
            time.sleep(max(0.0, sent + API_POLL_S - time.time()))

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
        """Every DRAIN_MS on the window's thread: take in what the pollers read."""
        while not self.ui_calls.empty():
            self.ui_calls.get()()
        while not self.messages.empty():
            self.status.set(self.messages.get())
        snap = None
        while not self.snapshots.empty():
            snap = self.snapshots.get()
        took_api = False
        while not self.api_updates.empty():
            self.take_api(self.api_updates.get())
            took_api = True
        now = time.time()
        if snap is not None:
            self.show_cluster(snap)
        if self.cluster is not None and (snap is not None or took_api):
            self.show_summary(now)
            self.show_machines(now)
        if took_api:
            self.show_plant_state(now)
        selected = machine_name(self.selected_pod) if self.selected_pod else None
        self.changes.show(selected)
        self.comms.show(selected)
        self.check_stops(now)
        self.root.after(DRAIN_MS, self.drain)

    # -- what the API says --
    def take_api(self, update):
        """One answer of the API poller. A status change counts as shown now: the
        table and the tabs are drawn in this same pass."""
        taken = time.time()
        if not update["reachable"]:
            if self.api_up is not False:
                for feed in (self.changes, self.comms):
                    feed.add(None, f"{clock(taken)}  scheduler API not reachable (no run, or "
                                   "the port-forward is restarting)")
            self.api_up, self.machines, self.plant = False, None, None
            return
        if update["history"]:
            self.states = {}
            for feed in (self.changes, self.comms):
                feed.add(None, f"{clock(taken)}  scheduler API answers: run started "
                               f"{clock(update['run'] / 1000)}; earlier events follow, not timed")
        elif not self.api_up:
            for feed in (self.changes, self.comms):
                feed.add(None, f"{clock(taken)}  scheduler API answers again")
        self.api_up = True
        for event in update["events"]:
            # At most: the change's age at the scheduler when it answered, plus the time
            # from sending the request until now. No clocks are compared.
            delay = None if update["history"] else (
                (update["now"] - event["at"]) / 1000 + (taken - update["sent"]))
            self.take_event(event, delay, taken)
        if update["machines"] is not None:
            self.machines = update["machines"]
        if update["status"] is not None:
            self.plant = update["status"]
        self.show_delays()

    def take_event(self, event, delay, taken):
        name, text, at = event["machine"], event["text"], event["at"] / 1000
        if event["kind"] == "state":
            before = self.states.get(name, "new")
            self.states[name] = text
            line = f"{clock(at)}  {name:<27} {before:<36} -> {text}"
            if delay is not None:
                self.delays.append(delay)
                line += f"   shown after {delay:.2f} s" + ("   LATE" if delay > SHOWN_WITHIN_S else "")
            self.changes.add(name, line)
            if text.startswith("STOPPED"):
                self.stopped[name] = (event["at"], taken)
        else:
            arrow = f"scheduler -> {name}" if event["kind"] == "command" else f"{name} -> scheduler"
            self.comms.add(name, f"{clock(at)}  {arrow:<44} {text}   (Kafka)")
            if text.startswith("STOP_ACK"):
                self.stop_acks[name] = event["at"]

    def show_delays(self):
        if not self.delays:
            self.changes.summary.set("No status change timed yet.")
            return
        within = sum(1 for delay in self.delays if delay <= SHOWN_WITHIN_S)
        self.changes.summary.set(
            f"Since the dashboard connected: {len(self.delays)} status changes, {within} shown "
            f"within {SHOWN_WITHIN_S:g} s ({100 * within / len(self.delays):.1f}%), slowest "
            f"{max(self.delays):.2f} s, average {sum(self.delays) / len(self.delays):.2f} s")

    # -- showing the cluster --
    def show_cluster(self, snap):
        self.cluster = snap
        if "log" in snap:
            self.scheduler_log = snap["log"]
            self.show_scheduler_log()
        if "pod_log" in snap and snap["selected_pod"] == self.selected_pod:
            self.set_text(self.pod_text, snap["pod_log"] or "(no log)")
        if "events" in snap:
            self.set_text(self.events_text, snap["events"])
        if self.status.get() == "Reading the cluster...":
            self.status.set("Ready.")

    def show_summary(self, now):
        backend = self.cluster["backend"]
        if backend is None:
            state = "not running"
        else:
            container = (backend["status"].get("containerStatuses") or [{}])[0]
            state = pod_status(backend)
            if container.get("restartCount"):
                state += f", {container['restartCount']} restarts"
        status = self.plant
        if status is not None:
            batches = status["batches"]
            run = (f"{status['scheduler']}, {status['phase'].replace('_', ' ').lower()}, "
                   f"sim hour {status['simHour']}   |   batches finished: "
                   f"{batches['finished']}/{batches['total']}   failed: {batches['failed']}")
        elif backend is not None and backend["status"].get("phase") in ("Succeeded", "Failed"):
            run = "run over (its summary is at the end of the Scheduler log)"
        else:
            run = "no answer from the scheduler API"
        self.summary.set(f"Scheduler (backend Pod): {state}   |   {run}")
        since, calls, rate = self.rate
        if now - since >= 2:  # requests per second over the last 2 s or more
            rate = (self.api.calls - calls) / (now - since)
            self.rate = (now, self.api.calls, rate)
        traffic = ""
        if self.api_up:
            traffic = f", {rate:.0f} requests/s, last round trip {self.api.round_trip * 1000:.0f} ms"
        last = "" if self.api.last_answer is None else f", last answer {ago(self.api.last_answer, now)}"
        self.api_line.set(f"Scheduler API (port-forward 127.0.0.1:{API_LOCAL_PORT} -> "
                          f"service/backend-api:{API_PORT}): {self.api.state}{traffic}{last}")

    def work(self, pod, machine, api_up, now):
        """Work column text and row colour for one Pod."""
        if pod in self.frozen:
            return f"Frozen by the dashboard ({int(self.frozen[pod] - now)} s left)", "bad"
        if not api_up:
            return "? (scheduler API not reachable)", "idle"
        if machine is None:
            return "Not heard by the scheduler yet", "waiting"
        return describe(machine), WORK.get(machine["state"], ("", "bad"))[1]

    def show_machines(self, now):
        snap, machines = self.cluster, self.machines  # machines None: no API
        seen = set()
        for machine_type in TYPES:
            pods = sorted((p for p in snap["pods"]
                           if p["metadata"]["labels"].get("app.kubernetes.io/name") == machine_type),
                          key=lambda p: int(p["metadata"]["name"].rsplit("-", 1)[1]))
            busy = 0
            for index, pod in enumerate(pods):
                name = pod["metadata"]["name"]
                machine_id = int(name.rsplit("-", 1)[1])
                status = pod_status(pod)
                restarts = (pod["status"].get("containerStatuses") or [{}])[0].get("restartCount", 0)
                machine = None if machines is None else machines.get(machine_name(name))
                text, tag = self.work(name, machine, machines is not None, now)
                if status != "Ready":
                    tag = "bad"
                elif tag == "working":
                    busy += 1
                if machines is None:
                    joined = heartbeat = "?"
                else:
                    # Joined: the scheduler hears its heartbeats (it has joined Kafka).
                    joined = "yes" if machine and machine["state"] not in ("JOINING", "QUARANTINED") else "no"
                    age = machine["heartbeatAgeS"] if machine else None
                    heartbeat = "never" if age is None else f"{age} s ago"
                values = (machine_id, status, restarts, joined, text, heartbeat)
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

    def show_plant_state(self, now):
        status, machines = self.plant, self.machines or {}
        if status is None:
            self.set_text(self.plant_text, "The scheduler API is not reachable: no scheduler "
                                           "run, or the port-forward is still starting.", log=False)
            return
        batches = status["batches"]
        lines = ["What the scheduler reports (GET /api/status and /api/machines)", "",
                 f"Scheduler: {status['scheduler']}   phase: {status['phase']}   "
                 f"sim hour: {status['simHour']}",
                 f"Batches: {batches['total']} planned, {batches['started']} started, "
                 f"{batches['finished']} finished, {batches['failed']} failed", ""]
        lines.append("Inventory (Postgres):")
        lines += [f"    {k:<24} {v}" for k, v in (status.get("inventory") or {}).items()] or ["    -"]
        lines.append("Done per output type (Redis brewery:done_count):")
        lines += [f"    {k:<24} {v}" for k, v in sorted((status.get("doneCount") or {}).items())] or ["    -"]
        lines.append(f"Last done type: {status.get('lastDoneType') or '-'}")
        lines.append(f"Batches with a tank: {status.get('batchesWithTank', 0)}")
        for key, title in (("lastStarted", "Last START"), ("lastError", "Last ERROR")):
            values = dict(status.get(key) or {})
            if values.get("real_time", "").isdigit():
                values["real_time"] = ago(int(values["real_time"]), now)
            lines.append(f"{title}:")
            lines += [f"    {k:<10} {v}" for k, v in values.items()] or ["    -"]
        for error in status.get("errors", []):
            lines.append(f"Could not read {error}")
        for states, title in ((("STOPPING", "STOPPED"), "Stopped by operator"),
                              (("QUARANTINED", "FLUSHING"), "Quarantined, FLUSH pending")):
            names = sorted(name for name, m in machines.items() if m["state"] in states)
            lines.append(f"{title}: {', '.join(names) or '-'}")
        lines.append(f"Last heartbeat the scheduler heard ({len(machines)} machines):")
        for name, machine in sorted(machines.items()):
            age = machine["heartbeatAgeS"]
            lines.append(f"    {name:<28} {'never' if age is None else f'{age} s ago'}")
        self.set_text(self.plant_text, "\n".join(lines), log=False)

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
        """Operator STOP / resume of the selected machine: a POST to the scheduler's API.
        The scheduler sends the Kafka STOP (or lets the machine work again) and answers
        right away."""
        pod = self.selected_pod_or_hint()
        if not pod:
            return
        name = machine_name(pod)
        self.send_control(f"{action} {name}", f"/api/machines/{name}/{action}", name, action == "stop")

    def stop_all(self):
        """Emergency stop: every machine the scheduler knows fails its batch and gets a STOP."""
        self.send_control("EMERGENCY STOP ALL", "/api/machines/stop", None, True)

    def resume_all(self):
        self.send_control("Resume all", "/api/machines/resume", None, False)

    def send_control(self, label, path, machine, timed):
        """POSTs a command; the Communication tab shows the request and the answer. A STOP
        is then timed until each machine's STOP_ACK (check_stops)."""
        click = time.time()
        self.comms.add(machine, f"{clock(click)}  {'dashboard -> scheduler':<44} POST {path}   (HTTP)")

        def send():
            status, body = self.api.call("POST", path)
            answered = time.time()
            if status == 200:
                answers = body["machines"] if "machines" in body else [body]
                counts = collections.Counter(answer["status"] for answer in answers)
                result = ", ".join(f"{state} x{count}" if count > 1 else state
                                   for state, count in counts.items()) or "no machine to " + path.rsplit("/", 1)[1]
            elif status:
                answers, result = [], f"refused ({status}): {body.get('error')}"
            else:
                answers, result = [], body["error"]
            line = (f"{clock(answered)}  {'scheduler -> dashboard':<44} {status or '-'} {result}"
                    f"   ({(answered - click) * 1000:.0f} ms)")
            stopping = [answer["machine"] for answer in answers if answer["status"] == "STOPPING"]

            def record():
                self.comms.add(machine, line)
                if timed and stopping:
                    self.trials.append({"all": machine is None, "machines": stopping, "click": click,
                                        "rtt": answered - click, "received": body["receivedAt"],
                                        "safe": {}, "shown": {}})
            self.later(record)
            return result
        self.do(label, send)

    def check_stops(self, now):
        """Times each emergency stop from the click: safe once the machine's STOP_ACK is
        sent (a machine sends it after stopping), shown once the dashboard took its
        STOPPED state. Click -> request arrived is at most the request's round trip."""
        for trial in list(self.trials):
            for name in trial["machines"]:
                ack = self.stop_acks.get(name)
                if name not in trial["safe"] and ack is not None and ack >= trial["received"]:
                    trial["safe"][name] = trial["rtt"] + (ack - trial["received"]) / 1000
                stopped = self.stopped.get(name)
                if name not in trial["shown"] and stopped and stopped[0] >= trial["received"]:
                    trial["shown"][name] = stopped[1] - trial["click"]
            complete = len(trial["safe"]) == len(trial["shown"]) == len(trial["machines"])
            if complete or now - trial["click"] > STOP_WAIT_S:
                self.trials.remove(trial)
                self.report_stop(trial)

    def report_stop(self, trial):
        machines, safe, shown = trial["machines"], trial["safe"], trial["shown"]
        what = "EMERGENCY STOP ALL" if trial["all"] else f"EMERGENCY STOP {machines[0]}"
        if len(safe) == len(machines):
            last = max(safe, key=safe.get)
            self.stop_times["all" if trial["all"] else "one"].append(safe[last])
            text = (f"{what}: safe state (STOP_ACK sent) at most {safe[last]:.3f} s after the click"
                    + (f" for all {len(machines)} machines (last: {last})" if trial["all"] else "")
                    + f"; scheduler got the request -> STOP_ACK {safe[last] - trial['rtt']:.3f} s")
        else:
            missing = [name for name in machines if name not in safe]
            text = (f"{what}: no STOP_ACK after {STOP_WAIT_S} s from {', '.join(missing[:5])}"
                    + (", ..." if len(missing) > 5 else ""))
        if len(shown) == len(machines):
            text += f"; shown as Stopped {max(shown.values()):.2f} s after the click"
        self.comms.add(None if trial["all"] else machines[0], f"{clock(time.time())}  {text}")
        self.status.set(text)
        self.show_stop_times()

    def show_stop_times(self):
        parts = []
        for kind, title in (("one", "one machine"), ("all", "all machines")):
            times = self.stop_times[kind]
            if times:
                parts.append(f"{title} {len(times)}x, average {sum(times) / len(times):.3f} s, "
                             f"slowest {max(times):.3f} s")
        self.comms.summary.set("Emergency stops, click -> safe state (at most): " + "; ".join(parts)
                               if parts else "No emergency stop timed yet.")

    def freeze(self):
        """Pause the Pod's container for FREEZE_S seconds: the scheduler quarantines
        the machine after SILENT_S, and sends it a FLUSH when it is heard again."""
        pod = self.selected_pod_or_hint()
        if not pod or pod in self.frozen:
            return

        name = machine_name(pod)

        def note(text):
            line = f"{clock(time.time())}  {name:<27} {text}"
            self.later(lambda: self.changes.add(name, line))

        def freeze_and_thaw():
            result = pause_pod(pod, True)
            if result != "done":
                return result
            self.frozen[pod] = time.time() + FREEZE_S
            note(f"frozen by the dashboard for {FREEZE_S} s (no heartbeats)")
            time.sleep(FREEZE_S)
            result = pause_pod(pod, False)
            self.frozen.pop(pod, None)
            note(f"unfrozen by the dashboard: {result}")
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
        if dashboard.api.forward is not None:
            dashboard.api.forward.terminate()


if __name__ == "__main__":
    main()
