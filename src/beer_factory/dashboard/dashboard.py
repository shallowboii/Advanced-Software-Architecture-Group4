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

This file is the window. The rest, each without the window:
- api.py:     the scheduler's API (port-forward, requests, machine state texts)
- cluster.py: kubectl (the cluster snapshot and the cluster buttons)
- timing.py:  status-change delays and emergency-stop times (test_timing.py)
- widgets.py: text boxes that keep the reader's place, and the feed tabs
"""
import queue
import threading
import time
import tkinter as tk
from tkinter import messagebox, ttk

from api import API_LOCAL_PORT, API_PORT, WORK, BackendApi, describe, machine_name
from cluster import (LOG_LINES, TYPES, apply_all, kubectl, load_images, new_run, pause_pod,
                     pod_status, scale, shut_down, take_snapshot)
from timing import StatusDelays, StopTrials, ago, clock, local_clock, shown_after
from widgets import Feed, set_text, text_box

SILENT_S = 10            # the scheduler's silence limit: HEARTBEAT_MISSED_LIMIT=2 x 5 s
FREEZE_S = 20            # > SILENT_S (quarantine), < Kafka's 45 s session and MQTT's 90 s keep-alive
POLL_S = 3               # kubectl: Pods, logs, Kubernetes events
API_POLL_S = 0.25        # the scheduler's API: events and machines; status every 4th time
DRAIN_MS = 50            # how often the window takes in new data
RECOVERY_FILTER = "quarantined|FLUSH|STOP|control:|operator:|RESTARTED"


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
        self.api_problem = None   # why the API is of no use though it answers (old image)
        self.states = {}          # machine name -> its state text in the last event
        self.delays = StatusDelays()
        self.stops = StopTrials()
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
        self.changes.summary.set(self.delays.summary())
        self.comms.summary.set(self.stops.summary())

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
        for label, fn in [("Start everything (kubectl apply)", apply_all),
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
        self.sched_text = text_box(sched)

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
        self.plant_text = text_box(plant)

        pod = ttk.Frame(right)
        right.add(pod, text="Machine log")
        self.pod_title = tk.StringVar(value="Select a Pod in the table.")
        ttk.Label(pod, textvariable=self.pod_title).pack(anchor="w")
        self.pod_text = text_box(pod)

        events = ttk.Frame(right)
        right.add(events, text="Kubernetes events")
        ttk.Label(events, text="Last hour, oldest first, local time; Warning in red.").pack(anchor="w")
        self.events_text = text_box(events, wrap="word")  # long messages wrap

    def show_scheduler_log(self):
        words = self.filter.get().strip()
        lines = self.scheduler_log
        if words:  # "a|b" shows lines containing a or b
            options = [w for w in words.lower().split("|") if w]
            lines = [(stamp, l) for stamp, l in lines if any(w in l.lower() for w in options)]
        # The real (local) time next to the simulated hour, as in the other tabs.
        text = "\n".join(f"{local_clock(stamp)}  {line}" for stamp, line in lines[-LOG_LINES:])
        set_text(self.sched_text, text or "(no log)")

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
        """The scheduler's API, every API_POLL_S (BackendApi.read); the status every 4th time."""
        run, after, passes = 0, 0, 0
        while True:
            update = self.api.read(run, after, passes % 4 == 0)
            if update["reachable"]:
                run = update["run"]
                if update["events"]:
                    after = update["events"][-1]["seq"]
            self.api_updates.put(update)
            passes += 1
            time.sleep(max(0.0, update["sent"] + API_POLL_S - time.time()))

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
            problem = update.get("problem")
            if self.api_up is not False or problem != self.api_problem:
                for feed in (self.changes, self.comms):
                    feed.add(None, f"{clock(taken)}  " + (problem or "scheduler API not reachable "
                                                          "(no run, or the port-forward is restarting)"))
            self.api_up, self.api_problem, self.machines, self.plant = False, problem, None, None
            return
        self.api_problem = None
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
            delay = None if update["history"] else shown_after(
                update["now"], event["at"], update["sent"], taken)
            self.take_event(event, delay, taken)
        if update["machines"] is not None:
            self.machines = update["machines"]
        if update["status"] is not None:
            self.plant = update["status"]
        self.changes.summary.set(self.delays.summary())

    def take_event(self, event, delay, taken):
        name, text, at = event["machine"], event["text"], event["at"] / 1000
        if event["kind"] == "state":
            before = self.states.get(name, "new")
            self.states[name] = text
            line = f"{clock(at)}  {name:<27} {before:<36} -> {text}"
            if delay is not None:
                late = self.delays.add(delay)
                line += f"   shown after {delay:.2f} s" + ("   LATE" if late else "")
            self.changes.add(name, line)
            if text.startswith("STOPPED"):
                self.stops.shown_stopped(name, event["at"], taken)
        else:
            arrow = f"scheduler -> {name}" if event["kind"] == "command" else f"{name} -> scheduler"
            self.comms.add(name, f"{clock(at)}  {arrow:<44} {text}   (Kafka)")
            if text.startswith("STOP_ACK"):
                self.stops.ack(name, event["at"])

    # -- showing the cluster --
    def show_cluster(self, snap):
        self.cluster = snap
        if "log" in snap:
            self.scheduler_log = snap["log"]
            self.show_scheduler_log()
        if "pod_log" in snap and snap["selected_pod"] == self.selected_pod:
            set_text(self.pod_text, snap["pod_log"] or "(no log)")
        if "events" in snap:
            set_text(self.events_text, snap["events"])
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
            exit_code = ((container.get("state") or {}).get("terminated") or {}).get("exitCode")
            if exit_code:  # Scheduler.produce exits 1 when any batch failed
                state += f" (exit code {exit_code}: some batches failed, or it crashed)"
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
                          f"service/backend-api:{API_PORT}): {self.api_problem or self.api.state}"
                          f"{traffic}{last}")

    def no_api_reason(self):
        """Why the table has no machine states. The API lives in the scheduler process,
        so it is gone once a run is over."""
        if self.api_problem:
            return "scheduler image too old for this dashboard"
        backend = self.cluster["backend"] if self.cluster else None
        if backend is None:
            return "no scheduler Pod: press New run"
        if backend["status"].get("phase") in ("Succeeded", "Failed"):
            return "run over: press New run"
        return "scheduler API not reachable"

    def work(self, pod, machine, api_up, now):
        """Work column text and row colour for one Pod."""
        if pod in self.frozen:
            return f"Frozen by the dashboard ({int(self.frozen[pod] - now)} s left)", "bad"
        if not api_up:
            return f"? ({self.no_api_reason()})", "idle"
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
            set_text(self.plant_text, "The scheduler API is not reachable: no scheduler "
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
        set_text(self.plant_text, "\n".join(lines), log=False)

    # -- user actions --
    def on_select(self, _event):
        selection = self.tree.selection()
        if selection and selection[0] not in TYPES:
            self.selected_pod = selection[0]
            self.pod_title.set(f"Log of {self.selected_pod} (last 300 lines)")
            set_text(self.pod_text, "loading...")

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
            status, body, answers, result = self.api.command(path)
            answered = time.time()
            line = (f"{clock(answered)}  {'scheduler -> dashboard':<44} {status or '-'} {result}"
                    f"   ({(answered - click) * 1000:.0f} ms)")
            stopping = [answer["machine"] for answer in answers if answer["status"] == "STOPPING"]

            def record():
                self.comms.add(machine, line)
                if timed and stopping:
                    self.stops.start(machine is None, stopping, click, answered, body["receivedAt"])
            self.later(record)
            return result
        self.do(label, send)

    def check_stops(self, now):
        for machine, text in self.stops.check(now):
            self.comms.add(machine, f"{clock(time.time())}  {text}")
            self.status.set(text)
            self.comms.summary.set(self.stops.summary())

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
