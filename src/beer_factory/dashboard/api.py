"""The scheduler's HTTP API, through our own kubectl port-forward to
service/backend-api. Endpoints: dashboard/README.md. The API lives in the
scheduler process, so it answers only during a run."""
import collections
import http.client
import json
import subprocess
import time
import urllib.error
import urllib.request

from cluster import NAMESPACE, NO_WINDOW

API_PORT = 8080          # service/backend-api, the scheduler's HTTP API
API_LOCAL_PORT = 18080   # our own port-forward to it


def machine_name(pod):
    """Pod "fermentation-maturation-3" -> scheduler name "FERMENTATION_MATURATION-3"."""
    machine_type, _, index = pod.rpartition("-")
    return machine_type.replace("-", "_").upper() + "-" + index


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


class BackendApi:
    def __init__(self):
        self.forward = None
        self.state = "connecting..."
        self.last_answer = None  # time.time() of the last answer
        self.calls = 0           # answers so far, for the requests/s figure
        self.round_trip = None   # seconds the last request took

    def keep_forwarding(self):
        """Restart the port-forward whenever it ends: after "Restart scheduler" replaced
        the scheduler Pod, or while there is no scheduler Pod to forward to."""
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

    def read(self, run, after, with_status):
        """One pass of the poller: the events after event `after` (all of them if `run`
        is not the scheduler's run), then the machines (so they already show every
        listed change), and the status if asked. Returns what the window takes in."""
        sent = time.time()
        update = {"sent": sent, "reachable": False}
        code, page = self.call("GET", f"/api/events?run={run}&after={after}")
        if code == 200:
            # Another run (or our first answer): it lists all its events again.
            update.update(reachable=True, run=page["run"], now=page["now"],
                          events=page["events"], history=page["run"] != run,
                          machines=None, status=None)
            code, machines = self.call("GET", "/api/machines")
            if code == 200:
                update["machines"] = {machine["name"]: machine for machine in machines}
            if with_status:
                code, status = self.call("GET", "/api/status")
                if code == 200:
                    update["status"] = status
        elif code:  # it answers, but not this request
            update["problem"] = f"scheduler API answers {code} to /api/events: {page.get('error')}"
            if code == 404:
                update["problem"] += (" - the backend image is older than this dashboard; run "
                                      "images.sh build and load-minikube, then Restart scheduler")
        return update

    def command(self, path):
        """POSTs an operator command (stop / resume, one machine or all). Returns
        (HTTP status, answer, each machine's answer, the result in one line)."""
        status, body = self.call("POST", path)
        if status == 200:
            answers = body["machines"] if "machines" in body else [body]
            counts = collections.Counter(answer["status"] for answer in answers)
            result = ", ".join(f"{state} x{count}" if count > 1 else state
                               for state, count in counts.items()) or "no machine to " + path.rsplit("/", 1)[1]
        elif status:
            answers, result = [], f"refused ({status}): {body.get('error')}"
        else:
            answers, result = [], body["error"]
        return status, body, answers, result
