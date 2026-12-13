"""Everything the dashboard does with kubectl: reading the cluster (Pods,
StatefulSets, the backend Pod, logs, events) and the cluster buttons (apply,
restart the scheduler, images, scale, shut down, freezing a container)."""
import concurrent.futures
import json
import os
import shutil
import subprocess

from timing import local_clock

NAMESPACE = "beer-factory"
MACHINES = "app.kubernetes.io/component=machine"
BACKEND = "app.kubernetes.io/component=backend"   # the scheduler Deployment's Pod
TYPES = ["mashing", "lautering", "boiling", "whirlpooling",
         "fermentation-maturation", "filtering"]
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # src/beer_factory
DEPLOY_DIR = os.path.join(PROJECT_DIR, "deploy")
MINIKUBE_PROFILE = os.environ.get("MINIKUBE_PROFILE", "beer-factory")
LOG_LINES = 500          # lines shown in each log tab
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


# ---- reading the cluster -------------------------------------------------------

def split_timestamps(log):
    """kubectl logs --timestamps -> [(UTC "YYYY-MM-DDTHH:MM:SS", line)]."""
    result = []
    for raw in log.splitlines():
        stamp, _, line = raw.partition(" ")
        result.append((stamp[:19], line))
    return result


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


def newest(pods):
    """The latest backend Pod, or None. While the Deployment replaces the scheduler,
    the old Pod may still be stopping next to the new one."""
    return max(pods, key=lambda pod: pod["metadata"]["creationTimestamp"], default=None)


def take_snapshot(selected_pod, tab):
    """What the window shows of the cluster, read in parallel (kubectl is slow)."""
    jobs = {
        "pods": lambda: kubectl_out("get", "pods", "-l", MACHINES, "-o", "json"),
        "sets": lambda: kubectl_out("get", "statefulsets", "-l", MACHINES, "-o", "json"),
        "backend": lambda: kubectl_out("get", "pods", "-l", BACKEND, "-o", "json"),
    }
    if tab == "Scheduler log":
        jobs["log"] = lambda: kubectl_out("logs", "deployment/backend", "-c", "backend", "--timestamps",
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
    snap["backend"] = newest(json.loads(snap["backend"] or '{"items": []}')["items"])
    if "log" in snap:
        snap["log"] = split_timestamps(snap["log"])
    snap["selected_pod"] = selected_pod
    return snap


# ---- the buttons -------------------------------------------------------------

def apply_all():
    return kubectl("apply", "-k", DEPLOY_DIR, timeout=120)[1]


def scale(machine_type, change):
    replicas = int(kubectl_out("get", "statefulset", machine_type,
                               "-o", "jsonpath={.spec.replicas}") or 0)
    replicas = min(64, max(0, replicas + change))
    return kubectl("scale", f"statefulset/{machine_type}", f"--replicas={replicas}")[1]


def restart_scheduler():
    """A new scheduler process: batch numbers start at 1 again. Machines stay."""
    return kubectl("rollout", "restart", "deployment/backend")[1]


def load_images():
    sh = shutil.which("sh")
    if sh is None:
        return "no 'sh' on PATH; run: sh deploy/scripts/images.sh load-minikube"
    r = subprocess.run([sh, "deploy/scripts/images.sh", "load-minikube"], cwd=PROJECT_DIR,
                       capture_output=True, text=True, creationflags=NO_WINDOW)
    return "images loaded" if r.returncode == 0 else r.stderr.strip()[-300:]


def shut_down():
    kubectl("scale", "deployment/backend", "--replicas=0")
    return kubectl("scale", "statefulset", "-l", MACHINES, "--replicas=0")[1]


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
