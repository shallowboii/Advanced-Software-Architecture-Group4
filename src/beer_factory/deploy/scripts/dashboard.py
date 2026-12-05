"""Tiny beer factory dashboard: machines, their instances, and the scheduler.

    python deploy/scripts/dashboard.py      then open http://localhost:8000

Needs only Python and kubectl pointed at the cluster. The page reloads itself
every 3 seconds.

- "Heartbeat sent": the dashboard listens to the MQTT heartbeats itself
  (through its own port-forward to RabbitMQ), so it works without a scheduler.
- "Scheduler saw": what the scheduler last recorded in Redis. If this falls
  behind, no scheduler is listening.
- + / - adds or removes an instance (only the highest number can be removed),
  "restart" kills one Pod, "New run" restarts only the scheduler.
"""
import hmac
import html
import json
import os
import re
import secrets
import socket
import struct
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs

NAMESPACE = "beer-factory"
MACHINES = "app.kubernetes.io/component=machine"
TYPES = ["mashing", "lautering", "boiling", "whirlpooling", "filtering",
         "fermentation-maturation"]
DEPLOY_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MQTT_LOCAL_PORT = 18830  # our own port-forward to RabbitMQ's MQTT port
SILENT_S = 30            # the schedulers' silence limit

# Only our own page knows this, so other websites cannot press the buttons.
TOKEN = secrets.token_urlsafe(32)

forward = None     # our kubectl port-forward process
heard = {}         # heartbeat name, e.g. BOILING-1 -> when we last heard it
mqtt_state = "connecting..."


def kubectl(*args, stdin=None):
    result = subprocess.run(["kubectl", "-n", NAMESPACE, *args], input=stdin,
                            capture_output=True, text=True, timeout=60)
    return result.stdout.strip()


# ---- MQTT: listen to the heartbeats ourselves -----------------------------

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


def listen_for_heartbeats():
    global mqtt_state, forward
    while True:
        try:
            if forward is None or forward.poll() is not None:
                forward = subprocess.Popen(
                    ["kubectl", "-n", NAMESPACE, "port-forward", "service/rabbitmq",
                     f"{MQTT_LOCAL_PORT}:1883"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                time.sleep(3)
            with socket.create_connection(("127.0.0.1", MQTT_LOCAL_PORT), timeout=5) as sock:
                client_id = "dashboard-" + secrets.token_hex(4)
                # CONNECT: MQTT 3.1.1, clean session, user + password, no keep-alive
                sock.sendall(mqtt_packet(0x10, b"\x00\x04MQTT\x04\xc2\x00\x00"
                                         + mqtt_string(client_id) + mqtt_string("admin")
                                         + mqtt_string("admin123")))
                # SUBSCRIBE to "heartbeat", QoS 0
                sock.sendall(mqtt_packet(0x82, b"\x00\x01" + mqtt_string("heartbeat") + b"\x00"))
                sock.settimeout(None)
                mqtt_state = "connected"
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
                    if header >> 4 == 3:  # PUBLISH
                        topic_end = 2 + struct.unpack("!H", body[:2])[0]
                        payload = body[topic_end + (2 if header & 6 else 0):]
                        name = payload[4:36].rstrip(b"\0").decode(errors="replace")
                        heard[name] = time.time()
        except Exception as error:
            mqtt_state = f"not connected ({error}); retrying"
            time.sleep(3)


# ---- the page --------------------------------------------------------------

def scheduler_saw():
    """Heartbeat name -> Unix time, as the scheduler recorded it in Redis."""
    words = kubectl("exec", "redis-0", "--", "redis-cli",
                    "hgetall", "brewery:heartbeat").split()
    return {name: int(t) for name, t in zip(words[::2], words[1::2]) if t.isdigit()}


def ago(when, now):
    if when is None:
        return "<td class=late>never</td>"
    seconds = int(now - when)
    return f"<td class={'late' if seconds > SILENT_S else 'ok'}>{seconds} s ago</td>"


def status_of(pod):
    if pod["metadata"].get("deletionTimestamp"):
        return "Stopping"
    containers = pod["status"].get("containerStatuses") or [{}]
    if containers[0].get("ready"):
        return "Ready"
    phase = pod["status"].get("phase", "?")
    return "Starting" if phase == "Running" else phase


def button(label, action, css="", **fields):
    hidden = "".join(f'<input type="hidden" name="{k}" value="{html.escape(v)}">'
                     for k, v in fields.items())
    return (f'<form method="post" action="/action" class="inline">'
            f'<input type="hidden" name="token" value="{TOKEN}">'
            f'<input type="hidden" name="action" value="{action}">{hidden}'
            f'<button class="{css}">{label}</button></form>')


def page():
    pods = json.loads(kubectl("get", "pods", "-l", MACHINES, "-o", "json") or '{"items": []}')
    saw = scheduler_saw()
    scheduler = kubectl("get", "pod", "backend", "-o", "jsonpath={.status.phase}") or "not running"
    log = kubectl("logs", "pod/backend", "-c", "backend", "--tail=25") or "(no log)"
    now = time.time()

    sections = []
    for machine_type in TYPES:
        instances = [p for p in pods["items"]
                     if p["metadata"]["labels"].get("app.kubernetes.io/name") == machine_type]
        rows = []
        for pod in sorted(instances, key=lambda p: int(p["metadata"]["name"].rsplit("-", 1)[1])):
            name = pod["metadata"]["name"]
            machine_id = name.rsplit("-", 1)[1]
            heartbeat_name = machine_type.upper().replace("-", "_") + "-" + machine_id
            restarts = (pod["status"].get("containerStatuses") or [{}])[0].get("restartCount", 0)
            rows.append(f"<tr><td>{html.escape(name)}</td><td>{machine_id}</td>"
                        f"<td>{status_of(pod)}</td><td>{restarts}</td>"
                        + ago(heard.get(heartbeat_name), now)
                        + ago(saw.get(heartbeat_name), now)
                        + f"<td>{button('restart', 'restart', pod=name)}</td></tr>")
        sections.append(
            f"<h2>{machine_type} ({len(rows)}) "
            + button("+ add", "add", type=machine_type)
            + button("&minus; remove last", "remove", type=machine_type) + "</h2>"
            + "<table><tr><th>Pod</th><th>ID</th><th>Status</th><th>Restarts</th>"
              "<th>Heartbeat sent</th><th>Scheduler saw</th><th></th></tr>"
            + "".join(rows) + "</table>")

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8">
<script>
  // Reload every 3 s, but never while a button press is being sent.
  let pressed = false;
  document.addEventListener("submit", e => {{ if (!e.defaultPrevented) pressed = true; }});
  setInterval(() => {{ if (!pressed) location.replace("/"); }}, 3000);
</script>
<title>Beer factory</title>
<style>
  body {{ font-family: sans-serif; margin: 2em; }}
  .columns {{ display: flex; gap: 3em; align-items: flex-start; }}
  table {{ border-collapse: collapse; }}
  td, th {{ border: 1px solid #ccc; padding: 3px 10px; text-align: left; }}
  .ok {{ color: green; }}  .late {{ color: red; }}
  .inline {{ display: inline; margin-left: 0.5em; }}
  pre {{ background: #111; color: #ddd; padding: 1em; font-size: 12px;
         max-width: 60em; white-space: pre-wrap; }}
  .shutdown {{ background: #d00; color: white; font-size: 2em; font-weight: bold;
               padding: 0.6em 2em; border: none; border-radius: 8px; cursor: pointer; }}
</style></head><body>
<h1>Beer factory</h1>
<p>Scheduler (backend Pod): <b>{html.escape(scheduler)}</b>
   {button("New run (restart the scheduler)", "new-run")}
   {button("Start everything (kubectl apply)", "start")}<br>
   Heartbeat listener: {html.escape(mqtt_state)}</p>
<form method="post" action="/action"
      onsubmit="return confirm('Stop the scheduler and all machines?')">
  <input type="hidden" name="token" value="{TOKEN}">
  <input type="hidden" name="action" value="shutdown">
  <button class="shutdown">SHUT DOWN EVERYTHING</button>
</form>
<div class="columns">
  <div>{''.join(sections)}</div>
  <div><h2>Scheduler log (last 25 lines)</h2><pre>{html.escape(log)}</pre></div>
</div>
</body></html>"""


# ---- the buttons -------------------------------------------------------------

def scale(machine_type, change):
    replicas = int(kubectl("get", "statefulset", machine_type,
                           "-o", "jsonpath={.spec.replicas}") or 0)
    kubectl("scale", f"statefulset/{machine_type}",
            f"--replicas={min(64, max(0, replicas + change))}")


def new_run():
    """Recreate only the backend Pod, so added or removed instances stay."""
    kubectl("delete", "pod", "backend", "--ignore-not-found")
    manifests = subprocess.run(["kubectl", "kustomize", DEPLOY_DIR],
                               capture_output=True, text=True).stdout
    for doc in manifests.split("\n---\n"):
        if re.search(r"^kind: Pod$", doc, re.M) and re.search(r"^  name: backend$", doc, re.M):
            kubectl("apply", "-f", "-", stdin=doc)


def act(form):
    action = form.get("action", "")
    machine_type = form.get("type", "")
    pod = form.get("pod", "")
    if action in ("add", "remove") and machine_type in TYPES:
        scale(machine_type, 1 if action == "add" else -1)
    elif action == "restart" and re.fullmatch(r"[a-z-]+-\d+", pod):
        kubectl("delete", "pod", pod, "--wait=false")
    elif action == "new-run":
        new_run()
    elif action == "start":
        subprocess.run(["kubectl", "apply", "-k", DEPLOY_DIR], capture_output=True)
    elif action == "shutdown":
        kubectl("delete", "pod", "backend", "--ignore-not-found", "--wait=false")
        kubectl("scale", "statefulset", "-l", MACHINES, "--replicas=0")


class Handler(BaseHTTPRequestHandler):
    def host_ok(self):
        """Other websites can point their own names at 127.0.0.1; refuse them."""
        if self.headers.get("Host", "") in ("localhost:8000", "127.0.0.1:8000"):
            return True
        self.send_error(403)
        return False

    def do_GET(self):
        if not self.host_ok():
            return
        body = page().encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if not self.host_ok():
            return
        length = int(self.headers.get("Content-Length") or 0)
        form = {k: v[0] for k, v in parse_qs(self.rfile.read(length).decode()).items()}
        if self.path != "/action" or not hmac.compare_digest(form.get("token", ""), TOKEN):
            self.send_error(403)
            return
        act(form)
        self.send_response(303)
        self.send_header("Location", "/")
        self.end_headers()

    def log_message(self, *args):
        pass  # keep the terminal quiet


if __name__ == "__main__":
    threading.Thread(target=listen_for_heartbeats, daemon=True).start()
    print("Dashboard on http://localhost:8000 (Ctrl+C to stop)")
    try:
        HTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if forward is not None:
            forward.terminate()
