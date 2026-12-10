# Operator dashboard

A desktop window (Tkinter) for watching and testing the factory running in
minikube. It runs on your laptop, is not deployed to the cluster, and the
scheduler does not depend on it.

```sh
python dashboard/dashboard.py
```

## Needs

- Python 3.8+ with Tkinter (included in the python.org Windows installer)
- `kubectl` pointed at the cluster (namespace `beer-factory`)
- For "Freeze heartbeats": `minikube` (profile `beer-factory`, or set `MINIKUBE_PROFILE`)
- For "Load images into minikube": `sh` (for example Git Bash)

It needs no Python packages. It has two sources:

- **The scheduler's HTTP API**, through its own `kubectl port-forward` from local
  port 18080 to `service/backend-api` (port 8080). This gives what each machine
  works on, recovery states, batches and inventory, and it carries the operator
  STOP / resume. The dashboard does not use MQTT.
- **`kubectl`** for the cluster itself: Pods, scaling, restarts, logs, events.

The API lives in the scheduler process, so it answers only while a run is
going. Between runs the table shows `?` for the scheduler's view, and the
kubectl buttons keep working.

```text
dashboard --HTTP (kubectl port-forward)--> backend-api --> scheduler --Kafka--> machines
```

## What it shows

- **Machine table:** one row per Pod. It shows the Pod state, whether the
  scheduler hears the machine's heartbeats (joined), what it works on, and
  recovery states (quarantined, FLUSH sent, stopped by operator).
- **Scheduler log:** with filters for ERROR, heartbeat, recovery and finished.
- **Events:** machine state changes the scheduler reports (a machine joining,
  quarantined, FLUSHed, stopped, resumed) and the answers to operator commands.
  Routine Starting/Working/Idle changes are in the Scheduler log.
- **Plant state:** batches, inventory (Postgres), done counts, last START and
  ERROR (Redis), stopped and quarantined machines, last heartbeats.
- **Selected Pod's log and Kubernetes events.**

The window refreshes every 3 seconds.

## What it can do

| Button | What happens |
|---|---|
| Start everything | `kubectl apply -k deploy` |
| New run | Restarts the scheduler Pod. Joined machines are reused. |
| Load images into minikube | `deploy/scripts/images.sh load-minikube` |
| + Add / - Remove instance | Scales the selected machine type's StatefulSet. |
| Restart selected Pod | Deletes the Pod. The scheduler sees it register again, and its batch fails with `RESTARTED`. |
| Operator STOP / resume | `POST /api/machines/NAME/stop` or `/resume`. The scheduler sends the Kafka STOP and answers at once: `STOPPING`, `ENABLED`, or why it refused. |
| Freeze heartbeats 20 s | Pauses the Pod's container. After 10 s the scheduler quarantines the machine, and it gets a FLUSH once it is back. |
| SHUT DOWN EVERYTHING | Asks first, then deletes the scheduler Pod and scales every machine to 0. Kafka, RabbitMQ, Redis and Postgres keep running. |

The freeze lasts 20 s on purpose. It must outlast the quarantine limit
(`HEARTBEAT_MISSED_LIMIT=2` heartbeats of 5 s = 10 s), and end before Kafka drops
the machine's consumer (45 s) and RabbitMQ drops its MQTT connection (90 s),
which the machine does not reopen. See [deploy/README.md](../deploy/README.md) for how recovery
works.

## The scheduler's API

JSON over HTTP on port 8080 of `service/backend-api`
(code: [ApiServer.java](../backend/src/main/java/ApiServer.java)). To call it
yourself during a run (in Windows PowerShell, type `curl.exe`):

```sh
kubectl -n beer-factory port-forward service/backend-api 8080:8080
curl localhost:8080/api/machines
curl -X POST localhost:8080/api/machines/BOILING-0/stop
```

| Method | Path | Answer |
|---|---|---|
| GET | `/api/health` | `{"ok":true}` (the Pod's readiness probe) |
| GET | `/api/status` | scheduler, phase (`STARTING`, `WAITING_FOR_MACHINES`, `RUNNING`), sim hour, batches, inventory, Redis records |
| GET | `/api/machines` | every machine the scheduler has heard: `name`, `type`, `id`, `state`, `batch`, `heartbeatAgeS`, `lastFailure` |
| POST | `/api/machines/NAME/stop` | `200 {"machine","status":"STOPPING"}`, `404` unknown machine |
| POST | `/api/machines/NAME/resume` | `200 {"machine","status":"ENABLED"}`, `409` before the STOP_ACK or while the machine is silent |

A machine `state` is one of `JOINING`, `IDLE`, `STARTING`, `WORKING`,
`QUARANTINED`, `FLUSHING`, `STOPPING` or `STOPPED`. `NAME` is the scheduler's
machine name, for example `BOILING-0` or `FERMENTATION_MATURATION-3`. A POST
answers `503` if the scheduler does not take it within 5 s (for example while
it is still connecting to Postgres); the command is then dropped.
