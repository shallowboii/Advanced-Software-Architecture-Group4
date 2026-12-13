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
  port 18080 to `service/backend-api` (port 8080), read 4 times a second. This
  gives every machine state change and Kafka message, what each machine works on,
  recovery states, and (every second) batches and inventory. It carries the
  operator STOP / resume. The dashboard does not use MQTT.
- **`kubectl`** every 3 seconds for the cluster itself: Pods, scaling, restarts,
  logs, events.

The API lives in the scheduler process, which runs round after round of
batches, so it answers 24/7. While the scheduler (re)starts, the table shows `?`
for the scheduler's view with the reason (no scheduler Pod, or a scheduler image
older than the dashboard), and the kubectl buttons keep working. The top bar
shows the round and that round's batches.

```text
dashboard --HTTP (kubectl port-forward)--> backend-api --> scheduler --Kafka--> machines
```

## What it shows

- **Machine table:** one row per Pod. It shows the Pod state, whether the
  scheduler hears the machine's heartbeats (joined), what it works on, and
  recovery states (quarantined, FLUSH sent, stopped by operator).
- **Scheduler log:** with filters for ERROR, heartbeat, recovery and finished.
- **Status changes:** every machine state change the scheduler reports
  (`IDLE -> STARTING (batch 3)`, `QUARANTINED`, `STOPPED`, ...), each with how
  long it took to reach the screen, and a running count: changes, how many were
  shown within 1 s, the slowest and the average.
- **Communication:** the dashboard's commands to the scheduler (HTTP request,
  answer, round trip), the scheduler's commands to the machines and their
  replies (Kafka: START, STOP, FLUSH, RUNNING, IDLE, ERROR, STOP_ACK), and the
  timing of every emergency stop. "Selected machine only" filters both feeds.
- **Plant state:** batches, inventory (Postgres), done counts, last START and
  ERROR (Redis), stopped and quarantined machines, last heartbeats.
- **Selected Pod's log and Kubernetes events** (last hour, local time).

The table and the feeds follow the API 4 times a second; the Pod columns and the
log tabs follow kubectl every 3 seconds.

### How the timings are measured

No clocks are compared: the laptop's and the cluster's may differ.

- **Status change shown after:** the scheduler stamps each change (`at`) and
  each answer to `/api/events` (`now`). The dashboard adds `now - at` (how old
  the change was when the scheduler answered) to the time from sending the
  request until the table and the feed are drawn. The real delay is at most
  this. Changes made before the dashboard connected are listed but not timed.
- **Emergency stop, click to safe state:** a machine sends its STOP_ACK after it
  has stopped, so its Kafka timestamp is when the safe state was reached. The
  dashboard adds the STOP request's round trip (click to answer, which covers
  click to arrival) to the time from the request's arrival (`receivedAt` in the
  answer) to the STOP_ACK. Both of those are cluster times. A stop of all
  machines counts until the last STOP_ACK. "Shown as Stopped" is measured on the
  laptop alone: click until the dashboard took the `STOPPED` state.

## What it can do

| Button | What happens |
|---|---|
| Start everything | `kubectl apply -k deploy` |
| Restart scheduler | `kubectl rollout restart deployment/backend`: a new scheduler process, batches from 1 again. Joined machines are reused; each gets a FLUSH first, so batches of the old scheduler are dropped. |
| Load images into minikube | `deploy/scripts/images.sh load-minikube` |
| + Add / - Remove instance | Scales the selected machine type's StatefulSet. |
| Restart selected Pod | Deletes the Pod. The scheduler sees it register again, and its batch fails with `RESTARTED`. |
| Operator STOP / resume | `POST /api/machines/NAME/stop` or `/resume`. The scheduler sends the Kafka STOP and answers at once: `STOPPING`, `ENABLED`, or why it refused. A STOP is timed (Communication tab). |
| EMERGENCY STOP ALL | `POST /api/machines/stop`, no confirmation. Every machine the scheduler knows fails its batch (`E_STOPPED`) and gets a STOP; timed until the last STOP_ACK. |
| Resume all | `POST /api/machines/resume`: every stopped machine that may resume (STOP_ACK in, heartbeating). The others answer `REFUSED: ...`. |
| Freeze heartbeats 20 s | Pauses the Pod's container. After 10 s the scheduler quarantines the machine, and it gets a FLUSH once it is back. |
| SHUT DOWN EVERYTHING | Asks first, then scales the scheduler Deployment and every machine to 0. Kafka, RabbitMQ, Redis and Postgres keep running. |

The freeze lasts 20 s on purpose. It must outlast the quarantine limit
(`HEARTBEAT_MISSED_LIMIT=2` heartbeats of 5 s = 10 s), and end before Kafka drops
the machine's consumer (45 s) and RabbitMQ drops its MQTT connection (90 s),
which the machine does not reopen. See [deploy/README.md](../deploy/README.md) for how recovery
works.

## The scheduler's API

JSON over HTTP on port 8080 of `service/backend-api`
(code: [ApiServer.java](../backend/src/main/java/api/ApiServer.java)). To call it
yourself during a run (in Windows PowerShell, type `curl.exe`):

```sh
kubectl -n beer-factory port-forward service/backend-api 8080:8080
curl localhost:8080/api/machines
curl localhost:8080/api/events
curl -X POST localhost:8080/api/machines/BOILING-0/stop
curl -X POST localhost:8080/api/machines/stop       # all machines
```

| Method | Path | Answer |
|---|---|---|
| GET | `/api/health` | `{"ok":true}` (the Pod's readiness probe) |
| GET | `/api/status` | scheduler, phase (`STARTING`, `WAITING_FOR_MACHINES`, `RUNNING`), sim hour, batches, inventory, Redis records |
| GET | `/api/machines` | every machine the scheduler has heard: `name`, `type`, `id`, `state`, `batch`, `heartbeatAgeS`, `lastFailure` |
| GET | `/api/events?run=R&after=N` | `{"run","now","events":[{"seq","at","kind","machine","text"}]}`: the events after `N`, or all of them if `R` is not the current run. `kind` is `command` (scheduler to machine on Kafka), `reply` (machine to scheduler) or `state` (the machine's new state, as `/api/machines` shows it). `at` and `now` are epoch ms; for a Kafka message `at` is when it was sent. The last 5000 are kept. |
| POST | `/api/machines/NAME/stop` | `200 {"machine","status":"STOPPING","receivedAt"}`, `404` unknown machine |
| POST | `/api/machines/NAME/resume` | `200 {"machine","status":"ENABLED","receivedAt"}`, `409` before the STOP_ACK or while the machine is silent |
| POST | `/api/machines/stop` | emergency stop of every machine the scheduler has heard: `200 {"machines":[{"machine","status"}],"receivedAt"}` |
| POST | `/api/machines/resume` | resume every stopped machine; one that may not resume yet has status `REFUSED: why` |

A machine `state` is one of `JOINING`, `IDLE`, `STARTING`, `WORKING`,
`QUARANTINED`, `FLUSHING`, `STOPPING` or `STOPPED`. `NAME` is the scheduler's
machine name, for example `BOILING-0` or `FERMENTATION_MATURATION-3`. A POST
answers `503` if the scheduler does not take it within 5 s (for example while
it is still connecting to Postgres); the command is then dropped.

## Code

| File | What it holds |
|---|---|
| `dashboard.py` | the window: layout, buttons, the two pollers and the 50 ms loop that draws what they read |
| `api.py` | the scheduler's API: the port-forward, requests, one poll pass, commands, machine state texts |
| `cluster.py` | kubectl: the cluster snapshot (Pods, StatefulSets, logs, events) and the cluster buttons |
| `timing.py` | status-change delays and emergency-stop times; no Tk |
| `widgets.py` | text boxes that keep the reader's place, and the Status changes / Communication feeds |

Tests for `timing.py` (standard library only):

```sh
python -m unittest discover -s dashboard
```
