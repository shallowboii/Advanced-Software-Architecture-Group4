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

It needs no Python packages. It reaches RabbitMQ (MQTT) through its own
`kubectl port-forward` on local port 18830, and Redis and the logs through
`kubectl`.

## What it shows

- **Machine table:** one row per Pod. It shows the Pod state, whether the
  machine has joined (heartbeats on MQTT), what it is working on, and recovery
  states (quarantined, FLUSH sent, stopped).
- **Scheduler log:** with filters for ERROR, heartbeat, recovery and finished.
- **Heartbeats:** register, accept and heartbeat traffic, plus the scheduler's
  recovery steps.
- **Redis:** counters, last START and ERROR, quarantined and stopped machines.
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
| Operator STOP / resume | Publishes `stop NAME` or `resume NAME` on the MQTT topic `control`. |
| Freeze heartbeats 40 s | Pauses the Pod's container. After 30 s the scheduler quarantines the machine, and it gets a FLUSH once it is back. |
| SHUT DOWN EVERYTHING | Asks first, then deletes the scheduler Pod and scales every machine to 0. Kafka, RabbitMQ, Redis and Postgres keep running. |

The freeze lasts 40 s on purpose. After 45 s Kafka drops the machine's
consumer, and after 90 s RabbitMQ drops its MQTT connection, which the machine
does not reopen. See [deploy/README.md](../deploy/README.md) for how recovery
works.
