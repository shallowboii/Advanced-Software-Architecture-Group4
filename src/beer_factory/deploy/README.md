# Beer factory

Deploying requires:
- Docker
- kubectl
- k3s OR minikube

All commands must be run from `src/beer_factory`. They work in bash and in
PowerShell, because each command is on one line: PowerShell does not continue
a line with `\` (it would pass `\` to the command as an argument). On Windows:
- the `sh` scripts need an `sh` on the PATH, for example Git Bash's;
- in Windows PowerShell, type `curl.exe`: plain `curl` is `Invoke-WebRequest`.

## Minikube - Setup

```sh
minikube start -p beer-factory --cpus=4 --memory=6144
kubectl config use-context beer-factory

sh deploy/scripts/images.sh build
sh deploy/scripts/images.sh load-minikube
```

`build` must come first: `load-minikube` copies the images already in Docker
into minikube and prints nothing when it works. Check with
`minikube -p beer-factory image ls`.

## K3s - Setup

Build the controller and backend Docker images for the cluster:

```sh
PLATFORM=linux/amd64 sh deploy/scripts/images.sh build
sh deploy/scripts/images.sh save /tmp/beer-factory-images.tar
```

Import the archive on your cluster's nodes:

```sh
sudo k3s ctr images import /tmp/beer-factory-images.tar
```

## Deploy

### Install operators
Your cluster must be running already.

Install CloudNativePG's Resources:
```sh
kubectl apply --server-side -f https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/main/releases/cnpg-1.31.0-rc1.yaml
kubectl -n cnpg-system rollout status deployment/cnpg-controller-manager --timeout=5m
```

The second command waits until the operator runs; until then it rejects the
factory's Postgres `Cluster`.

### Start

Use the same manifests for minikube and k3s:

```sh
kubectl apply -k deploy
kubectl -n beer-factory wait --for=condition=complete job/kafka-topics --timeout=600s
kubectl -n beer-factory rollout status statefulset -l app.kubernetes.io/component=machine --timeout=600s
kubectl -n beer-factory rollout status deployment/backend --timeout=600s
```

The backend is Ready once the scheduler's HTTP API answers (its readiness
probe calls `/api/health`). Then watch and operate the factory from the
dashboard ([dashboard/README.md](../dashboard/README.md)):

```sh
python dashboard/dashboard.py
```

Every machine type is a StatefulSet: `mashing`, `lautering`, `boiling`,
`whirlpooling` and `filtering` with one Pod each, and `fermentation-maturation`
with 24 tanks. Pod ordinals supply stable, zero-based machine IDs, e.g.
`boiling-0` or `fermentation-maturation-23`. Every machine has its own Kafka
consumer group and MQTT client ID. Startup is ordered to limit concurrent Kafka
CLI initialization on small nodes.

If upgrading from the older manifests, remove their Deployments first, so two
processes cannot claim the same machine ID:

```sh
kubectl -n beer-factory delete deployment mashing lautering boiling whirlpooling filtering fermentation-maturation --ignore-not-found
kubectl apply -k deploy
```

The scheduler used to be a plain `backend` Pod. Delete that once, before or
after applying, so it does not run next to the Deployment:

```sh
kubectl -n beer-factory delete pod backend --ignore-not-found
```

The setup script also builds and loads the backend image. The `backend`
Deployment (1 replica, `Recreate`) starts the selected scheduler once RabbitMQ
and Redis are reachable and all Kafka topics exist. It runs round after round
of batches and never exits (`ROUNDS: "0"`, see
[backend/README.md](../backend/README.md#rounds-247)); Kubernetes restarts it if
it crashes.

## How machines join

Machines do not use Kafka until a scheduler accepts them:

1. A machine starts and publishes on the MQTT topic `register` every 5 seconds
   (`Waiting for the scheduler to accept this machine...`).
2. The scheduler answers each register on `accept/<NAME>`, e.g.
   `accept/BOILING-1`.
3. The machine joins its Kafka topic (`Accepted; joining ...`). Once commands
   can reach it (`Joined ...; ready for work`), it stops registering and sends
   heartbeats on `heartbeat` instead. A machine that heartbeats has joined: the
   scheduler logs `heartbeat: first one from BOILING-1` and may send it work.
4. After 10 seconds (2 missed heartbeats) the machine is quarantined: its batch
   fails and it gets work again only after a FLUSH (see "Machine failure and
   recovery"). A machine that registers again restarted; a batch it still had
   fails with `RESTARTED` instead of waiting forever.

So machines wait while no scheduler runs, and a new scheduler ("new run") finds
running machines through their heartbeats. A machine not accepted within 10
minutes exits, and Kubernetes restarts it. Both schedulers start their clock
only once the planned machines (one of each type and 24 tanks) heartbeat, so
makespans stay comparable. `StarScheduler` also uses machines added later;
`GreedyScheduler` keeps its plan and does not use extra machines.

To add a machine of any type, scale its StatefulSet, e.g. a second boiler
(`boiling-1`, machine ID 1):

```sh
kubectl -n beer-factory scale statefulset/boiling --replicas=2
```

Scaling back down stops the highest ordinal; after 10 seconds of silence the
scheduler quarantines it (`brewery:stale_machines`), and the run still ends.
Each type supports up to 64 machines. Trade-offs and
known bugs: [machine discovery](../../docs/machine-discovery.md).

## Choose a scheduler

Edit the backend container arguments in `deploy/backend.yaml`:

```yaml
args: ["scheduler.GreedyScheduler", "48"]
```

Use `scheduler.StarScheduler` to choose Star and change the second argument for the
batches per round (1 through 100). This overrides the image's default arguments.

`kubectl apply -k deploy` replaces the scheduler with the changed one. To start
again at batch 1 without a change:

```sh
kubectl -n beer-factory rollout restart deployment/backend
kubectl -n beer-factory logs -f deployment/backend -c backend
```

Batches in flight are lost; the new scheduler FLUSHes every machine first.

## Simulation time

Edit the single `SECONDS_PER_SIM_HOUR` setting in `deploy/config/simulation.env`.
Kustomize injects it into all 29 controllers and the backend through `machine-config`:

| Value | Process speed | Fermentation + maturation |
| --- | --- | --- |
| `1` (default) | One simulated hour per real second | 336 real seconds |
| `60` | One simulated hour per real minute | 336 real minutes |
| `3600` | Real time | 336 real hours |

## Machine failure and recovery

In `deploy/config/simulation.env`, injected through `machine-config`:

```dotenv
# Timeout = missed heartbeats * 5 real seconds, independent of simulation speed.
HEARTBEAT_MISSED_LIMIT=2
```

Apply changes with `kubectl apply -k deploy` (see Choose a scheduler).

```text
Timeout           -> save TYPE-ID in Redis; fail active batch; block machine
Heartbeat returns -> FLUSH
IDLE after FLUSH  -> remove Redis marker; allow new work
```

Inspect pending machines:

```sh
kubectl -n beer-factory exec redis-0 -- redis-cli SMEMBERS brewery:stale_machines
# Example members: BOILING-0, FERMENTATION_MATURATION-23
```

Operator STOP: a POST to the scheduler's HTTP API (`service/backend-api`, port
8080, only during a run). The scheduler fails the machine's batch, sends STOP on
Kafka and blocks the machine until it is resumed. Resume is refused (`409`)
until the STOP_ACK has arrived and the machine heartbeats. A stopped machine
keeps the run from ending.

```sh
kubectl -n beer-factory port-forward service/backend-api 8080:8080
curl -X POST localhost:8080/api/machines/BOILING-0/stop     # {"machine":"BOILING-0","status":"STOPPING","receivedAt":...}
curl -X POST localhost:8080/api/machines/BOILING-0/resume   # {"machine":"BOILING-0","status":"ENABLED","receivedAt":...}
curl -X POST localhost:8080/api/machines/stop               # emergency stop of every machine
curl -X POST localhost:8080/api/machines/resume             # every stopped machine that may resume
```

```text
stop BOILING-0    -> operator: stop BOILING-0 -> STOPPING; control: BOILING-0 STOP sent
STOP_ACK          -> control: BOILING-0 STOP_ACK received; stopped
resume BOILING-0  -> operator: resume BOILING-0 -> ENABLED
stop all          -> operator: stop all -> 29 machines; a STOP sent to each
```

All endpoints are listed in [dashboard/README.md](../dashboard/README.md#the-schedulers-api).

Try both paths from the dashboard (select a Pod, then "Simulate"):
- **Operator STOP / Operator resume** call the API. **EMERGENCY STOP ALL** and
  **Resume all** do it for every machine. The Communication tab times each stop
  from the click to the machine's STOP_ACK (its safe state).
- **Freeze heartbeats 20 s** pauses the Pod's container inside minikube (`docker
  pause`), so the machine is quarantined after 10 s and gets a FLUSH once it is
  unpaused. It is unpaused after 20 s on purpose: the machine does not reconnect
  to MQTT after 90 s of silence, and Kafka drops its consumer after 45 s.

## Access services

If you need to port forward a service outside of the cluster's network:

```sh
kubectl -n beer-factory port-forward service/rabbitmq 15672:15672 1883:1883 5672:5672
kubectl -n beer-factory port-forward service/kafka 9092:9092
kubectl -n beer-factory port-forward service/redis 6379:6379
kubectl -n beer-factory port-forward service/backend-api 8080:8080   # only during a run
```

## Check

```sh
kubectl -n beer-factory logs job/kafka-topics
kubectl -n beer-factory logs mashing-0 -c machine
kubectl -n beer-factory logs fermentation-maturation-23 -c machine
kubectl -n beer-factory logs deployment/backend -c backend
kubectl -n beer-factory logs deployment/backend -c wait-for-topics
kubectl -n beer-factory exec redis-0 -- redis-cli ping
kubectl -n beer-factory get events --sort-by=.lastTimestamp
```

## Rebuild

For minikube:

Restarting the machines fails the batches they work on, so rebuild them while
the factory is idle. Restarting the backend starts a new scheduler with the new
image (the scheduler and its API) at batch 1.

```sh
sh deploy/scripts/images.sh build
sh deploy/scripts/images.sh load-minikube
kubectl -n beer-factory rollout restart statefulset -l app.kubernetes.io/component=machine
kubectl -n beer-factory rollout restart deployment/backend
```

For k3s:
Re-run all the steps from k3s' Setup section.

If you changed topic configuration or bootstrap scripts:

```sh
kubectl -n beer-factory delete job kafka-topics --ignore-not-found
kubectl apply -k deploy
```

## Stop or remove

To stop everything but keep data:

```sh
kubectl -n beer-factory delete deployments,statefulsets,jobs --all
```

You can then run `kubectl apply -k deploy` to resume the nodes.

To remove **everything**:

```sh
kubectl delete namespace beer-factory
```

## Useful commands

```sh
# Replace POD_NAME with a name from get pods
kubectl -n beer-factory describe pod POD_NAME

# Follow the mashing worker's output
kubectl -n beer-factory logs -f mashing-0 -c machine

# Read initialization results
kubectl -n beer-factory logs job/kafka-topics

# Run a command inside Redis
kubectl -n beer-factory exec redis-0 -- redis-cli ping

# Ask the scheduler's API (during a run, with the backend-api port-forward open)
curl localhost:8080/api/status
curl localhost:8080/api/machines
```
