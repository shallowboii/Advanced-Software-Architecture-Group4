# Beer factory

Deploying requires:
- Docker
- kubectl
- k3s OR minikube

All commands must be run from `src/beer_factory`.

## Minikube - Setup

```sh
minikube start -p beer-factory --cpus=4 --memory=6144
kubectl config use-context beer-factory

sh deploy/scripts/images.sh build
sh deploy/scripts/images.sh load-minikube
```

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

Use the same manifests for minikube and k3s:

```sh
kubectl apply -k deploy
kubectl -n beer-factory wait --for=condition=complete job/kafka-topics --timeout=600s
kubectl -n beer-factory rollout status statefulset \
  -l app.kubernetes.io/component=machine --timeout=600s
kubectl -n beer-factory wait --for=condition=Ready pod/backend --timeout=600s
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
kubectl -n beer-factory delete deployment mashing lautering boiling whirlpooling \
  filtering fermentation-maturation --ignore-not-found
kubectl apply -k deploy
```

The setup script also builds and loads the backend image. A plain `backend` Pod
starts the selected scheduler once RabbitMQ and Redis are reachable and all
Kafka topics exist.

## How machines join

Machines do not use Kafka until a scheduler accepts them:

1. A machine starts and sends MQTT heartbeats only (`Waiting for the scheduler
   to accept this machine...`).
2. The scheduler answers every heartbeat on `accept/<NAME>`, e.g.
   `accept/BOILING-1`.
3. The machine joins its Kafka topic (`Accepted; joining ...`). Once commands
   can reach it, it sends an IDLE status with message ID `joined` (`Joined ...;
   ready for work`), and the scheduler logs `boiling machine 1 joined`.
4. After 30 seconds without heartbeats the scheduler sends the machine no new
   work. A machine that sends `joined` again while it had a batch restarted;
   that batch fails instead of waiting forever.

So machines wait while no scheduler runs. A machine not accepted within 10
minutes exits, and Kubernetes restarts it. `StarScheduler` uses every machine
that joins, also ones added during a run. `GreedyScheduler` plans for one
machine of each type and 24 tanks up front: it waits until those have joined
and does not use extra machines.

To add a machine of any type, scale its StatefulSet, e.g. a second boiler
(`boiling-1`, machine ID 1):

```sh
kubectl -n beer-factory scale statefulset/boiling --replicas=2
```

Scaling back down stops the highest ordinal; Star stops sending it work after
30 seconds of silence. Each type supports up to 64 machines. Trade-offs and
known bugs: [machine discovery](../../docs/machine-discovery.md).

## Choose a scheduler

Edit the backend container arguments in `deploy/backend.yaml`:

```yaml
args: ["GreedyScheduler", "48"]
```

Use `StarScheduler` to choose Star and change the second argument for the batch
count (1 through 100). This overrides the image's default arguments.

The Pod uses `restartPolicy: Never`. A successful run ends with the Pod in
`Completed`; a failed run stays failed for inspection. Kubernetes does not
automatically launch another production run.

To start another run, or apply a changed scheduler, batch count, or timescale,
recreate the backend Pod after the current run has finished:

```sh
kubectl -n beer-factory delete pod backend --ignore-not-found
kubectl apply -k deploy
kubectl -n beer-factory logs -f pod/backend -c backend
```

Pod arguments and most configuration references are immutable. Recreating an
active backend loses its in-memory scheduling state and starts a new run.

## Simulation time

Edit the single `SECONDS_PER_SIM_HOUR` setting in `deploy/config/simulation.env`.
Kustomize injects it into all 29 controllers and the backend through `machine-config`:

| Value | Process speed | Fermentation + maturation |
| --- | --- | --- |
| `1` (default) | One simulated hour per real second | 336 real seconds |
| `60` | One simulated hour per real minute | 336 real minutes |
| `3600` | Real time | 336 real hours |

Values must be integers from 1 to 2147483647. This replaces the old build-time
`TIME_DIVISOR`; images do not need rebuilding when the setting changes. Recreate
the backend Pod as described above and apply the manifests to roll out the new
configuration. Do this while the plant is idle: controllers currently keep
active batch state only in memory.

For a host-run Java scheduler, first stop the backend Pod so only one scheduler
controls the machines. Load the same configuration before starting Java, with
the service port forwards below running:

```sh
set -a
. ./deploy/config/simulation.env
set +a
mvn -f backend/pom.xml compile exec:java -Dexec.args="6"
# Alternatively add -Dexec.mainClass=StarScheduler.
```

Schedulers convert simulated hours to real `duration_s` values for mocks. Real
controllers scale their own process clocks using the same environment variable.
MQTT heartbeats do not follow this setting. They are sent immediately on the
first update, then every **5 real seconds**, and the schedulers report a machine
as silent after **30 real seconds**, at any simulation speed.

## Access services

If you need to port forward a service outside of the cluster's network:

```sh
kubectl -n beer-factory port-forward service/rabbitmq 15672:15672 1883:1883 5672:5672
kubectl -n beer-factory port-forward service/kafka 9092:9092
kubectl -n beer-factory port-forward service/redis 6379:6379
```

## Check

```sh
kubectl -n beer-factory logs job/kafka-topics
kubectl -n beer-factory logs mashing-0 -c machine
kubectl -n beer-factory logs fermentation-maturation-23 -c machine
kubectl -n beer-factory logs pod/backend -c backend
kubectl -n beer-factory logs pod/backend -c wait-for-topics
kubectl -n beer-factory exec redis-0 -- redis-cli ping
kubectl -n beer-factory get events --sort-by=.lastTimestamp
```

## Rebuild

For minikube:

Rebuild while the factory is idle. Recreating the backend starts a new run.

```sh
sh deploy/scripts/images.sh build
sh deploy/scripts/images.sh load-minikube
kubectl -n beer-factory rollout restart statefulset -l app.kubernetes.io/component=machine
kubectl -n beer-factory delete pod backend --ignore-not-found
kubectl apply -k deploy
```

For k3s:
Re-run all the steps from k3s' Setup section.

If you changed topic configuration or bootstrap scripts:

```sh
kubectl -n beer-factory delete job kafka-topics --ignore-not-found
kubectl apply -k deploy
```

## Stop or remove

To stop everythng but keep data:

```sh
kubectl -n beer-factory delete pod backend --ignore-not-found
kubectl -n beer-factory delete deployments,statefulsets,jobs --all
```

You can then run `kubectl apply -k deploy` to resume the nodes.

To remove **everything**:

```sh
kubectl delete namespace beer-factory
```

## USEFUL COMMANDS

# Replace POD_NAME with a name from get pods
kubectl -n beer-factory describe pod POD_NAME

# Follow the mashing worker's output
kubectl -n beer-factory logs -f mashing-0 -c machine

# Read initialization results
kubectl -n beer-factory logs job/kafka-topics

# Run a command inside Redis
kubectl -n beer-factory exec redis-0 -- redis-cli pin
