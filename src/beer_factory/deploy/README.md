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

### Install operators
Your cluster must be running already.

Install CloudNativePG's Resources:
```sh
kubectl apply --server-side -f \
    https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/main/releases/cnpg-1.31.0-rc1.yaml
````

### Start

Use the same manifests for minikube and k3s:

```sh
kubectl apply -k deploy
kubectl -n beer-factory wait --for=condition=complete job/kafka-topics --timeout=600s
kubectl -n beer-factory wait --for=condition=Available deployment \
  -l app.kubernetes.io/component=machine --timeout=600s
kubectl -n beer-factory rollout status statefulset/fermentation-maturation --timeout=600s
kubectl -n beer-factory wait --for=condition=Ready pod/backend --timeout=600s
```

The cluster contains five single-machine Deployments and 24 tank Pods in the
`fermentation-maturation` StatefulSet. Pod ordinals supply stable, zero-based
machine IDs: `fermentation-maturation-0` through `fermentation-maturation-23`.
Every tank has its own Kafka consumer group and MQTT client ID. Tank startup is
ordered to limit concurrent Kafka CLI initialization on small nodes.

If upgrading the previous single-tank deployment, remove its controller before
applying these manifests, so two processes cannot claim tank ID 0:

```sh
kubectl -n beer-factory delete deployment fermentation-maturation --ignore-not-found
kubectl apply -k deploy
```

The setup script also builds and loads the backend image. A plain `backend` Pod
starts the selected scheduler after RabbitMQ and Redis are reachable, all Kafka
topics exist, and all 29 machine consumers have partition assignments.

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
MQTT heartbeats are sent immediately on the first update, then every **5 real
seconds**, independently of simulation speed.

## Machine failure and recovery

In `deploy/config/simulation.env`, injected through `machine-config`:

```dotenv
# Timeout = missed heartbeats * 5 real seconds, independent of simulation speed.
HEARTBEAT_MISSED_LIMIT=6
```

Apply changes while idle using the backend Pod recreation steps above.

```text
Timeout           -> save TYPE-ID in Redis; fail active batch; block machine
Heartbeat returns -> FLUSH
IDLE after FLUSH  -> remove Redis marker; allow new work
```

Pending flushes survive scheduler restarts; batch scheduling state does not.
Redis recovery errors stop production. The scheduler waits for pending cleanup
before exiting.

Inspect pending machines:

```sh
kubectl -n beer-factory exec redis-0 -- redis-cli SMEMBERS brewery:stale_machines
# Example members: BOILING-0, FERMENTATION_MATURATION-23
```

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
kubectl -n beer-factory logs deployment/mashing -c machine
kubectl -n beer-factory logs fermentation-maturation-23 -c machine
kubectl -n beer-factory logs pod/backend -c backend
kubectl -n beer-factory logs pod/backend -c wait-for-machines
kubectl -n beer-factory exec redis-0 -- redis-cli ping
kubectl -n beer-factory get events --sort-by=.lastTimestamp
```

## Rebuild

For minikube:

Rebuild while the factory is idle. Recreating the backend starts a new run.

```sh
sh deploy/scripts/images.sh build
sh deploy/scripts/images.sh load-minikube
kubectl -n beer-factory rollout restart deployment -l app.kubernetes.io/component=machine
kubectl -n beer-factory rollout restart statefulset/fermentation-maturation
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
kubectl -n beer-factory logs -f deployment/mashing -c machine

# Read initialization results
kubectl -n beer-factory logs job/kafka-topics

# Run a command inside Redis
kubectl -n beer-factory exec redis-0 -- redis-cli pin
