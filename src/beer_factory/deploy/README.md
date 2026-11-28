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

Build Docker images for the cluster:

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
kubectl -n beer-factory wait --for=condition=Available deployment \
  -l app.kubernetes.io/component=machine --timeout=600s
kubectl -n beer-factory rollout status statefulset/fermentation-maturation --timeout=600s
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

The scheduler is still run separately; these manifests do not package or start it.

## Simulation time

Edit the single `SECONDS_PER_SIM_HOUR` setting in `deploy/config/simulation.env`.
Kustomize injects it into all 29 controllers through `machine-config`:

| Value | Process speed | Fermentation + maturation |
| --- | --- | --- |
| `1` (default) | One simulated hour per real second | 336 real seconds |
| `60` | One simulated hour per real minute | 336 real minutes |
| `3600` | Real time | 336 real hours |

Values must be integers from 1 to 2147483647. This replaces the old build-time
`TIME_DIVISOR`; images do not need rebuilding when the setting changes. Apply the
manifests to roll out the new configuration. Do this while the plant is idle:
controllers currently keep active batch state only in memory.

When running a Java scheduler outside Kubernetes, load the same configuration
before starting it (with the service port forwards below running):

```sh
set -a
. ./deploy/config/simulation.env
set +a
mvn -f backend/src/scheduling/src/pom.xml compile exec:java -Dexec.args="6"
# Alternatively add -Dexec.mainClass=StarScheduler.
```

Schedulers convert simulated hours to real `duration_s` values for mocks. Real
controllers scale their own process clocks using the same environment variable.
MQTT heartbeats are sent immediately on the first update, then every **5 simulated
seconds**, with a **30-simulated-second** silence timeout. To convert either
duration to real seconds, multiply by `SECONDS_PER_SIM_HOUR / 3600`. At the default
scale of `1`, these are approximately 1.389 ms and 8.333 ms; at `3600`, they are
5 and 30 real seconds. Timers use subsecond precision; actual timing depends on
CPU scheduling and I/O latency. MQTT connection keep-alive and heartbeat payload
timestamps remain on real time.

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
kubectl -n beer-factory exec redis-0 -- redis-cli ping
kubectl -n beer-factory get events --sort-by=.lastTimestamp
```

## Rebuild

For minikube:

```sh
sh deploy/scripts/images.sh build
sh deploy/scripts/images.sh load-minikube
kubectl -n beer-factory rollout restart deployment -l app.kubernetes.io/component=machine
kubectl -n beer-factory rollout restart statefulset/fermentation-maturation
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
