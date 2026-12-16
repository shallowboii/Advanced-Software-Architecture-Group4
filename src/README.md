# Running the beer factory

The whole factory runs on Kubernetes: six machine types (C), the scheduler
(Java), Kafka, RabbitMQ (MQTT), Redis and PostgreSQL. This page is the short
path to a running factory on minikube. Every step is explained in more detail
in [beer_factory/deploy/README.md](beer_factory/deploy/README.md).

## What is where

| Folder | Contents | Details |
|---|---|---|
| `beer_factory/mashing`, `lautering`, `boiling`, `whirlpooling`, `filtering`, `fermentation_maturation` | The machine controllers (C), one Docker image each | each folder's README |
| `beer_factory/machine_commons` | Shared C libraries: Kafka (commands) and MQTT (heartbeats, joining) | |
| `beer_factory/backend` | The scheduler (Greedy or Star), its HTTP API and the mock machines (Java) | [backend/README.md](beer_factory/backend/README.md) |
| `beer_factory/dashboard` | The operator dashboard, a desktop window (Python, Tkinter) | [dashboard/README.md](beer_factory/dashboard/README.md) |
| `beer_factory/deploy` | Kubernetes manifests and the image script | [deploy/README.md](beer_factory/deploy/README.md) |
| `docs` | Design notes, e.g. how machines join | |

## You need

- Docker
- minikube and kubectl
- `sh` on the PATH (on Windows: Git Bash's)
- Python 3.8+ with Tkinter, for the dashboard only

## Run it

All commands run from `src/beer_factory`.

1. Start a cluster and build the seven images into it (the first build takes a few minutes):

   ```sh
   minikube start -p beer-factory --cpus=4 --memory=6144
   kubectl config use-context beer-factory
   sh deploy/scripts/images.sh build
   sh deploy/scripts/images.sh load-minikube
   ```

2. Install the PostgreSQL operator (once per cluster) and wait for it:

   ```sh
   kubectl apply --server-side -f https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/main/releases/cnpg-1.31.0-rc1.yaml
   kubectl -n cnpg-system rollout status deployment/cnpg-controller-manager --timeout=5m
   ```

3. Deploy the factory. The scheduler starts producing once every machine has joined:

   ```sh
   kubectl apply -k deploy
   ```

4. Watch it, either in the dashboard or in the scheduler's log:

   ```sh
   python dashboard/dashboard.py
   kubectl -n beer-factory logs -f pod/backend -c backend
   ```

By default one simulated hour is one real second, so a run takes minutes, not
weeks. At the end the log prints a summary line:
`Actual: <hours> hours, batches started: <n>, failed batches: <n>`.

## Change the run

- **Scheduler and number of batches:** `args` in `deploy/backend.yaml`,
  default `["scheduler.StarScheduler", "48"]`. Use `scheduler.GreedyScheduler`
  for Greedy.
- **Start a new run:** the scheduler stops after its run. Start another with
  `kubectl -n beer-factory delete pod backend` followed by `kubectl apply -k deploy`
  (or the dashboard's "New run" button).
- **Simulation speed:** `SECONDS_PER_SIM_HOUR` in `deploy/config/simulation.env`.

## Stop

```sh
kubectl delete namespace beer-factory
minikube stop -p beer-factory
```

The first command removes the factory and its data. To stop it but keep the
data, see "Stop or remove" in [deploy/README.md](beer_factory/deploy/README.md).

## Tests

The unit tests (C and Java) run in CI on every pull request. To run them
yourself, see "Running the same checks locally" in the
[repository README](../README.md).
