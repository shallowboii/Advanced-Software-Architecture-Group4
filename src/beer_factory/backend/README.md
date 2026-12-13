# Brewery backend

The backend and production schedulers share one Maven project at `backend/pom.xml`,
with application code in `src/main/java` and tests in `src/test/java`.
`scheduler.GreedyScheduler` and `scheduler.StarScheduler` are the supported
scheduler entry points.

The real plant has one machine of each type, except for 24
`fermentation_maturation` tanks numbered 0 through 23. Kubernetes configuration
and shared simulation-time setup are documented in `../deploy/README.md`.

Both schedulers extend `Scheduler` and implement `schedule()`; broker setup,
heartbeats, Redis reporting and batch status handling are shared. `Plant` defines
the process for schedulers and mocks.
See [machine recovery](../deploy/README.md#machine-failure-and-recovery).

Between two steps, a batch waits in a Postgres `Inventory` buffer that holds one
(`Plant.Step.outputCapacity`): a step starts only when its output buffer has room.
A step takes its input on `RUNNING`; a batch that fails before that (a STOP right after
its START) has its input thrown away, or the buffer would stay full and stop the plant.
Each run starts with empty buffers; `finished_beer` keeps counting across runs.

## Packages

| Package | Classes | What it does |
|---|---|---|
| `plant` | `Plant`, `MachineId`, `SimulationClock` | the process steps, machine names and the time scale; used by all the others |
| `infra` | `BackendConfig`, `Wire`, `InventoryService`, `PostgresDatabase`, `SchedulerStore` | configuration and clients, the Kafka message format, Postgres and Redis |
| `recovery` | `SchedulerRecovery`, `HeartbeatMonitor`, `MachineHeartbeats`, `StoppedMachines`, `RedisMachineSet`, `PendingMachineCommand` | MQTT heartbeats and registration, quarantine and FLUSH, operator STOP and resume |
| `api` | `ApiServer`, `PlantView`, `EventLog` | the HTTP API for the dashboard |
| `scheduler` | `Scheduler`, `StarScheduler`, `GreedyScheduler`, `MockMachines` | the run loop and the two strategies (the entry points), and the mock machines |

Each package uses only the ones above it in the table, never one below:
`scheduler` drives everything, and nothing depends on `scheduler`. Tests sit in the
same package as the class they test. `scheduler.SchedulerFixture` gives the `api`
and `infra` tests a scheduler with a mock producer and Redis in memory.

## Machine control

```java
var scheduler = new StarScheduler(48);
var recovery = scheduler.recovery;
recovery.requestControl("stop", "mashing", 0);   // queued for the scheduler thread
recovery.stoppedMachines();                    // STOPPING / STOPPED snapshot
recovery.requestControl("resume", "mashing", 0);
```

Stops persist in `brewery:stopped_machines` until resume. `STOP_ACK` confirms the
stop; the interrupted batch stays failed. Resume requires a live heartbeat and
confirmed STOP/FLUSH.

## HTTP API

`Scheduler.run()` first starts `ApiServer` (JDK `HttpServer`, JSON via Gson) on
`API_PORT` (default 8080), so the API lives as long as the scheduler process. Operators
and the dashboard use it instead of MQTT:

- `POST /api/machines/BOILING-0/stop` and `/resume` call `requestControl` above,
  `POST /api/machines/stop` and `/resume` (every machine) call
  `requestControlAll`; both wait up to 5 s for the scheduler thread's answer.
- `GET /api/status` and `GET /api/machines` read a `PlantView` snapshot, plus
  Postgres and Redis through their own connections. The scheduler thread checks
  every machine's state on each pass of its loop and rebuilds the snapshot at
  once when one changed (otherwise once a second, for the heartbeat ages).
- `GET /api/events` reads the `EventLog`: each such state change, and every
  message on the machine topics in both directions (the scheduler reads its own
  commands back), stamped with the time it was sent.

HTTP threads never touch scheduler state. The endpoints are listed in
[dashboard/README.md](../dashboard/README.md#the-schedulers-api).

## Docker

From `src/beer_factory`, build with one command; no host Java or Maven is needed:

```sh
docker build -f backend/Dockerfile -t beer-factory/backend:dev .
```

The build runs all backend tests, including the C/Java heartbeat compatibility
test. The runtime image contains Java 17, the application classes and runtime
dependencies. It starts `StarScheduler` with 48 batches by default, running
as a non-root user.

Run it on the Docker network containing your brokers. For a network named
`beer-factory`:

```sh
docker run --rm --network beer-factory --env-file deploy/config/simulation.env \
  beer-factory/backend:dev
```

To select Greedy and ten batches, append `scheduler.GreedyScheduler 10` to that
command. To run the mock machines, append `scheduler.MockMachines` instead. Java runs directly
as the container's main process and receives container stop signals.

The image defaults to `KAFKA_BROKERS=kafka:9093`,
`MQTT_URI=tcp://rabbitmq:1883` and `REDIS_HOST=redis`, matching the Kubernetes
service names. Override those environment variables for another network;
Kafka's advertised broker address must also be reachable there. The existing
Redis, MQTT credential and simulation-time environment variables still apply.

`deploy/scripts/images.sh` also builds, loads into Minikube, and exports the
backend image alongside the six controller images. `kubectl apply -k deploy`
starts the scheduler in the `backend` Deployment. Choose the scheduler class and
batches per round through `args` in `deploy/backend.yaml` (default:
`scheduler.StarScheduler 48`).

## Rounds (24/7)

The scheduler works in rounds of N batches (the second argument). A round ends
when each of its batches is done or failed; the next round then starts at once,
with batch ids counting on (round 2 of 48 starts at batch 49). Connections, the
API and the recovery state (quarantined and stopped machines) carry over. The
round number is in `GET /api/status`; `simHour` and `batches` are the current
round's.

`ROUNDS` sets how many rounds run before the process exits, with exit code 1 if
any batch failed: `1` (the default, one run as in the experiments), or `0` for
forever. `deploy/backend.yaml` sets `0`; the CI smoke test runs `2` rounds of 1.

A new scheduler process (crash, new image, `rollout restart`) starts at batch 1
again. Machines may still work on the old process's batches and would ignore
its START, so each machine's first heartbeat to the new process triggers a
FLUSH (`HeartbeatMonitor.flushOnFirstHeartbeat`); it gets work after its IDLE.
Batches in flight when the scheduler stopped are lost.

## Mock machines

Use `MockMachines` instead of real controllers. Do not run both against the same
Kafka topics: both would respond to START commands for the same machine IDs.
Kafka and Redis must be available; mocks do not implement MQTT monitoring.

From `src/beer_factory`, first load the shared time setting:

```sh
set -a
. ./deploy/config/simulation.env
set +a
mvn -f backend/pom.xml compile exec:java -Dexec.mainClass=scheduler.MockMachines
```

Wait for the mock's `ready` log, then start a scheduler in a second terminal
with the same environment. Mocks send no heartbeats, so they never join through
machine discovery: turn it off, and the scheduler uses the fixed machine counts
(one of each, 24 tanks), for example:

```sh
MACHINE_DISCOVERY=off mvn -f backend/pom.xml compile exec:java -Dexec.args="6"
```

To inject an error use `-Dexec.args="--fail batch2:boiling"` on the mock command.
Both sides honor `KAFKA_BROKERS` (default `localhost:9092`), `TOPIC_PREFIX`
(default `asaat67.`), and `MACHINE_ID_BASE` (default `0`). Mocks read the real
duration supplied by the scheduler's binary `duration_s` parameter; they do not
scale it a second time.

Commands and statuses use the 1040-byte `kafka_message_t` layout implemented by
`Wire`, on `asaat67.machine.<type>` with a decimal machine-ID key. The mock models
all 24 tanks independently, emits RUNNING then IDLE or injected ERROR, and rejects
an overlapping START for a different batch. Repeating START for the active batch
does not schedule another completion. This is an in-memory test fixture and does
not simulate controller restart recovery or STOP/FLUSH.

## Tests

```sh
mvn -f backend/pom.xml test
make -C machine_commons test
make -C boiling test
make -C machine_commons/machine_mqtt test
```

Java tests use Kafka's in-memory `MockProducer` and a manually advanced timer.
The heartbeat compatibility tests also use `make` and a C11 compiler with pthread
support to capture actual C publisher bytes and pass them into both schedulers'
decoders. They require no running brokers, cluster or production processes.
