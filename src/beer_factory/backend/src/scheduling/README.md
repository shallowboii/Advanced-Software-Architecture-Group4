# Java schedulers

`src/GreedyScheduler.java` and `src/StarScheduler.java` are the supported
schedulers. The obsolete C schedulers, their support files and compiled test
binary have been removed.

The real plant has one machine of each type, except for 24
`fermentation_maturation` tanks numbered 0 through 23. Kubernetes configuration
and shared simulation-time setup are documented in `../../../deploy/README.md`.

## Mock machines

Use `MockMachines` instead of real controllers. Do not run both against the same
Kafka topics: both would respond to START commands for the same machine IDs.
Kafka and Redis must be available; mocks do not implement MQTT monitoring.

From `src/beer_factory`, first load the shared time setting:

```sh
set -a
. ./deploy/config/simulation.env
set +a
mvn -f backend/src/scheduling/src/pom.xml compile exec:java -Dexec.mainClass=MockMachines
```

Wait for the mock's `ready` log, then start a scheduler in a second terminal
with the same environment, for example:

```sh
mvn -f backend/src/scheduling/src/pom.xml compile exec:java -Dexec.args="6"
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
mvn -f backend/src/scheduling/src/pom.xml test
make -C machine_commons test
make -C boiling test
make -C machine_commons/machine_mqtt test
```

Java tests use Kafka's in-memory `MockProducer` and a manually advanced timer.
The heartbeat compatibility tests also use `make` and a C11 compiler with pthread
support to capture actual C publisher bytes and pass them into both schedulers'
decoders. They require no running brokers, cluster or production processes.
