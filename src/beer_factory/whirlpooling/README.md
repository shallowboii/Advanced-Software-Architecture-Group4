# Whirlpooling

This is the whirlpooling machine in C, made from the Whirlpooling template in the UPPAAL model (`src/docs/Beer_Factory.xml`).

## How it works

`whirlpooling.c` / `whirlpooling.h` are done the same way as boiling: a state machine that follows the UPPAAL model, works in seconds and returns result codes. It waits for hot wort, takes one batch, whirlpools it for 1 hour, then makes one clarified wort batch and goes back to waiting. Same states, guards and updates as in UPPAAL.

`src/main.c` is the controller and the reference machine for `machine_kafka`. It takes commands over Kafka, drives the state machine and sends an MQTT heartbeat (`machine_mqtt`). If MQTT can't start, it prints a warning and keeps running.

## Files

| File | What it is |
| --- | --- |
| `src/whirlpooling.c`, `src/whirlpooling.h` | the machine (boiling style) |
| `tests/test_whirlpooling.c` | tests for the machine |
| `examples/demo.c` | runs one batch and prints what happens |
| `src/main.c` | the controller: Kafka (`machine_kafka`) + MQTT heartbeat (`machine_mqtt`) |

## How to run it

From this folder in Git Bash:

```bash
make test   # the tests
make demo   # one batch, step by step
make clean  # deletes build/
```

With Docker, from `src/beer_factory`:

```bash
docker compose up -d --build
```

This builds all six machine images and starts their controllers with RabbitMQ,
Kafka and Redis. Whirlpooling runs as machine `0`, uses `kafka:9093` and
`rabbitmq:1883`, and waits for broker readiness and Kafka topic setup. Its Docker
build runs the core tests before building the controller.

## Differences from boiling

- **No output limit.** Boiling won't start if its output is full. The UPPAAL whirlpooling template doesn't have that guard (`MAX_WHIRLPOOLED_BATCHES` is there but never used), so I left it out too.
- **No error while waiting.** Calling update while the machine is waiting just returns "no change" instead of an error, so a caller can tick every machine regularly, even the idle ones.

## Controller (Kafka)

Topic `asaat67.machine.whirlpooling`, key = machine id. The machine handles only commands for its own id and skips everything else (statuses, including its own).

| Command | Whirlpool | Answer |
| --- | --- | --- |
| `start B-7` | runs for the default 1 h | `running`, then `idle` when done |
| `STOP` | cancels the current batch | `STOP_ACK` |
| `FLUSH` | discards the current batch | `IDLE` |

### Run

The controller needs librdkafka and MQTT-C, so on Windows run it in Linux (WSL or a container):

```bash
make run MACHINE_ID=1 MQTT_C_DIR=/opt/MQTT-C
```

`MQTT_C_DIR` points to an MQTT-C checkout; leave it out to link an installed `-lmqttc`. The controller uses the same numeric machine argument and clock updates as boiling. It joins Kafka only once a scheduler accepts its heartbeats ([How machines join](../deploy/README.md#how-machines-join)), then waits for `KAFKA_START`, replies with `KAFKA_RUNNING`, and sends `KAFKA_IDLE` with the same batch ID after the one-hour run. Starts received while busy are ignored.

| Environment | Default | Meaning |
| --- | --- | --- |
| `KAFKA_BROKERS` | `localhost:9092` | Compose's published Kafka listener; use `kafka:9093` inside its network |

Heartbeats use Compose's RabbitMQ MQTT listener at `localhost:1883` with its
`admin` / `admin123` credentials by default. Use `MQTT_HOST=rabbitmq` inside the
Compose network. See the [shared heartbeat settings](../machine_commons/machine_mqtt/README.md)
for environment overrides.

Argument: `whirlpooling <machine-number>`, e.g. `./build/whirlpooling 1`. The Makefile's `MACHINE_ID` variable supplies this argument for `make run` (default: 1).
