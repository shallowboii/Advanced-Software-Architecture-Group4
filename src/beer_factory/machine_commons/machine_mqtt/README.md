# Machine MQTT heartbeats

All six C controller types publish on the common `heartbeat` topic, matching the
Java schedulers' subscription. `HEARTBEAT_TOPIC` in `heartbeat.h` supplies the
controller topic. The first update publishes immediately, then every **5 real
seconds**. Scheduler timeout: `HEARTBEAT_MISSED_LIMIT * 5` real seconds
(default: 10). See [machine recovery](../../deploy/README.md#machine-failure-and-recovery).

Heartbeats run on real time at every `SECONDS_PER_SIM_HOUR` setting. A heartbeat
says the process is alive, which does not depend on how fast the simulated
brewing runs. With 29 controllers this is about 6 messages per second.

Heartbeats used to follow simulated time. At the default speed (`1`) that meant
one every 1.4 ms per controller, about 20,000 QoS 1 messages per second in total.
RabbitMQ's acknowledgements could not keep up, so each controller's MQTT send
buffer filled within seconds (`MQTT_ERROR_SEND_BUFFER_IS_FULL`) and its
heartbeats stopped for good.

Controllers pass `CLOCK_MONOTONIC` whole seconds to the library. Schedulers use
monotonic nanosecond timestamps captured in the MQTT receive callback, so time
spent waiting in the inbox counts toward the timeout. Actual delivery and
detection still depend on CPU scheduling and I/O latency.

The payload's Unix timestamp stays on real time. MQTT I/O and its 60-real-second
connection keep-alive are serviced on every update.

## Build and test

```sh
make       # build/libheartbeat.a
make test  # wrapper tests; no broker needed
```

Link the library with a compatible MQTT-C library and the platform threading
library. Only MQTT-C headers are included here. The wrapper tests exercise
payload bytes, identities, connection setup, authentication, cleanup, timing
and simulated I/O failures.

The scheduler tests also feed bytes captured from the real C publish function
into both Java heartbeat decoders, covering all 29 deployed controllers and a
maximum-length name. Run them from `src/beer_factory` with:

```sh
mvn -f backend/pom.xml test
```

These tests need `make` and a C11 compiler with pthread support, but no brokers
or running cluster.

## API

```c
int mqtt_on = *heartbeat_init("BOILING", 7) == MQTT_OK;
/* Pass real time, not the simulated process clock: */
struct timespec now;
clock_gettime(CLOCK_MONOTONIC, &now);
heartbeat_update(HEARTBEAT_TOPIC, (uint64_t)now.tv_sec);
heartbeat_destroy();
```

Initialization opens TCP and queues MQTT CONNECT with credentials, a clean
session, a 60-second keep-alive, and no Last Will. It then subscribes (QoS 1)
to `accept/<NAME>`, e.g. `accept/BOILING-1`, before any heartbeat is sent.
Updates publish with QoS 1 and service MQTT I/O, which also receives messages.

The topic is the caller's choice: controllers pass `HEARTBEAT_REGISTER_TOPIC`
(`register`) until they have joined Kafka, then `HEARTBEAT_TOPIC`. The
scheduler answers a register by publishing any message on the accept topic.
`heartbeat_accepted()` then returns 1, and the machine may join Kafka. Messages
on other topics are ignored. A new `heartbeat_init` starts unaccepted again. On initialization or runtime failure, the library reports
the error and controllers can continue processing without heartbeats.

The library owns the socket and client mutex. `heartbeat_destroy()` is safe
before initialization, after failed initialization, and on repeated calls.
Reinitialization closes the previous connection first.
