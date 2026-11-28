# Machine MQTT heartbeats

All six C controller types publish on the common `heartbeat` topic, matching the
Java schedulers' subscription. `HEARTBEAT_TOPIC` in `heartbeat.h` supplies the
controller topic. The first update publishes immediately, then every **5 simulated
seconds**. Both Java schedulers flag silence at **30 simulated seconds** since
the last received heartbeat. Both durations use `SECONDS_PER_SIM_HOUR`:

`real seconds = simulated seconds * SECONDS_PER_SIM_HOUR / 3600`

| `SECONDS_PER_SIM_HOUR` | Heartbeat interval | Scheduler silence timeout |
| --- | --- | --- |
| `1` (default) | approximately 1.389 ms | approximately 8.333 ms |
| `60` | approximately 83.333 ms | 500 ms |
| `3600` | 5 real seconds | 30 real seconds |

Controllers pass their simulated clock to the library. Schedulers use monotonic
nanosecond timestamps captured in the MQTT receive callback, so fractional real
seconds are preserved and time spent waiting in the inbox counts toward the
timeout. Poll waits are kept below the heartbeat interval at accelerated scales.
Actual delivery and detection still depend on CPU scheduling and I/O latency;
these timers do not provide a hard real-time guarantee on Kubernetes.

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
mvn -f backend/src/scheduling/src/pom.xml test
```

These tests need `make` and a C11 compiler with pthread support, but no brokers
or running cluster.

## API

```c
int mqtt_on = *heartbeat_init("BOILING", 7) == MQTT_OK;
/* Use the same simulated clock as the process controller: */
uint64_t now_seconds = simulation_clock_seconds(&now, seconds_per_sim_hour);
heartbeat_update(HEARTBEAT_TOPIC, now_seconds);
heartbeat_destroy();
```

Initialization opens TCP and queues MQTT CONNECT with credentials, a clean
session, a 60-second keep-alive, and no Last Will. Updates publish with QoS 1
and service MQTT I/O. On initialization or runtime failure, the library reports
the error and controllers can continue processing without heartbeats.

The library owns the socket and client mutex. `heartbeat_destroy()` is safe
before initialization, after failed initialization, and on repeated calls.
Reinitialization closes the previous connection first.
