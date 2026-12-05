# Machine discovery: design, trade-offs and known issues

Status: implemented on branch `feat/add_new_machine_instances` and tested on
minikube on 5 December 2026. How to run it: `src/beer_factory/deploy/README.md`,
section "How machines join".

## What changed

Before, the number of machines was fixed in the schedulers' `PLANT` table: one
machine of each type and 24 tanks. Every controller joined its Kafka topic as
soon as it started. MQTT heartbeats were only logged.

Now a machine can be added while the factory runs, for example a second boiler
with `kubectl scale statefulset/boiling --replicas=2`. The heartbeat is the way
in:

```
machine                          RabbitMQ (MQTT)          scheduler
   | heartbeat "BOILING-1" ------------> heartbeat -----------> |
   |                                                           | known type?
   | <-------------- accept/BOILING-1 <------------------------ |  (answers every heartbeat)
   | joins Kafka topic asaat67.machine.boiling                 |
   | waits for its partition                                   |
   | IDLE, message_id "joined" ----------- Kafka -------------> | machine 1 usable
   | <-------------------------------- START ------------------ |
   |                                                           |
   | heartbeats stop for 30 s                                  | no new work for it
```

| Part | Where |
| --- | --- |
| Accept subscription, `heartbeat_accepted()` | `machine_commons/machine_mqtt/heartbeat.c` |
| `kafka_consumer_ready()` | `machine_commons/machine_kafka/machine_kafka.c` |
| Join steps, 10-minute accept timeout, "joined" message | the controller loop in all six `*/src/main.c` |
| Registry: joined, silent, 64 machines per type | `backend/.../MachineRegistry.java` |
| Uses every joined machine; fails the batch of a restarted machine | `StarScheduler.java` |
| Waits for its 29 planned machines; ignores extra ones | `GreedyScheduler.java` |
| One StatefulSet per machine type; no machine wait in the backend Pod | `deploy/machines.yaml`, `deploy/backend.yaml` |
| `MACHINE_DISCOVERY=off` for the mock machines | both schedulers |

## Effect on the architecture

**MQTT moves from monitoring to the control path.** Heartbeats used to be
optional: a machine without MQTT still worked. Now a machine that cannot reach
RabbitMQ is never accepted, never joins Kafka, and exits after 10 minutes. And
because Star gives no new work to silent machines, a RabbitMQ outage stops new
work for the whole factory. RabbitMQ is therefore a single point of failure for
production, not just for monitoring.

**The scheduler is also the registrar.** Machines wait for a scheduler before
they use Kafka, so the start order is reversed: the backend no longer waits for
the machines (`wait-for-machines` was removed, as it would deadlock), the
schedulers wait instead. Without a running scheduler no machine joins; this
fits central orchestration, but adds to the scheduler's role as a single point
of failure.

**Two protocols take part in one step.** Joining starts on MQTT and finishes on
Kafka. Both sides depend on a naming rule that nothing enforces at build time:
the heartbeat name is the upper-case Kafka machine type plus the ID
(`BOILING-1` belongs to `asaat67.machine.boiling`). A Java test checks the rule
for every type in `PLANT`.

**The heartbeat tactic now acts.** Before, silence was only logged. Now a
silent machine gets no new work (Star), which is the availability tactic the
course asks for, with the costs listed below.

**Star scales, Greedy does not.** Star decides at run time and uses machines
as they join. Greedy computes its whole plan before the run for the fixed
machines, so it cannot use extra machines and must wait until all 29 planned
ones have joined. This difference matters for comparing the two schedulers in
experiments.

## Trade-offs

| Decision | Gained | Cost |
| --- | --- | --- |
| Machines join only when accepted (heartbeat first) | New machines are found automatically; a machine is used only once commands reach it | MQTT is required to start; machines wait while no scheduler runs |
| Scheduler answers every heartbeat with an accept | A restarted machine is accepted again; no lost-accept case | About 6 extra MQTT messages per second for 29 machines |
| One accept topic per machine (`accept/<NAME>`) | The broker filters; machines receive only their own accept | One RabbitMQ queue and binding per machine |
| "joined" status after the Kafka partition arrives | No START is sent before the machine can read it | One more message type; `kafka_consumer_ready` in the library |
| "joined" during a batch fails that batch (`RESTARTED`) | A restart no longer leaves a batch waiting forever | The batch is lost instead of resumed |
| Silent machines get no new work | Work is not sent to machines that are probably gone | A broker problem looks like dead machines and stops new work |
| Accept timeout of 10 minutes, then exit | A machine stuck waiting is restarted by Kubernetes | Without a scheduler, machines restart every 10 minutes (CrashLoopBackOff) |
| StatefulSets: Pod ordinal = machine ID | Unique, stable IDs, hence unique Kafka groups and MQTT client IDs | See the next section |
| Greedy keeps its fixed plan | Greedy's plan stays comparable with earlier runs | Greedy ignores extra machines and waits for all 29 |

## StatefulSets

Every machine type is a StatefulSet because a machine's ID must be unique: it
is the Kafka consumer group (`boiling-1`) and the MQTT client ID (`BOILING-1`).
Two Pods with the same ID would share one Kafka partition (one of them never
gets commands) and keep disconnecting each other from RabbitMQ. A Deployment
cannot give its Pods different IDs; a StatefulSet numbers them 0, 1, 2, ...
The StatefulSet is used only for these names: machines keep no data on disk.

Limits that follow:

- **Only the highest number can be removed.** Scaling down always stops the
  last Pod (`boiling-1` before `boiling-0`). A specific broken machine cannot be
  taken out by scaling.
- **Slow ordered start.** With `OrderedReady`, each Pod starts only when the
  one before it is ready. Each machine first runs a Kafka command-line check
  (`wait-for-topics`), so the 24 tanks take about 15 minutes to start, and
  machines join a running Star one by one. `Parallel` would be faster but puts
  24 JVMs on a small node at once.
- **Updates restart machines.** `kubectl rollout restart` or an image change
  replaces every Pod in turn. During a run this fails the batches of restarted
  machines (`RESTARTED`) and can trigger bug 1 below. Update machines only
  between runs.
- **Some fields cannot be changed in place.** A StatefulSet's selector and
  service name are fixed. Changing them, or switching from the old
  Deployments, means deleting and recreating it.
- **Scaling down loses work.** A machine removed during a batch never finishes
  it (bug 2 below).
- **Leftover Kafka groups.** A removed machine's consumer group (`boiling-1`)
  stays in Kafka until it expires; this is harmless.

## Known bugs

1. **A restarted machine repeats an old command (found in the minikube test).**
   A restarted machine uses the same Kafka group, so it continues where the
   group stopped and runs commands sent to its earlier Pod. In the test,
   `mashing-0` ran an old START for batch 4, which the scheduler had already
   failed, then ignored the START for batch 5 because it was busy. Batch 5 waits
   forever and nothing else is mashed.
   *Proposed fix:* in `kafka_consumer_new`, start at the end of the topic when
   the partition is assigned (librdkafka rebalance callback), so a machine only
   acts on commands sent after it joined.
2. **A machine that disappears during a batch blocks that batch.** Silence only
   stops new work. If the machine never returns (scaled down, node lost), its
   batch is never finished or failed, and `allDone()` is never reached.
   *Possible fix:* fail the batches of a machine that stays silent longer than
   a set time.
3. **No MQTT reconnect, anywhere.** If the scheduler loses its MQTT connection
   it only logs `connection lost, heartbeats disabled`; a machine stops sending
   heartbeats after its first MQTT error. With discovery this matters more:
   after 30 seconds every affected machine is silent and gets no new work, and
   new machines can no longer be accepted. Only restarting the Pods recovers.
4. **Extra machines of most types are never used by Star.** Star picks the
   lowest-numbered idle machine. Mashing (2 hours, one batch at a time) limits
   the brewhouse, so `boiling-0` is always free again before the next batch and
   `boiling-1` stays idle. Extra tanks are used. Taking turns between idle
   machines would show the extra machines working, but would not add
   throughput.
5. **Greedy waits forever for a missing planned machine.** It logs the missing
   machines every 10 seconds but has no timeout.
6. **Silence tracking stops at 64 machines in total** (`MAX_HEARTBEATS`).
   Further machines are still accepted and used, but never marked silent.
7. **Short gap when joining.** The partition is assigned a few milliseconds
   before Kafka has worked out where the consumer starts reading. A START sent
   in that gap would be missed. The scheduler sends only after "joined" has
   travelled to it over Kafka, so this has not been seen in practice.
8. **Machine numbers differ between logs and Redis.** Scheduler logs now show
   the real ID (`machine 1` is `BOILING-1`); Redis records (`brewery:*`) still
   store ID + 1.

## Where to see it

- **Joining:** scheduler log (`kubectl -n beer-factory logs pod/backend -c
  backend | grep joined`) and machine logs (`Waiting...`, `Accepted...`,
  `Joined...`). In Freelens: Workloads > Pods > a machine Pod > Logs.
- **Accepts:** RabbitMQ delivers each accept to its machine at once, so its
  `mqtt-subscription-<NAME>qos1` queue is always empty; only the message rates
  show traffic. To read accepts, bind a test queue to exchange `amq.topic` with
  routing key `accept.#` (MQTT `/` becomes `.` in RabbitMQ), then delete it.
- **Kafka:** Freelens shows Kubernetes objects, not Kafka topics. Use the Kafka
  command-line tools in `kafka-0` (see the deploy README); message bodies are
  the binary `kafka_message_t`, so only the text fields are readable.
