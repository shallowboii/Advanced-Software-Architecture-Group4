# Machine discovery: design, trade-offs and known issues

Status: on branch `feat/add_new_machine_instances`, on top of the merged
`nicolaTasks` recovery (quarantine, FLUSH, operator STOP). How to run it:
`src/beer_factory/deploy/README.md`, section "How machines join".

## What changed

Before, the number of machines was fixed in the schedulers' `PLANT` table: one
machine of each type and 24 tanks. Every controller joined its Kafka topic as
soon as it started.

Now a machine can be added while the factory runs, for example a second boiler
with `kubectl scale statefulset/boiling --replicas=2`. MQTT is the way in:

```
machine                          RabbitMQ (MQTT)          scheduler
   | "BOILING-1" on register ----------------------------> | known type and ID?
   | <------------------------------ accept/BOILING-1 ---- |  (answers each register)
   | joins Kafka topic asaat67.machine.boiling             |
   | waits for its partition                               |
   | "BOILING-1" on heartbeat (every 5 s) ---------------> | joined: may get work
   | <-------------------------------- START (Kafka) ----- |
   |                                                       |
   | heartbeats stop for 30 s                              | quarantined: batch fails,
   |                                                       | FLUSH when it is back
```

A machine registers (topic `register`) until its Kafka consumer has its
partition, then sends heartbeats (topic `heartbeat`). Both use the same 36-byte
payload. **A machine that heartbeats has joined.** The scheduler keeps no list
of joined machines: it uses a machine while its heartbeats arrive.

| Part | Where |
| --- | --- |
| Register/heartbeat topic switch, 10-minute accept timeout | the controller loop in all six `*/src/main.c` |
| Accept subscription, `heartbeat_accepted()`, `HEARTBEAT_REGISTER_TOPIC` | `machine_commons/machine_mqtt/heartbeat.{h,c}` |
| `kafka_consumer_ready()` | `machine_commons/machine_kafka/machine_kafka.c` |
| Subscribes to `register`, sends accepts | `backend/.../MachineHeartbeats.java` |
| `register()`: accept, `RESTARTED`, forget until the next heartbeat | `SchedulerRecovery.java`, `HeartbeatMonitor.forget()` |
| A machine is usable while it heartbeats (`alive`), up to 64 per type | `Scheduler.available()` |
| Both schedulers wait for the planned machines before the clock starts | `Scheduler.waitForPlannedMachines()` |
| Star uses extra machines; Greedy keeps its plan | `StarScheduler.java`, `GreedyScheduler.java` |
| One StatefulSet per machine type | `deploy/machines.yaml`, `deploy/tanks.yaml` |
| `MACHINE_DISCOVERY=off` for the mock machines | `BackendConfig.java` |

## Effect on the architecture

**MQTT is on the control path.** A machine that cannot reach RabbitMQ is never
accepted, never joins Kafka, and exits after 10 minutes. A running machine
whose heartbeats stop is quarantined after 30 seconds: its batch fails and it
gets work again only after a FLUSH. A RabbitMQ outage therefore stops the whole
factory, not just monitoring.

**The scheduler is also the registrar, but keeps no registry.** Machines wait
for a scheduler before they use Kafka, so the backend does not wait for the
machines (`wait-for-machines` was removed, as it would deadlock). Because
"joined" is a property of the heartbeat topic, a new scheduler ("new run")
finds the running machines within 5 seconds, with nothing stored.

**Two protocols take part in one step.** Joining starts on MQTT and finishes on
Kafka. Both sides depend on a naming rule that nothing enforces at build time:
the heartbeat name is the upper-case Kafka machine type plus the ID
(`BOILING-1` belongs to `asaat67.machine.boiling`). A Java test checks the rule
for every type in `PLANT`.

**The heartbeat tactic acts.** Silence leads to quarantine (Nicola's
`HeartbeatMonitor`): the batch fails instead of waiting forever, and the
machine is flushed before it is used again.

**Experiments stay comparable.** Both schedulers start their clock only once
the planned 29 machines heartbeat, as in the experiments, where all machines
were up before the run. With exactly those machines, scheduling is unchanged.
Star also uses extra machines that join later; Greedy computes its plan for the
planned machines and ignores extra ones.

## Trade-offs

| Decision | Gained | Cost |
| --- | --- | --- |
| Register until joined, then heartbeat | No accepts in normal running; a new scheduler finds running machines; a restart shows up as a new register | One more MQTT topic; MQTT is needed to start |
| Heartbeat means joined (no Kafka "joined" message, no registry) | Nothing to remember or persist across scheduler restarts | The scheduler trusts the machine's topic choice; see bug 5 for the short gap |
| Register while the machine had a batch fails it (`RESTARTED`) | A restart no longer leaves a batch waiting forever | The batch is lost instead of resumed |
| One accept topic per machine (`accept/<NAME>`) | The broker filters; machines receive only their own accept | One RabbitMQ queue and binding per machine |
| Silence quarantines the machine (Nicola) | A vanished machine's batch fails; the machine is flushed before reuse | A broker problem looks like dead machines and fails running batches |
| Silent quarantines do not keep the run alive | A scaled-down machine does not stop the run from ending | Its Redis marker (`brewery:stale_machines`) stays; it is flushed only if it returns |
| Accept timeout of 10 minutes, then exit | A machine stuck waiting is restarted by Kubernetes | Without a scheduler, machines restart every 10 minutes (CrashLoopBackOff) |
| Clock starts once the planned machines heartbeat | Makespans comparable with earlier experiments | A missing planned machine stops the run from starting (bug 3) |
| StatefulSets: Pod ordinal = machine ID | Unique, stable IDs, hence unique Kafka groups and MQTT client IDs | See the next section |
| Greedy keeps its fixed plan | Greedy's plan stays comparable with earlier runs | Greedy ignores extra machines |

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
  taken out by scaling; use the operator STOP instead.
- **Slow ordered start.** With `OrderedReady`, each Pod starts only when the
  one before it is ready. Each machine first runs a Kafka command-line check
  (`wait-for-topics`), so the 24 tanks take about 15 minutes to start. The
  schedulers wait for them before the clock starts. `Parallel` would be faster
  but puts 24 JVMs on a small node at once.
- **Updates restart machines.** `kubectl rollout restart` or an image change
  replaces every Pod in turn. During a run this fails the batches of restarted
  machines (`RESTARTED`) and can trigger bug 1 below. Update machines only
  between runs.
- **Some fields cannot be changed in place.** A StatefulSet's selector and
  service name are fixed. Changing them, or switching from the old
  Deployments, means deleting and recreating it.
- **Scaling down fails work.** A machine removed during a batch is quarantined
  after 30 seconds and its batch fails.
- **Leftovers.** A removed machine's consumer group (`boiling-1`) stays in Kafka
  until it expires, and its quarantine marker stays in Redis
  (`SREM brewery:stale_machines BOILING-1` removes it). Both are harmless.

## Known bugs

1. **A restarted machine can repeat an old command (found in the minikube
   test).** A restarted machine uses the same Kafka group, so it continues where
   the group stopped and may run commands sent to its earlier Pod. Its register
   now fails the old batch (`RESTARTED`), but an old START still in the topic is
   executed. *Proposed fix:* in `kafka_consumer_new`, start at the end of the
   topic when the partition is assigned (librdkafka rebalance callback), so a
   machine only acts on commands sent after it joined.
2. **No MQTT reconnect, anywhere.** If the scheduler loses its MQTT connection
   it only logs `connection lost, heartbeats disabled`; a machine stops sending
   after its first MQTT error. After 30 seconds every affected machine is
   quarantined and its batch fails, and new machines can no longer register.
   Only restarting the Pods recovers.
3. **A missing planned machine stops the run from starting.** Both schedulers
   log the missing machines every 10 seconds but have no timeout.
4. **Extra machines are used only where they help.** Star picks the
   lowest-numbered idle machine. A second mashing machine is used (two batches
   mash at once), but a second boiler stays idle, because a single lauter tun
   feeds it more slowly than one boiler works.
5. **Short gap when joining.** The partition is assigned a few milliseconds
   before Kafka has worked out where the consumer starts reading. A START sent
   in that gap would be missed. The machine heartbeats only after the
   assignment, and the heartbeat must reach the scheduler before any START, so
   this has not been seen in practice.
6. **Machine numbers differ between logs and names.** Scheduler log lines and
   Redis records say `machine N` with N = ID + 1 (kept for existing log
   analysis); heartbeat names and the recovery logs use the ID (`BOILING-0`).

## Where to see it

- **Dashboard:** `python dashboard/dashboard.py` shows per machine whether
  the scheduler hears its heartbeats (Joined) or has accepted it and waits for
  it to join Kafka ("Accepted, joining Kafka"). It reads this from the
  scheduler's HTTP API (`GET /api/machines`), not from MQTT.
- **Joining:** machine logs (`Waiting...`, `Accepted...`, `Joined...`) and the
  scheduler log (`heartbeat: first one from BOILING-1`). In Freelens:
  Workloads > Pods > a machine Pod > Logs.
- **Accepts:** RabbitMQ delivers each accept to its machine at once, so its
  `mqtt-subscription-<NAME>qos1` queue is always empty; only the message rates
  show traffic. To read accepts, bind a test queue to exchange `amq.topic` with
  routing key `accept.#` (MQTT `/` becomes `.` in RabbitMQ), then delete it.
- **Kafka:** Freelens shows Kubernetes objects, not Kafka topics. Use the Kafka
  command-line tools in `kafka-0` (see the deploy README); message bodies are
  the binary `kafka_message_t`, so only the text fields are readable.
