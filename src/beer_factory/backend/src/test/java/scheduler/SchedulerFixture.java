package scheduler;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import infra.InventoryService;
import infra.Wire;
import recovery.RecoveryRedis;

/**
 * A scheduler for the tests of other packages (api, infra), with the protected parts they
 * drive: a mock Kafka producer, Redis in memory and the planned machines (no discovery).
 * The scheduler then needs no public members only for tests.
 */
public final class SchedulerFixture {
    public final Scheduler scheduler;
    public final MockProducer<String, byte[]> producer =
            new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());

    public SchedulerFixture(Scheduler scheduler) {
        this.scheduler = scheduler;
        scheduler.producer = producer;
        scheduler.discovery = false;
        scheduler.redis = new RecoveryRedis() {
            @Override public long hset(String key, Map<String, String> values) { return 1; }
            @Override public long hset(String key, String field, String value) { return 1; }
            @Override public long hincrBy(String key, String field, long value) { return value; }
            @Override public String set(String key, String value) { return "OK"; }
        };
    }

    /** As if the scheduler had released this many batches. */
    public void started(int batches) { scheduler.started = batches; }

    /** Gives the recovery its Kafka read positions, so it may send STOP and FLUSH. */
    public void prepareConsumer() { SchedulerRecoveryTest.prepareConsumer(scheduler.recovery); }

    public void inventory(InventoryService inventory) { scheduler.inventory = inventory; }

    /** An MQTT heartbeat (or register) from the named machine, then one scheduler pass. */
    public void heartbeat(String name, long receivedAtNanos, boolean register) {
        byte[] payload = new byte[36];
        byte[] bytes = name.getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(bytes, 0, payload, 4, bytes.length);
        scheduler.heartbeats.receive(payload, Instant.now(), receivedAtNanos, register);
        scheduler.pollHeartbeats();
    }

    /** One pass of the scheduler thread: heartbeats and the API's requests. */
    public void poll() { scheduler.pollHeartbeats(); }

    public void consume(ConsumerRecord<String, byte[]> record) { scheduler.consume(record); }

    public void schedule() { scheduler.schedule(); }

    public void onStatus(Wire.Msg message) { scheduler.onStatus(message); }

    public boolean allDone() { return scheduler.allDone(); }

    public void publishView() { scheduler.publishView(System.nanoTime()); }

    /** Batch 1 on the step's first machine: START sent, or running. */
    public void assign(int step, boolean running) {
        scheduler.current[step][0] = 0;
        scheduler.st[0][step] = running ? Scheduler.StepState.RUNNING : Scheduler.StepState.SENT;
    }
}
