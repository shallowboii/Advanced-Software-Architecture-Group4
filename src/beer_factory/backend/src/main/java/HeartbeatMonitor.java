import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import redis.clients.jedis.Jedis;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Scheduler-thread heartbeat tracking and recovery; MQTT only enqueues observations. */
final class HeartbeatMonitor {
    static final long INTERVAL_NS = 5_000_000_000L; // Matches heartbeat.c; independent of simulation speed.
    static final int MISSED_LIMIT = parseMissedLimit(System.getenv("HEARTBEAT_MISSED_LIMIT"));
    static final long TIMEOUT_NS = INTERVAL_NS * MISSED_LIMIT;
    static final String STALE_MACHINES_KEY = "brewery:stale_machines";

    record Machine(String type, int id) {}

    private static final class Entry {
        final Machine machine;
        boolean seen;
        long lastSeen;
        boolean silent;
        boolean needsFlush;
        String flushId;
        Future<RecordMetadata> delivery;
        ConsumerRecord<String, byte[]> idle;
        long lastAttempt;
        boolean attempted;

        Entry(Machine machine) { this.machine = machine; }
    }

    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final String topicPrefix;
    private final long timeout;
    private final Consumer<Machine> onTimeout;
    private final Supplier<Jedis> redis;

    HeartbeatMonitor(Map<String, Integer> counts, int idBase, String topicPrefix,
                     long timeout, Consumer<Machine> onTimeout, Supplier<Jedis> redis) {
        this.topicPrefix = topicPrefix;
        this.timeout = timeout;
        this.onTimeout = onTimeout;
        this.redis = redis;
        counts.forEach((type, count) -> {
            for (int m = 0; m < count; m++) {
                Machine machine = new Machine(type, m + idBase);
                entries.put(name(machine), new Entry(machine));
            }
        });
    }

    static int parseMissedLimit(String value) {
        if (value == null || value.isEmpty()) return 6;
        try {
            int count = Integer.parseInt(value);
            if (count > 0 && value.matches("[0-9]+") && count <= Long.MAX_VALUE / INTERVAL_NS)
                return count;
        } catch (NumberFormatException ignored) { }
        throw new IllegalArgumentException("HEARTBEAT_MISSED_LIMIT must be an integer from 1 to "
                + Long.MAX_VALUE / INTERVAL_NS);
    }

    private static String name(Machine machine) {
        return machine.type().toUpperCase(Locale.ROOT) + "-" + machine.id();
    }

    void restoreRecoveries() {
        // A failed read must stop startup: assuming an empty set could reuse stale beer.
        for (String name : redis.get().smembers(STALE_MACHINES_KEY)) {
            Entry e = entries.get(name);
            if (e == null) continue; // Leave markers for machine IDs outside this plant untouched.
            quarantine(e);
            System.out.printf("heartbeat: restored pending FLUSH for %s from Redis%n", name);
        }
    }

    boolean heartbeat(String name, long receivedAt) {
        Entry e = entries.get(name);
        if (e == null) return false;
        // Detect a gap even if both observations waited in the MQTT inbox.
        if (e.seen && !e.silent && receivedAt - e.lastSeen >= timeout) expire(e);
        if (!e.seen) System.out.printf("heartbeat: first one from %s%n", name);
        else if (e.silent) System.out.printf("heartbeat: %s is back; FLUSH required%n", name);
        e.seen = true;
        e.lastSeen = receivedAt;
        e.silent = false;
        return true;
    }

    void expire(long now) {
        for (Entry e : entries.values())
            if (e.seen && !e.silent && now - e.lastSeen >= timeout) expire(e);
    }

    private void expire(Entry e) {
        quarantine(e);
        // Persist before failing the batch or sending commands. Redis errors propagate
        // so production cannot continue without recording the required recovery.
        redis.get().sadd(STALE_MACHINES_KEY, name(e.machine));
        System.err.printf("heartbeat: %s missed %d heartbeats; quarantined%n",
                name(e.machine), timeout / INTERVAL_NS);
        onTimeout.accept(e.machine);
    }

    private void quarantine(Entry e) {
        e.silent = true;
        e.needsFlush = true;
        e.flushId = "recovery-" + UUID.randomUUID();
        e.delivery = null;
        e.idle = null;
        e.attempted = false;
    }

    void flushRecovered(Producer<String, byte[]> producer, long now) {
        for (Entry e : entries.values()) {
            if (!e.needsFlush || e.silent) continue;
            if (e.delivery != null) {
                if (!e.delivery.isDone()) continue;
                RecordMetadata sent = delivered(e);
                if (sent != null) {
                    completeIfAcknowledged(e, sent);
                    continue;
                }
            }
            if (e.attempted && now - e.lastAttempt < INTERVAL_NS) continue;
            e.attempted = true;
            e.lastAttempt = now;
            e.idle = null;
            try {
                e.delivery = producer.send(new ProducerRecord<>(topicPrefix + "machine." + e.machine.type(),
                        String.valueOf(e.machine.id()),
                        Wire.encodeFlush(e.machine.type(), e.machine.id(), e.flushId)));
                System.out.printf("heartbeat: %s FLUSH sent%n", name(e.machine));
            } catch (RuntimeException ex) {
                System.err.printf("heartbeat: %s FLUSH failed; will retry: %s%n", name(e.machine), ex);
            }
        }
    }

    private RecordMetadata delivered(Entry e) {
        try {
            return e.delivery.get(); // Only called after isDone; never blocks the scheduler.
        } catch (ExecutionException ex) {
            System.err.printf("heartbeat: %s FLUSH delivery failed; will retry: %s%n",
                    name(e.machine), ex.getCause());
            e.delivery = null;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    boolean available(String type, int id) {
        Entry e = entries.get(name(new Machine(type, id)));
        return e != null && !e.needsFlush;
    }

    /** Consume recovery statuses before ordinary batch status handling. */
    boolean recoveryStatus(String type, int id, String status, ConsumerRecord<String, byte[]> record) {
        Entry e = entries.get(name(new Machine(type, id)));
        if (e == null || !e.needsFlush) return false;
        if (!e.silent && status.equals("IDLE") && e.delivery != null) {
            // The controller can respond before the producer receives its broker ACK.
            // Keep the candidate and verify its offset once delivery completes.
            e.idle = record;
            if (e.delivery.isDone()) {
                RecordMetadata sent = delivered(e);
                if (sent != null) completeIfAcknowledged(e, sent);
            }
        }
        return true;
    }

    private void completeIfAcknowledged(Entry e, RecordMetadata sent) {
        // Commands and statuses share the machine's partition. An older IDLE cannot
        // acknowledge this FLUSH, including statuses buffered before the outage.
        if (e.idle != null && e.idle.topic().equals(sent.topic())
                && e.idle.partition() == sent.partition() && e.idle.offset() > sent.offset()) {
            // Remove only after cleanup is acknowledged, and before allowing START.
            // If Redis fails, leave the machine blocked and stop the scheduler.
            redis.get().srem(STALE_MACHINES_KEY, name(e.machine));
            e.needsFlush = false;
            e.delivery = null;
            e.idle = null;
            System.out.printf("heartbeat: %s FLUSH complete; available%n", name(e.machine));
        }
    }

    boolean hasPendingRecovery() {
        return entries.values().stream().anyMatch(e -> e.needsFlush);
    }
}
