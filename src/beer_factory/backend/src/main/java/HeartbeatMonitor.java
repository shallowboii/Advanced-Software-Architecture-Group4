import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import redis.clients.jedis.Jedis;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Scheduler-thread heartbeat tracking and durable stale-batch cleanup. */
final class HeartbeatMonitor {
    static final long INTERVAL_NS = 5_000_000_000L;
    static final int MISSED_LIMIT = parseMissedLimit(System.getenv("HEARTBEAT_MISSED_LIMIT"));
    static final long TIMEOUT_NS = INTERVAL_NS * MISSED_LIMIT;
    static final String STALE_MACHINES_KEY = RedisMachineSet.STALE;

    private static final class Entry {
        final MachineId machine;
        boolean seen;
        long lastSeen;
        boolean silent;
        PendingMachineCommand command;
        Entry(MachineId machine) { this.machine = machine; }
    }

    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final String topicPrefix;
    private final long timeout;
    private final Consumer<MachineId> onTimeout;
    private final RedisMachineSet stale;

    HeartbeatMonitor(Map<String, MachineId> catalog, String topicPrefix,
                     long timeout, Consumer<MachineId> onTimeout, Supplier<Jedis> redis) {
        this.topicPrefix = topicPrefix;
        this.timeout = timeout;
        this.onTimeout = onTimeout;
        catalog.forEach((name, machine) -> entries.put(name, new Entry(machine)));
        stale = new RedisMachineSet(RedisMachineSet.STALE, redis, catalog);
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

    void restoreRecoveries() {
        for (MachineId machine : stale.load()) {
            quarantine(entries.get(machine.name()));
            System.out.printf("heartbeat: restored pending FLUSH for %s from Redis%n", machine.name());
        }
    }

    boolean heartbeat(String name, long receivedAt) {
        Entry e = entries.get(name);
        if (e == null) return false;
        // A gap must still be detected when both observations waited in the inbox.
        if (e.seen && !e.silent && receivedAt - e.lastSeen >= timeout) expire(e);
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
        stale.add(e.machine); // Persist before batch failure or commands; errors stop production.
        onTimeout.accept(e.machine);
    }

    private void quarantine(Entry e) {
        e.silent = true;
        e.command = new PendingMachineCommand(PendingMachineCommand.Type.FLUSH);
    }

    void flushRecovered(Producer<String, byte[]> producer, long now) {
        for (Entry e : entries.values()) {
            if (e.command == null || e.silent) continue;
            if (e.command.acknowledged()) complete(e);
            else e.command.send(producer, topicPrefix, e.machine, now);
        }
    }

    boolean available(String type, int id) {
        Entry e = entries.get(new MachineId(type, id).name());
        return e != null && e.command == null;
    }

    boolean alive(MachineId machine) {
        Entry e = entries.get(machine.name());
        return e != null && e.seen && !e.silent;
    }

    boolean recoveryStatus(String type, int id, String status, ConsumerRecord<String, byte[]> record) {
        Entry e = entries.get(new MachineId(type, id).name());
        if (e == null || e.command == null) return false;
        if (!e.silent) {
            e.command.accept(status, "", record);
            if (e.command.acknowledged()) complete(e);
        }
        return true;
    }

    private void complete(Entry e) {
        stale.remove(e.machine); // Only release after the durable marker is removed.
        e.command = null;
        System.out.printf("heartbeat: %s FLUSH complete; available%n", e.machine.name());
    }

    boolean hasPendingRecovery() {
        return entries.values().stream().anyMatch(e -> e.command != null);
    }
}
