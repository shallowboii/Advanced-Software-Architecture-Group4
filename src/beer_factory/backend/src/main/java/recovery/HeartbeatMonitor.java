package recovery;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;

import redis.clients.jedis.Jedis;

import plant.MachineId;

public final class HeartbeatMonitor {
    public static final long INTERVAL_NS = 5_000_000_000L;
    public static final int MISSED_LIMIT = parseMissedLimit(System.getenv("HEARTBEAT_MISSED_LIMIT"));
    public static final long TIMEOUT_NS = INTERVAL_NS * MISSED_LIMIT;
    public static final String STALE_MACHINES_KEY = RedisMachineSet.STALE;

    /** How the monitor sees a machine, for the API (SchedulerRecovery.health). */
    public record Health(boolean alive, boolean silent, boolean flushPending, Long heartbeatAgeS) {
    }

    private static final class Entry {
        private final MachineId machine;
        private boolean heard; // ever, unlike seen, which a register resets
        private boolean seen;
        private long lastSeen;
        private boolean silent;
        private PendingMachineCommand command;

        private Entry(MachineId machine) {
            this.machine = machine;
        }
    }

    private final Map<String, Entry> entries = new LinkedHashMap<>();
    /** The same entries by MachineId: health() runs for every machine on every scheduler pass. */
    private final Map<MachineId, Entry> byMachine = new HashMap<>();
    private final String topicPrefix;
    private final long timeout;
    private final Consumer<MachineId> onTimeout;
    private final RedisMachineSet stale;
    private boolean flushOnFirstHeartbeat;

    public HeartbeatMonitor(Map<String, MachineId> catalog, String topicPrefix,
            long timeout, Consumer<MachineId> onTimeout, Supplier<Jedis> redis) {
        this.topicPrefix = topicPrefix;
        this.timeout = timeout;
        this.onTimeout = onTimeout;
        catalog.forEach((name, machine) -> {
            Entry entry = new Entry(machine);
            entries.put(name, entry);
            byMachine.put(machine, entry);
        });
        stale = new RedisMachineSet(RedisMachineSet.STALE, redis, catalog);
    }

    public static int parseMissedLimit(String value) {
        if (value == null || value.isEmpty())
            return 2;
        try {
            int count = Integer.parseInt(value);
            if (count > 0 && value.matches("[0-9]+") && count <= Long.MAX_VALUE / INTERVAL_NS)
                return count;
        } catch (NumberFormatException ignored) {
        }
        throw new IllegalArgumentException("HEARTBEAT_MISSED_LIMIT must be an integer from 1 to "
                + Long.MAX_VALUE / INTERVAL_NS);
    }

    public void restoreRecoveries() {
        for (MachineId machine : stale.load()) {
            quarantine(entries.get(machine.name()));
            System.out.printf("heartbeat: restored pending FLUSH for %s from Redis%n", machine.name());
        }
    }

    /**
     * From now on, each machine's first heartbeat to this process starts a FLUSH: after a
     * scheduler restart, machines may still work on batches the old process sent, and a busy
     * machine ignores START. The machine gets no work until it answers IDLE.
     */
    public void flushOnFirstHeartbeat() {
        flushOnFirstHeartbeat = true;
    }

    public boolean heartbeat(String name, long receivedAt) {
        Entry e = entries.get(name);
        if (e == null)
            return false;
        // A gap must still be detected when both observations waited in the inbox.
        if (e.seen && !e.silent && receivedAt - e.lastSeen >= timeout)
            expire(e);
        if (!e.heard && flushOnFirstHeartbeat && e.command == null) {
            e.command = new PendingMachineCommand(PendingMachineCommand.Type.FLUSH);
            System.out.printf("heartbeat: first one from %s; FLUSH any earlier batch%n", name);
        } else if (!e.seen)
            System.out.printf("heartbeat: first one from %s%n", name);
        else if (e.silent)
            System.out.printf("heartbeat: %s is back; FLUSH required%n", name);
        e.heard = true;
        e.seen = true;
        e.lastSeen = receivedAt;
        e.silent = false;
        return true;
    }

    /** Null if the machine never sent a heartbeat and has no FLUSH pending. Scheduler thread only. */
    public Health health(MachineId machine, long now) {
        Entry e = byMachine.get(machine);
        if (e == null || (!e.heard && e.command == null))
            return null;
        Long age = e.heard ? Math.max(0, (now - e.lastSeen) / 1_000_000_000L) : null;
        return new Health(e.seen && !e.silent, e.silent, e.command != null, age);
    }

    /** The machine restarted and is registering again: not alive until its next heartbeat.
     *  A pending FLUSH stays. */
    public void forget(MachineId machine) {
        Entry e = entries.get(machine.name());
        if (e != null)
            e.seen = false;
    }

    public void expire(long now) {
        for (Entry e : entries.values())
            if (e.seen && !e.silent && now - e.lastSeen >= timeout)
                expire(e);
    }

    private void expire(Entry e) {
        quarantine(e);
        stale.add(e.machine); // Persist before batch failure or commands; errors stop production.
        System.err.printf("heartbeat: %s missed %d heartbeats; quarantined%n", e.machine.name(), timeout / INTERVAL_NS);
        onTimeout.accept(e.machine);
    }

    private void quarantine(Entry e) {
        e.silent = true;
        e.command = new PendingMachineCommand(PendingMachineCommand.Type.FLUSH);
    }

    public void flushRecovered(Producer<String, byte[]> producer, long now) {
        for (Entry e : entries.values()) {
            if (e.command == null || e.silent)
                continue;
            if (e.command.acknowledged())
                complete(e);
            else
                e.command.send(producer, topicPrefix, e.machine, now);
        }
    }

    public boolean available(String type, int id) {
        Entry e = entries.get(new MachineId(type, id).name());
        return e != null && e.command == null;
    }

    public boolean alive(MachineId machine) {
        Entry e = entries.get(machine.name());
        return e != null && e.seen && !e.silent;
    }

    public boolean recoveryStatus(String type, int id, String status, ConsumerRecord<String, byte[]> record) {
        Entry e = entries.get(new MachineId(type, id).name());
        if (e == null || e.command == null)
            return false;
        if (!e.silent) {
            e.command.accept(status, "", record);
            if (e.command.acknowledged())
                complete(e);
        }
        return true;
    }

    private void complete(Entry e) {
        stale.remove(e.machine); // Only release after the durable marker is removed.
        e.command = null;
        System.out.printf("heartbeat: %s FLUSH complete; available%n", e.machine.name());
    }

    /** A FLUSH is in progress for a machine that is back. Silent machines do not count: a
     *  removed (scaled-down) machine never returns; its marker stays in Redis instead. */
    public boolean hasPendingRecovery() {
        return entries.values().stream().anyMatch(e -> e.command != null && !e.silent);
    }
}
