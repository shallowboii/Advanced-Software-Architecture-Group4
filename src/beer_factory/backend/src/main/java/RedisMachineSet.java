import redis.clients.jedis.Jedis;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/** Durable machine markers, accessed only by the scheduler thread. */
final class RedisMachineSet {
    static final String STALE = "brewery:stale_machines";
    static final String STOPPED = "brewery:stopped_machines";
    private final String key;
    private final Supplier<Jedis> redis;
    private final Map<String, MachineId> catalog;

    RedisMachineSet(String key, Supplier<Jedis> redis, Map<String, MachineId> catalog) {
        this.key = key;
        this.redis = redis;
        this.catalog = catalog;
    }

    Set<MachineId> load() {
        Set<MachineId> machines = new LinkedHashSet<>();
        for (String name : redis.get().smembers(key)) {
            MachineId machine = catalog.get(name);
            if (machine != null) machines.add(machine);
        }
        return machines;
    }

    void add(MachineId machine) {
        redis.get().sadd(key, machine.name());
    }

    void remove(MachineId machine) {
        redis.get().srem(key, machine.name());
    }
}
