package recovery;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Redis set test double retained across simulated scheduler processes. */
public class RecoveryRedis extends Jedis {
    private final Map<String, Set<String>> sets = new HashMap<>();
    public boolean failReads;
    public boolean failAdds;
    public boolean failRemoves;

    @Override public Set<String> smembers(String key) {
        if (failReads) throw new JedisConnectionException("Redis read unavailable");
        return new HashSet<>(sets.getOrDefault(key, Set.of()));
    }

    @Override public long sadd(String key, String... members) {
        if (failAdds) throw new JedisConnectionException("Redis write unavailable");
        Set<String> set = sets.computeIfAbsent(key, ignored -> new HashSet<>());
        long before = set.size();
        set.addAll(Arrays.asList(members));
        return set.size() - before;
    }

    @Override public long srem(String key, String... members) {
        if (failRemoves) throw new JedisConnectionException("Redis removal unavailable");
        Set<String> set = sets.get(key);
        if (set == null) return 0;
        long before = set.size();
        set.removeAll(Arrays.asList(members));
        return before - set.size();
    }

    @Override public long del(String... keys) {
        long removed = 0;
        for (String key : keys) if (sets.remove(key) != null) removed++;
        return removed;
    }
}
