package infra;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

import redis.clients.jedis.Jedis;

import plant.Plant;

public final class SchedulerStore {
    private final Supplier<Jedis> redis;

    public SchedulerStore(Supplier<Jedis> redis) {
        this.redis = redis;
    }

    public void reset() {
        write("reset", () -> redis.get().del("brewery:last_started", "brewery:last_done_type",
                "brewery:done_count", "brewery:batch_tank", "brewery:last_error", "brewery:heartbeat"));
    }

    public void heartbeat(String name, Instant receivedAt) {
        write("heartbeat", () -> redis.get().hset("brewery:heartbeat", name,
                String.valueOf(receivedAt.getEpochSecond())));
    }

    public void tank(int batchId, int tank) {
        write("batch_tank", () -> redis.get().hset("brewery:batch_tank", "batch" + batchId,
                String.valueOf(tank + 1)));
    }

    public void started(int step, int machine, int batchId, int hour) {
        Map<String, String> values = event(step, machine, batchId);
        values.put("hour", String.valueOf(hour));
        write("last_started", () -> redis.get().hset("brewery:last_started", values));
    }

    public void done(int step) {
        write("done_count", () -> {
            redis.get().hincrBy("brewery:done_count", Plant.STEPS[step].output(), 1);
            redis.get().set("brewery:last_done_type", Plant.STEPS[step].output());
        });
    }

    public void error(int step, int machine, int batchId, String code, String reason) {
        Map<String, String> values = event(step, machine, batchId);
        values.put("code", code.isEmpty() ? "-" : code);
        values.put("reason", reason.isEmpty() ? "-" : reason);
        write("last_error", () -> redis.get().hset("brewery:last_error", values));
    }

    /** What the API shows of the values above, read through the caller's own connection. */
    public static Map<String, Object> read(Jedis redis) {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("doneCount", redis.hgetAll("brewery:done_count"));
        values.put("lastDoneType", redis.get("brewery:last_done_type"));
        values.put("batchesWithTank", redis.hlen("brewery:batch_tank"));
        values.put("lastStarted", redis.hgetAll("brewery:last_started"));
        values.put("lastError", redis.hgetAll("brewery:last_error"));
        return values;
    }

    private Map<String, String> event(int step, int machine, int batchId) {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("step", String.valueOf(step + 1));
        values.put("step_name", Plant.STEPS[step].name());
        values.put("machine", String.valueOf(machine + 1));
        values.put("batch", String.valueOf(batchId));
        values.put("real_time", String.valueOf(Instant.now().getEpochSecond()));
        return values;
    }

    private void write(String operation, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException ex) {
            System.err.println("Redis " + operation + " failed: " + ex.getMessage());
        }
    }
}
