import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import redis.clients.jedis.Jedis;

import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

/** Integrates durable machine recovery with any scheduler's plant and error handling. */
final class SchedulerRecovery {
    final HeartbeatMonitor monitor;
    private final Supplier<Producer<String, byte[]>> producer;
    private final Set<String> topics;
    private boolean consumerReady;

    private SchedulerRecovery(HeartbeatMonitor monitor, Supplier<Producer<String, byte[]>> producer,
                              Set<String> topics) {
        this.monitor = monitor;
        this.producer = producer;
        this.topics = topics;
    }

    static <S> SchedulerRecovery forPlant(S[] plant, Function<S, String> type, ToIntFunction<S> count,
                                         int idBase, String topicPrefix, Supplier<Jedis> redis,
                                         Supplier<Producer<String, byte[]>> producer,
                                         Consumer<HeartbeatMonitor.Machine> onTimeout) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (S step : plant) counts.put(type.apply(step), count.applyAsInt(step));
        Set<String> topics = new HashSet<>();
        for (String name : counts.keySet()) topics.add(topicPrefix + "machine." + name);
        return new SchedulerRecovery(new HeartbeatMonitor(counts, idBase, topicPrefix,
                HeartbeatMonitor.TIMEOUT_NS, onTimeout, redis), producer, topics);
    }

    static String timeoutReason() {
        return "Missed " + HeartbeatMonitor.MISSED_LIMIT + " heartbeats";
    }

    void restoreRecoveries() {
        monitor.restoreRecoveries();
    }

    void heartbeat(String name, long receivedAtNanos) {
        monitor.heartbeat(name, receivedAtNanos);
    }

    void poll(long nowNanos) {
        monitor.expire(nowNanos);
        if (consumerReady) monitor.flushRecovered(producer.get(), nowNanos);
    }

    ConsumerRecords<String, byte[]> pollKafka(
            org.apache.kafka.clients.consumer.Consumer<String, byte[]> consumer, Duration timeout) {
        ConsumerRecords<String, byte[]> records = consumer.poll(timeout);
        Set<String> assignedTopics = new HashSet<>();
        for (var partition : consumer.assignment()) assignedTopics.add(partition.topic());
        consumerReady = assignedTopics.containsAll(topics);
        if (consumerReady) {
            // subscribe() alone does not establish a read position. With reset=latest,
            // sending FLUSH earlier can put its IDLE reply before the initial position.
            for (var partition : consumer.assignment()) consumer.position(partition);
        }
        return records;
    }

    boolean available(String type, int id) {
        return monitor.available(type, id);
    }

    boolean consumeStatus(ConsumerRecord<String, byte[]> record) {
        Wire.Msg message = Wire.decode(record.value());
        if (message == null) return true;
        if (!message.type().equals("IDLE") && !message.type().equals("RUNNING")
                && !message.type().equals("ERROR")) return false;
        return monitor.recoveryStatus(message.machineType(), message.machineId(), message.type(), record);
    }

    boolean hasPendingRecovery() {
        return monitor.hasPendingRecovery();
    }
}
