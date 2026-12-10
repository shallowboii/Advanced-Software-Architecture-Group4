import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;

import redis.clients.jedis.Jedis;

public final class SchedulerRecovery {
    public interface InterruptionHandler {
        public void interrupt(MachineId machine, String code, String reason);
    }

    private record Request(String action, String type, int id, CompletableFuture<StoppedMachines.View> result) {
    }

    /** A machine as the API shows it: a recovery state, or ALIVE for the scheduler to refine. */
    public record Health(String state, Long heartbeatAgeS) {
    }

    public static final String ALIVE = "ALIVE";

    public final HeartbeatMonitor monitor;
    private final Supplier<Producer<String, byte[]>> producer;
    private final Set<String> topics;
    private boolean consumerReady;
    private final StoppedMachines stops;
    private final Map<String, MachineId> catalog;
    private final String topicPrefix;
    private final InterruptionHandler interrupt;
    private final ConcurrentLinkedQueue<Request> requests = new ConcurrentLinkedQueue<>();
    /** Registered and accepted, but no heartbeat yet: still joining Kafka. */
    private final Set<MachineId> joining = new HashSet<>();

    private SchedulerRecovery(HeartbeatMonitor monitor, Supplier<Producer<String, byte[]>> producer,
            Set<String> topics, Map<String, MachineId> catalog, String topicPrefix,
            StoppedMachines stops, InterruptionHandler interrupt) {
        this.monitor = monitor;
        this.producer = producer;
        this.topics = topics;
        this.catalog = catalog;
        this.topicPrefix = topicPrefix;
        this.stops = stops;
        this.interrupt = interrupt;
    }

    public static <S> SchedulerRecovery forPlant(S[] plant, Function<S, String> type, ToIntFunction<S> count,
            int idBase, String topicPrefix, Supplier<Jedis> redis,
            Supplier<Producer<String, byte[]>> producer,
            InterruptionHandler interrupt) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (S step : plant)
            counts.put(type.apply(step), count.applyAsInt(step));
        Set<String> topics = new HashSet<>();
        for (String name : counts.keySet())
            topics.add(topicPrefix + "machine." + name);
        Map<String, MachineId> catalog = MachineId.catalog(counts, idBase);
        StoppedMachines stops = new StoppedMachines(
                new RedisMachineSet(RedisMachineSet.STOPPED, redis, catalog),
                machine -> interrupt.interrupt(machine, "E_STOPPED", "Stopped by operator"));
        return new SchedulerRecovery(new HeartbeatMonitor(catalog, topicPrefix,
                HeartbeatMonitor.TIMEOUT_NS,
                machine -> interrupt.interrupt(machine, "E_HEARTBEAT", timeoutReason()), redis),
                producer, topics, catalog, topicPrefix, stops, interrupt);
    }

    private static String timeoutReason() {
        return "Missed " + HeartbeatMonitor.MISSED_LIMIT + " heartbeats";
    }

    public void restoreRecoveries() {
        monitor.restoreRecoveries();
        stops.restore();
    }

    public void heartbeat(String name, long receivedAtNanos) {
        MachineId machine = catalog.get(name);
        if (machine != null)
            joining.remove(machine);
        monitor.heartbeat(name, receivedAtNanos);
    }

    /**
     * A machine registers after every start, until it has joined Kafka. Returns true if it
     * should be accepted. It gets no work until it heartbeats (= joined), and a batch it
     * still had was lost with the restart.
     */
    public boolean register(String name) {
        MachineId machine = catalog.get(name);
        if (machine == null)
            return false;
        monitor.forget(machine);
        joining.add(machine);
        interrupt.interrupt(machine, "RESTARTED", "machine restarted during the batch");
        return true;
    }

    /** Null for a machine never heard of. Scheduler thread only. */
    public Health health(MachineId machine, long now) {
        HeartbeatMonitor.Health beat = monitor.health(machine, now);
        Long age = beat == null ? null : beat.heartbeatAgeS();
        String stopped = stops.status(machine);
        if (stopped != null)
            return new Health(stopped, age);
        if (beat != null && beat.silent())
            return new Health("QUARANTINED", age);
        if (beat != null && beat.flushPending())
            return new Health("FLUSHING", age);
        if (beat != null && beat.alive())
            return new Health(ALIVE, age);
        if (beat != null || joining.contains(machine))
            return new Health("JOINING", age);
        return null;
    }

    public void poll(long nowNanos) {
        processRequests();
        monitor.expire(nowNanos);
        if (consumerReady) {
            monitor.flushRecovered(producer.get(), nowNanos);
            stops.poll(producer.get(), topicPrefix, nowNanos);
        }
    }

    public ConsumerRecords<String, byte[]> pollKafka(
            org.apache.kafka.clients.consumer.Consumer<String, byte[]> consumer, Duration timeout) {
        ConsumerRecords<String, byte[]> records = consumer.poll(timeout);
        Set<String> assignedTopics = new HashSet<>();
        for (var partition : consumer.assignment())
            assignedTopics.add(partition.topic());
        consumerReady = assignedTopics.containsAll(topics);
        if (consumerReady) {
            // subscribe() alone does not establish a read position. With reset=latest,
            // sending FLUSH earlier can put its IDLE reply before the initial position.
            for (var partition : consumer.assignment())
                consumer.position(partition);
        }
        return records;
    }

    public boolean available(String type, int id) {
        return monitor.available(type, id) && !stops.contains(new MachineId(type, id));
    }

    public boolean consumeStatus(ConsumerRecord<String, byte[]> record) {
        return consumeStatus(record, Wire.decode(record.value()));
    }

    public boolean consumeStatus(ConsumerRecord<String, byte[]> record, Wire.Msg message) {
        if (message == null)
            return true;
        MachineId machine = findMachine(message.machineType(), message.machineId());
        if (machine == null || !(topicPrefix + "machine." + machine.type()).equals(record.topic()))
            return true;
        if ("STOP".equals(message.type())) {
            stops.stop(machine);
            return true;
        }
        if ("STOP_ACK".equals(message.type())) {
            stops.acknowledge(machine, message, record);
            return true;
        }
        if (monitor.recoveryStatus(message.machineType(), message.machineId(), message.type(), record))
            return true;
        return stops.contains(machine);
    }

    private MachineId findMachine(String type, int id) {
        MachineId machine = catalog.get(new MachineId(type, id).name());
        return machine != null && machine.type().equals(type) ? machine : null;
    }

    public CompletableFuture<StoppedMachines.View> requestControl(String action, String type, int id) {
        CompletableFuture<StoppedMachines.View> result = new CompletableFuture<>();
        requests.add(new Request(action, type, id, result));
        return result;
    }

    /** The same request by machine name, e.g. ("stop", "BOILING-0"). */
    public CompletableFuture<StoppedMachines.View> requestControl(String action, String name) {
        MachineId machine = catalog.get(name);
        if (machine == null)
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unknown machine " + name));
        return requestControl(action, machine.type(), machine.id());
    }

    private void processRequests() {
        Request request;
        while ((request = requests.poll()) != null) {
            if (request.result().isDone())
                continue; // the API stopped waiting for it (ApiServer.control)
            try {
                MachineId machine = findMachine(request.type(), request.id());
                if (machine == null)
                    throw new IllegalArgumentException("Unknown machine");
                var result = switch (request.action()) {
                    case "stop" -> stops.stop(machine);
                    case "resume" -> stops.resume(machine, monitor);
                    default -> throw new IllegalArgumentException("Unknown action");
                };
                request.result().complete(result);
            } catch (IllegalArgumentException | IllegalStateException ex) {
                request.result().completeExceptionally(ex);
            } catch (RuntimeException ex) {
                request.result().completeExceptionally(ex);
                throw ex; // Redis recovery-state failures must stop production.
            }
        }
    }

    public List<StoppedMachines.View> stoppedMachines() {
        return stops.snapshot();
    }

    public boolean hasPendingRecovery() {
        return monitor.hasPendingRecovery() || stops.any() || !requests.isEmpty();
    }
}
