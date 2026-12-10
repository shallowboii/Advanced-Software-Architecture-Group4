package scheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;

import infra.BackendConfig;
import infra.Wire;
import plant.Plant;

/**
 * Simulates five single machines and tank IDs 0..23 (MACHINE_ID_BASE overrides
 * 0).
 * Run instead of real controllers, before starting either Java scheduler:
 * mvn -q compile exec:java -Dexec.mainClass=scheduler.MockMachines
 * mvn -q compile exec:java -Dexec.mainClass=scheduler.MockMachines -Dexec.args="--fail
 * batch2:boiling"
 * Commands and statuses use the same C-compatible binary format as real
 * machines.
 */
public class MockMachines {
    private MockMachines() {
    }

    protected static final Map<String, String> busy = new ConcurrentHashMap<>();
    protected static Producer<String, byte[]> producer;
    private static Instant t0 = Instant.now();

    private static void log(String s) {
        System.out.printf("[mock +%3ds] %s%n", Duration.between(t0, Instant.now()).toSeconds(), s);
    }

    private static void status(String type, String machineType, int id, String batch,
            String code, String reason) {
        producer.send(new ProducerRecord<>(BackendConfig.topic(machineType), String.valueOf(id),
                Wire.encodeStatus(type, machineType, id, batch, code, reason)),
                (metadata, error) -> {
                    if (error != null)
                        System.err.println("Mock status delivery failed: " + error);
                });
    }

    public static void handleCommand(String sourceTopic, byte[] payload,
            ScheduledExecutorService timer, Set<String> failAt) {
        Wire.Msg msg = Wire.decode(payload);
        if (msg == null || !"START".equals(msg.type()))
            return;
        String type = msg.machineType();
        int step = Plant.stepOf(type);
        if (step < 0 || !sourceTopic.equals(BackendConfig.topic(type)))
            return;
        int id = msg.machineId();
        long index = (long) id - BackendConfig.ID_BASE;
        int count = Plant.STEPS[step].count();
        if (index < 0 || index >= count)
            return;
        String batch = msg.batchId();
        double duration = msg.durationSeconds();
        if (!Double.isFinite(duration) || duration <= 0 || duration * 1000000000 >= Long.MAX_VALUE) {
            status("ERROR", type, id, batch, "E_DURATION", "duration_s must be finite and positive");
            return;
        }
        String key = type + "-" + id;
        String active = busy.putIfAbsent(key, batch);
        if (active != null) {
            // A repeated START must not schedule a second completion.
            if (active.equals(batch))
                status("RUNNING", type, id, batch, "", "");
            else
                status("ERROR", type, id, batch, "E_BUSY", "machine already holds " + active);
            return;
        }

        log(String.format("%s %d starts %s (%.3f s)", type, id, batch, duration));
        status("RUNNING", type, id, batch, "", "");
        timer.schedule(() -> {
            busy.remove(key, batch);
            if (failAt.contains(batch + ":" + type)) {
                log(type + " " + id + " FAILS on " + batch);
                status("ERROR", type, id, batch, "E_MOCK", "injected failure");
            } else {
                log(type + " " + id + " finished " + batch);
                status("IDLE", type, id, batch, "", "");
            }
        }, Math.max(1, (long) (duration * 1000000000)), TimeUnit.NANOSECONDS);
    }

    public static void main(String[] args) throws Exception {
        Set<String> failAt = new HashSet<>();
        for (int i = 0; i < args.length; i++) {
            if ("--fail".equals(args[i]) && i + 1 < args.length)
                failAt.add(args[++i]);
            else
                throw new IllegalArgumentException("Usage: MockMachines [--fail batch2:boiling]");
        }

        createTopics();
        producer = BackendConfig.producer();
        try (var cons = BackendConfig.consumer("mock-machines")) {
            cons.subscribe(Arrays.stream(Plant.STEPS).map(step -> BackendConfig.topic(step.name())).toList());
            while (cons.assignment().isEmpty())
                cons.poll(Duration.ofMillis(200));
            cons.poll(Duration.ofMillis(200));

            t0 = Instant.now();
            log("ready, waiting for binary START commands" + (failAt.isEmpty() ? "" : " (failing " + failAt + ")"));
            ScheduledExecutorService timer = Executors.newScheduledThreadPool(4);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                cons.wakeup();
                timer.shutdownNow();
            }));
            try {
                while (true) {
                    for (ConsumerRecord<String, byte[]> r : cons.poll(Duration.ofMillis(100)))
                        handleCommand(r.topic(), r.value(), timer, failAt);
                }
            } catch (org.apache.kafka.common.errors.WakeupException stopping) {
                // Shutdown hook wakes poll; close resources on the consumer's thread.
            } finally {
                timer.shutdownNow();
                timer.awaitTermination(5, TimeUnit.SECONDS);
            }
        } finally {
            producer.close();
        }
    }

    private static void createTopics() throws Exception {
        try (AdminClient admin = AdminClient
                .create(Map.<String, Object>of("bootstrap.servers", BackendConfig.BROKERS))) {
            List<NewTopic> topics = Arrays.stream(Plant.STEPS)
                    .map(step -> new NewTopic(BackendConfig.topic(step.name()), 1, (short) 1)).toList();
            for (var result : admin.createTopics(topics).values().values()) {
                try {
                    result.get();
                } catch (ExecutionException error) {
                    if (!(error.getCause() instanceof TopicExistsException))
                        throw error;
                }
            }
        }
    }
}
