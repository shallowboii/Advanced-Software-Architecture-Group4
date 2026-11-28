import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Simulates five single machines and tank IDs 0..23 (MACHINE_ID_BASE overrides 0).
 * Run instead of real controllers, before starting either Java scheduler:
 *   mvn -q compile exec:java -Dexec.mainClass=MockMachines
 *   mvn -q compile exec:java -Dexec.mainClass=MockMachines -Dexec.args="--fail batch2:boiling"
 * Commands and statuses use the same C-compatible binary format as real machines.
 */
public class MockMachines {
    static final String BROKERS = env("KAFKA_BROKERS", "localhost:9092");
    static final String TOPIC_PREFIX = env("TOPIC_PREFIX", "asaat67.");
    static final int ID_BASE = Integer.parseInt(env("MACHINE_ID_BASE", "0"));
    static final String[] TYPES = {
        "mashing", "lautering", "boiling", "whirlpooling", "fermentation_maturation", "filtering"
    };
    static final Map<String, String> busy = new ConcurrentHashMap<>();
    static Producer<String, byte[]> producer;
    static Instant t0 = Instant.now();

    static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    static String topic(String type) { return TOPIC_PREFIX + "machine." + type; }

    static void log(String s) {
        System.out.printf("[mock +%3ds] %s%n", Duration.between(t0, Instant.now()).toSeconds(), s);
    }

    static void status(String type, String machineType, int id, String batch,
                       String code, String reason) {
        producer.send(new ProducerRecord<>(topic(machineType), String.valueOf(id),
                Wire.encodeStatus(type, machineType, id, batch, code, reason)),
                (metadata, error) -> {
                    if (error != null) System.err.println("Mock status delivery failed: " + error);
                });
    }

    static void handleCommand(String sourceTopic, byte[] payload,
                               ScheduledExecutorService timer, Set<String> failAt) {
        Wire.Msg msg = Wire.decode(payload);
        if (msg == null || !msg.type().equals("START")) return;
        String type = msg.machineType();
        if (!Arrays.asList(TYPES).contains(type) || !sourceTopic.equals(topic(type))) return;
        int id = msg.machineId();
        long index = (long) id - ID_BASE;
        int count = type.equals("fermentation_maturation") ? 24 : 1;
        if (index < 0 || index >= count) return;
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
            if (active.equals(batch)) status("RUNNING", type, id, batch, "", "");
            else status("ERROR", type, id, batch, "E_BUSY", "machine already holds " + active);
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
            if (args[i].equals("--fail") && i + 1 < args.length) failAt.add(args[++i]);
            else throw new IllegalArgumentException("Usage: MockMachines [--fail batch2:boiling]");
        }

        try (AdminClient admin = AdminClient.create(Map.<String, Object>of("bootstrap.servers", BROKERS))) {
            List<NewTopic> topics = Arrays.stream(TYPES)
                    .map(t -> new NewTopic(topic(t), 1, (short) 1)).toList();
            var results = admin.createTopics(topics).values();
            for (var result : results.values()) {
                try { result.get(); }
                catch (ExecutionException error) {
                    if (!(error.getCause() instanceof TopicExistsException)) throw error;
                }
            }
        }

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        pp.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        producer = new KafkaProducer<>(pp);

        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "mock-machines-" + UUID.randomUUID());
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        KafkaConsumer<String, byte[]> cons = new KafkaConsumer<>(cp);
        cons.subscribe(Arrays.stream(TYPES).map(MockMachines::topic).toList());
        while (cons.assignment().isEmpty()) cons.poll(Duration.ofMillis(200));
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
            cons.close();
            producer.close();
        }
    }
}
