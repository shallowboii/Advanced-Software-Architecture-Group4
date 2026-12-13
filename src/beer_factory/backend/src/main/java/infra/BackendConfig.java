package infra;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

import plant.SimulationClock;

public final class BackendConfig {
    private BackendConfig() {
    }

    public static final String BROKERS = env("KAFKA_BROKERS", "localhost:9092");
    public static final String TOPIC_PREFIX = env("TOPIC_PREFIX", "asaat67.");
    public static final int ID_BASE = Integer.parseInt(env("MACHINE_ID_BASE", "0"));
    public static final int SECONDS_PER_SIM_HOUR = SimulationClock.secondsPerHour();
    /** Machines are used once they heartbeat (see docs/machine-discovery.md).
     *  "off" uses the planned machines without heartbeats, e.g. for MockMachines. */
    public static final boolean MACHINE_DISCOVERY =
            !env("MACHINE_DISCOVERY", "on").equalsIgnoreCase("off");
    public static final Duration POLL_TIMEOUT = Duration.ofNanos(Math.min(100_000_000L,
            SimulationClock.realNanosForSimulatedSeconds(5, SECONDS_PER_SIM_HOUR)));
    /** The dashboard's HTTP API (ApiServer). */
    public static final int API_PORT = Integer.parseInt(env("API_PORT", "8080"));
    /** How many rounds of batches the scheduler runs before it exits; 0 runs forever (24/7,
     *  as deploy/backend.yaml sets it). The default, 1, is one run, as for the experiments. */
    public static final int ROUNDS = Integer.parseInt(env("ROUNDS", "1"));

    public static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    public static String topic(String type) {
        return TOPIC_PREFIX + "machine." + type;
    }

    public static Connection postgres() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", env("POSTGRES_USER", "app"));
        properties.setProperty("password", env("POSTGRES_PASSWORD", ""));
        properties.setProperty("connectTimeout", "5");
        properties.setProperty("socketTimeout", "60");
        return DriverManager.getConnection(env("POSTGRES_JDBC_URL",
                "jdbc:postgresql://localhost:5432/app"), properties);
    }

    public static KafkaProducer<String, byte[]> producer() {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", BROKERS);
        properties.put("acks", "all");
        properties.put("enable.idempotence", "true");
        return new KafkaProducer<>(properties, new StringSerializer(), new ByteArraySerializer());
    }

    public static KafkaConsumer<String, byte[]> consumer(String groupPrefix) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", BROKERS);
        properties.put("group.id", groupPrefix + "-" + UUID.randomUUID());
        properties.put("auto.offset.reset", "latest");
        properties.put("metadata.max.age.ms", "5000");
        return new KafkaConsumer<>(properties, new StringDeserializer(), new ByteArrayDeserializer());
    }

    public static Jedis redis() {
        var config = DefaultJedisClientConfig.builder()
                .ssl(Boolean.parseBoolean(env("REDIS_TLS", "false")));
        String password = env("REDIS_PASSWORD", "");
        if (!password.isEmpty())
            config.user(env("REDIS_USERNAME", "default")).password(password);
        return new Jedis(new HostAndPort(env("REDIS_HOST", "localhost"),
                Integer.parseInt(env("REDIS_PORT", "6379"))), config.build());
    }
}
