import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import redis.clients.jedis.Jedis;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.regex.Pattern;

/**
 * Greedy brewery scheduler 
 *
 * Run:  mvn -q compile exec:java -Dexec.args="3"
 */
public class GreedyScheduler {

    // ---- configuration ---------------------------------------------------
    static final int MAX_BATCHES = 100;
    static final int DEFAULT_BATCHES = 6;
    static final int RELEASE_INTERVAL = 0;          // hours between releases
    static final int TANK_STEP = 4;                 // step where the batch goes in a tank

    static final String BROKERS = env("KAFKA_BROKERS", "localhost:9092");
    static final String CONSUMER_GROUP = "brewery-scheduler-" + java.util.UUID.randomUUID();
    static final int SECONDS_PER_SIM_HOUR = SimulationClock.secondsPerHour();
    static final int WARMUP_S = 5;
    static final Duration POLL_TIMEOUT = Duration.ofNanos(Math.min(100_000_000L,
            SimulationClock.realNanosForSimulatedSeconds(5, SECONDS_PER_SIM_HOUR)));

    static final String MQTT_URI = env("MQTT_URI", "tcp://localhost:1883");
    static final String MQTT_CLIENT_ID = "brewery-scheduler-hb";
    static final String HEARTBEAT_TOPIC = "heartbeat";
    // Real time: machines send a heartbeat every 5 real seconds at any simulation speed.
    static final long HEARTBEAT_TIMEOUT_NS =
            java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
    static final int MAX_HEARTBEATS = 64;
    // Machines join through heartbeats (MachineRegistry). Greedy plans for the
    // PLANT machines up front, so it waits for those to join and does not use
    // extra ones. MACHINE_DISCOVERY=off skips the wait, e.g. for MockMachines.
    static final boolean DISCOVERY = !env("MACHINE_DISCOVERY", "on").equalsIgnoreCase("off");

    static final String REDIS_HOST = env("REDIS_HOST", "localhost");
    static final int REDIS_PORT = Integer.parseInt(env("REDIS_PORT", "6379"));

    static final String TOPIC_PREFIX = env("TOPIC_PREFIX", "asaat67.");
    static final Pattern STATUS_TOPIC_PATTERN =
        Pattern.compile("^" + Pattern.quote(TOPIC_PREFIX) + "machine\\..+");

    static String topic(int s) { return TOPIC_PREFIX + "machine." + PLANT[s].name(); }

    static KafkaProducer<String, byte[]> producer;

    static final int ID_BASE = Integer.parseInt(env("MACHINE_ID_BASE", "0"));

    // ---- plant definition ----
    record Step(String name, int count, int durationHours, String output) {}

    static final Step[] PLANT = {
        new Step("mashing",      1, 2, "mash_batch"),
        new Step("lautering",    1, 2, "sweet_wort_batch"),
        new Step("boiling",      1, 1, "boiled_wort_batch"),
        new Step("whirlpooling", 1, 1, "clarified_wort_batch"),
        new Step("fermentation_maturation", 24, 336, "green_beer_batch"),     // TANK_STEP
        new Step("filtering",    1, 2, "filtered_beer_batch"),
    };
    static final int NUM_STEPS = PLANT.length;
    static final int MAX_MACHINES = Arrays.stream(PLANT).mapToInt(Step::count).max().orElse(1);
    static final MachineRegistry registry = new MachineRegistry(
            Arrays.stream(PLANT).map(Step::name).toArray(String[]::new), ID_BASE);

    static int duration(int step, int machine) {
        return PLANT[step].durationHours();
    }

    // ---- types -----------------------------------------------------------
    enum StepState { PENDING, SENT, RUNNING, DONE, FAILED }

    static class Batch {
        int id;
        int release;
        int[] start = new int[NUM_STEPS];
        int[] machine = new int[NUM_STEPS];
        int tank;
        int end;
    }

    /** A status message from a machine. */
    record Status(String type, String machineType, int machineId, String batchId,
                  String errorCode, String errorReason, String messageId) {}

    record Heartbeat(byte[] payload, Instant receivedAt, long receivedAtNanos) {}

    static class HbEntry {
        String name;
        Instant lastSeen;
        long lastSeenNanos;
        boolean silent;
    }

    // ---- run-time state --------------------------------------------------
    static final ObjectMapper JSON = new ObjectMapper();

    static Batch[] batches;
    static int n;
    static StepState[][] st;
    static boolean[] failed;
    static int[][] current = new int[NUM_STEPS][MAX_MACHINES];   // batch index or -1
    static int[] tankOwner = new int[MAX_MACHINES];              // batch index or -1

    static Jedis redis;
    static Instant t0;

    static final List<HbEntry> hbTab = new ArrayList<>();
    static final ConcurrentLinkedQueue<Heartbeat> hbInbox = new ConcurrentLinkedQueue<>();
    static MqttClient hbClient;

    static String env(String k, String def) {
        String v = System.getenv(k);
        return v == null || v.isBlank() ? def : v;
    }

    static int simHour() {
        return (int) (Duration.between(t0 == null ? Instant.now() : t0, Instant.now())
                .toSeconds() / SECONDS_PER_SIM_HOUR);
    }

    static void log(String fmt, Object... a) {
        System.out.printf("h%4d: %s%n", simHour(), String.format(fmt, a));
    }

    static void err(String fmt, Object... a) {
        System.err.printf("h%4d: %s%n", simHour(), String.format(fmt, a));
    }

    // ---- redis -----------------------------------------------------------
    static void redisReset() {
        try {
            redis.del("brewery:last_started", "brewery:last_done_type", "brewery:done_count",
                      "brewery:batch_tank", "brewery:last_error", "brewery:heartbeat");
        } catch (Exception e) { System.err.println("Redis DEL failed: " + e.getMessage()); }
    }

    static void recordTank(int batchId, int tank) {
        try { redis.hset("brewery:batch_tank", "batch" + batchId, String.valueOf(tank + 1)); }
        catch (Exception e) { System.err.println("Redis HSET batch_tank failed: " + e.getMessage()); }
    }

    static void recordStart(int step, int machine, int batchId, int hour) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put("step", String.valueOf(step + 1));
        m.put("step_name", PLANT[step].name());
        m.put("machine", String.valueOf(machine + 1));
        m.put("batch", String.valueOf(batchId));
        m.put("hour", String.valueOf(hour));
        m.put("real_time", String.valueOf(Instant.now().getEpochSecond()));
        try { redis.hset("brewery:last_started", m); }
        catch (Exception e) { System.err.println("Redis HSET last_started failed: " + e.getMessage()); }
    }

    static void recordDone(int step) {
        String type = PLANT[step].output();
        try {
            redis.hincrBy("brewery:done_count", type, 1);
            redis.set("brewery:last_done_type", type);
        } catch (Exception e) { System.err.println("Redis done_count failed: " + e.getMessage()); }
    }

    static void recordError(int step, int machine, int batchId, String code, String reason) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put("step", String.valueOf(step + 1));
        m.put("step_name", PLANT[step].name());
        m.put("machine", String.valueOf(machine + 1));
        m.put("batch", String.valueOf(batchId));
        m.put("code", code.isEmpty() ? "-" : code);
        m.put("reason", reason.isEmpty() ? "-" : reason);
        m.put("real_time", String.valueOf(Instant.now().getEpochSecond()));
        try { redis.hset("brewery:last_error", m); }
        catch (Exception e) { System.err.println("Redis HSET last_error failed: " + e.getMessage()); }
    }

    // ---- heartbeats (MQTT) -----------------------------------------------
    static final int HB_SIZE = 4 + 32;
    
    static String parseHeartbeatName(byte[] p) {
        if (p.length != HB_SIZE) {
            System.err.printf("MQTT: heartbeat of %d bytes ignored (expected %d)%n", p.length, HB_SIZE);
            return "";
        }
        int len = 0;
        while (len < 31 && p[4 + len] != 0) len++;
        return new String(p, 4, len, StandardCharsets.US_ASCII);
    }

    static void hbStart() {
        try {
            hbClient = new MqttClient(MQTT_URI, MQTT_CLIENT_ID, new MemoryPersistence());
            hbClient.setCallback(new MqttCallback() {
                @Override public void connectionLost(Throwable c) {
                    System.err.println("MQTT: connection lost, heartbeats disabled");
                }
                @Override public void messageArrived(String topic, MqttMessage m) {
                    hbInbox.add(new Heartbeat(m.getPayload(), Instant.now(), System.nanoTime()));
                }
                @Override public void deliveryComplete(IMqttDeliveryToken t) {}
            });
            MqttConnectOptions o = new MqttConnectOptions();
            o.setCleanSession(true);
            o.setKeepAliveInterval(60);
            o.setConnectionTimeout(3);
            o.setUserName(env("MQTT_USERNAME", "admin"));
            o.setPassword(env("MQTT_PASSWORD", "admin123").toCharArray());
            hbClient.connect(o);
            hbClient.subscribe(HEARTBEAT_TOPIC, 0);
        } catch (Exception e) {
            System.err.println("MQTT unavailable, running without heartbeats: " + e.getMessage());
            hbStop();
        }
    }

    /** Accept a machine: it may join Kafka now. Replaced in tests. */
    static java.util.function.Consumer<String> acceptSender = GreedyScheduler::sendAccept;

    static void sendAccept(String name) {
        if (hbClient == null) return;
        try { hbClient.publish(MachineRegistry.acceptTopic(name), new byte[]{1}, 1, false); }
        catch (Exception e) { System.err.println("MQTT: accept for " + name + " failed: " + e.getMessage()); }
    }

    static void hbStop() {
        if (hbClient == null) return;
        try { if (hbClient.isConnected()) hbClient.disconnect(); hbClient.close(); }
        catch (Exception ignored) {}
        hbClient = null;
    }

    static void hbPoll() {
        Heartbeat heartbeat;
        while ((heartbeat = hbInbox.poll()) != null) {
            String name = parseHeartbeatName(heartbeat.payload());
            if (name.isEmpty()) continue;

            // Answer every heartbeat: a waiting machine joins Kafka, a joined one
            // ignores it, and a restarted one is accepted again.
            int[] machine = registry.parse(name);
            if (machine != null) {
                registry.setSilent(machine[0], machine[1], false);
                acceptSender.accept(name);
            }

            HbEntry e = null;
            for (HbEntry x : hbTab) if (x.name.equals(name)) { e = x; break; }

            if (e == null) {
                if (hbTab.size() >= MAX_HEARTBEATS) continue;
                e = new HbEntry();
                e.name = name;
                hbTab.add(e);
                log("heartbeat: first one from %s", name);
            } else if (e.silent) {
                log("heartbeat: %s is back", name);
            }
            e.lastSeen = heartbeat.receivedAt();
            e.lastSeenNanos = heartbeat.receivedAtNanos();
            e.silent = false;
            try { redis.hset("brewery:heartbeat", name, String.valueOf(e.lastSeen.getEpochSecond())); }
            catch (Exception ex) { System.err.println("Redis HSET heartbeat failed: " + ex.getMessage()); }
        }

        expireHeartbeats(System.nanoTime());
    }

    static void expireHeartbeats(long nowNanos) {
        for (HbEntry e : hbTab)
            if (!e.silent && nowNanos - e.lastSeenNanos >= HEARTBEAT_TIMEOUT_NS) {
                e.silent = true;
                err("heartbeat: %s silent for at least 30 seconds", e.name);
                int[] machine = registry.parse(e.name);
                if (machine != null) registry.setSilent(machine[0], machine[1], true);
            }
    }

    // ---- scheduling rules ------------------------------------------------
    static int freeTank() {
        for (int m = 0; m < PLANT[TANK_STEP].count(); m++)
            if (tankOwner[m] < 0) return m;
        return -1;
    }

    static void releaseTanksOf(int b) {
        for (int m = 0; m < MAX_MACHINES; m++)
            if (tankOwner[m] == b) tankOwner[m] = -1;
    }

    static int prevActive(int b) {
        for (int p = b - 1; p >= 0; p--) if (!failed[p]) return p;
        return -1;
    }

    static boolean canStart(int b, int s) {
        int m = batches[b].machine[s];

        if (failed[b]) return false;
        if (st[b][s] != StepState.PENDING) return false;
        if (s > 0 && st[b][s - 1] != StepState.DONE) return false;

        if (s == 0) {
            int p = prevActive(b);
            if (p >= 0) {
                StepState ps = st[p][TANK_STEP];
                if (ps != StepState.RUNNING && ps != StepState.DONE) return false;
            }
            if (freeTank() < 0) return false;
        }

        if (current[s][m] >= 0) return false;

        if (s != TANK_STEP)
            for (int p = 0; p < b; p++) {
                if (failed[p]) continue;
                if (batches[p].machine[s] == m && st[p][s] != StepState.DONE) return false;
            }
        return true;
    }

    // ---- kafka -----------------------------------------------------------
    static void sendStart(int b, int s) {
        if (s == 0) {
            int t = freeTank();
            tankOwner[t] = b;
            batches[b].tank = t;
            batches[b].machine[TANK_STEP] = t;
            log("batch %d reserves tank %d", batches[b].id, t + 1);
        }

        int m = batches[b].machine[s];
        byte[] payload = Wire.encodeStart(PLANT[s].name(), m + ID_BASE, "batch" + batches[b].id,
            "batch" + batches[b].id + "-step" + (s + 1) + "-start",
            "duration_s", (double) duration(s, m) * SECONDS_PER_SIM_HOUR);
        producer.send(new ProducerRecord<>(topic(s),
            String.valueOf(m + ID_BASE), payload));

        st[b][s] = StepState.SENT;
        current[s][m] = b;
        log("%-16s machine %d START sent (batch %d)", PLANT[s].name(), m + ID_BASE, batches[b].id);
    }

    static Status parseStatus(byte[] payload) {
        Wire.Msg w = Wire.decode(payload);
        if (w == null) return null;
        return new Status(w.type(), w.machineType(), w.machineId(), w.batchId(),
                          w.errorCode(), w.errorReason(), w.messageId());
    }

    static int stepOf(String type) {
        for (int s = 0; s < NUM_STEPS; s++) if (PLANT[s].name().equals(type)) return s;
        return -1;
    }

    static void onStatus(Status msg) {
        String t = msg.type();
        if (!t.equals("IDLE") && !t.equals("RUNNING") && !t.equals("ERROR")) return;

        int s = stepOf(msg.machineType());
        int m = msg.machineId() - ID_BASE;
        if (s < 0 || !registry.valid(s, m)) return;

        // "joined": the machine can receive commands now. It carries no batch, so
        // it must never be read as the end of one.
        if (MachineRegistry.JOINED_MESSAGE_ID.equals(msg.messageId())) {
            if (!t.equals("IDLE")) return;
            boolean planned = m < PLANT[s].count();
            // A machine sends "joined" once per start. If it still has a batch
            // here, it restarted and lost that batch: fail it, or it waits forever.
            if (planned && current[s][m] >= 0)
                failBatch(current[s][m], s, m, "RESTARTED", "machine restarted during the batch");
            if (registry.join(s, m))
                log("%-16s machine %d joined%s", PLANT[s].name(), m + ID_BASE,
                    planned ? "" : " (not in the greedy plan, not used)");
            return;
        }
        if (m >= PLANT[s].count()) return;   // the plan only uses PLANT machines

        int b = current[s][m];
        if (b < 0) return;

        String expect = "batch" + batches[b].id;
        if (!msg.batchId().isEmpty() && !msg.batchId().equals(expect)) return;

        int hour = simHour();

        switch (t) {
            case "RUNNING" -> {
                if (st[b][s] != StepState.SENT) return;
                st[b][s] = StepState.RUNNING;
                log("%-16s machine %d running (batch %d)", PLANT[s].name(), m + ID_BASE, batches[b].id);
                recordStart(s, m, batches[b].id, hour);
                if (s == TANK_STEP) {
                    log("batch %d is in tank %d", batches[b].id, m + 1);
                    recordTank(batches[b].id, m);
                }
            }
            case "IDLE" -> {
                if (st[b][s] != StepState.RUNNING) return;
                st[b][s] = StepState.DONE;
                current[s][m] = -1;
                log("%-16s machine %d done (batch %d)", PLANT[s].name(), m + ID_BASE, batches[b].id);
                recordDone(s);
                if (s == TANK_STEP) {
                    tankOwner[m] = -1;
                    log("tank %d is free", m + 1);
                }
            }
            case "ERROR" -> failBatch(b, s, m, msg.errorCode(), msg.errorReason());
            default -> {}
        }
    }

    /** Batch b failed at step s on machine m: it stops, and frees its tank. */
    static void failBatch(int b, int s, int m, String code, String reason) {
        st[b][s] = StepState.FAILED;
        failed[b] = true;
        current[s][m] = -1;
        releaseTanksOf(b);
        err("ERROR %s machine %d (batch %d): %s %s", PLANT[s].name(), m + ID_BASE,
            batches[b].id, code, reason);
        recordError(s, m, batches[b].id, code, reason);
    }

    /** PLANT machines that have not joined yet, e.g. "boiling 0", or empty. */
    static List<String> missingMachines() {
        List<String> missing = new ArrayList<>();
        for (int s = 0; s < NUM_STEPS; s++)
            for (int m = 0; m < PLANT[s].count(); m++)
                if (!registry.isJoined(s, m)) missing.add(PLANT[s].name() + " " + (m + ID_BASE));
        return missing;
    }

    static void pollKafka(KafkaConsumer<String, byte[]> cons) {
        for (ConsumerRecord<String, byte[]> r : cons.poll(POLL_TIMEOUT)) {
            Status s = parseStatus(r.value());
            if (s != null) onStatus(s);
        }
    }

    static boolean allDone() {
        for (int b = 0; b < n; b++)
            if (!failed[b] && st[b][NUM_STEPS - 1] != StepState.DONE) return false;
        return true;
    }

    // ---- main ------------------------------------------------------------
    public static void main(String[] args) {
        n = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_BATCHES;
        if (n < 1 || n > MAX_BATCHES) {
            System.err.println("batches must be 1.." + MAX_BATCHES);
            System.exit(1);
        }
        if (TANK_STEP < 1 || TANK_STEP >= NUM_STEPS) {
            System.err.println("TANK_STEP " + TANK_STEP + " is out of range");
            System.exit(1);
        }

        String redisPw = env("REDIS_PASSWORD", "");
        var redisCfg = DefaultJedisClientConfig.builder()
                .ssl(Boolean.parseBoolean(env("REDIS_TLS", "false")));
        if (!redisPw.isEmpty()) redisCfg.user(env("REDIS_USERNAME", "default")).password(redisPw);
        redis = new Jedis(new HostAndPort(REDIS_HOST, REDIS_PORT), redisCfg.build());
        try { redis.ping(); }
        catch (Exception e) {
            System.err.println("Cannot connect to Redis: " + e.getMessage());
            System.exit(1);
        }
        redisReset();

        for (int s = 0; s < NUM_STEPS; s++)
            if (PLANT[s].count() > MAX_MACHINES) {
                System.err.println("too many machines in step " + (s + 1));
                System.exit(1);
            }

        batches = new Batch[n];
        st = new StepState[n][NUM_STEPS];
        failed = new boolean[n];
        for (StepState[] row : st) Arrays.fill(row, StepState.PENDING);
        for (int i = 0; i < n; i++) {
            batches[i] = new Batch();
            batches[i].id = i + 1;
            batches[i].release = i * RELEASE_INTERVAL;
        }
        Arrays.sort(batches, Comparator.<Batch>comparingInt(x -> x.release).thenComparingInt(x -> x.id));

        // ---- greedy planning ----
        int[][] freeAt = new int[NUM_STEPS][MAX_MACHINES];
        int prevInTank = 0;

        for (int b = 0; b < n; b++) {
            int ready = batches[b].release;
            if (b > 0 && prevInTank > ready) ready = prevInTank;

            int tank = 0;
            for (int m = 1; m < PLANT[TANK_STEP].count(); m++)
                if (freeAt[TANK_STEP][m] < freeAt[TANK_STEP][tank]) tank = m;
            if (freeAt[TANK_STEP][tank] > ready) ready = freeAt[TANK_STEP][tank];

            for (int s = 0; s < NUM_STEPS; s++) {
                int bestM = 0, bestStart = -1;
                if (s == TANK_STEP) {
                    bestM = tank;
                    bestStart = Math.max(freeAt[s][tank], ready);
                } else {
                    for (int m = 0; m < PLANT[s].count(); m++) {
                        int start = Math.max(freeAt[s][m], ready);
                        if (bestStart < 0 || start < bestStart) { bestStart = start; bestM = m; }
                    }
                }
                int finish = bestStart + duration(s, bestM);
                freeAt[s][bestM] = finish;
                batches[b].start[s] = bestStart;
                batches[b].machine[s] = bestM;
                ready = finish;
            }
            batches[b].end = ready;
            batches[b].tank = batches[b].machine[TANK_STEP];
            prevInTank = batches[b].start[TANK_STEP];
        }

        System.out.println("Planned tank assignment (real tanks are picked at run time):");
        for (Batch bt : batches)
            System.out.printf("  batch %2d -> tank %d (planned entry h%d)%n",
                    bt.id, bt.tank + 1, bt.start[TANK_STEP]);
        System.out.println();

        int plannedMakespan = Arrays.stream(batches).mapToInt(x -> x.end).max().orElse(0);

        for (int[] row : current) Arrays.fill(row, -1);
        Arrays.fill(tankOwner, -1);

        // ---- Kafka ----
        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        pp.put(ProducerConfig.ACKS_CONFIG, "all");
        producer = new KafkaProducer<>(pp);

        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP);
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        cp.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, "5000");   
        KafkaConsumer<String, byte[]> cons = new KafkaConsumer<>(cp);
        cons.subscribe(STATUS_TOPIC_PATTERN);

        hbStart();

        Instant warm = Instant.now();
        while (Duration.between(warm, Instant.now()).toSeconds() < WARMUP_S) {
            pollKafka(cons);
            hbPoll();
        }

        // ---- wait until every planned machine has joined ----
        if (!DISCOVERY) {
            registry.joinAll(Arrays.stream(PLANT).mapToInt(Step::count).toArray());
            System.out.println("Machine discovery off: using the PLANT machine counts.");
        }
        Instant lastReport = Instant.EPOCH;
        List<String> missing;
        while (!(missing = missingMachines()).isEmpty()) {
            if (Duration.between(lastReport, Instant.now()).toSeconds() >= 10) {
                System.out.printf("Waiting for %d machines to join: %s%n", missing.size(),
                        String.join(", ", missing.subList(0, Math.min(missing.size(), 6)))
                        + (missing.size() > 6 ? ", ..." : ""));
                lastReport = Instant.now();
            }
            pollKafka(cons);
            hbPoll();
        }
        System.out.println("All planned machines have joined.");

        // ---- run the schedule, driven by machine statuses ----
        t0 = Instant.now();

        while (!allDone()) {
            for (int b = 0; b < n; b++)
                for (int s = 0; s < NUM_STEPS; s++)
                    if (canStart(b, s)) sendStart(b, s);

            pollKafka(cons);
            hbPoll();
        }

        int nfailed = 0;
        for (boolean f : failed) if (f) nfailed++;

        System.out.printf("%nPlanned makespan: %d hours, actual: %d hours, failed batches: %d%n",
                plannedMakespan, simHour(), nfailed);

        hbStop();
        cons.close();
        producer.close();
        redis.close();
        System.exit(nfailed > 0 ? 1 : 0);
    }
}
