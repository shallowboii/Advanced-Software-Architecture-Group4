import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

public class SchedulerRecoveryTest {
    private MockProducer<String, byte[]> producer;
    private final Map<String, String> lastError = new HashMap<>();
    private RecoveryRedis redis;
    private GreedyScheduler greedy;
    private StarScheduler star;

    @BeforeEach public void setup() {
        producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        redis = new RecoveryRedis() {
            @Override public long hset(String key, Map<String, String> values) {
                assertEquals("brewery:last_error", key);
                lastError.putAll(values);
                return 1;
            }
            @Override public long hset(String key, String field, String value) { return 1; }
        };
        greedy = (GreedyScheduler) create(false);
        star = (StarScheduler) create(true);
    }

    private Scheduler scheduler(boolean useStar) { return useStar ? star : greedy; }
    private HeartbeatMonitor monitor(boolean useStar) { return scheduler(useStar).recovery.monitor; }

    private Scheduler create(boolean useStar) {
        Scheduler scheduler = useStar ? new StarScheduler(1) : new GreedyScheduler(1);
        scheduler.producer = producer;
        scheduler.redis = redis;
        scheduler.started = 1;
        scheduler.discovery = false; // the planned machines, as without discovery
        prepareConsumer(scheduler.recovery);
        return scheduler;
    }

    /** Gives the recovery its Kafka read positions, so it may send STOP and FLUSH. */
    static void prepareConsumer(SchedulerRecovery recovery) {
        try (MockConsumer<String, byte[]> consumer = new MockConsumer<>(OffsetResetStrategy.LATEST)) {
            var partitions = Arrays.stream(Plant.STEPS)
                    .map(step -> new TopicPartition(BackendConfig.topic(step.name()), 0)).toList();
            consumer.assign(partitions);
            Map<TopicPartition, Long> ends = new HashMap<>();
            for (var partition : partitions) ends.put(partition, 42L);
            consumer.updateEndOffsets(ends);
            recovery.pollKafka(consumer, Duration.ZERO);
            for (var partition : partitions) assertEquals(42L, consumer.position(partition));
        }
    }

    private void receiveHeartbeat(boolean useStar, String type, long time) {
        receive(useStar, new MachineId(type, BackendConfig.ID_BASE).name(), time, false);
    }

    private void receive(boolean useStar, String name, long time, boolean register) {
        byte[] payload = new byte[36];
        byte[] bytes = name.getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(bytes, 0, payload, 4, bytes.length);
        Scheduler scheduler = scheduler(useStar);
        scheduler.heartbeats.receive(payload, Instant.now(), time, register);
        scheduler.pollHeartbeats();
    }

    private void receiveStatus(boolean useStar, String type, String status, String batch, long offset) {
        int id = BackendConfig.ID_BASE;
        byte[] payload = Wire.encodeStatus(status, type, id, batch, "", "");
        scheduler(useStar).consume(new ConsumerRecord<>(BackendConfig.topic(type), 0, offset, String.valueOf(id), payload));
    }

    @ParameterizedTest
    @CsvSource({"false,0", "true,0", "false,2", "true,2", "false,4", "true,4", "false,5", "true,5"})
    public void activeBatchFailsAndMachineWaitsForRecoveryFlush(boolean useStar, int step) {
        Scheduler scheduler = scheduler(useStar);
        String type = Plant.STEPS[step].name();
        scheduler.current[step][0] = 0;
        scheduler.st[0][step] = step == 2 ? Scheduler.StepState.SENT : Scheduler.StepState.RUNNING;
        scheduler.batches[0].tank = 0;
        if (useStar && step == Plant.TANK_STEP) star.tankEnd[0] = Long.MAX_VALUE;
        if (!useStar) greedy.tankOwner[0] = 0;

        receiveHeartbeat(useStar, type, System.nanoTime() - HeartbeatMonitor.TIMEOUT_NS);
        assertEquals("E_HEARTBEAT", lastError.get("code"));
        assertEquals("1", lastError.get("batch"));
        String identity = new MachineId(type, BackendConfig.ID_BASE).name();
        assertEquals(Set.of(identity), redis.smembers(RedisMachineSet.STALE));
        // A silent machine may never return (scaled down); its marker stays in Redis for later runs.
        assertTrue(scheduler.allDone(), "A silent machine must not keep the run alive");
        assertTrue(producer.history().isEmpty(), "FLUSH waits for a returning heartbeat");
        assertTrue(scheduler.failed[0]);
        assertEquals(Scheduler.StepState.FAILED, scheduler.st[0][step]);
        assertEquals(-1, scheduler.current[step][0]);
        assertEquals(step == Plant.TANK_STEP ? 1 : -1, scheduler.idleMachine(step));
        if (useStar && step == Plant.TANK_STEP) assertEquals(23, star.freeTankCount());
        if (!useStar) {
            assertEquals(-1, greedy.tankOwner[0]);
            if (step == Plant.TANK_STEP) assertEquals(1, greedy.freeTank());
        }

        receiveStatus(useStar, type, "IDLE", "batch1", 0);
        assertTrue(producer.history().isEmpty());
        receiveHeartbeat(useStar, type, System.nanoTime());
        assertEquals(1, producer.history().size());
        assertEquals("FLUSH", Wire.decode(producer.history().get(0).value()).type());
        assertFalse(scheduler.allDone());
        receiveStatus(useStar, type, "IDLE", "batch1", 0);
        assertTrue(monitor(useStar).hasPendingRecovery(), "An IDLE preceding FLUSH must not unlock");
        receiveStatus(useStar, type, "IDLE", "", 1);
        assertFalse(monitor(useStar).hasPendingRecovery());
        assertTrue(scheduler.allDone());
        assertTrue(redis.smembers(RedisMachineSet.STALE).isEmpty());
        assertEquals(Scheduler.StepState.FAILED, scheduler.st[0][step]);
        assertEquals(0, scheduler.idleMachine(step));
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void restartPreservesMarkersAcrossEitherSchedulerAndFlushesOnlyMatchingMachines(boolean firstStar, boolean restartedStar) {
        String identity = new MachineId("boiling", BackendConfig.ID_BASE).name();
        monitor(firstStar).heartbeat(identity, 0);
        monitor(firstStar).expire(HeartbeatMonitor.TIMEOUT_NS);
        assertEquals(Set.of(identity), redis.smembers(RedisMachineSet.STALE));

        Scheduler restarted = create(restartedStar);
        if (restartedStar) star = (StarScheduler) restarted;
        else greedy = (GreedyScheduler) restarted;
        restarted.store.reset();
        assertEquals(Set.of(identity), redis.smembers(RedisMachineSet.STALE));
        restarted.recovery.restoreRecoveries();
        assertFalse(monitor(restartedStar).available("boiling", BackendConfig.ID_BASE));
        assertTrue(monitor(restartedStar).available("mashing", BackendConfig.ID_BASE));
        assertFalse(restarted.allDone());

        receiveHeartbeat(restartedStar, "mashing", System.nanoTime());
        assertTrue(producer.history().isEmpty());
        receiveHeartbeat(restartedStar, "boiling", System.nanoTime());
        assertEquals(1, producer.history().size());
        assertEquals("boiling", Wire.decode(producer.history().get(0).value()).machineType());
        assertEquals(Set.of(identity), redis.smembers(RedisMachineSet.STALE));
        receiveStatus(restartedStar, "boiling", "IDLE", "", 1);
        assertTrue(redis.smembers(RedisMachineSet.STALE).isEmpty());
        assertTrue(monitor(restartedStar).available("boiling", BackendConfig.ID_BASE));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void restoredFlushWaitsUntilKafkaReadPositionsAreInitialized(boolean useStar) {
        Scheduler scheduler = useStar ? new StarScheduler(1) : new GreedyScheduler(1);
        scheduler.producer = producer;
        scheduler.redis = redis;
        var recovery = scheduler.recovery;
        String identity = new MachineId("boiling", BackendConfig.ID_BASE).name();
        redis.sadd(RedisMachineSet.STALE, identity);
        recovery.restoreRecoveries();
        recovery.heartbeat(identity, 0);
        recovery.poll(0);
        assertTrue(producer.history().isEmpty(), "Must not send FLUSH before initial reset=latest resolves");
        assertFalse(recovery.available("boiling", BackendConfig.ID_BASE));
        prepareConsumer(recovery);
        recovery.poll(0);
        assertEquals(1, producer.history().size());
        assertEquals("FLUSH", Wire.decode(producer.history().get(0).value()).type());
        assertEquals(Set.of(identity), redis.smembers(RedisMachineSet.STALE));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void operatorStopFailsTheBatchAndBlocksTheMachineUntilResume(boolean useStar) {
        Scheduler scheduler = scheduler(useStar);
        var recovery = scheduler.recovery;
        int id = BackendConfig.ID_BASE;
        scheduler.current[0][0] = 0;
        scheduler.st[0][0] = Scheduler.StepState.RUNNING;
        receiveHeartbeat(useStar, "mashing", System.nanoTime());
        var requested = recovery.requestControl("stop", "mashing", id);
        recovery.poll(System.nanoTime());
        assertEquals("STOPPING", requested.join().status());
        assertEquals("E_STOPPED", lastError.get("code"));
        receiveStatus(useStar, "mashing", "IDLE", "batch1", 10);
        String command = Wire.decode(producer.history().get(0).value()).messageId();
        byte[] ack = Wire.encodeStatus("STOP_ACK", "mashing", id, "batch1", "", "", command);
        scheduler.consume(new ConsumerRecord<>(BackendConfig.topic("mashing"), 0, 11, String.valueOf(id), ack));
        assertFalse(recovery.available("mashing", id));
        assertFalse(scheduler.allDone());
        assertTrue(scheduler.failed[0]);
        assertEquals(Scheduler.StepState.FAILED, scheduler.st[0][0]);
        assertEquals(-1, scheduler.idleMachine(0));
        var resumed = recovery.requestControl("resume", "mashing", id);
        recovery.poll(System.nanoTime());
        assertEquals("ENABLED", resumed.join().status());
        assertTrue(recovery.available("mashing", id));
        assertTrue(scheduler.allDone());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void operatorControlTopicStopsAndResumesByName(boolean useStar) {
        // What the dashboard publishes on the MQTT "control" topic.
        Scheduler scheduler = scheduler(useStar);
        int id = BackendConfig.ID_BASE;
        String name = new MachineId("mashing", id).name();
        receiveHeartbeat(useStar, "mashing", System.nanoTime());
        scheduler.heartbeats.receiveControl("stop " + name + "\n");
        scheduler.heartbeats.receiveControl("explode " + name);
        scheduler.heartbeats.receiveControl("stop NOT-A-MACHINE");
        scheduler.heartbeats.receiveControl("stop");
        scheduler.pollHeartbeats();
        assertFalse(scheduler.recovery.available("mashing", id));
        assertEquals(1, producer.history().size());
        assertEquals("STOP", Wire.decode(producer.history().get(0).value()).type());
        String command = Wire.decode(producer.history().get(0).value()).messageId();
        byte[] ack = Wire.encodeStatus("STOP_ACK", "mashing", id, "", "", "", command);
        scheduler.consume(new ConsumerRecord<>(BackendConfig.topic("mashing"), 0, 11, String.valueOf(id), ack));
        scheduler.heartbeats.receiveControl("resume " + name);
        receiveHeartbeat(useStar, "mashing", System.nanoTime());
        assertTrue(scheduler.recovery.available("mashing", id));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void anyInstanceOfAKnownTypeCanRegister(boolean useStar) {
        var recovery = scheduler(useStar).recovery;
        // Naming rule shared with the C machines: upper-case Kafka machine type, dash, ID.
        for (var step : Plant.STEPS)
            assertTrue(recovery.register(step.name().toUpperCase(java.util.Locale.ROOT) + "-" + BackendConfig.ID_BASE));
        assertTrue(recovery.register(new MachineId("boiling", BackendConfig.ID_BASE + 1).name()), "extra instance");
        assertFalse(recovery.register("UNKNOWN-0"));
        assertFalse(recovery.register(new MachineId("boiling", BackendConfig.ID_BASE + Plant.MAX_MACHINES).name()));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void machineThatRegistersAgainRestartedAndLostItsBatch(boolean useStar) {
        Scheduler scheduler = scheduler(useStar);
        scheduler.discovery = true;
        receiveHeartbeat(useStar, "boiling", System.nanoTime());
        scheduler.current[2][0] = 0;
        scheduler.st[0][2] = Scheduler.StepState.RUNNING;

        receive(useStar, new MachineId("boiling", BackendConfig.ID_BASE).name(), System.nanoTime(), true);
        assertEquals("RESTARTED", lastError.get("code"));
        assertTrue(scheduler.failed[0]);
        assertEquals(-1, scheduler.current[2][0]);
        assertEquals(-1, scheduler.idleMachine(2), "No work until it heartbeats, i.e. has joined Kafka again");

        receiveHeartbeat(useStar, "boiling", System.nanoTime());
        assertEquals(0, scheduler.idleMachine(2));
        assertTrue(producer.history().isEmpty(), "A restarted process needs no FLUSH");
    }
}
