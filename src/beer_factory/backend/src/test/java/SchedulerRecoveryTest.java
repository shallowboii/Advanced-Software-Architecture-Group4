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

class SchedulerRecoveryTest {
    private MockProducer<String, byte[]> producer;
    private final Map<String, String> lastError = new HashMap<>();
    private RecoveryRedis redis;

    @BeforeEach void setup() {
        producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        redis = new RecoveryRedis() {
            @Override public long hset(String key, Map<String, String> values) {
                assertEquals("brewery:last_error", key);
                lastError.putAll(values);
                return 1;
            }
            @Override public long hset(String key, String field, String value) { return 1; }
        };
        GreedyScheduler.producer = producer;
        GreedyScheduler.redis = redis;
        GreedyScheduler.n = 1;
        GreedyScheduler.batches = new GreedyScheduler.Batch[2];
        GreedyScheduler.st = new GreedyScheduler.StepState[2][GreedyScheduler.NUM_STEPS];
        GreedyScheduler.failed = new boolean[2];
        for (var row : GreedyScheduler.st) Arrays.fill(row, GreedyScheduler.StepState.PENDING);
        for (var row : GreedyScheduler.current) Arrays.fill(row, -1);
        Arrays.fill(GreedyScheduler.tankOwner, -1);
        for (int b = 0; b < 2; b++) {
            GreedyScheduler.batches[b] = new GreedyScheduler.Batch();
            GreedyScheduler.batches[b].id = b + 1;
        }
        GreedyScheduler.recovery = GreedyScheduler.newRecovery();
        prepareConsumer(GreedyScheduler.recovery);
        GreedyScheduler.hbInbox.clear();
        GreedyScheduler.hbTab.clear();

        StarScheduler.producer = producer;
        StarScheduler.redis = redis;
        StarScheduler.n = StarScheduler.started = 1;
        StarScheduler.isMashing = false;
        StarScheduler.clarifiedWortBatches = 0;
        for (var row : StarScheduler.st) Arrays.fill(row, StarScheduler.StepState.PENDING);
        for (var row : StarScheduler.current) Arrays.fill(row, -1);
        Arrays.fill(StarScheduler.failed, false);
        Arrays.fill(StarScheduler.tanksStatus, 0);
        Arrays.fill(StarScheduler.tankEnd, 0);
        Arrays.fill(StarScheduler.batches, null);
        StarScheduler.batches[0] = new StarScheduler.Batch();
        StarScheduler.batches[0].id = 1;
        StarScheduler.recovery = StarScheduler.newRecovery();
        prepareConsumer(StarScheduler.recovery);
        StarScheduler.hbInbox.clear();
        StarScheduler.hbTab.clear();
    }

    private HeartbeatMonitor monitor(boolean star) {
        return star ? StarScheduler.recovery.monitor : GreedyScheduler.recovery.monitor;
    }

    private void prepareConsumer(SchedulerRecovery recovery) {
        try (MockConsumer<String, byte[]> consumer = new MockConsumer<>(OffsetResetStrategy.LATEST)) {
            var partitions = Arrays.stream(GreedyScheduler.PLANT)
                    .map(step -> new TopicPartition(GreedyScheduler.TOPIC_PREFIX + "machine." + step.name(), 0))
                    .toList();
            consumer.assign(partitions);
            Map<TopicPartition, Long> ends = new HashMap<>();
            for (var partition : partitions) ends.put(partition, 42L);
            consumer.updateEndOffsets(ends);
            recovery.pollKafka(consumer, Duration.ZERO);
            for (var partition : partitions) assertEquals(42L, consumer.position(partition));
        }
    }

    private byte[] heartbeat(String type, int id) {
        byte[] payload = new byte[36];
        byte[] name = (type.toUpperCase(java.util.Locale.ROOT) + "-" + id).getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(name, 0, payload, 4, name.length);
        return payload;
    }

    private void receiveHeartbeat(boolean star, String type, long time) {
        int id = star ? StarScheduler.ID_BASE : GreedyScheduler.ID_BASE;
        if (star) {
            StarScheduler.hbInbox.add(new StarScheduler.Heartbeat(heartbeat(type, id), Instant.now(), time));
            StarScheduler.hbPoll();
        } else {
            GreedyScheduler.hbInbox.add(new GreedyScheduler.Heartbeat(heartbeat(type, id), Instant.now(), time));
            GreedyScheduler.hbPoll();
        }
    }

    private void receiveStatus(boolean star, String type, String status, String batch, long offset) {
        int id = star ? StarScheduler.ID_BASE : GreedyScheduler.ID_BASE;
        String topic = (star ? StarScheduler.TOPIC_PREFIX : GreedyScheduler.TOPIC_PREFIX) + "machine." + type;
        byte[] payload = Wire.encodeStatus(status, type, id, batch, "", "");
        var record = new ConsumerRecord<>(topic, 0, offset, String.valueOf(id), payload);
        if (star) {
            if (!StarScheduler.recovery.consumeStatus(record))
                StarScheduler.onStatus(StarScheduler.parseStatus(payload));
        } else {
            if (!GreedyScheduler.recovery.consumeStatus(record))
                GreedyScheduler.onStatus(GreedyScheduler.parseStatus(payload));
        }
    }

    private boolean allDone(boolean star) {
        return star ? StarScheduler.allDone() : GreedyScheduler.allDone();
    }

    @ParameterizedTest
    @CsvSource({"false,0", "true,0", "false,2", "true,2", "false,4", "true,4", "false,5", "true,5"})
    void activeBatchFailsAndMachineWaitsForRecoveryFlush(boolean star, int step) {
        String type = GreedyScheduler.PLANT[step].name();
        if (star) {
            StarScheduler.current[step][0] = 0;
            StarScheduler.st[0][step] = step == 2 ? StarScheduler.StepState.SENT : StarScheduler.StepState.RUNNING;
            StarScheduler.isMashing = step == 0;
            if (step == 4) {
                StarScheduler.batches[0].tank = 0;
                StarScheduler.tanksStatus[0] = 1;
                StarScheduler.tankEnd[0] = Long.MAX_VALUE;
            }
        } else {
            GreedyScheduler.current[step][0] = 0;
            GreedyScheduler.st[0][step] = step == 2 ? GreedyScheduler.StepState.SENT : GreedyScheduler.StepState.RUNNING;
            GreedyScheduler.tankOwner[0] = 0;
            GreedyScheduler.batches[0].tank = 0;
        }

        long timeout = star ? StarScheduler.HEARTBEAT_TIMEOUT_NS : GreedyScheduler.HEARTBEAT_TIMEOUT_NS;
        receiveHeartbeat(star, type, System.nanoTime() - timeout);
        assertEquals("E_HEARTBEAT", lastError.get("code"));
        assertEquals("1", lastError.get("batch"));
        String identity = type.toUpperCase(java.util.Locale.ROOT) + "-"
                + (star ? StarScheduler.ID_BASE : GreedyScheduler.ID_BASE);
        assertEquals(Set.of(identity), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
        assertFalse(allDone(star), "The backend must stay alive to flush even its last failed batch");
        assertTrue(producer.history().isEmpty(), "FLUSH waits for a returning heartbeat");

        if (star) {
            assertTrue(StarScheduler.failed[0]);
            assertEquals(StarScheduler.StepState.FAILED, StarScheduler.st[0][step]);
            assertEquals(-1, StarScheduler.current[step][0]);
            assertFalse(StarScheduler.isMashing);
            assertEquals(0, StarScheduler.tanksStatus[0]);
            assertEquals(step == 4 ? 1 : -1, StarScheduler.idleMachine(step));
            if (step == 4) {
                assertEquals(23, StarScheduler.freeTank());
                assertEquals(1, StarScheduler.selectFreeTank());
            }
        } else {
            assertTrue(GreedyScheduler.failed[0]);
            assertEquals(GreedyScheduler.StepState.FAILED, GreedyScheduler.st[0][step]);
            assertEquals(-1, GreedyScheduler.current[step][0]);
            assertEquals(-1, GreedyScheduler.tankOwner[0]);
            if (step > 0) GreedyScheduler.st[1][step - 1] = GreedyScheduler.StepState.DONE;
            assertFalse(GreedyScheduler.canStart(1, step));
            if (step == 4) assertEquals(1, GreedyScheduler.freeTank());
        }

        // A stale completion received during the outage cannot advance the batch.
        receiveStatus(star, type, "IDLE", "batch1", 0);
        assertTrue(producer.history().isEmpty());
        receiveHeartbeat(star, type, System.nanoTime());
        assertEquals(1, producer.history().size());
        assertEquals("FLUSH", Wire.decode(producer.history().get(0).value()).type());
        assertFalse(allDone(star));
        receiveStatus(star, type, "IDLE", "batch1", 0); // Before FLUSH's offset.
        assertTrue(monitor(star).hasPendingRecovery());
        // Controllers restarted by Kubernetes can respond with an empty batch ID.
        receiveStatus(star, type, "IDLE", "", 1);
        assertFalse(monitor(star).hasPendingRecovery());
        assertTrue(allDone(star));
        assertTrue(redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY).isEmpty());
        if (star) {
            assertEquals(StarScheduler.StepState.FAILED, StarScheduler.st[0][step]);
            assertEquals(0, StarScheduler.idleMachine(step));
        } else {
            assertEquals(GreedyScheduler.StepState.FAILED, GreedyScheduler.st[0][step]);
            assertTrue(GreedyScheduler.canStart(1, step));
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void restartPreservesMarkersAcrossEitherSchedulerAndFlushesOnlyMatchingMachines(boolean firstStar, boolean restartedStar) {
        String identity = "BOILING-" + (firstStar ? StarScheduler.ID_BASE : GreedyScheduler.ID_BASE);
        monitor(firstStar).heartbeat(identity, 0);
        monitor(firstStar).expire(HeartbeatMonitor.TIMEOUT_NS);
        assertEquals(Set.of(identity), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));

        if (restartedStar) {
            StarScheduler.recovery = StarScheduler.newRecovery();
            prepareConsumer(StarScheduler.recovery);
            StarScheduler.redisReset();
        } else {
            GreedyScheduler.recovery = GreedyScheduler.newRecovery();
            prepareConsumer(GreedyScheduler.recovery);
            GreedyScheduler.redisReset();
        }
        assertEquals(Set.of(identity), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
        if (restartedStar) StarScheduler.recovery.restoreRecoveries();
        else GreedyScheduler.recovery.restoreRecoveries();
        int id = restartedStar ? StarScheduler.ID_BASE : GreedyScheduler.ID_BASE;
        assertFalse(monitor(restartedStar).available("boiling", id));
        assertTrue(monitor(restartedStar).available("mashing", id));
        assertFalse(allDone(restartedStar));

        receiveHeartbeat(restartedStar, "mashing", System.nanoTime());
        assertTrue(producer.history().isEmpty());
        receiveHeartbeat(restartedStar, "boiling", System.nanoTime());
        assertEquals(1, producer.history().size());
        assertEquals("boiling", Wire.decode(producer.history().get(0).value()).machineType());
        assertEquals(Set.of(identity), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
        receiveStatus(restartedStar, "boiling", "IDLE", "", 1);
        assertTrue(redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY).isEmpty());
        assertTrue(monitor(restartedStar).available("boiling", id));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void restoredFlushWaitsUntilKafkaReadPositionsAreInitialized(boolean star) {
        SchedulerRecovery recovery = star ? StarScheduler.newRecovery() : GreedyScheduler.newRecovery();
        int id = star ? StarScheduler.ID_BASE : GreedyScheduler.ID_BASE;
        String identity = "BOILING-" + id;
        redis.sadd(HeartbeatMonitor.STALE_MACHINES_KEY, identity);
        recovery.restoreRecoveries();
        recovery.heartbeat(identity, 0);
        recovery.poll(0);
        assertTrue(producer.history().isEmpty(), "Must not send FLUSH before initial reset=latest resolves");
        assertFalse(recovery.available("boiling", id));
        prepareConsumer(recovery);
        recovery.poll(0);
        assertEquals(1, producer.history().size());
        assertEquals("FLUSH", Wire.decode(producer.history().get(0).value()).type());
        assertEquals(Set.of(identity), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void operatorStopFailsTheBatchAndBlocksTheMachineUntilResume(boolean star) {
        var recovery = star ? StarScheduler.recovery : GreedyScheduler.recovery;
        int id = star ? StarScheduler.ID_BASE : GreedyScheduler.ID_BASE;
        if (star) {
            StarScheduler.current[0][0] = 0;
            StarScheduler.st[0][0] = StarScheduler.StepState.RUNNING;
            StarScheduler.isMashing = true;
        } else {
            GreedyScheduler.current[0][0] = 0;
            GreedyScheduler.st[0][0] = GreedyScheduler.StepState.RUNNING;
        }
        receiveHeartbeat(star, "mashing", System.nanoTime());
        var requested = recovery.requestControl("stop", "mashing", id);
        recovery.poll(System.nanoTime());
        assertEquals("STOPPING", requested.join().status());
        assertEquals("E_STOPPED", lastError.get("code"));
        receiveStatus(star, "mashing", "IDLE", "batch1", 10);
        String command = Wire.decode(producer.history().get(0).value()).messageId();
        byte[] ack = Wire.encodeStatus("STOP_ACK", "mashing", id, "batch1", "", "", command);
        assertTrue(recovery.consumeStatus(new ConsumerRecord<>(
                (star ? StarScheduler.TOPIC_PREFIX : GreedyScheduler.TOPIC_PREFIX) + "machine.mashing",
                0, 11, String.valueOf(id), ack)));
        assertFalse(recovery.available("mashing", id));
        assertFalse(allDone(star));
        if (star) {
            assertTrue(StarScheduler.failed[0]);
            assertEquals(StarScheduler.StepState.FAILED, StarScheduler.st[0][0]);
            assertEquals(-1, StarScheduler.idleMachine(0));
        } else {
            assertTrue(GreedyScheduler.failed[0]);
            assertEquals(GreedyScheduler.StepState.FAILED, GreedyScheduler.st[0][0]);
            assertFalse(GreedyScheduler.canStart(1, 0));
        }
        var resumed = recovery.requestControl("resume", "mashing", id);
        recovery.poll(System.nanoTime());
        assertEquals("ENABLED", resumed.join().status());
        assertTrue(recovery.available("mashing", id));
        assertTrue(allDone(star));
    }
}
