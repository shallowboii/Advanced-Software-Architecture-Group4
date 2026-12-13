package recovery;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import infra.Wire;
import plant.MachineId;

import static org.junit.jupiter.api.Assertions.*;

public class HeartbeatMonitorTest {
    private static final long INTERVAL = HeartbeatMonitor.INTERVAL_NS;
    private static final long TIMEOUT = 3 * INTERVAL;
    private static final int ID = 7;
    private static final String TOPIC = "test.machine.boiling";
    private final List<MachineId> failures = new ArrayList<>();
    private HeartbeatMonitor monitor;
    private MockProducer<String, byte[]> producer;
    private RecoveryRedis redis;

    @BeforeEach public void setup() {
        redis = new RecoveryRedis();
        monitor = newMonitor();
        producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
    }

    private HeartbeatMonitor newMonitor() {
        return new HeartbeatMonitor(MachineId.catalog(Map.of("boiling", 1, "fermentation_maturation", 24), ID),
                "test.", TIMEOUT, failures::add, () -> redis);
    }

    private void recover(long now) {
        monitor.heartbeat("BOILING-7", 0);
        monitor.expire(TIMEOUT);
        monitor.heartbeat("BOILING-7", now);
        monitor.flushRecovered(producer, now);
    }

    private boolean status(String type, long offset) {
        return monitor.recoveryStatus("boiling", ID, type,
                new ConsumerRecord<>(TOPIC, 0, offset, "7", new byte[0]));
    }

    @Test public void missedHeartbeatConfigurationIsValidated() {
        assertEquals(2, HeartbeatMonitor.parseMissedLimit(null));
        assertEquals(2, HeartbeatMonitor.parseMissedLimit(""));
        assertEquals(1, HeartbeatMonitor.parseMissedLimit("1"));
        assertEquals(12, HeartbeatMonitor.parseMissedLimit("12"));
        assertEquals(1844674407, HeartbeatMonitor.parseMissedLimit("1844674407"));
        for (String value : new String[]{"0", "-1", "+1", " 6", "6 ", "1.5", "bad",
                "1844674408", "2147483648"})
            assertThrows(IllegalArgumentException.class, () -> HeartbeatMonitor.parseMissedLimit(value));
    }

    @Test public void expiresAtExactlyTheConfiguredNumberOfRealIntervals() {
        monitor.heartbeat("BOILING-7", 0);
        monitor.expire(TIMEOUT - 1);
        assertTrue(monitor.available("boiling", ID));
        monitor.expire(TIMEOUT);
        assertFalse(monitor.available("boiling", ID));
        assertEquals(Set.of("BOILING-7"), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
        assertEquals(List.of(new MachineId("boiling", ID)), failures);
        monitor.expire(TIMEOUT + INTERVAL);
        assertEquals(1, failures.size());
        monitor.flushRecovered(producer, TIMEOUT + INTERVAL);
        assertTrue(producer.history().isEmpty(), "Never send FLUSH while still silent");
    }

    @Test public void firstAndRegularHeartbeatsDoNotFlushAndUnknownIdentitiesAreIgnored() {
        assertFalse(monitor.heartbeat("BOILING-6", 0));
        assertFalse(monitor.heartbeat("BOILING-8", 0));
        assertFalse(monitor.heartbeat("UNKNOWN-7", 0));
        for (int i = 0; i < 10; i++) {
            monitor.heartbeat("BOILING-7", i * INTERVAL);
            monitor.expire(i * INTERVAL);
            monitor.flushRecovered(producer, i * INTERVAL);
        }
        assertTrue(producer.history().isEmpty());
        assertTrue(failures.isEmpty());
        assertFalse(monitor.hasPendingRecovery());
        assertTrue(redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY).isEmpty());
        assertTrue(monitor.available("fermentation_maturation", 30), "Unseen machines support mocks");
    }

    @Test public void afterARestartEachMachinesFirstHeartbeatFlushesOnce() {
        monitor.flushOnFirstHeartbeat();
        monitor.heartbeat("BOILING-7", 0);
        monitor.flushRecovered(producer, 0);
        assertEquals("FLUSH", Wire.decode(producer.history().get(0).value()).type());
        assertFalse(monitor.available("boiling", ID), "No START before the old batch is gone");
        assertTrue(monitor.hasPendingRecovery());
        assertTrue(status("IDLE", 1));
        assertTrue(monitor.available("boiling", ID));
        monitor.heartbeat("BOILING-7", INTERVAL);
        monitor.flushRecovered(producer, INTERVAL);
        assertEquals(1, producer.history().size(), "Only the first heartbeat flushes");
        assertTrue(failures.isEmpty());
    }

    @Test public void returningHeartbeatSendsBinaryFlushAndWaitsForANewerIdle() {
        recover(TIMEOUT);
        assertEquals(1, producer.history().size());
        var sent = producer.history().get(0);
        assertEquals(TOPIC, sent.topic());
        assertEquals("7", sent.key());
        assertEquals(Wire.SIZE, sent.value().length);
        var flush = Wire.decode(sent.value());
        assertEquals("FLUSH", flush.type());
        assertEquals("boiling", flush.machineType());
        assertEquals(ID, flush.machineId());
        assertEquals("", flush.batchId());
        assertEquals(0, ByteBuffer.wrap(sent.value()).order(ByteOrder.LITTLE_ENDIAN).getLong(Wire.O_NPARAMS));
        assertFalse(monitor.available("boiling", ID));
        assertTrue(status("RUNNING", 1));
        assertTrue(status("ERROR", 2));
        assertTrue(status("IDLE", 0), "IDLE preceding FLUSH must be consumed without unlocking");
        assertFalse(monitor.available("boiling", ID));
        assertTrue(status("IDLE", 3));
        assertTrue(monitor.available("boiling", ID));
        assertFalse(monitor.hasPendingRecovery());
        monitor.heartbeat("BOILING-7", TIMEOUT + INTERVAL);
        monitor.flushRecovered(producer, TIMEOUT + INTERVAL);
        assertEquals(1, producer.history().size(), "Healthy heartbeats must not repeat FLUSH");
    }

    @Test public void gapBetweenQueuedHeartbeatsStillRequiresFlush() {
        monitor.heartbeat("BOILING-7", 0);
        // No expire() call in between: simulates draining a delayed MQTT inbox.
        monitor.heartbeat("BOILING-7", TIMEOUT);
        monitor.flushRecovered(producer, TIMEOUT);
        assertEquals(1, failures.size());
        assertEquals("FLUSH", Wire.decode(producer.history().get(0).value()).type());
    }

    @Test public void expiredQueuedHeartbeatDoesNotMakeTheMachineAvailable() {
        monitor.heartbeat("BOILING-7", 0);
        monitor.expire(TIMEOUT);
        monitor.heartbeat("BOILING-7", TIMEOUT);
        monitor.expire(2 * TIMEOUT);
        monitor.flushRecovered(producer, 2 * TIMEOUT);
        assertTrue(producer.history().isEmpty());
        assertFalse(monitor.available("boiling", ID));
    }

    @Test public void aSecondOutageRequiresAnotherFlushForOnlyTheAffectedTank() {
        String tank = "FERMENTATION_MATURATION-30";
        monitor.heartbeat(tank, 0);
        monitor.heartbeat(tank, TIMEOUT);
        monitor.flushRecovered(producer, TIMEOUT);
        assertEquals("30", producer.history().get(0).key());
        assertFalse(monitor.available("fermentation_maturation", 30));
        assertTrue(monitor.available("fermentation_maturation", 29));
        monitor.expire(2 * TIMEOUT);
        monitor.heartbeat(tank, 2 * TIMEOUT);
        monitor.flushRecovered(producer, 2 * TIMEOUT);
        assertEquals(2, producer.history().size());
        assertEquals(2, failures.size());
    }

    @Test public void idleArrivingBeforeProducerAcknowledgmentIsRemembered() {
        producer = new MockProducer<>(false, new StringSerializer(), new ByteArraySerializer());
        recover(TIMEOUT);
        assertTrue(status("IDLE", 1));
        assertFalse(monitor.available("boiling", ID));
        assertTrue(producer.completeNext());
        monitor.flushRecovered(producer, TIMEOUT + 1);
        assertTrue(monitor.available("boiling", ID));
        assertFalse(monitor.hasPendingRecovery());
    }

    @Test public void failedAsynchronousDeliveryRetriesWithoutUnlockingTheMachine() {
        producer = new MockProducer<>(false, new StringSerializer(), new ByteArraySerializer());
        recover(TIMEOUT);
        assertTrue(status("IDLE", 1));
        assertFalse(monitor.available("boiling", ID), "Delivery is still pending");
        assertTrue(producer.errorNext(new KafkaException("broker unavailable")));
        monitor.flushRecovered(producer, TIMEOUT + INTERVAL - 1);
        assertEquals(1, producer.history().size());
        monitor.flushRecovered(producer, TIMEOUT + INTERVAL);
        assertEquals(2, producer.history().size());
        assertFalse(monitor.available("boiling", ID));
        assertTrue(producer.completeNext());
        assertTrue(status("IDLE", 10));
        assertTrue(monitor.available("boiling", ID));
    }

    @Test public void failedSynchronousSendRetriesWithoutUnlockingTheMachine() {
        producer.sendException = new KafkaException("queue unavailable");
        recover(TIMEOUT);
        assertFalse(monitor.available("boiling", ID));
        assertTrue(producer.history().isEmpty());
        producer.sendException = null;
        monitor.flushRecovered(producer, TIMEOUT + INTERVAL);
        assertEquals(1, producer.history().size());
        assertTrue(status("IDLE", 1));
        assertTrue(monitor.available("boiling", ID));
    }

    @Test public void staleMachineSurvivesSchedulerRestartBeforeFlushWasSent() {
        monitor.heartbeat("BOILING-7", 0);
        monitor.expire(TIMEOUT);
        assertTrue(producer.history().isEmpty());

        monitor = newMonitor(); // The first scheduler dies; only Redis survives.
        monitor.restoreRecoveries();
        assertFalse(monitor.available("boiling", ID));
        assertFalse(monitor.hasPendingRecovery(), "A silent machine may never return (scaled down)");
        assertTrue(monitor.available("fermentation_maturation", ID));
        monitor.flushRecovered(producer, 0);
        assertTrue(producer.history().isEmpty(), "Restored machines still wait for their own heartbeat");
        monitor.heartbeat("FERMENTATION_MATURATION-7", 0);
        monitor.flushRecovered(producer, 0);
        assertTrue(producer.history().isEmpty(), "A different machine with the same numeric ID must not match");

        monitor.heartbeat("BOILING-7", 0);
        assertTrue(monitor.hasPendingRecovery(), "Back: wait for its FLUSH");
        monitor.flushRecovered(producer, 0);
        assertEquals("FLUSH", Wire.decode(producer.history().get(0).value()).type());
        assertEquals(Set.of("BOILING-7"), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
        assertTrue(status("IDLE", 1));
        assertTrue(redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY).isEmpty());

        monitor = newMonitor();
        monitor.restoreRecoveries();
        assertTrue(monitor.available("boiling", ID), "A confirmed cleanup must not be restored again");
    }

    @Test public void restartAfterSendingFlushRepeatsCleanupUntilAcknowledged() {
        recover(TIMEOUT);
        monitor = newMonitor();
        monitor.restoreRecoveries();
        assertFalse(monitor.available("boiling", ID));
        monitor.heartbeat("BOILING-7", 0);
        monitor.flushRecovered(producer, 0);
        assertEquals(2, producer.history().size());
        assertTrue(status("IDLE", 0));
        assertEquals(Set.of("BOILING-7"), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
        assertTrue(status("IDLE", 2));
        assertTrue(monitor.available("boiling", ID));
        assertTrue(redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY).isEmpty());
    }

    @Test public void markersForUnknownMachineIdsAreKeptWithoutBlockingThisPlant() {
        Set<String> unknown = Set.of("BOILING-6", "BOILING-8", "UNKNOWN-7");
        redis.sadd(HeartbeatMonitor.STALE_MACHINES_KEY, unknown.toArray(String[]::new));
        monitor.restoreRecoveries();
        assertFalse(monitor.hasPendingRecovery());
        assertEquals(unknown, redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));
    }

    @Test public void cannotRestoreWhenRedisCannotBeRead() {
        redis.failReads = true;
        assertThrows(redis.clients.jedis.exceptions.JedisConnectionException.class, monitor::restoreRecoveries);
    }

    @Test public void cannotContinueAfterFailingToPersistAStaleMachine() {
        monitor.heartbeat("BOILING-7", 0);
        redis.failAdds = true;
        assertThrows(redis.clients.jedis.exceptions.JedisConnectionException.class, () -> monitor.expire(TIMEOUT));
        assertFalse(monitor.available("boiling", ID));
        assertTrue(failures.isEmpty(), "Persistence must happen before ordinary batch failure processing");
        assertTrue(producer.history().isEmpty());
    }

    @Test public void redisRemovalFailureKeepsTheMachineBlockedAndItsMarkerRestorable() {
        recover(TIMEOUT);
        redis.failRemoves = true;
        assertThrows(redis.clients.jedis.exceptions.JedisConnectionException.class, () -> status("IDLE", 1));
        assertFalse(monitor.available("boiling", ID));
        assertEquals(Set.of("BOILING-7"), redis.smembers(HeartbeatMonitor.STALE_MACHINES_KEY));

        monitor = newMonitor();
        monitor.restoreRecoveries();
        assertFalse(monitor.available("boiling", ID));
    }
}
