package recovery;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import infra.Wire;

import static org.junit.jupiter.api.Assertions.*;

public class StoppedMachinesTest {
    private record Step(String name, int count) {}
    private final RecoveryRedis redis = new RecoveryRedis();
    private final List<String> interrupted = new ArrayList<>();
    private MockProducer<String, byte[]> producer;
    private SchedulerRecovery recovery;

    @BeforeEach public void setup() {
        producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        recovery = create();
        recovery.heartbeat("BOILING-7", 0);
    }

    private SchedulerRecovery create() {
        var result = SchedulerRecovery.forPlant(new Step[]{new Step("boiling", 1)}, Step::name, Step::count,
                7, "test.", () -> redis, () -> producer,
                (machine, code, reason) -> interrupted.add(machine.name() + ":" + code));
        try (MockConsumer<String, byte[]> consumer = new MockConsumer<>(OffsetResetStrategy.LATEST)) {
            var partition = new TopicPartition("test.machine.boiling", 0);
            consumer.assign(List.of(partition));
            consumer.updateEndOffsets(Map.of(partition, 0L));
            result.pollKafka(consumer, Duration.ZERO);
        }
        return result;
    }

    private StoppedMachines.View request(String action, long now) {
        var future = recovery.requestControl(action, "boiling", 7);
        recovery.poll(now);
        return future.join();
    }

    private Wire.Msg last(String action) {
        return producer.history().stream().map(record -> Wire.decode(record.value()))
                .filter(message -> message.type().equals(action)).reduce((a, b) -> b).orElseThrow();
    }

    private void status(String type, String commandId, long offset) {
        byte[] bytes = Wire.encodeStatus(type, "boiling", 7, "batch1", "", "", commandId);
        assertTrue(recovery.consumeStatus(new ConsumerRecord<>("test.machine.boiling", 0, offset, "7", bytes)));
    }

    @Test public void stopIsDurableBeforeDeliveryAndOnlyExplicitResumeRemovesIt() {
        assertEquals("STOPPING", request("stop", 0).status());
        assertEquals(Set.of("BOILING-7"), redis.smembers(RedisMachineSet.STOPPED));
        assertEquals(List.of("BOILING-7:E_STOPPED"), interrupted);
        assertFalse(recovery.available("boiling", 7));
        status("IDLE", "", 1);
        assertEquals("STOPPING", recovery.stoppedMachines().get(0).status());
        status("STOP_ACK", last("STOP").messageId(), 2);
        assertEquals("STOPPED", recovery.stoppedMachines().get(0).status());
        assertFalse(recovery.available("boiling", 7));
        assertEquals(Set.of("BOILING-7"), redis.smembers(RedisMachineSet.STOPPED));
        assertTrue(recovery.hasPendingRecovery(), "Keep the scheduler running while an operator stop exists");
        assertEquals("ENABLED", request("resume", 1).status());
        assertTrue(recovery.available("boiling", 7));
        assertTrue(redis.smembers(RedisMachineSet.STOPPED).isEmpty());
        assertFalse(recovery.hasPendingRecovery());
    }

    @Test public void resumeRequiresCurrentCorrelatedAcknowledgment() {
        request("stop", 0);
        String old = last("STOP").messageId();
        status("STOP_ACK", "unrelated-command", 1);
        assertThrows(java.util.concurrent.CompletionException.class, () -> request("resume", 0));
        status("STOP_ACK", old, 2);
        request("resume", 1);
        request("stop", 2);
        status("STOP_ACK", old, 10);
        assertEquals("STOPPING", recovery.stoppedMachines().get(0).status());
        status("STOP_ACK", last("STOP").messageId(), 11);
        assertEquals("STOPPED", recovery.stoppedMachines().get(0).status());
    }

    @Test public void restartRestoresStopAndReconfirmsWithANewCommand() {
        request("stop", 0);
        String before = last("STOP").messageId();
        status("STOP_ACK", before, 1);
        recovery = create();
        recovery.restoreRecoveries();
        assertFalse(recovery.available("boiling", 7));
        assertEquals("STOPPING", recovery.stoppedMachines().get(0).status());
        int sent = producer.history().size();
        recovery.poll(0);
        assertEquals(sent + 1, producer.history().size(), "Reassert operator STOP even before a heartbeat");
        recovery.heartbeat("BOILING-7", 0);
        recovery.poll(0);
        assertNotEquals(before, last("STOP").messageId());
        status("STOP_ACK", before, 5);
        assertEquals("STOPPING", recovery.stoppedMachines().get(0).status());
        status("STOP_ACK", last("STOP").messageId(), 6);
        assertEquals("STOPPED", recovery.stoppedMachines().get(0).status());
    }

    @Test public void flushDoesNotReleaseOperatorStopAndStopAckDoesNotAcknowledgeFlush() {
        request("stop", 0);
        recovery.poll(HeartbeatMonitor.TIMEOUT_NS);
        recovery.heartbeat("BOILING-7", HeartbeatMonitor.TIMEOUT_NS);
        recovery.poll(HeartbeatMonitor.TIMEOUT_NS);
        assertNotNull(last("FLUSH"));
        status("STOP_ACK", last("STOP").messageId(), 10);
        assertTrue(recovery.monitor.hasPendingRecovery());
        assertThrows(java.util.concurrent.CompletionException.class,
                () -> request("resume", HeartbeatMonitor.TIMEOUT_NS));
        status("IDLE", "", 11);
        assertFalse(recovery.monitor.hasPendingRecovery());
        assertFalse(recovery.available("boiling", 7));
        assertEquals(Set.of("BOILING-7"), redis.smembers(RedisMachineSet.STOPPED));
        assertEquals("ENABLED", request("resume", HeartbeatMonitor.TIMEOUT_NS).status());
    }

    @Test public void stopAckBeforeProducerAckIsRememberedAndLostAcksAreRetried() {
        producer = new MockProducer<>(false, new StringSerializer(), new ByteArraySerializer());
        request("stop", 0);
        status("STOP_ACK", last("STOP").messageId(), 10);
        assertEquals("STOPPING", recovery.stoppedMachines().get(0).status());
        assertTrue(producer.completeNext());
        recovery.poll(1);
        assertEquals("STOPPED", recovery.stoppedMachines().get(0).status());
        request("resume", 2);
        request("stop", 3);
        assertTrue(producer.completeNext());
        recovery.poll(3 + PendingMachineCommand.RETRY_INTERVAL_NS);
        assertEquals(3, producer.history().size());
    }

    @Test public void redisFailuresDoNotSilentlyEnableOrStopMachines() {
        redis.failAdds = true;
        var stop = recovery.requestControl("stop", "boiling", 7);
        assertThrows(redis.clients.jedis.exceptions.JedisConnectionException.class, () -> recovery.poll(0));
        assertTrue(stop.isCompletedExceptionally());
        assertTrue(interrupted.isEmpty());
        assertTrue(producer.history().isEmpty());
        redis.failAdds = false;
        request("stop", 0);
        status("STOP_ACK", last("STOP").messageId(), 1);
        redis.failRemoves = true;
        recovery.requestControl("resume", "boiling", 7);
        assertThrows(redis.clients.jedis.exceptions.JedisConnectionException.class, () -> recovery.poll(1));
        assertFalse(recovery.available("boiling", 7));
    }

    @Test public void directKafkaStopIsRecordedAndAcknowledgmentAloneCannotRestopAfterResume() {
        byte[] bytes = Wire.encodeStop("boiling", 7, "external-stop");
        assertTrue(recovery.consumeStatus(new ConsumerRecord<>("test.machine.boiling", 0, 0, "7", bytes)));
        assertEquals(Set.of("BOILING-7"), redis.smembers(RedisMachineSet.STOPPED));
        recovery.poll(0);
        String token = last("STOP").messageId();
        status("STOP_ACK", token, 2);
        request("resume", 1);
        status("STOP_ACK", token, 3);
        assertTrue(recovery.available("boiling", 7));
        assertTrue(recovery.stoppedMachines().isEmpty());
    }

    @Test public void operatorCanStopWithoutMqttButResumeWaitsForMonitoring() {
        recovery = create();
        request("stop", 0);
        assertEquals(1, producer.history().size());
        status("STOP_ACK", last("STOP").messageId(), 1);
        assertEquals("STOPPED", recovery.stoppedMachines().get(0).status());
        assertThrows(java.util.concurrent.CompletionException.class, () -> request("resume", 1));
        recovery.heartbeat("BOILING-7", 1);
        assertEquals("ENABLED", request("resume", 1).status());
    }

    @Test public void payloadOnAnotherMachinesTopicCannotStopOrAcknowledgeThisMachine() {
        byte[] stop = Wire.encodeStop("boiling", 7, "external-stop");
        assertTrue(recovery.consumeStatus(new ConsumerRecord<>("test.machine.mashing", 0, 0, "7", stop)));
        assertTrue(redis.smembers(RedisMachineSet.STOPPED).isEmpty());
        assertTrue(interrupted.isEmpty());

        request("stop", 0);
        byte[] ack = Wire.encodeStatus("STOP_ACK", "boiling", 7, "batch1", "", "", last("STOP").messageId());
        assertTrue(recovery.consumeStatus(new ConsumerRecord<>("test.machine.mashing", 0, 10, "7", ack)));
        assertEquals("STOPPING", recovery.stoppedMachines().get(0).status());
        assertTrue(recovery.consumeStatus(new ConsumerRecord<>("test.machine.boiling", 0, 11, "7", ack)));
        assertEquals("STOPPED", recovery.stoppedMachines().get(0).status());
    }

    @Test public void failedStopDeliveryRetriesAndConfirmedStopsDoNotRetry() {
        producer = new MockProducer<>(false, new StringSerializer(), new ByteArraySerializer());
        request("stop", 0);
        assertTrue(producer.errorNext(new org.apache.kafka.common.KafkaException("broker unavailable")));
        recovery.poll(PendingMachineCommand.RETRY_INTERVAL_NS);
        assertEquals(2, producer.history().size());
        assertTrue(producer.completeNext());
        status("STOP_ACK", last("STOP").messageId(), 10);
        recovery.poll(2 * PendingMachineCommand.RETRY_INTERVAL_NS);
        assertEquals("STOPPED", recovery.stoppedMachines().get(0).status());
        assertEquals(2, producer.history().size());
    }
}
