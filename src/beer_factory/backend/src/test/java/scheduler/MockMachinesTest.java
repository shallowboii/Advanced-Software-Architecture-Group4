package scheduler;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import java.util.Set;
import java.util.concurrent.Delayed;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import infra.BackendConfig;
import infra.Wire;
import plant.SimulationClock;

import static org.junit.jupiter.api.Assertions.*;

public class MockMachinesTest {
    private MockProducer<String, byte[]> producer;
    private ManualTimer timer;

    private static final class Task extends FutureTask<Void> implements ScheduledFuture<Void> {
        private final long delay;
        private Task(Runnable runnable, long delay) { super(runnable, null); this.delay = delay; }
        public long getDelay(TimeUnit unit) { return unit.convert(delay, TimeUnit.NANOSECONDS); }
        public int compareTo(Delayed other) {
            return Long.compare(delay, other.getDelay(TimeUnit.NANOSECONDS));
        }
    }

    private static final class ManualTimer extends ScheduledThreadPoolExecutor {
        private final ArrayDeque<Task> tasks = new ArrayDeque<>();
        private ManualTimer() { super(1); }
        @Override public ScheduledFuture<?> schedule(Runnable runnable, long delay, TimeUnit unit) {
            Task task = new Task(runnable, unit.toNanos(delay));
            tasks.add(task);
            return task;
        }
        private void finish() { tasks.remove().run(); }
    }

    @BeforeEach public void setup() {
        producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        MockMachines.producer = producer;
        MockMachines.busy.clear();
        timer = new ManualTimer();
    }

    @AfterEach public void cleanup() { timer.shutdownNow(); producer.close(); }

    private void start(String type, int index, String batch, double seconds, Set<String> failures) {
        int id = index + BackendConfig.ID_BASE;
        byte[] command = Wire.encodeStart(type, id, batch, batch + "-start", "duration_s", seconds);
        MockMachines.handleCommand(BackendConfig.topic(type), command, timer, failures);
    }

    private Wire.Msg lastStatus() {
        var record = producer.history().get(producer.history().size() - 1);
        Wire.Msg status = Wire.decode(record.value());
        assertNotNull(status);
        assertEquals(BackendConfig.topic(status.machineType()), record.topic());
        assertEquals(String.valueOf(status.machineId()), record.key());
        return status;
    }

    @Test public void binaryStartCompletesOnTheSameTopicAndMachine() {
        start("boiling", 0, "batch1", 0.25, Set.of());
        assertEquals("RUNNING", lastStatus().type());
        assertEquals(250000000, timer.tasks.peek().delay);
        timer.finish();
        assertEquals("IDLE", lastStatus().type());
        assertEquals("batch1", lastStatus().batchId());
        assertTrue(MockMachines.busy.isEmpty());
    }

    @Test public void allTwentyFourTanksRunIndependently() {
        for (int id = 0; id < 24; id++) start("fermentation_maturation", id, "batch" + id, 336, Set.of());
        assertEquals(24, MockMachines.busy.size());
        assertEquals(24, timer.tasks.size());
        while (!timer.tasks.isEmpty()) timer.finish();
        assertTrue(MockMachines.busy.isEmpty());
        assertEquals(48, producer.history().size());
        assertEquals(23 + BackendConfig.ID_BASE, lastStatus().machineId());
    }

    @Test public void busyMachineRejectsAnotherBatchAndDoesNotScheduleDuplicateStart() {
        start("mashing", 0, "batch1", 2, Set.of());
        start("mashing", 0, "batch1", 2, Set.of());
        assertEquals("RUNNING", lastStatus().type());
        start("mashing", 0, "batch2", 2, Set.of());
        assertEquals("E_BUSY", lastStatus().errorCode());
        assertEquals(1, timer.tasks.size());
        timer.finish();
        assertEquals("batch1", lastStatus().batchId());
    }

    @Test public void injectedFailureEmitsBinaryErrorAndFreesTheMachine() {
        start("boiling", 0, "batch2", 1, Set.of("batch2:boiling"));
        timer.finish();
        assertEquals("ERROR", lastStatus().type());
        assertEquals("E_MOCK", lastStatus().errorCode());
        assertEquals("injected failure", lastStatus().errorReason());
        assertTrue(MockMachines.busy.isEmpty());
    }

    @Test public void invalidDurationsFailWithoutOccupyingTheMachine() {
        for (double duration : new double[]{0, -1, Double.NaN, Double.POSITIVE_INFINITY}) {
            start("boiling", 0, "batch1", duration, Set.of());
            assertEquals("E_DURATION", lastStatus().errorCode());
        }
        assertTrue(timer.tasks.isEmpty());
        assertTrue(MockMachines.busy.isEmpty());
    }

    @Test public void ignoresStatusesWrongTopicsAndUnknownMachineIds() {
        MockMachines.handleCommand(BackendConfig.topic("boiling"),
                Wire.encodeStatus("IDLE", "boiling", BackendConfig.ID_BASE, "batch1", "", ""), timer, Set.of());
        start("fermentation_maturation", 24, "batch1", 1, Set.of());
        start("boiling", 1, "batch1", 1, Set.of());
        start("fermentation", 0, "batch1", 1, Set.of());
        MockMachines.handleCommand(BackendConfig.topic("boiling") + ".wrong",
                Wire.encodeStart("boiling", BackendConfig.ID_BASE, "batch1", "start", "duration_s", 1),
                timer, Set.of());
        assertTrue(producer.history().isEmpty());
        assertTrue(timer.tasks.isEmpty());
    }

    @Test public void durationParameterCanAppearAfterOtherParameters() {
        byte[] command = Wire.encodeStart("boiling", 0, "batch1", "start", "temperature", 100);
        ByteBuffer b = ByteBuffer.wrap(command).order(ByteOrder.LITTLE_ENDIAN);
        b.putLong(Wire.O_NPARAMS, 2);
        int second = Wire.O_PARAMS + Wire.PARAM_SIZE;
        b.put(second, "duration_s".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        b.putDouble(second + Wire.L_NAME, 2.5);
        assertEquals(2.5, Wire.decode(command).durationSeconds());
        b.putLong(Wire.O_NPARAMS, 17);
        assertNull(Wire.decode(command));
    }

    @Test public void sharedClockAcceptsOnlyPositiveIntegerSecondsPerHour() {
        assertEquals(1, SimulationClock.parse(null));
        assertEquals(1, SimulationClock.parse(""));
        assertEquals(1, SimulationClock.parse("1"));
        assertEquals(3600, SimulationClock.parse("3600"));
        assertEquals(Integer.MAX_VALUE, SimulationClock.parse("2147483647"));
        for (String value : new String[]{"0", "-1", "+1", " 1", "1.5", "bad", "2147483648"})
            assertThrows(IllegalArgumentException.class, () -> SimulationClock.parse(value));
    }
}
