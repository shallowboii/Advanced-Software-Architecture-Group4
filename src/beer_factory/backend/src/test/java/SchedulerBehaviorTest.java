import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class SchedulerBehaviorTest {
    private MockProducer<String, byte[]> producer;
    private Scheduler scheduler;

    private void setup(boolean star, int count) {
        producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        scheduler = star ? new StarScheduler(count) : new GreedyScheduler(count);
        scheduler.producer = producer;
        scheduler.discovery = false; // the planned machines, as without discovery
        scheduler.redis = new RecoveryRedis() {
            @Override public long hset(String key, Map<String, String> values) { return 1; }
            @Override public long hset(String key, String field, String value) { return 1; }
            @Override public long hincrBy(String key, String field, long value) { return value; }
            @Override public String set(String key, String value) { return "OK"; }
        };
    }

    private List<Wire.Msg> schedule() {
        int before = producer.history().size();
        scheduler.schedule();
        return producer.history().subList(before, producer.history().size()).stream()
                .map(record -> Wire.decode(record.value())).toList();
    }

    private void status(Wire.Msg command, String status, String batch) {
        scheduler.onStatus(Wire.decode(Wire.encodeStatus(status, command.machineType(), command.machineId(),
                batch, "E_TEST", "injected")));
    }

    private List<Wire.Msg> fillTanks() {
        List<Wire.Msg> tanks = new ArrayList<>();
        for (int iteration = 0; iteration < 200; iteration++) {
            var commands = schedule();
            if (commands.isEmpty()) break;
            for (var command : commands) {
                status(command, "RUNNING", command.batchId());
                if (command.machineType().equals("fermentation_maturation")) tanks.add(command);
                else status(command, "IDLE", command.batchId());
            }
        }
        return tanks;
    }

    @ParameterizedTest
    @CsvSource({"false,1", "true,1", "false,6", "true,6", "false,100", "true,100"})
    public void completesEveryStepForEveryBatch(boolean star, int count) {
        setup(star, count);
        for (int iteration = 0; iteration < count * 8; iteration++) {
            var commands = schedule();
            if (commands.isEmpty()) break;
            for (var command : commands) {
                assertEquals("START", command.type());
                assertTrue(command.durationSeconds() > 0);
                status(command, "RUNNING", command.batchId());
                status(command, "IDLE", command.batchId());
            }
        }
        assertEquals(count * 6, producer.history().size());
        assertTrue(scheduler.allDone());
        for (int id = 1; id <= count; id++) {
            String batch = "batch" + id;
            assertEquals(List.of("mashing", "lautering", "boiling", "whirlpooling", "fermentation_maturation", "filtering"),
                    producer.history().stream().map(record -> Wire.decode(record.value()))
                            .filter(message -> message.batchId().equals(batch)).map(Wire.Msg::machineType).toList());
        }
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void keepsTankCapacityAvailableForEveryReleasedBatch(boolean star) {
        setup(star, 26);
        var tanks = fillTanks();
        assertEquals(24, tanks.size());
        assertEquals(24, producer.history().stream().map(record -> Wire.decode(record.value()))
                .filter(message -> message.machineType().equals("mashing")).count());
        status(tanks.get(0), "IDLE", tanks.get(0).batchId());
        assertTrue(schedule().stream().anyMatch(message -> message.machineType().equals("mashing")
                && message.batchId().equals("batch25")));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void rejectsWrongBatchAndOutOfOrderCompletions(boolean star) {
        setup(star, 1);
        var command = schedule().get(0);
        status(command, "IDLE", command.batchId());
        assertTrue(schedule().isEmpty());
        status(command, "RUNNING", "another-batch");
        status(command, "IDLE", command.batchId());
        assertTrue(schedule().isEmpty());
        status(command, "RUNNING", command.batchId());
        status(command, "IDLE", command.batchId());
        assertEquals("lautering", schedule().get(0).machineType());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void failedBatchDoesNotAdvanceAndOtherBatchesStillFinish(boolean star) {
        setup(star, 3);
        for (int iteration = 0; iteration < 30; iteration++) {
            var commands = schedule();
            if (commands.isEmpty()) break;
            for (var command : commands) {
                status(command, "RUNNING", command.batchId());
                String result = command.batchId().equals("batch1") && command.machineType().equals("boiling")
                        ? "ERROR" : "IDLE";
                status(command, result, command.batchId());
            }
        }
        assertTrue(scheduler.allDone());
        assertArrayEquals(new boolean[]{true, false, false}, scheduler.failed);
        assertEquals(15, producer.history().size());
        assertFalse(producer.history().stream().map(record -> Wire.decode(record.value()))
                .anyMatch(message -> message.batchId().equals("batch1") && message.machineType().equals("whirlpooling")));
    }

    @ParameterizedTest
    @CsvSource({"1,344", "6,374", "24,482", "25,686"})
    public void greedyPreservesItsPlannedMakespan(int count, int hours) {
        assertEquals(hours, new GreedyScheduler(count).plannedMakespan());
    }

    @Test public void starCountsEachNearlyFinishedTankOnlyOnceForWorkInFlight() {
        setup(true, 26);
        fillTanks();
        StarScheduler star = (StarScheduler) scheduler;
        assertEquals(24, star.started);
        assertEquals(0, star.almostDoneCount());
        star.tankEnd[0] = Instant.now().getEpochSecond() + 6L * BackendConfig.SECONDS_PER_SIM_HOUR;
        assertEquals(1, star.almostDoneCount());
        assertEquals("batch25", schedule().get(0).batchId());
        assertEquals(1, star.inFlight());
        assertFalse(star.canMash(), "The same future tank cannot also cover batch26");
    }

    private void heartbeat(String type, int machine) {
        scheduler.recovery.heartbeat(new MachineId(type, BackendConfig.ID_BASE + machine).name(), System.nanoTime());
    }

    private void joinPlannedMachines() {
        for (var step : Plant.STEPS)
            for (int machine = 0; machine < step.count(); machine++)
                heartbeat(step.name(), machine);
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void withDiscoveryOnlyHeartbeatingMachinesGetWork(boolean star) {
        setup(star, 1);
        scheduler.discovery = true;
        assertEquals(29, scheduler.missingMachines().size());
        assertTrue(schedule().isEmpty(), "No machine has joined yet");
        joinPlannedMachines();
        assertTrue(scheduler.missingMachines().isEmpty());
        assertEquals("mashing", schedule().get(0).machineType());
    }

    /** Every START of a run in which each step finishes at once, e.g. "boiling-0:batch3". */
    private List<String> startSequence(boolean star, boolean discovery) {
        setup(star, 6);
        scheduler.discovery = discovery;
        if (discovery) joinPlannedMachines();
        List<String> starts = new ArrayList<>();
        for (int iteration = 0; iteration < 400; iteration++) {
            var commands = schedule();
            if (commands.isEmpty()) break;
            for (var command : commands) {
                starts.add(command.machineType() + "-" + command.machineId() + ":" + command.batchId());
                status(command, "RUNNING", command.batchId());
                status(command, "IDLE", command.batchId());
            }
        }
        return starts;
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void discoveryWithThePlannedMachinesSchedulesLikeTheFixedPlant(boolean star) {
        // Keeps earlier experiments valid: discovery alone must not change any decision.
        List<String> fixed = startSequence(star, false);
        assertEquals(6 * Plant.STEPS.length, fixed.size());
        assertEquals(fixed, startSequence(star, true));
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    public void onlyStarUsesAnExtraMachine(boolean star) {
        setup(star, 2);
        scheduler.discovery = true;
        joinPlannedMachines();
        heartbeat("mashing", 1);
        List<Wire.Msg> commands = new ArrayList<>(schedule());
        commands.addAll(schedule());
        long onExtra = commands.stream().filter(c -> c.machineId() == BackendConfig.ID_BASE + 1).count();
        assertEquals(star ? 1 : 0, onExtra, "Greedy keeps its plan for the planned machines");
    }
}
