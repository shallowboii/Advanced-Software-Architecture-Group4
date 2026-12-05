import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;

/** Heartbeat -> accept -> "joined" -> work, in StarScheduler. */
class MachineDiscoveryTest {
    static final int BOILING = 2;
    final List<String> accepted = new ArrayList<>();

    @BeforeEach void cleanState() {
        StarScheduler.registry.clear();
        StarScheduler.hbTab.clear();
        StarScheduler.hbInbox.clear();
        for (int[] row : StarScheduler.current) Arrays.fill(row, -1);
        Arrays.fill(StarScheduler.tanksStatus, 0);
        StarScheduler.acceptSender = accepted::add;
    }

    @AfterEach void restore() {
        cleanState();
        StarScheduler.acceptSender = StarScheduler::sendAccept;
        Arrays.fill(StarScheduler.batches, null);
        Arrays.fill(StarScheduler.failed, false);
        StarScheduler.isMashing = false;
        for (StarScheduler.StepState[] row : StarScheduler.st) Arrays.fill(row, null);
    }

    /** A 36-byte heartbeat, as the C machines send it. */
    static void heartbeat(String name, long receivedAtNanos) {
        byte[] payload = new byte[36];
        byte[] text = name.getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(text, 0, payload, 4, text.length);
        StarScheduler.hbInbox.add(new StarScheduler.Heartbeat(payload, Instant.now(), receivedAtNanos));
    }

    static StarScheduler.Status joined(String type, int id) {
        return new StarScheduler.Status("IDLE", type, id, "", "", "",
                MachineRegistry.JOINED_MESSAGE_ID);
    }

    @Test void heartbeatNamesMapToKafkaMachineTypes() {
        MachineRegistry r = StarScheduler.registry;
        assertArrayEquals(new int[]{BOILING, 1}, r.parse("BOILING-1"));
        assertArrayEquals(new int[]{4, 23}, r.parse("FERMENTATION_MATURATION-23"));
        assertArrayEquals(new int[]{4, 63}, r.parse("FERMENTATION_MATURATION-63"));
        for (String bad : new String[]{"UNKNOWN-1", "BOILING", "BOILING-", "BOILING-x",
                "-1", "BOILING-64", "BOILING--1", "boiling_x-1"})
            assertNull(r.parse(bad), bad);
        // Every C heartbeat prefix is the upper-case Kafka machine type.
        for (int s = 0; s < StarScheduler.NUM_STEPS; s++) {
            String name = StarScheduler.PLANT[s].name().toUpperCase(Locale.ROOT) + "-0";
            assertArrayEquals(new int[]{s, 0}, r.parse(name), name);
        }
    }

    @Test void newMachineIsAcceptedThenUsedOnlyOnceJoined() {
        heartbeat("BOILING-1", System.nanoTime());
        StarScheduler.hbPoll();
        assertEquals(List.of("BOILING-1"), accepted);
        // Accepted, but not on Kafka yet: no work for it.
        assertEquals(-1, StarScheduler.idleMachine(BOILING));

        StarScheduler.onStatus(joined("boiling", 1));
        assertEquals(1, StarScheduler.idleMachine(BOILING));
        assertEquals(1, StarScheduler.registry.usableCount(BOILING));

        // Every later heartbeat is answered too (machines ignore repeats).
        heartbeat("BOILING-1", System.nanoTime());
        StarScheduler.hbPoll();
        assertEquals(List.of("BOILING-1", "BOILING-1"), accepted);
    }

    @Test void unknownMachinesAreNotAccepted() {
        heartbeat("CARBONATION-0", System.nanoTime());
        heartbeat("BOILING-64", System.nanoTime());
        StarScheduler.hbPoll();
        assertTrue(accepted.isEmpty());
    }

    @Test void joinedFromAMachineWithABatchMeansItRestartedAndLostIt() {
        StarScheduler.onStatus(joined("boiling", 1));
        StarScheduler.batches[0] = new StarScheduler.Batch();
        StarScheduler.batches[0].id = 1;
        StarScheduler.st[0][BOILING] = StarScheduler.StepState.RUNNING;
        StarScheduler.current[BOILING][1] = 0;

        StarScheduler.onStatus(joined("boiling", 1));   // the machine restarted
        // The batch failed instead of waiting forever, and was never "done"...
        assertEquals(StarScheduler.StepState.FAILED, StarScheduler.st[0][BOILING]);
        assertTrue(StarScheduler.failed[0]);
        // ...and the machine, joined again, can take new work.
        assertEquals(-1, StarScheduler.current[BOILING][1]);
        assertEquals(1, StarScheduler.idleMachine(BOILING));
    }

    @Test void joinedFromAnIdleMachineFailsNothing() {
        StarScheduler.onStatus(joined("boiling", 1));
        StarScheduler.onStatus(joined("boiling", 1));
        assertFalse(StarScheduler.failed[0]);
        assertEquals(1, StarScheduler.idleMachine(BOILING));
    }

    @Test void silentMachinesGetNoNewWorkUntilHeardAgain() {
        long now = System.nanoTime();   // hbPoll compares with the real clock
        heartbeat("BOILING-1", now);
        StarScheduler.hbPoll();
        StarScheduler.onStatus(joined("boiling", 1));
        assertEquals(1, StarScheduler.idleMachine(BOILING));

        StarScheduler.expireHeartbeats(now + StarScheduler.HEARTBEAT_TIMEOUT_NS);
        assertEquals(-1, StarScheduler.idleMachine(BOILING));

        heartbeat("BOILING-1", System.nanoTime());
        StarScheduler.hbPoll();
        assertEquals(1, StarScheduler.idleMachine(BOILING));
    }

    @Test void newTanksAddCapacity() {
        for (int t = 0; t < 3; t++) StarScheduler.onStatus(joined("fermentation_maturation", t));
        assertEquals(3, StarScheduler.freeTank());
        StarScheduler.onStatus(joined("fermentation_maturation", 40));   // beyond the old 24
        assertEquals(4, StarScheduler.freeTank());
        StarScheduler.tanksStatus[40] = 1;
        assertEquals(0, StarScheduler.selectFreeTank());
        assertEquals(3, StarScheduler.freeTank());
    }

    // ---- GreedyScheduler: accepts every machine, plans only for PLANT ones ----

    static GreedyScheduler.Status greedyJoined(String type, int id) {
        return new GreedyScheduler.Status("IDLE", type, id, "", "", "",
                MachineRegistry.JOINED_MESSAGE_ID);
    }

    void resetGreedy() {
        GreedyScheduler.registry.clear();
        GreedyScheduler.hbTab.clear();
        GreedyScheduler.hbInbox.clear();
        for (int[] row : GreedyScheduler.current) Arrays.fill(row, -1);
        Arrays.fill(GreedyScheduler.tankOwner, -1);
        GreedyScheduler.acceptSender = accepted::add;
    }

    @Test void greedyAcceptsMachinesAndWaitsForEveryPlannedOne() {
        resetGreedy();
        try {
            byte[] payload = new byte[36];
            System.arraycopy("BOILING-0".getBytes(StandardCharsets.US_ASCII), 0, payload, 4, 9);
            GreedyScheduler.hbInbox.add(new GreedyScheduler.Heartbeat(payload, Instant.now(), System.nanoTime()));
            GreedyScheduler.hbPoll();
            assertEquals(List.of("BOILING-0"), accepted);

            assertEquals(29, GreedyScheduler.missingMachines().size());
            GreedyScheduler.onStatus(greedyJoined("boiling", 0));
            GreedyScheduler.onStatus(greedyJoined("boiling", 1));   // extra: not planned
            assertEquals(28, GreedyScheduler.missingMachines().size());
            assertFalse(GreedyScheduler.missingMachines().contains("boiling 0"));
            assertTrue(GreedyScheduler.missingMachines().contains("fermentation_maturation 23"));

            for (int s = 0; s < GreedyScheduler.NUM_STEPS; s++)
                for (int m = 0; m < GreedyScheduler.PLANT[s].count(); m++)
                    GreedyScheduler.onStatus(greedyJoined(GreedyScheduler.PLANT[s].name(), m));
            assertTrue(GreedyScheduler.missingMachines().isEmpty());
        } finally {
            resetGreedy();
            GreedyScheduler.acceptSender = GreedyScheduler::sendAccept;
        }
    }

    @Test void greedyFailsTheBatchOfARestartedMachine() {
        resetGreedy();
        try {
            GreedyScheduler.batches = new GreedyScheduler.Batch[]{new GreedyScheduler.Batch()};
            GreedyScheduler.batches[0].id = 1;
            GreedyScheduler.st = new GreedyScheduler.StepState[1][GreedyScheduler.NUM_STEPS];
            GreedyScheduler.failed = new boolean[1];
            GreedyScheduler.st[0][4] = GreedyScheduler.StepState.RUNNING;
            GreedyScheduler.current[4][3] = 0;
            GreedyScheduler.tankOwner[3] = 0;

            GreedyScheduler.onStatus(greedyJoined("fermentation_maturation", 3));
            assertTrue(GreedyScheduler.failed[0]);
            assertEquals(-1, GreedyScheduler.current[4][3]);
            assertEquals(-1, GreedyScheduler.tankOwner[3]);   // tank is free again
        } finally {
            resetGreedy();
            GreedyScheduler.acceptSender = GreedyScheduler::sendAccept;
            GreedyScheduler.batches = null;
            GreedyScheduler.st = null;
            GreedyScheduler.failed = null;
        }
    }

    @Test void discoveryOffUsesThePlantCounts() {
        StarScheduler.registry.joinAll(
                Arrays.stream(StarScheduler.PLANT).mapToInt(StarScheduler.Step::count).toArray());
        assertTrue(StarScheduler.registry.usable(4, 23));
        assertFalse(StarScheduler.registry.usable(4, 24));
        assertEquals(0, StarScheduler.idleMachine(BOILING));
        assertEquals(24, StarScheduler.freeTank());
    }
}
