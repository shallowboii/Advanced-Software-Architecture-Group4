import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatCompatibilityTest {
    @TempDir Path directory;

    private static void run(String... command) throws Exception {
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "C fixture command timed out");
            String output = new String(process.getInputStream().readAllBytes(),
                    java.nio.charset.StandardCharsets.UTF_8);
            assertEquals(0, process.exitValue(), output);
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    @Test void bothSchedulersAcceptActualCPublisherBytesForEveryMachine() throws Exception {
        Path mqtt = Path.of("../machine_commons/machine_mqtt").toAbsolutePath().normalize();
        run("make", "-s", "-C", mqtt.toString(), "build/test-heartbeat");
        Path fixtures = directory.resolve("heartbeats.bin");
        run(mqtt.resolve("build/test-heartbeat").toString(), "--write-fixtures", fixtures.toString());
        byte[] payloads = Files.readAllBytes(fixtures);
        List<String> expected = new ArrayList<>(List.of(
                "MASHING-0", "LAUTERING-0", "BOILING-0", "WHIRLPOOLING-0", "FILTERING-0"));
        for (int id = 0; id < 24; id++) expected.add("FERMENTATION_MATURATION-" + id);
        expected.add("12345678901234567890123456789-7"); // Maximum 31-byte name.
        assertEquals(expected.size() * 36, payloads.length);
        var identities = new HashSet<String>();
        for (int i = 0; i < expected.size(); i++) {
            byte[] payload = Arrays.copyOfRange(payloads, i * 36, (i + 1) * 36);
            assertEquals(0x12345678, ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN).getInt());
            assertEquals(expected.get(i), GreedyScheduler.parseHeartbeatName(payload));
            assertEquals(expected.get(i), StarScheduler.parseHeartbeatName(payload));
            assertTrue(identities.add(GreedyScheduler.parseHeartbeatName(payload)));
            for (int padding = 4 + expected.get(i).length(); padding < 36; padding++)
                assertEquals(0, payload[padding], "Name must be NUL-terminated and zero-padded");
        }
    }

    @Test void schedulersContinueRejectingLegacyAndTruncatedPayloads() {
        for (int length : new int[]{8, 35, 37}) {
            assertEquals("", GreedyScheduler.parseHeartbeatName(new byte[length]));
            assertEquals("", StarScheduler.parseHeartbeatName(new byte[length]));
        }
    }

    @Test void simulatedSecondsConvertToRealNanosecondsWithoutRoundingToZero() {
        assertEquals(1_388_889L, SimulationClock.realNanosForSimulatedSeconds(5, 1));
        assertEquals(8_333_334L, SimulationClock.realNanosForSimulatedSeconds(30, 1));
        assertEquals(83_333_334L, SimulationClock.realNanosForSimulatedSeconds(5, 60));
        assertEquals(500_000_000L, SimulationClock.realNanosForSimulatedSeconds(30, 60));
        assertEquals(5_000_000_000L, SimulationClock.realNanosForSimulatedSeconds(5, 3600));
        assertEquals(30_000_000_000L, SimulationClock.realNanosForSimulatedSeconds(30, 3600));
        assertEquals(17_895_697_058_333_334L,
                SimulationClock.realNanosForSimulatedSeconds(30, Integer.MAX_VALUE));
        assertTrue(GreedyScheduler.POLL_TIMEOUT.toNanos() < GreedyScheduler.HEARTBEAT_TIMEOUT_NS);
        assertTrue(StarScheduler.POLL_TIMEOUT.toNanos() < StarScheduler.HEARTBEAT_TIMEOUT_NS);
    }

    @Test void bothSchedulersExpireAtConfiguredRealTimeout() {
        // Heartbeats run on real time, so the timeout ignores SECONDS_PER_SIM_HOUR.
        long expected = 5_000_000_000L * HeartbeatMonitor.MISSED_LIMIT;
        assertEquals(expected, GreedyScheduler.HEARTBEAT_TIMEOUT_NS);
        assertEquals(expected, StarScheduler.HEARTBEAT_TIMEOUT_NS);
        long now = 100_000_000_000L;
        GreedyScheduler.HbEntry greedyHealthy = new GreedyScheduler.HbEntry();
        greedyHealthy.name = "BOILING-0";
        greedyHealthy.lastSeenNanos = now - GreedyScheduler.HEARTBEAT_TIMEOUT_NS + 1;
        GreedyScheduler.HbEntry greedySilent = new GreedyScheduler.HbEntry();
        greedySilent.name = "MASHING-0";
        greedySilent.lastSeenNanos = now - GreedyScheduler.HEARTBEAT_TIMEOUT_NS;
        StarScheduler.HbEntry starHealthy = new StarScheduler.HbEntry();
        starHealthy.name = "BOILING-0";
        starHealthy.lastSeenNanos = now - StarScheduler.HEARTBEAT_TIMEOUT_NS + 1;
        StarScheduler.HbEntry starSilent = new StarScheduler.HbEntry();
        starSilent.name = "MASHING-0";
        starSilent.lastSeenNanos = now - StarScheduler.HEARTBEAT_TIMEOUT_NS;
        try {
            GreedyScheduler.hbTab.addAll(List.of(greedyHealthy, greedySilent));
            StarScheduler.hbTab.addAll(List.of(starHealthy, starSilent));
            GreedyScheduler.expireHeartbeats(now);
            StarScheduler.expireHeartbeats(now);
            assertFalse(greedyHealthy.silent);
            assertTrue(greedySilent.silent);
            assertFalse(starHealthy.silent);
            assertTrue(starSilent.silent);
            GreedyScheduler.expireHeartbeats(now + 1);
            StarScheduler.expireHeartbeats(now + 1);
            assertTrue(greedyHealthy.silent);
            assertTrue(starHealthy.silent);
        } finally {
            GreedyScheduler.hbTab.clear();
            StarScheduler.hbTab.clear();
        }
    }
}
