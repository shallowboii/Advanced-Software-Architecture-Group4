import java.util.Locale;

/**
 * Which machines have joined the factory, shared by both schedulers.
 *
 * How a machine joins (see machine_commons/machine_join.h on the C side):
 *  1. It sends MQTT heartbeats, e.g. as "BOILING-1".
 *  2. The scheduler answers every heartbeat with a message on
 *     "accept/BOILING-1". Machines ignore repeats; answering every heartbeat
 *     also accepts a machine again after it restarts.
 *  3. The machine joins its Kafka topic and, once commands can reach it,
 *     sends an IDLE status with message_id "joined". Only now is it joined.
 *  4. A machine whose heartbeats stop for 30 seconds is "silent": it gets no
 *     new work until it is heard again. Work it already has goes on.
 *
 * Machines are numbered per step, from 0 (after subtracting MACHINE_ID_BASE).
 */
final class MachineRegistry {
    static final int MAX_INSTANCES = 64;   // per machine type
    static final String ACCEPT_TOPIC_PREFIX = "accept/";
    static final String JOINED_MESSAGE_ID = "joined";

    private final String[] stepNames;      // Kafka machine types, e.g. "boiling"
    private final int idBase;
    private final boolean[][] joined;
    private final boolean[][] silent;

    MachineRegistry(String[] stepNames, int idBase) {
        this.stepNames = stepNames.clone();
        this.idBase = idBase;
        joined = new boolean[stepNames.length][MAX_INSTANCES];
        silent = new boolean[stepNames.length][MAX_INSTANCES];
    }

    /** Machine discovery off (e.g. MockMachines): the first counts[s] machines
     *  of every step count as joined from the start, as before discovery. */
    void joinAll(int[] counts) {
        for (int s = 0; s < stepNames.length; s++)
            for (int m = 0; m < counts[s]; m++) joined[s][m] = true;
    }

    /** Forget every machine (used by tests). */
    void clear() {
        for (int s = 0; s < stepNames.length; s++) {
            java.util.Arrays.fill(joined[s], false);
            java.util.Arrays.fill(silent[s], false);
        }
    }

    static String acceptTopic(String heartbeatName) {
        return ACCEPT_TOPIC_PREFIX + heartbeatName;
    }

    /**
     * "BOILING-1" -> {step of "boiling", machine 1}. The heartbeat name is the
     * upper-case Kafka machine type, a dash and the machine id. Returns null for
     * unknown types and ids outside 0..MAX_INSTANCES-1.
     */
    int[] parse(String heartbeatName) {
        int dash = heartbeatName.lastIndexOf('-');
        if (dash <= 0) return null;
        String type = heartbeatName.substring(0, dash).toLowerCase(Locale.ROOT);
        int id;
        try { id = Integer.parseInt(heartbeatName.substring(dash + 1)); }
        catch (NumberFormatException e) { return null; }
        int m = id - idBase;
        for (int s = 0; s < stepNames.length; s++)
            if (stepNames[s].equals(type))
                return valid(s, m) ? new int[]{s, m} : null;
        return null;
    }

    boolean valid(int s, int m) {
        return s >= 0 && s < stepNames.length && m >= 0 && m < MAX_INSTANCES;
    }

    /** Returns true the first time this machine joins. */
    boolean join(int s, int m) {
        silent[s][m] = false;
        if (joined[s][m]) return false;
        joined[s][m] = true;
        return true;
    }

    boolean isJoined(int s, int m) { return joined[s][m]; }

    void setSilent(int s, int m, boolean isSilent) { silent[s][m] = isSilent; }

    /** May the scheduler send new work to this machine? */
    boolean usable(int s, int m) { return joined[s][m] && !silent[s][m]; }

    /** Machines of step s that can take new work. */
    int usableCount(int s) {
        int c = 0;
        for (int m = 0; m < MAX_INSTANCES; m++) if (usable(s, m)) c++;
        return c;
    }
}
