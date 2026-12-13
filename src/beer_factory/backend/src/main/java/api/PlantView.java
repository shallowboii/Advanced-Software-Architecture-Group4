package api;

import java.util.List;

/**
 * What the API shows of a run. The scheduler thread builds a new one at once when a machine's
 * state changes, else once a second (Scheduler.refreshView); HTTP threads only read it, so
 * they never touch scheduler state. round counts from 1; simHour and batches are the current round's.
 */
public record PlantView(String scheduler, String phase, int round, int simHour, Batches batches,
        List<Machine> machines) {
    public record Batches(int total, int started, int finished, int failed) {
    }

    /**
     * state is one of STOPPING, STOPPED (operator), QUARANTINED (missed heartbeats),
     * FLUSHING (back, waiting for IDLE), JOINING (accepted, no heartbeat yet), or
     * STARTING, WORKING, IDLE. batch is the batch it works on; heartbeatAgeS is null
     * if it never sent a heartbeat.
     */
    public record Machine(String name, String type, int id, String state, Integer batch,
            Long heartbeatAgeS, String lastFailure) {
    }
}
