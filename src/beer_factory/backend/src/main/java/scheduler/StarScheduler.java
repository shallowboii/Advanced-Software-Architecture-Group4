package scheduler;

import java.time.Instant;

import infra.BackendConfig;

public class StarScheduler extends Scheduler {
    private static final int TANK_TIME_LEFT_LIMIT_HOURS = 6;
    protected final long[] tankEnd = new long[MAX_MACHINES];

    public StarScheduler(int count) {
        super(count);
    }

    protected int freeTankCount() {
        int count = 0;
        for (int machine = 0; machine < MAX_MACHINES; machine++)
            if (current[TANK_STEP][machine] < 0 && available(TANK_STEP, machine))
                count++;
        return count;
    }

    protected int almostDoneCount() {
        long now = Instant.now().getEpochSecond();
        int count = 0;
        for (int machine = 0; machine < MAX_MACHINES; machine++) {
            int batch = current[TANK_STEP][machine];
            if (batch >= 0 && st[batch][TANK_STEP] == StepState.RUNNING
                    && tankEnd[machine] - now <= (long) TANK_TIME_LEFT_LIMIT_HOURS * BackendConfig.SECONDS_PER_SIM_HOUR)
                count++;
        }
        return count;
    }

    protected int inFlight() {
        int count = 0;
        for (int batch = 0; batch < started; batch++)
            if (!failed[batch] && batches[batch].tank < 0)
                count++;
        return count;
    }

    protected boolean canMash() {
        return started < n && idleMachine(0) >= 0 && inFlight() < freeTankCount() + almostDoneCount();
    }

    @Override
    protected void schedule() {
        // Advance the oldest ready batches before releasing another one.
        for (int batch = 0; batch < started; batch++)
            for (int step = 1; step < NUM_STEPS; step++) {
                if (failed[batch] || st[batch][step - 1] != StepState.DONE
                        || st[batch][step] != StepState.PENDING)
                    continue;
                int machine = idleMachine(step);
                if (machine < 0 || !sendStart(batch, step, machine))
                    continue;
                if (step == TANK_STEP) {
                    batches[batch].tank = machine;
                    log("batch %d goes to tank %d", batches[batch].id, machine + 1);
                }
            }
        if (canMash() && sendStart(started, 0, idleMachine(0)))
            started++;
    }

    @Override
    protected void stepRunning(int batch, int step, int machine) {
        if (step == TANK_STEP)
            tankEnd[machine] = Instant.now().getEpochSecond() + (long) durationSeconds(step);
    }

    public static void main(String[] args) {
        launch(args, StarScheduler::new);
    }
}
