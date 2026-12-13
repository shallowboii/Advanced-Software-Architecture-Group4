package scheduler;

import java.util.Arrays;

public class GreedyScheduler extends Scheduler {
    private record Plan(int[] machines, int[] starts, int finish) {
    }

    private Plan[] plans;
    protected final int[] tankOwner = new int[MAX_MACHINES];

    public GreedyScheduler(int count) {
        super(count);
        Arrays.fill(tankOwner, -1);
        planRound();
    }

    /** Plans the whole round up front, so every batch counts as released. */
    @Override
    protected void planRound() {
        started = n;
        plans = plan();
    }

    private Plan[] plan() {
        Plan[] result = new Plan[n];
        int[][] freeAt = new int[NUM_STEPS][MAX_MACHINES];
        int previousTankEntry = 0;
        for (int batch = 0; batch < n; batch++) {
            int ready = previousTankEntry;
            int tank = 0;
            for (int machine = 1; machine < PLANT[TANK_STEP].count(); machine++)
                if (freeAt[TANK_STEP][machine] < freeAt[TANK_STEP][tank])
                    tank = machine;
            ready = Math.max(ready, freeAt[TANK_STEP][tank]);
            int[] machines = new int[NUM_STEPS];
            int[] starts = new int[NUM_STEPS];
            for (int step = 0; step < NUM_STEPS; step++) {
                int machine = step == TANK_STEP ? tank : 0;
                if (step != TANK_STEP)
                    for (int candidate = 1; candidate < PLANT[step].count(); candidate++)
                        if (Math.max(freeAt[step][candidate], ready) < Math.max(freeAt[step][machine], ready))
                            machine = candidate;
                starts[step] = Math.max(freeAt[step][machine], ready);
                machines[step] = machine;
                ready = starts[step] + PLANT[step].durationHours();
                freeAt[step][machine] = ready;
            }
            result[batch] = new Plan(machines, starts, ready);
            previousTankEntry = starts[TANK_STEP];
        }
        return result;
    }

    protected int freeTank() {
        for (int machine = 0; machine < PLANT[TANK_STEP].count(); machine++)
            if (tankOwner[machine] < 0 && available(TANK_STEP, machine))
                return machine;
        return -1;
    }

    private int machine(int batch, int step) {
        return step == TANK_STEP ? batches[batch].tank : plans[batch].machines()[step];
    }

    private boolean canStart(int batch, int step) {
        if (failed[batch] || st[batch][step] != StepState.PENDING)
            return false;
        if (step > 0 && st[batch][step - 1] != StepState.DONE)
            return false;
        if (step == 0) {
            int previous = batch - 1;
            while (previous >= 0 && failed[previous])
                previous--;
            if (previous >= 0 && st[previous][TANK_STEP] != StepState.RUNNING
                    && st[previous][TANK_STEP] != StepState.DONE)
                return false;
            if (freeTank() < 0)
                return false;
        }
        int machine = machine(batch, step);
        if (!available(step, machine) || current[step][machine] >= 0)
            return false;
        if (step != TANK_STEP)
            for (int previous = 0; previous < batch; previous++)
                if (!failed[previous] && machine(previous, step) == machine
                        && st[previous][step] != StepState.DONE)
                    return false;
        return true;
    }

    @Override
    protected void schedule() {
        for (int batch = 0; batch < n; batch++)
            for (int step = 0; step < NUM_STEPS; step++) {
                if (!canStart(batch, step) || !sendStart(batch, step, machine(batch, step)))
                    continue;
                if (step == 0) {
                    int tank = freeTank();
                    tankOwner[tank] = batch;
                    batches[batch].tank = tank;
                    log("batch %d reserves tank %d", batches[batch].id, tank + 1);
                }
            }
    }

    @Override
    protected void stepDone(int batch, int step, int machine) {
        if (step == TANK_STEP)
            tankOwner[machine] = -1;
    }

    @Override
    protected void batchFailed(int batch) {
        for (int machine = 0; machine < tankOwner.length; machine++)
            if (tankOwner[machine] == batch)
                tankOwner[machine] = -1;
    }

    public int plannedMakespan() {
        return Arrays.stream(plans).mapToInt(Plan::finish).max().orElse(0);
    }

    @Override
    protected void printPlan() {
        System.out.println("Planned tank assignment (real tanks are picked at run time):");
        for (int batch = 0; batch < n; batch++) {
            Plan plan = plans[batch];
            System.out.printf("  batch %2d -> tank %d (planned entry h%d)%n", batches[batch].id,
                    plan.machines()[TANK_STEP] + 1, plan.starts()[TANK_STEP]);
        }
        System.out.println();
    }

    @Override
    protected void printSummary(int failures) {
        System.out.printf("%nPlanned makespan: %d hours, actual: %d hours, failed batches: %d%n",
                plannedMakespan(), simHour(), failures);
    }

    public static void main(String[] args) {
        launch(args, GreedyScheduler::new);
    }
}
