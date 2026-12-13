package scheduler;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.regex.Pattern;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import redis.clients.jedis.Jedis;

import api.ApiServer;
import api.EventLog;
import api.PlantView;
import infra.BackendConfig;
import infra.InventoryService;
import infra.PostgresDatabase;
import infra.SchedulerStore;
import infra.Wire;
import plant.MachineId;
import plant.Plant;
import recovery.MachineHeartbeats;
import recovery.SchedulerRecovery;

public abstract class Scheduler {
    private static final int MAX_BATCHES = 100;
    private static final int DEFAULT_BATCHES = 6;
    private static final long VIEW_INTERVAL_NS = 1_000_000_000L;
    protected static final Plant.Step[] PLANT = Plant.STEPS;
    protected static final int NUM_STEPS = PLANT.length;
    protected static final int TANK_STEP = Plant.TANK_STEP;
    protected static final int MAX_MACHINES = Plant.MAX_MACHINES;

    protected enum StepState {
        PENDING, SENT, RUNNING, DONE, FAILED
    }

    protected static final class Batch {
        protected final int id;
        protected int tank = -1;

        private Batch(int id) {
            this.id = id;
        }
    }

    /** Batches per round. The arrays below hold the current round; batch ids keep counting
     *  across rounds (round 2 of 48 starts at batch 49). */
    protected final int n;
    private int round = 1;
    protected int started;
    protected final Batch[] batches;
    protected final StepState[][] st;
    protected final boolean[] failed;
    protected final int[][] current = new int[NUM_STEPS][MAX_MACHINES];
    /** Why the machine's last batch failed, e.g. "batch 3 failed: E_HEARTBEAT"; cleared by the next START. */
    protected final String[][] lastFailure = new String[NUM_STEPS][MAX_MACHINES];
    protected Producer<String, byte[]> producer;
    protected Jedis redis;
    protected InventoryService inventory;
    private Instant startedAt;
    protected final SchedulerStore store = new SchedulerStore(() -> redis);
    protected final MachineHeartbeats heartbeats = new MachineHeartbeats();
    public final SchedulerRecovery recovery;
    /** On: a machine is used while it heartbeats (any instance up to MAX_MACHINES).
     *  Off: the planned PLANT machines are used without heartbeats (mocks, tests). */
    protected boolean discovery = BackendConfig.MACHINE_DISCOVERY;
    /** STARTING, WAITING_FOR_MACHINES or RUNNING. */
    private String phase = "STARTING";
    /** What the API shows. Only the scheduler thread replaces it (refreshView). */
    private volatile PlantView view;
    private long viewPublishedAt;
    /** Each machine's state as last published, e.g. "WORKING (batch 3)", by machine name. */
    private final Map<String, String> states = new HashMap<>();
    /** Kafka messages and state changes for GET /api/events. */
    public final EventLog events = new EventLog();

    protected Scheduler(int count) {
        if (count < 1 || count > MAX_BATCHES)
            throw new IllegalArgumentException("batches must be 1.." + MAX_BATCHES);
        n = count;
        batches = new Batch[n];
        st = new StepState[n][NUM_STEPS];
        failed = new boolean[n];
        resetRound(1);
        for (int[] row : current)
            Arrays.fill(row, -1);
        // Track every possible instance, not only the planned ones: machines join at run time.
        recovery = SchedulerRecovery.forPlant(PLANT, Plant.Step::name, step -> MAX_MACHINES,
                BackendConfig.ID_BASE, BackendConfig.TOPIC_PREFIX, () -> redis, () -> producer,
                (machine, code, reason) -> onStatus(new Wire.Msg("ERROR", machine.type(), machine.id(),
                        "", code, reason, Double.NaN, "")));
        publishView(System.nanoTime());
    }

    /** Fresh batches firstId..firstId+n-1, none started. Machines need no reset: a round
     *  ends only when every batch is done or failed, so none is busy with one. */
    private void resetRound(int firstId) {
        started = 0;
        Arrays.fill(failed, false);
        for (int batch = 0; batch < n; batch++) {
            batches[batch] = new Batch(firstId + batch);
            Arrays.fill(st[batch], StepState.PENDING);
        }
    }

    /** Called when the next round's batches are reset; a scheduler that plans ahead plans them here. */
    protected void planRound() {
    }

    /** After a finished round: the next n batches, numbered on from the last one. */
    void nextRound() {
        round++;
        resetRound(batches[n - 1].id + 1);
        planRound();
        publishView(System.nanoTime());
    }

    public PlantView view() {
        return view;
    }

    /** Rebuilds what the API shows now. */
    void publishView(long now) {
        refreshView(now, true);
    }

    /**
     * Called on every pass. Rebuilds what the API shows at once when a machine's state
     * changed, and logs each change for /api/events; otherwise once a second, for the
     * heartbeat ages. Runs on the scheduler thread, which owns all of this state.
     */
    private void refreshView(long now, boolean force) {
        List<PlantView.Machine> machines = new ArrayList<>();
        List<PlantView.Machine> changed = new ArrayList<>();
        for (int step = 0; step < NUM_STEPS; step++)
            for (int machine = 0; machine < MAX_MACHINES; machine++) {
                MachineId id = new MachineId(PLANT[step].name(), machine + BackendConfig.ID_BASE);
                SchedulerRecovery.Health health = recovery.health(id, now);
                if (health == null)
                    continue; // never heard of
                int batch = current[step][machine];
                String state = health.state();
                if (SchedulerRecovery.ALIVE.equals(state))
                    state = batch < 0 ? "IDLE" : st[batch][step] == StepState.SENT ? "STARTING" : "WORKING";
                PlantView.Machine shown = new PlantView.Machine(id.name(), id.type(), id.id(), state,
                        batch < 0 ? null : batches[batch].id, health.heartbeatAgeS(), lastFailure[step][machine]);
                machines.add(shown);
                String text = describe(shown);
                if (!text.equals(states.put(shown.name(), text)))
                    changed.add(shown);
            }
        if (!force && changed.isEmpty() && now - viewPublishedAt < VIEW_INTERVAL_NS)
            return;
        viewPublishedAt = now;
        int finished = 0;
        int failures = 0;
        for (int batch = 0; batch < n; batch++) {
            if (st[batch][NUM_STEPS - 1] == StepState.DONE)
                finished++;
            if (failed[batch])
                failures++;
        }
        view = new PlantView(getClass().getSimpleName(), phase, round, simHour(),
                new PlantView.Batches(n, started, finished, failures), List.copyOf(machines));
        // Logged after publishing, so /api/machines already shows every change /api/events lists.
        long at = System.currentTimeMillis();
        for (PlantView.Machine machine : changed)
            events.add(at, "state", machine.name(), states.get(machine.name()));
    }

    /** "WORKING (batch 3)", "IDLE (batch 2 failed: E_STOPPED)", "QUARANTINED". */
    static String describe(PlantView.Machine machine) {
        if (machine.batch() != null)
            return machine.state() + " (batch " + machine.batch() + ")";
        return machine.lastFailure() == null ? machine.state()
                : machine.state() + " (" + machine.lastFailure() + ")";
    }

    private void setPhase(String next) {
        phase = next;
        publishView(System.nanoTime());
    }

    protected abstract void schedule();

    protected int simHour() {
        return startedAt == null ? 0
                : (int) (Duration.between(startedAt, Instant.now()).toSeconds()
                        / BackendConfig.SECONDS_PER_SIM_HOUR);
    }

    protected void log(String format, Object... args) {
        System.out.printf("h%4d: %s%n", simHour(), String.format(format, args));
    }

    protected boolean available(int step, int machine) {
        MachineId id = new MachineId(PLANT[step].name(), machine + BackendConfig.ID_BASE);
        // With discovery, a machine exists once it heartbeats; it only does so after joining Kafka.
        boolean present = discovery ? recovery.monitor.alive(id) : machine < PLANT[step].count();
        return present && recovery.available(id.type(), id.id());
    }

    protected int idleMachine(int step) {
        for (int machine = 0; machine < MAX_MACHINES; machine++)
            if (current[step][machine] < 0 && available(step, machine))
                return machine;
        return -1;
    }

    protected double durationSeconds(int step) {
        return (double) PLANT[step].durationHours() * BackendConfig.SECONDS_PER_SIM_HOUR;
    }

    protected boolean sendStart(int batch, int step, int machine) {
        if (!inventoryAllowsStart(step))
            return false;
        String batchId = "batch" + batches[batch].id;
        int machineId = machine + BackendConfig.ID_BASE;
        byte[] payload = Wire.encodeStart(PLANT[step].name(), machineId, batchId,
                batchId + "-step" + (step + 1) + "-start", "duration_s", durationSeconds(step));
        producer.send(new ProducerRecord<>(BackendConfig.topic(PLANT[step].name()),
                String.valueOf(machineId), payload));
        st[batch][step] = StepState.SENT;
        current[step][machine] = batch;
        lastFailure[step][machine] = null;
        log("%-16s machine %d START sent (batch %d)", PLANT[step].name(), machine + 1, batches[batch].id);
        return true;
    }

    private boolean inventoryAllowsStart(int step) {
        if (inventory == null)
            return true;

        Plant.Step stage = PLANT[step];
        String input = Plant.inventoryInput(step);
        try {
            if (stage.outputCapacity() > 0 && inventory.getValue(stage.inventoryOutput()) >= stage.outputCapacity())
                return false;
            if (input == null)
                return true;

            // A dispatched START holds one input until RUNNING confirms consumption.
            int pendingStarts = 0;
            for (int batch : current[step])
                if (batch >= 0 && st[batch][step] == StepState.SENT)
                    pendingStarts++;
            return inventory.getValue(input) > pendingStarts;
        } catch (SQLException ex) {
            throw inventoryFailure(step, "check stock", ex);
        }
    }

    private void consumeInput(int step) {
        String input = Plant.inventoryInput(step);
        if (inventory == null || input == null)
            return;
        try {
            if (inventory.decrement(input, 1).isEmpty())
                throw new IllegalStateException("Inventory has no " + input + " for running " + PLANT[step].name());
        } catch (SQLException ex) {
            throw inventoryFailure(step, "consume " + input, ex);
        }
    }

    private void produceOutput(int step) {
        String output = PLANT[step].inventoryOutput();
        if (inventory == null || output == null)
            return;
        try {
            inventory.increment(output, 1);
        } catch (SQLException ex) {
            throw inventoryFailure(step, "produce " + output, ex);
        }
    }

    private static IllegalStateException inventoryFailure(int step, String action, SQLException ex) {
        return new IllegalStateException("Inventory could not " + action + " for " + PLANT[step].name()
                + " (SQLSTATE " + ex.getSQLState() + ")", ex);
    }

    protected void onStatus(Wire.Msg message) {
        String type = message.type();
        if (!"IDLE".equals(type) && !"RUNNING".equals(type) && !"ERROR".equals(type))
            return;
        int step = Plant.stepOf(message.machineType());
        int machine = message.machineId() - BackendConfig.ID_BASE;
        if (step < 0 || machine < 0 || machine >= MAX_MACHINES)
            return;
        int batch = current[step][machine];
        if (batch < 0)
            return;
        int batchId = batches[batch].id;
        if (!("batch" + batchId).equals(message.batchId())
                && !("ERROR".equals(type) && message.batchId().isEmpty()))
            return;

        switch (type) {
            case "RUNNING" -> {
                if (st[batch][step] != StepState.SENT)
                    return;
                consumeInput(step);
                st[batch][step] = StepState.RUNNING;
                log("%-16s machine %d running (batch %d)", PLANT[step].name(), machine + 1, batchId);
                store.started(step, machine, batchId, simHour());
                if (step == TANK_STEP) {
                    log("batch %d is in tank %d", batchId, machine + 1);
                    store.tank(batchId, machine);
                }
                stepRunning(batch, step, machine);
            }
            case "IDLE" -> {
                if (st[batch][step] != StepState.RUNNING)
                    return;
                produceOutput(step);
                st[batch][step] = StepState.DONE;
                current[step][machine] = -1;
                log("%-16s machine %d done (batch %d)", PLANT[step].name(), machine + 1, batchId);
                store.done(step);
                if (step == TANK_STEP)
                    log("tank %d is free", machine + 1);
                if (step == NUM_STEPS - 1)
                    log("batch %d is finished", batchId);
                stepDone(batch, step, machine);
            }
            case "ERROR" -> {
                if (st[batch][step] == StepState.SENT)
                    consumeInput(step); // held for this START: thrown away with the batch, or it fills the buffer for good
                st[batch][step] = StepState.FAILED;
                failed[batch] = true;
                current[step][machine] = -1;
                lastFailure[step][machine] = "batch " + batchId + " failed: " + message.errorCode();
                batchFailed(batch);
                System.err.printf("h%4d: ERROR %s machine %d (batch %d): %s %s%n", simHour(),
                        PLANT[step].name(), machine + 1, batchId, message.errorCode(), message.errorReason());
                store.error(step, machine, batchId, message.errorCode(), message.errorReason());
            }
        }
    }

    protected void stepRunning(int batch, int step, int machine) {
    }

    protected void stepDone(int batch, int step, int machine) {
    }

    protected void batchFailed(int batch) {
    }

    protected void pollHeartbeats() {
        heartbeats.poll(recovery, store);
        refreshView(System.nanoTime(), false);
    }

    protected void consume(ConsumerRecord<String, byte[]> record) {
        Wire.Msg message = Wire.decode(record.value());
        logMessage(record, message);
        if (!recovery.consumeStatus(record, message))
            onStatus(message);
    }

    /** Every message on the machine topics goes to the event log, the scheduler's own
     *  commands too: it reads its topics back. at is when the message was sent. */
    private void logMessage(ConsumerRecord<String, byte[]> record, Wire.Msg message) {
        if (message == null)
            return;
        String type = message.type();
        boolean command = type.equals("START") || type.equals("STOP") || type.equals("FLUSH");
        String text = type + (message.batchId().isEmpty() ? "" : " " + message.batchId())
                + ("ERROR".equals(type) ? ": " + message.errorCode() : "");
        events.add(record.timestamp() > 0 ? record.timestamp() : System.currentTimeMillis(),
                command ? "command" : "reply", new MachineId(message.machineType(), message.machineId()).name(), text);
    }

    protected void pollKafka(Consumer<String, byte[]> consumer) {
        for (var record : recovery.pollKafka(consumer, BackendConfig.POLL_TIMEOUT)) {
            pollHeartbeats();
            consume(record);
        }
    }

    /** Planned PLANT machines that do not heartbeat yet, e.g. "BOILING-0". */
    protected List<String> missingMachines() {
        List<String> missing = new ArrayList<>();
        for (Plant.Step step : PLANT)
            for (int machine = 0; machine < step.count(); machine++) {
                MachineId id = new MachineId(step.name(), machine + BackendConfig.ID_BASE);
                if (!recovery.monitor.alive(id))
                    missing.add(id.name());
            }
        return missing;
    }

    /** The clock starts only once every planned machine is there, as in the experiments,
     *  so makespans stay comparable. Extra machines may still join later. */
    private void waitForPlannedMachines(Consumer<String, byte[]> consumer) {
        if (!discovery)
            return;
        Instant nextLog = Instant.now();
        List<String> missing;
        while (!(missing = missingMachines()).isEmpty()) {
            if (!Instant.now().isBefore(nextLog)) {
                System.out.printf("Waiting for %d planned machines to join: %s%s%n", missing.size(),
                        String.join(", ", missing.subList(0, Math.min(missing.size(), 6))),
                        missing.size() > 6 ? ", ..." : "");
                nextLog = Instant.now().plusSeconds(10);
            }
            pollKafka(consumer);
            pollHeartbeats();
        }
        System.out.println("All planned machines have joined.");
    }

    protected boolean allDone() {
        if (started < n || recovery.hasPendingRecovery())
            return false;
        for (int batch = 0; batch < n; batch++)
            if (!failed[batch] && st[batch][NUM_STEPS - 1] != StepState.DONE)
                return false;
        return true;
    }

    protected void printPlan() {
    }

    protected void printSummary(int failures) {
        System.out.printf("%nActual: %d hours, batches started: %d, failed batches: %d%n",
                simHour(), started, failures);
    }

    /**
     * Runs BackendConfig.ROUNDS rounds (0: forever) and returns 1 if a batch failed in any.
     * The API comes up first, so the dashboard also sees the run while it connects (phase STARTING),
     * and stays up between rounds.
     */
    public int run() {
        try (var api = ApiServer.start(BackendConfig.API_PORT, this::view, recovery, events,
                () -> ApiServer.readStores(inventory))) {
            return produce();
        }
    }

    private int produce() {
        PostgresDatabase.initialize();
        inventory = new InventoryService();
        try {
            inventory.emptyBuffers(); // batch numbers start again at 1: a batch left between two steps by an earlier process never moves on
        } catch (SQLException ex) {
            throw new IllegalStateException("Inventory buffers could not be emptied (SQLSTATE " + ex.getSQLState() + ")", ex);
        }
        try (Jedis connection = BackendConfig.redis()) {
            redis = connection;
            redis.ping();
            store.reset();
            recovery.restoreRecoveries();
            // Machines that outlived an earlier scheduler process may still work on its batches.
            recovery.monitor.flushOnFirstHeartbeat();
            try (var kafkaProducer = BackendConfig.producer();
                    var consumer = BackendConfig.consumer("brewery-scheduler");
                    var mqtt = heartbeats) {
                producer = kafkaProducer;
                consumer.subscribe(Pattern.compile("^" + Pattern.quote(BackendConfig.TOPIC_PREFIX) + "machine\\..+"));
                mqtt.connect();
                Instant warmup = Instant.now();
                while (Duration.between(warmup, Instant.now()).toSeconds() < 5) {
                    pollKafka(consumer);
                    pollHeartbeats();
                }
                setPhase("WAITING_FOR_MACHINES");
                waitForPlannedMachines(consumer);
                boolean anyFailed = false;
                while (true) {
                    anyFailed |= runRound(consumer) > 0;
                    if (round == BackendConfig.ROUNDS)
                        return anyFailed ? 1 : 0;
                    nextRound();
                }
            }
        }
    }

    /** Schedules the current round's batches until each is done or failed; returns the failures. */
    private int runRound(Consumer<String, byte[]> consumer) {
        System.out.printf("%nRound %d: batches %d to %d%n", round, batches[0].id, batches[n - 1].id);
        printPlan();
        startedAt = Instant.now();
        setPhase("RUNNING");
        while (!allDone()) {
            pollHeartbeats();
            schedule();
            refreshView(System.nanoTime(), false); // a START shows at once
            pollKafka(consumer);
            pollHeartbeats();
        }
        int failures = 0;
        for (boolean failure : failed)
            if (failure)
                failures++;
        printSummary(failures);
        return failures;
    }

    protected static void launch(String[] args, IntFunction<? extends Scheduler> factory) {
        int result;
        try {
            int count = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_BATCHES;
            result = factory.apply(count).run();
        } catch (RuntimeException ex) {
            System.err.println("Scheduler failed: " + ex.getMessage());
            result = 1;
        }
        System.exit(result);
    }
}
