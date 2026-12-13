package api;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import redis.clients.jedis.Jedis;

import infra.BackendConfig;
import infra.InventoryService;
import infra.SchedulerStore;
import plant.MachineId;
import recovery.SchedulerRecovery;

/**
 * The HTTP API the dashboard uses (endpoints listed in dashboard/README.md).
 *
 * Handler threads never touch scheduler state:
 * - stop/resume (one machine or all) go through recovery.requestControl(All), a queue the
 *   scheduler thread drains; that thread then sends the Kafka STOP and answers through a future;
 * - reads use the PlantView the scheduler thread publishes, the EventLog (thread-safe), and
 *   their own Postgres and Redis connections.
 */
public final class ApiServer implements AutoCloseable {
    /** How long a stop/resume waits for the scheduler thread to take it. */
    static final long CONTROL_TIMEOUT_MS = 5_000;
    private static final Pattern CONTROL = Pattern.compile("/api/machines/([^/]+)/(stop|resume)");
    private static final Pattern CONTROL_ALL = Pattern.compile("/api/machines/(stop|resume)");
    /** Thread-safe. Keeps null fields ("batch": null) so every machine has the same keys. */
    private static final Gson JSON = new GsonBuilder().serializeNulls().disableHtmlEscaping().create();

    record Answer(int code, Object body) {
    }

    record Problem(String error) {
    }

    /** receivedAt: when the request arrived, in epoch ms, to time a STOP against its STOP_ACK. */
    record ControlResult(String machine, String status, long receivedAt) {
    }

    record ControlAllResult(List<ControlResult> machines, long receivedAt) {
    }

    /** now: the scheduler's clock (epoch ms) when it answered, to time the events without
     *  comparing clocks. A new run (another scheduler) starts its events at seq 1 again. */
    record EventPage(long run, long now, List<EventLog.Event> events) {
    }

    private final HttpServer server;
    private final ExecutorService threads;
    private final Supplier<PlantView> view;
    private final SchedulerRecovery recovery;
    private final EventLog events;
    private final Supplier<Map<String, Object>> stores;

    private ApiServer(HttpServer server, Supplier<PlantView> view, SchedulerRecovery recovery,
            EventLog events, Supplier<Map<String, Object>> stores) {
        this.server = server;
        this.view = view;
        this.recovery = recovery;
        this.events = events;
        this.stores = stores;
        threads = Executors.newFixedThreadPool(2, task -> {
            Thread thread = new Thread(task, "api");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** Listens on all interfaces; port 0 picks a free port (tests). */
    public static ApiServer start(int port, Supplier<PlantView> view, SchedulerRecovery recovery,
            EventLog events, Supplier<Map<String, Object>> stores) {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
            ApiServer api = new ApiServer(server, view, recovery, events, stores);
            server.createContext("/", api::handle);
            server.setExecutor(api.threads);
            server.start();
            System.out.printf("API: listening on port %d%n", api.port());
            return api;
        } catch (IOException ex) {
            throw new UncheckedIOException("API cannot listen on port " + port, ex);
        }
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) throws IOException {
        Answer answer;
        try {
            answer = route(exchange.getRequestMethod(), exchange.getRequestURI().getPath(),
                    exchange.getRequestURI().getRawQuery());
        } catch (RuntimeException ex) {
            answer = problem(500, ex.toString());
        }
        try {
            byte[] body = JSON.toJson(answer.body()).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(answer.code(), body.length);
            exchange.getResponseBody().write(body);
        } finally {
            exchange.close();
        }
    }

    Answer route(String method, String path, String query) {
        Matcher control = CONTROL.matcher(path);
        if (control.matches())
            return "POST".equals(method) ? control(control.group(2), control.group(1)) : notAllowed(method, "POST");
        Matcher all = CONTROL_ALL.matcher(path);
        if (all.matches())
            return "POST".equals(method) ? controlAll(all.group(1)) : notAllowed(method, "POST");
        Supplier<Object> read = switch (path) {
            case "/api/health" -> () -> Map.of("ok", true);
            case "/api/status" -> this::status;
            case "/api/machines" -> () -> view.get().machines();
            case "/api/events" -> () -> events(query);
            default -> null;
        };
        if (read == null)
            return problem(404, "Not found: " + path);
        return "GET".equals(method) ? new Answer(200, read.get()) : notAllowed(method, "GET");
    }

    /** Hands the request to the scheduler thread and waits for its answer. */
    private Answer control(String action, String machine) {
        long receivedAt = System.currentTimeMillis();
        return await(recovery.requestControl(action, machine), action + " " + machine, done -> {
            System.out.printf("operator: %s %s -> %s%n", action, machine, done.status());
            return new ControlResult(machine, done.status(), receivedAt);
        });
    }

    /** Emergency stop of every machine the scheduler knows, or resume of every stopped one. */
    private Answer controlAll(String action) {
        long receivedAt = System.currentTimeMillis();
        return await(recovery.requestControlAll(action), action + " all", done -> {
            List<ControlResult> machines = done.stream().map(machine -> new ControlResult(
                    new MachineId(machine.machineType(), machine.machineId()).name(), machine.status(),
                    receivedAt)).toList();
            System.out.printf("operator: %s all -> %d machines%n", action, machines.size());
            return new ControlAllResult(machines, receivedAt);
        });
    }

    private <T> Answer await(CompletableFuture<T> result, String request, Function<T, Object> answer) {
        try {
            return new Answer(200, answer.apply(result.get(CONTROL_TIMEOUT_MS, TimeUnit.MILLISECONDS)));
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause();
            System.err.printf("operator: %s refused: %s%n", request, cause.getMessage());
            int code = cause instanceof IllegalArgumentException ? 404
                    : cause instanceof IllegalStateException ? 409 : 500;
            return problem(code, cause.getMessage());
        } catch (TimeoutException ex) {
            result.cancel(false); // SchedulerRecovery.processRequests skips cancelled requests
            return problem(503, "The scheduler did not take the request within "
                    + CONTROL_TIMEOUT_MS / 1000 + " s");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            result.cancel(false);
            return problem(503, "Interrupted");
        }
    }

    /** ?run=R&after=N: the events after N, or all of them if R is not this run. */
    private EventPage events(String query) {
        long run = parameter(query, "run");
        List<EventLog.Event> page = events.after(run == events.run ? parameter(query, "after") : 0);
        return new EventPage(events.run, System.currentTimeMillis(), page);
    }

    private static long parameter(String query, String name) {
        for (String pair : query == null ? new String[0] : query.split("&"))
            if (pair.startsWith(name + "=") && pair.substring(name.length() + 1).matches("[0-9]{1,18}"))
                return Long.parseLong(pair.substring(name.length() + 1));
        return 0;
    }

    private Map<String, Object> status() {
        PlantView plant = view.get();
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("scheduler", plant.scheduler());
        status.put("phase", plant.phase());
        status.put("round", plant.round());
        status.put("simHour", plant.simHour());
        status.put("batches", plant.batches());
        status.putAll(stores.get());
        return status;
    }

    /**
     * Postgres inventory and the scheduler's Redis records, each through its own connection.
     * inventory is null until the scheduler has set up Postgres.
     */
    public static Map<String, Object> readStores(InventoryService inventory) {
        Map<String, Object> stores = new LinkedHashMap<>();
        List<String> errors = new ArrayList<>();
        try {
            if (inventory == null)
                errors.add("Postgres: not set up yet");
            else
                stores.put("inventory", inventory.all());
        } catch (SQLException | RuntimeException ex) {
            errors.add("Postgres: " + ex.getMessage());
        }
        try (Jedis redis = BackendConfig.redis()) {
            stores.putAll(SchedulerStore.read(redis));
        } catch (RuntimeException ex) {
            errors.add("Redis: " + ex.getMessage());
        }
        if (!errors.isEmpty())
            stores.put("errors", errors);
        return stores;
    }

    private static Answer problem(int code, String message) {
        return new Answer(code, new Problem(message));
    }

    private static Answer notAllowed(String method, String allowed) {
        return problem(405, method + " is not allowed here; use " + allowed);
    }

    @Override
    public void close() {
        server.stop(0);
        threads.shutdownNow();
    }
}
