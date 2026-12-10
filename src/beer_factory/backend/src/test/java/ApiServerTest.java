import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

/** The dashboard's HTTP API against a real scheduler with a mock Kafka producer. */
public class ApiServerTest {
    private static final int ID = BackendConfig.ID_BASE;
    private static final String MASHING = new MachineId("mashing", ID).name();

    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private MockProducer<String, byte[]> producer;
    private StarScheduler scheduler;
    private ApiServer api;

    @BeforeEach public void setup() {
        producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        scheduler = new StarScheduler(1);
        scheduler.producer = producer;
        scheduler.redis = new RecoveryRedis() {
            @Override public long hset(String key, Map<String, String> values) { return 1; }
            @Override public long hset(String key, String field, String value) { return 1; }
        };
        scheduler.started = 1;
        scheduler.discovery = false;
        SchedulerRecoveryTest.prepareConsumer(scheduler.recovery);
        scheduler.publishView(System.nanoTime());
        api = ApiServer.start(0, scheduler::view, scheduler.recovery, scheduler.events,
                () -> Map.of("inventory", Map.of("wort", 1)));
    }

    @AfterEach public void close() {
        api.close();
    }

    private void heartbeat(String name, long time, boolean register) {
        byte[] payload = new byte[36];
        byte[] bytes = name.getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(bytes, 0, payload, 4, bytes.length);
        scheduler.heartbeats.receive(payload, Instant.now(), time, register);
        scheduler.pollHeartbeats();
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path));
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(request(path).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    /** POSTs and runs the scheduler loop until the answer arrives, as the real scheduler thread would. */
    private HttpResponse<String> post(String path) throws Exception {
        CompletableFuture<HttpResponse<String>> answer = http.sendAsync(
                request(path).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        while (!answer.isDone()) {
            scheduler.pollHeartbeats();
            Thread.sleep(5);
        }
        return answer.join();
    }

    private String state(String name) {
        scheduler.publishView(System.nanoTime());
        return scheduler.view().machines().stream().filter(machine -> machine.name().equals(name))
                .map(PlantView.Machine::state).findFirst().orElse(null);
    }

    private void receive(String status, String batch, long offset, String messageId) {
        byte[] payload = Wire.encodeStatus(status, "mashing", ID, batch, "", "", messageId);
        scheduler.consume(new ConsumerRecord<>(BackendConfig.topic("mashing"), 0, offset, String.valueOf(ID), payload));
    }

    @Test public void stopAndResumeGoThroughTheSchedulerToKafka() throws Exception {
        heartbeat(MASHING, System.nanoTime(), false);

        var stop = post("/api/machines/" + MASHING + "/stop");
        assertEquals(200, stop.statusCode());
        assertTrue(stop.body().startsWith("{\"machine\":\"MASHING-0\",\"status\":\"STOPPING\",\"receivedAt\":"),
                stop.body());
        assertEquals("application/json", stop.headers().firstValue("Content-Type").orElse(""));
        assertEquals(1, producer.history().size());
        Wire.Msg command = Wire.decode(producer.history().get(0).value());
        assertEquals("STOP", command.type());
        assertEquals(BackendConfig.topic("mashing"), producer.history().get(0).topic());
        assertEquals("STOPPING", state(MASHING));

        var early = post("/api/machines/" + MASHING + "/resume");
        assertEquals(409, early.statusCode());
        assertTrue(early.body().contains("Wait for STOP_ACK"), early.body());

        receive("STOP_ACK", "", 11, command.messageId());
        assertEquals("STOPPED", state(MASHING));

        heartbeat(MASHING, System.nanoTime(), false);
        var resume = post("/api/machines/" + MASHING + "/resume");
        assertEquals(200, resume.statusCode());
        assertTrue(resume.body().startsWith("{\"machine\":\"MASHING-0\",\"status\":\"ENABLED\","), resume.body());
        assertEquals("IDLE", state(MASHING));
        assertTrue(scheduler.recovery.available("mashing", ID));
    }

    @Test public void unknownMachinesPathsAndMethodsAreRefused() throws Exception {
        var unknown = post("/api/machines/NOT-A-MACHINE/stop");
        assertEquals(404, unknown.statusCode());
        assertEquals("{\"error\":\"Unknown machine NOT-A-MACHINE\"}", unknown.body());
        assertEquals(404, post("/api/machines/" + MASHING + "/explode").statusCode());
        assertEquals(404, get("/api/nothing").statusCode());
        assertEquals(405, get("/api/machines/" + MASHING + "/stop").statusCode());
        assertEquals(405, post("/api/machines").statusCode());
        assertTrue(producer.history().isEmpty(), "Nothing may reach Kafka");
    }

    @Test public void healthAndStatusAnswer() throws Exception {
        assertEquals("{\"ok\":true}", get("/api/health").body());
        var status = get("/api/status");
        assertEquals(200, status.statusCode());
        assertEquals("{\"scheduler\":\"StarScheduler\",\"phase\":\"STARTING\",\"simHour\":0,"
                + "\"batches\":{\"total\":1,\"started\":1,\"finished\":0,\"failed\":0},"
                + "\"inventory\":{\"wort\":1}}", status.body());
    }

    @Test public void machinesShowWorkAndRecovery() throws Exception {
        assertEquals("[]", get("/api/machines").body(), "Machines never heard of are not listed");

        heartbeat(MASHING, System.nanoTime(), true);
        assertEquals("JOINING", state(MASHING));
        heartbeat(MASHING, System.nanoTime(), false);
        assertEquals("IDLE", state(MASHING));

        scheduler.current[0][0] = 0;
        scheduler.st[0][0] = Scheduler.StepState.SENT;
        assertEquals("STARTING", state(MASHING));
        scheduler.st[0][0] = Scheduler.StepState.RUNNING;
        assertEquals("WORKING", state(MASHING));
        assertEquals("[{\"name\":\"MASHING-0\",\"type\":\"mashing\",\"id\":0,\"state\":\"WORKING\","
                + "\"batch\":1,\"heartbeatAgeS\":0,\"lastFailure\":null}]", get("/api/machines").body());

        // Silent for the timeout: the batch fails and the machine waits for a FLUSH.
        heartbeat(MASHING, System.nanoTime() - HeartbeatMonitor.TIMEOUT_NS, false);
        assertEquals("QUARANTINED", state(MASHING));
        PlantView.Machine quarantined = scheduler.view().machines().get(0);
        assertNull(quarantined.batch());
        assertEquals("batch 1 failed: E_HEARTBEAT", quarantined.lastFailure());

        heartbeat(MASHING, System.nanoTime(), false);
        assertEquals("FLUSHING", state(MASHING));
        receive("IDLE", "", 12, "");
        assertEquals("IDLE", state(MASHING));
        assertEquals(new PlantView.Batches(1, 1, 0, 1), scheduler.view().batches());
    }

    @Test public void eventsListKafkaMessagesAndStateChanges() throws Exception {
        heartbeat(MASHING, System.nanoTime(), true);
        heartbeat(MASHING, System.nanoTime(), false);
        post("/api/machines/" + MASHING + "/stop");
        var sent = producer.history().get(0);
        // The scheduler reads its own STOP back from the topic, then the machine's STOP_ACK.
        scheduler.consume(new ConsumerRecord<>(sent.topic(), 0, 10, String.valueOf(ID), sent.value()));
        receive("STOP_ACK", "", 11, Wire.decode(sent.value()).messageId());
        scheduler.pollHeartbeats();

        JsonObject page = JsonParser.parseString(get("/api/events").body()).getAsJsonObject();
        List<String> lines = new ArrayList<>();
        long last = 0;
        for (JsonElement element : page.getAsJsonArray("events")) {
            JsonObject event = element.getAsJsonObject();
            lines.add(event.get("kind").getAsString() + " " + event.get("machine").getAsString() + " "
                    + event.get("text").getAsString());
            assertTrue(event.get("at").getAsLong() <= page.get("now").getAsLong());
            last = event.get("seq").getAsLong();
        }
        assertEquals(List.of("state MASHING-0 JOINING", "state MASHING-0 IDLE", "state MASHING-0 STOPPING",
                "command MASHING-0 STOP", "reply MASHING-0 STOP_ACK", "state MASHING-0 STOPPED"), lines);

        long run = page.get("run").getAsLong();
        assertEquals(0, events("/api/events?run=" + run + "&after=" + last).size(), "Nothing new");
        assertEquals(1, events("/api/events?run=" + run + "&after=" + (last - 1)).size());
        assertEquals(6, events("/api/events?run=1&after=" + last).size(), "Another run: everything");
    }

    private com.google.gson.JsonArray events(String path) throws Exception {
        return JsonParser.parseString(get(path).body()).getAsJsonObject().getAsJsonArray("events");
    }

    @Test public void stopAllStopsEveryKnownMachineAndResumeAllWaitsForTheirAcks() throws Exception {
        String boiling = new MachineId("boiling", ID).name();
        heartbeat(MASHING, System.nanoTime(), false);
        heartbeat(boiling, System.nanoTime(), false);

        var stop = post("/api/machines/stop");
        assertEquals(200, stop.statusCode());
        JsonObject answer = JsonParser.parseString(stop.body()).getAsJsonObject();
        assertEquals(2, answer.getAsJsonArray("machines").size(), "Only machines it knows: " + stop.body());
        assertTrue(answer.get("receivedAt").getAsLong() > 0);
        assertEquals(List.of("STOP", "STOP"),
                producer.history().stream().map(record -> Wire.decode(record.value()).type()).toList());
        assertEquals("STOPPING", state(MASHING));
        assertEquals("STOPPING", state(boiling));

        var early = post("/api/machines/resume");
        assertEquals(200, early.statusCode());
        assertTrue(early.body().contains("REFUSED: Wait for STOP_ACK"), early.body());

        for (var sent : producer.history()) { // every machine acknowledges its STOP
            Wire.Msg command = Wire.decode(sent.value());
            byte[] ack = Wire.encodeStatus("STOP_ACK", command.machineType(), ID, "", "", "", command.messageId());
            scheduler.consume(new ConsumerRecord<>(sent.topic(), 0, 11, String.valueOf(ID), ack));
        }
        assertEquals("STOPPED", state(MASHING));
        assertEquals("STOPPED", state(boiling));
        heartbeat(MASHING, System.nanoTime(), false);
        heartbeat(boiling, System.nanoTime(), false);
        var resume = post("/api/machines/resume");
        assertEquals(2, resume.body().split("ENABLED", -1).length - 1, resume.body());
        assertEquals("IDLE", state(MASHING));
        assertEquals("IDLE", state(boiling));
        assertEquals(405, get("/api/machines/stop").statusCode());
    }
}
