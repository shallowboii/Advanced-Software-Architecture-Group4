package infra;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import plant.Plant;
import scheduler.GreedyScheduler;
import scheduler.Scheduler;
import scheduler.SchedulerFixture;
import scheduler.StarScheduler;

import static org.junit.jupiter.api.Assertions.*;

/** Integration check against PostgreSQL; every run uses an isolated schema. */
@EnabledIfEnvironmentVariable(named = "POSTGRES_TEST_URL", matches = ".+")
public class PostgresDatabaseTest {
    @Test
    public void initializesInventoryAndPreservesStockOnRestart() throws Exception {
        String schema = "inventory_test_" + UUID.randomUUID().toString().replace("-", "");
        try (Connection connection = connect(null);
             var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            connection.setSchema(schema);
            try {
                PostgresDatabase.applySetup(connection);
                Map<String, Integer> initialStock = Map.of("wort", 0, "sweet_wort", 0,
                        "hot_wort", 0, "clarified_wort", 0, "unfiltered_beer", 0, "finished_beer", 0);
                assertEquals(initialStock, inventory(connection));

                var service = new InventoryService(() -> connect(schema));
                for (String name : initialStock.keySet()) {
                    assertEquals(0, service.getValue(name));
                    assertEquals(2, service.increment(name, 2));
                    assertEquals(OptionalInt.empty(), service.decrement(name, 3));
                    assertEquals(2, service.getValue(name));
                    assertEquals(OptionalInt.of(0), service.decrement(name, 2));
                }
                assertThrows(IllegalArgumentException.class, () -> service.increment("green_beer", 1));
                assertThrows(IllegalArgumentException.class, () -> service.increment("wort", 0));
                assertThrows(IllegalArgumentException.class, () -> service.decrement("wort", -1));
                assertConcurrentWithdrawals(service);

                assertProductionInventory(new GreedyScheduler(1), service);
                assertProductionInventory(new StarScheduler(1), service);

                assertEquals(7, service.increment("hot_wort", 7));
                statement.executeUpdate("DELETE FROM Inventory WHERE name = 'unfiltered_beer'");
                PostgresDatabase.applySetup(connection);
                assertEquals(Map.of("wort", 0, "sweet_wort", 0, "hot_wort", 7,
                        "clarified_wort", 0, "unfiltered_beer", 0, "finished_beer", 2), inventory(connection));
                service.emptyBuffers(); // what a new run does
                assertEquals(Map.of("wort", 0, "sweet_wort", 0, "hot_wort", 0,
                        "clarified_wort", 0, "unfiltered_beer", 0, "finished_beer", 2), inventory(connection));

                assertEquals("23505", assertThrows(SQLException.class,
                        () -> statement.executeUpdate("INSERT INTO Inventory VALUES ('wort', 0)")).getSQLState());
                assertEquals("23514", assertThrows(SQLException.class,
                        () -> statement.executeUpdate("UPDATE Inventory SET value = -1 WHERE name = 'wort'")).getSQLState());
                assertEquals("23502", assertThrows(SQLException.class,
                        () -> statement.executeUpdate("UPDATE Inventory SET value = NULL WHERE name = 'wort'")).getSQLState());
            } finally {
                statement.execute("ROLLBACK");
                statement.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }

    private void assertProductionInventory(Scheduler scheduler, InventoryService service) throws SQLException {
        var plant = new SchedulerFixture(scheduler);
        plant.inventory(service);
        try (var producer = plant.producer) {
            service.increment("wort", 1);
            plant.schedule();
            assertTrue(producer.history().isEmpty(), "Mashing waits for room in the wort buffer");
            service.decrement("wort", 1);

            var resources = List.of("wort", "sweet_wort", "hot_wort", "clarified_wort",
                    "unfiltered_beer", "finished_beer");
            for (int step = 0; step < Plant.STEPS.length; step++) {
                String input = step == 0 ? null : resources.get(step - 1);
                String output = resources.get(step);
                int previousOutput = service.getValue(output);
                if (input != null) {
                    service.decrement(input, 1);
                    plant.schedule();
                    assertEquals(step, producer.history().size(), "Missing input blocks START");
                    service.increment(input, 1);
                }

                plant.schedule();
                assertEquals(step + 1, producer.history().size());
                Wire.Msg command = Wire.decode(producer.history().get(step).value());
                assertEquals(Plant.STEPS[step].name(), command.machineType());
                if (input != null)
                    assertEquals(1, service.getValue(input), "Stock is consumed on RUNNING");
                status(plant, command, "RUNNING");
                status(plant, command, "RUNNING");
                if (input != null)
                    assertEquals(0, service.getValue(input));
                assertEquals(previousOutput, service.getValue(output), "Stock is produced on completion");
                status(plant, command, "IDLE");
                status(plant, command, "IDLE");
                assertEquals(previousOutput + 1, service.getValue(output));
            }
            assertTrue(plant.allDone());
        }
    }

    private void status(SchedulerFixture plant, Wire.Msg command, String type) {
        plant.onStatus(Wire.decode(Wire.encodeStatus(type, command.machineType(), command.machineId(),
                command.batchId(), "", "")));
    }

    private Connection connect(String schema) throws SQLException {
        var properties = new Properties();
        properties.setProperty("user", BackendConfig.env("POSTGRES_TEST_USER", System.getProperty("user.name")));
        properties.setProperty("password", BackendConfig.env("POSTGRES_TEST_PASSWORD", ""));
        if (schema != null)
            properties.setProperty("currentSchema", schema);
        return DriverManager.getConnection(System.getenv("POSTGRES_TEST_URL"), properties);
    }

    private void assertConcurrentWithdrawals(InventoryService service) throws Exception {
        service.increment("unfiltered_beer", 1);
        var workers = Executors.newFixedThreadPool(2);
        try {
            var first = workers.submit(() -> service.decrement("unfiltered_beer", 1));
            var second = workers.submit(() -> service.decrement("unfiltered_beer", 1));
            assertEquals(1, List.of(first.get(10, TimeUnit.SECONDS),
                    second.get(10, TimeUnit.SECONDS)).stream().filter(OptionalInt::isPresent).count());
            assertEquals(0, service.getValue("unfiltered_beer"));
        } finally {
            workers.shutdownNow();
        }
    }

    private Map<String, Integer> inventory(Connection connection) throws SQLException {
        Map<String, Integer> result = new HashMap<>();
        try (var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT name, value FROM Inventory")) {
            while (rows.next()) result.put(rows.getString("name"), rows.getInt("value"));
        }
        return result;
    }
}
