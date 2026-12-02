import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Integration check against PostgreSQL; every run uses an isolated schema. */
@EnabledIfEnvironmentVariable(named = "POSTGRES_TEST_URL", matches = ".+")
public class PostgresDatabaseTest {
    @Test
    public void initializesInventoryAndPreservesStockOnRestart() throws Exception {
        String schema = "inventory_test_" + UUID.randomUUID().toString().replace("-", "");
        try (Connection connection = DriverManager.getConnection(System.getenv("POSTGRES_TEST_URL"),
                BackendConfig.env("POSTGRES_TEST_USER", System.getProperty("user.name")),
                BackendConfig.env("POSTGRES_TEST_PASSWORD", ""));
             var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            connection.setSchema(schema);
            try {
                PostgresDatabase.applySetup(connection);
                assertEquals(Map.of("wort", 0, "sweet_wort", 0, "hot_wort", 0,
                        "clarified_wort", 0, "green_beer", 0, "beer", 0), inventory(connection));

                statement.executeUpdate("UPDATE Inventory SET value = 7 WHERE name = 'hot_wort'");
                statement.executeUpdate("DELETE FROM Inventory WHERE name = 'beer'");
                PostgresDatabase.applySetup(connection);
                assertEquals(Map.of("wort", 0, "sweet_wort", 0, "hot_wort", 7,
                        "clarified_wort", 0, "green_beer", 0, "beer", 0), inventory(connection));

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

    private Map<String, Integer> inventory(Connection connection) throws SQLException {
        Map<String, Integer> result = new HashMap<>();
        try (var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT name, value FROM Inventory")) {
            while (rows.next()) result.put(rows.getString("name"), rows.getInt("value"));
        }
        return result;
    }
}
