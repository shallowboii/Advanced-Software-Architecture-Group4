package infra;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;

/** Reads and adjusts the batch counts seeded by db/setup.sql. Not final: tests keep stock in memory. */
public class InventoryService {
    private static final Set<String> RESOURCES = Set.of(
            "wort", "sweet_wort", "hot_wort", "clarified_wort", "unfiltered_beer", "finished_beer");

    @FunctionalInterface
    public interface ConnectionFactory {
        Connection open() throws SQLException;
    }

    private final ConnectionFactory connections;

    public InventoryService() {
        this(BackendConfig::postgres);
    }

    /** Tests: another database, or none (stock in memory). */
    public InventoryService(ConnectionFactory connections) {
        this.connections = connections;
    }

    /** Returns the current number of batches of the named resource. */
    public int getValue(String name) throws SQLException {
        requireResource(name);
        try (var connection = connections.open();
             var statement = connection.prepareStatement("SELECT value FROM Inventory WHERE name = ?")) {
            statement.setString(1, name);
            return readValue(statement).orElseThrow(() -> missingEntry(name));
        }
    }

    /** Every resource and its number of batches, by name. */
    public Map<String, Integer> all() throws SQLException {
        try (var connection = connections.open();
             var statement = connection.prepareStatement("SELECT name, value FROM Inventory ORDER BY name");
             var result = statement.executeQuery()) {
            Map<String, Integer> values = new LinkedHashMap<>();
            while (result.next())
                values.put(result.getString(1), result.getInt(2));
            return values;
        }
    }

    /** Adds a positive number of batches and returns the new count. */
    public int increment(String name, int amount) throws SQLException {
        requirePositive(amount);
        return adjust(name, amount, 0).orElseThrow(() -> missingEntry(name));
    }

    /**
     * Removes a positive number of batches and returns the remaining count.
     * Returns empty if stock is insufficient or the row is missing.
     */
    public OptionalInt decrement(String name, int amount) throws SQLException {
        requirePositive(amount);
        return adjust(name, -amount, amount);
    }

    /** Empties the buffers between the steps for a new run; finished_beer keeps counting. */
    public void emptyBuffers() throws SQLException {
        try (var connection = connections.open();
             var statement = connection.prepareStatement(
                     "UPDATE Inventory SET value = 0 WHERE name <> 'finished_beer'")) {
            statement.executeUpdate();
        }
    }

    private OptionalInt adjust(String name, int change, int minimumStock) throws SQLException {
        requireResource(name);
        // Check and change stock in one statement so concurrent withdrawals cannot overdraw.
        try (var connection = connections.open();
             var statement = connection.prepareStatement("""
                     UPDATE Inventory
                     SET value = value + ?
                     WHERE name = ? AND value >= ?
                     RETURNING value
                     """)) {
            statement.setInt(1, change);
            statement.setString(2, name);
            statement.setInt(3, minimumStock);
            return readValue(statement);
        }
    }

    private static OptionalInt readValue(PreparedStatement statement) throws SQLException {
        try (var result = statement.executeQuery()) {
            return result.next() ? OptionalInt.of(result.getInt(1)) : OptionalInt.empty();
        }
    }

    private static void requireResource(String name) {
        if (name == null || !RESOURCES.contains(name))
            throw new IllegalArgumentException("Unknown inventory resource: " + name);
    }

    private static void requirePositive(int amount) {
        if (amount <= 0)
            throw new IllegalArgumentException("Inventory amount must be positive");
    }

    private static IllegalStateException missingEntry(String name) {
        return new IllegalStateException("Inventory row is missing: " + name);
    }
}
