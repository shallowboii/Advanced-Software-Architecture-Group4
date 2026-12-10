package infra;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;

public final class PostgresDatabase {
    private static final int CONNECT_ATTEMPTS = 30;

    private PostgresDatabase() {
    }

    public static void initialize() {
        try (Connection connection = connect()) {
            applySetup(connection);
        } catch (SQLException | IOException ex) {
            String detail = ex instanceof SQLException sql
                    ? " (SQLSTATE " + sql.getSQLState() + ")"
                    : ": " + ex.getMessage();
            throw new IllegalStateException("PostgreSQL setup failed" + detail, ex);
        }
    }

    private static Connection connect() throws SQLException {
        for (int attempt = 1;; attempt++) {
            try {
                return BackendConfig.postgres();
            } catch (SQLException ex) {
                String state = ex.getSQLState();
                boolean transientFailure = state != null
                        && (state.startsWith("08") || "57P03".equals(state));
                if (!transientFailure || attempt >= CONNECT_ATTEMPTS)
                    throw ex;
                System.err.printf("Waiting for PostgreSQL (attempt %d/%d)%n", attempt, CONNECT_ATTEMPTS);
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("PostgreSQL startup interrupted", interrupted);
                }
            }
        }
    }

    static void applySetup(Connection connection) throws IOException, SQLException {
        try (var resource = PostgresDatabase.class.getResourceAsStream("/db/setup.sql")) {
            if (resource == null)
                throw new IOException("Missing classpath resource db/setup.sql");
            String sql = new String(resource.readAllBytes(), StandardCharsets.UTF_8);
            try (var statement = connection.createStatement()) {
                statement.setQueryTimeout(30);
                statement.execute(sql);
            }
        }
    }
}
