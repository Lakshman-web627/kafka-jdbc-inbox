package io.github.jdbcinbox;

import javax.sql.DataSource;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.*;
import java.util.Objects;

/**
 * PostgreSQL transactional inbox. A stable event identity is required.
 * The handler must only perform database work on the provided connection;
 * never commit, roll back, close the connection or perform external effects.
 */
public final class TransactionalInbox {
    public enum Result { APPLIED, ALREADY_APPLIED }

    @FunctionalInterface
    public interface SqlHandler {
        void apply(Connection connection) throws SQLException;
    }

    public static final class PayloadConflictException extends SQLException {
        public PayloadConflictException() {
            super("Event identity already exists with different payload", "22000");
        }
    }

    private static final String INSERT = """
        INSERT INTO jdbc_inbox_event (consumer_scope, event_id, payload_sha256)
        VALUES (?, ?, ?) ON CONFLICT (consumer_scope, event_id) DO NOTHING
        """;
    private static final String SELECT = """
        SELECT payload_sha256 FROM jdbc_inbox_event
        WHERE consumer_scope = ? AND event_id = ?
        """;

    private final DataSource dataSource;

    public TransactionalInbox(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /**
     * Returns only after commit. Caller may then acknowledge the Kafka record.
     * On any exception, do not acknowledge; retry or explicitly route to a
     * durable failure process depending on the error.
     */
    public Result process(String scope, String eventId, byte[] payload, SqlHandler handler)
            throws SQLException {
        requireKey(scope, "scope");
        requireKey(eventId, "eventId");
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(handler, "handler");
        byte[] digest = sha256(payload);
        try (Connection connection = dataSource.getConnection()) {
            if (!connection.getAutoCommit()) {
                throw new SQLException("DataSource must provide a fresh auto-commit connection");
            }
            // Separate statements under READ COMMITTED are important: after a
            // conflicting INSERT has waited for the winner, SELECT gets a new snapshot.
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                Result result;
                if (insert(connection, scope, eventId, digest)) {
                    handler.apply(connection);
                    result = Result.APPLIED;
                } else {
                    byte[] previous = readDigest(connection, scope, eventId);
                    if (!MessageDigest.isEqual(digest, previous)) {
                        throw new PayloadConflictException();
                    }
                    result = Result.ALREADY_APPLIED;
                }
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    connection.rollback();
                } catch (SQLException | RuntimeException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
            // Closing the connection returns it to the pool; the pool must
            // restore connection session state. No setAutoCommit(true) here:
            // after a failed rollback it could inadvertently commit work.
        }
    }

    private static boolean insert(Connection connection, String scope, String eventId,
                                  byte[] digest) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT)) {
            statement.setString(1, scope);
            statement.setString(2, eventId);
            statement.setBytes(3, digest);
            int count = statement.executeUpdate();
            if (count == 1) return true;
            if (count == 0) return false;
            throw new SQLException("Unexpected inbox insert count: " + count);
        }
    }

    private static byte[] readDigest(Connection connection, String scope, String eventId)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(SELECT)) {
            statement.setString(1, scope);
            statement.setString(2, eventId);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new SQLException("Conflicting inbox row disappeared; retry");
                }
                byte[] digest = rows.getBytes(1);
                if (digest == null || digest.length != 32) {
                    throw new SQLException("Invalid stored payload digest");
                }
                return digest;
            }
        }
    }

    static byte[] sha256(byte[] payload) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(payload);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private static void requireKey(String key, String label) {
        if (key == null || key.isBlank() || key.length() > 255 || key.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(label + " must be nonblank, <=255 characters, no NUL");
        }
    }
}
