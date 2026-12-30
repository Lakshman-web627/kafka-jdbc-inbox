package io.github.jdbcinbox;

import javax.sql.DataSource;
import java.lang.reflect.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

public final class TransactionalInboxTest {
    private static byte[] body(String value) { return value.getBytes(StandardCharsets.UTF_8); }

    public static void main(String[] args) throws Exception {
        freshAndDuplicate();
        mismatchedPayload();
        rollbackOnHandlerFailure();
        rollbackOnRuntimeFailure();
        commitFailure();
        vanishedReceipt();
        keysValidatedBeforeDatabase();
        rejectsExistingTransaction();
        System.out.println("PASS: 8 offline transaction-contract tests");
    }

    private static void freshAndDuplicate() throws Exception {
        Fake db = new Fake();
        TransactionalInbox inbox = new TransactionalInbox(db.source());
        AtomicInteger calls = new AtomicInteger();
        var outcome = inbox.process("inventory", "evt-1", body("item"), c -> {
            assert db.connection == c;
            assert db.log.equals(List.of("connect","isolation","begin","insert"));
            calls.incrementAndGet();
        });
        assert outcome == TransactionalInbox.Result.APPLIED;
        assert db.log.equals(List.of("connect","isolation","begin","insert","commit","close"));
        db.log.clear();
        db.existing = TransactionalInbox.sha256(body("item"));
        outcome = inbox.process("inventory", "evt-1", body("item"), c -> calls.incrementAndGet());
        assert outcome == TransactionalInbox.Result.ALREADY_APPLIED;
        assert calls.get() == 1;
        assert db.log.equals(List.of("connect","isolation","begin","insert","select","commit","close"));
    }

    private static void mismatchedPayload() throws Exception {
        Fake db = new Fake();
        db.existing = TransactionalInbox.sha256(body("old"));
        try {
            new TransactionalInbox(db.source()).process("s","id",body("new"),c -> { throw new AssertionError(); });
            throw new AssertionError("Expected conflict");
        } catch (TransactionalInbox.PayloadConflictException expected) {
            assert db.log.equals(List.of("connect","isolation","begin","insert","select","rollback","close"));
        }
    }

    private static void rollbackOnHandlerFailure() throws Exception {
        Fake db = new Fake();
        SQLException failure = new SQLException("handler failure");
        try {
            new TransactionalInbox(db.source()).process("s","id",body("new"),c -> { throw failure; });
            throw new AssertionError("Expected failure");
        } catch (SQLException expected) {
            assert expected == failure;
            assert db.log.equals(List.of("connect","isolation","begin","insert","rollback","close"));
        }
    }

    private static void rollbackOnRuntimeFailure() throws Exception {
        Fake db = new Fake();
        try {
            new TransactionalInbox(db.source()).process("s","id",body("new"),c -> { throw new IllegalStateException("bad"); });
            throw new AssertionError("Expected runtime failure");
        } catch (IllegalStateException expected) {
            assert db.log.contains("rollback") && !db.log.contains("commit");
        }
    }

    private static void commitFailure() throws Exception {
        Fake db = new Fake();
        db.failCommit = true;
        try {
            new TransactionalInbox(db.source()).process("s","id",body("new"),c -> {});
            throw new AssertionError("Expected commit error, not an acknowledged outcome");
        } catch (SQLException expected) {
            assert db.log.equals(List.of("connect","isolation","begin","insert","commit","rollback","close"));
        }
    }

    private static void vanishedReceipt() throws Exception {
        Fake db = new Fake();
        db.forceConflict = true;
        try {
            new TransactionalInbox(db.source()).process("s","id",body("new"),c -> { throw new AssertionError(); });
            throw new AssertionError("Expected retryable failure");
        } catch (SQLException expected) {
            assert db.log.contains("rollback") && !db.log.contains("commit");
        }
    }

    private static void keysValidatedBeforeDatabase() throws Exception {
        Fake db = new Fake();
        try {
            new TransactionalInbox(db.source()).process(" ","id",body("new"),c -> {});
            throw new AssertionError("Expected validation error");
        } catch (IllegalArgumentException expected) {
            assert db.log.isEmpty();
        }
    }

    private static void rejectsExistingTransaction() throws Exception {
        Fake db = new Fake();
        db.autoCommit = false;
        try {
            new TransactionalInbox(db.source()).process("s","id",body("new"),c -> {});
            throw new AssertionError("Expected DataSource error");
        } catch (SQLException expected) {
            assert db.log.equals(List.of("connect","close"));
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler);
    }

    // Strict, deterministic JDBC protocol double; NOT a PostgreSQL emulator.
    private static final class Fake {
        final List<String> log = new ArrayList<>();
        Connection connection;
        byte[] existing;
        boolean failCommit, forceConflict;
        boolean autoCommit = true;

        DataSource source() {
            return proxy(DataSource.class, (p,m,a) -> {
                if (!m.getName().equals("getConnection")) throw new UnsupportedOperationException(m.getName());
                log.add("connect");
                connection = proxy(Connection.class, (c,method,args) -> switch (method.getName()) {
                    case "getAutoCommit" -> autoCommit;
                    case "setTransactionIsolation" -> {
                        assert (Integer)args[0] == Connection.TRANSACTION_READ_COMMITTED;
                        log.add("isolation"); yield null;
                    }
                    case "setAutoCommit" -> {
                        assert !(Boolean)args[0];
                        log.add("begin"); yield null;
                    }
                    case "prepareStatement" -> statement((String)args[0]);
                    case "commit" -> {
                        log.add("commit");
                        if (failCommit) throw new SQLException("commit failed");
                        yield null;
                    }
                    case "rollback" -> { log.add("rollback"); yield null; }
                    case "close" -> { log.add("close"); yield null; }
                    default -> throw new UnsupportedOperationException(method.getName());
                });
                return connection;
            });
        }

        PreparedStatement statement(String sql) {
            Map<Integer,Object> bound = new HashMap<>();
            return proxy(PreparedStatement.class, (p,m,a) -> switch (m.getName()) {
                case "setString", "setBytes" -> { bound.put((Integer)a[0],a[1]); yield null; }
                case "executeUpdate" -> {
                    assert sql.contains("ON CONFLICT");
                    assert bound.size() == 3 && ((byte[])bound.get(3)).length == 32;
                    log.add("insert"); yield existing == null && !forceConflict ? 1 : 0;
                }
                case "executeQuery" -> {
                    assert sql.contains("SELECT") && bound.size() == 2;
                    log.add("select");
                    yield proxy(ResultSet.class, (r,rm,ra) -> switch(rm.getName()) {
                        case "next" -> existing != null;
                        case "getBytes" -> existing;
                        case "close" -> null;
                        default -> throw new UnsupportedOperationException(rm.getName());
                    });
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException(m.getName());
            });
        }
    }
}
