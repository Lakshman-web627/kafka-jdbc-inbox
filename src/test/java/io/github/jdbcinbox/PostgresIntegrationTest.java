package io.github.jdbcinbox;

import javax.sql.DataSource;
import java.lang.reflect.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.*;
import java.util.UUID;
import java.util.concurrent.*;

public final class PostgresIntegrationTest {
    public static void main(String[] args) throws Exception {
        String url = required("PG_TEST_URL");
        String user = required("PG_TEST_USER");
        String password = required("PG_TEST_PASSWORD");
        String schema = "inbox_it_" + UUID.randomUUID().toString().replace("-", "");
        try (Connection admin = DriverManager.getConnection(url,user,password);
             Statement sql = admin.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            try {
                DataSource source = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                    new Class<?>[]{DataSource.class}, (p,m,a) -> {
                    if (!m.getName().equals("getConnection")) throw new UnsupportedOperationException(m.getName());
                    Connection c = DriverManager.getConnection(url,user,password);
                    try {
                        c.setSchema(schema);
                        return c;
                    } catch (SQLException e) { c.close(); throw e; }
                });
                try (Connection c = source.getConnection(); Statement s = c.createStatement()) {
                    s.execute(Files.readString(Path.of("schema/V001__jdbc_inbox.sql")));
                    s.execute("CREATE TABLE effects (id varchar(255) PRIMARY KEY)");
                }
                TransactionalInbox inbox = new TransactionalInbox(source);
                byte[] payload = "abc".getBytes(StandardCharsets.UTF_8);
                assert inbox.process("test","once",payload,c -> effect(c,"once")) == TransactionalInbox.Result.APPLIED;
                assert inbox.process("test","once",payload,c -> effect(c,"once")) == TransactionalInbox.Result.ALREADY_APPLIED;
                try {
                    inbox.process("test","once",new byte[]{1},c -> effect(c,"once"));
                    throw new AssertionError("Expected payload conflict");
                } catch (TransactionalInbox.PayloadConflictException expected) { }
                try {
                    inbox.process("test","retry",payload,c -> { effect(c,"retry"); throw new SQLException("force rollback"); });
                    throw new AssertionError("Expected rollback");
                } catch (SQLException expected) { }
                assert inbox.process("test","retry",payload,c -> effect(c,"retry")) == TransactionalInbox.Result.APPLIED;
                CountDownLatch start = new CountDownLatch(1);
                try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
                    Callable<TransactionalInbox.Result> concurrent = () -> {
                        start.await();
                        return inbox.process("test","race",payload,c -> effect(c,"race"));
                    };
                    Future<TransactionalInbox.Result> one = pool.submit(concurrent);
                    Future<TransactionalInbox.Result> two = pool.submit(concurrent);
                    start.countDown();
                    assert one.get(20,TimeUnit.SECONDS) != two.get(20,TimeUnit.SECONDS);
                }
                try (Connection c = source.getConnection(); Statement s = c.createStatement();
                     ResultSet r = s.executeQuery("SELECT count(*) FROM effects")) {
                    assert r.next() && r.getInt(1) == 3;
                }
                System.out.println("PASS: PostgreSQL duplicate/conflict/rollback/concurrent delivery integration");
            } finally { sql.execute("DROP SCHEMA " + schema + " CASCADE"); }
        }
    }

    private static void effect(Connection c, String id) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("INSERT INTO effects(id) VALUES (?)")) {
            s.setString(1,id); s.executeUpdate();
        }
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Set " + name);
        return value;
    }
}
