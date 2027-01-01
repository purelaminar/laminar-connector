package io.laminarplatform.connector.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.SyncStatus;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.IsolatedConnector;

/** Source and destination are two databases on one server, whose log therefore has the sync's own writes too. */
@Tag("testcontainers")
@Testcontainers
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class MySQLLiveSyncTest {

    /** Small files, so that the sync crosses from one to the next. */
    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>(System.getProperty("mysql.image", "mysql:8.0"))
            .withUsername("root").withPassword("pw").withCommand("mysqld", "--max-binlog-size=1M");

    private static final List<String> TABLES = List.of("items", "Odd `Name", "pairs", "parts");
    private static final List<String> SCHEMA = List.of("""
            CREATE TABLE items (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, handle INT UNIQUE, n INT, t TINYINT UNSIGNED, s SMALLINT UNSIGNED,
                m MEDIUMINT UNSIGNED, i INT UNSIGNED, b BIGINT UNSIGNED, big MEDIUMTEXT, raw VARBINARY(20), bl BLOB, f FLOAT, d DOUBLE,
                dec1 DECIMAL(30,10), bits BIT(10), day DATE, dt DATETIME(6), dt3 DATETIME(3), ts TIMESTAMP(2) NULL, tm TIME(4), y YEAR,
                e ENUM('a','b','é'), st SET('x','y','z'), doc JSON, lat VARCHAR(20) CHARACTER SET latin1, ok BOOLEAN)""",
            "CREATE TABLE `Odd ``Name` (`The Key` VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PRIMARY KEY, v INT)",
            "CREATE TABLE pairs (a INT, b BINARY(4), v TEXT, PRIMARY KEY (b, a))",
            """
            CREATE TABLE parts (id INT AUTO_INCREMENT, v TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id)
                (PARTITION low VALUES LESS THAN (500), PARTITION high VALUES LESS THAN MAXVALUE)""");
    private static final CredentialResolver<MySQLCredentials> LOGIN = ref -> new MySQLCredentials("sync", "pw");
    private static final Executor THREADS = Executors.newCachedThreadPool();

    private final TargetRegistry targets = new TargetRegistry();
    private final AtomicReference<SyncStatus> status = new AtomicReference<>();
    private final AtomicReference<String> cursor = new AtomicReference<>();
    private LaminarConnector connector;

    @BeforeEach
    void setUp() throws SQLException {
        run("", "CREATE USER IF NOT EXISTS sync IDENTIFIED BY 'pw'", "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO sync",
                "GRANT SELECT, LOCK TABLES ON src.* TO sync", "GRANT ALL ON dst.* TO sync");
        for (String database : List.of("src", "dst")) {
            run("", "DROP DATABASE IF EXISTS " + database, "CREATE DATABASE " + database);
            run(database, SCHEMA.toArray(String[]::new));
            targets.register(Target.builder().targetId(database).connectorType("MYSQL").credentialRef("ref")
                    .connectionConfig(Map.of("host", MYSQL.getHost(), "port", String.valueOf(MYSQL.getMappedPort(3306)),
                            "database", database, "sslMode", "REQUIRED")).build());
        }
        connector = new MySQLConnector(targets, LOGIN, new ConnectorRegistry());
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        run("src", "SET SESSION cte_max_recursion_depth = 5000",
                "INSERT INTO items (handle, n, big) WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 2000) SELECT i, i, REPEAT('x', 300) FROM r",
                "INSERT INTO pairs WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 300) SELECT i, 'b', REPEAT('p', 300) FROM r",
                "INSERT INTO parts (v) WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 700) SELECT 'v' FROM r");
        LaminarConnector isolated = new IsolatedConnector(new IsolatedConnector.Code(MySQLConnector.class.getName(), null),
                targets, LOGIN, new IsolatedConnector.Limits("256m", false, Duration.ofMinutes(5), Duration.ofSeconds(20), List.of()));
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = List.of(writer(1, writing), writer(2, writing), writer(3, writing));
        Thread.sleep(300);
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        Thread.sleep(500);
        for (String table : TABLES) {
            succeeds(connector.execute(unit(WorkUnitType.COPY).tableName(table).build(), DispatchParams.builder().concurrency(4).build()));
        }
        // Like a copy that was interrupted and resumed: rows of two different times, and some skipped.
        run("dst", "DELETE FROM items WHERE id % 3 = 0");
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("items").build(), DispatchParams.builder().concurrency(4).build()));

        for (int i = 0; i < 4; i++) { // killed without notice each time, and started again from an older cursor
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(isolated, WorkUnitType.SYNC, cancelled), THREADS);
            Thread.sleep(1000);
            String older = cursor.get();
            Thread.sleep(1500);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
            cursor.set(older);
        }
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, cancelled), THREADS);
        for (int i = 0; i < 2; i++) {
            Thread.sleep(1500);
            try (Connection admin = open(""); Statement sql = admin.createStatement(); Statement kill = admin.createStatement();
                    var rs = sql.executeQuery("SELECT id FROM information_schema.PROCESSLIST WHERE user = 'sync'")) {
                while (rs.next()) {
                    try {
                        kill.execute("KILL " + rs.getLong(1));
                    } catch (SQLException gone) {
                        continue;
                    }
                }
            }
        }
        Thread.sleep(2500);
        assertThat(syncing).as("it reconnects").isNotDone();
        cancelled.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        assertThat(sync(connector, WorkUnitType.SYNC_CUTOVER).getFailureReason()).as("while writes go on").contains("Stop the writes");

        AtomicBoolean finished = new AtomicBoolean();
        status.set(null);
        syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, finished), THREADS);
        writing.set(false);
        for (CompletableFuture<Void> writer : writers) {
            writer.get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> status.get() != null && status.get().behindBytes() < 100_000);
        assertThat(syncing).isNotDone();
        // Now that it has caught up, a change has to fit exactly.
        run("src", "UPDATE items SET handle = handle + 10000 WHERE id % 5 = 0", "INSERT INTO items (handle) VALUES (999999)",
                "DELETE FROM items WHERE handle = 999999", "UPDATE items SET id = id + 1000000 WHERE id % 11 = 0", "ALTER TABLE items ADD INDEX later (n)");
        Thread.sleep(1500);
        assertThat(syncing).isNotDone();
        finished.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        run("src", "UPDATE items SET n = -1 WHERE id % 7 = 0");
        succeeds(sync(isolated, WorkUnitType.SYNC_CUTOVER));

        for (String table : TABLES) {
            WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName(table).checksum(true).build(), null);
            assertThat(compared.getFailureReason()).as(table).isNull();
            assertThat(compared.getItemsDiffering()).as(table).isZero();
            assertThat(compared.getSourceCount()).as(table).isPositive();
        }
        for (String table : List.of("items", "parts")) {
            for (String database : List.of("src", "dst")) {
                run(database, "INSERT INTO " + table + " () VALUES ()");
            }
            String last = "SELECT MAX(id) FROM " + table;
            assertThat(value("dst", last)).isEqualTo(value("src", last));
        }
        succeeds(sync(connector, WorkUnitType.SYNC_STOP));
    }

    /** Moves unique values between rows, writes every type of column, and changes keys. */
    private static CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            Random random = new Random(seed);
            try (Connection connection = open("src"); Statement sql = connection.createStatement()) {
                connection.setAutoCommit(false);
                for (int i = 0; writing.get(); i++) {
                    Thread.sleep(2); // so that the sync keeps up on a slow machine
                    int a = 1 + random.nextInt(2000);
                    int b = 1 + random.nextInt(2000);
                    try {
                        switch (random.nextInt(12)) {
                            case 0 -> sql.execute("UPDATE items SET big = CONCAT(REPEAT('z', 300), '\uD83D\uDE00'), t = 255, s = 65535, m = 16777215,"
                                    + " i = 4294967295, b = 18446744073709551615, raw = x'00ff00', bl = x'00', f = RAND(), d = RAND() * 1e30,"
                                    + " dec1 = -12345678901234567890.0123456789, bits = b'1000000001', day = '1000-01-31', dt = '9999-12-31 23:59:59.999999',"
                                    + " dt3 = NOW(3), ts = NOW(2), tm = '12:34:56.0789', y = 2155, e = 'é', st = 'x,z',"
                                    + " doc = '{\"a\": [1, 1.5, null, true, \"é\"], \"n\": 12345678901}', lat = 'é', ok = true WHERE id = " + a);
                            case 1 -> sql.execute("DELETE FROM items WHERE id = " + a);
                            case 2 -> sql.execute("INSERT IGNORE INTO items (handle, big) VALUES (" + (3000 + random.nextInt(2000)) + ", REPEAT('w', 300))");
                            case 3 -> sql.execute("UPDATE pairs SET a = a + 1000000 * " + seed + " + " + i + " WHERE a = " + a % 300);
                            case 4 -> sql.execute("REPLACE INTO pairs VALUES (" + a + ", '" + seed + "', REPEAT('q', 300))");
                            case 5 -> sql.execute("UPDATE IGNORE parts SET v = CONCAT(v, " + i + "), id = " + (a * 10 + seed) + " WHERE id = " + b);
                            case 6 -> sql.execute("INSERT INTO `Odd ``Name` VALUES ('" + (i % 2 == 0 ? "é" : "É") + a % 50 + "', " + i
                                    + ") ON DUPLICATE KEY UPDATE `The Key` = VALUES(`The Key`), v = VALUES(v)");
                            case 7 -> {
                                if (i % 50 == 0) {
                                    sql.execute("/* a comment */ TRUNCATE `Odd ``Name`");
                                }
                            }
                            default -> { // two rows swap their unique value
                                sql.execute("UPDATE items SET handle = NULL WHERE id = " + a);
                                sql.execute("UPDATE IGNORE items SET handle = " + a + " WHERE id = " + b);
                            }
                        }
                        if (random.nextInt(10) == 0) {
                            connection.rollback();
                        } else {
                            connection.commit();
                        }
                    } catch (SQLException e) { // a deadlock with another writer
                        connection.rollback();
                    }
                }
            } catch (SQLException | InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }, THREADS);
    }

    /** The forms that a copy cannot read either way, and keys that only look alike. */
    @Test
    void carriesValuesExactly() throws Exception {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        run("src", "SET SESSION sql_mode = 'NO_AUTO_VALUE_ON_ZERO'",
                "INSERT INTO items (id, t, tm, day, dt, ts, y, n, st, f) VALUES (0, 0, '-12:34:56.5', '0000-00-00', '0000-00-00 00:00:00', 0, 0, -2147483648, '', -1.5),"
                        + " (18446744073709551615, 200, '-838:59:59', '2024-00-10', '2024-02-29 00:00:00.000001', '2038-01-19 03:14:07.99', 1901, 1, 'x,y,z', 1e-30),"
                        + " (3, 127, '-00:00:00.0001', '9999-12-31', '0001-01-01 00:00:00', '1970-01-01 00:00:01', 2000, -1, NULL, NULL), (4, 128, '838:59:59', NULL, NULL, NULL, NULL, NULL, 'z', 3.4e38)",
                "INSERT INTO items (id, lat, big) VALUES (5, 'é', 'é'), (6, '', '')",
                "INSERT INTO pairs VALUES (1, x'01000000', 'gone'), (1, x'00000000', 'changed'), (2, 'ab', NULL)",
                "INSERT INTO `Odd ``Name` VALUES ('é', 1), ('x', 2)");
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, cancelled), THREADS);
        Awaitility.await().until(() -> "2".equals(value("dst", "SELECT COUNT(*) FROM `Odd ``Name`")));
        run("src", "DELETE FROM pairs WHERE b = x'01000000'", "UPDATE pairs SET v = 'new' WHERE b = x'00000000'",
                "UPDATE `Odd ``Name` SET `The Key` = 'É'  WHERE v = 1", "DELETE FROM `Odd ``Name` WHERE v = 2", "UPDATE items SET n = 7 WHERE id > 5");
        Awaitility.await().until(() -> syncing.isDone() || "1".equals(value("dst", "SELECT COUNT(*) FROM `Odd ``Name`")));
        cancelled.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        for (String rows : List.of("SELECT GROUP_CONCAT(CONCAT_WS('|', id, t, tm, day, dt, ts, y, n, st + 0, f, HEX(lat), big) ORDER BY id) FROM items",
                "SELECT GROUP_CONCAT(CONCAT_WS('|', a, HEX(b), v) ORDER BY b) FROM pairs",
                "SELECT GROUP_CONCAT(CONCAT_WS('|', HEX(`The Key`), v)) FROM `Odd ``Name`")) {
            assertThat(value("dst", rows)).isEqualTo(value("src", rows)).isNotNull();
        }
    }

    @Test
    void refusesWhatItCannotKeepInStep() throws SQLException {
        for (List<String> refused : List.of(
                List.of("dst", "INSERT INTO pairs VALUES (1, 'x', '')", "DELETE FROM pairs", "not empty"),
                List.of("dst", "CREATE TABLE child (id INT PRIMARY KEY, item BIGINT UNSIGNED, FOREIGN KEY (item) REFERENCES items (id))", "DROP TABLE child", "foreign keys"),
                List.of("dst", "CREATE TRIGGER tr BEFORE INSERT ON pairs FOR EACH ROW SET NEW.v = 'x'", "DROP TRIGGER tr", "triggers"),
                List.of("dst", "ALTER TABLE pairs MODIFY v VARCHAR(5)", "ALTER TABLE pairs MODIFY v TEXT", "not the same"),
                List.of("src", "ALTER TABLE pairs DROP PRIMARY KEY", "ALTER TABLE pairs ADD PRIMARY KEY (b, a)", "no primary key"),
                List.of("src", "CREATE TABLE parent (id INT PRIMARY KEY); ALTER TABLE pairs ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES parent (id) ON DELETE CASCADE",
                        "ALTER TABLE pairs DROP FOREIGN KEY fk; ALTER TABLE pairs DROP INDEX fk; DROP TABLE parent", "CASCADE"),
                List.of("src", "SET GLOBAL binlog_row_image = 'MINIMAL'", "SET GLOBAL binlog_row_image = 'FULL'", "binlog_row_image"))) {
            run(refused.get(0), refused.get(1).split(";"));
            assertThat(sync(connector, WorkUnitType.SYNC_START).getFailureReason()).contains(refused.get(3));
            run(refused.get(0), refused.get(2).split(";"));
        }
        for (String change : List.of("ALTER TABLE pairs ADD extra INT", "RENAME TABLE pairs TO other", "ALTER TABLE parts TRUNCATE PARTITION low",
                "DROP TABLE parts", "SET SESSION binlog_row_image = 'MINIMAL'; INSERT INTO parts (id) VALUES (1); UPDATE parts SET v = 'x'",
                "SET SESSION binlog_format = 'STATEMENT'; INSERT INTO parts (v) VALUES ('x')",
                "XA START 'x'; INSERT INTO parts (v) VALUES ('x'); XA END 'x'; XA PREPARE 'x'; XA ROLLBACK 'x'")) {
            setUp();
            succeeds(sync(connector, WorkUnitType.SYNC_START));
            run("src", change.split(";"));
            assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).as(change).containsAnyOf("start over", "no longer the same", "FULL");
        }
        setUp();
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        run("src", "INSERT INTO parts (id, v) VALUES (1, 'ours')");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        String current = cursor.get();
        run("", "FLUSH BINARY LOGS", "PURGE BINARY LOGS BEFORE NOW() + INTERVAL 1 DAY");
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).as("its log is gone").contains("start over");
        cursor.set("another" + current);
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).contains("another server");
        cursor.set(null);
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).contains("start over");
    }

    @Test
    void doesNotCutOverWhileATransactionIsStillWriting() throws SQLException {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        try (Connection late = open("src"); Statement sql = late.createStatement()) {
            late.setAutoCommit(false);
            sql.execute("INSERT INTO parts (v) VALUES ('late')");
            assertThat(sync(connector, WorkUnitType.SYNC_CUTOVER).getFailureReason()).contains("still writing to");
            late.commit();
        }
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        assertThat(value("dst", "SELECT v FROM parts")).isEqualTo("late");
    }

    private WorkUnitResult sync(LaminarConnector with, WorkUnitType type) {
        return sync(with, type, new AtomicBoolean());
    }

    private WorkUnitResult sync(LaminarConnector with, WorkUnitType type, AtomicBoolean cancelled) {
        RateController cancellable = new RateController() {
            @Override
            public int concurrency() {
                return 1;
            }

            @Override
            public int maxConcurrency() {
                return 1;
            }

            @Override
            public void onOp(OpSample sample) {
            }

            @Override
            public boolean cancelled() {
                return cancelled.get();
            }
        };
        return with.execute(unit(type).build(), DispatchParams.builder().concurrency(1).syncListener(status::set).resumeAfter(cursor.get())
                .cursorListener((reached, items) -> cursor.set(reached)).rateController(cancellable).build());
    }

    private static WorkUnit.WorkUnitBuilder unit(WorkUnitType type) {
        return WorkUnit.builder().operationId("op").tableNames(TABLES).type(type).sourceConnectionRef("src").destConnectionRef("dst");
    }

    private static void succeeds(WorkUnitResult result) {
        assertThat(result.getFailureReason()).isNull();
    }

    private static Connection open(String database) throws SQLException {
        return DriverManager.getConnection("jdbc:mysql://" + MYSQL.getHost() + ":" + MYSQL.getMappedPort(3306) + "/" + database
                + "?useSSL=false&allowPublicKeyRetrieval=true", "root", "pw");
    }

    private static void run(String database, String... statements) throws SQLException {
        try (Connection connection = open(database); Statement sql = connection.createStatement()) {
            for (String statement : statements) {
                sql.execute(statement);
            }
        }
    }

    private static String value(String database, String query) throws SQLException {
        try (Connection connection = open(database); Statement sql = connection.createStatement(); var rs = sql.executeQuery(query)) {
            rs.next();
            return rs.getString(1);
        }
    }
}
