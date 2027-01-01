package io.laminarplatform.connector.postgresql;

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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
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

/** Source and destination are two databases on one server. */
@Tag("testcontainers")
@Testcontainers
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class PostgreSQLLiveSyncTest {

    @Container
    static final GenericContainer<?> POSTGRES = new GenericContainer<>("postgres:16-alpine")
            .withEnv("POSTGRES_PASSWORD", "pw").withExposedPorts(5432).withCommand("postgres", "-c", "wal_level=logical")
            .waitingFor(Wait.forLogMessage(".*ready to accept connections.*\\n", 2));

    private static final List<String> TABLES = List.of("items", "Odd_Name\"s", "pairs", "parts");
    private static final String SCHEMA = """
            CREATE TABLE items (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, handle INT UNIQUE, n INT, big TEXT, big2 TEXT,
                raw BYTEA, d FLOAT8, ts TIMESTAMPTZ, span INTERVAL, doc JSONB, tags TEXT[], ok BOOLEAN);
            ALTER TABLE items ALTER big SET STORAGE EXTERNAL, ALTER big2 SET STORAGE EXTERNAL;
            CREATE TABLE "Odd_Name""s" ("The Key" TEXT PRIMARY KEY);
            CREATE TABLE pairs (a INT, b TEXT, v TEXT, PRIMARY KEY (b, a));
            ALTER TABLE pairs REPLICA IDENTITY FULL;
            CREATE SEQUENCE shared;
            CREATE TABLE parts (id INT DEFAULT nextval('shared'), v TEXT, PRIMARY KEY (id)) PARTITION BY RANGE (id);
            CREATE TABLE parts_low PARTITION OF parts FOR VALUES FROM (0) TO (500);
            CREATE TABLE parts_high PARTITION OF parts FOR VALUES FROM (500) TO (1000000);
            """;
    private static final CredentialResolver<PostgreSQLCredentials> LOGIN = ref -> new PostgreSQLCredentials("sync", "pw");

    /** Not the common pool: on 4 cores the three writers take all of it, and no sync would start. */
    private static final Executor THREADS = Executors.newCachedThreadPool();

    private final TargetRegistry targets = new TargetRegistry();
    private final AtomicReference<SyncStatus> status = new AtomicReference<>();
    private LaminarConnector connector;

    @BeforeEach
    void setUp() throws SQLException {
        try (Connection admin = open("postgres"); Statement sql = admin.createStatement()) {
            sql.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots");
            sql.execute("DO $$ BEGIN CREATE ROLE sync LOGIN REPLICATION PASSWORD 'pw'; EXCEPTION WHEN duplicate_object THEN END $$");
            for (String database : List.of("src", "dst")) {
                sql.execute("DROP DATABASE IF EXISTS " + database + " WITH (FORCE)");
                sql.execute("CREATE DATABASE " + database + " OWNER sync");
                targets.register(Target.builder().targetId(database).connectorType("POSTGRESQL").credentialRef("ref")
                        .connectionConfig(Map.of("host", POSTGRES.getHost(), "port", String.valueOf(POSTGRES.getMappedPort(5432)),
                                "database", database, "sslMode", "prefer")).build());
                run(database, SCHEMA);
            }
        }
        connector = new PostgreSQLConnector(targets, LOGIN, new ConnectorRegistry());
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        run("src", "INSERT INTO items (handle, n, big, big2) SELECT i, i, repeat('x', 3000) || i, repeat('y', 3000) || i"
                + " FROM generate_series(1, 2000) i; INSERT INTO pairs SELECT i, 'b', repeat('p', 3000) FROM generate_series(1, 300) i;"
                + " INSERT INTO parts (v) SELECT 'v' FROM generate_series(1, 700)");
        LaminarConnector isolated = new IsolatedConnector(new IsolatedConnector.Code(PostgreSQLConnector.class.getName(), null),
                targets, LOGIN, new IsolatedConnector.Limits("256m", false, Duration.ofMinutes(5), Duration.ofSeconds(20), List.of()));
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = List.of(writer(1, writing), writer(2, writing), writer(3, writing));
        Thread.sleep(500);
        for (String table : TABLES) {
            succeeds(connector.execute(unit(WorkUnitType.COPY).tableName(table).build(), params(new AtomicBoolean())));
        }
        // Like a copy that was interrupted and resumed: rows of two different times, and some skipped.
        run("dst", "DELETE FROM items WHERE id % 3 = 0");
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("items").build(), params(new AtomicBoolean())));

        for (int i = 0; i < 4; i++) { // killed without notice each time
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(
                    () -> isolated.execute(unit(WorkUnitType.SYNC).build(), params(cancelled)), THREADS);
            Thread.sleep(2500);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        }
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, cancelled), THREADS);
        Thread.sleep(1500);
        run("postgres", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND (application_name"
                + " <> 'writer' AND datname IN ('src', 'dst'))");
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
        finished.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        run("src", "UPDATE items SET n = -1 WHERE id % 7 = 0");
        succeeds(sync(isolated, WorkUnitType.SYNC_CUTOVER));

        for (String table : TABLES) {
            WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName(table).checksum(true).build(), null);
            assertThat(compared.getItemsDiffering()).as(table).isZero();
            assertThat(compared.getSourceCount()).as(table).isPositive();
        }
        for (String next : List.of("SELECT nextval(pg_get_serial_sequence('items', 'id'))", "SELECT nextval('shared')")) {
            assertThat(value("dst", next)).isEqualTo(value("src", next));
        }
        succeeds(sync(connector, WorkUnitType.SYNC_STOP));
        succeeds(sync(connector, WorkUnitType.SYNC_STOP));
        assertThat(value("src", "SELECT (SELECT count(*) FROM pg_replication_slots) + (SELECT count(*) FROM pg_publication)")).isEqualTo("0");
    }

    /** Moves unique values between rows, changes rows with and without their large columns, and changes keys. */
    private static CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            Random random = new Random(seed);
            try (Connection connection = open("src"); Statement sql = connection.createStatement()) {
                sql.execute("SET application_name = 'writer'");
                connection.setAutoCommit(false);
                for (int i = 0; writing.get(); i++) {
                    Thread.sleep(2); // so that the sync keeps up on a slow machine
                    int a = 1 + random.nextInt(2000);
                    int b = 1 + random.nextInt(2000);
                    try {
                        switch (random.nextInt(12)) {
                            case 0 -> sql.execute("UPDATE items SET big = repeat('z', 3000) || " + i + ", raw = '\\x00ff', d = random(),"
                                    + " ts = now(), span = '-1 day 2:03', doc = '{\"a\": [1]}', tags = '{x,NULL,\"a b\"}', ok = true WHERE id = " + a);
                            case 1 -> sql.execute("DELETE FROM items WHERE id = " + a);
                            case 2 -> sql.execute("INSERT INTO items (handle, big) VALUES (" + (3000 + random.nextInt(2000)) + ", repeat('w', 3000)) ON CONFLICT DO NOTHING");
                            case 3 -> sql.execute("UPDATE pairs SET a = a + 1000000 * " + seed + " + " + i + " WHERE a = " + a % 300);
                            case 4 -> sql.execute("INSERT INTO pairs VALUES (" + a + ", '" + seed + "', repeat('q', 3000)) ON CONFLICT (b, a) DO UPDATE SET v = 'short'");
                            case 5 -> sql.execute("UPDATE parts SET v = v || " + i + ", id = " + (a * 10 + seed) + " WHERE id = " + b);
                            case 6 -> sql.execute("INSERT INTO \"Odd_Name\"\"s\" VALUES ('é" + a + "') ON CONFLICT DO NOTHING");
                            case 7 -> {
                                if (i % 50 == 0) {
                                    sql.execute("TRUNCATE \"Odd_Name\"\"s\"");
                                }
                            }
                            default -> { // two rows swap their unique value
                                sql.execute("UPDATE items SET handle = NULL WHERE id = " + a);
                                sql.execute("UPDATE items SET handle = " + a + " WHERE id = " + b
                                        + " AND NOT EXISTS (SELECT 1 FROM items WHERE handle = " + a + ")");
                            }
                        }
                        if (random.nextInt(10) == 0) {
                            connection.rollback();
                        } else {
                            connection.commit();
                        }
                    } catch (SQLException e) { // a conflict or deadlock with another writer
                        connection.rollback();
                    }
                }
            } catch (SQLException | InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }, THREADS);
    }

    /** The driver cannot quote a row with bytes in its error, and then hides that it was only a conflict. */
    @Test
    void rowsWithBytesCanExchangeAUniqueValue() throws SQLException {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        run("src", "INSERT INTO items (handle, raw) SELECT i, '\\x00ff' FROM generate_series(1, 40) i;"
                + " UPDATE items SET handle = NULL WHERE id <= 20");
        run("src", "UPDATE items SET handle = id - 20 WHERE id > 20");
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("items").build(), params(new AtomicBoolean())));
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName("items").checksum(true).build(), null);
        assertThat(compared.getItemsDiffering()).isZero();
        assertThat(compared.getSourceCount()).isEqualTo(40);
    }

    @Test
    void refusesWhatItCannotKeepInStep() throws SQLException {
        for (List<String> refused : List.of(
                List.of("dst", "INSERT INTO pairs VALUES (1, 'x')", "DELETE FROM pairs", "not empty"),
                List.of("dst", "ALTER TABLE pairs ADD FOREIGN KEY (a) REFERENCES parts", "ALTER TABLE pairs DROP CONSTRAINT pairs_a_fkey", "foreign keys"),
                List.of("dst", "ALTER TABLE pairs ALTER v TYPE VARCHAR(5)", "ALTER TABLE pairs ALTER v TYPE TEXT", "not the same"),
                List.of("dst", "ALTER TABLE parts ALTER id DROP DEFAULT", "ALTER TABLE parts ALTER id SET DEFAULT nextval('shared')", "sequence"),
                List.of("src", "ALTER TABLE pairs DROP CONSTRAINT pairs_pkey", "ALTER TABLE pairs ADD PRIMARY KEY (b, a)", "no primary key"),
                List.of("src", "ALTER TABLE parts_low REPLICA IDENTITY NOTHING", "ALTER TABLE parts_low REPLICA IDENTITY DEFAULT", "REPLICA IDENTITY"))) {
            run(refused.get(0), refused.get(1));
            assertThat(sync(connector, WorkUnitType.SYNC_START).getFailureReason()).contains(refused.get(3));
            run(refused.get(0), refused.get(2));
        }
        assertThat(value("src", "SELECT count(*) FROM pg_publication")).isEqualTo("0");
        succeeds(sync(connector, WorkUnitType.SYNC_START));

        run("src", "ALTER TABLE items ADD extra INT; INSERT INTO items (extra) VALUES (1)");
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).contains("not the same").contains("extra");
        succeeds(sync(connector, WorkUnitType.SYNC_STOP));
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).contains("start over");
    }

    @Test
    void doesNotCutOverWhileATransactionIsStillWriting() throws SQLException {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        try (Connection late = open("src"); Statement sql = late.createStatement()) {
            late.setAutoCommit(false);
            sql.execute("INSERT INTO parts (v) VALUES ('late')");
            assertThat(sync(connector, WorkUnitType.SYNC_CUTOVER).getFailureReason()).contains("still writing to parts");
            late.commit();
        }
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        assertThat(value("dst", "SELECT v FROM parts")).isEqualTo("late");
    }

    private WorkUnitResult sync(LaminarConnector with, WorkUnitType type) {
        return sync(with, type, new AtomicBoolean());
    }

    private WorkUnitResult sync(LaminarConnector with, WorkUnitType type, AtomicBoolean cancelled) {
        return with.execute(unit(type).build(), params(cancelled));
    }

    private static WorkUnit.WorkUnitBuilder unit(WorkUnitType type) {
        return WorkUnit.builder().operationId("3f0c-OP").tableNames(TABLES).type(type).sourceConnectionRef("src").destConnectionRef("dst");
    }

    private DispatchParams params(AtomicBoolean cancelled) {
        RateController fixed = RateController.fixed(4);
        return DispatchParams.builder().concurrency(4).syncListener(status::set).rateController(new RateController() {
            @Override
            public int concurrency() {
                return fixed.concurrency();
            }

            @Override
            public int maxConcurrency() {
                return fixed.maxConcurrency();
            }

            @Override
            public void onOp(OpSample sample) {
            }

            @Override
            public boolean cancelled() {
                return cancelled.get();
            }
        }).build();
    }

    private static void succeeds(WorkUnitResult result) {
        assertThat(result.getFailureReason()).isNull();
    }

    private static Connection open(String database) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/"
                + database, "postgres".equals(database) ? "postgres" : "sync", "pw");
    }

    private static void run(String database, String statements) throws SQLException {
        try (Connection connection = open(database); Statement sql = connection.createStatement()) {
            sql.execute(statements);
        }
    }

    private static String value(String database, String query) throws SQLException {
        try (Connection connection = open(database); Statement sql = connection.createStatement(); var rs = sql.executeQuery(query)) {
            rs.next();
            return rs.getString(1);
        }
    }
}
