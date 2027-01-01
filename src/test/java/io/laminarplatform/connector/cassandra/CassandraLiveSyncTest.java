package io.laminarplatform.connector.cassandra;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.Row;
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
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Source and destination are two keyspaces of one Cassandra node. */
@Tag("testcontainers")
@Testcontainers
class CassandraLiveSyncTest {

    @Container
    static final CassandraContainer CASSANDRA = new CassandraContainer("cassandra:4.1")
            .withEnv("MAX_HEAP_SIZE", "768M").withEnv("HEAP_NEWSIZE", "128M");
    private static final CredentialResolver<CassandraCredentials> LOGIN = ref -> new CassandraCredentials("cassandra", "cassandra");
    private static final Executor THREADS = Executors.newCachedThreadPool();
    private static final Map<String, String> SCHEMA = Map.of(
            "items", "(id int, line text, n int, note text, tags set<text>, log list<int>, PRIMARY KEY (id, line)) WITH CLUSTERING ORDER BY (line DESC)",
            "bare", "(a text, b int, c timeuuid, PRIMARY KEY ((a, b), c))",
            "plain", "(id int PRIMARY KEY, v text, w blob)");
    private static final List<String> TABLES = List.copyOf(SCHEMA.keySet());

    private static CqlSession cql;
    private static TargetRegistry targets;
    private static CassandraConnector connector;
    private final AtomicReference<SyncStatus> status = new AtomicReference<>();

    @BeforeAll
    static void connect() {
        cql = CqlSession.builder().addContactPoint(CASSANDRA.getContactPoint()).withLocalDatacenter(CASSANDRA.getLocalDatacenter())
                .withConfigLoader(DriverConfigLoader.programmaticBuilder()
                        .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(30)).build()).build();
        targets = new TargetRegistry();
        for (String keyspace : List.of("src", "dst")) {
            cql.execute("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}");
            targets.register(Target.builder().targetId(keyspace).connectorType("CASSANDRA").credentialRef("ref")
                    .connectionConfig(Map.of("contactPoint", CASSANDRA.getContactPoint().getHostString(),
                            "port", String.valueOf(CASSANDRA.getContactPoint().getPort()),
                            "localDatacenter", CASSANDRA.getLocalDatacenter(), "keyspace", keyspace, "tls", "false")).build());
        }
        connector = new CassandraConnector(targets, LOGIN, new ConnectorRegistry());
    }

    @AfterAll
    static void close() {
        cql.close();
    }

    @BeforeEach
    void setUp() {
        for (String keyspace : List.of("src", "dst")) {
            SCHEMA.forEach((table, columns) -> {
                cql.execute("DROP TABLE IF EXISTS " + keyspace + "." + table);
                cql.execute("CREATE TABLE " + keyspace + "." + table + " " + columns);
            });
        }
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        for (int i = 0; i < 1000; i++) {
            cql.execute("INSERT INTO src.items (id, line, n, note, tags, log) VALUES (" + i % 200 + ", 'l" + i / 200 + "', " + i + ", 'note', {'a', 'b'}, [1, 2])");
            cql.execute("INSERT INTO src.plain (id, v) VALUES (" + i + ", 'v')");
            cql.execute("INSERT INTO src.bare (a, b, c) VALUES ('x', " + i % 10 + ", now())");
        }
        LaminarConnector isolated = new IsolatedConnector(new IsolatedConnector.Code(CassandraConnector.class.getName(), null),
                targets, LOGIN, new IsolatedConnector.Limits("256m", false, Duration.ofMinutes(5), Duration.ofSeconds(20), List.of()));
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = IntStream.range(1, 4).mapToObj(seed -> writer(seed, writing)).toList();
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        for (String table : TABLES) {
            succeeds(connector.execute(unit(WorkUnitType.COPY).tableName(table).build(), DispatchParams.builder().concurrency(4).build()));
        }
        for (int i = 0; i < 2; i++) { // killed without notice each time
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(isolated, WorkUnitType.SYNC, cancelled), THREADS);
            Thread.sleep(5000);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        }
        assertThat(sync(connector, WorkUnitType.SYNC_CUTOVER).getFailureReason()).as("while writes go on").contains("Stop the writes");

        status.set(null);
        AtomicBoolean finished = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, finished), THREADS);
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> status.get() != null && status.get().behindSeconds() <= 5);
        writing.set(false);
        for (CompletableFuture<Void> writer : writers) {
            writer.get();
        }
        finished.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        cql.execute("UPDATE src.items SET n = -1 WHERE id = 7 AND line = 'l1'");
        succeeds(sync(isolated, WorkUnitType.SYNC_CUTOVER));
        requireEqual(TABLES);
        succeeds(sync(connector, WorkUnitType.SYNC_STOP));
    }

    private CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            Random random = new Random(seed);
            for (int i = 0; writing.get(); i++) {
                String row = " WHERE id = " + random.nextInt(200) + " AND line = 'l" + random.nextInt(6) + "'";
                cql.execute(switch (random.nextInt(13)) {
                    case 0 -> "DELETE FROM src.items" + row;
                    case 1 -> "UPDATE src.items SET n = " + i + row;
                    case 2 -> "UPDATE src.items SET tags = tags + {'t" + random.nextInt(5) + "'}" + row;
                    case 3 -> "UPDATE src.items SET tags = tags - {'t" + random.nextInt(5) + "', 'a'}" + row;
                    case 4 -> "UPDATE src.items SET log = log + [" + i + "]" + row;
                    case 5 -> "DELETE note, log FROM src.items" + row;
                    case 6 -> "UPDATE src.items USING TTL 3 SET note = 'short'" + row;
                    case 7 -> "DELETE FROM src.items WHERE id = " + random.nextInt(200);
                    case 8 -> "INSERT INTO src.bare (a, b, c) VALUES ('" + seed + "', " + random.nextInt(50) + ", now())";
                    case 9 -> "DELETE FROM src.bare WHERE a = '" + seed + "' AND b = " + random.nextInt(50);
                    case 10 -> "INSERT INTO src.plain (id, v, w) VALUES (" + random.nextInt(1500) + ", '" + i + "', 0x00ff) USING TTL 4";
                    case 11 -> "DELETE FROM src.plain WHERE id = " + random.nextInt(1500);
                    default -> "INSERT INTO src.plain (id, v) VALUES (" + random.nextInt(1500) + ", '" + i + "')";
                });
            }
        }, THREADS);
    }

    @Test
    void keepsWriteTimesAndExpirySoThatTheApplicationsNextWriteWins() {
        cql.execute("INSERT INTO src.plain (id, v) VALUES (1, 'a') USING TIMESTAMP 1000");
        cql.execute("INSERT INTO src.plain (id, v, w) VALUES (2, 'a', 0x01) USING TIMESTAMP 1000");
        cql.execute("INSERT INTO src.plain (id, v) VALUES (3, 'gone') USING TIMESTAMP 1000");
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("plain").build(), DispatchParams.builder().concurrency(1).build()));
        cql.execute("UPDATE src.plain USING TIMESTAMP 2000 AND TTL 9000 SET v = 'a' WHERE id = 1"); // the same value, for a shorter time
        cql.execute("DELETE w FROM src.plain USING TIMESTAMP 2000 WHERE id = 2");
        cql.execute("DELETE FROM src.plain USING TIMESTAMP 2000 WHERE id = 3");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        requireEqual(List.of("plain"));

        Row row = cql.execute("SELECT WRITETIME(v), TTL(v) FROM dst.plain WHERE id = 1").one();
        assertThat(row.getLong(0)).isEqualTo(2000);
        assertThat(row.getInt(1)).isBetween(8000, 9000);
        cql.execute("UPDATE dst.plain USING TIMESTAMP 3000 SET w = 0x02 WHERE id = 2");
        cql.execute("INSERT INTO dst.plain (id, v) VALUES (3, 'back') USING TIMESTAMP 3000");
        assertThat(cql.execute("SELECT w FROM dst.plain WHERE id = 2").one().isNull(0)).isFalse();
        assertThat(cql.execute("SELECT v FROM dst.plain WHERE id = 3").one().getString(0)).isEqualTo("back");
    }

    /** Cassandra does not show when a row itself, or a deletion, was written, so the first write of a pass may lose to one. */
    @Test
    void writesAgainWhatLostToAHiddenOlderWrite() {
        cql.execute("INSERT INTO src.plain (id, v) VALUES (4, 'a') USING TIMESTAMP 1000");
        cql.execute("INSERT INTO src.plain (id, w) VALUES (4, 0x01) USING TIMESTAMP 2000");
        cql.execute("INSERT INTO src.items (id, line, n) VALUES (1, 'a', 1) USING TIMESTAMP 1000");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        cql.execute("DELETE w FROM src.plain USING TIMESTAMP 3000 WHERE id = 4");
        cql.execute("DELETE FROM src.items USING TIMESTAMP 2000 WHERE id = 1");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        cql.execute("DELETE FROM src.plain USING TIMESTAMP 4000 WHERE id = 4");
        cql.execute("INSERT INTO src.plain (id, v) VALUES (5, 'other')");
        cql.execute("INSERT INTO src.items (id, line, n) VALUES (1, 'a', 2) USING TIMESTAMP 3000");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        requireEqual(List.of("plain", "items"));
    }

    @Test
    void aCollectionDoesNotExpireWithTheNewestValueOfItsRow() {
        cql.execute("INSERT INTO src.items (id, line, n, tags) VALUES (1, 'a', 1, {'keep'})");
        cql.execute("UPDATE src.items USING TTL 2 SET note = 'short' WHERE id = 1 AND line = 'a'");
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("items").build(), DispatchParams.builder().concurrency(1).build()));
        Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> cql.execute("SELECT note FROM dst.items WHERE id = 1").one().isNull(0));
        assertThat(cql.execute("SELECT tags FROM dst.items WHERE id = 1").one().getSet(0, String.class)).isEqualTo(Set.of("keep"));
    }

    @Test
    void followsWidePartitionsTruncationAndANewColumn() {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        cql.execute("INSERT INTO src.bare (a, b, c) VALUES ('old', 1, now())");
        for (int i = 0; i < 5000; i++) {
            cql.execute("INSERT INTO src.items (id, line, n) VALUES (1, 'l" + i + "', " + i + ")");
        }
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        requireEqual(List.of("items", "bare"));
        cql.execute("DELETE FROM src.items WHERE id = 1 AND line > 'l1' AND line < 'l4'");
        cql.execute("TRUNCATE src.bare");
        cql.execute("INSERT INTO src.bare (a, b, c) VALUES ('new', 1, now())");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        requireEqual(List.of("items", "bare"));

        cql.execute("ALTER TABLE src.plain ADD extra int");
        cql.execute("INSERT INTO src.plain (id, extra) VALUES (1, 1)");
        assertThat(sync(connector, WorkUnitType.SYNC_CUTOVER).getFailureReason()).contains("no column extra");
        cql.execute("ALTER TABLE dst.plain ADD extra int");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        requireEqual(List.of("plain"));
    }

    @Test
    void refusesADestinationThatIsNotEmpty() {
        cql.execute("INSERT INTO dst.plain (id, v) VALUES (1, 'mine')");
        assertThat(sync(connector, WorkUnitType.SYNC_START).getFailureReason()).contains("plain is not empty on the destination");
    }

    private void requireEqual(List<String> tables) {
        for (String table : tables) {
            WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName(table).checksum(true).build(), null);
            assertThat(compared.getFailureReason()).as(table).isNull();
            assertThat(compared.getItemsDiffering()).as(table).isZero();
            assertThat(compared.getSourceCount()).as(table).isPositive();
        }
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
        return with.execute(unit(type).build(), DispatchParams.builder().concurrency(1).syncListener(status::set).rateController(cancellable).build());
    }

    private static WorkUnit.WorkUnitBuilder unit(WorkUnitType type) {
        return WorkUnit.builder().operationId("op").tableNames(TABLES).type(type).sourceConnectionRef("src").destConnectionRef("dst");
    }

    private static void succeeds(WorkUnitResult result) {
        assertThat(result.getFailureReason()).isNull();
    }
}
