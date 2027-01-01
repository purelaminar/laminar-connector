package io.laminarplatform.connector.bigtable;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClient;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminSettings;
import com.google.cloud.bigtable.admin.v2.models.CreateTableRequest;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Range.TimestampRange;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowMutation;
import com.google.cloud.bigtable.data.v2.models.TableId;
import com.google.protobuf.ByteString;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.SyncStatus;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitType;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.BigtableEmulatorContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/** Source and destination are two instances of Google's emulator. */
@Tag("testcontainers")
@Testcontainers
class BigtableLiveSyncTest {

    @Container
    static final BigtableEmulatorContainer BIGTABLE = new BigtableEmulatorContainer(
            DockerImageName.parse("gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators")
                    .asCompatibleSubstituteFor("gcr.io/google.com/cloudsdktool/cloud-sdk"));
    private static final List<String> TABLES = List.of("orders", "notes");
    private static final Executor THREADS = Executors.newCachedThreadPool();

    private static BigtableTableAdminClient sourceAdmin;
    private static BigtableTableAdminClient destAdmin;
    private static BigtableDataClient source;
    private static BigtableDataClient dest;
    private static BigtableConnector connector;
    private final AtomicReference<SyncStatus> status = new AtomicReference<>();

    @BeforeAll
    static void connect() throws IOException {
        sourceAdmin = admin("src");
        destAdmin = admin("dst");
        source = data("src");
        dest = data("dst");
        TargetRegistry targets = new TargetRegistry();
        for (String instance : List.of("src", "dst")) {
            targets.register(Target.builder().targetId(instance).connectorType(BigtableConnector.CONNECTOR_TYPE).credentialRef("ref")
                    .connectionConfig(Map.of("projectId", "p", "instanceId", instance, "emulatorHost", BIGTABLE.getHost(),
                            "emulatorPort", String.valueOf(BIGTABLE.getEmulatorPort()))).build());
        }
        connector = new BigtableConnector(targets, ref -> null, null, new ConnectorRegistry(), new ObjectMapper());
    }

    private static BigtableTableAdminClient admin(String instance) throws IOException {
        return BigtableTableAdminClient.create(BigtableTableAdminSettings.newBuilderForEmulator(BIGTABLE.getHost(), BIGTABLE.getEmulatorPort())
                .setProjectId("p").setInstanceId(instance).setCredentialsProvider(NoCredentialsProvider.create()).build());
    }

    private static BigtableDataClient data(String instance) throws IOException {
        return BigtableDataClient.create(BigtableDataSettings.newBuilderForEmulator(BIGTABLE.getHost(), BIGTABLE.getEmulatorPort())
                .setProjectId("p").setInstanceId(instance).setCredentialsProvider(NoCredentialsProvider.create()).build());
    }

    @AfterAll
    static void close() {
        List.of(source, dest).forEach(BigtableDataClient::close);
        List.of(sourceAdmin, destAdmin).forEach(BigtableTableAdminClient::close);
    }

    @BeforeEach
    void setUp() {
        for (BigtableTableAdminClient admin : List.of(sourceAdmin, destAdmin)) {
            admin.listTables().forEach(admin::deleteTable);
            admin.createTable(CreateTableRequest.of("orders").addFamily("a").addFamily("b").addSplit(key(100)).addSplit(key(200)));
            admin.createTable(CreateTableRequest.of("notes").addFamily("a"));
        }
    }

    /** With bytes that are not text, and that are negative for Java. */
    private static ByteString key(int i) {
        return ByteString.copyFrom(new byte[] {(byte) i, 0, (byte) (i * 7)});
    }

    private static RowMutation change(String table, int row) {
        return RowMutation.create(TableId.of(table), key(row));
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        for (int i = 0; i < 256; i++) {
            source.mutateRow(change("orders", i).setCell("a", "v", 1000, "first").setCell("a", "v", 2000, "second").setCell("b", "w", 1000, "x"));
        }
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = IntStream.range(1, 4).mapToObj(seed -> writer(seed, writing)).toList();
        succeeds(sync(WorkUnitType.SYNC_START));
        for (String table : TABLES) {
            succeeds(connector.execute(unit(WorkUnitType.COPY).tableName(table).build(), DispatchParams.builder().concurrency(4).build()));
        }
        for (int i = 0; i < 2; i++) {
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(WorkUnitType.SYNC, cancelled), THREADS);
            Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> status.get() != null && status.get().behindSeconds() <= 5);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
            status.set(null);
        }
        assertThat(sync(WorkUnitType.SYNC_CUTOVER).getFailureReason()).as("while writes go on").contains("Stop the writes");
        writing.set(false);
        for (CompletableFuture<Void> writer : writers) {
            writer.get();
        }
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        for (String table : TABLES) {
            WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName(table).checksum(true).build(), null);
            assertThat(compared.getItemsDiffering()).as(table).isZero();
            assertThat(compared.getSourceCount()).as(table).isPositive();
        }
        succeeds(sync(WorkUnitType.SYNC_STOP));
    }

    private CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            Random random = new Random(seed);
            for (int i = 0; writing.get(); i++) {
                RowMutation orders = change("orders", random.nextInt(256));
                source.mutateRow(switch (random.nextInt(7)) {
                    case 0 -> orders.deleteRow();
                    case 1 -> orders.deleteFamily("a");
                    case 2 -> orders.deleteCells("a", ByteString.copyFromUtf8("v"), TimestampRange.unbounded().endOpen(2000L));
                    case 3 -> orders.setCell("b", "w" + random.nextInt(4), "now" + i);
                    case 4 -> orders.setCell("a", "v", 1000, "older" + i); // behind a newer value
                    case 5 -> change("notes", random.nextInt(256)).setCell("a", "", 1000, "n" + i);
                    default -> change("notes", random.nextInt(256)).deleteRow();
                });
            }
        }, THREADS);
    }

    @Test
    void aCopyGoesOnAfterItsCursor() {
        AtomicReference<String> cursor = new AtomicReference<>();
        for (int i = 0; i < 200; i++) {
            source.mutateRow(change("notes", i).setCell("a", "v", 1000, "x"));
        }
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("notes").build(),
                DispatchParams.builder().concurrency(1).cursorListener((reached, rows) -> cursor.compareAndSet(null, reached)).build()));
        destAdmin.dropAllRows("notes");
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("notes").build(),
                DispatchParams.builder().concurrency(1).resumeAfter(cursor.get()).build()));
        WorkUnitResult counts = connector.execute(unit(WorkUnitType.VALIDATE).tableName("notes").build(), null);
        assertThat(counts.getSourceCount() - counts.getDestCount()).isEqualTo(25);
    }

    /** Garbage collection runs at another time on each side. */
    @Test
    void doesNotTakeCellsThatTheDestinationCollectsForWritesToTheSource() throws Exception {
        source.mutateRow(change("notes", 1).setCell("a", "v", 1000, "old").setCell("a", "v", 2000, "new"));
        AtomicBoolean collecting = new AtomicBoolean(true);
        CompletableFuture<Void> collector = CompletableFuture.runAsync(() -> {
            while (collecting.get()) {
                dest.mutateRow(change("notes", 1).deleteCells("a", ByteString.copyFromUtf8("v"), TimestampRange.unbounded().endOpen(2000L)));
            }
        }, THREADS);
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        collecting.set(false);
        collector.get();
        Row row = dest.readRow(TableId.of("notes"), key(1));
        assertThat(row.getCells()).singleElement().satisfies(cell -> assertThat(cell.getValue().toStringUtf8()).isEqualTo("new"));
    }

    @Test
    void refusesWhatItCannotKeepEqual() {
        dest.mutateRow(change("notes", 1).setCell("a", "v", "mine"));
        assertThat(sync(WorkUnitType.SYNC_START).getFailureReason()).contains("notes is not empty on the destination");
        destAdmin.deleteTable("notes");
        assertThat(sync(WorkUnitType.SYNC_START).getFailureReason()).contains("notes");
        destAdmin.createTable(CreateTableRequest.of("notes").addFamily("other"));
        source.mutateRow(change("notes", 1).setCell("a", "v", "x"));
        long began = System.nanoTime();
        assertThat(sync(WorkUnitType.SYNC_CUTOVER).getFailureReason()).contains("a");
        assertThat(Duration.ofNanos(System.nanoTime() - began)).as("at once").isLessThan(Duration.ofSeconds(30));
        assertThat(dest.readRows(Query.create(TableId.of("notes")))).isEmpty();
    }

    private WorkUnitResult sync(WorkUnitType type) {
        return sync(type, new AtomicBoolean());
    }

    private WorkUnitResult sync(WorkUnitType type, AtomicBoolean cancelled) {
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
        return connector.execute(unit(type).build(), DispatchParams.builder().concurrency(1).syncListener(status::set).rateController(cancellable).build());
    }

    private static WorkUnit.WorkUnitBuilder unit(WorkUnitType type) {
        return WorkUnit.builder().operationId("op").tableNames(TABLES).type(type).sourceConnectionRef("src").destConnectionRef("dst");
    }

    private static void succeeds(WorkUnitResult result) {
        assertThat(result.getFailureReason()).isNull();
    }
}
