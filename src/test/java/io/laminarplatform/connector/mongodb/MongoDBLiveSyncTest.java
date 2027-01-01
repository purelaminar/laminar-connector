package io.laminarplatform.connector.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import org.apache.commons.lang3.StringUtils;
import org.awaitility.Awaitility;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoNamespace;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.bulk.WriteConcernError;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.CollationStrength;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.Updates;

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

/** Source and destination are two databases of one replica set. */
@Tag("testcontainers")
@Testcontainers
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class MongoDBLiveSyncTest {

    @Container
    static final GenericContainer<?> MONGODB = new GenericContainer<>(System.getProperty("mongo.image", "mongo:6.0")).withExposedPorts(27017)
            .withEnv("MONGO_INITDB_ROOT_USERNAME", "root").withEnv("MONGO_INITDB_ROOT_PASSWORD", "pw")
            .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("bash", "-c"))
            .withCommand(new String[] {"echo c2VjcmV0c2VjcmV0 > /tmp/key && chmod 400 /tmp/key && chown mongodb /tmp/key"
                    + " && exec docker-entrypoint.sh mongod --setParameter enableTestCommands=1 --replSet rs --keyFile /tmp/key --bind_ip_all"})
            .waitingFor(Wait.forLogMessage("(?i).*waiting for connections.*", 2));

    private static final List<String> TABLES = List.of("items", "pairs", "words");
    private static final CredentialResolver<MongoDBCredentials> LOGIN = ref -> new MongoDBCredentials("sync", "pw");
    private static final Executor THREADS = Executors.newCachedThreadPool();
    private static MongoClient admin;

    private final TargetRegistry targets = new TargetRegistry();
    private final AtomicReference<SyncStatus> status = new AtomicReference<>();
    private final AtomicReference<String> cursor = new AtomicReference<>();
    private LaminarConnector connector;
    private MongoDatabase src;
    private MongoDatabase dst;

    @BeforeAll
    static void replicaSet() {
        admin = MongoClients.create("mongodb://root:pw@" + MONGODB.getHost() + ":" + MONGODB.getFirstMappedPort());
        admin.getDatabase("admin").runCommand(Document.parse("{replSetInitiate: {_id: 'rs', members: [{_id: 0, host: 'localhost:27017'}]}}"));
        primary();
        admin.getDatabase("admin").runCommand(Document.parse("{createUser: 'sync', pwd: 'pw', roles: [{role: 'read', db: 'src'},"
                + " {role: 'readWrite', db: 'dst'}]}"));
    }

    private static void primary() {
        Awaitility.await().ignoreExceptions().until(() -> admin.getDatabase("admin").runCommand(new Document("hello", 1))
                .getBoolean("isWritablePrimary"));
    }

    @BeforeEach
    void setUp() {
        src = admin.getDatabase("src");
        dst = admin.getDatabase("dst");
        for (MongoDatabase database : List.of(src, dst)) {
            database.drop();
            database.getCollection("items").createIndex(new Document("handle", 1), new IndexOptions().unique(true).sparse(true));
            database.getCollection("items").createIndex(new Document("tags", 1), new IndexOptions().unique(true).sparse(true));
            database.createCollection("words", new CreateCollectionOptions().collation(Collation.builder().locale("en")
                    .collationStrength(CollationStrength.SECONDARY).build()));
            targets.register(Target.builder().targetId(database.getName()).connectorType("MONGODB").credentialRef("ref").connectionConfig(Map.of(
                    "host", MONGODB.getHost(), "port", String.valueOf(MONGODB.getFirstMappedPort()), "database", database.getName(),
                    "tls", "false", "authSource", "admin")).build());
        }
        src.createCollection("pairs"); // the copy creates it on the destination
        connector = new MongoDBConnector(targets, LOGIN, new ConnectorRegistry());
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        src.getCollection("items").insertMany(IntStream.rangeClosed(1, 2000).mapToObj(i -> new Document("_id", i).append("handle", i)
                .append("big", StringUtils.repeat('x', 300))).toList());
        src.getCollection("pairs").insertMany(IntStream.rangeClosed(1, 300).mapToObj(i -> new Document("_id",
                new Document("a", i).append("b", "x")).append("v", i)).toList());
        LaminarConnector isolated = new IsolatedConnector(new IsolatedConnector.Code(MongoDBConnector.class.getName(), null),
                targets, LOGIN, new IsolatedConnector.Limits("256m", false, Duration.ofMinutes(5), Duration.ofSeconds(20), List.of()));
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = List.of(writer(1, writing), writer(2, writing), writer(3, writing));
        Thread.sleep(300);
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        Thread.sleep(500);
        for (String table : TABLES) {
            succeeds(connector.execute(unit(WorkUnitType.COPY).tableName(table).build(), DispatchParams.builder().concurrency(4).build()));
        }
        // Like a copy that was interrupted and resumed: documents of two different times.
        dst.getCollection("items").deleteMany(Filters.mod("_id", 3, 0));
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("items").build(), DispatchParams.builder().concurrency(4).build()));

        for (int i = 0; i < 4; i++) { // killed without notice each time, and started again from an older cursor
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(isolated, WorkUnitType.SYNC, cancelled), THREADS);
            Thread.sleep(1500);
            String older = cursor.get();
            Thread.sleep(1500);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
            cursor.set(older);
        }
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, cancelled), THREADS);
        Thread.sleep(1500);
        admin.getDatabase("admin").runCommand(Document.parse("{replSetStepDown: 2, force: true}"));
        primary();
        Thread.sleep(3000);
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
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> status.get() != null && status.get().behindSeconds() == 0);
        src.getCollection("items").createIndex(new Document("n", 1));
        src.getCollection("items").deleteMany(Filters.mod("_id", 7, 0));
        Thread.sleep(1500);
        assertThat(syncing).isNotDone();
        finished.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        src.getCollection("items").updateMany(Filters.mod("_id", 5, 0), Updates.set("n", -1));
        succeeds(sync(isolated, WorkUnitType.SYNC_CUTOVER));
        requireEqual();
        succeeds(sync(connector, WorkUnitType.SYNC_STOP));
    }

    private void requireEqual() {
        for (String table : TABLES) {
            WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName(table).checksum(true).build(), null);
            assertThat(compared.getFailureReason()).as(table).isNull();
            assertThat(compared.getItemsDiffering()).as(table).isZero();
            assertThat(compared.getSourceCount()).as(table).isPositive();
        }
    }

    /** Moves unique values between documents, and changes, deletes and creates them again. */
    private CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            Random random = new Random(seed);
            MongoCollection<Document> items = src.getCollection("items");
            for (int i = 0; writing.get(); i++) {
                int a = 1 + random.nextInt(2000);
                int b = 1 + random.nextInt(2000);
                try (ClientSession session = admin.startSession()) {
                    Thread.sleep(2); // so that the sync keeps up on a slow machine
                    switch (random.nextInt(10)) {
                        case 0 -> items.deleteOne(Filters.eq("_id", a));
                        case 1 -> items.replaceOne(Filters.eq("_id", a), new Document("handle", 3000 + random.nextInt(2000)).append("big",
                                StringUtils.repeat('w', 300)), new ReplaceOptions().upsert(true));
                        case 2 -> items.updateOne(Filters.eq("_id", a), Updates.combine(Updates.inc("n", 1), Updates.unset("big"),
                                Updates.set("late." + seed, new Date())));
                        case 3 -> items.updateOne(Filters.eq("_id", a), Updates.set("tags", List.of(random.nextInt(50), 50 + random.nextInt(50))));
                        case 4 -> src.getCollection("pairs").insertOne(new Document("_id", new Document("a", i).append("b", seed)).append("v", a));
                        case 5 -> src.getCollection("words").replaceOne(Filters.eq("_id", "w" + a % 50), new Document("v", i),
                                new ReplaceOptions().upsert(true));
                        case 6 -> { // the same key in another spelling
                            src.getCollection("words").deleteOne(Filters.eq("_id", "w" + a % 50));
                            src.getCollection("words").insertOne(new Document("_id", "W" + a % 50).append("v", i));
                        }
                        default -> session.withTransaction(() -> { // two documents swap their unique value
                            Object ofA = handle(items, session, a);
                            Object ofB = handle(items, session, b);
                            if (ofA != null && ofB != null && a != b) {
                                items.updateOne(session, Filters.eq("_id", a), Updates.unset("handle"));
                                items.updateOne(session, Filters.eq("_id", b), Updates.set("handle", ofA));
                                items.updateOne(session, Filters.eq("_id", a), Updates.set("handle", ofB));
                            }
                            return null;
                        });
                    }
                } catch (MongoException e) { // a conflict with another writer, or the election
                    continue;
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }, THREADS);
    }

    private static Object handle(MongoCollection<Document> items, ClientSession session, int id) {
        Document item = items.find(session, Filters.eq("_id", id)).first();
        return item == null ? null : item.get("handle");
    }

    @Test
    void aWriteThatAnElectionInterruptedIsTriedAgain() {
        assertThat(MongoDBLiveSync.passing(bulkError(11602))).isTrue();
        assertThat(MongoDBLiveSync.passing(new MongoWriteConcernException(new WriteConcernError(11602, "InterruptedDueToReplStateChange",
                "operation was interrupted", new BsonDocument()), new ServerAddress()))).as("a single one").isTrue();
        assertThat(MongoDBLiveSync.passing(bulkError(121))).as("a document that fails validation").isFalse();
    }

    private static MongoBulkWriteException bulkError(int code) {
        return new MongoBulkWriteException(BulkWriteResult.unacknowledged(), List.of(new BulkWriteError(code, "no", new BsonDocument(), 0)), null,
                new ServerAddress(), Set.of());
    }

    @Test
    void carriesValuesExactly() throws Exception {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        MongoCollection<Document> items = src.getCollection("items");
        List<Object> ids = new ArrayList<>(List.of(1L, 2.5, "text", new ObjectId(), new Document("b", 1).append("a", List.of(1)),
                new Binary(new byte[] {0, -1}), new Date(0), true, new Decimal128(new BigDecimal("1.10"))));
        for (Object id : ids) {
            items.insertOne(new Document("_id", id).append("z", 1L).append("a", Arrays.asList(1, null, 2.5, Double.NaN, -0.0))
                    .append("price", new Decimal128(new BigDecimal("1.10"))).append("raw", new Binary((byte) 4, new byte[16])).append("é.$x", ""));
        }
        items.insertOne(new Document("_id", "huge").append("big", StringUtils.repeat('x', 16_777_216 - 200)));
        src.getCollection("pairs").insertOne(new Document("_id", 1));
        src.getCollection("words").insertOne(new Document("_id", "Word"));
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, cancelled), THREADS);
        Awaitility.await().until(() -> dst.getCollection("words").countDocuments() == 1);
        items.updateMany(new Document(), Updates.combine(Updates.set("n", 1), Updates.unset("z")));
        src.getCollection("pairs").deleteOne(Filters.eq("_id", 1)); // and with the key as another type of number
        src.getCollection("pairs").insertOne(new Document("_id", 1L).append("v", 1));
        src.getCollection("words").deleteOne(Filters.eq("_id", "word"));
        src.getCollection("words").insertOne(new Document("_id", "WORD"));
        Awaitility.await().until(() -> syncing.isDone() || dst.getCollection("words").countDocuments(Filters.eq("_id", "WORD")) == 1);
        cancelled.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        requireEqual();
    }

    @Test
    void refusesWhatItCannotKeepInStep() throws Exception {
        for (Refused refused : List.of(
                new Refused(() -> dst.getCollection("items").insertOne(new Document()), "not empty"),
                new Refused(() -> dst.getCollection("items").createIndex(new Document("n", 1), new IndexOptions().unique(true)), "unique or expiring"),
                new Refused(() -> dst.getCollection("items").createIndex(new Document("at", 1),
                        new IndexOptions().expireAfter(1L, TimeUnit.HOURS)), "unique or expiring"),
                new Refused(() -> dst.getCollection("words").drop(), "another collation"),
                new Refused(() -> src.getCollection("pairs").drop(), "not on the source"),
                new Refused(() -> {
                    src.getCollection("pairs").drop();
                    src.createCollection("pairs", new CreateCollectionOptions().capped(true).sizeInBytes(10_000));
                }, "capped"),
                new Refused(() -> {
                    src.getCollection("pairs").drop();
                    src.createView("pairs", "items", List.of());
                }, "a view"))) {
            setUp();
            refused.cause().run();
            assertThat(sync(connector, WorkUnitType.SYNC_START).getFailureReason()).contains(refused.reason());
        }
        for (Runnable change : List.<Runnable>of(
                () -> src.getCollection("pairs").drop(),
                () -> src.getCollection("pairs").renameCollection(new MongoNamespace("src", "other")),
                () -> src.getCollection("items").aggregate(List.of(new Document("$out", "pairs"))).toCollection(),
                () -> src.drop(),
                () -> {
                    src.getCollection("pairs").drop();
                    src.createCollection("pairs");
                })) {
            setUp();
            src.getCollection("items").insertOne(new Document());
            src.getCollection("pairs").insertOne(new Document());
            succeeds(sync(connector, WorkUnitType.SYNC_START));
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC), THREADS);
            Thread.sleep(700);
            change.run();
            assertThat(syncing.get().getFailureReason()).contains("start over");
        }
        setUp();
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        String current = cursor.get();
        cursor.set("another" + current);
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).contains("now another one");
        cursor.set(current);
        admin.getDatabase("admin").runCommand(Document.parse("{configureFailPoint: 'failCommand', mode: {times: 1},"
                + " data: {failCommands: ['aggregate'], errorCode: 286}}"));
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).as("the oplog starts later now").contains("no longer has");
        cursor.set(null);
        assertThat(sync(connector, WorkUnitType.SYNC).getFailureReason()).contains("start over");
    }

    private record Refused(Runnable cause, String reason) {
    }

    /** While it is synced a document that does not fit is left out, and the cursor stays before its change. */
    @Test
    void doesNotForgetADocumentThatDoesNotFit() throws Exception {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        dst.getCollection("items").insertOne(new Document("_id", "not ours").append("handle", 1));
        src.getCollection("items").insertMany(List.of(new Document("_id", 1).append("handle", 1), new Document("_id", 2).append("handle", 2)));
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, cancelled), THREADS);
        Awaitility.await().until(() -> syncing.isDone() || dst.getCollection("items").countDocuments(Filters.eq("_id", 2)) == 1);
        Thread.sleep(1500);
        cancelled.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        assertThat(sync(connector, WorkUnitType.SYNC_CUTOVER).getFailureReason()).contains("do not fit the unique indexes");
        dst.getCollection("items").deleteOne(Filters.eq("_id", "not ours"));
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        assertThat(dst.getCollection("items").countDocuments()).isEqualTo(2);
    }

    /** The one that changed twice comes first in the batch, with the later position. */
    @Test
    void goesBackToTheOldestDocumentThatDoesNotFit() throws Exception {
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        dst.getCollection("items").insertMany(List.of(new Document("_id", "not ours").append("handle", 1),
                new Document("_id", "nor this").append("handle", 2)));
        src.getCollection("items").insertOne(new Document("_id", 0)); // the first change is written alone
        src.getCollection("items").insertOne(new Document("_id", 1).append("handle", 1));
        src.getCollection("items").insertOne(new Document("_id", 2).append("handle", 2));
        src.getCollection("items").updateOne(Filters.eq("_id", 1), Updates.set("n", 1));
        src.getCollection("items").insertOne(new Document("_id", 3));
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, cancelled), THREADS);
        Awaitility.await().until(() -> syncing.isDone() || dst.getCollection("items").countDocuments(Filters.eq("_id", 3)) == 1);
        Thread.sleep(1500);
        cancelled.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        dst.getCollection("items").deleteMany(Filters.in("_id", "not ours", "nor this"));
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        assertThat(dst.getCollection("items").countDocuments()).isEqualTo(4);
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
}
