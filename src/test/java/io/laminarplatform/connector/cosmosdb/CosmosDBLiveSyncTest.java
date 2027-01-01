package io.laminarplatform.connector.cosmosdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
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

import com.azure.cosmos.ConsistencyLevel;
import com.azure.cosmos.CosmosClient;
import com.azure.cosmos.CosmosClientBuilder;
import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.CosmosException;
import com.azure.cosmos.models.CosmosContainerProperties;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.UniqueKey;
import com.azure.cosmos.models.UniqueKeyPolicy;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Source and destination are two databases of Microsoft's emulator. */
@Tag("testcontainers")
@Testcontainers
class CosmosDBLiveSyncTest {

    @Container
    static final GenericContainer<?> EMULATOR = new GenericContainer<>("mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview")
            .withCommand("--protocol", "https", "--enable-explorer", "false").withExposedPorts(8081, 8080)
            .waitingFor(Wait.forHttp("/ready").forPort(8080).withStartupTimeout(Duration.ofMinutes(2)));
    /** The same in every emulator, and public. */
    private static final String KEY = "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==";
    private static final List<String> TABLES = List.of("items", "nested");
    private static final Executor THREADS = Executors.newCachedThreadPool();
    private static final ObjectMapper JSON = new ObjectMapper();

    private static CosmosClient client;
    private static CosmosDBConnector connector;
    private final AtomicReference<SyncStatus> status = new AtomicReference<>();
    private volatile String cursor;

    @BeforeAll
    static void connect(@TempDir Path dir) throws Exception {
        KeyStore trusted = KeyStore.getInstance("PKCS12");
        trusted.load(null, null);
        trusted.setCertificateEntry("emulator", EMULATOR.copyFileFromContainer("/scripts/certs/domain.crt",
                (InputStream certificate) -> CertificateFactory.getInstance("X.509").generateCertificate(certificate)));
        try (var file = Files.newOutputStream(dir.resolve("trusted"))) {
            trusted.store(file, "changeit".toCharArray());
        }
        System.setProperty("javax.net.ssl.trustStore", dir.resolve("trusted").toString());
        System.setProperty("javax.net.ssl.trustStorePassword", "changeit");
        String endpoint = "https://localhost:" + EMULATOR.getMappedPort(8081);
        client = new CosmosClientBuilder().endpoint(endpoint).key(KEY).consistencyLevel(ConsistencyLevel.SESSION).gatewayMode().buildClient();
        TargetRegistry targets = new TargetRegistry();
        for (String database : List.of("src", "dst")) {
            client.createDatabase(database);
            targets.register(Target.builder().targetId(database).connectorType(CosmosDBConnector.CONNECTOR_TYPE).credentialRef("ref")
                    .connectionConfig(Map.of("endpoint", endpoint, "database", database, "gatewayMode", "true")).build());
        }
        connector = new CosmosDBConnector(targets, ref -> new CosmosDBCredentials(KEY), null, new ConnectorRegistry(), JSON);
    }

    @AfterAll
    static void close() {
        client.close();
        System.clearProperty("javax.net.ssl.trustStore");
        System.clearProperty("javax.net.ssl.trustStorePassword");
    }

    @BeforeEach
    void setUp() {
        for (String database : List.of("src", "dst")) {
            recreate(database, new CosmosContainerProperties("items", "/pk"));
            recreate(database, new CosmosContainerProperties("nested", "/a/b"));
        }
    }

    private static void recreate(String database, CosmosContainerProperties properties) {
        try {
            container(database, properties.getId()).delete();
        } catch (CosmosException e) {
            assertThat(e.getStatusCode()).isEqualTo(404);
        }
        client.getDatabase(database).createContainer(properties);
    }

    private static CosmosContainer container(String database, String name) {
        return client.getDatabase(database).getContainer(name);
    }

    private static void put(String name, String json) {
        try {
            container("src", name).upsertItem(JSON.readTree(json.replace('\'', '"')));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void delete(String name, String id, Object partitionKey) {
        try {
            container("src", name).deleteItem(id, partitionKey instanceof PartitionKey key ? key : new PartitionKey(partitionKey), null);
        } catch (CosmosException e) {
            assertThat(e.getStatusCode()).isEqualTo(404);
        }
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        for (int i = 0; i < 300; i++) {
            put("items", "{'id':'" + i + "','pk':" + i % 7 + ",'v':'first'}");
        }
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = IntStream.range(1, 4).mapToObj(seed -> writer(seed, writing)).toList();
        succeeds(sync(WorkUnitType.SYNC_START));
        for (String table : TABLES) {
            succeeds(connector.execute(unit(WorkUnitType.COPY).tableName(table).build(), DispatchParams.builder().concurrency(4).build()));
        }
        for (int i = 0; i < 2; i++) {
            String before = cursor;
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(WorkUnitType.SYNC, cancelled), THREADS);
            Thread.sleep(4000);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
            assertThat(status.get().behindSeconds()).isLessThan(5);
            cursor = i == 0 ? before : cursor; // killed before it could be saved
        }
        assertThat(sync(WorkUnitType.SYNC_CUTOVER).getFailureReason()).as("while writes go on").contains("Stop the writes");
        writing.set(false);
        for (CompletableFuture<Void> writer : writers) {
            writer.get();
        }
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        requireEqual();
        succeeds(sync(WorkUnitType.SYNC_STOP));
    }

    private CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            Random random = new Random(seed);
            for (int i = 0; writing.get(); i++) {
                int id = random.nextInt(600);
                switch (random.nextInt(5)) {
                    case 0 -> delete("items", "" + id, (double) (id % 7));
                    case 1 -> put("nested", "{'id':'" + id + "','a':{'b':'" + id % 5 + "'},'n':" + i + ",'ttl':1000}");
                    case 2 -> delete("nested", "" + id, "" + id % 5);
                    default -> put("items", "{'id':'" + id + "','pk':" + id % 7 + ",'v':'" + i + "','list':[1,{'x':null}]}");
                }
            }
        }, THREADS);
    }

    @Test
    void keepsEveryKindOfPartitionKeyApartAndStartsAgainWithoutACursor() {
        for (String b : List.of("4", "'5'", "7.5", "true", "null")) {
            put("nested", "{'id':'1','a':{'b':" + b + "}}");
            put("nested", "{'id':'2','a':{'b':" + b + "}}");
        }
        put("nested", "{'id':'1'}");
        put("nested", "{'id':'2','a':{}}");
        put("items", "{'id':'old','pk':'x'}");
        succeeds(sync(WorkUnitType.SYNC_START));
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("nested").build(), DispatchParams.builder().concurrency(1).build()));
        List.of(4.0, "5", 7.5, true).forEach(b -> delete("nested", "1", b));
        delete("nested", "1", PartitionKey.NONE);
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        assertThat(count("dst", "nested")).isEqualTo(7); // six with the id 2, and the one under null
        assertThat(count("dst", "items")).as("not copied, and older than the cursor").isZero();

        recreate("src", new CosmosContainerProperties("nested", "/a/b")); // which the cursor then does not fit
        put("nested", "{'id':'new','a':{'b':'" + "y'}}");
        put("items", "{'id':'late','pk':'x'}");
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        assertThat(count("dst", "nested")).isEqualTo(1);
        cursor = null;
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        requireEqual();
    }

    @Test
    void refusesContainersItCannotKeepEqual() {
        container("dst", "items").upsertItem(JSON.createObjectNode().put("id", "1").put("pk", "mine"));
        assertThat(sync(WorkUnitType.SYNC_START).getFailureReason()).contains("items is not empty on the destination");
        recreate("dst", new CosmosContainerProperties("items", "/other"));
        assertThat(sync(WorkUnitType.SYNC_START).getFailureReason()).contains("items has another partition key");
        recreate("dst", new CosmosContainerProperties("items", "/pk").setUniqueKeyPolicy(new UniqueKeyPolicy().setUniqueKeys(List.of(new UniqueKey(List.of("/v"))))));
        assertThat(sync(WorkUnitType.SYNC_START).getFailureReason()).contains("items has unique keys");
        container("dst", "items").delete();
        assertThat(sync(WorkUnitType.SYNC_START).getFailureReason()).contains("Cannot use container items on the destination");
    }

    private static long count(String database, String name) {
        return container(database, name).queryItems("SELECT c.id FROM c", null, ObjectNode.class).stream().count();
    }

    private void requireEqual() {
        for (String table : TABLES) {
            WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName(table).checksum(true).build(), null);
            assertThat(compared.getFailureReason()).as(table).isNull();
            assertThat(compared.getItemsDiffering()).as(table).isZero();
            assertThat(compared.getSourceCount()).as(table).isPositive();
        }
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
        return connector.execute(unit(type).build(), DispatchParams.builder().concurrency(1).syncListener(status::set)
                .resumeAfter(cursor).cursorListener((reached, items) -> cursor = reached).rateController(cancellable).build());
    }

    private static WorkUnit.WorkUnitBuilder unit(WorkUnitType type) {
        return WorkUnit.builder().operationId("op").tableNames(TABLES).type(type).sourceConnectionRef("src").destConnectionRef("dst");
    }

    private static void succeeds(WorkUnitResult result) {
        assertThat(result.getFailureReason()).isNull();
    }
}
