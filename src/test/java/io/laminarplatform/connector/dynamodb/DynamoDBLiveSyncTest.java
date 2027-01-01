package io.laminarplatform.connector.dynamodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import org.apache.commons.lang3.StringUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.SyncStatus;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitType;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamResponse;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.ExpiredIteratorException;
import software.amazon.awssdk.services.dynamodb.model.GetRecordsRequest;
import software.amazon.awssdk.services.dynamodb.model.GetRecordsResponse;
import software.amazon.awssdk.services.dynamodb.model.GetShardIteratorRequest;
import software.amazon.awssdk.services.dynamodb.model.GetShardIteratorResponse;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.OperationType;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.dynamodb.model.Shard;
import software.amazon.awssdk.services.dynamodb.model.ShardIteratorType;
import software.amazon.awssdk.services.dynamodb.model.StreamStatus;
import software.amazon.awssdk.services.dynamodb.model.StreamViewType;
import software.amazon.awssdk.services.dynamodb.model.TrimmedDataAccessException;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Source and destination are two regions of DynamoDB Local, which keeps them apart. */
@Tag("testcontainers")
@SuppressWarnings("unchecked") // the SDK takes several lambdas as varargs
@Testcontainers
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class DynamoDBLiveSyncTest {

    @Container
    static final GenericContainer<?> DYNAMODB = new GenericContainer<>("amazon/dynamodb-local:latest").withExposedPorts(8000);

    private static final List<String> TABLES = List.of("items", "pairs");
    private static final String FROM = "us-east-1";
    private static final String TO = "eu-west-1";
    private static final Executor THREADS = Executors.newCachedThreadPool();

    private final AtomicReference<SyncStatus> status = new AtomicReference<>();
    private final AtomicReference<String> cursor = new AtomicReference<>();
    private DynamoDBConnector connector;
    private DynamoDbClient src;
    private DynamoDbClient dst;

    @BeforeEach
    void setUp() {
        StaticCredentialsProvider login = StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret"));
        String endpoint = "http://" + DYNAMODB.getHost() + ":" + DYNAMODB.getFirstMappedPort();
        AwsClientProvider aws = new AwsClientProvider(login, login, "", "", endpoint, false);
        src = DynamoDbClient.builder().region(Region.of(FROM)).credentialsProvider(login).endpointOverride(URI.create(endpoint)).build();
        dst = DynamoDbClient.builder().region(Region.of(TO)).credentialsProvider(login).endpointOverride(URI.create(endpoint)).build();
        connector = new DynamoDBConnector(aws, new ConnectorRegistry(), new TargetRegistry());
        for (DynamoDbClient client : List.of(src, dst)) {
            client.listTables().tableNames().forEach(table -> client.deleteTable(b -> b.tableName(table)));
            create(client, "items", false, client == src ? StreamViewType.NEW_IMAGE : null);
            create(client, "pairs", true, client == src ? StreamViewType.NEW_AND_OLD_IMAGES : null);
        }
    }

    private static void create(DynamoDbClient client, String table, boolean sorted, StreamViewType stream) {
        client.createTable(b -> {
            b.tableName(table).billingMode(BillingMode.PAY_PER_REQUEST);
            if (sorted) {
                b.attributeDefinitions(a -> a.attributeName("id").attributeType(ScalarAttributeType.N),
                        a -> a.attributeName("at").attributeType(ScalarAttributeType.B))
                        .keySchema(k -> k.attributeName("id").keyType(KeyType.HASH), k -> k.attributeName("at").keyType(KeyType.RANGE));
            } else {
                b.attributeDefinitions(a -> a.attributeName("id").attributeType(ScalarAttributeType.N))
                        .keySchema(k -> k.attributeName("id").keyType(KeyType.HASH));
            }
            if (stream != null) {
                b.streamSpecification(s -> s.streamEnabled(true).streamViewType(stream));
            }
        });
    }

    private static Map<String, AttributeValue> item(long id, Object value) {
        return Map.of("id", AttributeValue.fromN("" + id), "v", AttributeValue.fromS("" + value));
    }

    private static Map<String, AttributeValue> pair(long id, int at, Object value) {
        return Map.of("id", AttributeValue.fromN("" + id), "at", AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] {(byte) at})),
                "v", AttributeValue.fromS("" + value));
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        IntStream.rangeClosed(1, 1500).parallel().forEach(i -> src.putItem(b -> b.tableName("items").item(item(i, StringUtils.repeat('x', 900)))));
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = List.of(writer(1, writing), writer(2, writing), writer(3, writing));
        Thread.sleep(300);
        succeeds(sync(WorkUnitType.SYNC_START));
        Thread.sleep(500);
        for (String table : TABLES) {
            succeeds(connector.execute(unit(WorkUnitType.COPY).tableName(table).build(), DispatchParams.builder().concurrency(4).build()));
        }
        for (int i = 0; i < 3; i++) { // stopped each time, and started again from an older cursor
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(WorkUnitType.SYNC, cancelled), THREADS);
            Thread.sleep(1500);
            String older = cursor.get();
            Thread.sleep(1500);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).contains("Cancelled");
            cursor.set(older);
        }
        assertThat(sync(WorkUnitType.SYNC_CUTOVER).getFailureReason()).as("while writes go on").contains("Stop the writes");

        AtomicBoolean finished = new AtomicBoolean();
        status.set(null);
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(WorkUnitType.SYNC, finished), THREADS);
        writing.set(false);
        for (CompletableFuture<Void> writer : writers) {
            writer.get();
        }
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> status.get() != null && status.get().behindSeconds() == 0);
        finished.set(true);
        assertThat(syncing.get().getFailureReason()).contains("Cancelled");
        src.putItem(b -> b.tableName("items").item(item(5, "last")));
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        requireEqual();

        dst.putItem(b -> b.tableName("items").item(item(5, "other")));
        assertThat(sync(WorkUnitType.SYNC_CUTOVER).getFailureReason()).contains("1 items of table items are not the same");
        succeeds(sync(WorkUnitType.SYNC_STOP));
    }

    private CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            Random random = new Random(seed);
            for (int i = 0; writing.get(); i++) {
                int id = 1 + random.nextInt(1500);
                int round = i;
                pause(); // so that the sync keeps up on a slow machine
                Map<String, AttributeValue> key = Map.of("id", AttributeValue.fromN("" + id));
                switch (random.nextInt(5)) {
                    case 0 -> src.deleteItem(b -> b.tableName("items").key(key));
                    case 1 -> src.putItem(b -> b.tableName("items").item(item(id, seed + "-" + round)));
                    case 2 -> src.putItem(b -> b.tableName("pairs").item(pair(id, round % 7, seed + "-" + round)));
                    case 3 -> src.transactWriteItems(b -> b.transactItems(
                            t -> t.put(p -> p.tableName("items").item(item(id, round))),
                            t -> t.put(p -> p.tableName("pairs").item(pair(id, 1, round)))));
                    default -> src.updateItem(b -> b.tableName("items").key(key).updateExpression("ADD n :one REMOVE v")
                            .expressionAttributeValues(Map.of(":one", AttributeValue.fromN("1"))));
                }
            }
        }, THREADS);
    }

    private static void pause() {
        try {
            Thread.sleep(3);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void carriesValuesExactly() {
        succeeds(sync(WorkUnitType.SYNC_START));
        // Not an empty map in a list: the stream of DynamoDB Local has {} for it, without the type.
        SdkBytes bytes = SdkBytes.fromByteArray(new byte[] {0, -1});
        Map<String, AttributeValue> all = new TreeMap<>(Map.of("id", AttributeValue.fromN("-12345678901234567890.123456789"),
                "empty", AttributeValue.fromS(""), "none", AttributeValue.fromNul(true), "no", AttributeValue.fromBool(false),
                "raw", AttributeValue.fromB(bytes), "raws", AttributeValue.fromBs(List.of(bytes, SdkBytes.fromByteArray(new byte[] {1}))),
                "numbers", AttributeValue.fromNs(List.of("1", "1E+125", "-0.5")), "é.$x", AttributeValue.fromSs(List.of("b", "a")),
                "list", AttributeValue.fromL(List.of()), "map", AttributeValue.fromM(Map.of("in", AttributeValue.fromL(
                        List.of(AttributeValue.fromM(Map.of("x", AttributeValue.fromNul(true))), AttributeValue.fromN("1")))))));
        src.putItem(b -> b.tableName("items").item(all));
        for (int i = 1; i <= 30; i++) {
            Map<String, AttributeValue> large = item(i, StringUtils.repeat('x', 400 * 1024 - 20));
            src.putItem(b -> b.tableName("items").item(large));
        }
        src.putItem(b -> b.tableName("pairs").item(pair(1, 0, "")));
        succeeds(sync(WorkUnitType.SYNC_CUTOVER));
        requireEqual();
        assertThat(dst.getItem(b -> b.tableName("items").key(Map.of("id", all.get("id")))).item().get("map")).isEqualTo(all.get("map"));
    }

    @Test
    void refusesWhatItCannotKeepEqual() {
        create(src, "silent", false, null);
        create(src, "keysonly", false, StreamViewType.KEYS_ONLY);
        create(dst, "silent", false, null);
        create(dst, "keysonly", false, null);
        for (String table : List.of("silent", "keysonly")) {
            assertThat(start(table)).contains("Table " + table + " needs a stream on the source");
        }
        dst.deleteTable(b -> b.tableName("pairs"));
        create(dst, "pairs", false, null);
        assertThat(start("pairs")).contains("another primary key");
        dst.putItem(b -> b.tableName("items").item(item(1, "x")));
        assertThat(start("items")).contains("is not empty on the destination");
        dst.deleteItem(b -> b.tableName("items").key(Map.of("id", AttributeValue.fromN("1"))));

        assertThat(start("items")).isNull();
        String started = cursor.get();
        cursor.set(started.replaceAll("\"upTo\":\\d+", "\"upTo\":" + Instant.now().minus(Duration.ofHours(24)).toEpochMilli()));
        assertThat(connector.execute(unit(WorkUnitType.SYNC_CUTOVER).tableNames(List.of("items")).build(), params(new AtomicBoolean()))
                .getFailureReason()).contains("24 hours").contains("start over");
        cursor.set(started);
        src.deleteTable(b -> b.tableName("items"));
        create(src, "items", false, StreamViewType.NEW_IMAGE);
        assertThat(connector.execute(unit(WorkUnitType.SYNC).tableNames(List.of("items")).build(), params(new AtomicBoolean()))
                .getFailureReason()).contains("created again").contains("start over");
    }

    private String start(String table) {
        return connector.execute(unit(WorkUnitType.SYNC_START).tableNames(List.of(table)).build(), params(new AtomicBoolean())).getFailureReason();
    }

    /** With a stream that is made by hand, for what DynamoDB Local does not do. */
    @Test
    @Timeout(60)
    void followsShardsThatEndAndSplitInOrder() {
        HandMadeStream stream = new HandMadeStream();
        stream.add("old", null);
        stream.put("old", 1, "ended before the start");
        stream.shards.get("old").open = false;
        stream.add("a", "old");
        stream.put("a", 2, "first");
        DynamoDBLiveSync sync = new DynamoDBLiveSync(List.of("items"), src, stream.client(), failingSometimes(dst), Duration.ofMillis(1500));
        cursor.set(sync.start());
        assertThat(cursor.get()).contains("\"a\"").doesNotContain("old");
        dst.putItem(b -> b.tableName("items").item(item(1, "ended before the start"))); // as the copy does

        for (int i = 0; i < 40; i++) {
            stream.put("a", i % 10 + 1, "a" + i);
        }
        stream.shards.get("a").open = false;
        stream.add("b", "a");
        stream.add("c", "a");
        stream.add("d", "b");
        stream.shards.get("b").open = false;
        for (int i = 0; i < 40; i++) { // the same items go on in the children
            stream.put(i % 10 < 5 ? "b" : "c", i % 10 + 1, "b" + i);
        }
        for (int i = 0; i < 5; i++) {
            stream.put("d", i + 1, "d" + i);
        }
        stream.delete("d", 1);
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<Void> syncing = CompletableFuture.runAsync(() -> sync.follow(params(cancelled), false), THREADS);
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> cursor.get().contains("\"d\":\"0"));
        assertThat(cursor.get()).as("the first shard is forgotten when a child of it has ended").doesNotContain("\"a\":");
        cancelled.set(true);
        assertThatThrownBy(syncing::join).hasStackTraceContaining("Cancelled");

        stream.trimmed = stream.last(); // the last records that were applied are deleted meanwhile
        stream.put("c", 9, "after the restart");
        stream.put("d", 2, "after the restart");
        sync.follow(params(new AtomicBoolean()), true);
        requireEqual("items");

        stream.status = StreamStatus.DISABLED;
        assertThatThrownBy(() -> sync.follow(params(new AtomicBoolean()), true)).hasMessageContaining("turned off");
    }

    /** What the stream does not show in time must not be lost silently. */
    @Test
    void aCutoverFailsWhenAChangeIsMissing() {
        HandMadeStream stream = new HandMadeStream();
        stream.add("a", null);
        DynamoDBLiveSync sync = new DynamoDBLiveSync(List.of("items"), src, stream.client(), dst, Duration.ofMillis(500));
        cursor.set(sync.start());
        src.putItem(b -> b.tableName("items").item(item(1, "not in the stream yet")));
        assertThatThrownBy(() -> sync.follow(params(new AtomicBoolean()), true)).hasMessageContaining("At least 1 items of table items");
    }

    private final class HandMadeStream {
        private final class Part {
            private final String parent;
            private final List<Record> records = new ArrayList<>();
            private volatile boolean open = true;

            Part(String parent) {
                this.parent = parent;
            }
        }

        private final Map<String, Part> shards = new TreeMap<>();
        private final Map<String, Integer> reads = new ConcurrentHashMap<>();
        private volatile StreamStatus status = StreamStatus.ENABLED;
        /** AWS has deleted the records up to this one. */
        private volatile String trimmed = "";
        private int sequence;

        synchronized void add(String shard, String parent) {
            shards.put(shard, new Part(parent));
        }

        synchronized void put(String shard, int id, String value) {
            src.putItem(b -> b.tableName("items").item(item(id, value)));
            record(shard, OperationType.MODIFY, id, item(id, value));
        }

        synchronized void delete(String shard, int id) {
            src.deleteItem(b -> b.tableName("items").key(Map.of("id", AttributeValue.fromN("" + id))));
            record(shard, OperationType.REMOVE, id, null);
        }

        synchronized String last() {
            return String.format("%08d", sequence);
        }

        private void record(String shard, OperationType type, int id, Map<String, AttributeValue> image) {
            sequence++;
            String number = last();
            shards.get(shard).records.add(Record.builder().eventName(type).dynamodb(b -> b.keys(Map.of("id", AttributeValue.fromN("" + id)))
                    .newImage(image).sequenceNumber(number).approximateCreationDateTime(Instant.now())).build());
        }

        DynamoDbStreamsClient client() {
            return new DynamoDbStreamsClient() {
                @Override
                public DescribeStreamResponse describeStream(DescribeStreamRequest request) { // one shard a page
                    synchronized (HandMadeStream.this) {
                        List<String> left = shards.keySet().stream().filter(shard -> request.exclusiveStartShardId() == null
                                || shard.compareTo(request.exclusiveStartShardId()) > 0).toList();
                        Part part = shards.get(left.get(0));
                        Shard shard = Shard.builder().shardId(left.get(0)).parentShardId(part.parent)
                                .sequenceNumberRange(r -> r.startingSequenceNumber("0").endingSequenceNumber(part.open ? null : "9")).build();
                        return DescribeStreamResponse.builder().streamDescription(d -> d.tableName("items").streamStatus(status).shards(shard)
                                .lastEvaluatedShardId(left.size() > 1 ? shard.shardId() : null)).build();
                    }
                }

                @Override
                public GetShardIteratorResponse getShardIterator(GetShardIteratorRequest request) {
                    synchronized (HandMadeStream.this) {
                        List<Record> records = shards.get(request.shardId()).records;
                        String after = request.shardIteratorType() == ShardIteratorType.TRIM_HORIZON ? trimmed : request.sequenceNumber();
                        if (after.compareTo(trimmed) < 0) {
                            throw TrimmedDataAccessException.builder().message("trimmed").build();
                        }
                        int at = 0;
                        while (at < records.size() && records.get(at).dynamodb().sequenceNumber().compareTo(after) <= 0) {
                            at++;
                        }
                        return GetShardIteratorResponse.builder().shardIterator(request.shardId() + ":" + at).build();
                    }
                }

                @Override
                public GetRecordsResponse getRecords(GetRecordsRequest request) {
                    int read = reads.merge(request.shardIterator().split(":")[0], 1, Integer::sum);
                    if (read % 5 == 2) {
                        throw ExpiredIteratorException.builder().message("expired").build();
                    }
                    if (read < 30 && read % 7 == 4) { // a cutover needs some time without
                        throw SdkClientException.create("no connection");
                    }
                    synchronized (HandMadeStream.this) {
                        String[] at = request.shardIterator().split(":");
                        Part part = shards.get(at[0]);
                        int from = Integer.parseInt(at[1]);
                        int to = read % 3 == 1 ? from : Math.min(from + 7, part.records.size()); // empty before the end
                        return GetRecordsResponse.builder().records(part.records.subList(from, to))
                                .nextShardIterator(!part.open && to == part.records.size() ? null : at[0] + ":" + to).build();
                    }
                }

                @Override
                public String serviceName() {
                    return "dynamodb";
                }

                @Override
                public void close() {
                }
            };
        }
    }

    /** Writes only what is asked for a third time. */
    private static DynamoDbClient failingSometimes(DynamoDbClient client) {
        AtomicInteger asked = new AtomicInteger();
        return (DynamoDbClient) Proxy.newProxyInstance(DynamoDbClient.class.getClassLoader(), new Class<?>[] {DynamoDbClient.class}, (proxy, method, args) -> {
            if (method.isDefault() && args != null && args.length == 1 && args[0] instanceof Consumer<?>) {
                return InvocationHandler.invokeDefault(proxy, method, args);
            }
            if (args != null && args.length == 1 && args[0] instanceof BatchWriteItemRequest request) {
                switch (asked.getAndIncrement() % 3) {
                    case 0 -> throw DynamoDbException.builder().statusCode(400)
                            .awsErrorDetails(AwsErrorDetails.builder().errorCode("ThrottlingException").errorMessage("slow").build()).build();
                    case 1 -> {
                        return BatchWriteItemResponse.builder().unprocessedItems(request.requestItems()).build();
                    }
                    default -> { }
                }
            }
            try {
                return method.invoke(client, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    private void requireEqual(String... tables) {
        for (String table : tables.length == 0 ? TABLES : List.of(tables)) {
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
        return connector.execute(unit(type).build(), params(cancelled));
    }

    private DispatchParams params(AtomicBoolean cancelled) {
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
        return DispatchParams.builder().concurrency(1).resumeAfter(cursor.get()).cursorListener((reached, changes) -> cursor.set(reached))
                .syncListener(status::set).rateController(cancellable).build();
    }

    private static WorkUnit.WorkUnitBuilder unit(WorkUnitType type) {
        return WorkUnit.builder().operationId("op").tableNames(TABLES).type(type).sourceConnectionRef(FROM).destConnectionRef(TO);
    }

    private static void succeeds(WorkUnitResult result) {
        assertThat(result.getFailureReason()).isNull();
    }
}
