package io.laminarplatform.connector.redis;

import static org.assertj.core.api.Assertions.assertThat;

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
import io.lettuce.core.KillArgs;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.sync.RedisCommands;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Tag("testcontainers")
@Testcontainers
class RedisLiveSyncTest {

    @Container
    static final GenericContainer<?> SOURCE = redis("redis:6.2-alpine");
    @Container
    static final GenericContainer<?> DEST = redis("redis:7-alpine");
    @Container
    static final GenericContainer<?> OLD = redis("redis:5-alpine");
    private static final CredentialResolver<RedisCredentials> LOGIN = ref -> new RedisCredentials(null, "pw");
    private static final Executor THREADS = Executors.newCachedThreadPool();

    private static RedisClient client;
    private static RedisCommands<String, String> source;
    private static RedisCommands<String, String> dest;
    private static TargetRegistry targets;
    private static RedisConnector connector;
    private final AtomicReference<SyncStatus> status = new AtomicReference<>();
    private List<String> prefixes = List.of("*");

    private static GenericContainer<?> redis(String image) {
        return new GenericContainer<>(image).withExposedPorts(6379).withCommand("redis-server --requirepass pw");
    }

    @BeforeAll
    static void connect() {
        client = RedisClient.create();
        source = commands();
        dest = client.connect(uri(DEST)).sync();
        targets = new TargetRegistry();
        Map.of("src", SOURCE, "dst", DEST, "old", OLD).forEach((id, redis) ->
                targets.register(Target.builder().targetId(id).connectorType("REDIS").credentialRef("ref")
                        .connectionConfig(Map.of("host", redis.getHost(), "port", String.valueOf(redis.getFirstMappedPort()), "tls", "false")).build()));
        connector = new RedisConnector(targets, LOGIN, new ConnectorRegistry());
    }

    private static RedisURI uri(GenericContainer<?> redis) {
        return RedisURI.create("redis://:pw@" + redis.getHost() + ":" + redis.getFirstMappedPort());
    }

    private static RedisCommands<String, String> commands() {
        return client.connect(uri(SOURCE)).sync();
    }

    @AfterAll
    static void close() {
        client.shutdown();
    }

    @BeforeEach
    void empty() {
        source.flushall();
        dest.flushall();
    }

    @Test
    void everyChangeMadeDuringTheCopyAndTheSyncArrives() throws Exception {
        for (int i = 0; i < 5000; i++) {
            source.set("k:" + i, "v");
        }
        LaminarConnector isolated = new IsolatedConnector(new IsolatedConnector.Code(RedisConnector.class.getName(), null),
                targets, LOGIN, new IsolatedConnector.Limits("256m", false, Duration.ofMinutes(5), Duration.ofSeconds(20), List.of()));
        AtomicBoolean writing = new AtomicBoolean(true);
        List<CompletableFuture<Void>> writers = IntStream.range(1, 4).mapToObj(seed -> writer(seed, writing)).toList();
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        succeeds(connector.execute(unit(WorkUnitType.COPY).tableName("*").build(), DispatchParams.builder().concurrency(4).build()));
        for (int i = 0; i < 2; i++) { // killed without notice each time
            AtomicBoolean cancelled = new AtomicBoolean();
            CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(isolated, WorkUnitType.SYNC, cancelled), THREADS);
            Thread.sleep(4000);
            cancelled.set(true);
            assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        }
        assertThat(sync(connector, WorkUnitType.SYNC_CUTOVER).getFailureReason()).as("while writes go on").contains("Stop the writes");

        status.set(null);
        AtomicBoolean finished = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, finished), THREADS);
        awaitSync();
        writing.set(false);
        for (CompletableFuture<Void> writer : writers) {
            writer.get();
        }
        // Without a cutover, whose comparison would hide a change that was missed.
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(this::requireEqual);
        finished.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
        source.set("k:1", "last");
        succeeds(sync(isolated, WorkUnitType.SYNC_CUTOVER));
        assertThat(dest.get("k:1")).isEqualTo("last");
        requireEqual();
        succeeds(sync(connector, WorkUnitType.SYNC_STOP));
    }

    private CompletableFuture<Void> writer(int seed, AtomicBoolean writing) {
        return CompletableFuture.runAsync(() -> {
            RedisCommands<String, String> redis = commands();
            Random random = new Random(seed);
            for (int i = 0; writing.get(); i++) {
                String n = ":" + random.nextInt(300);
                switch (random.nextInt(12)) {
                    case 0 -> redis.del("k" + n, "h" + n);
                    case 1 -> redis.hset("h" + n, "f" + random.nextInt(200), "v" + i);
                    case 2 -> redis.rpush("l" + n, "v" + i);
                    case 3 -> redis.lpop("l" + n);
                    case 4 -> redis.zadd("z" + n, i, "m" + random.nextInt(9));
                    case 5 -> redis.sadd("s" + n, "m" + random.nextInt(900));
                    case 6 -> redis.xadd("x" + n, Map.of("i", "" + i));
                    case 7 -> redis.psetex("short" + n, 300, "v" + i);
                    case 8 -> redis.expire("k" + n, 9000);
                    case 9 -> redis.persist("k" + n);
                    case 10 -> redis.incr("c" + n);
                    default -> redis.set("k:" + random.nextInt(6000), "v" + i);
                }
            }
        }, THREADS);
    }

    @Test
    void findsWhatChangedWithoutAConnectionAndFollowsAFlush() throws Exception {
        source.set("gone", "1");
        source.setex("same", 9000, "1");
        AtomicBoolean finished = new AtomicBoolean();
        CompletableFuture<WorkUnitResult> syncing = CompletableFuture.supplyAsync(() -> sync(connector, WorkUnitType.SYNC, finished), THREADS);
        awaitSync();
        assertThat(dest.keys("*")).containsExactlyInAnyOrder("gone", "same");
        source.multi(); // at once, so that no connection sees the changes
        source.clientKill(KillArgs.Builder.typeNormal().skipme());
        source.del("gone");
        source.set("new", "1");
        source.expire("same", 100);
        source.exec();
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(dest.keys("*")).containsExactlyInAnyOrder("new", "same");
            assertThat(dest.ttl("same")).isLessThan(101);
        });
        source.multi();
        source.flushall();
        source.set("after", "1");
        source.exec();
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(dest.keys("*")).containsExactly("after"));
        finished.set(true);
        assertThat(syncing.get().getFailureReason()).isEqualTo("Cancelled");
    }

    @Test
    void followsOnlyItsPrefixes() {
        prefixes = List.of("a[1]:", "b:");
        source.mset(Map.of("a[1]:x", "1", "a1:x", "1", "b:x", "1"));
        dest.set("c:mine", "1");
        succeeds(sync(connector, WorkUnitType.SYNC_START));
        succeeds(sync(connector, WorkUnitType.SYNC_CUTOVER));
        assertThat(dest.keys("*")).containsExactlyInAnyOrder("a[1]:x", "b:x", "c:mine");

        prefixes = List.of("b:", "b:x");
        assertThat(sync(connector, WorkUnitType.SYNC_START).getFailureReason()).contains("none begins with another");
    }

    @Test
    void refusesAFilledDestinationAndASourceThatCannotTellWhatChanges() {
        dest.set("mine", "1");
        assertThat(sync(connector, WorkUnitType.SYNC_START).getFailureReason()).contains("already has keys for *");
        WorkUnitResult old = connector.execute(unit(WorkUnitType.SYNC_START).sourceConnectionRef("old").build(), DispatchParams.builder().concurrency(1).build());
        assertThat(old.getFailureReason()).contains("Redis 6 or later");
    }

    private void awaitSync() {
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> status.get() != null && status.get().behindSeconds() <= 2);
    }

    private void requireEqual() {
        WorkUnitResult compared = connector.execute(unit(WorkUnitType.VALIDATE).tableName("*").checksum(true).build(), null);
        assertThat(compared.getFailureReason()).isNull();
        assertThat(compared.getItemsDiffering()).isZero();
        assertThat(compared.getSourceCount()).isPositive();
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

    private WorkUnit.WorkUnitBuilder unit(WorkUnitType type) {
        return WorkUnit.builder().operationId("op").tableNames(prefixes).type(type).sourceConnectionRef("src").destConnectionRef("dst");
    }

    private static void succeeds(WorkUnitResult result) {
        assertThat(result.getFailureReason()).isNull();
    }
}
