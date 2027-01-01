package io.laminarplatform.connector.redis;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.sync.RedisCommands;

@Tag("testcontainers")
@Testcontainers
class RedisConnectorTest {

    @Container
    static final GenericContainer<?> SOURCE = redis();
    @Container
    static final GenericContainer<?> DEST = redis();
    @Container
    static final GenericContainer<?> CLUSTER = redis("--cluster-enabled", "yes");

    private static RedisClient client;
    private static RedisCommands<String, String> source;
    private static RedisCommands<String, String> dest;
    private static RedisConnector connector;

    private static GenericContainer<?> redis(String... args) {
        return new GenericContainer<>("redis:7-alpine").withExposedPorts(6379)
                .withCommand("redis-server --requirepass pw " + String.join(" ", args));
    }

    @BeforeAll
    static void setUp() {
        client = RedisClient.create();
        source = commands(SOURCE);
        dest = commands(DEST);
        TargetRegistry targets = new TargetRegistry();
        Map.of("src", SOURCE, "dst", DEST, "cluster", CLUSTER).forEach((id, redis) ->
                targets.register(Target.builder().targetId(id).connectorType("REDIS").credentialRef("ref")
                        .connectionConfig(Map.of("host", redis.getHost(), "port", String.valueOf(redis.getFirstMappedPort()),
                                "tls", "false")).build()));
        connector = new RedisConnector(targets, ref -> new RedisCredentials("default", "pw"), new ConnectorRegistry());
    }

    private static RedisCommands<String, String> commands(GenericContainer<?> redis) {
        return client.connect(RedisURI.create(
                "redis://:pw@" + redis.getHost() + ":" + redis.getFirstMappedPort())).sync();
    }

    @AfterAll
    static void tearDown() {
        client.shutdown();
    }

    @BeforeEach
    void empty() {
        source.flushall();
        dest.flushall();
    }

    @Test
    void copiesEveryKindOfKeyWithItsExpiryAndCanBeRunAgain() {
        for (int i = 0; i < 2_000; i++) {
            source.set("k:" + i, "v" + i);
        }
        source.hset("hash", Map.of("a", "1", "b", "2"));
        source.rpush("list", "x", "y", "x");
        source.zadd("scores", 1.5, "one");
        source.sadd("tags", IntStream.range(0, 600).mapToObj(i -> "tag" + i).toArray(String[]::new));
        source.xadd("events", Map.of("kind", "made"));
        source.setex("session", 500, "short-lived");
        dest.set("k:7", "already here");

        assertThat(copy("src", "*").getFailureReason()).isNull();
        assertThat(copy("src", "*").getFailureReason()).isNull();

        WorkUnitResult counts = connector.execute(unit(WorkUnitType.VALIDATE, "src", "*"), null);
        assertThat(counts.getSourceCount()).isEqualTo(2_006);
        assertThat(counts.getDestCount()).isEqualTo(2_006);
        assertThat(dest.get("k:1999")).isEqualTo("v1999");
        assertThat(dest.get("k:7")).isEqualTo("already here");
        assertThat(dest.hgetall("hash")).isEqualTo(Map.of("a", "1", "b", "2"));
        assertThat(dest.lrange("list", 0, -1)).containsExactly("x", "y", "x");
        assertThat(dest.zscore("scores", "one")).isEqualTo(1.5);
        assertThat(dest.ttl("session")).isBetween(400L, 500L);
        assertThat(dest.ttl("hash")).isEqualTo(-1);

        assertThat(differing()).isEqualTo(1); // k:7
        dest.set("k:7", "v7");
        assertThat(differing()).isZero();
        Map<String, Runnable> changes = Map.of(
                "a field", () -> dest.hset("hash", "a", "2"),
                "list order", () -> dest.lset("list", 2, "y"),
                "a score", () -> dest.zadd("scores", 1.6, "one"),
                "a member", () -> dest.srem("tags", "tag5"),
                "a stream entry", () -> dest.xtrim("events", 0),
                "an expiry", () -> dest.persist("session"));
        changes.values().forEach(Runnable::run);
        assertThat(differing()).isBetween(3L, 6L); // a lower bound
        for (Map.Entry<String, Runnable> change : changes.entrySet()) {
            dest.flushall();
            copy("src", "*");
            assertThat(differing()).isZero();
            change.getValue().run();
            assertThat(differing()).as(change.getKey()).isEqualTo(1);
        }
    }

    private static Long differing() {
        return connector.execute(unit(WorkUnitType.VALIDATE, "src", "*").toBuilder().checksum(true).build(), null).getItemsDiffering();
    }

    @Test
    void keysThatExpireWhileTheyAreCountedAreNotMissing() {
        source.mset(Map.of("a", "1", "b", "1"));
        source.setex("lost", 500, "1");
        source.psetex("nearly expired", 1_900, "1"); // and already gone on the other side
        dest.set("a", "1");
        dest.setex("lost", 500, "1");

        WorkUnitResult counts = connector.execute(unit(WorkUnitType.VALIDATE, "src", "*"), null);
        assertThat(List.of(counts.getSourceCount(), counts.getDestCount())).containsExactly(3L, 2L); // b is missing
        dest.set("b", "1");
        source.psetex("nearly expired", 1_900, "1");
        assertThat(connector.execute(unit(WorkUnitType.VALIDATE, "src", "*"), null).isValidationMismatch()).isFalse();
        dest.del("lost");
        source.psetex("nearly expired", 1_900, "1");
        assertThat(connector.execute(unit(WorkUnitType.VALIDATE, "src", "*"), null).isValidationMismatch()).isTrue();
    }

    @Test
    void aPrefixIsTakenLiterally() {
        source.set("a[1]:x", "yes");
        source.set("a1:x", "no");

        copy("src", "a[1]:");

        assertThat(dest.keys("*")).containsExactly("a[1]:x");
        assertThat(connector.execute(unit(WorkUnitType.VALIDATE, "src", "a[1]:"), null).getSourceCount()).isEqualTo(1);
    }

    @Test
    void refusesAClusterRatherThanCopyOneNodesShareOfTheKeys() {
        WorkUnitResult result = copy("cluster", "*");

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(result.getFailureReason()).contains("Cluster is not supported");
    }

    @Test
    void aDestinationThatIsOutOfMemoryFailsTheCopy() {
        source.set("k", "v".repeat(10_000));
        dest.configSet("maxmemory", "1");
        try {
            WorkUnitResult result = copy("src", "*");

            assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
            assertThat(result.getFailureReason()).contains("OOM");
        } finally {
            dest.configSet("maxmemory", "0");
        }
    }

    private static WorkUnitResult copy(String from, String prefix) {
        return connector.execute(unit(WorkUnitType.COPY, from, prefix), DispatchParams.builder().concurrency(4).build());
    }

    private static WorkUnit unit(WorkUnitType type, String from, String prefix) {
        return WorkUnit.builder().operationId("op").tableName(prefix).type(type)
                .sourceConnectionRef(from).destConnectionRef("dst").build();
    }

    @Test
    void healthFollowsTheTargetLastUsed() {
        copy("src", "*");

        assertThat(connector.healthCheck()).isEqualTo(HealthStatus.builder().healthy(true).detail("Connected").build());
        assertThat(connector.readTelemetry()).isEmpty(); // not a replica
    }
}
