package io.laminarplatform.connector.redis;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.KeyScanCursor;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.RestoreArgs;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;
import io.lettuce.core.ScoredValue;
import io.lettuce.core.StreamMessage;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.stereotype.Component;

/**
 * Copies keys of any type with DUMP and RESTORE. Redis has no tables, so the table name is a key
 * prefix ("orders:"), or * for the whole database. The destination must be able to load the source's
 * DUMP format, which in practice means the same or a newer Redis version.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "REDIS";
    static final String ALL_KEYS = "*";
    private static final String REPLICATION_RESET_ACTION = "REPLICATION_RESET";
    private static final Pattern MASTER_OFFSET = Pattern.compile("master_repl_offset:(\\d+)");
    private static final Pattern SLAVE_OFFSET = Pattern.compile("slave_repl_offset:(\\d+)");
    private static final int BATCH_KEYS = 25;
    private static final int SCAN_PAGE = 500;
    private static final int COMMAND_TIMEOUT_SECONDS = 60;
    /** How far apart the same key may expire on the two sides, which are not asked at the same moment. */
    static final long SAME_TTL_MS = 2_000;
    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<RedisCredentials> credentialResolver;
    private final ConnectorRegistry connectorRegistry;

    private volatile Target lastUsed;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportsOutOfBandTelemetry(true)
                .migrationModes(List.of(MigrationMode.ITEM_COPY, MigrationMode.LIVE_SYNC))
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(25)
                .supportedRemediationActions(List.of(
                        // TIER_2: it detaches a replica for good, so it needs a PolicyEngine grant.
                        RemediationAction.builder().actionName(REPLICATION_RESET_ACTION).tier(ReversibilityTier.TIER_2).build()))
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE), Set.of(REPLICATION_RESET_ACTION), 25);

    @Override
    public CapabilityManifest capabilityManifest() {
        return MANIFEST;
    }

    @Override
    public HealthStatus healthCheck() {
        Target target = lastUsed;
        if (target == null) {
            return HealthStatus.builder().healthy(true).detail("RedisConnector: no target used yet").build();
        }
        try (Session session = connect(target)) {
            session.connection().sync().ping();
            return HealthStatus.builder().healthy(true).detail("Connected").build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    /** How many bytes a replica is behind its primary, a stand-in for lag rather than milliseconds. */
    @Override
    public Optional<TelemetrySample> readTelemetry() {
        Target target = lastUsed;
        if (target == null) {
            return Optional.empty();
        }
        try (Session session = connect(target)) {
            String info = session.connection().sync().info("replication");
            Matcher primary = MASTER_OFFSET.matcher(info);
            Matcher replica = SLAVE_OFFSET.matcher(info);
            return primary.find() && replica.find()
                    ? Optional.of(TelemetrySample.builder().capturedAt(Instant.now())
                            .feedDelayMs(Math.max(0, Long.parseLong(primary.group(1)) - Long.parseLong(replica.group(1)))).build())
                    : Optional.empty();
        } catch (RuntimeException e) {
            log.warn("Cannot read Redis replication lag: {}", e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                case COPY -> doCopy(unit, params);
                case SYNC_START -> {
                    liveSync(unit, params).check();
                    yield SYNCED;
                }
                case SYNC, SYNC_CUTOVER -> {
                    liveSync(unit, params).follow(unit.getType() == WorkUnitType.SYNC_CUTOVER);
                    yield SYNCED;
                }
                case SYNC_STOP -> SYNCED; // the source keeps nothing for a sync
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for keys {} (operation {}): {}",
                    unit.getType(), ObjectUtils.defaultIfNull(unit.getTableName(), unit.getTableNames()), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    /**
     * A key that already exists at the destination is left alone, so an interrupted copy can be run
     * again. It starts from the first key: a SCAN position means nothing once the server restarts.
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        RateController controller = params.controller();
        try (Session source = connect(unit.getSourceConnectionRef()); Session dest = connect(unit.getDestConnectionRef())) {
            controller.onSourceDescribed(source.connection().sync().dbsize(), 0);
            AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(new KeyIterator(source, unit.getTableName()), BATCH_KEYS,
                    keys -> copyKeys(source, dest, keys), controller, 1);
            log.info("COPY of keys {} (operation {}): {} keys, {} writes", unit.getTableName(), unit.getOperationId(),
                    result.getItemsWritten(), result.getOpsIssued());
            return result.toWorkUnitResult();
        }
    }

    private RedisLiveSync liveSync(WorkUnit unit, DispatchParams params) {
        return new RedisLiveSync(() -> connectOnce(unit.getSourceConnectionRef()), () -> connectOnce(unit.getDestConnectionRef()), unit.getTableNames(), params);
    }

    // shortcut: a value is held in memory whole; copy huge collections piecewise if one ever exhausts the heap.
    private static List<byte[]> copyKeys(Session source, Session dest, List<byte[]> keys) {
        List<RedisFuture<byte[]>> dumps = new ArrayList<>();
        List<RedisFuture<Long>> ttls = new ArrayList<>();
        for (byte[] key : keys) {
            dumps.add(source.connection().async().dump(key));
            ttls.add(source.connection().async().pttl(key));
        }
        List<RedisFuture<String>> restores = new ArrayList<>();
        for (int i = 0; i < keys.size(); i++) {
            byte[] value = await(dumps.get(i));
            long ttlMs = await(ttls.get(i));
            if (value == null || ttlMs == -2) {
                continue; // expired or deleted since the scan
            }
            restores.add(dest.connection().async().restore(keys.get(i), value, lifetime(ttlMs)));
        }
        for (RedisFuture<String> restore : restores) {
            try {
                await(restore);
            } catch (IllegalStateException e) {
                if (!StringUtils.startsWith(e.getMessage(), "BUSYKEY")) {
                    throw e;
                }
            }
        }
        return List.of();
    }

    /** RESTORE reads 0 as "never expires", which is what PTTL calls -1. */
    static RestoreArgs lifetime(long ttlMs) {
        return RestoreArgs.Builder.ttl(ttlMs == -1 ? 0 : Math.max(1, ttlMs));
    }

    static <T> T await(RedisFuture<T> future) {
        try {
            return future.get(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for Redis", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(e.getCause().getMessage(), e.getCause());
        } catch (TimeoutException e) {
            throw new IllegalStateException("Redis did not answer within " + COMMAND_TIMEOUT_SECONDS + " s", e);
        }
    }

    private WorkUnitResult doRemediate(WorkUnit unit) {
        Validate.isTrue(REPLICATION_RESET_ACTION.equals(unit.getAction()), "Unsupported remediation action: %s", unit.getAction());
        try (Session session = connect(unit.getSourceConnectionRef())) {
            session.connection().sync().replicaofNoOne();
        }
        log.info("REPLICATION_RESET ran on {}", unit.getSourceConnectionRef());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        if (unit.isChecksum()) {
            return WorkUnitResult.compared(digest(unit.getSourceConnectionRef(), unit.getTableName()),
                    digest(unit.getDestConnectionRef(), unit.getTableName()));
        }
        long sourceCount = keyCount(unit.getSourceConnectionRef(), unit.getTableName());
        long destCount = keyCount(unit.getDestConnectionRef(), unit.getTableName());
        if (sourceCount != destCount) { // perhaps only because keys expired between the two counts
            try (Session source = connect(unit.getSourceConnectionRef()); Session dest = connect(unit.getDestConnectionRef())) {
                Set<ByteBuffer> here = keys(source, unit.getTableName());
                Set<ByteBuffer> there = keys(dest, unit.getTableName());
                long both = here.stream().filter(there::contains).count();
                sourceCount = both + missing(here, there, source, dest);
                destCount = both + missing(there, here, dest, source);
            }
        }
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).sourceCount(sourceCount).destCount(destCount)
                .validationMismatch(sourceCount != destCount).build();
    }

    /** How many keys one side has and the other lacks, leaving out those that expire about now. */
    private static long missing(Set<ByteBuffer> keys, Set<ByteBuffer> others, Session side, Session other) {
        long missing = 0;
        for (ByteBuffer key : keys) {
            if (!others.contains(key) && other.connection().sync().exists(key.array()) == 0) {
                long ttlMs = side.connection().sync().pttl(key.array());
                missing += ttlMs == -1 || ttlMs > SAME_TTL_MS ? 1 : 0;
            }
        }
        return missing;
    }

    /**
     * Compares values, and whether a key expires but not when. DUMP would be simpler, but its bytes depend
     * on the Redis version and on the order a set happens to be stored in.
     */
    private ContentDigest digest(String connectionRef, String prefix) {
        ContentDigest digest = new ContentDigest();
        try (Session session = connect(connectionRef)) {
            RedisAsyncCommands<byte[], byte[]> redis = session.connection().async();
            List<ByteBuffer> keys = List.copyOf(keys(session, prefix));
            for (int from = 0; from < keys.size(); from += SCAN_PAGE) {
                List<ByteBuffer> page = keys.subList(from, Math.min(from + SCAN_PAGE, keys.size()));
                List<RedisFuture<String>> types = page.stream().map(key -> redis.type(key.array())).toList();
                List<RedisFuture<Long>> ttls = page.stream().map(key -> redis.pttl(key.array())).toList();
                List<RedisFuture<?>> values = new ArrayList<>();
                for (int i = 0; i < page.size(); i++) {
                    values.add(read(redis, await(types.get(i)), page.get(i).array()));
                }
                for (int i = 0; i < page.size(); i++) {
                    long ttl = await(ttls.get(i));
                    if (values.get(i) == null || ttl == -2) {
                        continue; // expired or deleted since the scan
                    }
                    digest.add(page.get(i).array()).add(await(types.get(i))).add(ttl == -1 ? "kept" : "expires");
                    addValue(digest, await(values.get(i)));
                    digest.endItem();
                }
            }
        }
        return digest;
    }

    private static RedisFuture<?> read(RedisAsyncCommands<byte[], byte[]> redis, String type, byte[] key) {
        return switch (type) {
            case "none" -> null;
            case "string" -> redis.get(key);
            case "list" -> redis.lrange(key, 0, -1);
            case "set" -> redis.smembers(key);
            case "hash" -> redis.hgetall(key);
            case "zset" -> redis.zrangeWithScores(key, 0, -1);
            case "stream" -> redis.xrange(key, Range.unbounded());
            default -> throw new IllegalStateException("Cannot compare Redis values of type " + type);
        };
    }

    private static void addValue(ContentDigest digest, Object value) {
        if (value == null || value instanceof byte[]) {
            digest.add((byte[]) value);
        } else if (value instanceof Set<?> members) { // sets and hashes come in no fixed order
            digest.add("set " + members.size());
            members.stream().map(byte[].class::cast).sorted(Arrays::compareUnsigned).forEach(digest::add);
        } else if (value instanceof Map<?, ?> fields) {
            digest.add("map " + fields.size());
            fields.entrySet().stream().sorted((a, b) -> Arrays.compareUnsigned((byte[]) a.getKey(), (byte[]) b.getKey()))
                    .forEach(field -> digest.add((byte[]) field.getKey()).add((byte[]) field.getValue()));
        } else if (value instanceof List<?> elements) {
            digest.add("list " + elements.size());
            elements.forEach(element -> addValue(digest, element));
        } else if (value instanceof ScoredValue<?> member) {
            digest.add((byte[]) member.getValue()).add(String.valueOf(member.getScore()));
        } else if (value instanceof StreamMessage<?, ?> message) {
            digest.add(message.getId());
            addValue(digest, message.getBody());
        } else {
            throw new IllegalStateException("Cannot compare a Redis " + value.getClass().getSimpleName());
        }
    }

    private long keyCount(String connectionRef, String prefix) {
        try (Session session = connect(connectionRef)) {
            if (ALL_KEYS.equals(prefix)) {
                return session.connection().sync().dbsize();
            }
            return keys(session, prefix).size();
        }
    }

    // SCAN may return a key twice. shortcut: holds every key name in memory; sample when a prefix outgrows it.
    private static Set<ByteBuffer> keys(Session session, String prefix) {
        Set<ByteBuffer> keys = new HashSet<>();
        new KeyIterator(session, prefix).forEachRemaining(key -> keys.add(ByteBuffer.wrap(key)));
        return keys;
    }

    private Session connect(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        lastUsed = target;
        return connect(target);
    }

    private Session connect(Target target) {
        return connect(target, true);
    }

    /** Fails once the connection is lost, because what the server did meanwhile is unknown. */
    private Session connectOnce(String connectionRef) {
        return connect(targetRegistry.require(connectionRef), false);
    }

    private Session connect(Target target, boolean reconnect) {
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        RedisCredentials credentials = credentialResolver.resolve(target.getCredentialRef());
        RedisURI.Builder uri = RedisURI.builder()
                .withHost(Validate.notBlank(config.get("host"), "Redis host is required"))
                .withPort(Integer.parseInt(StringUtils.defaultIfBlank(config.get("port"), "6379")))
                .withDatabase(Integer.parseInt(StringUtils.defaultIfBlank(config.get("database"), "0")))
                .withSsl(!"false".equalsIgnoreCase(config.get("tls")));
        if (StringUtils.isNotBlank(credentials.getPassword())) {
            char[] password = credentials.getPassword().toCharArray();
            if (StringUtils.isBlank(credentials.getUsername())) {
                uri.withPassword(password); // before Redis 6 there are no user names, and giving one is an error
            } else {
                uri.withAuthentication(credentials.getUsername(), password);
            }
        }
        RedisClient client = RedisClient.create(uri.build());
        client.setOptions(ClientOptions.builder().autoReconnect(reconnect).build());
        try {
            Session session = new Session(client, client.connect(ByteArrayCodec.INSTANCE));
            // One node of a cluster holds only some of the keys, so the copy would silently miss the rest.
            Validate.isTrue(!session.connection().sync().info("cluster").contains("cluster_enabled:1"),
                    "Redis Cluster is not supported yet");
            return session;
        } catch (RuntimeException e) {
            client.shutdown();
            throw e;
        }
    }

    /** Closing the connection alone leaves the client's threads running. */
    record Session(RedisClient client, StatefulRedisConnection<byte[], byte[]> connection) implements AutoCloseable {
        @Override
        public void close() {
            connection.close();
            client.shutdown();
        }
    }

    /** The keys under a prefix, a SCAN page at a time. */
    static final class KeyIterator implements Iterator<byte[]> {
        private final Session session;
        private final ScanArgs args;
        private ScanCursor cursor = ScanCursor.INITIAL;
        private Iterator<byte[]> page = Collections.emptyIterator();

        KeyIterator(Session session, String prefix) {
            this.session = session;
            Validate.notBlank(prefix, "A key prefix is required, or * for every key");
            String pattern = ALL_KEYS.equals(prefix) ? ALL_KEYS : prefix.replaceAll("([\\\\*?\\[\\]])", "\\\\$1") + "*";
            this.args = ScanArgs.Builder.limit(SCAN_PAGE).match(pattern, StandardCharsets.UTF_8);
        }

        @Override
        public boolean hasNext() {
            while (!page.hasNext() && !cursor.isFinished()) {
                KeyScanCursor<byte[]> next = session.connection().sync().scan(cursor, args);
                cursor = next;
                page = next.getKeys().iterator();
            }
            return page.hasNext();
        }

        @Override
        public byte[] next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return page.next();
        }
    }
}
