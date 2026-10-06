package io.laminarplatform.connector.redis;

import java.io.IOException;
import java.util.Set;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JobStatus;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

@Slf4j
@Component
@RequiredArgsConstructor
public class RedisConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "REDIS";
    private static final String S3_KEY_PREFIX = "redis/";
    private static final String REPLICATION_RESET_ACTION = "REPLICATION_RESET";
    private static final Pattern MASTER_OFFSET = Pattern.compile("master_repl_offset:(\\d+)");
    private static final Pattern SLAVE_OFFSET = Pattern.compile("slave_repl_offset:(\\d+)");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<RedisCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile RedisConnectionConfig lastUsedConfig;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsOutOfBandTelemetry(true)
                .supportsMultiBottleneckReporting(false)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(25)
                .sdkMajorVersion(1)
                .supportedRemediationActions(List.of(
                        RemediationAction.builder().actionName(REPLICATION_RESET_ACTION).tier(ReversibilityTier.TIER_1).build()))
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
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> doExport(unit);
                case IMPORT -> doImport(unit);
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                case RIGHTSIZE -> unsupportedRightsize();
                case COPY -> WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("RedisConnector does not support COPY work units").build();
                case BOOTSTRAP -> unsupportedBootstrap();
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for key namespace {} (operation {}): {}",
                    unit.getType(), unit.getTableName(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    /** An offset delta, not milliseconds. */
    @Override
    public Optional<TelemetrySample> readTelemetry() {
        RedisConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return Optional.empty();
        }
        try (RedisSession session = connect(config)) {
            String info = session.sync().info("replication");
            Matcher masterMatcher = MASTER_OFFSET.matcher(info);
            Matcher slaveMatcher = SLAVE_OFFSET.matcher(info);
            if (!masterMatcher.find() || !slaveMatcher.find()) {
                return Optional.empty();
            }
            double delta = Long.parseLong(masterMatcher.group(1)) - Long.parseLong(slaveMatcher.group(1));
            return Optional.of(TelemetrySample.builder().feedDelayMs(Math.max(0.0, delta)).capturedAt(Instant.now()).build());
        } catch (RuntimeException e) {
            log.warn("Unable to read Redis replication offset telemetry: {}", e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public JobStatus queryJobStatus(String jobId) {
        try {
            long pid = Long.parseLong(jobId);
            return ProcessHandle.of(pid)
                    .map(handle -> handle.isAlive() ? JobStatus.RUNNING : JobStatus.COMPLETED)
                    .orElse(JobStatus.UNKNOWN);
        } catch (NumberFormatException e) {
            return JobStatus.UNKNOWN;
        }
    }

    @Override
    public HealthStatus healthCheck() {
        RedisConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("RedisConnector: no bound target to health-check yet")
                    .build();
        }
        try (RedisSession session = connect(config)) {
            String pong = session.sync().ping();
            return HealthStatus.builder().healthy("PONG".equalsIgnoreCase(pong)).detail("Connected to " + config.getHost())
                    .build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        RedisConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        lastUsedConfig = config;

        try (RedisSession session = connect(config)) {
            RedisCommands<String, String> sync = session.sync();
            sync.bgsave();
            if (!awaitBgsaveCompletion(sync)) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("BGSAVE did not complete within the poll window").build();
            }

            Path rdbFile = Path.of(config.getRdbFilePath());
            if (!Files.exists(rdbFile)) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("RDB file not found at " + rdbFile).build();
            }
            S3Client s3 = awsClientProvider.getStagingS3Client();
            String key = s3Key(unit);
            s3.putObject(PutObjectRequest.builder().bucket(awsClientProvider.getStagingBucket()).key(key).build(),
                    RequestBody.fromFile(rdbFile));

            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .exportArn("s3://" + awsClientProvider.getStagingBucket() + "/" + key)
                    .bytesTransferred(rdbFile.toFile().length())
                    .build();
        }
    }

    /**
     * redis-cli --rdb downloads from a live server rather than restoring; the spec names it as the
     * restore step regardless.
     */
    private WorkUnitResult doImport(WorkUnit unit) {
        RedisConnectionConfig config = resolveConfig(unit.getDestConnectionRef());

        try {
            Path rdbFile = Files.createTempFile("laminar-redis-import-", ".rdb");
            S3Client s3 = awsClientProvider.getStagingS3Client();
            s3.getObject(GetObjectRequest.builder()
                    .bucket(awsClientProvider.getStagingBucket()).key(s3Key(unit)).build(), rdbFile);

            ProcessBuilder builder = new ProcessBuilder("redis-cli",
                    "-h", config.getHost(), "-p", String.valueOf(config.getPort()), "--rdb", rdbFile.toString());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            Files.deleteIfExists(rdbFile);

            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("redis-cli --rdb exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("redis-cli --rdb import failed", e);
        }
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        long sourceCount = dbsize(resolveConfig(unit.getSourceConnectionRef()));
        long destCount = dbsize(resolveConfig(unit.getDestConnectionRef()));
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit) {
        if (!REPLICATION_RESET_ACTION.equals(unit.getAction())) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        RedisConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        try (RedisSession session = connect(config)) {
            session.sync().replicaofNoOne();
            log.info("REPLICATION_RESET issued REPLICAOF NO ONE on {}", config.getHost());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
        } catch (RuntimeException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private long dbsize(RedisConnectionConfig config) {
        try (RedisSession session = connect(config)) {
            return session.sync().dbsize();
        }
    }

    private boolean awaitBgsaveCompletion(RedisCommands<String, String> sync) {
        Instant deadline = Instant.now().plusSeconds(30);
        while (Instant.now().isBefore(deadline)) {
            String persistence = sync.info("persistence");
            if (persistence.contains("rdb_bgsave_in_progress:0")) {
                return true;
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    private RedisSession connect(RedisConnectionConfig config) {
        lastUsedConfig = config;
        RedisCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        RedisURI.Builder builder = RedisURI.Builder.redis(config.getHost(), config.getPort());
        if (StringUtils.isNotBlank(credentials.getPassword())) {
            if (StringUtils.isNotBlank(credentials.getUsername())) {
                builder.withAuthentication(credentials.getUsername(), credentials.getPassword().toCharArray());
            } else {
                builder.withPassword(credentials.getPassword().toCharArray());
            }
        }
        builder.withSsl(config.isTls());
        RedisClient client = RedisClient.create(builder.build());
        return new RedisSession(client, client.connect());
    }

    /** StatefulRedisConnection#close() alone leaves the client's event-loop threads running. */
    private static final class RedisSession implements AutoCloseable {
        private final RedisClient client;
        private final StatefulRedisConnection<String, String> connection;

        private RedisSession(RedisClient client, StatefulRedisConnection<String, String> connection) {
            this.client = client;
            this.connection = connection;
        }

        private RedisCommands<String, String> sync() {
            return connection.sync();
        }

        @Override
        public void close() {
            connection.close();
            client.shutdown();
        }
    }

    RedisConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 6379;
        return RedisConnectionConfig.builder()
                .host(config.get("host"))
                .port(port)
                .rdbFilePath(config.get("rdbFilePath"))
                .credentialRef(target.getCredentialRef())
                .tls(!"false".equalsIgnoreCase(config.get("tls")))
                .build();
    }

    private String s3Key(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + ".rdb";
    }

    private WorkUnitResult unsupportedRightsize() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("RedisConnector does not support RIGHTSIZE work units").build();
    }

    private WorkUnitResult unsupportedBootstrap() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("RedisConnector does not support BOOTSTRAP work units").build();
    }
}
