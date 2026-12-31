package io.laminarplatform.connector.postgresql;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.RateController;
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
import io.laminarplatform.connector.subprocess.ConnectorProcessSupervisor;
import io.laminarplatform.connector.subprocess.SubprocessCredentials;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.FeatureFlags;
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
public class PostgreSQLConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "POSTGRESQL";
    private static final String S3_KEY_PREFIX = "postgresql/";
    static final String SUBPROCESS_ISOLATION_FLAG = "connector-subprocess-isolation-postgresql";
    static final JdbcCopy.Dialect DIALECT = new JdbcCopy.Dialect('"', 1_000,
            "SELECT GREATEST(c.reltuples, 0)::bigint, pg_total_relation_size(c.oid) FROM pg_class c"
                    + " WHERE c.relname = ? AND c.relkind IN ('r', 'p') AND pg_table_is_visible(c.oid) LIMIT 1",
            " ON CONFLICT DO NOTHING");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<PostgreSQLCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;
    private final FeatureFlags featureFlagStore;
    private final ConnectorProcessSupervisor connectorProcessSupervisor;

    private volatile PostgreSQLConnectionConfig lastUsedConfig;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
        connectorProcessSupervisor.permit(PostgreSQLSubprocessWorker.class.getName(), MANIFEST);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .migrationModes(List.of(MigrationMode.EXPORT_IMPORT, MigrationMode.ITEM_COPY))
                .supportsOutOfBandTelemetry(true)
                .supportsMultiBottleneckReporting(false)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE))
                .maxConcurrentOps(20)
                .sdkMajorVersion(1)
                .supportedRemediationActions(List.of(
                        RemediationAction.builder().actionName("WAL_RECEIVER_RESET").tier(ReversibilityTier.TIER_1).build()))
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE), Set.of("WAL_RECEIVER_RESET"), 20);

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
                case COPY -> doCopy(unit, params);
                case BOOTSTRAP -> unsupportedBootstrap();
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for table {} (operation {}): {}",
                    unit.getType(), unit.getTableName(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    @Override
    public Optional<TelemetrySample> readTelemetry() {
        PostgreSQLConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return Optional.empty();
        }
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        if (isIsolationEnabled(config.getCredentialRef())) {
            return connectorProcessSupervisor.readTelemetry(PostgreSQLSubprocessWorker.class.getName(),
                    toWireMap(config), toSubprocessCredentials(credentials));
        }
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(
                        "SELECT EXTRACT(EPOCH FROM (NOW() - pg_last_xact_replay_timestamp())) AS lag_seconds")) {
            double lagSeconds = rs.next() ? rs.getDouble("lag_seconds") : 0.0;
            // On a primary the lag is NULL, which getDouble reads as 0.0.
            return Optional.of(TelemetrySample.builder()
                    .feedDelayMs(lagSeconds * 1000.0)
                    .capturedAt(Instant.now())
                    .build());
        } catch (SQLException e) {
            log.warn("Unable to read PostgreSQL replication lag telemetry: {}", e.getMessage());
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
        PostgreSQLConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("PostgreSQLConnector: no bound target to health-check yet")
                    .build();
        }
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        if (isIsolationEnabled(config.getCredentialRef())) {
            return connectorProcessSupervisor.healthCheck(PostgreSQLSubprocessWorker.class.getName(),
                    toWireMap(config), toSubprocessCredentials(credentials));
        }
        try (Connection connection = connect(config, credentials); Statement statement = connection.createStatement()) {
            statement.execute("SELECT 1");
            return HealthStatus.builder().healthy(true).detail("Connected to " + config.getHost()).build();
        } catch (SQLException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        PostgreSQLConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        lastUsedConfig = config;
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        if (isIsolationEnabled(config.getCredentialRef())) {
            return connectorProcessSupervisor.execute(PostgreSQLSubprocessWorker.class.getName(), unit,
                    toWireMap(config), toSubprocessCredentials(credentials), null, null);
        }

        try {
            Path dumpFile = Files.createTempFile("laminar-pgdump-", ".sql");
            ProcessBuilder builder = new ProcessBuilder("pg_dump",
                    "-h", config.getHost(), "-p", String.valueOf(config.getPort()),
                    "-U", credentials.getUsername(), "-d", config.getDatabase(),
                    "-t", unit.getTableName(), "-f", dumpFile.toString());
            builder.environment().put("PGPASSWORD", credentials.getPassword());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                Files.deleteIfExists(dumpFile);
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("pg_dump exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }

            S3Client s3 = awsClientProvider.getStagingS3Client();
            String key = s3Key(unit);
            s3.putObject(PutObjectRequest.builder().bucket(awsClientProvider.getStagingBucket()).key(key).build(),
                    RequestBody.fromFile(dumpFile));
            Files.deleteIfExists(dumpFile);

            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .exportArn("s3://" + awsClientProvider.getStagingBucket() + "/" + key)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("pg_dump failed for table " + unit.getTableName(), e);
        }
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        PostgreSQLConnectionConfig config = resolveConfig(unit.getDestConnectionRef());
        lastUsedConfig = config;
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        if (isIsolationEnabled(config.getCredentialRef())) {
            return connectorProcessSupervisor.execute(PostgreSQLSubprocessWorker.class.getName(), unit,
                    null, null, toWireMap(config), toSubprocessCredentials(credentials));
        }

        try {
            Path dumpFile = Files.createTempFile("laminar-pgimport-", ".sql");
            // S3Client#getObject(request, Path) fails if the file already exists.
            Files.delete(dumpFile);
            S3Client s3 = awsClientProvider.getStagingS3Client();
            s3.getObject(GetObjectRequest.builder()
                    .bucket(awsClientProvider.getStagingBucket()).key(s3Key(unit)).build(), dumpFile);

            ProcessBuilder builder = new ProcessBuilder("psql",
                    "-h", config.getHost(), "-p", String.valueOf(config.getPort()),
                    "-U", credentials.getUsername(), "-d", config.getDatabase(),
                    "-f", dumpFile.toString());
            builder.environment().put("PGPASSWORD", credentials.getPassword());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            Files.deleteIfExists(dumpFile);

            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("psql exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("psql import failed for table " + unit.getTableName(), e);
        }
    }

    /**
     * Streams the source table into the existing destination table through the RateController.
     * The source figures are the catalogue's estimates (reltuples, current after ANALYZE).
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        RateController controller = params.getRateController() != null
                ? params.getRateController()
                : RateController.fixed(params.getConcurrency());
        PostgreSQLConnectionConfig source = resolveConfig(unit.getSourceConnectionRef());
        PostgreSQLConnectionConfig dest = resolveConfig(unit.getDestConnectionRef());
        if (isIsolationEnabled(source.getCredentialRef()) || isIsolationEnabled(dest.getCredentialRef())) {
            // Isolation keeps credentials out of this process; COPY runs in-process.
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("COPY is not available while subprocess isolation is on for this target").build();
        }
        PostgreSQLCredentials sourceCredentials = credentialResolver.resolve(source.getCredentialRef());
        PostgreSQLCredentials destCredentials = credentialResolver.resolve(dest.getCredentialRef());
        try {
            AdaptiveBatchPump.Result result = JdbcCopy.copy(DIALECT, () -> connect(source, sourceCredentials),
                    () -> connect(dest, destCredentials), unit.getTableName(), controller,
                    params.getResumeAfter(), params.getCursorListener());
            log.info("COPY of table {} (operation {}): {} rows, {} inserts",
                    unit.getTableName(), unit.getOperationId(), result.getItemsWritten(), result.getOpsIssued());
            return result.toWorkUnitResult();
        } catch (SQLException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        PostgreSQLConnectionConfig sourceConfig = resolveConfig(unit.getSourceConnectionRef());
        PostgreSQLConnectionConfig destConfig = resolveConfig(unit.getDestConnectionRef());
        lastUsedConfig = sourceConfig;

        if (isIsolationEnabled(sourceConfig.getCredentialRef())) {
            PostgreSQLCredentials sourceCredentials = credentialResolver.resolve(sourceConfig.getCredentialRef());
            PostgreSQLCredentials destCredentials = credentialResolver.resolve(destConfig.getCredentialRef());
            return connectorProcessSupervisor.execute(PostgreSQLSubprocessWorker.class.getName(), unit,
                    toWireMap(sourceConfig), toSubprocessCredentials(sourceCredentials),
                    toWireMap(destConfig), toSubprocessCredentials(destCredentials));
        }

        long sourceCount = rowCount(sourceConfig, unit.getTableName());
        long destCount = rowCount(destConfig, unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit) {
        if (!"WAL_RECEIVER_RESET".equals(unit.getAction())) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        PostgreSQLConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        lastUsedConfig = config;
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        if (isIsolationEnabled(config.getCredentialRef())) {
            return connectorProcessSupervisor.execute(PostgreSQLSubprocessWorker.class.getName(), unit,
                    toWireMap(config), toSubprocessCredentials(credentials), null, null);
        }

        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement()) {
            int affected = 0;
            try (ResultSet rs = statement.executeQuery(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_replication")) {
                while (rs.next()) {
                    affected++;
                }
            }
            log.info("WAL_RECEIVER_RESET terminated {} replication backend(s) on {}", affected, config.getHost());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(affected).build();
        } catch (SQLException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private long rowCount(PostgreSQLConnectionConfig config, String tableName) {
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + JdbcCopy.quote(DIALECT, tableName))) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            throw new IllegalStateException("Unable to count rows in " + tableName, e);
        }
    }

    private Connection connect(PostgreSQLConnectionConfig config, PostgreSQLCredentials credentials) throws SQLException {
        lastUsedConfig = config;
        String url = String.format("jdbc:postgresql://%s:%d/%s?sslmode=%s",
                config.getHost(), config.getPort(), config.getDatabase(), config.getSslMode());
        return DriverManager.getConnection(url, credentials.getUsername(), credentials.getPassword());
    }

    PostgreSQLConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 5432;
        return PostgreSQLConnectionConfig.builder()
                .host(config.get("host"))
                .port(port)
                .database(config.get("database"))
                .credentialRef(target.getCredentialRef())
                .sslMode(StringUtils.defaultIfBlank(config.get("sslMode"), "verify-full"))
                .build();
    }

    private boolean isIsolationEnabled(String credentialRef) {
        return featureFlagStore.isEnabled(SUBPROCESS_ISOLATION_FLAG, credentialRef);
    }

    /**
     * credentialRef never goes on the wire. Credentials reach the child only through its
     * environment.
     */
    private Map<String, String> toWireMap(PostgreSQLConnectionConfig config) {
        return Map.of(
                "host", config.getHost(),
                "port", String.valueOf(config.getPort()),
                "database", config.getDatabase(),
                "sslMode", config.getSslMode());
    }

    private SubprocessCredentials toSubprocessCredentials(PostgreSQLCredentials credentials) {
        return new SubprocessCredentials(credentials.getUsername(), credentials.getPassword());
    }

    private String s3Key(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + ".sql";
    }

    private WorkUnitResult unsupportedRightsize() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("PostgreSQLConnector does not support RIGHTSIZE work units").build();
    }

    private WorkUnitResult unsupportedBootstrap() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("PostgreSQLConnector does not support BOOTSTRAP work units").build();
    }
}
