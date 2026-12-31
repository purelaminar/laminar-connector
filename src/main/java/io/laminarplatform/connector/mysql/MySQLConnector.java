package io.laminarplatform.connector.mysql;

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
import io.laminarplatform.connector.spi.MigrationMode;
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
public class MySQLConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "MYSQL";
    private static final String S3_KEY_PREFIX = "mysql/";
    // Integer.MIN_VALUE makes Connector/J stream rows instead of buffering the whole table.
    static final JdbcCopy.Dialect DIALECT = new JdbcCopy.Dialect('`', Integer.MIN_VALUE,
            "SELECT TABLE_ROWS, DATA_LENGTH + INDEX_LENGTH FROM information_schema.TABLES"
                    + " WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            // Not INSERT IGNORE: that would also turn truncated or invalid values into warnings.
            " ON DUPLICATE KEY UPDATE %1$s = %1$s");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<MySQLCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile MySQLConnectionConfig lastUsedConfig;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .migrationModes(List.of(MigrationMode.EXPORT_IMPORT, MigrationMode.ITEM_COPY))
                .supportsOutOfBandTelemetry(true)
                .supportsMultiBottleneckReporting(false)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(30)
                .sdkMajorVersion(1)
                .supportedRemediationActions(List.of(
                        RemediationAction.builder().actionName("SLAVE_REPLICATION_RESET").tier(ReversibilityTier.TIER_1).build()))
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE), Set.of("SLAVE_REPLICATION_RESET"), 30);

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
        MySQLConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return Optional.empty();
        }
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SHOW SLAVE STATUS")) {
            if (!rs.next()) {
                // SHOW SLAVE STATUS returns no rows on a primary.
                return Optional.empty();
            }
            long secondsBehindMaster = rs.getLong("Seconds_Behind_Master");
            if (rs.wasNull()) {
                return Optional.empty();
            }
            return Optional.of(TelemetrySample.builder()
                    .feedDelayMs(secondsBehindMaster * 1000.0)
                    .capturedAt(Instant.now())
                    .build());
        } catch (SQLException e) {
            log.warn("Unable to read MySQL replica lag telemetry: {}", e.getMessage());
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
        MySQLConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("MySQLConnector: no bound target to health-check yet")
                    .build();
        }
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        try (Connection connection = connect(config, credentials); Statement statement = connection.createStatement()) {
            statement.execute("SELECT 1");
            return HealthStatus.builder().healthy(true).detail("Connected to " + config.getHost()).build();
        } catch (SQLException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        MySQLConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        try {
            Path dumpFile = Files.createTempFile("laminar-mysqldump-", ".sql");
            ProcessBuilder builder = new ProcessBuilder("mysqldump",
                    "-h", config.getHost(), "-P", String.valueOf(config.getPort()),
                    "-u", credentials.getUsername(), config.getDatabase(), unit.getTableName(),
                    "-r", dumpFile.toString());
            builder.environment().put("MYSQL_PWD", credentials.getPassword());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                Files.deleteIfExists(dumpFile);
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("mysqldump exited with code " + exitCode)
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
            throw new IllegalStateException("mysqldump failed for table " + unit.getTableName(), e);
        }
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        MySQLConnectionConfig config = resolveConfig(unit.getDestConnectionRef());
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        try {
            Path dumpFile = Files.createTempFile("laminar-mysqlimport-", ".sql");
            Files.delete(dumpFile);
            S3Client s3 = awsClientProvider.getStagingS3Client();
            s3.getObject(GetObjectRequest.builder()
                    .bucket(awsClientProvider.getStagingBucket()).key(s3Key(unit)).build(), dumpFile);

            ProcessBuilder builder = new ProcessBuilder("mysql",
                    "-h", config.getHost(), "-P", String.valueOf(config.getPort()),
                    "-u", credentials.getUsername(), config.getDatabase());
            builder.environment().put("MYSQL_PWD", credentials.getPassword());
            builder.redirectInput(dumpFile.toFile());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            Files.deleteIfExists(dumpFile);

            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("mysql import exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("mysql import failed for table " + unit.getTableName(), e);
        }
    }

    /**
     * Streams the source table into the existing destination table through the RateController.
     * The source figures are information_schema estimates (TABLE_ROWS is approximate for InnoDB).
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        RateController controller = params.getRateController() != null
                ? params.getRateController()
                : RateController.fixed(params.getConcurrency());
        MySQLConnectionConfig source = resolveConfig(unit.getSourceConnectionRef());
        MySQLConnectionConfig dest = resolveConfig(unit.getDestConnectionRef());
        MySQLCredentials sourceCredentials = credentialResolver.resolve(source.getCredentialRef());
        MySQLCredentials destCredentials = credentialResolver.resolve(dest.getCredentialRef());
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
        long sourceCount = rowCount(resolveConfig(unit.getSourceConnectionRef()), unit.getTableName());
        long destCount = rowCount(resolveConfig(unit.getDestConnectionRef()), unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit) {
        if (!"SLAVE_REPLICATION_RESET".equals(unit.getAction())) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        MySQLConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement()) {
            statement.execute("STOP SLAVE");
            statement.execute("START SLAVE");
            log.info("SLAVE_REPLICATION_RESET cycled replication on {}", config.getHost());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
        } catch (SQLException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private long rowCount(MySQLConnectionConfig config, String tableName) {
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + JdbcCopy.quote(DIALECT, tableName))) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            throw new IllegalStateException("Unable to count rows in " + tableName, e);
        }
    }

    private Connection connect(MySQLConnectionConfig config, MySQLCredentials credentials) throws SQLException {
        lastUsedConfig = config;
        String url = String.format("jdbc:mysql://%s:%d/%s?sslMode=%s%s",
                config.getHost(), config.getPort(), config.getDatabase(), config.getSslMode(),
                "DISABLED".equalsIgnoreCase(config.getSslMode()) || StringUtils.isBlank(config.getEnabledTlsProtocols())
                        ? "" : "&enabledTLSProtocols=" + config.getEnabledTlsProtocols());
        return DriverManager.getConnection(url, credentials.getUsername(), credentials.getPassword());
    }

    MySQLConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 3306;
        return MySQLConnectionConfig.builder()
                .host(config.get("host"))
                .port(port)
                .database(config.get("database"))
                .credentialRef(target.getCredentialRef())
                .sslMode(StringUtils.defaultIfBlank(config.get("sslMode"), "REQUIRED"))
                .enabledTlsProtocols(StringUtils.defaultIfBlank(config.get("enabledTlsProtocols"), "TLSv1.3"))
                .build();
    }

    private String s3Key(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + ".sql";
    }

    private WorkUnitResult unsupportedRightsize() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("MySQLConnector does not support RIGHTSIZE work units").build();
    }

    private WorkUnitResult unsupportedBootstrap() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("MySQLConnector does not support BOOTSTRAP work units").build();
    }
}
