package io.laminarplatform.connector.oracle;

import java.io.IOException;
import java.util.Set;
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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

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
public class OracleConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "ORACLE";
    private static final String S3_KEY_PREFIX = "oracle/";
    private static final Pattern DATAGUARD_INTERVAL = Pattern.compile("\\+?(\\d+)\\s+(\\d+):(\\d+):(\\d+)");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<OracleCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile OracleConnectionConfig lastUsedConfig;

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
                .maxConcurrentOps(15)
                .sdkMajorVersion(1)
                .supportedRemediationActions(List.of())
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE), Set.of(), 15);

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
                        .failureReason("OracleConnector does not support COPY work units").build();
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
        OracleConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return Optional.empty();
        }
        OracleCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        // V$DATAGUARD_STATS returns no rows on a primary or a non-Data Guard instance.
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(
                        "SELECT VALUE FROM V$DATAGUARD_STATS WHERE NAME = 'apply lag'")) {
            if (!rs.next()) {
                return Optional.empty();
            }
            return parseDataGuardInterval(rs.getString("VALUE"))
                    .map(lagMs -> TelemetrySample.builder().feedDelayMs(lagMs).capturedAt(Instant.now()).build());
        } catch (SQLException e) {
            log.warn("Unable to read Oracle Data Guard apply lag telemetry: {}", e.getMessage());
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
        OracleConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("OracleConnector: no bound target to health-check yet")
                    .build();
        }
        OracleCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        try (Connection connection = connect(config, credentials); Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT 1 FROM DUAL")) {
            rs.next();
            return HealthStatus.builder().healthy(true).detail("Connected to " + config.getHost()).build();
        } catch (SQLException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        OracleConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        OracleCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        try {
            Path dumpFile = Files.createTempFile("laminar-expdp-", ".dmp");
            Files.delete(dumpFile);
            ProcessBuilder builder = new ProcessBuilder("expdp",
                    userid(config, credentials),
                    "tables=" + unit.getTableName(),
                    "directory=DATA_PUMP_DIR",
                    "dumpfile=" + dumpFile.getFileName());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("expdp exited with code " + exitCode)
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
            throw new IllegalStateException("expdp failed for table " + unit.getTableName(), e);
        }
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        OracleConnectionConfig config = resolveConfig(unit.getDestConnectionRef());
        OracleCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        try {
            Path dumpFile = Files.createTempFile("laminar-impdp-", ".dmp");
            S3Client s3 = awsClientProvider.getStagingS3Client();
            s3.getObject(GetObjectRequest.builder()
                    .bucket(awsClientProvider.getStagingBucket()).key(s3Key(unit)).build(), dumpFile);

            ProcessBuilder builder = new ProcessBuilder("impdp",
                    userid(config, credentials),
                    "tables=" + unit.getTableName(),
                    "directory=DATA_PUMP_DIR",
                    "dumpfile=" + dumpFile.getFileName());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            Files.deleteIfExists(dumpFile);

            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("impdp exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("impdp import failed for table " + unit.getTableName(), e);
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
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("Unsupported remediation action: " + unit.getAction()).build();
    }

    private long rowCount(OracleConnectionConfig config, String tableName) {
        OracleCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            throw new IllegalStateException("Unable to count rows in " + tableName, e);
        }
    }

    private Connection connect(OracleConnectionConfig config, OracleCredentials credentials) throws SQLException {
        lastUsedConfig = config;
        String url = String.format("jdbc:oracle:thin:@%s://%s:%d/%s",
                config.getProtocol(), config.getHost(), config.getPort(), config.getServiceName());
        return DriverManager.getConnection(url, credentials.getUsername(), credentials.getPassword());
    }

    private String userid(OracleConnectionConfig config, OracleCredentials credentials) {
        return String.format("userid=%s/%s@//%s:%d/%s",
                credentials.getUsername(), credentials.getPassword(), config.getHost(), config.getPort(), config.getServiceName());
    }

    private Optional<Double> parseDataGuardInterval(String value) {
        if (StringUtils.isBlank(value)) {
            return Optional.empty();
        }
        Matcher matcher = DATAGUARD_INTERVAL.matcher(value.trim());
        if (!matcher.find()) {
            log.warn("Unrecognized Data Guard apply lag format: {}", value);
            return Optional.empty();
        }
        long days = Long.parseLong(matcher.group(1));
        long hours = Long.parseLong(matcher.group(2));
        long minutes = Long.parseLong(matcher.group(3));
        long seconds = Long.parseLong(matcher.group(4));
        long totalSeconds = ((days * 24 + hours) * 60 + minutes) * 60 + seconds;
        return Optional.of(totalSeconds * 1000.0);
    }

    OracleConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 1521;
        return OracleConnectionConfig.builder()
                .host(config.get("host"))
                .port(port)
                .serviceName(config.get("serviceName"))
                .credentialRef(target.getCredentialRef())
                .protocol(StringUtils.defaultIfBlank(config.get("protocol"), "tcps"))
                .build();
    }

    private String s3Key(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + ".dmp";
    }

    private WorkUnitResult unsupportedRightsize() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("OracleConnector does not support RIGHTSIZE work units").build();
    }

    private WorkUnitResult unsupportedBootstrap() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("OracleConnector does not support BOOTSTRAP work units").build();
    }
}
