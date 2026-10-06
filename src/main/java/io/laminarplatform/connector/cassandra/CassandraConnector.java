package io.laminarplatform.connector.cassandra;

import java.io.IOException;
import java.util.Set;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import javax.net.ssl.SSLContext;

import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.CqlSessionBuilder;
import com.datastax.oss.driver.api.core.cql.Row;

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
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Object;

@Slf4j
@Component
@RequiredArgsConstructor
public class CassandraConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "CASSANDRA";
    private static final String S3_KEY_PREFIX = "cassandra/";
    private static final String NODETOOL_REPAIR_ACTION = "NODETOOL_REPAIR";
    private static final Pattern MUTATION_STAGE_ROW = Pattern.compile("^MutationStage\\s+\\d+\\s+(\\d+)\\s+\\d+");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<CassandraCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile CassandraConnectionConfig lastUsedConfig;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsOutOfBandTelemetry(true)
                .supportsMultiBottleneckReporting(false)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE))
                .maxConcurrentOps(10)
                .sdkMajorVersion(1)
                .supportedRemediationActions(List.of(
                        RemediationAction.builder().actionName(NODETOOL_REPAIR_ACTION).tier(ReversibilityTier.TIER_1).build()))
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE), Set.of(NODETOOL_REPAIR_ACTION), 10);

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
                        .failureReason("CassandraConnector does not support COPY work units").build();
                case BOOTSTRAP -> unsupportedBootstrap();
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for keyspace {} (operation {}): {}",
                    unit.getType(), unit.getTableName(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    /**
     * The MutationStage pending-task count, used as a backlog proxy rather than real milliseconds.
     */
    @Override
    public Optional<TelemetrySample> readTelemetry() {
        CassandraConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return Optional.empty();
        }
        try {
            ProcessBuilder builder = new ProcessBuilder("nodetool", "-h", config.getContactPoint(), "tpstats");
            Process process = builder.start();
            String output = new String(process.getInputStream().readAllBytes());
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                return Optional.empty();
            }
            return output.lines()
                    .map(MUTATION_STAGE_ROW::matcher)
                    .filter(Matcher::find)
                    .findFirst()
                    .map(m -> Double.parseDouble(m.group(1)))
                    .map(pending -> TelemetrySample.builder().feedDelayMs(pending).capturedAt(Instant.now()).build());
        } catch (IOException | InterruptedException | NumberFormatException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("Unable to read Cassandra tpstats telemetry: {}", e.getMessage());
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
        CassandraConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("CassandraConnector: no bound target to health-check yet")
                    .build();
        }
        try (CqlSession session = connect(config)) {
            Row row = session.execute("SELECT release_version FROM system.local").one();
            return HealthStatus.builder().healthy(row != null).detail("Connected to " + config.getContactPoint()).build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        String keyspace = unit.getTableName();
        CassandraConnectionConfig config = resolveConfig(unit.getSourceConnectionRef(), keyspace);
        lastUsedConfig = config;
        String snapshotName = "laminar-" + unit.getOperationId();

        try {
            ProcessBuilder builder = new ProcessBuilder("nodetool", "-h", config.getContactPoint(),
                    "snapshot", "-t", snapshotName, keyspace);
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("nodetool snapshot exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }

            Path keyspaceDir = Path.of(config.getDataDirectory(), keyspace);
            S3Client s3 = awsClientProvider.getStagingS3Client();
            long uploaded = uploadSnapshotFiles(s3, keyspaceDir, snapshotName, unit);

            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .exportArn("s3://" + awsClientProvider.getStagingBucket() + "/" + s3Prefix(unit))
                    .bytesTransferred(uploaded)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("nodetool snapshot failed for keyspace " + keyspace, e);
        }
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        CassandraConnectionConfig config = resolveConfig(unit.getDestConnectionRef(), unit.getTableName());

        try {
            Path stagingDir = Files.createTempDirectory("laminar-sstableloader-");
            S3Client s3 = awsClientProvider.getStagingS3Client();
            downloadSnapshotFiles(s3, stagingDir, unit);

            ProcessBuilder builder = new ProcessBuilder("sstableloader",
                    "-d", config.getContactPoint(), stagingDir.toString());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            deleteRecursively(stagingDir);

            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("sstableloader exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("sstableloader failed for keyspace " + unit.getTableName(), e);
        }
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        long sourceCount = rowCount(resolveConfig(unit.getSourceConnectionRef(), unit.getTableName()));
        long destCount = rowCount(resolveConfig(unit.getDestConnectionRef(), unit.getTableName()));
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit) {
        if (!NODETOOL_REPAIR_ACTION.equals(unit.getAction())) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        CassandraConnectionConfig config = resolveConfig(unit.getSourceConnectionRef(), unit.getTableName());
        try {
            ProcessBuilder builder = new ProcessBuilder("nodetool", "-h", config.getContactPoint(),
                    "repair", config.getKeyspace());
            Process process = builder.start();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("nodetool repair exited with code " + exitCode).build();
            }
            log.info("NODETOOL_REPAIR completed for keyspace {} on {}", config.getKeyspace(), config.getContactPoint());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private long rowCount(CassandraConnectionConfig config) {
        try (CqlSession session = connect(config)) {
            Row row = session.execute("SELECT COUNT(*) FROM " + config.getKeyspace() + "." + config.getKeyspace()).one();
            return row != null ? row.getLong(0) : 0L;
        }
    }

    private CqlSession connect(CassandraConnectionConfig config) {
        lastUsedConfig = config;
        CassandraCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        CqlSessionBuilder builder = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(config.getContactPoint(), config.getPort()))
                .withLocalDatacenter(config.getLocalDatacenter())
                .withKeyspace(config.getKeyspace());
        if (StringUtils.isNotBlank(credentials.getUsername())) {
            builder.withAuthCredentials(credentials.getUsername(), credentials.getPassword());
        }
        if (config.isTls()) {
            try {
                builder.withSslContext(SSLContext.getDefault());
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("No default SSLContext available for Cassandra TLS", e);
            }
        }
        return builder.build();
    }

    private long uploadSnapshotFiles(S3Client s3, Path keyspaceDir, String snapshotName, WorkUnit unit) throws IOException {
        long[] total = {0L};
        if (!Files.exists(keyspaceDir)) {
            return 0L;
        }
        try (Stream<Path> tableDirs = Files.list(keyspaceDir)) {
            tableDirs.filter(Files::isDirectory).forEach(tableDir -> {
                Path snapshotDir = tableDir.resolve("snapshots").resolve(snapshotName);
                if (!Files.exists(snapshotDir)) {
                    return;
                }
                try (Stream<Path> files = Files.walk(snapshotDir)) {
                    for (Path file : files.filter(Files::isRegularFile).toList()) {
                        String key = s3Prefix(unit) + tableDir.getFileName() + "/" + snapshotDir.relativize(file);
                        s3.putObject(PutObjectRequest.builder().bucket(awsClientProvider.getStagingBucket()).key(key).build(),
                                RequestBody.fromFile(file));
                        total[0] += file.toFile().length();
                    }
                } catch (IOException e) {
                    throw new IllegalStateException("Unable to walk snapshot dir " + snapshotDir, e);
                }
            });
        }
        return total[0];
    }

    private void downloadSnapshotFiles(S3Client s3, Path stagingDir, WorkUnit unit) throws IOException {
        List<S3Object> objects = s3.listObjectsV2(ListObjectsV2Request.builder()
                .bucket(awsClientProvider.getStagingBucket()).prefix(s3Prefix(unit)).build()).contents();
        for (S3Object object : objects) {
            Path relative = Path.of(object.key().substring(s3Prefix(unit).length()));
            Path destination = stagingDir.resolve(relative);
            Files.createDirectories(destination.getParent());
            s3.getObject(GetObjectRequest.builder().bucket(awsClientProvider.getStagingBucket()).key(object.key()).build(),
                    destination);
        }
    }

    private void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(dir)) {
            paths.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        }
    }

    private String s3Prefix(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + "/";
    }

    CassandraConnectionConfig resolveConfig(String connectionRef, String keyspace) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 9042;
        return CassandraConnectionConfig.builder()
                .contactPoint(config.get("contactPoint"))
                .port(port)
                .localDatacenter(config.get("localDatacenter"))
                .dataDirectory(config.get("dataDirectory"))
                .keyspace(keyspace)
                .credentialRef(target.getCredentialRef())
                .tls(!"false".equalsIgnoreCase(config.get("tls")))
                .build();
    }

    private WorkUnitResult unsupportedRightsize() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("CassandraConnector does not support RIGHTSIZE work units").build();
    }

    private WorkUnitResult unsupportedBootstrap() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("CassandraConnector does not support BOOTSTRAP work units").build();
    }
}
