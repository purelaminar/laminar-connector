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
import java.util.Map;
import java.util.Optional;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.subprocess.ConnectorProcessSupervisor;
import io.laminarplatform.connector.subprocess.ConnectorSubprocessWorker;
import io.laminarplatform.connector.subprocess.SubprocessCredentials;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

public class PostgreSQLSubprocessWorker implements ConnectorSubprocessWorker {

    private static final String S3_KEY_PREFIX = "postgresql/";

    @Override
    public WorkUnitResult execute(WorkUnit unit, Map<String, String> sourceConnectionConfig,
            SubprocessCredentials sourceCredentials, Map<String, String> destConnectionConfig,
            SubprocessCredentials destCredentials) {
        return switch (unit.getType()) {
            case EXPORT -> doExport(unit, sourceConnectionConfig, sourceCredentials);
            case IMPORT -> doImport(unit, destConnectionConfig, destCredentials);
            case VALIDATE -> doValidate(unit, sourceConnectionConfig, sourceCredentials, destConnectionConfig, destCredentials);
            case REMEDIATE -> doRemediate(unit, sourceConnectionConfig, sourceCredentials);
            case RIGHTSIZE -> unsupported("RIGHTSIZE");
            case BOOTSTRAP -> unsupported("BOOTSTRAP");
            case COPY -> unsupported("COPY");
        };
    }

    @Override
    public HealthStatus healthCheck(Map<String, String> connectionConfig, SubprocessCredentials credentials) {
        try (Connection connection = connect(connectionConfig, credentials); Statement statement = connection.createStatement()) {
            statement.execute("SELECT 1");
            return HealthStatus.builder().healthy(true).detail("Connected to " + connectionConfig.get("host")).build();
        } catch (SQLException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    @Override
    public Optional<TelemetrySample> readTelemetry(Map<String, String> connectionConfig, SubprocessCredentials credentials) {
        try (Connection connection = connect(connectionConfig, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(
                        "SELECT EXTRACT(EPOCH FROM (NOW() - pg_last_xact_replay_timestamp())) AS lag_seconds")) {
            double lagSeconds = rs.next() ? rs.getDouble("lag_seconds") : 0.0;
            return Optional.of(TelemetrySample.builder().feedDelayMs(lagSeconds * 1000.0).capturedAt(Instant.now()).build());
        } catch (SQLException e) {
            return Optional.empty();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit, Map<String, String> config, SubprocessCredentials credentials) {
        try {
            Path dumpFile = Files.createTempFile("laminar-pgdump-", ".sql");
            ProcessBuilder builder = new ProcessBuilder("pg_dump",
                    "-h", config.get("host"), "-p", config.get("port"),
                    "-U", credentials.username(), "-d", config.get("database"),
                    "-t", unit.getTableName(), "-f", dumpFile.toString());
            builder.environment().put("PGPASSWORD", credentials.password());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                Files.deleteIfExists(dumpFile);
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("pg_dump exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }

            try (S3Client s3 = buildS3Client()) {
                String key = s3Key(unit);
                s3.putObject(PutObjectRequest.builder().bucket(stagingBucket()).key(key).build(),
                        RequestBody.fromFile(dumpFile));
                Files.deleteIfExists(dumpFile);
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                        .exportArn("s3://" + stagingBucket() + "/" + key)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("pg_dump failed for table " + unit.getTableName(), e);
        }
    }

    private WorkUnitResult doImport(WorkUnit unit, Map<String, String> config, SubprocessCredentials credentials) {
        try {
            Path dumpFile = Files.createTempFile("laminar-pgimport-", ".sql");
            Files.delete(dumpFile);
            try (S3Client s3 = buildS3Client()) {
                s3.getObject(GetObjectRequest.builder()
                        .bucket(stagingBucket()).key(s3Key(unit)).build(), dumpFile);
            }

            ProcessBuilder builder = new ProcessBuilder("psql",
                    "-h", config.get("host"), "-p", config.get("port"),
                    "-U", credentials.username(), "-d", config.get("database"),
                    "-f", dumpFile.toString());
            builder.environment().put("PGPASSWORD", credentials.password());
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

    private WorkUnitResult doValidate(WorkUnit unit, Map<String, String> sourceConfig, SubprocessCredentials sourceCredentials,
            Map<String, String> destConfig, SubprocessCredentials destCredentials) {
        long sourceCount = rowCount(sourceConfig, sourceCredentials, unit.getTableName());
        long destCount = rowCount(destConfig, destCredentials, unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit, Map<String, String> config, SubprocessCredentials credentials) {
        if (!"WAL_RECEIVER_RESET".equals(unit.getAction())) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        try (Connection connection = connect(config, credentials); Statement statement = connection.createStatement()) {
            int affected = 0;
            try (ResultSet rs = statement.executeQuery("SELECT pg_terminate_backend(pid) FROM pg_stat_replication")) {
                while (rs.next()) {
                    affected++;
                }
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(affected).build();
        } catch (SQLException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private long rowCount(Map<String, String> config, SubprocessCredentials credentials, String tableName) {
        try (Connection connection = connect(config, credentials);
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM "
                        + io.laminarplatform.connector.JdbcCopy.quote(PostgreSQLConnector.DIALECT, tableName))) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            throw new IllegalStateException("Unable to count rows in " + tableName, e);
        }
    }

    private Connection connect(Map<String, String> config, SubprocessCredentials credentials) throws SQLException {
        String url = String.format("jdbc:postgresql://%s:%s/%s?sslmode=%s",
                config.get("host"), config.get("port"), config.get("database"), config.get("sslMode"));
        return DriverManager.getConnection(url, credentials.username(), credentials.password());
    }

    /** The parent passes staging settings as env vars. AWS credentials come from the inherited env. */
    private S3Client buildS3Client() {
        return S3Client.builder()
                .region(Region.of(requireEnv(ConnectorProcessSupervisor.STAGING_REGION_ENV)))
                .credentialsProvider(DefaultCredentialsProvider.create())
                .build();
    }

    private static String stagingBucket() {
        return requireEnv(ConnectorProcessSupervisor.STAGING_BUCKET_ENV);
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is not set in the connector subprocess environment");
        }
        return value;
    }

    private String s3Key(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + ".sql";
    }

    private WorkUnitResult unsupported(String workUnitType) {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("PostgreSQLConnector does not support " + workUnitType + " work units").build();
    }
}
