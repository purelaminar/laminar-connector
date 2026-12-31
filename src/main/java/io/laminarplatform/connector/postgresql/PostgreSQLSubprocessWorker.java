package io.laminarplatform.connector.postgresql;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JdbcConnector;
import io.laminarplatform.connector.SqlDump;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.subprocess.ConnectorProcessSupervisor;
import io.laminarplatform.connector.subprocess.ConnectorSubprocessWorker;
import io.laminarplatform.connector.subprocess.SubprocessCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

public class PostgreSQLSubprocessWorker implements ConnectorSubprocessWorker {

    @Override
    public WorkUnitResult execute(WorkUnit unit, Map<String, String> sourceConnectionConfig,
            SubprocessCredentials sourceCredentials, Map<String, String> destConnectionConfig,
            SubprocessCredentials destCredentials) {
        return switch (unit.getType()) {
            case EXPORT -> inStaging(staging -> staging.export(unit, file -> tool("pg_dump", sourceConnectionConfig,
                    sourceCredentials, "-t", unit.getTableName(), "-f", file.toString())));
            case IMPORT -> inStaging(staging -> staging.load(unit, file -> tool("psql", destConnectionConfig,
                    destCredentials, "-f", file.toString())));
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
        try (Connection connection = connect(connectionConfig, credentials); Statement statement = connection.createStatement()) {
            return Optional.of(TelemetrySample.builder().feedDelayMs(PostgreSQLConnector.lagMs(statement))
                    .capturedAt(Instant.now()).build());
        } catch (SQLException e) {
            return Optional.empty();
        }
    }

    private static ProcessBuilder tool(String name, Map<String, String> config, SubprocessCredentials login, String... options) {
        return PostgreSQLConnector.tool(name, config.get("host"), config.get("port"), config.get("database"),
                login.username(), login.password(), options);
    }

    private WorkUnitResult inStaging(Function<SqlDump, WorkUnitResult> work) {
        try (S3Client s3 = buildS3Client()) {
            return work.apply(new SqlDump(s3, stagingBucket(), PostgreSQLConnector.S3_PREFIX));
        }
    }

    private WorkUnitResult doValidate(WorkUnit unit, Map<String, String> sourceConfig, SubprocessCredentials sourceCredentials,
            Map<String, String> destConfig, SubprocessCredentials destCredentials) {
        try {
            return JdbcConnector.validate(PostgreSQLConnector.DIALECT, () -> connect(sourceConfig, sourceCredentials),
                    () -> connect(destConfig, destCredentials), unit);
        } catch (SQLException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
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

    private WorkUnitResult unsupported(String workUnitType) {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("PostgreSQLConnector does not support " + workUnitType + " work units").build();
    }
}
