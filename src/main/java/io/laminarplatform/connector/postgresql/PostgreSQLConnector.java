package io.laminarplatform.connector.postgresql;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;

import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JdbcConnector;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.SqlDump;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.FeatureFlags;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import io.laminarplatform.connector.subprocess.ConnectorProcessSupervisor;
import io.laminarplatform.connector.subprocess.SubprocessCredentials;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class PostgreSQLConnector extends JdbcConnector {

    public static final String CONNECTOR_TYPE = "POSTGRESQL";
    static final String S3_PREFIX = "postgresql";
    static final String SUBPROCESS_ISOLATION_FLAG = "connector-subprocess-isolation-postgresql";
    static final JdbcCopy.Dialect DIALECT = new JdbcCopy.Dialect('"', 1_000,
            "SELECT GREATEST(c.reltuples, 0)::bigint, pg_total_relation_size(c.oid) FROM pg_class c"
                    + " WHERE c.relname = ? AND c.relkind IN ('r', 'p') AND pg_table_is_visible(c.oid) LIMIT 1",
            " ON CONFLICT DO NOTHING");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<PostgreSQLCredentials> credentialResolver;

    /** Null means no EXPORT and IMPORT. */
    private final AwsClientProvider awsClientProvider;
    private final FeatureFlags featureFlags;
    /** Null means no process isolation. */
    private final ConnectorProcessSupervisor supervisor;

    private volatile PostgreSQLConnectionConfig lastUsedConfig;

    /** Item copy only, in this process. */
    public PostgreSQLConnector(TargetRegistry targetRegistry, CredentialResolver<PostgreSQLCredentials> credentialResolver,
            ConnectorRegistry connectorRegistry) {
        this(targetRegistry, credentialResolver, null, connectorRegistry, (flag, subject) -> false, null);
    }

    @Autowired
    public PostgreSQLConnector(TargetRegistry targetRegistry, CredentialResolver<PostgreSQLCredentials> credentialResolver,
            AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry, FeatureFlags featureFlags,
            ConnectorProcessSupervisor supervisor) {
        super(CONNECTOR_TYPE, DIALECT, connectorRegistry);
        this.targetRegistry = targetRegistry;
        this.credentialResolver = credentialResolver;
        this.awsClientProvider = awsClientProvider;
        this.featureFlags = featureFlags;
        this.supervisor = supervisor;
        if (supervisor != null) {
            supervisor.permit(PostgreSQLSubprocessWorker.class.getName(), MANIFEST);
        }
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportsOutOfBandTelemetry(true)
                .migrationModes(awsClientProvider == null
                        ? List.of(MigrationMode.ITEM_COPY)
                        : List.of(MigrationMode.EXPORT_IMPORT, MigrationMode.ITEM_COPY))
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE))
                .maxConcurrentOps(20)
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
    protected WorkUnitResult run(WorkUnit unit, DispatchParams params) throws SQLException {
        if (isIsolated(unit)) {
            return runIsolated(unit);
        }
        if (awsClientProvider == null) {
            return super.run(unit, params);
        }
        return switch (unit.getType()) {
            case EXPORT -> {
                PostgreSQLConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
                PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
                yield staging().export(unit, file -> tool("pg_dump", config.getHost(), String.valueOf(config.getPort()),
                        config.getDatabase(), credentials.getUsername(), credentials.getPassword(),
                        "-t", unit.getTableName(), "-f", file.toString()));
            }
            case IMPORT -> {
                PostgreSQLConnectionConfig config = resolveConfig(unit.getDestConnectionRef());
                PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
                yield staging().load(unit, file -> tool("psql", config.getHost(), String.valueOf(config.getPort()),
                        config.getDatabase(), credentials.getUsername(), credentials.getPassword(), "-f", file.toString()));
            }
            default -> super.run(unit, params);
        };
    }

    private SqlDump staging() {
        return new SqlDump(awsClientProvider.getStagingS3Client(), awsClientProvider.getStagingBucket(), S3_PREFIX);
    }

    static ProcessBuilder tool(String name, String host, String port, String database, String username, String password,
            String... options) {
        List<String> command = new ArrayList<>(List.of(name, "-h", host, "-p", port, "-U", username, "-d", database));
        command.addAll(List.of(options));
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.environment().put("PGPASSWORD", password);
        return builder;
    }

    /** Isolation keeps the drivers and logins of a flagged target out of this process. */
    private boolean isIsolated(WorkUnit unit) {
        if (supervisor == null) {
            return false;
        }
        return switch (unit.getType()) {
            case EXPORT -> isIsolated(unit.getSourceConnectionRef());
            case REMEDIATE -> !remediationSql(unit.getAction()).isEmpty() && isIsolated(unit.getSourceConnectionRef());
            case IMPORT -> isIsolated(unit.getDestConnectionRef());
            case VALIDATE, COPY -> isIsolated(unit.getSourceConnectionRef()) || isIsolated(unit.getDestConnectionRef());
            default -> false;
        };
    }

    private boolean isIsolated(String connectionRef) {
        return featureFlags.isEnabled(SUBPROCESS_ISOLATION_FLAG, resolveConfig(connectionRef).getCredentialRef());
    }

    private WorkUnitResult runIsolated(WorkUnit unit) {
        if (unit.getType() == WorkUnitType.COPY) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("COPY is not available while subprocess isolation is on for this target").build();
        }
        PostgreSQLConnectionConfig source = unit.getType() == WorkUnitType.IMPORT ? null : resolveConfig(unit.getSourceConnectionRef());
        PostgreSQLConnectionConfig dest = unit.getType() == WorkUnitType.IMPORT || unit.getType() == WorkUnitType.VALIDATE
                ? resolveConfig(unit.getDestConnectionRef()) : null;
        return supervisor.execute(PostgreSQLSubprocessWorker.class.getName(), unit,
                source == null ? null : toWireMap(source), source == null ? null : loginFor(source),
                dest == null ? null : toWireMap(dest), dest == null ? null : loginFor(dest));
    }

    @Override
    public HealthStatus healthCheck() {
        PostgreSQLConnectionConfig config = lastUsedConfig;
        return config != null && featureFlags.isEnabled(SUBPROCESS_ISOLATION_FLAG, config.getCredentialRef())
                ? supervisor.healthCheck(PostgreSQLSubprocessWorker.class.getName(), toWireMap(config), loginFor(config))
                : super.healthCheck();
    }

    @Override
    public Optional<TelemetrySample> readTelemetry() {
        PostgreSQLConnectionConfig config = lastUsedConfig;
        return config != null && featureFlags.isEnabled(SUBPROCESS_ISOLATION_FLAG, config.getCredentialRef())
                ? supervisor.readTelemetry(PostgreSQLSubprocessWorker.class.getName(), toWireMap(config), loginFor(config))
                : super.readTelemetry();
    }

    @Override
    protected Optional<Double> replicationLagMs(Statement statement) throws SQLException {
        return Optional.of(lagMs(statement));
    }

    /** 0 on a primary, where the query returns NULL. */
    static double lagMs(Statement statement) throws SQLException {
        try (ResultSet rs = statement.executeQuery("SELECT EXTRACT(EPOCH FROM (NOW() - pg_last_xact_replay_timestamp()))")) {
            rs.next();
            return rs.getDouble(1) * 1_000;
        }
    }

    /** credentialRef never goes on the wire. The login reaches the child only through its environment. */
    private static Map<String, String> toWireMap(PostgreSQLConnectionConfig config) {
        return Map.of("host", config.getHost(), "port", String.valueOf(config.getPort()),
                "database", config.getDatabase(), "sslMode", config.getSslMode());
    }

    private SubprocessCredentials loginFor(PostgreSQLConnectionConfig config) {
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        return new SubprocessCredentials(credentials.getUsername(), credentials.getPassword());
    }

    @Override
    protected JdbcCopy.ConnectionFactory connectionTo(String connectionRef) {
        PostgreSQLConnectionConfig config = resolveConfig(connectionRef);
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        return () -> connect(config, credentials);
    }

    @Override
    protected List<String> remediationSql(String action) {
        return "WAL_RECEIVER_RESET".equals(action)
                ? List.of("SELECT pg_terminate_backend(pid) FROM pg_stat_replication")
                : List.of();
    }

    private static final Pattern SAFE_DATABASE = Pattern.compile("[A-Za-z0-9_$-]{1,63}");
    private static final Pattern SAFE_HOST = Pattern.compile("[A-Za-z0-9.:\\[\\]_-]+");
    private static final Set<String> SSL_MODES = Set.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full");

    private Connection connect(PostgreSQLConnectionConfig config, PostgreSQLCredentials credentials) throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", credentials.getUsername());
        props.setProperty("password", credentials.getPassword());
        props.setProperty("sslmode", config.getSslMode());
        return DriverManager.getConnection(
                "jdbc:postgresql://" + config.getHost() + ":" + config.getPort() + "/" + config.getDatabase(), props);
    }

    PostgreSQLConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 5432;
        String host = StringUtils.defaultString(config.get("host"));
        String database = StringUtils.defaultString(config.get("database"));
        String sslMode = StringUtils.defaultIfBlank(config.get("sslMode"), "verify-full");
        // Tenant-supplied: anything else in a JDBC URL or a pg_dump database name could add driver
        // properties such as socketFactory, which loads a class, or another host.
        Validate.isTrue(SAFE_HOST.matcher(host).matches(), "Invalid PostgreSQL host");
        Validate.isTrue(SAFE_DATABASE.matcher(database).matches(), "Invalid PostgreSQL database name");
        Validate.isTrue(SSL_MODES.contains(sslMode), "Invalid sslMode %s", sslMode);
        PostgreSQLConnectionConfig resolved = PostgreSQLConnectionConfig.builder()
                .host(host)
                .port(port)
                .database(database)
                .credentialRef(target.getCredentialRef())
                .sslMode(sslMode)
                .build();
        lastUsedConfig = resolved;
        return resolved;
    }
}
