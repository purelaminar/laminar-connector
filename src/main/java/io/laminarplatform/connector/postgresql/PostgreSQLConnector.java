package io.laminarplatform.connector.postgresql;

import java.sql.Connection;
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
import io.laminarplatform.connector.JdbcConnector;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.SqlDump;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class PostgreSQLConnector extends JdbcConnector {

    public static final String CONNECTOR_TYPE = "POSTGRESQL";
    static final String S3_PREFIX = "postgresql";
    static final JdbcCopy.Dialect DIALECT = new JdbcCopy.Dialect('"', 1_000,
            "SELECT GREATEST(c.reltuples, 0)::bigint, pg_total_relation_size(c.oid) FROM pg_class c"
                    + " WHERE c.relname = ? AND c.relkind IN ('r', 'p') AND pg_table_is_visible(c.oid) LIMIT 1",
            " ON CONFLICT DO NOTHING");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<PostgreSQLCredentials> credentialResolver;

    /** Null means no EXPORT and IMPORT. */
    private final AwsClientProvider awsClientProvider;

    /** Item copy only. */
    public PostgreSQLConnector(TargetRegistry targetRegistry, CredentialResolver<PostgreSQLCredentials> credentialResolver,
            ConnectorRegistry connectorRegistry) {
        this(targetRegistry, credentialResolver, null, connectorRegistry);
    }

    @Autowired
    public PostgreSQLConnector(TargetRegistry targetRegistry, CredentialResolver<PostgreSQLCredentials> credentialResolver,
            AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry) {
        super(CONNECTOR_TYPE, DIALECT, connectorRegistry);
        this.targetRegistry = targetRegistry;
        this.credentialResolver = credentialResolver;
        this.awsClientProvider = awsClientProvider;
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
        props.setProperty("connectTimeout", String.valueOf(CONNECT_TIMEOUT_SECONDS));
        props.setProperty("tcpKeepAlive", "true"); // notices a server that is gone
        return connect("jdbc:postgresql://" + config.getHost() + ":" + config.getPort() + "/" + config.getDatabase(),
                props, "socketTimeout", LOGIN_TIMEOUT_SECONDS);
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
        return PostgreSQLConnectionConfig.builder()
                .host(host)
                .port(port)
                .database(database)
                .credentialRef(target.getCredentialRef())
                .sslMode(sslMode)
                .build();
    }
}
