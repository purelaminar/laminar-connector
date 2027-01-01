package io.laminarplatform.connector.postgresql;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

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
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class PostgreSQLConnector extends JdbcConnector {

    public static final String CONNECTOR_TYPE = "POSTGRESQL";
    static final JdbcCopy.Dialect DIALECT = new JdbcCopy.Dialect('"', 1_000,
            "SELECT GREATEST(c.reltuples, 0)::bigint, pg_total_relation_size(c.oid) FROM pg_class c"
                    + " WHERE c.relname = ? AND c.relkind IN ('r', 'p') AND pg_table_is_visible(c.oid) LIMIT 1",
            " ON CONFLICT DO NOTHING", 0,
            " OVERRIDING SYSTEM VALUE VALUES "); // else a GENERATED ALWAYS key cannot be copied

    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<PostgreSQLCredentials> credentialResolver;

    /** Item copy only. */
    public PostgreSQLConnector(TargetRegistry targetRegistry, CredentialResolver<PostgreSQLCredentials> credentialResolver,
            ConnectorRegistry connectorRegistry) {
        this(targetRegistry, credentialResolver, null, connectorRegistry);
    }

    @Autowired
    public PostgreSQLConnector(TargetRegistry targetRegistry, CredentialResolver<PostgreSQLCredentials> credentialResolver,
            AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry) {
        super(CONNECTOR_TYPE, DIALECT, connectorRegistry, awsClientProvider);
        this.targetRegistry = targetRegistry;
        this.credentialResolver = credentialResolver;
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportsOutOfBandTelemetry(true)
                .migrationModes(Stream.concat(migrationModes().stream(), Stream.of(MigrationMode.LIVE_SYNC)).toList())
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
    protected WorkUnitResult run(WorkUnit unit, DispatchParams params) throws SQLException {
        return switch (unit.getType()) {
            case SYNC_START -> {
                liveSync(unit).start();
                yield SYNCED;
            }
            case SYNC, SYNC_CUTOVER -> {
                liveSync(unit).follow(params, unit.getType() == WorkUnitType.SYNC_CUTOVER);
                yield SYNCED;
            }
            case SYNC_STOP -> {
                liveSync(unit).stop();
                yield SYNCED;
            }
            default -> super.run(unit, params);
        };
    }

    private PostgreSQLLiveSync liveSync(WorkUnit unit) {
        String source = unit.getSourceConnectionRef();
        return new PostgreSQLLiveSync(unit.getOperationId(), unit.getTableNames(), connectionTo(source),
                connectionTo(unit.getDestConnectionRef(), PostgreSQLLiveSync.DESTINATION),
                connectionTo(source, PostgreSQLLiveSync.REPLICATION));
    }

    @Override
    protected JdbcCopy.ConnectionFactory connectionTo(String connectionRef) {
        return connectionTo(connectionRef, Map.of());
    }

    private JdbcCopy.ConnectionFactory connectionTo(String connectionRef, Map<String, String> driverProperties) {
        PostgreSQLConnectionConfig config = resolveConfig(connectionRef);
        PostgreSQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        return () -> connect(config, credentials, driverProperties);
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

    private Connection connect(PostgreSQLConnectionConfig config, PostgreSQLCredentials credentials,
            Map<String, String> driverProperties) throws SQLException {
        Properties props = new Properties();
        props.putAll(driverProperties);
        props.setProperty("user", credentials.getUsername());
        props.setProperty("password", credentials.getPassword());
        props.setProperty("sslmode", config.getSslMode());
        // Lets the server read text as whatever type the column has: enum, jsonb, inet and so on.
        props.setProperty("stringtype", "unspecified");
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
        // Tenant-supplied: anything else in a JDBC URL could add driver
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
