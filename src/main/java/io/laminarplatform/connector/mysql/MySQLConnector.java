package io.laminarplatform.connector.mysql;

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
import io.laminarplatform.connector.JdbcConnector;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.DispatchParams;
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
public class MySQLConnector extends JdbcConnector {

    public static final String CONNECTOR_TYPE = "MYSQL";
    // Integer.MIN_VALUE makes Connector/J stream rows instead of buffering the whole table.
    static final JdbcCopy.Dialect DIALECT = new JdbcCopy.Dialect('`', Integer.MIN_VALUE,
            "SELECT TABLE_ROWS, DATA_LENGTH + INDEX_LENGTH FROM information_schema.TABLES"
                    + " WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            // Not INSERT IGNORE: that would also turn truncated or invalid values into warnings.
            " ON DUPLICATE KEY UPDATE %1$s = %1$s");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<MySQLCredentials> credentialResolver;

    /** Item copy only. */
    public MySQLConnector(TargetRegistry targetRegistry, CredentialResolver<MySQLCredentials> credentialResolver,
            ConnectorRegistry connectorRegistry) {
        this(targetRegistry, credentialResolver, null, connectorRegistry);
    }

    @Autowired
    public MySQLConnector(TargetRegistry targetRegistry, CredentialResolver<MySQLCredentials> credentialResolver,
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
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(30)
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

    /** Empty on a primary, where SHOW SLAVE STATUS returns no rows, and while replication is stopped. */
    @Override
    protected Optional<Double> replicationLagMs(Statement statement) throws SQLException {
        try (ResultSet rs = statement.executeQuery("SHOW SLAVE STATUS")) {
            if (!rs.next()) {
                return Optional.empty();
            }
            double lagMs = rs.getLong("Seconds_Behind_Master") * 1_000.0;
            return rs.wasNull() ? Optional.empty() : Optional.of(lagMs);
        }
    }

    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    @Override
    protected WorkUnitResult run(WorkUnit unit, DispatchParams params) throws SQLException {
        return switch (unit.getType()) {
            case SYNC_START -> {
                params.getCursorListener().advanced(liveSync(unit).start(params), 0);
                yield SYNCED;
            }
            case SYNC, SYNC_CUTOVER -> {
                liveSync(unit).follow(params, unit.getType() == WorkUnitType.SYNC_CUTOVER);
                yield SYNCED;
            }
            case SYNC_STOP -> SYNCED; // the source keeps its log for as long as it is set to, sync or not
            default -> super.run(unit, params);
        };
    }

    private MySQLLiveSync liveSync(WorkUnit unit) {
        MySQLConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        return new MySQLLiveSync(unit.getTableNames(), connectionTo(unit.getSourceConnectionRef()), connectionTo(unit.getDestConnectionRef()),
                (tables, file, position) -> new MySQLBinlog(config, credentials, tables, file, position));
    }

    @Override
    protected JdbcCopy.ConnectionFactory connectionTo(String connectionRef) {
        MySQLConnectionConfig config = resolveConfig(connectionRef);
        MySQLCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        return () -> connect(config, credentials);
    }

    @Override
    protected List<String> remediationSql(String action) {
        return "SLAVE_REPLICATION_RESET".equals(action)
                ? List.of("STOP SLAVE", "START SLAVE")
                : List.of();
    }

    private static final Pattern SAFE_DATABASE = Pattern.compile("[A-Za-z0-9_$-]{0,64}");
    private static final Pattern SAFE_HOST = Pattern.compile("[A-Za-z0-9.:\\[\\]_-]+");
    private static final Set<String> SSL_MODES = Set.of("DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY");

    private Connection connect(MySQLConnectionConfig config, MySQLCredentials credentials) throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", credentials.getUsername());
        props.setProperty("password", credentials.getPassword());
        props.setProperty("sslMode", config.getSslMode());
        props.setProperty("allowLoadLocalInfile", "false");
        props.setProperty("allowLocalInfile", "false");
        props.setProperty("allowUrlInLocalInfile", "false");
        // By default the driver reads a FLOAT to six digits, TINYINT(1) as a boolean and YEAR as a date.
        props.setProperty("useServerPrepStmts", "true");
        props.setProperty("tinyInt1isBit", "false");
        props.setProperty("yearIsDateType", "false");
        // A TIMESTAMP is read and written in the session's time zone, which would otherwise be each server's own.
        props.setProperty("connectionTimeZone", "UTC");
        props.setProperty("sessionVariables", "time_zone='+00:00'");
        // Prepare each INSERT once per connection, not once per batch. The default limit is 256 characters.
        props.setProperty("cachePrepStmts", "true");
        props.setProperty("prepStmtCacheSqlLimit", "1048576");
        if (!"DISABLED".equalsIgnoreCase(config.getSslMode()) && StringUtils.isNotBlank(config.getEnabledTlsProtocols())) {
            props.setProperty("enabledTLSProtocols", config.getEnabledTlsProtocols());
        }
        String url = "jdbc:mysql://" + config.getHost() + ":" + config.getPort() + "/" + config.getDatabase();
        props.setProperty("connectTimeout", String.valueOf(CONNECT_TIMEOUT_SECONDS * 1_000));
        return connect(url, props, "socketTimeout", LOGIN_TIMEOUT_SECONDS * 1_000L);
    }

    MySQLConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String host = StringUtils.defaultString(config.get("host"));
        String database = StringUtils.defaultString(config.get("database"));
        String sslMode = StringUtils.defaultIfBlank(config.get("sslMode"), "REQUIRED");
        // Tenant-supplied values: anything spliced into the URL could add driver properties such
        // as allowLoadLocalInfile, so only the host and database go there.
        Validate.isTrue(SAFE_HOST.matcher(host).matches(), "Invalid MySQL host");
        Validate.isTrue(SAFE_DATABASE.matcher(database).matches(), "Invalid MySQL database name");
        Validate.isTrue(SSL_MODES.contains(StringUtils.upperCase(sslMode)), "Invalid sslMode %s", sslMode);
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 3306;
        return MySQLConnectionConfig.builder()
                .host(host)
                .port(port)
                .database(database)
                .credentialRef(target.getCredentialRef())
                .sslMode(sslMode)
                .enabledTlsProtocols(StringUtils.defaultIfBlank(config.get("enabledTlsProtocols"), "TLSv1.3"))
                .build();
    }
}
