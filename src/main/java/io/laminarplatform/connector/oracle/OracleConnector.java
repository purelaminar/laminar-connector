package io.laminarplatform.connector.oracle;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.JdbcConnector;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.WorkUnitResult;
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
import org.springframework.stereotype.Component;

/** Table names are matched exactly, and Oracle stores unquoted names in upper case: ORDERS, not orders. */
@Component
public class OracleConnector extends JdbcConnector {

    public static final String CONNECTOR_TYPE = "ORACLE";
    private static final int ORA_UNIQUE_VIOLATED = 1;
    // Not the IGNORE_ROW_ON_DUPKEY_INDEX hint: with batched inserts it crashes 23ai with ORA-00600.
    static final JdbcCopy.Dialect DIALECT = new JdbcCopy.Dialect('"', 1_000,
            "SELECT NVL(NUM_ROWS, 0), NVL(BLOCKS, 0) * 8192 FROM ALL_TABLES"
                    + " WHERE TABLE_NAME = ? AND OWNER = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')",
            "", ORA_UNIQUE_VIOLATED);

    private static final Pattern DATAGUARD_INTERVAL = Pattern.compile("\\+?(\\d+)\\s+(\\d+):(\\d+):(\\d+)");
    private static final Pattern SAFE_SERVICE = Pattern.compile("[A-Za-z0-9_.$#-]{1,128}");
    private static final Pattern SAFE_HOST = Pattern.compile("[A-Za-z0-9.:\\[\\]_-]+");
    private static final Set<String> PROTOCOLS = Set.of("tcp", "tcps");

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<OracleCredentials> credentialResolver;

    public OracleConnector(TargetRegistry targetRegistry, CredentialResolver<OracleCredentials> credentialResolver,
            ConnectorRegistry connectorRegistry) {
        super(CONNECTOR_TYPE, DIALECT, connectorRegistry, null);
        this.targetRegistry = targetRegistry;
        this.credentialResolver = credentialResolver;
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportsOutOfBandTelemetry(true)
                .migrationModes(List.of(MigrationMode.ITEM_COPY, MigrationMode.LIVE_SYNC))
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(15)
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE), Set.of(), 15);

    @Override
    public CapabilityManifest capabilityManifest() {
        return MANIFEST;
    }

    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    @Override
    protected WorkUnitResult run(WorkUnit unit, DispatchParams params) throws SQLException {
        return switch (unit.getType()) {
            case SYNC_START -> {
                params.getCursorListener().advanced(liveSync(unit).start(), 0);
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

    private OracleLiveSync liveSync(WorkUnit unit) {
        return new OracleLiveSync(unit.getTableNames(), connectionTo(unit.getSourceConnectionRef()), connectionTo(unit.getDestConnectionRef()));
    }

    /** Empty unless this is a Data Guard standby. */
    @Override
    protected Optional<Double> replicationLagMs(Statement statement) throws SQLException {
        try (ResultSet rs = statement.executeQuery("SELECT VALUE FROM V$DATAGUARD_STATS WHERE NAME = 'apply lag'")) {
            return rs.next() ? parseLagMs(rs.getString(1)) : Optional.empty();
        }
    }

    /** Data Guard writes a lag as "+00 00:00:05": days, hours, minutes, seconds. */
    static Optional<Double> parseLagMs(String value) {
        Matcher lag = DATAGUARD_INTERVAL.matcher(StringUtils.defaultString(value));
        if (!lag.find()) {
            return Optional.empty();
        }
        Duration duration = Duration.ofDays(Long.parseLong(lag.group(1))).plusHours(Long.parseLong(lag.group(2)))
                .plusMinutes(Long.parseLong(lag.group(3))).plusSeconds(Long.parseLong(lag.group(4)));
        return Optional.of((double) duration.toMillis());
    }

    @Override
    protected JdbcCopy.ConnectionFactory connectionTo(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        String url = jdbcUrl(ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of()));
        OracleCredentials credentials = credentialResolver.resolve(target.getCredentialRef());
        Properties props = new Properties();
        props.setProperty("user", credentials.getUsername());
        props.setProperty("password", credentials.getPassword());
        props.setProperty("oracle.net.ssl_server_dn_match", "true"); // tcps also checks the server's name
        props.setProperty("oracle.net.CONNECT_TIMEOUT", String.valueOf(CONNECT_TIMEOUT_SECONDS * 1_000));
        props.setProperty("oracle.net.keepAlive", "true"); // notices a server that is gone
        return () -> connect(url, props, "oracle.jdbc.ReadTimeout", LOGIN_TIMEOUT_SECONDS * 1_000L);
    }

    @Override
    protected List<String> remediationSql(String action) {
        return List.of();
    }

    static String jdbcUrl(Map<String, String> config) {
        String protocol = StringUtils.defaultIfBlank(config.get("protocol"), "tcps");
        String host = StringUtils.defaultString(config.get("host"));
        String service = StringUtils.defaultString(config.get("serviceName"));
        int port = Integer.parseInt(StringUtils.defaultIfBlank(config.get("port"), "1521"));
        // Tenant-supplied: anything else in the URL could add driver properties or another host.
        Validate.isTrue(PROTOCOLS.contains(protocol), "Invalid Oracle protocol %s", protocol);
        Validate.isTrue(SAFE_HOST.matcher(host).matches(), "Invalid Oracle host");
        Validate.isTrue(SAFE_SERVICE.matcher(service).matches(), "Invalid Oracle service name");
        return "jdbc:oracle:thin:@" + protocol + "://" + host + ":" + port + "/" + service;
    }
}
