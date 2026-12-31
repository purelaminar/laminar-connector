package io.laminarplatform.connector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/** Copy, validation, remediation and health for the databases reached over JDBC. */
@Slf4j
@RequiredArgsConstructor
public abstract class JdbcConnector implements LaminarConnector {

    private static final int HEALTH_TIMEOUT_SECONDS = 10;
    protected static final int CONNECT_TIMEOUT_SECONDS = 10;
    protected static final int LOGIN_TIMEOUT_SECONDS = 20;
    private static final Set<Integer> BINARY_TYPES = Set.of(Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB);

    private final String connectorType;
    private final JdbcCopy.Dialect dialect;
    private final ConnectorRegistry connectorRegistry;

    private volatile JdbcCopy.ConnectionFactory lastUsed;

    /** Reads the target's settings and login once; each open() makes a new connection with them. */
    protected abstract JdbcCopy.ConnectionFactory connectionTo(String connectionRef);

    /** The statements that carry out a remediation action; empty if this database has no such action. */
    protected abstract List<String> remediationSql(String action);

    /** How far this replica is behind its primary, in milliseconds; empty if it isn't one. */
    protected Optional<Double> replicationLagMs(Statement statement) throws SQLException {
        return Optional.empty();
    }

    /**
     * loginTimeout is the driver's own property for the longest wait for an answer, in its own unit. It is lifted
     * once connected, because a count or a checksum may take hours to answer.
     */
    protected static Connection connect(String url, Properties props, String loginTimeout, long value) throws SQLException {
        props.setProperty(loginTimeout, String.valueOf(value));
        Connection connection = DriverManager.getConnection(url, props);
        connection.setNetworkTimeout(Runnable::run, 0);
        return connection;
    }

    @PostConstruct
    public void register() {
        connectorRegistry.register(connectorType, this);
    }

    @Override
    public final WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return run(unit, params);
        } catch (RuntimeException | SQLException e) {
            log.error("{} work unit failed for table {} (operation {}): {}",
                    unit.getType(), unit.getTableName(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    /** Whatever this throws becomes a FAILED result. */
    protected WorkUnitResult run(WorkUnit unit, DispatchParams params) throws SQLException {
        return switch (unit.getType()) {
            case VALIDATE -> doValidate(unit);
            case REMEDIATE -> doRemediate(unit);
            case COPY -> doCopy(unit, params);
            default -> WorkUnitResult.unsupported(connectorType, unit);
        };
    }

    @Override
    public HealthStatus healthCheck() {
        JdbcCopy.ConnectionFactory target = lastUsed;
        if (target == null) {
            return HealthStatus.builder().healthy(true).detail(connectorType + ": no target used yet").build();
        }
        try (Connection connection = target.open()) {
            boolean valid = connection.isValid(HEALTH_TIMEOUT_SECONDS);
            return HealthStatus.builder().healthy(valid).detail(valid ? "Connected" : "The connection does not respond").build();
        } catch (SQLException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    @Override
    public Optional<TelemetrySample> readTelemetry() {
        JdbcCopy.ConnectionFactory target = lastUsed;
        if (target == null) {
            return Optional.empty();
        }
        try (Connection connection = target.open(); Statement statement = connection.createStatement()) {
            return replicationLagMs(statement)
                    .map(lag -> TelemetrySample.builder().feedDelayMs(lag).capturedAt(Instant.now()).build());
        } catch (SQLException e) {
            log.warn("Cannot read {} replication lag: {}", connectorType, e.getMessage());
            return Optional.empty();
        }
    }

    /** A job id is the process id of a dump tool. */
    @Override
    public JobStatus queryJobStatus(String jobId) {
        return JobStatus.ofProcess(jobId);
    }

    /**
     * Streams the source table into the existing destination table through the RateController.
     * The source figures it reports are the catalogue's estimates.
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) throws SQLException {
        RateController controller = params.getRateController() != null
                ? params.getRateController()
                : RateController.fixed(params.getConcurrency());
        AdaptiveBatchPump.Result result = JdbcCopy.copy(dialect, use(unit.getSourceConnectionRef()),
                use(unit.getDestConnectionRef()), unit.getTableName(), controller,
                params.getResumeAfter(), params.getCursorListener());
        log.info("COPY of table {} (operation {}): {} rows, {} inserts",
                unit.getTableName(), unit.getOperationId(), result.getItemsWritten(), result.getOpsIssued());
        return result.toWorkUnitResult();
    }

    private WorkUnitResult doValidate(WorkUnit unit) throws SQLException {
        return validate(dialect, use(unit.getSourceConnectionRef()), use(unit.getDestConnectionRef()), unit);
    }

    /** Compares the table on both sides: its row counts, or every row if the unit asks for a checksum. */
    public static WorkUnitResult validate(JdbcCopy.Dialect dialect, JdbcCopy.ConnectionFactory source,
            JdbcCopy.ConnectionFactory dest, WorkUnit unit) throws SQLException {
        if (unit.isChecksum()) {
            List<String> columns = new ArrayList<>();
            ContentDigest sourceDigest = digest(dialect, source, unit.getTableName(), columns);
            return WorkUnitResult.compared(sourceDigest, digest(dialect, dest, unit.getTableName(), columns));
        }
        long sourceCount = rowCount(dialect, source, unit.getTableName());
        long destCount = rowCount(dialect, dest, unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit) throws SQLException {
        List<String> statements = remediationSql(unit.getAction());
        if (statements.isEmpty()) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        try (Connection connection = use(unit.getSourceConnectionRef()).open();
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
        log.info("{} ran on {}", unit.getAction(), unit.getSourceConnectionRef());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
    }

    private JdbcCopy.ConnectionFactory use(String connectionRef) {
        JdbcCopy.ConnectionFactory target = connectionTo(connectionRef);
        lastUsed = target;
        return target;
    }

    /**
     * Reads every row. The first call, with no columns, reads all of them and fills in their names; the second
     * then reads the same ones whatever their order in its table. A column must have the same type on both sides.
     */
    private static ContentDigest digest(JdbcCopy.Dialect dialect, JdbcCopy.ConnectionFactory target, String tableName,
            List<String> columns) throws SQLException {
        String select = columns.isEmpty() ? "*"
                : columns.stream().map(column -> JdbcCopy.quoteName(dialect, column)).collect(Collectors.joining(", "));
        try (Connection connection = target.open()) {
            connection.setAutoCommit(false); // PostgreSQL streams with a cursor only inside a transaction
            // Prepared, because MySQL rounds a FLOAT in the results of any other statement.
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT " + select + " FROM " + JdbcCopy.quote(dialect, tableName),
                    ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                statement.setFetchSize(dialect.fetchSize());
                try (ResultSet rows = statement.executeQuery()) {
                    ResultSetMetaData meta = rows.getMetaData();
                    boolean[] binary = new boolean[meta.getColumnCount()];
                    for (int i = 0; i < binary.length; i++) {
                        if (columns.size() == i) {
                            columns.add(meta.getColumnName(i + 1));
                        }
                        binary[i] = BINARY_TYPES.contains(meta.getColumnType(i + 1));
                    }
                    ContentDigest digest = new ContentDigest();
                    while (rows.next()) {
                        for (int i = 0; i < binary.length; i++) {
                            if (binary[i]) {
                                digest.add(rows.getBytes(i + 1));
                            } else {
                                digest.add(rows.getString(i + 1)); // the database's own text form of any other type
                            }
                        }
                        digest.endItem();
                    }
                    return digest;
                }
            }
        }
    }

    private static long rowCount(JdbcCopy.Dialect dialect, JdbcCopy.ConnectionFactory target, String tableName)
            throws SQLException {
        try (Connection connection = target.open();
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + JdbcCopy.quote(dialect, tableName))) {
            rs.next(); // COUNT(*) always returns one row
            return rs.getLong(1);
        }
    }
}
