package io.laminarplatform.connector.cassandra;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.net.ssl.SSLContext;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.CqlSessionBuilder;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.NodeUnavailableException;
import com.datastax.oss.driver.api.core.connection.BusyConnectionException;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.SimpleStatementBuilder;
import com.datastax.oss.driver.api.core.metadata.schema.ColumnMetadata;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.datastax.oss.driver.api.core.servererrors.OverloadedException;
import com.datastax.oss.driver.api.core.servererrors.UnavailableException;
import com.datastax.oss.driver.api.core.servererrors.WriteTimeoutException;
import com.datastax.oss.driver.api.core.ssl.ProgrammaticSslEngineFactory;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.ListType;
import com.datastax.oss.driver.api.core.type.MapType;
import com.datastax.oss.driver.api.core.type.SetType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.protocol.internal.util.Bytes;
import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.stereotype.Component;

/**
 * Copies one table into the same table in the destination keyspace, which must already exist with
 * the same columns. Values keep their write time and remaining TTL, so where the destination holds a
 * newer value, that one wins, and an interrupted copy can be run again.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CassandraConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "CASSANDRA";
    private static final String NODETOOL_REPAIR_ACTION = "NODETOOL_REPAIR";
    private static final Pattern MUTATION_STAGE_ROW = Pattern.compile("^MutationStage\\s+\\d+\\s+(\\d+)\\s+\\d+");
    /** Repair and the write backlog need Cassandra's own tool, so they are offered only where it is installed. */
    private static final boolean HAS_NODETOOL = Arrays.stream(StringUtils.defaultString(System.getenv("PATH"))
            .split(File.pathSeparator)).anyMatch(dir -> new File(dir, "nodetool").canExecute());
    private static final int BATCH_ROWS = 25;
    private static final int PAGE_ROWS = 1_000;
    private static final int MAX_ATTEMPTS_PER_BATCH = 50;
    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<CassandraCredentials> credentialResolver;
    private final ConnectorRegistry connectorRegistry;

    private volatile Target lastUsed;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportsOutOfBandTelemetry(true)
                .migrationModes(List.of(MigrationMode.ITEM_COPY, MigrationMode.LIVE_SYNC))
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE))
                .maxConcurrentOps(10)
                .supportedRemediationActions(HAS_NODETOOL
                        ? List.of(RemediationAction.builder().actionName(NODETOOL_REPAIR_ACTION).tier(ReversibilityTier.TIER_1).build())
                        : List.of())
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE),
            HAS_NODETOOL ? Set.of(NODETOOL_REPAIR_ACTION) : Set.of(), 10);

    @Override
    public CapabilityManifest capabilityManifest() {
        return MANIFEST;
    }

    @Override
    public HealthStatus healthCheck() {
        Target target = lastUsed;
        if (target == null) {
            return HealthStatus.builder().healthy(true).detail("CassandraConnector: no target used yet").build();
        }
        try (CqlSession session = connect(target)) {
            session.execute("SELECT release_version FROM system.local");
            return HealthStatus.builder().healthy(true).detail("Connected").build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    /** The number of writes waiting in MutationStage, a stand-in for lag rather than milliseconds. Needs nodetool. */
    @Override
    public Optional<TelemetrySample> readTelemetry() {
        Target target = lastUsed;
        if (target == null || !HAS_NODETOOL) {
            return Optional.empty();
        }
        try {
            return nodetool(target, "tpstats").lines().map(MUTATION_STAGE_ROW::matcher).filter(Matcher::find).findFirst()
                    .map(row -> TelemetrySample.builder().feedDelayMs(Double.parseDouble(row.group(1)))
                            .capturedAt(Instant.now()).build());
        } catch (IllegalStateException e) {
            log.warn("Cannot read Cassandra tpstats: {}", e.getMessage());
            return Optional.empty();
        }
    }

    /** Repairs the target's keyspace. */
    private WorkUnitResult doRemediate(WorkUnit unit) {
        Validate.isTrue(HAS_NODETOOL && NODETOOL_REPAIR_ACTION.equals(unit.getAction()),
                "Unsupported remediation action: %s", unit.getAction());
        Target target = targetRegistry.require(unit.getSourceConnectionRef());
        nodetool(target, "repair", "--", target.getConnectionConfig().get("keyspace"));
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
    }

    private static String nodetool(Target target, String... arguments) {
        List<String> command = new ArrayList<>(List.of("nodetool", "-h", target.getConnectionConfig().get("contactPoint")));
        command.addAll(List.of(arguments));
        try {
            Process process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            int exitCode = process.waitFor();
            Validate.validState(exitCode == 0, "nodetool %s exited with code %d", arguments[0], exitCode);
            return output;
        } catch (IOException e) {
            throw new IllegalStateException("nodetool did not start: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for nodetool", e);
        }
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                case COPY -> doCopy(unit, params);
                case SYNC_START, SYNC, SYNC_CUTOVER -> doSync(unit, params);
                case SYNC_STOP -> SYNCED; // the source keeps nothing for a sync
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for table {} (operation {}): {}",
                    unit.getType(), ObjectUtils.defaultIfNull(unit.getTableName(), unit.getTableNames()), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    /**
     * Reads in token order, so the cursor is the last row's token. A restart reads that partition
     * again, because it may have been cut in the middle.
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        RateController controller = params.controller();
        try (CqlSession source = connect(unit.getSourceConnectionRef()); CqlSession dest = connect(unit.getDestConnectionRef())) {
            TableMetadata table = table(source, unit.getTableName());
            requireCopyable(table, table(dest, unit.getTableName()));
            controller.onSourceDescribed(estimatedPartitions(source, table), 0);

            TableCopy copy = new TableCopy(table, dest);
            Iterator<Row> rows = copy.read(source, params.getResumeAfter()).iterator();
            AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(rows, BATCH_ROWS, copy::write, controller,
                    MAX_ATTEMPTS_PER_BATCH, copy::cursorOf, params.getCursorListener());
            log.info("COPY of table {} (operation {}): {} rows, {} writes, {} throttled", unit.getTableName(),
                    unit.getOperationId(), result.getItemsWritten(), result.getOpsIssued(), result.getOpsThrottled());
            return result.toWorkUnitResult();
        }
    }

    private WorkUnitResult doSync(WorkUnit unit, DispatchParams params) {
        try (CqlSession source = connect(unit.getSourceConnectionRef()); CqlSession dest = connect(unit.getDestConnectionRef());
                CassandraLiveSync sync = new CassandraLiveSync(source, dest, unit.getTableNames(), params)) {
            switch (unit.getType()) {
                case SYNC_START -> sync.check();
                case SYNC -> sync.follow();
                default -> sync.cutOver();
            }
            return SYNCED;
        }
    }

    /** The statements for one table, and how a row maps onto them. */
    static final class TableCopy {

        /** Values written together: same write time (microseconds) and same remaining TTL (seconds, 0 for none). */
        record Stamp(long writeTime, int ttl) {
        }

        /** Times to live are counted from when a value was copied, so they are never quite equal. */
        private static final int SAME_TTL_SECONDS = 60;

        private final TableMetadata table;
        private final List<ColumnMetadata> columns;
        private final Map<Integer, Integer> stampIndexByColumn = new HashMap<>();
        private final int tokenIndex;
        private final CqlSession dest;
        private final PreparedStatement insert;
        private final long startedAtMicros = TimeUnit.MILLISECONDS.toMicros(Instant.now().toEpochMilli());

        TableCopy(TableMetadata table, CqlSession dest) {
            this.table = table;
            this.dest = dest;
            this.columns = List.copyOf(table.getColumns().values());
            this.tokenIndex = columns.size();
            int next = tokenIndex + 1;
            for (int i = 0; i < columns.size(); i++) {
                if (!table.getPrimaryKey().contains(columns.get(i)) && !isMultiCell(columns.get(i).getType())) {
                    stampIndexByColumn.put(i, next);
                    next += 2;
                }
            }
            this.insert = dest.prepare("INSERT INTO " + name(table) + " (" + names(columns) + ") VALUES ("
                    + columns.stream().map(column -> "?").collect(Collectors.joining(", "))
                    + ") USING TIMESTAMP ? AND TTL ?");
        }

        ResultSet read(CqlSession source, String resumeAfter) {
            return read(source, resumeAfter == null ? Long.MIN_VALUE : Long.parseLong(resumeAfter), Long.MAX_VALUE, resumeAfter != null);
        }

        /** The tokens from and to are included. bounded: false for the older partitioners, whose tokens are not longs. */
        ResultSet read(CqlSession source, long from, long to, boolean bounded) {
            StringBuilder select = new StringBuilder("SELECT ").append(names(columns)).append(", ").append(token(table));
            new TreeMap<>(stampIndexByColumn).keySet().forEach(i -> {
                String column = columns.get(i).getName().asCql(false);
                select.append(", WRITETIME(").append(column).append("), TTL(").append(column).append(')');
            });
            select.append(" FROM ").append(name(table));
            if (bounded) {
                select.append(" WHERE ").append(token(table)).append(" >= ").append(from).append(" AND ").append(token(table)).append(" <= ").append(to);
            }
            SimpleStatementBuilder statement = SimpleStatement.builder(select.toString());
            return source.execute(statement.setPageSize(PAGE_ROWS)
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).build());
        }

        /** Null for the older partitioners, whose tokens are not longs; those copies restart from the first row. */
        String cursorOf(Row row) {
            return row.getColumnDefinitions().get(tokenIndex).getType().equals(DataTypes.BIGINT)
                    ? String.valueOf(row.getLong(tokenIndex)) : null;
        }

        /** Returns the rows the cluster was too busy to accept. Writing a row twice changes nothing. */
        List<Row> write(List<Row> batch) {
            List<List<CompletionStage<?>>> writes = new ArrayList<>();
            for (Row row : batch) {
                writes.add(startWrites(row));
            }
            List<Row> rejected = new ArrayList<>();
            for (int i = 0; i < batch.size(); i++) {
                try {
                    writes.get(i).forEach(write -> write.toCompletableFuture().join());
                } catch (CompletionException e) {
                    if (!isOverload(e.getCause())) {
                        throw new IllegalStateException("INSERT failed: " + e.getCause().getMessage(), e.getCause());
                    }
                    rejected.add(batch.get(i));
                }
            }
            return rejected;
        }

        private List<CompletionStage<?>> startWrites(Row row) {
            return startWrites(row, stampsOf(row));
        }

        /** The columns of a row that are set, by their stamp. The primary key alone if none is. */
        Map<Stamp, List<Integer>> stampsOf(Row row) {
            Map<Stamp, List<Integer>> columnsByStamp = new HashMap<>();
            long newest = Long.MIN_VALUE;
            int longest = 0;
            boolean expires = true;
            for (Map.Entry<Integer, Integer> entry : stampIndexByColumn.entrySet()) {
                int at = entry.getValue();
                if (row.isNull(entry.getKey()) || row.isNull(at)) {
                    continue;
                }
                Stamp stamp = new Stamp(row.getLong(at), row.isNull(at + 1) ? 0 : row.getInt(at + 1));
                columnsByStamp.computeIfAbsent(stamp, s -> new ArrayList<>()).add(entry.getKey());
                newest = Math.max(newest, stamp.writeTime());
                longest = Math.max(longest, stamp.ttl());
                expires &= stamp.ttl() > 0;
            }
            List<Integer> unstamped = new ArrayList<>();
            for (int i = 0; i < columns.size(); i++) {
                if (!row.isNull(i) && !stampIndexByColumn.containsKey(i) && !table.getPrimaryKey().contains(columns.get(i))) {
                    unstamped.add(i);
                }
            }
            // shortcut: Cassandra 4 does not report a stamp for collections or bare keys, so they take the row's newest time, or
            // the start of the copy, and expire only if all else in the row does; read them per element when Cassandra 5 is the minimum.
            if (columnsByStamp.isEmpty()) {
                columnsByStamp.put(new Stamp(startedAtMicros, 0), unstamped);
            } else if (!unstamped.isEmpty()) {
                columnsByStamp.computeIfAbsent(new Stamp(newest, expires ? longest : 0), s -> new ArrayList<>()).addAll(unstamped);
            }
            return columnsByStamp;
        }

        /**
         * The columns to write so that the destination's row becomes the source's. again: an earlier write with the source's times did not
         * change this row, so use one that is certain to win.
         */
        Map<Stamp, List<Integer>> differences(Row from, Row to, long now, boolean again) {
            Map<Stamp, List<Integer>> columnsByStamp = new HashMap<>();
            for (int i = 0; i < columns.size(); i++) {
                if (table.getPrimaryKey().contains(columns.get(i))) {
                    continue;
                }
                ByteBuffer value = from.getBytesUnsafe(i);
                ByteBuffer old = to.getBytesUnsafe(i);
                Integer at = stampIndexByColumn.get(i);
                Stamp stamp = null;
                if (at == null) {
                    stamp = Objects.equals(value, old) ? null : new Stamp(now, 0);
                } else if (value == null) {
                    stamp = old == null ? null : new Stamp(to.getLong(at), 0); // of two equally old, a deletion wins
                } else if (old == null) {
                    stamp = new Stamp(from.getLong(at), ttl(from, at));
                } else if (!value.equals(old) || from.getLong(at) > to.getLong(at) || ttl(from, at) == 0 != (ttl(to, at) == 0)
                        || Math.abs(ttl(from, at) - ttl(to, at)) > SAME_TTL_SECONDS) {
                    stamp = new Stamp(Math.max(from.getLong(at), to.getLong(at) + 1), ttl(from, at));
                }
                if (stamp != null) {
                    columnsByStamp.computeIfAbsent(again ? new Stamp(Math.max(now, stamp.writeTime() + 1), stamp.ttl()) : stamp, s -> new ArrayList<>()).add(i);
                }
            }
            return columnsByStamp;
        }

        private static int ttl(Row row, int at) {
            return row.isNull(at + 1) ? 0 : row.getInt(at + 1);
        }

        /** When the newest value of a row was written. Null if not all of it has a time. */
        Long writtenAt(Row row) {
            if (stampIndexByColumn.size() + table.getPrimaryKey().size() < columns.size()) {
                return null;
            }
            return stampIndexByColumn.values().stream().filter(at -> !row.isNull(at)).map(row::getLong).max(Long::compare).orElse(null);
        }

        List<ByteBuffer> keyOf(Row row) {
            return table.getPrimaryKey().stream().map(column -> ByteBuffer.wrap(Bytes.getArray(row.getBytesUnsafe(columns.indexOf(column))))).toList();
        }

        long tokenOf(Row row) {
            return row.getLong(tokenIndex);
        }

        /** One INSERT per distinct stamp. Columns it does not set are left alone; one that is null in the row is deleted. */
        List<CompletionStage<?>> startWrites(Row row, Map<Stamp, List<Integer>> columnsByStamp) {
            List<CompletionStage<?>> writes = new ArrayList<>();
            columnsByStamp.forEach((stamp, indexes) -> {
                BoundStatementBuilder statement = insert.boundStatementBuilder();
                for (int i = 0; i < columns.size(); i++) {
                    if (indexes.contains(i) || table.getPrimaryKey().contains(columns.get(i))) {
                        // Raw bytes: the types match, so nothing needs decoding.
                        ByteBuffer value = row.getBytesUnsafe(i);
                        statement = statement.setBytesUnsafe(i, value);
                    }
                }
                writes.add(dest.executeAsync(statement
                        .setLong(columns.size(), stamp.writeTime())
                        .setInt(columns.size() + 1, stamp.ttl())
                        .setIdempotence(true)
                        .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                        .build()));
            });
            return writes;
        }
    }

    static boolean isOverload(Throwable error) {
        if (error instanceof AllNodesFailedException all && !all.getAllErrors().isEmpty()) {
            return all.getAllErrors().values().stream().flatMap(List::stream).allMatch(CassandraConnector::isOverload);
        }
        return error instanceof OverloadedException || error instanceof WriteTimeoutException
                || error instanceof UnavailableException || error instanceof DriverTimeoutException
                || error instanceof BusyConnectionException
                || error instanceof NodeUnavailableException; // also when a connection has too many requests under way
    }

    static void requireCopyable(TableMetadata source, TableMetadata dest) {
        for (ColumnMetadata column : source.getColumns().values()) {
            Validate.isTrue(!column.isStatic(), "Tables with static columns are not supported yet: %s", column.getName());
            Validate.isTrue(!column.getType().equals(DataTypes.COUNTER), "Counter tables are not supported yet: %s", column.getName());
            // Values are copied as raw bytes, so another type would be stored as nonsense.
            ColumnMetadata match = dest.getColumns().get(column.getName());
            Validate.isTrue(match != null && match.getType().asCql(true, false).equals(column.getType().asCql(true, false)),
                    "The destination table has no column %s of the same type", column.getName());
        }
        Validate.isTrue(columnNames(source).equals(columnNames(dest)), "The destination table has a different primary key");
    }

    private static List<CqlIdentifier> columnNames(TableMetadata table) {
        return table.getPrimaryKey().stream().map(ColumnMetadata::getName).toList();
    }

    /** Stored as many cells, so it has no single write time. */
    private static boolean isMultiCell(DataType type) {
        return type instanceof ListType list && !list.isFrozen()
                || type instanceof SetType set && !set.isFrozen()
                || type instanceof MapType map && !map.isFrozen()
                || type instanceof UserDefinedType udt && !udt.isFrozen();
    }

    /** Pages through the keys: COUNT(*) on a large table times out. */
    private WorkUnitResult doValidate(WorkUnit unit) {
        if (unit.isChecksum()) {
            try (CqlSession source = connect(unit.getSourceConnectionRef()); CqlSession dest = connect(unit.getDestConnectionRef())) {
                List<ColumnMetadata> columns = List.copyOf(table(source, unit.getTableName()).getColumns().values());
                return WorkUnitResult.compared(digest(source, unit.getTableName(), columns),
                        digest(dest, unit.getTableName(), columns));
            }
        }
        long sourceCount = rowCount(unit.getSourceConnectionRef(), unit.getTableName());
        long destCount = rowCount(unit.getDestConnectionRef(), unit.getTableName());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).sourceCount(sourceCount).destCount(destCount)
                .validationMismatch(sourceCount != destCount).build();
    }

    /** Values only: write times and expiry are not compared. */
    private static ContentDigest digest(CqlSession session, String tableName, List<ColumnMetadata> columns) {
        ContentDigest digest = new ContentDigest();
        for (Row row : session.execute(SimpleStatement.builder("SELECT " + names(columns) + " FROM " + name(table(session, tableName)))
                .setPageSize(PAGE_ROWS).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).build())) {
            for (int i = 0; i < columns.size(); i++) {
                ByteBuffer value = row.getBytesUnsafe(i);
                digest.add(value == null ? null : Bytes.getArray(value));
            }
            digest.endItem();
        }
        return digest;
    }

    private long rowCount(String connectionRef, String tableName) {
        try (CqlSession session = connect(connectionRef)) {
            TableMetadata table = table(session, tableName);
            long count = 0;
            for (Iterator<Row> rows = session.execute(SimpleStatement.builder("SELECT " + token(table) + " FROM " + name(table))
                    .setPageSize(PAGE_ROWS).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).build())
                    .iterator(); rows.hasNext(); rows.next()) {
                count++;
            }
            return count;
        }
    }

    /** One node's estimate, for progress only. */
    private static long estimatedPartitions(CqlSession session, TableMetadata table) {
        long partitions = 0;
        for (Row row : session.execute(SimpleStatement.newInstance(
                "SELECT partitions_count FROM system.size_estimates WHERE keyspace_name = ? AND table_name = ?",
                table.getKeyspace().asInternal(), table.getName().asInternal()))) {
            partitions += row.getLong(0);
        }
        return partitions;
    }

    static TableMetadata table(CqlSession session, String tableName) {
        CqlIdentifier keyspace = session.getKeyspace().orElseThrow();
        return session.getMetadata().getKeyspace(keyspace)
                .flatMap(metadata -> metadata.getTable(CqlIdentifier.fromInternal(tableName)))
                .orElseThrow(() -> new IllegalArgumentException("No table " + tableName + " in keyspace " + keyspace));
    }

    /** Without the keyspace, because the destination's may have another name; the session supplies it. */
    static String name(TableMetadata table) {
        return table.getName().asCql(false);
    }

    private static String token(TableMetadata table) {
        return "token(" + names(table.getPartitionKey()) + ")";
    }

    static String names(List<ColumnMetadata> columns) {
        return columns.stream().map(column -> column.getName().asCql(false)).collect(Collectors.joining(", "));
    }

    private CqlSession connect(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        lastUsed = target;
        return connect(target);
    }

    private CqlSession connect(Target target) {
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        CassandraCredentials credentials = credentialResolver.resolve(target.getCredentialRef());
        CqlSessionBuilder builder = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(
                        Validate.notBlank(config.get("contactPoint"), "Cassandra contactPoint is required"),
                        Integer.parseInt(StringUtils.defaultIfBlank(config.get("port"), "9042"))))
                .withLocalDatacenter(Validate.notBlank(config.get("localDatacenter"), "Cassandra localDatacenter is required"))
                .withKeyspace(CqlIdentifier.fromInternal(Validate.notBlank(config.get("keyspace"), "Cassandra keyspace is required")));
        if (StringUtils.isNotBlank(credentials.getUsername())) {
            builder.withAuthCredentials(credentials.getUsername(), credentials.getPassword());
        }
        if (!"false".equalsIgnoreCase(config.get("tls"))) {
            try {
                builder.withSslEngineFactory(new ProgrammaticSslEngineFactory(SSLContext.getDefault(), null, true));
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("No default SSLContext available for Cassandra TLS", e);
            }
        }
        return builder.build();
    }
}
