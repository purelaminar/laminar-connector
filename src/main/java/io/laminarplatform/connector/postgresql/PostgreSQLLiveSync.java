package io.laminarplatform.connector.postgresql;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.SyncStatus;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.Validate;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

/**
 * Keeps the destination's tables equal to the source's while the source is written to, from PostgreSQL's logical
 * replication. The source remembers how far the destination is, so nothing is stored on the destination.
 *
 * <p>The rows that the copy wrote, and after a reconnect some changes too, are newer than the first changes
 * received. Those changes take a row back to an older state, and the ones that follow bring it forward again. On
 * the way, an old row can claim a unique value that another row has by now. It must then have changed again since, so
 * it is left out, and written when that later change arrives. See Session.catchingUp.
 */
@Slf4j
final class PostgreSQLLiveSync {

    /** Without it, the driver quotes the row of a failed write, and fails itself if a column has bytes. */
    static final Map<String, String> DESTINATION = Map.of("logServerErrorDetail", "false");
    /** IntervalStyle: one that any destination reads the same way. */
    static final Map<String, String> REPLICATION = Map.of("replication", "database", "assumeMinServerVersion", "13",
            "preferQueryMode", "simple", "options", "-c IntervalStyle=postgres");

    private static final int MAX_NAME_LENGTH = 63;
    private static final int MAX_PENDING_ROWS = 500;
    private static final int MAX_PENDING_CHARS = 4_000_000;
    private static final long REPORT_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    /** Writes many small transactions of the source as one, still in order and never in part. */
    private static final long COMMIT_INTERVAL_NANOS = Duration.ofMillis(200).toNanos();
    private static final int STATUS_INTERVAL_MS = 1_000;
    private static final long IDLE_MS = 10;
    private static final long RECONNECT_WAIT_MS = 1_000;
    /** A server may take minutes to restart or fail over. */
    private static final long RECONNECT_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();
    private static final Set<String> CONFLICTS = Set.of("23505", "23P01"); // unique and exclusion constraints
    private static final String SLOT_IN_USE = "55006";
    /** Connection lost, server stopping or starting, too many connections, deadlock. */
    private static final List<String> PASSING = List.of("08", "57P", "53300", "40", SLOT_IN_USE);
    /** The table and, if it is partitioned, its partitions. Takes the table's name twice. */
    private static final String WITH_PARTITIONS =
            "(SELECT to_regclass(?)::oid UNION SELECT relid::oid FROM pg_partition_tree(to_regclass(?)))";

    /** Names both the replication slot and the publication. */
    private final String slot;
    private final List<String> tables;
    private final JdbcCopy.ConnectionFactory source;
    private final JdbcCopy.ConnectionFactory dest;
    private final JdbcCopy.ConnectionFactory replication;
    private long lastAnswer = System.nanoTime();

    PostgreSQLLiveSync(String operationId, List<String> tables, JdbcCopy.ConnectionFactory source,
            JdbcCopy.ConnectionFactory dest, JdbcCopy.ConnectionFactory replication) {
        Validate.notBlank(operationId, "A live sync needs an operationId");
        this.slot = "laminar_" + operationId.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]", "_");
        Validate.isTrue(slot.length() <= MAX_NAME_LENGTH, "The operationId %s is too long for a live sync", operationId);
        this.tables = tables;
        this.source = source;
        this.dest = dest;
        this.replication = replication;
    }

    /** Does nothing if it was already started. Waits for the transactions that are open on the source. */
    void start() throws SQLException {
        Validate.notEmpty(tables, "A live sync needs tableNames");
        try (Connection src = source.open(); Connection dst = dest.open(); Statement sql = src.createStatement()) {
            if (query(src, "SELECT 1 FROM pg_replication_slots WHERE slot_name = ?", slot) != null) {
                return;
            }
            String walLevel = query(src, "SHOW wal_level");
            Validate.validState("logical".equals(walLevel),
                    "The source has wal_level=%s. Set it to logical and restart the source.", walLevel);
            for (String table : tables) {
                check(src, dst, table);
            }
            sql.execute("DROP PUBLICATION IF EXISTS " + slot);
            sql.execute("CREATE PUBLICATION " + slot + " FOR TABLE "
                    + tables.stream().map(PostgreSQLLiveSync::quote).collect(Collectors.joining(", "))
                    + " WITH (publish_via_partition_root = true)");
            try {
                query(src, "SELECT pg_create_logical_replication_slot(?, 'pgoutput')", slot);
            } catch (SQLException e) {
                sql.execute("DROP PUBLICATION " + slot);
                throw e;
            }
        }
    }

    private static void check(Connection src, Connection dst, String table) throws SQLException {
        String name = quote(table);
        requireSameShape(src, dst, table);
        Validate.validState(holds(src, "SELECT bool_and(relreplident IN ('d', 'f')) FROM pg_class WHERE oid IN "
                + WITH_PARTITIONS, name, name), "Table %s needs REPLICA IDENTITY DEFAULT or FULL on the source", table);
        Validate.validState(!holds(src, "SELECT EXISTS (SELECT 1 FROM pg_attribute a WHERE attrelid = to_regclass(?)"
                + " AND NOT attisdropped AND (attgenerated <> '' OR attidentity = 'a' AND NOT EXISTS (SELECT 1 FROM pg_index"
                + " WHERE indrelid = attrelid AND indisprimary AND attnum = ANY (indkey))))", name),
                "Table %s has a generated column outside its primary key, which cannot be written", table);
        Validate.validState(!holds(dst, "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgenabled IN ('O', 'A') AND tgrelid IN "
                + WITH_PARTITIONS + ")", name, name), "Table %s has triggers, foreign keys or deferrable constraints on the"
                + " destination. Remove or disable them until after the cutover.", table);
        Validate.validState(!holds(dst, "SELECT EXISTS (SELECT 1 FROM " + name + ")"),
                "Table %s is not empty on the destination", table);
        Validate.validState(sequences(dst, table).keySet().containsAll(sequences(src, table).keySet()),
                "Table %s has a column that is numbered by a sequence on the source but not on the destination", table);
    }

    /** Can be repeated, and after a sync that never started. */
    void stop() throws SQLException {
        try (Connection src = source.open(); Statement sql = src.createStatement()) {
            long giveUp = System.nanoTime() + RECONNECT_LIMIT_NANOS;
            while (true) {
                try {
                    query(src, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots"
                            + " WHERE slot_name = ? AND active", slot);
                    query(src, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = ?", slot);
                    break;
                } catch (SQLException e) {
                    if (!SLOT_IN_USE.equals(e.getSQLState()) || System.nanoTime() > giveUp) {
                        throw e;
                    }
                    pause(IDLE_MS);
                }
            }
            sql.execute("DROP PUBLICATION IF EXISTS " + slot);
        }
    }

    /** Applies changes until cancelled or, for a cutover, until there are none left. Reconnects when it has to. */
    void follow(DispatchParams params, boolean cutover) throws SQLException {
        Validate.notEmpty(tables, "A live sync needs tableNames");
        while (true) {
            try (Connection src = source.open(); Connection dst = dest.open(); Connection stream = replication.open()) {
                Session session = new Session(src, dst, stream, params);
                if (cutover) {
                    session.cutOver();
                    return;
                }
                session.applyUntil(Long.MAX_VALUE);
            } catch (SQLException e) {
                String state = String.valueOf(e.getSQLState());
                if (PASSING.stream().noneMatch(state::startsWith) || System.nanoTime() - lastAnswer > RECONNECT_LIMIT_NANOS) {
                    throw e;
                }
                log.warn("Live sync {} reconnects: {}", slot, e.getMessage());
            }
            if (params.controller().cancelled()) {
                throw new CancellationException("Cancelled");
            }
            pause(RECONNECT_WAIT_MS);
        }
    }

    /** A column's name with its type, and the primary key. */
    private record Shape(Map<String, String> columns, Set<String> key) {
    }

    /** One table as the source sends it, and its changes that are not yet written. */
    private record Relation(String table, List<String> columns, List<Integer> key, List<Change> pending) {
        String into() {
            return quote(table);
        }

        String where() {
            return " WHERE " + key.stream().map(i -> quoteName(columns.get(i)) + " = ?").collect(Collectors.joining(" AND "));
        }

        List<String> keyOf(List<String> row) {
            return key.stream().map(row::get).toList();
        }
    }

    /** A statement for one row. partial: it updates only some columns, so the row must already be there. */
    private record Change(String sql, List<String> values, List<String> key, boolean partial) {
    }

    /** A row as sent: null for NULL, and the columns that were left out because they are large and did not change. */
    private record Row(List<String> values, Set<Integer> unchanged) {
    }

    /** One set of connections. */
    private final class Session {
        private final Connection src;
        private final Connection dst;
        private final DispatchParams params;
        private final PGReplicationStream stream;
        private final Map<String, String> tablesByName = new HashMap<>();
        private final Map<Integer, Relation> relations = new HashMap<>();
        private int pendingRows;
        private long pendingChars;
        /** Everything the source committed before this is on the destination. */
        private long position;
        /** The end of the last transaction received in full. */
        private long received;
        private long changes;
        private boolean inTransaction;
        private long lastCommit;
        private long lastReport;
        /** The destination may have rows as they were at any time up to this. */
        private long newestRow;
        /** Whether the current transaction is older than newestRow, so that it may conflict with newer rows. */
        private boolean catchingUp;

        Session(Connection src, Connection dst, Connection replication, DispatchParams params) throws SQLException {
            this.src = src;
            this.dst = dst;
            this.params = params;
            dst.setAutoCommit(false);
            for (String table : tables) {
                tablesByName.put(query(src, "SELECT nspname || '.' || relname FROM pg_class c"
                        + " JOIN pg_namespace n ON n.oid = relnamespace WHERE c.oid = to_regclass(?)", quote(table)), table);
            }
            String confirmed = query(src, "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = ?", slot);
            Validate.validState(confirmed != null, "The source no longer keeps changes for this sync. It has to start over.");
            position = lsn(confirmed);
            received = position;
            newestRow = newestRow();
            stream = replication.unwrap(PGConnection.class).getReplicationAPI().replicationStream().logical()
                    .withSlotName(slot).withSlotOption("proto_version", 1).withSlotOption("publication_names", slot)
                    .withStatusInterval(STATUS_INTERVAL_MS, TimeUnit.MILLISECONDS).start();
        }

        void cutOver() throws SQLException {
            applyUntil(endOfLog());
            for (String table : tables) {
                String name = quote(table);
                Validate.validState(!holds(src, "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE mode = 'RowExclusiveLock' AND database ="
                        + " (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation IN " + WITH_PARTITIONS + ")",
                        name, name), "A transaction on the source is still writing to %s. Stop the writes and cut over again.", table);
            }
            long before = changes;
            applyUntil(endOfLog());
            Validate.validState(changes == before,
                    "The source was written to after the cutover began. Stop the writes and cut over again.");
            for (String table : tables) {
                requireSameShape(src, dst, table);
                Map<String, String> ofDest = sequences(dst, table);
                for (Map.Entry<String, String> sequence : sequences(src, table).entrySet()) {
                    String name = ofDest.get(sequence.getKey());
                    Validate.validState(name != null, "Column %s of %s has no sequence on the destination", sequence.getKey(), table);
                    try (Statement sql = src.createStatement();
                            ResultSet rs = sql.executeQuery("SELECT last_value, is_called FROM " + sequence.getValue())) {
                        rs.next();
                        query(dst, "SELECT setval(?::regclass, ?::bigint, ?::boolean)", name, rs.getString(1), rs.getString(2));
                    }
                }
            }
            dst.commit();
        }

        /** Writes a mark that is flushed to disk together with everything committed before it, and returns where it ends. */
        private long endOfLog() throws SQLException {
            src.setAutoCommit(false);
            try (Statement sql = src.createStatement()) {
                sql.execute("SET LOCAL synchronous_commit = local");
                sql.execute("SELECT pg_logical_emit_message(true, 'laminar', 'cutover')");
                src.commit();
            } finally {
                src.setAutoCommit(true);
            }
            return lsn(query(src, "SELECT pg_current_wal_flush_lsn()"));
        }

        void applyUntil(long end) throws SQLException {
            while (position < end) {
                if (params.controller().cancelled()) {
                    throw new CancellationException("Cancelled");
                }
                if (!inTransaction && System.nanoTime() - lastCommit > COMMIT_INTERVAL_NANOS) {
                    // The server had nothing of these tables left up to here, whatever else it logged.
                    received = Math.max(received, stream.getLastReceiveLSN().asLong());
                    commit();
                }
                if (System.nanoTime() - lastReport > REPORT_INTERVAL_NANOS) {
                    report();
                }
                ByteBuffer message = stream.readPending();
                if (message == null) {
                    pause(IDLE_MS);
                } else {
                    receive(message);
                }
            }
        }

        private void commit() throws SQLException {
            flush();
            dst.commit();
            position = received;
            lastCommit = System.nanoTime();
            stream.setAppliedLSN(LogSequenceNumber.valueOf(position));
            stream.setFlushedLSN(LogSequenceNumber.valueOf(position));
        }

        private void report() throws SQLException {
            try (PreparedStatement sql = src.prepareStatement("SELECT pg_current_wal_lsn(),"
                    + " pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name = ?")) {
                sql.setString(1, slot);
                try (ResultSet rs = sql.executeQuery()) {
                    if (rs.next() && params.getSyncListener() != null) {
                        params.getSyncListener().accept(new SyncStatus(Math.max(0, lsn(rs.getString(1)) - position), rs.getLong(2)));
                    }
                }
            }
            lastReport = System.nanoTime();
            lastAnswer = lastReport;
        }

        /** PostgreSQL's "Logical Replication Message Formats", protocol version 1. */
        private void receive(ByteBuffer in) throws SQLException {
            char type = (char) in.get();
            switch (type) {
                case 'B' -> {
                    inTransaction = true;
                    boolean older = in.getLong() <= newestRow;
                    if (catchingUp && !older) {
                        flush();
                    }
                    catchingUp = older;
                }
                case 'C' -> {
                    in.get(); // flags
                    in.getLong(); // where the commit starts
                    received = in.getLong();
                    inTransaction = false;
                }
                case 'R' -> describe(in);
                case 'I' -> {
                    Relation relation = relation(in);
                    in.get(); // 'N'
                    add(relation, upsert(relation, row(in).values()));
                }
                case 'U' -> update(in);
                case 'D' -> {
                    Relation relation = relation(in);
                    in.get(); // 'K' or 'O'
                    add(relation, delete(relation, relation.keyOf(row(in).values())));
                }
                case 'T' -> truncate(in);
                case 'O', 'Y' -> { } // where a change was first made; the name of a type
                default -> throw new IllegalStateException("The source sent an unknown message: " + type);
            }
        }

        /** Sent before a table's first change, and again after its structure changed. */
        private void describe(ByteBuffer in) throws SQLException {
            flush();
            int id = in.getInt();
            String name = text(in) + "." + text(in);
            String table = tablesByName.get(name);
            if (table == null) {
                return; // a partition, whose changes come under its parent's name
            }
            in.get(); // replica identity
            List<String> columns = new ArrayList<>();
            for (int left = in.getShort(); left > 0; left--) {
                in.get(); // flags
                columns.add(text(in));
                in.getInt(); // type
                in.getInt(); // type modifier
            }
            Shape shape = requireSameShape(src, dst, table);
            Validate.validState(shape.columns().keySet().equals(new TreeSet<>(columns)),
                    "The structure of table %s changed on the source during the sync", table);
            relations.put(id, new Relation(table, columns,
                    IntStream.range(0, columns.size()).filter(i -> shape.key().contains(columns.get(i))).boxed().toList(),
                    new ArrayList<>()));
        }

        private Relation relation(ByteBuffer in) {
            Relation relation = relations.get(in.getInt());
            Validate.validState(relation != null, "The source sent a change of a table that is not part of this sync");
            return relation;
        }

        private void update(ByteBuffer in) throws SQLException {
            Relation relation = relation(in);
            List<String> oldKey = null;
            if (in.get() != 'N') {
                oldKey = relation.keyOf(row(in).values());
                in.get(); // 'N'
            }
            Row row = row(in);
            List<String> key = relation.keyOf(row.values());
            boolean moved = oldKey != null && !oldKey.equals(key);
            if (moved) {
                add(relation, delete(relation, oldKey));
            }
            if (row.unchanged().isEmpty()) {
                add(relation, upsert(relation, row.values()));
                return;
            }
            List<Integer> sent = IntStream.range(0, relation.columns().size())
                    .filter(i -> !relation.key().contains(i) && !row.unchanged().contains(i)).boxed().toList();
            if (moved || sent.isEmpty()) {
                flush(relation);
                readAgain(relation, key);
                return;
            }
            List<String> values = new ArrayList<>(sent.stream().map(row.values()::get).toList());
            values.addAll(key);
            add(relation, new Change("UPDATE " + relation.into() + " SET " + sent.stream()
                    .map(i -> quoteName(relation.columns().get(i)) + " = ?").collect(Collectors.joining(", "))
                    + relation.where(), values, key, true));
        }

        private void truncate(ByteBuffer in) throws SQLException {
            flush();
            int count = in.getInt();
            in.get(); // options
            List<String> names = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                names.add(relation(in).into());
            }
            try (Statement sql = dst.createStatement()) {
                sql.execute("TRUNCATE " + String.join(", ", names));
            }
            changes++;
        }

        private void add(Relation relation, Change change) throws SQLException {
            List<Change> pending = relation.pending();
            if (!pending.isEmpty() && !pending.get(0).sql().equals(change.sql())) {
                flush(relation);
            }
            pending.add(change);
            changes++;
            pendingRows++;
            for (String value : change.values()) {
                pendingChars += value == null ? 0 : value.length();
            }
            if (pendingRows >= MAX_PENDING_ROWS || pendingChars >= MAX_PENDING_CHARS) {
                flush();
            }
        }

        /** The tables' order does not matter: the destination has no foreign keys or triggers. */
        private void flush() throws SQLException {
            for (Relation relation : relations.values()) {
                flush(relation);
            }
            pendingRows = 0;
            pendingChars = 0;
        }

        private void flush(Relation relation) throws SQLException {
            List<Change> pending = List.copyOf(relation.pending());
            relation.pending().clear();
            if (!pending.isEmpty()) {
                write(relation, pending);
            }
        }

        private void write(Relation relation, List<Change> batch) throws SQLException {
            Savepoint before = catchingUp ? dst.setSavepoint() : null;
            int[] counts;
            try (PreparedStatement sql = dst.prepareStatement(batch.get(0).sql())) {
                for (Change change : batch) {
                    bind(sql, change.values());
                    sql.addBatch();
                }
                counts = sql.executeBatch();
            } catch (SQLException e) {
                if (before == null || !CONFLICTS.contains(e.getSQLState())) {
                    throw e.getNextException() == null ? e : e.getNextException(); // a batch's own message quotes the rows
                }
                dst.rollback(before);
                if (batch.size() > 1) {
                    int half = batch.size() / 2;
                    write(relation, batch.subList(0, half));
                    write(relation, batch.subList(half, batch.size()));
                } else {
                    // A newer row has the value, so a later change of this one follows. Without the row, that change is
                    // written in full even if it leaves columns out.
                    write(relation, List.of(delete(relation, batch.get(0).key())));
                }
                return;
            }
            if (before != null) {
                dst.releaseSavepoint(before);
            }
            for (int i = 0; i < counts.length; i++) {
                if (counts[i] == 0 && batch.get(i).partial()) {
                    readAgain(relation, batch.get(i).key());
                }
            }
        }

        /** For a change that leaves columns out of a row the destination does not have. */
        private void readAgain(Relation relation, List<String> key) throws SQLException {
            List<String> row = new ArrayList<>();
            try (PreparedStatement sql = src.prepareStatement("SELECT " + relation.columns().stream()
                    .map(column -> quoteName(column) + "::text").collect(Collectors.joining(", "))
                    + " FROM " + relation.into() + relation.where())) {
                bind(sql, key);
                try (ResultSet rs = sql.executeQuery()) {
                    if (!rs.next()) {
                        return; // deleted since, which is still to come
                    }
                    for (int i = 1; i <= relation.columns().size(); i++) {
                        row.add(rs.getString(i));
                    }
                }
            }
            newestRow = newestRow();
            catchingUp = true;
            write(relation, List.of(upsert(relation, row)));
        }

        private long newestRow() throws SQLException {
            return lsn(query(src, "SELECT pg_current_wal_insert_lsn()"));
        }
    }

    private static Change upsert(Relation relation, List<String> row) {
        List<String> names = relation.columns().stream().map(PostgreSQLLiveSync::quoteName).toList();
        String set = IntStream.range(0, names.size()).filter(i -> !relation.key().contains(i))
                .mapToObj(i -> names.get(i) + " = EXCLUDED." + names.get(i)).collect(Collectors.joining(", "));
        return new Change("INSERT INTO " + relation.into() + " (" + String.join(", ", names) + ") OVERRIDING SYSTEM VALUE VALUES ("
                + String.join(", ", Collections.nCopies(names.size(), "?")) + ") ON CONFLICT ("
                + relation.key().stream().map(names::get).collect(Collectors.joining(", ")) + ") DO "
                + (set.isEmpty() ? "NOTHING" : "UPDATE SET " + set), row, relation.keyOf(row), false);
    }

    private static Change delete(Relation relation, List<String> key) {
        return new Change("DELETE FROM " + relation.into() + relation.where(), key, key, false);
    }

    private static Row row(ByteBuffer in) {
        List<String> values = new ArrayList<>();
        Set<Integer> unchanged = new TreeSet<>();
        int columns = in.getShort();
        for (int i = 0; i < columns; i++) {
            char kind = (char) in.get();
            if (kind == 't') {
                byte[] text = new byte[in.getInt()];
                in.get(text);
                values.add(new String(text, StandardCharsets.UTF_8));
            } else {
                values.add(null);
                if (kind == 'u') {
                    unchanged.add(i);
                }
            }
        }
        return new Row(values, unchanged);
    }

    /** Text up to a zero byte. */
    private static String text(ByteBuffer in) {
        int start = in.position();
        while (in.get() != 0) {
            continue;
        }
        byte[] text = new byte[in.position() - start - 1];
        in.position(start).get(text).get();
        return new String(text, StandardCharsets.UTF_8);
    }

    private static Shape requireSameShape(Connection src, Connection dst, String table) throws SQLException {
        Shape shape = shape(src, table);
        Validate.validState(!shape.columns().isEmpty(), "Table %s is not on the source", table);
        Validate.validState(!shape.key().isEmpty(), "Table %s has no primary key, which a live sync needs", table);
        Shape other = shape(dst, table);
        Validate.validState(shape.equals(other), "Table %s is not the same on both sides. Source: %s, key %s. Destination: %s, key %s.",
                table, shape.columns(), shape.key(), other.columns(), other.key());
        return shape;
    }

    private static Shape shape(Connection connection, String table) throws SQLException {
        Shape shape = new Shape(new TreeMap<>(), new TreeSet<>());
        try (PreparedStatement sql = connection.prepareStatement("SELECT attname, format_type(atttypid, atttypmod),"
                + " EXISTS (SELECT 1 FROM pg_index WHERE indrelid = attrelid AND indisprimary AND indimmediate"
                + " AND attnum = ANY ((indkey::int2[])[0:indnkeyatts - 1]))"
                + " FROM pg_attribute WHERE attrelid = to_regclass(?) AND attnum > 0 AND NOT attisdropped")) {
            sql.setString(1, quote(table));
            try (ResultSet rs = sql.executeQuery()) {
                while (rs.next()) {
                    shape.columns().put(rs.getString(1), rs.getString(2));
                    if (rs.getBoolean(3)) {
                        shape.key().add(rs.getString(1));
                    }
                }
            }
        }
        return shape;
    }

    /** The sequence that numbers each column: an identity's own, or the one its default uses. */
    private static Map<String, String> sequences(Connection connection, String table) throws SQLException {
        Map<String, String> sequences = new TreeMap<>();
        try (PreparedStatement sql = connection.prepareStatement("SELECT a.attname, s.oid::regclass::text FROM pg_attribute a"
                + " LEFT JOIN pg_attrdef f ON f.adrelid = a.attrelid AND f.adnum = a.attnum"
                + " JOIN pg_depend d ON d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass"
                + " AND d.refobjid = a.attrelid AND d.refobjsubid = a.attnum AND d.deptype = 'i'"
                + " OR d.classid = 'pg_attrdef'::regclass AND d.objid = f.oid AND d.refclassid = 'pg_class'::regclass"
                + " JOIN pg_class s ON s.relkind = 'S' AND s.oid IN (d.objid, d.refobjid)"
                + " WHERE a.attrelid = to_regclass(?) AND a.attnum > 0 AND NOT a.attisdropped")) {
            sql.setString(1, quote(table));
            try (ResultSet rs = sql.executeQuery()) {
                while (rs.next()) {
                    sequences.put(rs.getString(1), rs.getString(2));
                }
            }
        }
        return sequences;
    }

    private static boolean holds(Connection connection, String sql, String... values) throws SQLException {
        return "t".equals(query(connection, sql, values));
    }

    /** The first column of the first row, or null if there is none. */
    private static String query(Connection connection, String sql, String... values) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bind(statement, List.of(values));
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    /** As text, which the server reads as whatever type the column has (see stringtype in PostgreSQLConnector). */
    private static void bind(PreparedStatement statement, List<String> values) throws SQLException {
        for (int i = 0; i < values.size(); i++) {
            statement.setString(i + 1, values.get(i));
        }
    }

    private static long lsn(String text) {
        return LogSequenceNumber.valueOf(text).asLong();
    }

    private static String quote(String table) {
        return JdbcCopy.quote(PostgreSQLConnector.DIALECT, table);
    }

    private static String quoteName(String name) {
        return '"' + name.replace("\"", "\"\"") + '"';
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted");
        }
    }
}
