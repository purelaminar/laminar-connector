package io.laminarplatform.connector.mysql;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.json.JsonBinary;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.SyncStatus;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;

/**
 * Keeps the destination's tables equal to the source's while the source is written to, from MySQL's binary log. The
 * source does not remember how far the destination is, so that is reported as a cursor and has to be given back.
 *
 * <p>The rows that the copy wrote, and after a reconnect some changes too, are newer than the first changes
 * received. Those changes take a row back to an older state, and the ones that follow bring it forward again. On the
 * way, an old row can claim a unique value that another row has by now. That other row must have changed again since, and
 * every change has the whole row, so it is removed, and written when that later change arrives. See Session.catchingUp.
 */
@Slf4j
final class MySQLLiveSync {

    @FunctionalInterface
    interface LogReader {
        MySQLBinlog open(Set<String> tables, String file, long position) throws SQLException;
    }

    private static final int MAX_PENDING_ROWS = 500;
    private static final int MAX_PENDING_BYTES = 4_000_000;
    /** MySQL's limit is 65,535 for one statement. */
    private static final int MAX_PARAMETERS = 60_000;
    private static final long REPORT_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    /** Writes many small transactions of the source as one, still in order and never in part. */
    private static final long COMMIT_INTERVAL_NANOS = Duration.ofMillis(200).toNanos();
    private static final long IDLE_MS = 10;
    private static final long RECONNECT_WAIT_MS = 1_000;
    /** A server may take minutes to restart or fail over. */
    private static final long RECONNECT_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();
    /** Other sessions' writes wait behind a lock that waits, so it gives up soon and leaves them time in between. */
    private static final int LOCK_WAIT_SECONDS = 3;
    private static final long LOCK_RETRY_MS = 10_000;
    private static final long LOCK_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();
    private static final int LOCK_TIMEOUT = 1205;
    private static final int DUPLICATE_KEY = 1062;
    /** Connection lost, deadlock. */
    private static final List<String> PASSING = List.of("08", "40");
    private static final int FIRST_MAJOR_VERSION = 8;
    private static final int YEAR_ZERO = 1900; // how the library reads the year 0000

    private static final String THIS_TABLE = "TABLE_SCHEMA = ? AND TABLE_NAME = ?";
    /** What a key is found by. The others do not compare equal to themselves, or not with an index. */
    private static final Set<String> KEY_TYPES = Set.of("tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "char",
            "varchar", "binary", "varbinary", "date", "datetime", "timestamp", "time", "year", "enum");
    private static final Map<String, String> SETTINGS = new TreeMap<>(Map.of("log_bin", "ON", "binlog_format", "ROW",
            "binlog_row_image", "FULL", "binlog_row_value_options", "", "binlog_transaction_compression", "OFF",
            "log_slave_updates", "ON"));

    private static final Pattern LEADING_COMMENTS = Pattern.compile("^(?:\\s+|/\\*(?!!).*?\\*/|(?:-- |#)[^\\n]*(?:\\n|$))+", Pattern.DOTALL);
    private static final String NAME = "(`(?:[^`]|``)+`|[^\\s`.;/]+)";
    private static final Pattern TRUNCATE = Pattern.compile("TRUNCATE\\s+(?:TABLE\\s+)?(?:" + NAME + "\\s*\\.\\s*)?" + NAME
            + "\\s*(?:;|/\\*.*)?\\s*", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    /** Statements that can name a table without changing its rows, except through its structure, which is then compared. */
    private static final Pattern HARMLESS = Pattern.compile("(?:ALTER\\s+TABLE\\b(?!.*\\b(?:PARTITION|TABLESPACE|RENAME(?!\\s+(?:INDEX|KEY|COLUMN)\\b))\\b)"
            + "|CREATE\\s+(?:\\w+\\s+)?INDEX\\b|DROP\\s+INDEX\\b|(?:CREATE|DROP)\\s+(?:/\\*!\\d+\\s+)?TEMPORARY\\b"
            + "|CREATE\\b(?!\\s+TABLE\\b).*?\\b(?:VIEW|TRIGGER|PROCEDURE|FUNCTION|EVENT)\\b"
            + "|DROP\\s+(?:VIEW|TRIGGER|PROCEDURE|FUNCTION|EVENT)\\b|(?:ANALYZE|OPTIMIZE|GRANT|REVOKE|FLUSH|SAVEPOINT|ROLLBACK)\\b).*",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private final List<String> tables;
    private final JdbcCopy.ConnectionFactory source;
    private final JdbcCopy.ConnectionFactory dest;
    private final LogReader logs;
    private long lastAnswer = System.nanoTime();

    MySQLLiveSync(List<String> tables, JdbcCopy.ConnectionFactory source, JdbcCopy.ConnectionFactory dest, LogReader logs) {
        Validate.notEmpty(tables, "A live sync needs tableNames");
        this.tables = tables;
        this.source = source;
        this.dest = dest;
        this.logs = logs;
    }

    private record Position(String file, long offset) implements Comparable<Position> {
        /** The files are numbered, with more digits once they run out. */
        @Override
        public int compareTo(Position other) {
            int byFile = Long.compare(number(file), number(other.file));
            return byFile != 0 ? byFile : Long.compare(offset, other.offset);
        }

        private static long number(String file) {
            return Long.parseLong(StringUtils.substringAfterLast(file, "."));
        }
    }

    /** server: another one's log has other content at the same position. structure: see structure(). */
    private record Cursor(String server, String structure, Position position) {
        static Cursor parse(String cursor) {
            Validate.validState(cursor != null, "It is not known how far this sync was. It has to start over.");
            String[] parts = cursor.split("/", 4);
            return new Cursor(parts[0], parts[1], new Position(parts[3], Long.parseLong(parts[2])));
        }

        @Override
        public String toString() {
            return String.join("/", server, structure, String.valueOf(position.offset()), position.file());
        }
    }

    private record Column(String name, String dataType, String type, String charset, String collation, int bytes) {
        boolean unsigned() {
            return type.contains("unsigned");
        }
    }

    /** One table, with the columns in the order of the log. pending has the rows to write, by key. */
    private record Table(String quoted, List<Column> columns, List<Integer> key, Map<List<Object>, Pending> pending) {
        List<Object> keyOf(List<Object> row) {
            return key.stream().map(row::get).toList();
        }
    }

    /** row is null for one that was deleted. existed: whether the destination has the key, before this is written. */
    private record Pending(boolean existed, List<Object> row) {
    }

    /** Where the changes start that the copies may miss. Can be repeated until the copies begin. */
    String start(DispatchParams params) throws SQLException {
        try (Connection src = source.open(); Connection dst = dest.open()) {
            checkServer(src);
            Map<String, Table> all = new LinkedHashMap<>();
            for (String table : tables) {
                all.put(checkTable(src, dst, table), describe(src, table));
            }
            Cursor cursor = new Cursor(query(src, "SELECT @@server_uuid"), structure(all), lockedPosition(src, params));
            logs.open(all.keySet(), cursor.position().file(), cursor.position().offset()).close(); // the login may read it
            return cursor.toString();
        }
    }

    private static void checkServer(Connection src) throws SQLException {
        String version = query(src, "SELECT VERSION()");
        Validate.validState(!version.contains("MariaDB") && src.getMetaData().getDatabaseMajorVersion() >= FIRST_MAJOR_VERSION,
                "A live sync needs MySQL 8.0 or later on the source, which has %s", version);
        try (Statement sql = src.createStatement(); ResultSet rs = sql.executeQuery("SHOW GLOBAL VARIABLES WHERE Variable_name IN ('"
                + String.join("', '", SETTINGS.keySet()) + "')")) {
            while (rs.next()) {
                String needed = SETTINGS.get(rs.getString(1).toLowerCase(Locale.ROOT));
                Validate.validState(needed.equalsIgnoreCase(rs.getString(2)), "The source has %s=%s. A live sync needs '%s'.",
                        rs.getString(1), rs.getString(2), needed);
            }
        }
    }

    /** Returns the table's name as the log has it. */
    private static String checkTable(Connection src, Connection dst, String table) throws SQLException {
        Table ofSource = describe(src, table);
        Table ofDest = describe(dst, table);
        Validate.validState(!ofSource.columns().isEmpty(), "Table %s is not on the source", table);
        Validate.validState(!ofSource.key().isEmpty(), "Table %s has no primary key, which a live sync needs", table);
        Validate.validState(shape(ofSource).equals(shape(ofDest)), "Table %s is not the same on both sides. Source: %s."
                + " Destination: %s.", table, shape(ofSource), shape(ofDest));
        for (int i : ofSource.key()) {
            Column column = ofSource.columns().get(i);
            Validate.validState(KEY_TYPES.contains(column.dataType()), "Table %s has a %s in its primary key, which a live sync"
                    + " cannot use", table, column.type());
        }
        Validate.validState("InnoDB".equalsIgnoreCase(query(src, "SELECT ENGINE FROM information_schema.TABLES WHERE " + THIS_TABLE,
                named(src, table))), "Table %s is not an InnoDB table on the source", table);
        Validate.validState("InnoDB".equalsIgnoreCase(query(dst, "SELECT ENGINE FROM information_schema.TABLES WHERE " + THIS_TABLE,
                named(dst, table))), "Table %s is not an InnoDB table on the destination", table);
        Validate.validState(query(src, "SELECT 1 FROM information_schema.COLUMNS WHERE " + THIS_TABLE
                + " AND (GENERATION_EXPRESSION <> '' OR EXTRA LIKE '%INVISIBLE%') LIMIT 1", named(src, table)) == null,
                "Table %s has a generated or invisible column, which cannot be copied", table);
        Validate.validState(query(src, "SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = ?"
                + " AND TABLE_NAME = ? AND (DELETE_RULE IN ('CASCADE', 'SET NULL') OR UPDATE_RULE IN ('CASCADE', 'SET NULL')) LIMIT 1",
                named(src, table)) == null, "Table %s has a foreign key with CASCADE or SET NULL on the source. MySQL does not log"
                + " the changes that it makes.", table);
        String[] name = named(dst, table);
        Validate.validState(query(dst, "SELECT 1 FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA = ?"
                + " AND EVENT_OBJECT_TABLE = ? LIMIT 1", name) == null
                && query(dst, "SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = ? AND TABLE_NAME = ?"
                        + " OR UNIQUE_CONSTRAINT_SCHEMA = ? AND REFERENCED_TABLE_NAME = ? LIMIT 1", name[0], name[1], name[0], name[1]) == null,
                "Table %s has triggers or foreign keys on the destination. Remove them until after the cutover.", table);
        Validate.validState(query(dst, "SELECT 1 FROM " + ofDest.quoted() + " LIMIT 1") == null,
                "Table %s is not empty on the destination", table);
        return loggedName(src, table);
    }

    /** By name, because the order of the columns may differ. */
    private static Map<String, String> shape(Table table) {
        Map<String, String> shape = new TreeMap<>();
        for (int i = 0; i < table.columns().size(); i++) {
            Column column = table.columns().get(i);
            shape.put(column.name(), column.type() + (column.collation() == null ? "" : " " + column.collation())
                    + (table.key().contains(i) ? " key" : ""));
        }
        return shape;
    }

    /** The log has no column names, so they must be the same, in the same order, from the first change to the last. */
    private static String structure(Map<String, Table> tables) {
        String columns = tables.entrySet().stream().map(table -> table.getKey() + table.getValue().columns() + table.getValue().key())
                .collect(Collectors.joining("\n"));
        return UUID.nameUUIDFromBytes(columns.getBytes(StandardCharsets.UTF_8)).toString();
    }

    /**
     * The end of the log, when every transaction before it can also be seen by a query. Without the lock one could be
     * in the log and not yet visible, and a copy that starts now would miss it.
     */
    private Position lockedPosition(Connection src, DispatchParams params) throws SQLException {
        long giveUp = System.nanoTime() + LOCK_LIMIT_NANOS;
        while (true) {
            try (Connection lock = lockTables()) {
                return endOfLog(lock);
            } catch (SQLException e) {
                if (e.getErrorCode() != LOCK_TIMEOUT) {
                    throw e;
                }
                Validate.validState(System.nanoTime() < giveUp, "The source always has a transaction that wrote to one of %s and"
                        + " is still open", tables);
            }
            for (long waited = 0; waited < LOCK_RETRY_MS; waited += RECONNECT_WAIT_MS) {
                pause(params);
            }
        }
    }

    /** Nobody can write to them until the connection is closed. */
    private Connection lockTables() throws SQLException {
        Connection lock = source.open();
        try (Statement sql = lock.createStatement()) {
            sql.execute("SET SESSION lock_wait_timeout = " + LOCK_WAIT_SECONDS);
            sql.execute("LOCK TABLES " + tables.stream().map(table -> quote(table) + " READ").collect(Collectors.joining(", ")));
            return lock;
        } catch (SQLException e) {
            lock.close();
            throw e;
        }
    }

    private static Position endOfLog(Connection src) throws SQLException {
        boolean renamed = src.getMetaData().getDatabaseMajorVersion() > 8 || src.getMetaData().getDatabaseMinorVersion() >= 2;
        try (Statement sql = src.createStatement();
                ResultSet rs = sql.executeQuery(renamed ? "SHOW BINARY LOG STATUS" : "SHOW MASTER STATUS")) {
            Validate.validState(rs.next(), "The source has no binary log");
            Validate.validState(StringUtils.isAllEmpty(rs.getString(3), rs.getString(4)),
                    "The source leaves databases out of its binary log (binlog_do_db or binlog_ignore_db)");
            return new Position(rs.getString(1), rs.getLong(2));
        }
    }

    /** Applies changes until cancelled or, for a cutover, until there are none left. Reconnects when it has to. */
    void follow(DispatchParams params, boolean cutover) throws SQLException {
        Cursor cursor = Cursor.parse(params.getResumeAfter());
        while (true) {
            try (Connection src = source.open(); Connection dst = dest.open(); Session session = new Session(src, dst, cursor, params)) {
                try {
                    if (cutover) {
                        session.cutOver();
                        return;
                    }
                    session.applyUntil(null);
                } finally {
                    cursor = session.cursor();
                }
            } catch (SQLException e) {
                String state = String.valueOf(e.getSQLState());
                if (PASSING.stream().noneMatch(state::startsWith) || System.nanoTime() - lastAnswer > RECONNECT_LIMIT_NANOS) {
                    throw e;
                }
                log.warn("Live sync of {} reconnects: {}", tables, e.getMessage());
            }
            pause(params);
        }
    }

    private static void pause(DispatchParams params) {
        if (params.controller().cancelled()) {
            throw new CancellationException("Cancelled");
        }
        try {
            Thread.sleep(RECONNECT_WAIT_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted");
        }
    }

    /** One set of connections. */
    private final class Session implements AutoCloseable {
        private final Connection src;
        private final Connection dst;
        private final DispatchParams params;
        private final MySQLBinlog binlog;
        private final Map<String, Table> byName = new LinkedHashMap<>();
        private final Cursor from;
        private final List<Pattern> names = new ArrayList<>();
        private int pendingRows;
        private long pendingBytes;
        /** Everything the source committed before this is on the destination. */
        private Position position;
        /** The end of the last transaction received in full. */
        private Position received;
        private String file;
        private long changes;
        private boolean inTransaction;
        /** An XA transaction is logged when it is prepared, and may still be rolled back. */
        private boolean preparedFirst;
        private long lastCommit;
        private long lastReport;
        /** The destination may have rows as they were at any time up to this. */
        private final Position newestRow;
        /** Whether the current transaction is older than newestRow, so that it may conflict with newer rows. */
        private boolean catchingUp;

        Session(Connection src, Connection dst, Cursor from, DispatchParams params) throws SQLException {
            this.src = src;
            this.dst = dst;
            this.params = params;
            this.from = from;
            try (Statement sql = dst.createStatement()) {
                // A row comes from the same type of column, so these only keep what the source already accepted.
                sql.execute("SET SESSION sql_mode = 'STRICT_TRANS_TABLES,NO_AUTO_VALUE_ON_ZERO,ALLOW_INVALID_DATES'");
            }
            dst.setAutoCommit(false);
            Validate.validState(from.server().equals(query(src, "SELECT @@server_uuid")),
                    "The source is now another server, whose log cannot be followed from where this sync was. It has to start over.");
            for (String table : tables) {
                byName.put(loggedName(src, table), describe(src, table));
                names.add(Pattern.compile("(?<![\\w$])" + Pattern.quote(StringUtils.substringAfterLast("." + table, ".")) + "(?![\\w$])", Pattern.CASE_INSENSITIVE));
            }
            requireSameStructure();
            position = from.position();
            received = position;
            file = position.file();
            newestRow = endOfLog(src);
            binlog = logs.open(byName.keySet(), position.file(), position.offset());
        }

        Cursor cursor() {
            return new Cursor(from.server(), from.structure(), position);
        }

        @Override
        public void close() {
            binlog.close();
        }

        private void requireSameStructure() throws SQLException {
            Map<String, Table> now = new LinkedHashMap<>();
            for (String table : tables) {
                now.put(loggedName(src, table), describe(src, table));
                Validate.validState(shape(describe(src, table)).equals(shape(describe(dst, table))),
                        "Table %s is no longer the same on both sides", table);
            }
            Validate.validState(from.structure().equals(structure(now)),
                    "The structure of a table changed on the source during the sync. It has to start over.");
        }

        void cutOver() throws SQLException {
            applyUntil(endOfLog(src));
            long before = changes;
            try (Connection lock = lockTables()) {
                applyUntil(endOfLog(lock));
                Validate.validState(changes == before,
                        "The source was written to after the cutover began. Stop the writes and cut over again.");
                for (String table : tables) {
                    continueNumbering(lock, table);
                }
            } catch (SQLException e) {
                Validate.validState(e.getErrorCode() != LOCK_TIMEOUT, "A transaction on the source is still writing to one of %s."
                        + " Stop the writes and cut over again.", tables);
                throw e;
            }
            report();
        }

        /** The rows alone do not: the source may have deleted its last ones. */
        private void continueNumbering(Connection locked, String table) throws SQLException {
            String next = "SELECT AUTO_INCREMENT FROM information_schema.TABLES WHERE " + THIS_TABLE;
            try (Statement sql = locked.createStatement()) {
                sql.execute("SET SESSION information_schema_stats_expiry = 0");
            }
            String number = query(locked, next, named(locked, table));
            if (number != null) {
                try (Statement sql = dst.createStatement()) {
                    sql.execute("ALTER TABLE " + quote(table) + " AUTO_INCREMENT = " + new BigDecimal(number).toPlainString());
                }
            }
        }

        /** end is null to go on until cancelled. */
        void applyUntil(Position end) throws SQLException {
            while (end == null || position.compareTo(end) < 0) {
                if (params.controller().cancelled()) {
                    throw new CancellationException("Cancelled");
                }
                if (!inTransaction && System.nanoTime() - lastCommit > COMMIT_INTERVAL_NANOS) {
                    commit();
                }
                if (System.nanoTime() - lastReport > REPORT_INTERVAL_NANOS) {
                    report();
                }
                Event event = binlog.next(IDLE_MS);
                if (event != null) {
                    receive(event);
                }
            }
        }

        private void commit() throws SQLException {
            flush();
            dst.commit();
            position = received;
            lastCommit = System.nanoTime();
        }

        private void report() throws SQLException {
            long behind = 0;
            try (Statement sql = src.createStatement(); ResultSet rs = sql.executeQuery("SHOW BINARY LOGS")) {
                while (rs.next()) {
                    int order = new Position(rs.getString(1), position.offset()).compareTo(position);
                    behind += order < 0 ? 0 : order > 0 ? rs.getLong(2) : Math.max(0, rs.getLong(2) - position.offset());
                }
            }
            if (params.getCursorListener() != null) {
                params.getCursorListener().advanced(cursor().toString(), changes);
            }
            if (params.getSyncListener() != null) {
                params.getSyncListener().accept(new SyncStatus(behind, 0)); // it keeps nothing for the sake of this sync
            }
            lastReport = System.nanoTime();
            lastAnswer = lastReport;
        }

        private void receive(Event event) throws SQLException {
            EventHeaderV4 header = event.getHeader();
            Position end = new Position(file, header.getNextPosition());
            switch (header.getEventType()) {
                case ROTATE -> {
                    RotateEventData next = event.getData();
                    file = next.getBinlogFilename();
                    received = new Position(file, next.getBinlogPosition());
                }
                case QUERY -> {
                    QueryEventData query = event.getData();
                    statement(query.getDatabase(), LEADING_COMMENTS.matcher(query.getSql()).replaceFirst(""), end);
                    ended(end);
                }
                case XID, XA_PREPARE -> {
                    inTransaction = false;
                    ended(end);
                }
                case FORMAT_DESCRIPTION, PREVIOUS_GTIDS, STOP -> ended(end);
                case EXT_WRITE_ROWS, EXT_UPDATE_ROWS, EXT_DELETE_ROWS -> {
                    if (event.getData() != null) {
                        add(event.<MySQLBinlog.Rows>getData());
                    }
                }
                case WRITE_ROWS, UPDATE_ROWS, DELETE_ROWS, PARTIAL_UPDATE_ROWS_EVENT, TRANSACTION_PAYLOAD, INCIDENT ->
                    throw new IllegalStateException("The source logged a " + header.getEventType()
                            + ", which a live sync cannot read. It has to start over.");
                default -> { } // for other replicas, or about the changes that follow
            }
        }

        private void ended(Position end) {
            if (!inTransaction && end.compareTo(received) > 0) { // what the server sends on connecting has no position
                received = end;
            }
        }

        /** Rows are logged as such. What is logged as text begins and ends transactions, or changes whole tables. */
        private void statement(String database, String sql, Position end) throws SQLException {
            String command = StringUtils.upperCase(StringUtils.left(sql, 8), Locale.ROOT);
            if (command.equals("BEGIN") || command.equals("XA START")) {
                inTransaction = true;
                preparedFirst = !command.equals("BEGIN");
                boolean older = end.compareTo(newestRow) <= 0;
                if (catchingUp && !older) {
                    flush();
                }
                catchingUp = older;
                return;
            }
            if (command.equals("COMMIT") || command.equals("ROLLBACK")) {
                inTransaction = false;
                return;
            }
            boolean here = byName.keySet().stream().map(name -> StringUtils.substringBefore(name, "."))
                    .anyMatch(schema -> schema.equalsIgnoreCase(database) || StringUtils.containsIgnoreCase(sql, schema));
            if (!here || names.stream().noneMatch(name -> name.matcher(sql.replace("``", "`")).find())) {
                return;
            }
            Matcher truncate = TRUNCATE.matcher(sql);
            if (truncate.matches()) {
                truncate(ObjectUtils.defaultIfNull(unquoted(truncate.group(1)), database) + "." + unquoted(truncate.group(2)));
                return;
            }
            Validate.validState(HARMLESS.matcher(sql).matches(), "The source ran a %s on a table of this sync, which a live sync"
                    + " cannot follow. It has to start over.", StringUtils.substringBefore(sql, " "));
            requireSameStructure();
        }

        private void truncate(String name) throws SQLException {
            for (Map.Entry<String, Table> table : byName.entrySet()) {
                if (table.getKey().equalsIgnoreCase(name)) {
                    flush();
                    dst.commit(); // a TRUNCATE would do it anyway
                    try (Statement sql = dst.createStatement()) {
                        sql.execute("TRUNCATE TABLE " + table.getValue().quoted());
                    }
                    changes++;
                }
            }
        }

        private void add(MySQLBinlog.Rows rows) throws SQLException {
            Validate.validState(!preparedFirst, "An XA transaction wrote to %s on the source, which a live sync cannot follow."
                    + " It has to start over.", rows.table());
            Table table = byName.get(rows.table());
            for (MySQLBinlog.Change change : rows.changes()) {
                if (change.before() != null) {
                    put(table, table.keyOf(values(table, change.before())), null, true);
                }
                if (change.after() != null) {
                    List<Object> row = values(table, change.after());
                    put(table, table.keyOf(row), row, false);
                }
                changes++;
                if (pendingRows >= MAX_PENDING_ROWS || pendingBytes >= MAX_PENDING_BYTES) {
                    flush();
                }
            }
        }

        /** Only the last state of a row is written. existed is for a key that has no change yet. */
        private void put(Table table, List<Object> key, List<Object> row, boolean existed) {
            Pending earlier = table.pending().get(key);
            table.pending().put(key, new Pending(earlier == null ? existed : earlier.existed(), row));
            pendingRows++;
            for (Object value : row == null ? key : row) {
                pendingBytes += value instanceof ByteBuffer bytes ? bytes.capacity() : value instanceof String text ? text.length() : 0;
            }
        }

        private void flush() throws SQLException {
            for (Table table : byName.values()) {
                flush(table);
            }
            pendingRows = 0;
            pendingBytes = 0;
        }

        /**
         * After any change of the source its unique values do not conflict, so neither do these rows, once the earlier
         * ones are gone. Only with rows that are newer can they.
         */
        private void flush(Table table) throws SQLException {
            List<List<Object>> gone = table.pending().entrySet().stream().filter(e -> catchingUp || e.getValue().existed())
                    .map(Map.Entry::getKey).toList();
            List<List<Object>> rows = table.pending().values().stream().map(Pending::row).filter(Objects::nonNull).toList();
            List<Column> keys = table.key().stream().map(table.columns()::get).toList();
            int deleted = execute(gone, keys.size(), "DELETE FROM " + table.quoted() + " WHERE (" + names(keys) + ") IN (",
                    row(keys), ")");
            Validate.validState(catchingUp || deleted == gone.size(), "%s rows that the source changed are not in %s on the"
                    + " destination. Something else wrote to it. The sync has to start over.", gone.size() - deleted, table.quoted());
            try {
                execute(rows, table.columns().size(), (catchingUp ? "REPLACE" : "INSERT") + " INTO " + table.quoted() + " ("
                        + names(table.columns()) + ") VALUES ",
                        row(table.columns()), "");
            } catch (SQLException e) {
                Validate.validState(e.getErrorCode() != DUPLICATE_KEY, "%s has a row on the destination that is not on the source and"
                        + " has the same unique value. Something else wrote to it. The sync has to start over.", table.quoted());
                throw e;
            }
            table.pending().clear();
        }

        private int execute(List<List<Object>> rows, int parameters, String before, String each, String after) throws SQLException {
            int count = 0;
            int most = Math.max(1, MAX_PARAMETERS / parameters);
            for (int from = 0; from < rows.size(); from += most) {
                List<List<Object>> some = rows.subList(from, Math.min(from + most, rows.size()));
                try (PreparedStatement sql = dst.prepareStatement(before + String.join(", ", Collections.nCopies(some.size(), each)) + after)) {
                    int i = 1;
                    for (List<Object> row : some) {
                        for (Object value : row) {
                            bind(sql, i++, value);
                        }
                    }
                    count += sql.executeUpdate();
                }
            }
            return count;
        }
    }

    private static List<Object> values(Table table, Serializable[] logged) {
        Validate.validState(logged.length == table.columns().size(),
                "The structure of table %s changed on the source during the sync. It has to start over.", table.quoted());
        List<Object> row = new ArrayList<>();
        for (int i = 0; i < logged.length; i++) {
            row.add(logged[i] == null ? null : value(table.columns().get(i), logged[i]));
        }
        return row;
    }

    /** The log has neither the sign of a type nor the zeros that end a BINARY. Text stays in the column's character set. */
    private static Object value(Column column, Serializable logged) {
        if (logged instanceof byte[] bytes) {
            if ("json".equals(column.dataType())) {
                try {
                    return bytes.length == 0 ? "null" : JsonBinary.parseAsString(bytes);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return ByteBuffer.wrap("binary".equals(column.dataType()) ? Arrays.copyOf(bytes, column.bytes()) : bytes);
        }
        if (logged instanceof Integer number) {
            return switch (column.dataType()) {
                case "tinyint" -> column.unsigned() ? number & 0xFFL : (long) number;
                case "smallint" -> column.unsigned() ? number & 0xFFFFL : (long) number;
                case "mediumint" -> column.unsigned() ? number & 0xFFFFFFL : (long) number;
                case "int" -> column.unsigned() ? Integer.toUnsignedLong(number) : (long) number;
                case "year" -> number == YEAR_ZERO ? 0L : (long) number;
                default -> Integer.toUnsignedLong(number); // the number of an ENUM's value
            };
        }
        if (logged instanceof Long number && (column.unsigned() || "set".equals(column.dataType()))) {
            return new BigDecimal(Long.toUnsignedString(number));
        }
        return logged;
    }

    private static void bind(PreparedStatement sql, int index, Object value) throws SQLException {
        if (value instanceof ByteBuffer bytes) {
            sql.setBytes(index, bytes.array());
        } else {
            sql.setObject(index, value);
        }
    }

    /** The driver would send bytes as if they were UTF-8, and bytes do not compare like text or use its index. */
    private static String parameter(Column column) {
        return column.collation() == null || "enum".equals(column.dataType()) ? "?"
                : "CONVERT(CAST(? AS BINARY) USING " + column.charset() + ") COLLATE " + column.collation();
    }

    private static String row(List<Column> columns) {
        return "(" + columns.stream().map(MySQLLiveSync::parameter).collect(Collectors.joining(", ")) + ")";
    }

    private static String names(List<Column> columns) {
        return columns.stream().map(column -> '`' + column.name().replace("`", "``") + '`').collect(Collectors.joining(", "));
    }

    private static Table describe(Connection connection, String table) throws SQLException {
        Table described = new Table(quote(table), new ArrayList<>(), new ArrayList<>(), new LinkedHashMap<>());
        try (PreparedStatement sql = connection.prepareStatement("SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME,"
                + " COLLATION_NAME, CHARACTER_OCTET_LENGTH, COLUMN_KEY FROM information_schema.COLUMNS WHERE " + THIS_TABLE
                + " ORDER BY ORDINAL_POSITION")) {
            String[] name = named(connection, table);
            sql.setString(1, name[0]);
            sql.setString(2, name[1]);
            try (ResultSet rs = sql.executeQuery()) {
                while (rs.next()) {
                    if ("PRI".equals(rs.getString(7))) {
                        described.key().add(described.columns().size());
                    }
                    described.columns().add(new Column(rs.getString(1), rs.getString(2).toLowerCase(Locale.ROOT), rs.getString(3),
                            rs.getString(4), rs.getString(5), (int) Math.min(rs.getLong(6), Integer.MAX_VALUE)));
                }
            }
        }
        return described;
    }

    /** The database and the name of a table. */
    private static String[] named(Connection connection, String table) throws SQLException {
        int dot = table.lastIndexOf('.');
        return new String[] {dot < 0 ? connection.getCatalog() : table.substring(0, dot), table.substring(dot + 1)};
    }

    private static String loggedName(Connection src, String table) throws SQLException {
        return query(src, "SELECT CONCAT(TABLE_SCHEMA, '.', TABLE_NAME) FROM information_schema.TABLES WHERE " + THIS_TABLE,
                named(src, table));
    }

    /** The first column of the first row, or null if there is none. */
    private static String query(Connection connection, String sql, String... values) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            for (int i = 0; i < values.length; i++) {
                statement.setString(i + 1, values[i]);
            }
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static String quote(String table) {
        return JdbcCopy.quote(MySQLConnector.DIALECT, table);
    }

    private static String unquoted(String name) {
        return name == null || !name.startsWith("`") ? name : name.substring(1, name.length() - 1).replace("``", "`");
    }
}
