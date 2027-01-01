package io.laminarplatform.connector.oracle;

import java.nio.charset.StandardCharsets;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.JdbcCopy;
import io.laminarplatform.connector.SyncStatus;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;

/**
 * Keeps the destination's tables equal to the source's while the source is written to, from Oracle's redo log, which
 * LogMiner reads. The source does not remember how far the destination is, so that is reported as a cursor and has to
 * be given back.
 *
 * <p>The log only tells which rows changed. The rows themselves are then read from their table, all as of one moment, and
 * replace the ones on the destination. So reading a part of the log again does no harm. A row can still have a unique
 * value that another one has on the destination, which then is from another moment. It waits in Session.unfit until the
 * change of the other one is read too.
 */
@Slf4j
final class OracleLiveSync {

    private static final int ROWS_AT_ONCE = 100;
    /** For the keys of changed rows that are held in memory. */
    private static final int MAX_KEYS = 100_000;
    private static final int LARGE_BATCH_KEYS = 5_000;
    private static final int LOG_FETCH_ROWS = 1_000;
    private static final long REPORT_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    private static final long IDLE_MS = 1_000;
    /** Oracle writes its log to disk at least every 3 seconds, and only then can it be read. */
    private static final long LOG_DELAY_MS = 5_000;
    /** Oracle can show a table as it was some minutes ago, but not for longer. */
    private static final long RECENT_MS = 60_000;
    private static final long RECONNECT_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();
    private static final int UNIQUE_VIOLATED = 1;
    /** Deadlock, table changed since, snapshot too old, server starting or stopping, connection lost, listener not ready. */
    private static final Set<Integer> PASSING = Set.of(60, 1466, 1555, 1033, 1034, 1089, 1090, 1109, 3113, 3114, 12514, 12528, 12541);
    /** A log file is missing or cannot be read, or the position is not in any. */
    private static final Set<Integer> LOG_GONE = Set.of(308, 1281, 1284, 1291, 1292);

    private static final Pattern PLAIN_NAME = Pattern.compile("[A-Z][A-Z0-9_$#]*");
    private static final Pattern TRUNCATE = Pattern.compile("\\s*TRUNCATE\\s+TABLE\\s.*", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern HARMLESS = Pattern.compile("\\s*(?:COMMENT|GRANT|REVOKE|ANALYZE|CREATE\\s+(?:UNIQUE\\s+|BITMAP\\s+)?INDEX"
            + "|(?:ALTER|DROP)\\s+INDEX|CREATE\\s+(?:OR\\s+REPLACE\\s+)?(?:\\w+\\s+)?TRIGGER|(?:ALTER|DROP)\\s+TRIGGER)\\s.*",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern TYPES = Pattern.compile("NUMBER|FLOAT|BINARY_FLOAT|BINARY_DOUBLE|N?VARCHAR2|N?CHAR|DATE|TIMESTAMP.*"
            + "|INTERVAL.*|RAW|N?CLOB|BLOB");
    /** What the log gives as text that can be read back exactly. */
    private static final Pattern KEY_TYPES = Pattern.compile("NUMBER|VARCHAR2|CHAR|DATE|TIMESTAMP\\(\\d\\)|RAW");
    private static final String NO_ROW_ID = "AAAAAAAAAAAAAAAAAA";
    private static final String DATE_FORMAT = "'SYYYY-MM-DD HH24:MI:SS'";
    private static final String TIME_FORMAT = "'SYYYY-MM-DD HH24:MI:SS.FF9'";
    private static final String START_OVER = " The sync has to start over.";

    private final List<String> tables;
    private final JdbcCopy.ConnectionFactory source;
    private final JdbcCopy.ConnectionFactory dest;
    /** The first failure since changes were last applied. Null if there was none. */
    private Long failingSince;

    OracleLiveSync(List<String> tables, JdbcCopy.ConnectionFactory source, JdbcCopy.ConnectionFactory dest) {
        Validate.notEmpty(tables, "A live sync needs tableNames");
        this.tables = tables;
        this.source = source;
        this.dest = dest;
    }

    /** A moment: Oracle's number for it, and this server's clock. */
    private record Moment(long scn, long millis) {
    }

    /** database: another one has other numbers. structure: see structure(). Every change before the moment is applied. */
    private record Cursor(String database, String structure, Moment moment) {
        static Cursor parse(String cursor) {
            Validate.validState(cursor != null, "It is not known how far this sync was." + START_OVER);
            String[] parts = cursor.split("/");
            return new Cursor(parts[0], parts[1], new Moment(Long.parseLong(parts[2]), Long.parseLong(parts[3])));
        }

        @Override
        public String toString() {
            return String.join("/", database, structure, String.valueOf(moment.scn()), String.valueOf(moment.millis()));
        }
    }

    private record Column(String name, String type, String fullType, boolean key, String identity) {
        /** The value of a parameter, in the text form that the log has. */
        String parsed() {
            return switch (StringUtils.substringBefore(type, "(")) {
                case "NUMBER" -> "TO_NUMBER(?)";
                case "DATE" -> "TO_DATE(?, " + DATE_FORMAT + ")";
                case "TIMESTAMP" -> "TO_TIMESTAMP(?, " + TIME_FORMAT + ")";
                case "RAW" -> "HEXTORAW(?)";
                case "CHAR" -> "CAST(? AS " + fullType + ")"; // or it is not equal to a value with blanks at its end
                default -> "?";
            };
        }

        String asText() {
            return switch (StringUtils.substringBefore(type, "(")) {
                case "DATE" -> "TO_CHAR(" + quoted() + ", " + DATE_FORMAT + ")";
                case "TIMESTAMP" -> "TO_CHAR(" + quoted() + ", " + TIME_FORMAT + ")";
                case "RAW" -> "RAWTOHEX(" + quoted() + ")";
                default -> "TO_CHAR(" + quoted() + ")";
            };
        }

        String quoted() {
            return '"' + name.replace("\"", "\"\"") + '"';
        }
    }

    private record Table(String owner, String name, String quoted, String objectId, List<Column> columns) {
        List<Column> key() {
            return columns.stream().filter(Column::key).toList();
        }

        String logged() {
            return owner + "." + name;
        }

        String where(int rows) {
            String one = key().stream().map(column -> column.quoted() + " = " + column.parsed()).collect(Collectors.joining(" AND ", "(", ")"));
            return " WHERE " + String.join(" OR ", Collections.nCopies(rows, one));
        }
    }

    /** A changed row, by its key or, if the log does not have that, its address on the source. */
    private record Key(Table table, List<String> values, String rowId) {
    }

    /** A transaction on the source that changed rows. If there are too many, it has no keys, and the log is read again for them. */
    private static final class Transaction {
        private final long first;
        private final Set<Key> keys = new LinkedHashSet<>();
        private boolean large;

        Transaction(long first) {
            this.first = first;
        }
    }

    private record Large(String transaction, long first) {
    }

    /** Where the changes start that the copies may miss. Can be repeated until the copies begin. */
    String start() throws SQLException {
        try (Connection src = source.open(); Connection dst = dest.open()) {
            checkServer(src);
            List<Table> all = new ArrayList<>();
            for (String table : tables) {
                all.add(checkTable(src, dst, table));
            }
            Moment now = now(src);
            // Transactions that are open now and commit when a copy has read their table.
            String objects = all.stream().map(Table::objectId).collect(Collectors.joining(", "));
            String first = query(src, "SELECT TO_CHAR(MIN(t.START_SCN)) FROM GV$LOCKED_OBJECT l JOIN GV$TRANSACTION t ON t.INST_ID = l.INST_ID"
                    + " AND t.XIDUSN = l.XIDUSN AND t.XIDSLOT = l.XIDSLOT AND t.XIDSQN = l.XIDSQN WHERE l.OBJECT_ID IN (" + objects + ")");
            Moment from = first == null ? now : new Moment(Math.min(now.scn(), Long.parseLong(first)), now.millis());
            startMining(src, from.scn(), now.scn()); // the login may, and the log is there
            return new Cursor(database(src), structure(all), from).toString();
        }
    }

    private static Moment now(Connection src) throws SQLException {
        return new Moment(Long.parseLong(query(src, "SELECT TO_CHAR(CURRENT_SCN) FROM V$DATABASE")), System.currentTimeMillis());
    }

    private static String database(Connection src) throws SQLException {
        return query(src, "SELECT DBID || '.' || RESETLOGS_CHANGE# FROM V$DATABASE");
    }

    private static void checkServer(Connection src) throws SQLException {
        Validate.validState("ARCHIVELOG".equals(query(src, "SELECT LOG_MODE FROM V$DATABASE")),
                "The source is not in ARCHIVELOG mode, which a live sync needs");
        Validate.validState(!"NO".equals(query(src, "SELECT SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE")),
                "The source has no supplemental logging. Run ALTER DATABASE ADD SUPPLEMENTAL LOG DATA there.");
    }

    private static Table checkTable(Connection src, Connection dst, String table) throws SQLException {
        Table from = describe(src, table);
        Table to = describe(dst, table);
        Validate.validState(from.objectId() != null, "Table %s is not on the source", table);
        Validate.validState(PLAIN_NAME.matcher(from.owner()).matches() && PLAIN_NAME.matcher(from.name()).matches()
                && from.key().stream().allMatch(column -> PLAIN_NAME.matcher(column.name()).matches()),
                "Table %s, its schema or a column of its primary key has a name that is not in plain upper case, which the log"
                        + " cannot be searched for", table);
        Validate.validState(!from.key().isEmpty(), "Table %s has no primary key, which a live sync needs", table);
        Validate.validState(shape(from).equals(shape(to)), "Table %s is not the same on both sides. Source: %s. Destination: %s.",
                table, shape(from), shape(to));
        for (Column column : from.columns()) {
            Validate.validState(TYPES.matcher(column.type()).matches(), "Table %s has a column of the type %s, which a live sync cannot copy",
                    table, column.type());
            Validate.validState(!column.key() || KEY_TYPES.matcher(column.type()).matches(),
                    "Table %s has a %s in its primary key, which a live sync cannot use", table, column.type());
        }
        String[] name = {from.owner(), from.name()};
        Validate.validState(query(src, "SELECT 1 FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ? AND IOT_TYPE IS NULL"
                + " AND CLUSTER_NAME IS NULL AND TEMPORARY = 'N'", name) != null,
                "Table %s is index-organized, clustered or temporary, which a live sync cannot follow", table);
        Validate.validState(query(src, "SELECT 1 FROM ALL_TAB_COLS WHERE OWNER = ? AND TABLE_NAME = ? AND USER_GENERATED = 'YES'"
                + " AND (VIRTUAL_COLUMN = 'YES' OR HIDDEN_COLUMN = 'YES') AND ROWNUM = 1", name) == null,
                "Table %s has a virtual or invisible column, which cannot be copied", table);
        Validate.validState(query(src, "SELECT 1 FROM ALL_LOG_GROUPS WHERE OWNER = ? AND TABLE_NAME = ? AND LOG_GROUP_TYPE IN"
                + " ('PRIMARY KEY LOGGING', 'ALL COLUMN LOGGING') AND ROWNUM = 1", name) != null
                || query(src, "SELECT 1 FROM V$DATABASE WHERE SUPPLEMENTAL_LOG_DATA_PK = 'YES' OR SUPPLEMENTAL_LOG_DATA_ALL = 'YES'") != null,
                "The source does not log the primary key of table %s. Run ALTER TABLE %s ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS there.",
                table, from.quoted());
        Validate.validState(query(src, "SELECT 1 FROM V$DATABASE WHERE FORCE_LOGGING = 'YES'") != null
                || query(src, "SELECT 1 FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ? AND LOGGING = 'NO'"
                        + " UNION ALL SELECT 1 FROM ALL_TAB_PARTITIONS WHERE TABLE_OWNER = ? AND TABLE_NAME = ? AND LOGGING = 'NO'",
                        name[0], name[1], name[0], name[1]) == null,
                "Table %s is set to NOLOGGING on the source, so some of its changes may not be logged", table);
        String[] there = {to.owner(), to.name()};
        Validate.validState(query(dst, "SELECT 1 FROM ALL_TRIGGERS WHERE TABLE_OWNER = ? AND TABLE_NAME = ? AND STATUS = 'ENABLED'"
                + " AND ROWNUM = 1", there) == null
                && query(dst, "SELECT 1 FROM ALL_CONSTRAINTS c LEFT JOIN ALL_CONSTRAINTS r ON r.OWNER = c.R_OWNER"
                        + " AND r.CONSTRAINT_NAME = c.R_CONSTRAINT_NAME WHERE c.STATUS = 'ENABLED' AND (c.OWNER = ? AND c.TABLE_NAME = ?"
                        + " AND (c.CONSTRAINT_TYPE = 'R' OR c.DEFERRABLE = 'DEFERRABLE') OR r.OWNER = ? AND r.TABLE_NAME = ?) AND ROWNUM = 1",
                        there[0], there[1], there[0], there[1]) == null,
                "Table %s has triggers, foreign keys or deferrable constraints on the destination. Disable them until after the cutover.", table);
        Validate.validState(to.columns().stream().noneMatch(column -> "ALWAYS".equals(column.identity())),
                "Table %s has a column GENERATED ALWAYS on the destination. Make it GENERATED BY DEFAULT there until after the cutover.", table);
        Validate.validState(query(dst, "SELECT 1 FROM " + to.quoted() + " WHERE ROWNUM = 1") == null,
                "Table %s is not empty on the destination", table);
        return from;
    }

    private static Table describe(Connection connection, String table) throws SQLException {
        String quoted = JdbcCopy.quote(OracleConnector.DIALECT, table);
        String owner = table.contains(".") ? StringUtils.substringBefore(table, ".") : connection.getSchema();
        String name = table.contains(".") ? StringUtils.substringAfter(table, ".") : table;
        List<Column> columns = new ArrayList<>();
        try (PreparedStatement sql = connection.prepareStatement("SELECT c.COLUMN_NAME, c.DATA_TYPE, CASE WHEN c.CHAR_USED IS NOT NULL"
                + " THEN '(' || c.CHAR_LENGTH || DECODE(c.CHAR_USED, 'B', ' BYTE', ' CHAR') || ')' WHEN c.DATA_TYPE = 'RAW' THEN '(' || c.DATA_LENGTH || ')'"
                + " WHEN c.DATA_PRECISION IS NOT NULL OR c.DATA_SCALE IS NOT NULL THEN '(' || NVL(TO_CHAR(c.DATA_PRECISION), '*') || ',' || c.DATA_SCALE || ')' END,"
                + " (SELECT COUNT(*) FROM ALL_CONSTRAINTS p JOIN ALL_CONS_COLUMNS k ON k.OWNER = p.OWNER AND k.CONSTRAINT_NAME = p.CONSTRAINT_NAME"
                + " WHERE p.OWNER = c.OWNER AND p.TABLE_NAME = c.TABLE_NAME AND p.CONSTRAINT_TYPE = 'P' AND p.STATUS = 'ENABLED'"
                + " AND k.COLUMN_NAME = c.COLUMN_NAME),"
                + " (SELECT i.GENERATION_TYPE FROM ALL_TAB_IDENTITY_COLS i WHERE i.OWNER = c.OWNER AND i.TABLE_NAME = c.TABLE_NAME"
                + " AND i.COLUMN_NAME = c.COLUMN_NAME) FROM ALL_TAB_COLS c WHERE c.OWNER = ? AND c.TABLE_NAME = ? AND c.USER_GENERATED = 'YES'"
                + " ORDER BY c.INTERNAL_COLUMN_ID")) {
            bind(sql, List.of(owner, name));
            try (ResultSet rs = sql.executeQuery()) {
                while (rs.next()) {
                    columns.add(new Column(rs.getString(1), rs.getString(2), rs.getString(2) + StringUtils.defaultString(rs.getString(3)),
                            rs.getInt(4) > 0, rs.getString(5)));
                }
            }
        }
        return new Table(owner, name, quoted, query(connection, "SELECT TO_CHAR(OBJECT_ID) FROM ALL_OBJECTS WHERE OWNER = ?"
                + " AND OBJECT_NAME = ? AND OBJECT_TYPE = 'TABLE'", owner, name), columns);
    }

    /** By name, because the order of the columns may differ. */
    private static Map<String, String> shape(Table table) {
        return new TreeMap<>(table.columns().stream().collect(Collectors.toMap(Column::name, column -> column.fullType()
                + (column.key() ? " key" : "") + (column.identity() == null ? "" : " identity"))));
    }

    /** The log is read with the tables' current structure, so that has to stay the same. */
    private static String structure(List<Table> tables) {
        String all = tables.stream().map(table -> table.logged() + table.objectId() + table.columns()).collect(Collectors.joining("\n"));
        return UUID.nameUUIDFromBytes(all.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static void startMining(Connection logs, long from, long to) throws SQLException {
        try (CallableStatement sql = logs.prepareCall("BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => ?, ENDSCN => ?,"
                + " OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG); END;")) {
            sql.setLong(1, from);
            sql.setLong(2, to);
            sql.execute();
        }
    }

    /** Applies changes until cancelled or, for a cutover, until there are none left. Reconnects when it has to. */
    void follow(DispatchParams params, boolean cutover) throws SQLException {
        Cursor cursor = Cursor.parse(params.getResumeAfter());
        while (true) {
            try (Connection logs = source.open(); Connection src = source.open(); Connection dst = dest.open()) {
                Session session = new Session(logs, src, dst, cursor, params);
                try {
                    if (cutover) {
                        session.cutOver();
                        return;
                    }
                    while (true) {
                        if (!session.round()) {
                            pause(params, IDLE_MS);
                        }
                    }
                } finally {
                    cursor = session.cursor();
                }
            } catch (SQLException e) {
                Validate.validState(!LOG_GONE.contains(e.getErrorCode()), "The source no longer has the log with the changes that come"
                        + " next (%s)." + START_OVER, StringUtils.trim(e.getMessage()));
                boolean passing = e instanceof SQLRecoverableException || e instanceof SQLTransientException || PASSING.contains(e.getErrorCode());
                failingSince = ObjectUtils.defaultIfNull(failingSince, System.nanoTime());
                if (!passing || System.nanoTime() - failingSince > RECONNECT_LIMIT_NANOS) {
                    throw e;
                }
                log.warn("Live sync of {} reconnects: {}", tables, e.getMessage());
            }
            pause(params, IDLE_MS);
        }
    }

    private static void pause(DispatchParams params, long millis) {
        if (params.controller().cancelled()) {
            throw new CancellationException("Cancelled");
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted");
        }
    }

    /** One set of connections. */
    private final class Session {
        private final Connection logs;
        private final Connection src;
        private final Connection dst;
        private final DispatchParams params;
        private final Cursor from;
        private final Map<String, Table> byName = new LinkedHashMap<>();
        private final String miningSql;
        /** By undo segment and slot, which no other transaction has at the same time. */
        private final Map<String, Transaction> open = new HashMap<>();
        /** What was applied, and may be read again. With its time. */
        private final Map<String, Long> done = new HashMap<>();
        private final Set<Key> changed = new LinkedHashSet<>();
        private final List<Large> large = new ArrayList<>();
        private final Set<Table> truncated = new HashSet<>();
        /** Rows with a unique value that another row has on the destination. They are not there, and are tried again each round. */
        private final Set<Key> unfit = new LinkedHashSet<>();
        private final Deque<Moment> recent = new ArrayDeque<>();
        /** Where the log is read from next. */
        private long next;
        /** Everything the source committed before this is on the destination. */
        private Moment position;
        /** As position, but without regard to what has to be read again after a restart. */
        private long reachedMillis;
        private long lastChange;
        private int held;
        private long changes;
        private long lastReport;

        Session(Connection logs, Connection src, Connection dst, Cursor from, DispatchParams params) throws SQLException {
            this.logs = logs;
            this.src = src;
            this.dst = dst;
            this.from = from;
            this.params = params;
            position = from.moment();
            next = position.scn();
            reachedMillis = position.millis();
            Validate.validState(from.database().equals(database(src)), "The source is now another database, or was reset." + START_OVER);
            for (String table : tables) {
                Table now = describe(src, table);
                byName.put(now.logged(), now);
            }
            requireSameStructure();
            dst.setAutoCommit(false);
            try (Statement sql = logs.createStatement()) { // the log's text forms, see Column
                sql.execute("ALTER SESSION SET NLS_DATE_FORMAT = " + DATE_FORMAT + " NLS_TIMESTAMP_FORMAT = " + TIME_FORMAT
                        + " NLS_NUMERIC_CHARACTERS = '.,'");
            }
            try (Statement sql = src.createStatement()) {
                sql.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
            }
            try (Statement sql = dst.createStatement()) {
                sql.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
            }
            miningSql = miningSql();
        }

        Cursor cursor() {
            return new Cursor(from.database(), from.structure(), position);
        }

        private void requireSameStructure() throws SQLException {
            List<Table> now = new ArrayList<>();
            for (String table : tables) {
                now.add(describe(src, table));
                Validate.validState(shape(now.get(now.size() - 1)).equals(shape(describe(dst, table))), "Table %s is no longer the same on both sides", table);
            }
            Validate.validState(from.structure().equals(structure(now)), "The structure of a table changed on the source during the sync." + START_OVER);
        }

        private int keyWidth() {
            return byName.values().stream().mapToInt(table -> table.key().size()).max().orElse(0);
        }

        /**
         * The names are safe to quote: see PLAIN_NAME. ROLLBACK is 1 for what undoes a change, which was logged before and is
         * already held.
         */
        private String miningSql() {
            StringBuilder sql = new StringBuilder("SELECT SCN, OPERATION, XIDUSN || '.' || XIDSLT, SEG_OWNER || '.' || TABLE_NAME, ROW_ID,"
                    + " CASE WHEN OPERATION = 'DDL' THEN SQL_REDO END, (SYSDATE - TIMESTAMP) * 86400");
            for (String side : List.of("REDO_VALUE", "UNDO_VALUE")) {
                for (int i = 0; i < keyWidth(); i++) {
                    sql.append(", CASE SEG_OWNER || '.' || TABLE_NAME");
                    for (Table table : byName.values()) {
                        if (i < table.key().size()) {
                            sql.append(" WHEN '").append(table.logged()).append("' THEN DBMS_LOGMNR.MINE_VALUE(").append(side).append(", '")
                                    .append(table.logged()).append('.').append(table.key().get(i).name()).append("')");
                        }
                    }
                    sql.append(" END");
                }
            }
            return sql + " FROM V$LOGMNR_CONTENTS WHERE OPERATION IN ('COMMIT', 'ROLLBACK', 'MISSING_SCN') OR ROLLBACK = 0 AND (SEG_OWNER, TABLE_NAME) IN ("
                    + byName.values().stream().map(table -> "('" + table.owner() + "', '" + table.name() + "')").collect(Collectors.joining(", ")) + ")";
        }

        void cutOver() throws SQLException {
            Moment began = now(src);
            readUpTo(began);
            for (long waited = 0; waited <= LOG_DELAY_MS; waited += IDLE_MS) {
                pause(params, IDLE_MS);
                reportIfDue();
            }
            readUpTo(now(src));
            Validate.validState(lastChange <= began.scn(), "The source was written to after the cutover began. Stop the writes and cut over again.");
            Validate.validState(open.isEmpty(), "A transaction on the source is still writing to one of %s. Stop the writes and cut over again.", tables);
            Validate.validState(unfit.isEmpty(), "%s rows do not fit the unique constraints of the destination, such as %s. Something else"
                    + " wrote to it." + START_OVER, unfit.size(), unfit.stream().findFirst().map(key -> key.table().name() + " " + key.values()).orElse(null));
            requireSameStructure();
            for (Table table : byName.values()) {
                continueNumbering(table);
            }
            report();
        }

        private void readUpTo(Moment end) throws SQLException {
            do {
                round();
            } while (recent.peekLast().scn() < end.scn());
        }

        /** The rows alone do not: the source may have deleted its last ones. */
        private void continueNumbering(Table table) throws SQLException {
            for (Column column : table.columns()) {
                if (column.identity() != null) {
                    String number = query(src, "SELECT TO_CHAR(s.LAST_NUMBER) FROM ALL_TAB_IDENTITY_COLS i JOIN ALL_SEQUENCES s ON s.SEQUENCE_OWNER = i.OWNER"
                            + " AND s.SEQUENCE_NAME = i.SEQUENCE_NAME WHERE i.OWNER = ? AND i.TABLE_NAME = ? AND i.COLUMN_NAME = ?",
                            table.owner(), table.name(), column.name());
                    Table there = describe(dst, table.quoted().contains(".") ? table.logged() : table.name());
                    boolean onNull = query(dst, "SELECT 1 FROM ALL_TAB_COLS WHERE OWNER = ? AND TABLE_NAME = ? AND COLUMN_NAME = ? AND DEFAULT_ON_NULL = 'YES'",
                            there.owner(), there.name(), column.name()) != null;
                    try (Statement sql = dst.createStatement()) {
                        sql.execute("ALTER TABLE " + there.quoted() + " MODIFY (" + column.quoted() + " GENERATED BY DEFAULT" + (onNull ? " ON NULL" : "")
                                + " AS IDENTITY (START WITH " + Long.parseLong(number) + "))");
                    }
                }
            }
        }

        /** Reads the log up to now, or up to as many changes as can be held, and applies them. Whether there were any. */
        boolean round() throws SQLException {
            Moment end = now(src);
            Moment reached = read(next, end, null);
            boolean any = !changed.isEmpty() || !large.isEmpty() || !truncated.isEmpty();
            for (Table table : truncated) {
                try (Statement sql = dst.createStatement()) {
                    sql.execute("TRUNCATE TABLE " + table.quoted());
                }
            }
            truncated.clear();
            changed.addAll(unfit);
            unfit.clear();
            write(changed, end);
            changed.clear();
            for (Large transaction : large) {
                read(transaction.first(), end, transaction);
                write(changed, end);
                changed.clear();
            }
            large.clear();
            for (int before = Integer.MAX_VALUE; !unfit.isEmpty() && unfit.size() < before;) { // one may have waited for another
                before = unfit.size();
                changed.addAll(unfit);
                unfit.clear();
                write(changed, end);
                changed.clear();
            }
            advance(reached, reached.scn() < end.scn());
            reportIfDue();
            return any || reached.scn() < end.scn();
        }

        /** full: there is more that could not be held. */
        private void advance(Moment reached, boolean full) {
            failingSince = null;
            recent.add(reached);
            reachedMillis = reached.millis();
            if (full) {
                next = reached.scn();
            } else {
                while (recent.size() > 1 && recent.peekFirst().millis() < reached.millis() - LOG_DELAY_MS) {
                    next = Math.max(next, recent.pollFirst().scn());
                }
            }
            done.values().removeIf(scn -> scn < next);
            if (unfit.isEmpty()) {
                position = new Moment(open.values().stream().mapToLong(transaction -> transaction.first).reduce(next, Math::min), reached.millis());
            }
        }

        /**
         * Collects the rows that transactions changed which committed up to end. only: takes the rows of that one, and
         * writes them in parts. Returns how far it came.
         */
        private Moment read(long start, Moment end, Large only) throws SQLException {
            startMining(logs, start, end.scn());
            try (PreparedStatement sql = logs.prepareStatement(miningSql)) {
                sql.setFetchSize(LOG_FETCH_ROWS);
                try (ResultSet rs = sql.executeQuery()) {
                    while (rs.next()) {
                        reportIfDue();
                        long scn = rs.getLong(1);
                        String transaction = rs.getString(3);
                        if ("MISSING_SCN".equals(rs.getString(2))) { // a log file was reused while it was read; its archived copy is read next time
                            throw new SQLTransientException("The source's log has a gap");
                        }
                        if (only != null) {
                            if (only.transaction().equals(transaction)) {
                                if ("COMMIT".equals(rs.getString(2))) {
                                    break;
                                }
                                collect(rs, changed);
                                if (changed.size() >= LARGE_BATCH_KEYS) {
                                    write(changed, end);
                                    changed.clear();
                                }
                            }
                            continue;
                        }
                        switch (rs.getString(2)) {
                            case "ROLLBACK" -> forget(open.remove(transaction));
                            case "COMMIT" -> commit(transaction, scn);
                            case "DDL" -> define(rs, scn);
                            default -> hold(rs, transaction, scn);
                        }
                        if (changed.size() >= MAX_KEYS && scn > start) {
                            return new Moment(scn, end.millis() - 1_000L * rs.getLong(7));
                        }
                    }
                }
            }
            return end;
        }

        private void forget(Transaction transaction) {
            held -= transaction == null ? 0 : transaction.keys.size();
        }

        private void commit(String id, long scn) {
            Transaction transaction = open.remove(id);
            forget(transaction);
            if (transaction == null || done.putIfAbsent(id + "/" + scn, scn) != null) {
                return;
            }
            lastChange = Math.max(lastChange, scn);
            if (transaction.large) {
                large.add(new Large(id, transaction.first));
            } else {
                changed.addAll(transaction.keys);
            }
        }

        private void define(ResultSet rs, long scn) throws SQLException {
            String statement = StringUtils.defaultString(rs.getString(6));
            if (HARMLESS.matcher(statement).matches() || done.putIfAbsent("DDL/" + scn, scn) != null) {
                return;
            }
            Validate.validState(TRUNCATE.matcher(statement).matches(), "The source changed a table with a statement that a live sync cannot"
                    + " follow: %s." + START_OVER, StringUtils.abbreviate(statement, ROWS_AT_ONCE));
            truncated.add(byName.get(rs.getString(4)));
            lastChange = Math.max(lastChange, scn);
        }

        private void hold(ResultSet rs, String id, long scn) throws SQLException {
            Set<Key> keys = new HashSet<>();
            collect(rs, keys);
            if (keys.isEmpty()) {
                return;
            }
            Transaction transaction = open.computeIfAbsent(id, any -> new Transaction(scn));
            if (!transaction.large) {
                held -= transaction.keys.size();
                transaction.keys.addAll(keys);
                held += transaction.keys.size();
                if (held > MAX_KEYS) {
                    forget(transaction);
                    transaction.keys.clear();
                    transaction.large = true;
                }
            }
        }

        private void collect(ResultSet rs, Collection<Key> into) throws SQLException {
            Table table = byName.get(rs.getString(4));
            String operation = rs.getString(2);
            if (table == null || List.of("INTERNAL", "START", "SELECT_FOR_UPDATE").contains(operation)) {
                return;
            }
            boolean any = false;
            for (int side = 0; side < 2; side++) { // after the change, and before it
                List<String> values = new ArrayList<>();
                for (int i = 0; i < table.key().size(); i++) {
                    values.add(rs.getString(8 + side * keyWidth() + i));
                }
                if (values.stream().allMatch(ObjectUtils::isNotEmpty)) {
                    into.add(new Key(table, values, null));
                    any = true;
                }
            }
            if (!any) {
                // A part of a large object was written.
                Validate.validState(operation.contains("LOB") && !NO_ROW_ID.equals(rs.getString(5)), "The source's log does not tell which"
                        + " row of table %s changed (%s)." + START_OVER, table.name(), operation);
                into.add(new Key(table, null, rs.getString(5)));
            }
        }

        /** Makes these rows on the destination what they are on the source, all as of one moment. */
        private void write(Set<Key> keys, Moment end) throws SQLException {
            if (keys.isEmpty()) {
                return;
            }
            Moment asOf = System.currentTimeMillis() - end.millis() < RECENT_MS ? end : now(src);
            Map<Table, Set<List<String>>> rows = new LinkedHashMap<>();
            for (Key key : keys) {
                List<String> values = key.values() == null ? keyAt(key, asOf) : key.values();
                if (values != null) {
                    rows.computeIfAbsent(key.table(), table -> new LinkedHashSet<>()).add(values);
                }
            }
            for (Map.Entry<Table, Set<List<String>>> each : rows.entrySet()) { // all first, as rows may exchange unique values
                for (List<List<String>> some : inParts(each.getValue())) {
                    try (PreparedStatement sql = dst.prepareStatement("DELETE FROM " + each.getKey().quoted() + each.getKey().where(some.size()))) {
                        bind(sql, some.stream().flatMap(List::stream).toList());
                        sql.executeUpdate();
                    }
                    reportIfDue();
                }
            }
            for (Map.Entry<Table, Set<List<String>>> each : rows.entrySet()) {
                for (List<List<String>> some : inParts(each.getValue())) {
                    copy(each.getKey(), some, asOf);
                    reportIfDue();
                }
            }
            dst.commit();
            changes += keys.size();
        }

        /** Null if the row is gone, which is a change of its own. */
        private List<String> keyAt(Key key, Moment asOf) throws SQLException {
            try (PreparedStatement sql = src.prepareStatement("SELECT " + key.table().key().stream().map(Column::asText).collect(Collectors.joining(", "))
                    + " FROM " + key.table().quoted() + " AS OF SCN " + asOf.scn() + " WHERE ROWID = CHARTOROWID(?)")) {
                sql.setString(1, key.rowId());
                try (ResultSet rs = sql.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    List<String> values = new ArrayList<>();
                    for (int i = 1; i <= key.table().key().size(); i++) {
                        values.add(rs.getString(i));
                    }
                    return values;
                }
            }
        }

        private void copy(Table table, List<List<String>> keys, Moment asOf) throws SQLException {
            List<String> names = table.columns().stream().map(Column::quoted).toList();
            List<String> texts = table.key().stream().map(Column::asText).toList();
            try (PreparedStatement read = src.prepareStatement("SELECT " + String.join(", ", names) + ", " + String.join(", ", texts)
                            + " FROM " + table.quoted() + " AS OF SCN " + asOf.scn() + table.where(keys.size()));
                    PreparedStatement insert = dst.prepareStatement("INSERT INTO " + table.quoted() + " (" + String.join(", ", names) + ") VALUES ("
                            + String.join(", ", Collections.nCopies(names.size(), "?")) + ")")) {
                bind(read, keys.stream().flatMap(List::stream).toList());
                List<Object[]> rows = new ArrayList<>();
                int[] types = new int[names.size()];
                try (ResultSet rs = read.executeQuery()) {
                    ResultSetMetaData meta = rs.getMetaData();
                    for (int i = 0; i < types.length; i++) {
                        types[i] = meta.getColumnType(i + 1);
                    }
                    Iterator<Object[]> each = JdbcCopy.rows(rs);
                    while (each.hasNext()) {
                        rows.add(each.next());
                    }
                }
                if (rows.isEmpty()) {
                    return;
                }
                Savepoint before = dst.setSavepoint();
                try {
                    for (Object[] row : rows) {
                        JdbcCopy.bind(insert, types, Arrays.copyOf(row, types.length));
                        insert.addBatch();
                    }
                    insert.executeBatch();
                } catch (SQLException e) {
                    if (e.getErrorCode() != UNIQUE_VIOLATED) {
                        throw e;
                    }
                    dst.rollback(before);
                    insert.clearBatch();
                    insertEach(table, insert, types, rows);
                }
            }
        }

        private void insertEach(Table table, PreparedStatement insert, int[] types, List<Object[]> rows) throws SQLException {
            for (Object[] row : rows) {
                JdbcCopy.bind(insert, types, Arrays.copyOf(row, types.length));
                try {
                    insert.executeUpdate();
                } catch (SQLException e) {
                    if (e.getErrorCode() != UNIQUE_VIOLATED) {
                        throw e;
                    }
                    unfit.add(new Key(table, Arrays.stream(row, types.length, row.length).map(String::valueOf).toList(), null));
                }
            }
        }

        private void reportIfDue() {
            if (params.controller().cancelled()) {
                throw new CancellationException("Cancelled");
            }
            if (System.nanoTime() - lastReport > REPORT_INTERVAL_NANOS) {
                report();
            }
        }

        private void report() {
            if (params.getCursorListener() != null) {
                params.getCursorListener().advanced(cursor().toString(), changes);
            }
            if (params.getSyncListener() != null) {
                params.getSyncListener().accept(new SyncStatus(null, 0, Math.max(0, Duration.ofMillis(System.currentTimeMillis() - reachedMillis).toSeconds())));
            }
            lastReport = System.nanoTime();
        }
    }

    private static List<List<List<String>>> inParts(Set<List<String>> keys) {
        List<List<String>> all = List.copyOf(keys);
        return IntStream.iterate(0, i -> i < all.size(), i -> i + ROWS_AT_ONCE).mapToObj(i -> all.subList(i, Math.min(i + ROWS_AT_ONCE, all.size()))).toList();
    }

    private static void bind(PreparedStatement sql, List<String> values) throws SQLException {
        for (int i = 0; i < values.size(); i++) {
            sql.setString(i + 1, values.get(i));
        }
    }

    /** The first column of the first row, or null if there is none. */
    private static String query(Connection connection, String statement, String... values) throws SQLException {
        try (PreparedStatement sql = connection.prepareStatement(statement)) {
            bind(sql, List.of(values));
            try (ResultSet rs = sql.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }
}
