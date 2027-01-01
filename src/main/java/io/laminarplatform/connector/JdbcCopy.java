package io.laminarplatform.connector;

import java.io.DataInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Function;

import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.RateController;

/**
 * COPY for SQL targets: streams every row of a source table and writes it to the same table on
 * the destination, which must already exist, as multi-row INSERTs through AdaptiveBatchPump.
 *
 * <p>A table with a single-column primary key is read in key order, so the copy reports a resume
 * cursor (the highest key below which every row is written) and a restart reads only rows above
 * it. Other tables are read unordered and restart from the first row.
 *
 * <p>SQL databases slow down instead of rejecting writes, so nothing here reports a throttle.
 * The controller sees overload as rising latency in each write's OpSample.
 */
public final class JdbcCopy {

    @FunctionalInterface
    public interface ConnectionFactory {
        Connection open() throws SQLException;
    }

    /**
     * What differs between databases: identifier quoting, the source fetch size that makes the
     * driver stream rather than buffer the table, and the query for the catalogue's row count and
     * size estimate (one row, two columns; the table name is its only parameter). skipDuplicates
     * ends the INSERT so a row whose key is already there is skipped, which lets an interrupted
     * copy be run again; %1$s is the first column, quoted. It relies on the destination's primary
     * or unique key: without one, a rerun inserts the rows again. A database with no
     * such clause sets duplicateKeyError instead, the vendor code of a duplicate key: its rows go as
     * a JDBC batch of one-row INSERTs, and rows failing with that code are skipped. Otherwise it is 0.
     * values comes between the column names and the values of an INSERT.
     */
    public record Dialect(char quote, int fetchSize, String describeSql, String skipDuplicates, int duplicateKeyError,
            String values) {
        public Dialect(char quote, int fetchSize, String describeSql, String skipDuplicates, int duplicateKeyError) {
            this(quote, fetchSize, describeSql, skipDuplicates, duplicateKeyError, " VALUES ");
        }

        public Dialect(char quote, int fetchSize, String describeSql, String skipDuplicates) {
            this(quote, fetchSize, describeSql, skipDuplicates, 0);
        }

        boolean oneRowInserts() {
            return duplicateKeyError != 0;
        }
    }

    public static final int BATCH_ROWS = 100;
    private static final int MAX_ATTEMPTS_PER_BATCH = 1;

    private JdbcCopy() {
    }

    /** Quotes each dot-separated part, so table names come from requests without SQL injection. */
    public static String quote(Dialect dialect, String table) {
        if (table == null || table.isBlank()) {
            throw new IllegalArgumentException("table name is required");
        }
        List<String> parts = new ArrayList<>();
        for (String part : table.split("\\.", -1)) {
            if (part.isEmpty()) {
                throw new IllegalArgumentException("invalid table name: " + table);
            }
            parts.add(quoteName(dialect, part));
        }
        return String.join(".", parts);
    }

    /** Quotes one name; a dot in it is part of the name. */
    static String quoteName(Dialect dialect, String name) {
        String q = String.valueOf(dialect.quote());
        return q + name.replace(q, q + q) + q;
    }

    /** The unqualified table name, as the catalogue stores it. */
    static String bareName(String table) {
        return table.substring(table.lastIndexOf('.') + 1);
    }

    /**
     * resumeAfter is a cursor an earlier copy of this table reported (null to copy every row);
     * cursorListener, if set, is told each time the cursor advances.
     */
    public static AdaptiveBatchPump.Result copy(Dialect dialect, ConnectionFactory source, ConnectionFactory dest,
            String table, RateController controller, String resumeAfter,
            AdaptiveBatchPump.CursorListener cursorListener) throws SQLException {
        String quoted = quote(dialect, table);
        try (Connection src = source.open()) {
            describe(src, dialect, table, controller);
            String key = singleColumnPrimaryKey(src, dialect, table);
            boolean resume = key != null && resumeAfter != null;
            String select = "SELECT * FROM " + quoted
                    + (resume ? " WHERE " + quote(dialect, key) + " > ?" : "")
                    + (key != null ? " ORDER BY " + quote(dialect, key) : "");
            src.setAutoCommit(false); // PostgreSQL streams with a cursor only inside a transaction
            try (PreparedStatement read = src.prepareStatement(select, ResultSet.TYPE_FORWARD_ONLY,
                    ResultSet.CONCUR_READ_ONLY)) {
                read.setFetchSize(dialect.fetchSize());
                if (resume) {
                    read.setObject(1, decodeKey(resumeAfter));
                }
                try (ResultSet rows = read.executeQuery()) {
                    ResultSetMetaData meta = rows.getMetaData();
                    int columns = meta.getColumnCount();
                    List<String> names = new ArrayList<>();
                    int[] types = new int[columns];
                    int keyIndex = -1;
                    for (int i = 1; i <= columns; i++) {
                        names.add(meta.getColumnName(i));
                        types[i - 1] = meta.getColumnType(i);
                        if (meta.getColumnName(i).equalsIgnoreCase(key)) {
                            keyIndex = i - 1;
                        }
                    }
                    int k = keyIndex;
                    return write(dialect, dest, quoted, names, types, new RowIterator(rows, meta), controller,
                            k < 0 ? null : row -> encodeKey(row[k]), cursorListener);
                }
            } finally {
                src.rollback();
            }
        }
    }

    /** Writes the rows of an export (see JdbcConnector) to the same table on the destination, which must exist. */
    static AdaptiveBatchPump.Result load(Dialect dialect, DataInputStream export, ConnectionFactory dest, String table,
            RateController controller) throws SQLException, IOException {
        List<String> names = new ArrayList<>();
        boolean[] binary = new boolean[export.readInt()];
        for (int i = 0; i < binary.length; i++) {
            names.add(export.readUTF());
            binary[i] = export.readBoolean();
        }
        return write(dialect, dest, quote(dialect, table), names, new int[binary.length], new ExportIterator(export, binary),
                controller, null, null);
    }

    private static AdaptiveBatchPump.Result write(Dialect dialect, ConnectionFactory dest, String quotedTable,
            List<String> columns, int[] types, Iterator<Object[]> rows, RateController controller,
            Function<Object[], String> keyOf, AdaptiveBatchPump.CursorListener cursorListener) {
        List<String> names = columns.stream().map(column -> quoteName(dialect, column)).toList();
        String into = "INTO " + quotedTable + " (" + String.join(", ", names) + ")" + dialect.values();
        String rowPlaceholders = "(" + String.join(", ", Collections.nCopies(names.size(), "?")) + ")";
        ConcurrentLinkedQueue<Connection> pool = new ConcurrentLinkedQueue<>();
        List<Connection> opened = Collections.synchronizedList(new ArrayList<>());
        AdaptiveBatchPump.BatchWriter<Object[]> writer;
        if (dialect.oneRowInserts()) {
            String sql = "INSERT " + into + rowPlaceholders;
            writer = batch -> insertEach(borrow(pool, opened, dest), pool, dialect, sql, types, batch);
        } else {
            String suffix = String.format(dialect.skipDuplicates(), names.get(0));
            writer = batch -> insert(borrow(pool, opened, dest), pool, "INSERT " + into, rowPlaceholders, suffix, batch);
        }
        try {
            return AdaptiveBatchPump.run(rows, BATCH_ROWS, writer, controller, MAX_ATTEMPTS_PER_BATCH, keyOf, cursorListener);
        } finally {
            synchronized (opened) {
                for (Connection c : opened) {
                    try {
                        c.close();
                    } catch (SQLException ignored) {
                        // closing is best effort
                    }
                }
            }
        }
    }

    /** The primary key column, or null if the key has several columns, is missing, or the name is ambiguous. */
    private static String singleColumnPrimaryKey(Connection src, Dialect dialect, String table) throws SQLException {
        int dot = table.lastIndexOf('.');
        String qualifier = dot < 0 ? null : table.substring(0, dot);
        // Oracle treats a missing schema as every schema.
        String schema = qualifier == null && dialect.oneRowInserts() ? src.getSchema() : qualifier;
        // PostgreSQL and Oracle read the schema argument, MySQL the catalog (its database).
        try (ResultSet keys = src.getMetaData().getPrimaryKeys(qualifier != null ? qualifier : src.getCatalog(), schema,
                bareName(table))) {
            String key = keys.next() ? keys.getString("COLUMN_NAME") : null;
            return keys.next() ? null : key;
        }
    }

    /** A key value as a cursor, typed so decodeKey binds it back as the same kind of value; null if unsupported. */
    static String encodeKey(Object value) {
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return "L:" + ((Number) value).longValue();
        }
        if (value instanceof BigDecimal || value instanceof BigInteger) {
            return "D:" + (value instanceof BigDecimal d ? d.toPlainString() : value);
        }
        if (value instanceof String s) {
            return "S:" + s;
        }
        if (value instanceof UUID u) {
            return "U:" + u;
        }
        return null; // shortcut: dates and binary keys get no cursor and restart from zero; add types when needed
    }

    static Object decodeKey(String cursor) {
        String value = cursor.substring(2);
        return switch (cursor.substring(0, 2)) {
            case "L:" -> Long.parseLong(value);
            case "D:" -> new BigDecimal(value);
            case "S:" -> value;
            case "U:" -> UUID.fromString(value);
            default -> throw new IllegalArgumentException("Unrecognized table cursor: " + cursor);
        };
    }

    private static void describe(Connection src, Dialect dialect, String table, RateController controller)
            throws SQLException {
        try (PreparedStatement describe = src.prepareStatement(dialect.describeSql())) {
            describe.setString(1, bareName(table));
            try (ResultSet rs = describe.executeQuery()) {
                if (rs.next()) {
                    controller.onSourceDescribed(Math.max(0, rs.getLong(1)), Math.max(0, rs.getLong(2)));
                }
            }
        }
    }

    private static Connection borrow(ConcurrentLinkedQueue<Connection> pool, List<Connection> opened,
            ConnectionFactory dest) {
        Connection c = pool.poll();
        if (c != null) {
            return c;
        }
        try {
            c = dest.open();
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot connect to the destination: " + e.getMessage(), e);
        }
        opened.add(c);
        return c;
    }

    private static List<Object[]> insert(Connection c, ConcurrentLinkedQueue<Connection> pool, String prefix,
            String rowPlaceholders, String suffix, List<Object[]> batch) {
        String sql = prefix + String.join(", ", Collections.nCopies(batch.size(), rowPlaceholders)) + suffix;
        try (PreparedStatement insert = c.prepareStatement(sql)) {
            int p = 1;
            for (Object[] row : batch) {
                for (Object value : row) {
                    insert.setObject(p++, value);
                }
            }
            insert.executeUpdate();
            pool.add(c);
            return List.of();
        } catch (SQLException e) {
            // The connection may be broken; it is closed with the rest at the end, not reused.
            throw new IllegalStateException("INSERT of " + batch.size() + " rows failed: " + e.getMessage(), e);
        }
    }

    private static List<Object[]> insertEach(Connection c, ConcurrentLinkedQueue<Connection> pool, Dialect dialect,
            String sql, int[] types, List<Object[]> batch) {
        try (PreparedStatement insert = c.prepareStatement(sql)) {
            c.setAutoCommit(false);
            for (Object[] row : batch) {
                bind(insert, types, row);
                insert.addBatch();
            }
            try {
                insert.executeBatch();
            } catch (SQLException e) {
                if (e.getErrorCode() != dialect.duplicateKeyError()) {
                    throw e;
                }
                c.rollback();
                insert.clearBatch();
                insertSkippingDuplicates(insert, dialect, types, batch);
            }
            c.commit();
            pool.add(c);
            return List.of();
        } catch (SQLException e) {
            // The connection may be broken; it is closed with the rest at the end, not reused.
            throw new IllegalStateException("INSERT of " + batch.size() + " rows failed: " + e.getMessage(), e);
        }
    }

    // shortcut: one round trip per row, so re-copying rows already there is slow; use MERGE if reruns get long
    private static void insertSkippingDuplicates(PreparedStatement insert, Dialect dialect, int[] types,
            List<Object[]> batch) throws SQLException {
        for (Object[] row : batch) {
            bind(insert, types, row);
            try {
                insert.executeUpdate();
            } catch (SQLException e) {
                if (e.getErrorCode() != dialect.duplicateKeyError()) {
                    throw e;
                }
            }
        }
    }

    /** types: of the source's columns, from java.sql.Types. */
    public static void bind(PreparedStatement insert, int[] types, Object[] row) throws SQLException {
        for (int i = 0; i < row.length; i++) {
            boolean national = types[i] == Types.NCHAR || types[i] == Types.NVARCHAR || types[i] == Types.NCLOB;
            if (national && row[i] instanceof String text) {
                insert.setNString(i + 1, text); // setObject would lose characters outside the database's charset
            } else if (row[i] instanceof Double || row[i] instanceof Float) {
                insert.setObject(i + 1, row[i], types[i]); // without the type Oracle gets a NUMBER, which changes the last digits
            } else {
                insert.setObject(i + 1, row[i]);
            }
        }
    }

    private static final class ExportIterator implements Iterator<Object[]> {
        private final DataInputStream export;
        private final boolean[] binary;
        private Boolean ready;

        ExportIterator(DataInputStream export, boolean[] binary) {
            this.export = export;
            this.binary = binary;
        }

        @Override
        public boolean hasNext() {
            if (ready == null) {
                try {
                    ready = export.readBoolean();
                } catch (IOException e) {
                    throw new IllegalStateException("Reading the export failed: " + e, e);
                }
            }
            return ready;
        }

        @Override
        public Object[] next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Object[] row = new Object[binary.length];
            try {
                for (int i = 0; i < row.length; i++) {
                    byte[] value = Staging.readValue(export);
                    row[i] = value == null || binary[i] ? value : new String(value, StandardCharsets.UTF_8);
                }
            } catch (IOException e) {
                throw new IllegalStateException("Reading the export failed: " + e, e);
            }
            ready = null;
            return row;
        }
    }

    /** The rows that are left, each value in a form that bind accepts on another connection. */
    public static Iterator<Object[]> rows(ResultSet rows) throws SQLException {
        return new RowIterator(rows, rows.getMetaData());
    }

    /** Reads rows on demand; AdaptiveBatchPump already serializes access to its source. */
    private static final class RowIterator implements Iterator<Object[]> {
        private final ResultSet rows;
        private final Class<?>[] timeTypes;
        private Boolean ready;

        RowIterator(ResultSet rows, ResultSetMetaData meta) throws SQLException {
            this.rows = rows;
            this.timeTypes = new Class<?>[meta.getColumnCount()];
            for (int i = 0; i < timeTypes.length; i++) {
                // The default for these, java.sql.Time, drops microseconds.
                if ("timetz".equalsIgnoreCase(meta.getColumnTypeName(i + 1))) {
                    timeTypes[i] = OffsetTime.class;
                } else if (meta.getColumnType(i + 1) == Types.TIME) {
                    timeTypes[i] = LocalTime.class;
                }
            }
        }

        @Override
        public boolean hasNext() {
            if (ready == null) {
                try {
                    ready = rows.next();
                } catch (SQLException e) {
                    throw new IllegalStateException("Reading the source failed: " + e.getMessage(), e);
                }
            }
            return ready;
        }

        @Override
        public Object[] next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Object[] row = new Object[timeTypes.length];
            try {
                for (int i = 0; i < row.length; i++) {
                    row[i] = timeTypes[i] == null ? detached(rows.getObject(i + 1)) : rows.getObject(i + 1, timeTypes[i]);
                }
            } catch (SQLException e) {
                throw new IllegalStateException("Reading the source failed: " + e.getMessage(), e);
            }
            ready = null;
            return row;
        }

        /** The value in a form another connection accepts: a large object only works on the one it came from. */
        private static Object detached(Object value) throws SQLException {
            if (value instanceof Clob clob) {
                return clob.getSubString(1, Math.toIntExact(clob.length()));
            }
            if (value instanceof Blob blob) {
                return blob.getBytes(1, Math.toIntExact(blob.length()));
            }
            if (value instanceof BigInteger integer) {
                return new BigDecimal(integer); // MySQL's driver would send an unsigned BIGINT as a signed one
            }
            return value;
        }
    }
}
