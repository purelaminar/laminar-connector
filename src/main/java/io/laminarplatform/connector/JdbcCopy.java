package io.laminarplatform.connector;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;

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
     * or unique key: without one, a rerun inserts the rows again.
     */
    public record Dialect(char quote, int fetchSize, String describeSql, String skipDuplicates) {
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
        String q = String.valueOf(dialect.quote());
        List<String> parts = new ArrayList<>();
        for (String part : table.split("\\.", -1)) {
            if (part.isEmpty()) {
                throw new IllegalArgumentException("invalid table name: " + table);
            }
            parts.add(q + part.replace(q, q + q) + q);
        }
        return String.join(".", parts);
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
        ConcurrentLinkedQueue<Connection> pool = new ConcurrentLinkedQueue<>();
        List<Connection> opened = Collections.synchronizedList(new ArrayList<>());
        try (Connection src = source.open()) {
            describe(src, dialect, table, controller);
            String key = singleColumnPrimaryKey(src, table);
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
                    int keyIndex = -1;
                    for (int i = 1; i <= columns; i++) {
                        names.add(quote(dialect, meta.getColumnName(i)));
                        if (meta.getColumnName(i).equalsIgnoreCase(key)) {
                            keyIndex = i - 1;
                        }
                    }
                    int k = keyIndex;
                    String insertPrefix = "INSERT INTO " + quoted + " (" + String.join(", ", names) + ") VALUES ";
                    String rowPlaceholders = "(" + String.join(", ", Collections.nCopies(columns, "?")) + ")";
                    String insertSuffix = String.format(dialect.skipDuplicates(), names.get(0));
                    return AdaptiveBatchPump.run(new RowIterator(rows, columns), BATCH_ROWS,
                            batch -> insert(borrow(pool, opened, dest), pool, insertPrefix, rowPlaceholders, insertSuffix, batch),
                            controller, MAX_ATTEMPTS_PER_BATCH,
                            k < 0 ? null : row -> encodeKey(row[k]), cursorListener);
                }
            } finally {
                src.rollback();
            }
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

    /** The table's primary key column, or null unless it has exactly one (and the name is unambiguous). */
    static String singleColumnPrimaryKey(Connection src, String table) throws SQLException {
        int dot = table.lastIndexOf('.');
        String qualifier = dot < 0 ? null : table.substring(0, dot);
        DatabaseMetaData meta = src.getMetaData();
        // PostgreSQL reads the schema argument, MySQL the catalog (its database).
        try (ResultSet keys = meta.getPrimaryKeys(qualifier != null ? qualifier : src.getCatalog(), qualifier,
                bareName(table))) {
            String column = null;
            int found = 0;
            while (keys.next()) {
                column = keys.getString("COLUMN_NAME");
                found++;
            }
            return found == 1 ? column : null;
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

    /** Reads rows on demand; AdaptiveBatchPump already serializes access to its source. */
    private static final class RowIterator implements Iterator<Object[]> {
        private final ResultSet rows;
        private final int columns;
        private Boolean ready;

        RowIterator(ResultSet rows, int columns) {
            this.rows = rows;
            this.columns = columns;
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
            Object[] row = new Object[columns];
            try {
                for (int i = 0; i < columns; i++) {
                    row[i] = rows.getObject(i + 1);
                }
            } catch (SQLException e) {
                throw new IllegalStateException("Reading the source failed: " + e.getMessage(), e);
            }
            ready = null;
            return row;
        }
    }
}
