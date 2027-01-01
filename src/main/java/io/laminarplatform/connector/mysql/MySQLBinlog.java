package io.laminarplatform.connector.mysql;

import java.io.IOException;
import java.io.Serializable;
import java.math.BigInteger;
import java.net.Socket;
import java.net.SocketException;
import java.security.GeneralSecurityException;
import java.security.cert.X509Certificate;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.LRUCache;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.AbstractRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.CompatibilityMode;
import com.github.shyiko.mysql.binlog.event.deserialization.EventHeaderV4Deserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.FormatDescriptionEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.NullEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.QueryEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.RotateEventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.TableMapEventDataDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.github.shyiko.mysql.binlog.network.DefaultSSLSocketFactory;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import com.github.shyiko.mysql.binlog.network.ServerException;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

/** Reads the source's binary log from one position on, as a replica would. Only rows of the given tables are decoded. */
final class MySQLBinlog implements AutoCloseable {

    private static final int CONNECT_TIMEOUT_MS = 20_000;
    private static final int HEARTBEAT_MS = 1_000;
    /** The server sends a heartbeat when it has nothing else. */
    private static final long SILENCE_LIMIT_NANOS = Duration.ofSeconds(30).toNanos();
    /** Events received and not yet applied. One that is larger waits for all of it. */
    private static final int MAX_WAITING_BYTES = 8 << 20;
    private static final int TABLE_MAPS = 10_000;
    /** Far from the small numbers that people give to replicas, one of which the server would disconnect. */
    private static final long MIN_SERVER_ID = 1L << 31;
    private static final long MAX_SERVER_ID = 1L << 32;
    private static final int POSITION_NOT_IN_LOG = 1236;
    private static final String CONNECTION_LOST = "08006";

    private final BinaryLogClient client;
    /** Events, and last the Exception that ended them. */
    private final BlockingQueue<Object> received = new LinkedBlockingQueue<>();
    private final Semaphore space = new Semaphore(MAX_WAITING_BYTES);
    private long lastEvent = System.nanoTime();

    /** tables: each as database.table, as the server writes it. */
    MySQLBinlog(MySQLConnectionConfig config, MySQLCredentials credentials, Set<String> tables, String file, long position)
            throws SQLException {
        client = new BinaryLogClient(config.getHost(), config.getPort(), credentials.getUsername(), credentials.getPassword());
        client.setServerId(ThreadLocalRandom.current().nextLong(MIN_SERVER_ID, MAX_SERVER_ID));
        client.setBinlogFilename(file);
        client.setBinlogPosition(position);
        client.setKeepAlive(false);
        client.setHeartbeatInterval(HEARTBEAT_MS);
        client.setEventDeserializer(deserializer(tables));
        client.setThreadFactory(task -> {
            Thread thread = new Thread(task, "laminar-binlog");
            thread.setDaemon(true);
            return thread;
        });
        SSLMode sslMode = SSLMode.valueOf(config.getSslMode().toUpperCase(Locale.ROOT));
        client.setSSLMode(sslMode);
        client.setSslSocketFactory(new SslSockets(config.getEnabledTlsProtocols(),
                sslMode == SSLMode.VERIFY_CA || sslMode == SSLMode.VERIFY_IDENTITY));
        client.registerEventListener(event -> {
            space.acquireUninterruptibly(size(event));
            received.add(event);
        });
        client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onCommunicationFailure(BinaryLogClient from, Exception e) {
                received.add(e);
            }

            @Override
            public void onEventDeserializationFailure(BinaryLogClient from, Exception e) {
                received.add(new IllegalStateException("The source's binary log cannot be read: "
                        + ObjectUtils.defaultIfNull(e.getCause(), e).getMessage(), e));
            }

            @Override
            public void onDisconnect(BinaryLogClient from) {
                received.add(new IOException("The source closed the connection"));
            }
        });
        try {
            client.connect(CONNECT_TIMEOUT_MS);
        } catch (IOException | TimeoutException e) {
            close();
            throw asSql(e);
        }
    }

    private static int size(Event event) {
        return (int) Math.min(((EventHeaderV4) event.getHeader()).getEventLength(), MAX_WAITING_BYTES);
    }

    /** The next event, or null if none arrives in time. */
    Event next(long waitMs) throws SQLException {
        Object next;
        try {
            next = received.poll(waitMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted");
        }
        if (next instanceof Event event) {
            space.release(size(event));
            lastEvent = System.nanoTime();
            return event;
        }
        if (next instanceof RuntimeException e) {
            throw e;
        }
        if (next instanceof Exception e) {
            throw asSql(e);
        }
        if (System.nanoTime() - lastEvent > SILENCE_LIMIT_NANOS) {
            throw new SQLException("The source sent nothing for too long", CONNECTION_LOST);
        }
        return null;
    }

    private static SQLException asSql(Exception e) {
        if (e instanceof ServerException server) {
            if (server.getErrorCode() == POSITION_NOT_IN_LOG) {
                throw new IllegalStateException("The source cannot go on from where this sync was. It has to start over. "
                        + e.getMessage(), e);
            }
            return new SQLException("Reading the source's binary log failed: " + e.getMessage(), server.getSqlState(),
                    server.getErrorCode(), e);
        }
        return new SQLException("Reading the source's binary log failed: " + e.getMessage(), CONNECTION_LOST, e);
    }

    @Override
    public void close() {
        space.release(MAX_WAITING_BYTES); // for a listener that waits
        try {
            client.disconnect();
        } catch (IOException ignored) {
            // closing is best effort
        }
    }

    /** As the driver does it: without a verifying mode, any certificate will do. */
    private static final class SslSockets extends DefaultSSLSocketFactory {
        private final String protocols;
        private final boolean verify;

        SslSockets(String protocols, boolean verify) {
            super("TLS");
            this.protocols = protocols;
            this.verify = verify;
        }

        @Override
        public SSLSocket createSocket(Socket socket) throws SocketException {
            SSLSocket secure = super.createSocket(socket);
            if (StringUtils.isNotBlank(protocols)) {
                secure.setEnabledProtocols(StringUtils.split(protocols, ", "));
            }
            return secure;
        }

        @Override
        protected void initSSLContext(SSLContext context) throws GeneralSecurityException {
            context.init(null, verify ? null : new TrustManager[] {new X509TrustManager() {
                @Override
                public void checkClientTrusted(X509Certificate[] chain, String type) {
                }

                @Override
                public void checkServerTrusted(X509Certificate[] chain, String type) {
                }

                @Override
                public X509Certificate[] getAcceptedIssuers() {
                    return new X509Certificate[0];
                }
            }}, null);
        }
    }

    private static EventDeserializer deserializer(Set<String> tables) {
        Map<Long, TableMapEventData> tableMaps = new LRUCache<>(TABLE_MAPS, 1, TABLE_MAPS);
        Map<EventType, EventDataDeserializer<?>> byType = new HashMap<>();
        byType.put(EventType.FORMAT_DESCRIPTION, new FormatDescriptionEventDataDeserializer());
        byType.put(EventType.ROTATE, new RotateEventDataDeserializer());
        byType.put(EventType.QUERY, new QueryEventDataDeserializer());
        byType.put(EventType.TABLE_MAP, new TableMapEventDataDeserializer());
        for (EventType type : List.of(EventType.EXT_WRITE_ROWS, EventType.EXT_UPDATE_ROWS, EventType.EXT_DELETE_ROWS)) {
            byType.put(type, new RowsDeserializer(tableMaps, tables, type));
        }
        @SuppressWarnings({"unchecked", "rawtypes"}) // the library declares raw types
        EventDeserializer deserializer = new EventDeserializer(new EventHeaderV4Deserializer(), new NullEventDataDeserializer(),
                (Map) byType, tableMaps);
        deserializer.setCompatibilityMode(CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY);
        return deserializer;
    }

    /** Changed rows of one table. Each has a before, an after, or for an update both. */
    @SuppressWarnings("serial") // the library's interface is Serializable, but nothing serializes it
    record Rows(String table, List<Change> changes) implements EventData {
    }

    record Change(Serializable[] before, Serializable[] after) {
    }

    /** Its data is null for a table that is not wanted. */
    private static final class RowsDeserializer extends AbstractRowsEventDataDeserializer<Rows> {
        private static final int FRACTION_DIGITS = 6;
        private static final int SECONDS_BITS = 24;

        private final Map<Long, TableMapEventData> tableMaps;
        private final Set<String> tables;
        private final EventType type;

        RowsDeserializer(Map<Long, TableMapEventData> tableMaps, Set<String> tables, EventType type) {
            super(tableMaps);
            this.tableMaps = tableMaps;
            this.tables = tables;
            this.type = type;
        }

        @Override
        public Rows deserialize(ByteArrayInputStream in) throws IOException {
            long tableId = in.readLong(6);
            TableMapEventData map = tableMaps.get(tableId);
            if (map == null) {
                throw new IOException("It has rows of an unknown table");
            }
            String table = map.getDatabase() + "." + map.getTable();
            if (!tables.contains(table)) {
                return null;
            }
            in.skip(2); // flags
            in.skip(in.readInteger(2) - 2L); // extra information, whose length counts itself
            int columns = in.readPackedInteger();
            BitSet before = type == EventType.EXT_WRITE_ROWS ? null : all(in, columns, table);
            BitSet after = type == EventType.EXT_DELETE_ROWS ? null : all(in, columns, table);
            List<Change> changes = new ArrayList<>();
            while (in.available() > 0) {
                changes.add(new Change(before == null ? null : deserializeRow(tableId, before, in),
                        after == null ? null : deserializeRow(tableId, after, in)));
            }
            return new Rows(table, changes);
        }

        private static BitSet all(ByteArrayInputStream in, int columns, String table) throws IOException {
            BitSet included = in.readBitSet(columns, true);
            if (included.cardinality() != columns) {
                throw new IOException("a change of " + table + " was logged without all of its columns. Every session of the"
                        + " source needs binlog_row_image=FULL");
            }
            return included;
        }

        /** As the driver reads it. */
        @Override
        protected Serializable deserializeBit(int meta, ByteArrayInputStream in) throws IOException {
            return in.read((meta >> 8) + ((meta & 0xFF) > 0 ? 1 : 0));
        }

        // Dates and times become the text MySQL writes. The library's own forms lose a TIME's sign and a zero date.

        @Override
        protected Serializable deserializeDate(ByteArrayInputStream in) throws IOException {
            int date = in.readInteger(3); // 15 bits year, 4 month, 5 day
            return String.format("%04d-%02d-%02d", date >> 9, date >> 5 & 15, date & 31);
        }

        @Override
        protected Serializable deserializeTimestampV2(int meta, ByteArrayInputStream in) throws IOException {
            long seconds = bigEndian(in, 4);
            long micros = micros(bigEndian(in, fractionBytes(meta)), meta);
            if (seconds == 0) {
                return "0000-00-00 00:00:00";
            }
            LocalDateTime time = LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds), ZoneOffset.UTC);
            return String.format("%04d-%02d-%02d %02d:%02d:%02d.%06d", time.getYear(), time.getMonthValue(), time.getDayOfMonth(),
                    time.getHour(), time.getMinute(), time.getSecond(), micros);
        }

        @Override
        protected Serializable deserializeDatetimeV2(int meta, ByteArrayInputStream in) throws IOException {
            // 1 bit sign, 17 year * 13 + month, 5 day, 5 hour, 6 minute, 6 second
            long time = bigEndian(in, 5);
            long months = time >> 22 & 0x1FFFF;
            return String.format("%04d-%02d-%02d %02d:%02d:%02d.%06d", months / 13, months % 13, time >> 17 & 31,
                    time >> 12 & 31, time >> 6 & 63, time & 63, micros(bigEndian(in, fractionBytes(meta)), meta));
        }

        @Override
        protected Serializable deserializeTimeV2(int meta, ByteArrayInputStream in) throws IOException {
            // 1 bit sign, 1 unused, 10 hour, 6 minute, 6 second, then the fraction; offset so that it sorts as it is
            int fractionBits = fractionBytes(meta) * 8;
            long signed = bigEndian(in, 3 + fractionBytes(meta)) - (1L << SECONDS_BITS - 1 + fractionBits);
            long time = Math.abs(signed) >> fractionBits;
            return String.format("%s%02d:%02d:%02d.%06d", signed < 0 ? "-" : "", time >> 12 & 1023, time >> 6 & 63, time & 63,
                    micros(Math.abs(signed) & (1L << fractionBits) - 1, meta));
        }

        /** meta is the number of digits. */
        private static int fractionBytes(int meta) {
            return (meta + 1) / 2;
        }

        private static long micros(long fraction, int meta) {
            long micros = fraction;
            for (int digits = fractionBytes(meta) * 2; digits < FRACTION_DIGITS; digits++) {
                micros *= 10;
            }
            return micros;
        }

        private static long bigEndian(ByteArrayInputStream in, int bytes) throws IOException {
            return bytes == 0 ? 0 : new BigInteger(1, in.read(bytes)).longValue();
        }
    }
}
