package io.laminarplatform.connector.cassandra;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverException;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.TokenMap;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.datastax.oss.driver.api.core.servererrors.QueryValidationException;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.SyncStatus;
import io.laminarplatform.connector.cassandra.CassandraConnector.TableCopy;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.Validate;

/**
 * Keeps tables equal while the source is written to. Cassandra has its log of changes only in files on each of its nodes, so
 * this reads both sides in full, over and over, and writes what differs. It needs no position: a pass that starts
 * anew does no harm.
 */
@Slf4j
final class CassandraLiveSync implements AutoCloseable {

    private static final int RANGES = 256;
    private static final int PARALLEL_RANGES = 4;
    private static final BigInteger RANGE_TOKENS = BigInteger.ONE.shiftLeft(Long.SIZE).divide(BigInteger.valueOf(RANGES));
    /** Rows of one partition that were seen on one side only. More than this are not waited for. */
    private static final int MAX_UNMATCHED_ROWS = 1_000;
    private static final int MAX_WRITES_IN_FLIGHT = 200;
    private static final int MAX_REPAIRED_KEYS = 100_000;
    /** The first finds the last changes; what is left after it may need a second write. */
    private static final int CUTOVER_PASSES = 3;
    private static final long QUIET_MS = 2_000;
    private static final long REST_MS = 1_000;
    private static final long CHECK_MS = 200;
    private static final long RETRY_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();

    private record Key(String table, List<ByteBuffer> values) {
    }

    private final CqlSession src;
    private final CqlSession dst;
    private final List<String> tables;
    private final DispatchParams params;
    private final ExecutorService workers = Executors.newFixedThreadPool(PARALLEL_RANGES);
    /** Rows that the last pass wrote. If one still differs, a hidden older write is in the way. */
    private volatile Set<Key> repaired = Set.of();
    /** When the last pass that finished began: all that was written before is on the destination. Null if there is none. */
    private Long equalSince;
    private volatile boolean stopped;

    CassandraLiveSync(CqlSession src, CqlSession dst, List<String> tables, DispatchParams params) {
        this.src = src;
        this.dst = dst;
        this.tables = tables;
        this.params = params;
    }

    @Override
    public void close() {
        workers.shutdown();
    }

    void check() {
        for (CqlSession session : List.of(src, dst)) {
            Validate.validState(session.getMetadata().getTokenMap().map(TokenMap::getPartitionerName).orElse("").endsWith("Murmur3Partitioner"),
                    "A live sync needs the Murmur3Partitioner on both sides");
        }
        for (String table : tables) {
            TableMetadata there = CassandraConnector.table(dst, table);
            CassandraConnector.requireCopyable(CassandraConnector.table(src, table), there);
            Validate.validState(dst.execute(SimpleStatement.builder("SELECT * FROM " + CassandraConnector.name(there) + " LIMIT 1")
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).build()).one() == null, "Table %s is not empty on the destination", table);
        }
    }

    void follow() {
        while (true) {
            long began = System.nanoTime();
            pass();
            equalSince = began;
            // Half of the time is left to the application.
            pause(Math.max(REST_MS, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began)));
        }
    }

    void cutOver() {
        pass();
        for (int i = 1; i < CUTOVER_PASSES; i++) {
            pause(QUIET_MS);
            if (pass() == 0) {
                return;
            }
        }
        throw new IllegalStateException("The source was still written to during the cutover. Stop the writes and cut over again.");
    }

    /** Compares every row, and writes those that differ. Returns how many did. */
    private long pass() {
        Set<Key> now = ConcurrentHashMap.newKeySet();
        List<Future<Long>> ranges = new ArrayList<>();
        for (String name : tables) {
            TableMetadata table = CassandraConnector.table(src, name); // each time, as its columns may have changed
            CassandraConnector.requireCopyable(table, CassandraConnector.table(dst, name));
            Repair repair = new Repair(name, table, now);
            for (int i = 0; i < RANGES; i++) {
                BigInteger from = BigInteger.valueOf(Long.MIN_VALUE).add(RANGE_TOKENS.multiply(BigInteger.valueOf(i)));
                ranges.add(workers.submit(() -> repair.untilDone(from.longValue(), from.add(RANGE_TOKENS).subtract(BigInteger.ONE).longValueExact())));
            }
        }
        long differed = 0;
        try {
            for (Future<Long> range : ranges) {
                differed += result(range);
            }
        } finally {
            stopped = true; // none may write after this has returned
            ranges.forEach(CassandraLiveSync::awaitEnd);
            stopped = false;
        }
        repaired = now;
        return differed;
    }

    private long result(Future<Long> range) {
        while (true) {
            try {
                return range.get(CHECK_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                proceed();
            } catch (ExecutionException e) {
                throw e.getCause() instanceof RuntimeException cause ? cause : new IllegalStateException(e.getCause());
            } catch (InterruptedException e) {
                throw interrupted();
            }
        }
    }

    private static void awaitEnd(Future<Long> range) {
        try {
            range.get();
        } catch (ExecutionException e) {
            log.debug("A range ended with {}", e.getCause().getMessage()); // the first one to fail is thrown
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void proceed() {
        if (params.controller().cancelled()) {
            throw new CancellationException("Cancelled");
        }
        if (equalSince != null && params.getSyncListener() != null) {
            params.getSyncListener().accept(new SyncStatus(null, 0, TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - equalSince)));
        }
    }

    private void pause(long millis) {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (System.nanoTime() < end) {
            proceed();
            sleep(CHECK_MS);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw interrupted();
        }
    }

    private static CancellationException interrupted() {
        Thread.currentThread().interrupt();
        return new CancellationException("Interrupted");
    }

    /** Makes one table the same on the destination. */
    private final class Repair {
        private final String name;
        private final TableMetadata table;
        private final Set<Key> written;
        private final TableCopy copy;
        private final PreparedStatement find;
        private final PreparedStatement delete;

        Repair(String name, TableMetadata table, Set<Key> written) {
            this.name = name;
            this.table = table;
            this.written = written;
            this.copy = new TableCopy(table, dst);
            String where = " WHERE " + table.getPrimaryKey().stream().map(column -> column.getName().asCql(false) + " = ?").collect(Collectors.joining(" AND "));
            this.find = src.prepare("SELECT " + CassandraConnector.names(table.getPrimaryKey()) + " FROM " + CassandraConnector.name(table) + where);
            this.delete = dst.prepare("DELETE FROM " + CassandraConnector.name(table) + " USING TIMESTAMP ?" + where);
        }

        long untilDone(long from, long to) {
            Long failingSince = null;
            while (true) {
                try {
                    return new Range().compare(from, to);
                } catch (DriverException e) {
                    failingSince = failingSince == null ? Long.valueOf(System.nanoTime()) : failingSince;
                    if (e instanceof QueryValidationException || System.nanoTime() - failingSince > RETRY_LIMIT_NANOS) {
                        throw e;
                    }
                    log.warn("Live sync of {} tries again: {}", name, e.getMessage());
                    sleep(REST_MS);
                }
            }
        }

        private final class Range {
            private final Map<Key, Row> onlySource = new LinkedHashMap<>();
            private final Map<Key, Row> onlyDest = new LinkedHashMap<>();
            private final List<CompletionStage<?>> writes = new ArrayList<>();
            private long differed;

            /** Both sides come in the order of their tokens. Within a token, rows are matched by key. */
            long compare(long from, long to) {
                Iterator<Row> here = copy.read(src, from, to, true).iterator();
                Iterator<Row> there = copy.read(dst, from, to, true).iterator();
                Row a = next(here);
                Row b = next(there);
                while (a != null || b != null) {
                    long token = a == null ? copy.tokenOf(b) : b == null ? copy.tokenOf(a) : Math.min(copy.tokenOf(a), copy.tokenOf(b));
                    while (has(a, token) || has(b, token)) {
                        if (has(a, token)) {
                            match(a, onlyDest, onlySource, true);
                            a = next(here);
                        }
                        if (has(b, token)) {
                            match(b, onlySource, onlyDest, false);
                            b = next(there);
                        }
                        if (onlySource.size() + onlyDest.size() > MAX_UNMATCHED_ROWS) {
                            settle();
                        }
                    }
                    settle();
                }
                await(1);
                return differed;
            }

            private Row next(Iterator<Row> rows) {
                if (stopped) {
                    throw new CancellationException("Cancelled");
                }
                return rows.hasNext() ? rows.next() : null;
            }

            private boolean has(Row row, long token) {
                return row != null && copy.tokenOf(row) == token;
            }

            private void match(Row row, Map<Key, Row> others, Map<Key, Row> unmatched, boolean fromSource) {
                Key key = new Key(name, copy.keyOf(row));
                Row other = others.remove(key);
                if (other == null) {
                    unmatched.put(key, row);
                } else {
                    Row wanted = fromSource ? row : other;
                    write(key, wanted, copy.differences(wanted, fromSource ? other : row, nowMicros(), repaired.contains(key)));
                }
            }

            private void settle() {
                onlySource.forEach((key, row) -> {
                    Map<TableCopy.Stamp, List<Integer>> stamps = copy.stampsOf(row);
                    write(key, row, repaired.contains(key) ? certain(stamps) : stamps);
                });
                onlySource.clear();
                onlyDest.forEach(this::remove);
                onlyDest.clear();
            }

            private Map<TableCopy.Stamp, List<Integer>> certain(Map<TableCopy.Stamp, List<Integer>> stamps) {
                long now = nowMicros();
                return stamps.entrySet().stream().collect(Collectors.toMap(each -> new TableCopy.Stamp(Math.max(now, each.getKey().writeTime()),
                        each.getKey().ttl()), Map.Entry::getValue, (some, more) -> {
                            List<Integer> all = new ArrayList<>(some);
                            all.addAll(more);
                            return all;
                        }));
            }

            private void write(Key key, Row row, Map<TableCopy.Stamp, List<Integer>> columns) {
                if (!columns.isEmpty()) {
                    writes.addAll(copy.startWrites(row, columns));
                    count(key);
                }
            }

            /** The row may have been written since the source was read here, so look again. */
            private void remove(Key key, Row row) {
                if (src.execute(bind(find.boundStatementBuilder(), 0, key)).one() != null) {
                    return;
                }
                Long writtenAt = copy.writtenAt(row);
                long time = writtenAt == null ? nowMicros() : repaired.contains(key) ? Math.max(nowMicros(), writtenAt + 1) : writtenAt;
                writes.add(dst.executeAsync(bind(delete.boundStatementBuilder().setLong(0, time), 1, key)));
                count(key);
            }

            private BoundStatement bind(BoundStatementBuilder statement, int first, Key key) {
                BoundStatementBuilder bound = statement;
                for (int i = 0; i < table.getPrimaryKey().size(); i++) {
                    bound = bound.setBytesUnsafe(first + i, key.values().get(i).duplicate());
                }
                return bound.setIdempotence(true).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).build();
            }

            private void count(Key key) {
                differed++;
                if (written.size() < MAX_REPAIRED_KEYS) {
                    written.add(key);
                }
                await(MAX_WRITES_IN_FLIGHT);
            }

            private void await(int atLeast) {
                if (writes.size() >= atLeast) {
                    try {
                        writes.forEach(write -> write.toCompletableFuture().join());
                    } catch (CompletionException e) {
                        throw e.getCause() instanceof DriverException cause ? cause : e;
                    } finally {
                        writes.clear();
                    }
                }
            }
        }
    }

    private static long nowMicros() {
        return TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
    }
}
