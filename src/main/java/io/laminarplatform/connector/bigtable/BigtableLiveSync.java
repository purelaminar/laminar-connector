package io.laminarplatform.connector.bigtable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import com.google.api.core.ApiFutures;
import com.google.api.gax.batching.Batcher;
import com.google.api.gax.batching.BatchingException;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.ServerStream;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.models.KeyOffset;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.cloud.bigtable.data.v2.models.TableId;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.SyncStatus;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.Validate;

/**
 * Keeps tables equal while the source is written to, by reading both sides in full, over and over, and writing the rows
 * that differ. A change stream would be cheaper for the source, but has to be turned on, keeps changes for a limited
 * time, and the emulator has none to test with.
 */
@Slf4j
final class BigtableLiveSync implements AutoCloseable {

    private static final int PARALLEL_RANGES = 4;
    private static final int MAX_WRITTEN_ROWS = 100_000;
    private static final int CUTOVER_PASSES = 3;
    private static final long QUIET_MS = 2_000;
    private static final long REST_MS = 1_000;
    private static final long CHECK_MS = 200;
    private static final long RETRY_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();
    private static final Comparator<ByteString> KEY_ORDER = ByteString.unsignedLexicographicalComparator();

    private record Key(String table, ByteString row) {
    }

    private final BigtableDataClient src;
    private final BigtableDataClient dst;
    private final List<String> tables;
    private final DispatchParams params;
    private final ExecutorService workers = Executors.newFixedThreadPool(PARALLEL_RANGES);
    /** Rows that the last pass wrote or found written, and the hash of what they were on the source. */
    private Map<Key, Integer> written = Map.of();
    /** When the last pass that finished began: all that was written before is on the destination. Null if there is none. */
    private Long equalSince;
    private volatile boolean stopped;

    BigtableLiveSync(BigtableDataClient src, BigtableDataClient dst, List<String> tables, DispatchParams params) {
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
        for (String table : tables) {
            src.sampleRowKeys(TableId.of(table)); // fails if there is no such table
            ServerStream<Row> first = dst.readRows(Query.create(TableId.of(table)).limit(1));
            Validate.validState(!first.iterator().hasNext(), "Table %s is not empty on the destination", table);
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
        Map<Key, Integer> now = new ConcurrentHashMap<>();
        List<Future<Long>> ranges = new ArrayList<>();
        for (String table : tables) {
            ByteString from = ByteString.EMPTY;
            for (KeyOffset sample : src.sampleRowKeys(TableId.of(table))) {
                if (!sample.getKey().isEmpty()) { // that is the end of the table
                    ranges.add(submit(table, from, sample.getKey(), now));
                    from = sample.getKey();
                }
            }
            ranges.add(submit(table, from, ByteString.EMPTY, now));
        }
        try {
            long differed = 0;
            for (Future<Long> range : ranges) {
                differed += result(range);
            }
            written = now;
            return differed;
        } finally {
            ranges.forEach(range -> range.cancel(false));
        }
    }

    private Future<Long> submit(String table, ByteString from, ByteString until, Map<Key, Integer> now) {
        ByteStringRange range = ByteStringRange.unbounded();
        if (!from.isEmpty()) {
            range.startClosed(from);
        }
        if (!until.isEmpty()) {
            range.endOpen(until);
        }
        return workers.submit(() -> untilDone(table, range, now));
    }

    private long result(Future<Long> range) {
        while (true) {
            try {
                return range.get(CHECK_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                proceed();
            } catch (InterruptedException e) {
                stopped = true;
                Thread.currentThread().interrupt();
                throw new CancellationException("Interrupted");
            } catch (ExecutionException e) {
                stopped = true;
                throw new IllegalStateException(e.getCause().getMessage(), e.getCause());
            }
        }
    }

    private long untilDone(String table, ByteStringRange range, Map<Key, Integer> now) throws InterruptedException {
        long began = System.nanoTime();
        while (true) {
            AtomicReference<ApiException> refused = new AtomicReference<>();
            try {
                return repair(table, range, now, refused);
            } catch (ApiException | BatchingException e) {
                ApiException cause = e instanceof ApiException api ? api : refused.get();
                if (cause != null && !cause.isRetryable()) {
                    throw cause;
                }
                if (System.nanoTime() - began > RETRY_LIMIT_NANOS || stopped) {
                    throw e;
                }
                log.warn("Live sync of table {} reads a range again: {}", table, e.getMessage());
            }
            Thread.sleep(REST_MS);
        }
    }

    /** refused: gets the reason of a write that failed, as the exception for a batch has it only as text. */
    @SuppressWarnings("try") // the interruption that closing may throw is passed on
    private long repair(String table, ByteStringRange range, Map<Key, Integer> now, AtomicReference<ApiException> refused) throws InterruptedException {
        ServerStream<Row> here = src.readRows(Query.create(TableId.of(table)).range(range));
        ServerStream<Row> there = dst.readRows(Query.create(TableId.of(table)).range(range));
        try (Batcher<RowMutationEntry, Void> batcher = dst.newBulkMutationBatcher(TableId.of(table))) {
            Consumer<RowMutationEntry> writes = entry -> ApiFutures.catching(batcher.add(entry), ApiException.class, e -> {
                refused.compareAndSet(null, e);
                return null;
            }, MoreExecutors.directExecutor());
            Iterator<Row> sources = here.iterator();
            Iterator<Row> dests = there.iterator();
            Row source = next(sources);
            Row dest = next(dests);
            long differed = 0;
            while (source != null || dest != null) {
                int order = source == null ? 1 : dest == null ? -1 : KEY_ORDER.compare(source.getKey(), dest.getKey());
                if (order > 0) {
                    writes.accept(RowMutationEntry.create(dest.getKey()).deleteRow());
                    differed++;
                } else if (order < 0 || !source.getCells().equals(dest.getCells())) {
                    differed += write(writes, table, source, order < 0 ? List.of() : dest.getCells(), now) ? 1 : 0;
                }
                source = order <= 0 ? next(sources) : source;
                dest = order >= 0 ? next(dests) : dest;
            }
            return differed;
        } finally {
            here.cancel();
            there.cancel();
        }
    }

    /**
     * False if the last pass wrote this row as it still is. Then the destination has dropped cells by its garbage collection
     * rules that the source has not dropped yet, and would do so again.
     */
    private boolean write(Consumer<RowMutationEntry> writes, String table, Row source, List<RowCell> dest, Map<Key, Integer> now) {
        Key key = new Key(table, source.getKey());
        Set<RowCell> cells = new HashSet<>(source.getCells());
        int hash = cells.hashCode();
        if (now.size() < MAX_WRITTEN_ROWS) {
            now.put(key, hash);
        }
        if (Integer.valueOf(hash).equals(written.get(key)) && cells.containsAll(dest)) {
            return false;
        }
        writes.accept(RowMutationEntry.createFromMutationUnsafe(source.getKey(), BigtableConnector.replacing(source)));
        return true;
    }

    private Row next(Iterator<Row> rows) {
        if (stopped) {
            throw new CancellationException("Cancelled");
        }
        return rows.hasNext() ? rows.next() : null;
    }

    private void proceed() {
        if (params.controller().cancelled()) {
            stopped = true;
            throw new CancellationException("Cancelled");
        }
        if (equalSince != null && params.getSyncListener() != null) {
            params.getSyncListener().accept(new SyncStatus(null, 0, TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - equalSince)));
        }
    }

    private void pause(long millis) {
        long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        do {
            proceed();
            try {
                Thread.sleep(CHECK_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CancellationException("Interrupted");
            }
        } while (System.nanoTime() < until);
    }
}
