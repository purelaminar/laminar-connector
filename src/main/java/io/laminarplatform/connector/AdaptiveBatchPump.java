package io.laminarplatform.connector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import io.laminarplatform.connector.spi.WorkUnitOutcome;
import lombok.Builder;
import lombok.Value;

/**
 * Writes items to a target in batches, keeping at most RateController.concurrency() writes in
 * flight. The limit is re-read before every write, so the engine can raise or lower it mid-run.
 * Throttled items are retried with backoff; any other failure stops the pump.
 */
public final class AdaptiveBatchPump<T> {

    /** Writes one batch and returns the items the target did not accept. */
    @FunctionalInterface
    public interface BatchWriter<T> {
        List<T> write(List<T> batch);
    }

    /**
     * Told when the durable low-water mark advances: every item up to and including the one whose
     * key is cursor has been written, and itemsCovered items were read up to it in this run. A
     * copy restarted after cursor rewrites nothing before it.
     */
    @FunctionalInterface
    public interface CursorListener {
        void advanced(String cursor, long itemsCovered);
    }

    /** Thrown by a BatchWriter when the target rejected the whole batch for capacity. */
    public static final class Throttled extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public Throttled(Throwable cause) {
            super(cause);
        }
    }

    @Value
    @Builder
    public static class Result {
        long itemsWritten;
        long opsIssued;
        long opsThrottled;
        Throwable failure;

        /** How every connector reports a finished COPY. */
        public WorkUnitResult toWorkUnitResult() {
            if (failure != null) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason(failure.getMessage())
                        .opsIssued((int) opsIssued).build();
            }
            return WorkUnitResult.builder()
                    .outcome(WorkUnitOutcome.SUCCESS)
                    .opsIssued((int) opsIssued)
                    .opsCompleted((int) (opsIssued - opsThrottled))
                    .throttleSignalReceived(opsThrottled > 0)
                    .build();
        }
    }

    private static final long MAX_BACKOFF_MS = 1_000;

    private final Iterator<T> source;
    private final int batchSize;
    private final BatchWriter<T> writer;
    private final RateController controller;
    private final int maxAttemptsPerBatch;
    private final Function<T, String> keyOf;
    private final CursorListener cursorListener;

    // Batches are numbered in read order; written ones wait here until every earlier one is.
    private final Map<Long, Batch<T>> writtenAhead = new HashMap<>();
    private long nextSeq;
    private long lowWaterSeq;
    private long itemsCovered;

    private final Object gate = new Object();
    private int inFlight;
    private final AtomicLong itemsWritten = new AtomicLong();
    private final AtomicLong opsIssued = new AtomicLong();
    private final AtomicLong opsThrottled = new AtomicLong();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    private AdaptiveBatchPump(Iterator<T> source, int batchSize, BatchWriter<T> writer, RateController controller,
            int maxAttemptsPerBatch, Function<T, String> keyOf, CursorListener cursorListener) {
        this.source = source;
        this.batchSize = batchSize;
        this.writer = writer;
        this.controller = controller;
        this.maxAttemptsPerBatch = maxAttemptsPerBatch;
        this.keyOf = keyOf;
        this.cursorListener = cursorListener;
    }

    public static <T> Result run(Iterator<T> source, int batchSize, BatchWriter<T> writer, RateController controller,
            int maxAttemptsPerBatch) {
        return run(source, batchSize, writer, controller, maxAttemptsPerBatch, null, null);
    }

    /**
     * As run, and reports a resume cursor to cursorListener. The source must yield items in an
     * order a restart can resume from (keyOf(item) names the position after item; null when an
     * item's position cannot be encoded, which leaves the cursor where it was).
     */
    public static <T> Result run(Iterator<T> source, int batchSize, BatchWriter<T> writer, RateController controller,
            int maxAttemptsPerBatch, Function<T, String> keyOf, CursorListener cursorListener) {
        boolean tracked = keyOf != null && cursorListener != null;
        return new AdaptiveBatchPump<>(source, batchSize, writer, controller, maxAttemptsPerBatch,
                tracked ? keyOf : null, tracked ? cursorListener : null).run();
    }

    private record Batch<T>(long seq, List<T> items, String lastKey) {
    }

    private Result run() {
        int workers = Math.max(1, controller.maxConcurrency());
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            for (int i = 0; i < workers; i++) {
                pool.execute(this::workerLoop);
            }
            pool.shutdown();
            while (!pool.awaitTermination(1, TimeUnit.SECONDS)) {
                // keep waiting: workers exit once the source is drained or a failure is recorded
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure.compareAndSet(null, e);
            pool.shutdownNow();
        }
        return Result.builder()
                .itemsWritten(itemsWritten.get())
                .opsIssued(opsIssued.get())
                .opsThrottled(opsThrottled.get())
                .failure(failure.get())
                .build();
    }

    private void workerLoop() {
        while (failure.get() == null) {
            try {
                // Inside the try: a source read failure must fail the copy, not end a worker silently.
                Batch<T> batch = nextBatch();
                if (batch.items().isEmpty()) {
                    return;
                }
                writeUntilAccepted(batch.items());
                markWritten(batch);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failure.compareAndSet(null, e);
            } catch (RuntimeException e) {
                failure.compareAndSet(null, e);
            }
        }
    }

    private Batch<T> nextBatch() {
        synchronized (source) {
            List<T> batch = new ArrayList<>(batchSize);
            while (batch.size() < batchSize && source.hasNext()) {
                batch.add(source.next());
            }
            if (keyOf == null || batch.isEmpty()) {
                return new Batch<>(0, batch, null);
            }
            return new Batch<>(nextSeq++, batch, keyOf.apply(batch.get(batch.size() - 1)));
        }
    }

    /** Advances the cursor over the contiguous run of written batches; writes finish out of order. */
    private void markWritten(Batch<T> batch) {
        if (keyOf == null) {
            return;
        }
        String cursor = null;
        long covered = 0;
        synchronized (writtenAhead) {
            writtenAhead.put(batch.seq(), batch);
            for (Batch<T> next; (next = writtenAhead.remove(lowWaterSeq)) != null; lowWaterSeq++) {
                itemsCovered += next.items().size();
                if (next.lastKey() != null) {
                    cursor = next.lastKey();
                    covered = itemsCovered;
                }
            }
            if (cursor != null) {
                // Under the lock, so the listener never sees the cursor move backwards.
                cursorListener.advanced(cursor, covered);
            }
        }
    }

    private void writeUntilAccepted(List<T> batch) throws InterruptedException {
        List<T> pending = batch;
        for (int attempt = 1; !pending.isEmpty(); attempt++) {
            acquire();
            long start = System.nanoTime();
            List<T> rejected;
            boolean throttled;
            try {
                rejected = writer.write(pending);
                throttled = !rejected.isEmpty();
            } catch (Throttled e) {
                rejected = pending;
                throttled = true;
            } finally {
                release();
            }
            double latencyMs = (System.nanoTime() - start) / 1_000_000.0;
            int accepted = pending.size() - rejected.size();

            opsIssued.incrementAndGet();
            itemsWritten.addAndGet(accepted);
            if (throttled) {
                opsThrottled.incrementAndGet();
            }
            controller.onOp(new RateController.OpSample(accepted, latencyMs, throttled));

            pending = rejected;
            if (!pending.isEmpty()) {
                if (attempt >= maxAttemptsPerBatch) {
                    throw new IllegalStateException(
                            "Target still throttling " + pending.size() + " items after " + attempt + " attempts");
                }
                Thread.sleep(Math.min(MAX_BACKOFF_MS, 10L << Math.min(attempt, 7)));
            }
        }
    }

    private void acquire() throws InterruptedException {
        synchronized (gate) {
            while (inFlight >= controller.concurrency()) {
                // Timed wait: the limit can rise without any write finishing.
                gate.wait(10);
            }
            inFlight++;
        }
    }

    private void release() {
        synchronized (gate) {
            inFlight--;
            gate.notifyAll();
        }
    }
}
