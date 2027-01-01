package io.laminarplatform.connector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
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
            return WorkUnitResult.builder()
                    .outcome(failure == null ? WorkUnitOutcome.SUCCESS : WorkUnitOutcome.FAILED)
                    .failureReason(failure == null ? null : failure.toString())
                    .opsIssued((int) opsIssued)
                    .opsCompleted((int) (opsIssued - opsThrottled))
                    .throttleSignalReceived(opsThrottled > 0)
                    .build();
        }
    }

    private static final long MAX_BACKOFF_MS = 1_000;
    private static final long LIMIT_CHECK_MS = 10;
    /** A copy fails on throttling only after no item anywhere has been accepted for this long. */
    static final long DEFAULT_STALL_NANOS = TimeUnit.MINUTES.toNanos(2);

    private final Iterator<T> source;
    private final int batchSize;
    private final BatchWriter<T> writer;
    private final RateController controller;
    private final int maxAttemptsPerBatch;
    private final Function<T, String> keyOf;
    private final CursorListener cursorListener;
    private final long stallNanos;

    // Pacing below one worker: concurrency 1 can still outrun a small target (one BatchWriteItem
    // every 10 ms is 2,500 items/s). Only at concurrency 1; above it the controller's concurrency
    // is the control (pacing 16 writers starved a 10,000 WCU table to 121/s). A throttle doubles
    // the gap between writes, at most once per round trip; an accepted write shrinks it by 1/8
    // (at 1/32 a burst took seconds to recover from).
    private static final long MIN_PACE_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    private static final long MAX_PACE_NANOS = TimeUnit.SECONDS.toNanos(1);
    private final Object pace = new Object();
    private long paceNanos;
    private long nextSlotNanos;
    private long lastDoubledNanos;
    private final AtomicLong lastProgressNanos = new AtomicLong(System.nanoTime());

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
            int maxAttemptsPerBatch, Function<T, String> keyOf, CursorListener cursorListener, long stallNanos) {
        this.source = source;
        this.batchSize = batchSize;
        this.writer = writer;
        this.controller = controller;
        this.maxAttemptsPerBatch = maxAttemptsPerBatch;
        this.keyOf = keyOf;
        this.cursorListener = cursorListener;
        this.stallNanos = stallNanos;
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
        return run(source, batchSize, writer, controller, maxAttemptsPerBatch, keyOf, cursorListener,
                DEFAULT_STALL_NANOS);
    }

    static <T> Result run(Iterator<T> source, int batchSize, BatchWriter<T> writer, RateController controller,
            int maxAttemptsPerBatch, Function<T, String> keyOf, CursorListener cursorListener, long stallNanos) {
        boolean tracked = keyOf != null && cursorListener != null;
        return new AdaptiveBatchPump<>(source, batchSize, writer, controller, maxAttemptsPerBatch,
                tracked ? keyOf : null, tracked ? cursorListener : null, stallNanos).run();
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
            } catch (Throwable e) {
                // Errors too (OutOfMemoryError, NoClassDefFoundError): a worker that dies unrecorded
                // loses its batch while the copy reports success.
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
                // After acquire: only threads allowed to write book a slot. Booked before it, the
                // maxConcurrency idle threads each held one, a whole gap apart, far into the future.
                awaitSlot();
                start = System.nanoTime();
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
            if (accepted > 0) {
                lastProgressNanos.set(System.nanoTime());
            }
            if (throttled) {
                opsThrottled.incrementAndGet();
            }
            adjustPace(throttled, System.nanoTime() - start);
            controller.onOp(new RateController.OpSample(accepted, latencyMs, throttled));

            pending = rejected;
            if (!pending.isEmpty()) {
                // Throttling only slows a copy that is still moving; it fails once the whole copy has stalled.
                long stalledFor = System.nanoTime() - lastProgressNanos.get();
                if (attempt >= maxAttemptsPerBatch && stalledFor >= stallNanos) {
                    throw new IllegalStateException("Target still throttling " + pending.size() + " items after "
                            + attempt + " attempts and " + TimeUnit.NANOSECONDS.toSeconds(stalledFor)
                            + " s with no item accepted");
                }
                // Full jitter, so workers throttled together do not retry together.
                long ceilingMs = Math.min(MAX_BACKOFF_MS, 10L << Math.min(attempt, 7));
                Thread.sleep(ThreadLocalRandom.current().nextLong(ceilingMs + 1));
            }
        }
    }

    private void awaitSlot() throws InterruptedException {
        long waitNanos;
        synchronized (pace) {
            long now = System.nanoTime();
            long slot = Math.max(now, nextSlotNanos);
            nextSlotNanos = slot + paceNanos;
            waitNanos = slot - now;
        }
        if (waitNanos > 0) {
            TimeUnit.NANOSECONDS.sleep(waitNanos);
        }
    }

    private void adjustPace(boolean throttled, long roundTripNanos) {
        synchronized (pace) {
            long now = System.nanoTime();
            if (controller.concurrency() > 1) {
                paceNanos = 0;
            } else if (!throttled) {
                paceNanos = paceNanos < MIN_PACE_NANOS ? 0 : paceNanos - paceNanos / 8;
            } else if (now - lastDoubledNanos >= Math.max(roundTripNanos, paceNanos)) {
                paceNanos = Math.min(MAX_PACE_NANOS, Math.max(MIN_PACE_NANOS, paceNanos * 2));
                lastDoubledNanos = now;
            }
        }
    }

    private void acquire() throws InterruptedException {
        synchronized (gate) {
            while (true) {
                if (controller.cancelled()) {
                    throw new CancellationException("Cancelled");
                }
                if (inFlight < controller.concurrency()) {
                    break;
                }
                // Timed wait: the limit can rise without any write finishing.
                gate.wait(LIMIT_CHECK_MS);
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
