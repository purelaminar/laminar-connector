package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.spi.WorkUnitOutcome;

class AdaptiveBatchPumpTest {

    /** Concurrency drops from 8 to 2 after the first 20 writes. */
    private static class SteppingController implements RateController {
        private final AtomicInteger ops = new AtomicInteger();

        @Override
        public int concurrency() {
            return ops.get() < 20 ? 8 : 2;
        }

        @Override
        public int maxConcurrency() {
            return 8;
        }

        @Override
        public void onOp(OpSample sample) {
            ops.incrementAndGet();
        }
    }

    @Test
    void writesEveryItemOnceRetriesThrottlesAndRespectsTheChangingLimit() {
        List<Integer> items = IntStream.range(0, 1000).boxed().toList();
        List<Integer> written = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        List<Integer> inFlightAfterStep = Collections.synchronizedList(new ArrayList<>());
        SteppingController controller = new SteppingController();

        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(items.iterator(), 25, batch -> {
            int now = inFlight.incrementAndGet();
            if (controller.ops.get() >= 30) {
                inFlightAfterStep.add(now);
            }
            try {
                Thread.sleep(2);
                int call = calls.incrementAndGet();
                if (call % 7 == 0) {
                    throw new AdaptiveBatchPump.Throttled(new RuntimeException("throttled"));
                }
                if (call % 5 == 0 && batch.size() > 10) { // a partial accept needs more than 10 items
                    written.addAll(batch.subList(0, 10));
                    return batch.subList(10, batch.size());
                }
                written.addAll(batch);
                return List.of();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            } finally {
                inFlight.decrementAndGet();
            }
        }, controller, 20);

        assertThat(result.getFailure()).isNull();
        assertThat(written).hasSize(1000).doesNotHaveDuplicates();
        assertThat(result.getItemsWritten()).isEqualTo(1000);
        assertThat(result.getOpsThrottled()).isPositive();
        assertThat(inFlightAfterStep).isNotEmpty().allMatch(n -> n <= 2);
    }

    @Test
    void stopsAtTheNextBatchWhenCancelled() {
        AtomicInteger written = new AtomicInteger();
        RateController controller = new SteppingController() {
            @Override
            public boolean cancelled() {
                return written.get() >= 10;
            }
        };

        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 1000).boxed().iterator(), 1, batch -> {
            written.incrementAndGet();
            return List.of();
        }, controller, 3);

        assertThat(result.getFailure()).isInstanceOf(CancellationException.class);
        assertThat(written.get()).isBetween(10, 10 + controller.maxConcurrency());
    }

    @Test
    void stopsOnANonThrottleFailure() {
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 500).boxed().iterator(), 25,
                batch -> {
                    throw new IllegalArgumentException("bad item");
                }, RateController.fixed(4), 5);

        assertThat(result.getFailure()).hasMessage("bad item");
        assertThat(result.getItemsWritten()).isZero();
    }

    @Test
    void anErrorInOneWorkerFailsTheCopyInsteadOfLosingItsBatch() {
        AtomicBoolean thrown = new AtomicBoolean();
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 1000).boxed().iterator(), 25,
                batch -> {
                    if (thrown.compareAndSet(false, true)) {
                        throw new OutOfMemoryError("simulated");
                    }
                    return List.of();
                }, RateController.fixed(4), 5);

        assertThat(result.toWorkUnitResult().getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(result.getFailure()).isInstanceOf(OutOfMemoryError.class);
    }

    @Test
    void aSourceReadFailureFailsTheCopyInsteadOfEndingQuietly() {
        java.util.Iterator<Integer> source = new java.util.Iterator<>() {
            private int next;

            @Override
            public boolean hasNext() {
                if (next == 100) {
                    throw new IllegalStateException("source connection lost");
                }
                return true;
            }

            @Override
            public Integer next() {
                return next++;
            }
        };
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(source, 25, batch -> List.of(),
                RateController.fixed(4), 5);

        assertThat(result.getFailure()).hasMessage("source connection lost");
    }

    @Test
    void theCursorOnlyAdvancesOverAContiguousRunOfWrittenBatches() {
        CountDownLatch laterBatchesWritten = new CountDownLatch(2);
        List<String> cursors = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<List<String>> seenWhileFirstBatchWasInFlight = new AtomicReference<>();

        // Batch 0 (items 0-9) finishes last: batches 1 and 2 are written while it is in flight.
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 30).boxed().iterator(), 10, batch -> {
            if (batch.get(0) == 0) {
                try {
                    assertThat(laterBatchesWritten.await(5, TimeUnit.SECONDS)).isTrue();
                    Thread.sleep(50); // let batches 1 and 2 report back
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                seenWhileFirstBatchWasInFlight.set(List.copyOf(cursors));
            } else {
                laterBatchesWritten.countDown();
            }
            return List.of();
        }, RateController.fixed(3), 1, i -> "k" + i, (cursor, covered) -> cursors.add(cursor + "@" + covered));

        assertThat(result.getFailure()).isNull();
        assertThat(seenWhileFirstBatchWasInFlight.get()).isEmpty();
        assertThat(cursors).containsExactly("k29@30");
    }

    @Test
    void aCopyStoppedMidwayAndResumedFromItsCursorLosesNoItems() {
        Set<Integer> destination = ConcurrentHashMap.newKeySet();
        AtomicReference<String> cursor = new AtomicReference<>();
        AdaptiveBatchPump.BatchWriter<Integer> crashesAt500 = batch -> {
            try {
                if (batch.get(0) == 500) {
                    Thread.sleep(30); // later batches finish while this one is still in flight
                    throw new IllegalStateException("process died");
                }
                Thread.sleep(ThreadLocalRandom.current().nextInt(3)); // completions out of order
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            destination.addAll(batch);
            return List.of();
        };

        AdaptiveBatchPump.Result crashed = AdaptiveBatchPump.run(IntStream.range(0, 1000).boxed().iterator(), 25,
                crashesAt500, RateController.fixed(8), 1, String::valueOf, (c, n) -> cursor.set(c));

        assertThat(crashed.getFailure()).hasMessage("process died");
        int after = Integer.parseInt(cursor.get());
        assertThat(after).isLessThan(500);
        assertThat(destination).containsAll(IntStream.rangeClosed(0, after).boxed().toList());

        AdaptiveBatchPump.Result resumed = AdaptiveBatchPump.run(IntStream.range(after + 1, 1000).boxed().iterator(), 25,
                batch -> {
                    destination.addAll(batch);
                    return List.of();
                }, RateController.fixed(8), 1, String::valueOf, (c, n) -> cursor.set(c));

        assertThat(resumed.getFailure()).isNull();
        assertThat(destination).containsExactlyInAnyOrderElementsOf(IntStream.range(0, 1000).boxed().toList());
        assertThat(cursor.get()).isEqualTo("999");
    }

    @Test
    void heavyThrottlingSlowsACopyButDoesNotFailItWhileItProgresses() {
        Set<Integer> destination = ConcurrentHashMap.newKeySet();
        // The target accepts 5 of every 25, far past maxAttemptsPerBatch = 2, yet keeps the copy moving.
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 500).boxed().iterator(), 25,
                batch -> {
                    destination.addAll(batch.subList(0, Math.min(5, batch.size())));
                    return batch.subList(Math.min(5, batch.size()), batch.size());
                }, RateController.fixed(4), 2);

        assertThat(result.getFailure()).isNull();
        assertThat(destination).hasSize(500);
        assertThat(result.getOpsThrottled()).isPositive();
    }

    @Test
    void failsOnceNoItemHasBeenAcceptedForTheStallWindow() {
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 500).boxed().iterator(), 25,
                batch -> {
                    throw new AdaptiveBatchPump.Throttled(new RuntimeException("throttled"));
                }, RateController.fixed(4), 3, null, null, TimeUnit.MILLISECONDS.toNanos(300));

        assertThat(result.getFailure()).hasMessageContaining("with no item accepted");
        assertThat(result.getItemsWritten()).isZero();
    }

    @Test
    void pacesBelowOneWorkerSoASmallTargetIsNotMostlyThrottled() {
        // A token bucket of 400 items/s (16 batches/s): one instant worker would send hundreds.
        long start = System.nanoTime();
        double[] tokens = {25};
        long[] last = {start};
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 1000).boxed().iterator(), 25,
                batch -> {
                    synchronized (tokens) {
                        long now = System.nanoTime();
                        tokens[0] = Math.min(25, tokens[0] + (now - last[0]) * 400 / 1e9);
                        last[0] = now;
                        int accept = (int) Math.min(batch.size(), tokens[0]);
                        tokens[0] -= accept;
                        return batch.subList(accept, batch.size());
                    }
                }, RateController.fixed(1), 2);

        double throttleRate = (double) result.getOpsThrottled() / result.getOpsIssued();
        assertThat(result.getFailure()).isNull();
        assertThat(result.getItemsWritten()).isEqualTo(1000);
        assertThat(throttleRate).isLessThan(0.5);
    }

    @Test
    void aThrottleBurstAtOneWriterDoesNotLeaveTheCopyCrawlingAfterwards() {
        // The 10,000 WCU max-rate cell: the pump runs maxConcurrency threads, and while concurrency was 1
        // every idle thread booked a pacing slot, so a burst that grew the gap left slots booked ~25 s
        // ahead; adaptive ran at 368/s against 1,136. Here the target rejects everything for 400 ms,
        // then takes all it gets.
        long start = System.nanoTime();
        RateController oneOf64 = new RateController() {
            @Override
            public int concurrency() {
                return 1;
            }

            @Override
            public int maxConcurrency() {
                return 64;
            }

            @Override
            public void onOp(OpSample sample) {
            }
        };
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 4000).boxed().iterator(), 25,
                batch -> {
                    try {
                        Thread.sleep(9);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    if (System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(400)) {
                        throw new AdaptiveBatchPump.Throttled(new RuntimeException("throttled"));
                    }
                    return List.of();
                }, oneOf64, 1000);
        double seconds = (System.nanoTime() - start) / 1e9;

        assertThat(result.getFailure()).isNull();
        assertThat(result.getItemsWritten()).isEqualTo(4000);
        // ~3 s alone, ~4 s with the whole suite running; 11.9 s when idle threads booked slots.
        assertThat(seconds).as("seconds").isLessThan(7);
    }

    @Test
    void manyWritersThrottledTogetherStillRunNearTheTargetsCapacity() {
        // 16 writers with a 10 ms round trip against 2,000 items/s: pacing must not starve the copy
        // (seen at 10,000 WCU: 121/s when 16 writers shared one pacing gap).
        double[] tokens = {50};
        long[] last = {System.nanoTime()};
        long start = System.nanoTime();
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(IntStream.range(0, 6000).boxed().iterator(), 25,
                batch -> {
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    synchronized (tokens) {
                        long now = System.nanoTime();
                        tokens[0] = Math.min(50, tokens[0] + (now - last[0]) * 2000 / 1e9);
                        last[0] = now;
                        int accept = (int) Math.min(batch.size(), tokens[0]);
                        tokens[0] -= accept;
                        return batch.subList(accept, batch.size());
                    }
                }, RateController.fixed(16), 2);
        double itemsPerSec = 6000 / ((System.nanoTime() - start) / 1e9);

        assertThat(result.getFailure()).isNull();
        assertThat(result.getItemsWritten()).isEqualTo(6000);
        assertThat(itemsPerSec).as("items/s").isGreaterThan(1200);
    }
}
