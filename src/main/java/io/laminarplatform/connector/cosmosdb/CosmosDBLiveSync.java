package io.laminarplatform.connector.cosmosdb;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.StreamSupport;

import com.azure.cosmos.CosmosAsyncClient;
import com.azure.cosmos.CosmosAsyncContainer;
import com.azure.cosmos.CosmosException;
import com.azure.cosmos.models.CosmosChangeFeedRequestOptions;
import com.azure.cosmos.models.CosmosContainerProperties;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.FeedRange;
import com.azure.cosmos.models.FeedResponse;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.SyncStatus;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.Validate;
import org.apache.commons.lang3.exception.ExceptionUtils;

/**
 * Keeps containers equal while the source is written to, from the change feed that every container has. It brings each
 * item as it is now, and does not tell of deletions. So for the cutover the keys of both sides are compared, and what
 * the source no longer has is deleted.
 */
@Slf4j
@RequiredArgsConstructor
final class CosmosDBLiveSync {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<Map<String, Position>> CURSOR = new TypeReference<>() {
    };
    private static final int PAGE_ITEMS = 100;
    /** So that one busy container does not hold up the others. */
    private static final int PAGES_IN_TURN = 50;
    private static final long IDLE_MS = 500;
    private static final long QUIET_MS = 2_000;
    private static final long RETRY_MS = 1_000;
    private static final long RETRY_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();
    /** While the source is busy there are always more changes, and the cutover must not wait for an end. */
    private static final long CATCH_UP_LIMIT_NANOS = Duration.ofSeconds(30).toNanos();
    private static final long REPORT_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    /** No answer, timeout, gone, conflict with another write, too many requests, unavailable. */
    private static final List<Integer> PASSING = List.of(0, 408, 410, 429, 449, 503);

    private final Supplier<CosmosAsyncClient> source;
    private final String sourceDatabase;
    private final Supplier<CosmosAsyncClient> dest;
    private final String destDatabase;
    private final List<String> tables;
    private final DispatchParams params;

    private Map<String, Position> positions = new HashMap<>();
    /** Everything written to a container before this is on the destination. */
    private final Map<String, Long> caughtUp = new HashMap<>();
    private long lastReport;
    private long lastSuccess = System.nanoTime();

    /** Where a container's feed goes on. rid: a container that is created again has another. */
    private record Position(String rid, String token) {
    }

    private record Pair(String table, String rid, CosmosItems source, CosmosItems dest) {
    }

    void start() {
        try (CosmosAsyncClient src = source.get(); CosmosAsyncClient dst = dest.get()) {
            for (String table : tables) {
                CosmosAsyncContainer from = src.getDatabase(sourceDatabase).getContainer(table);
                CosmosAsyncContainer to = dst.getDatabase(destDatabase).getContainer(table);
                CosmosContainerProperties here = properties(from, "source");
                CosmosContainerProperties there = properties(to, "destination");
                Validate.validState(here.getPartitionKeyDefinition().getPaths().equals(there.getPartitionKeyDefinition().getPaths()),
                        "Container %s has another partition key on the destination", table);
                // Items come in another order than they were written in, and the one that had a value before may still have it.
                Validate.validState(there.getUniqueKeyPolicy() == null || there.getUniqueKeyPolicy().getUniqueKeys().isEmpty(),
                        "Container %s has unique keys on the destination, which a live sync cannot keep to", table);
                Validate.validState(to.queryItems("SELECT TOP 1 c.id FROM c", new CosmosQueryRequestOptions(), ObjectNode.class).blockFirst() == null,
                        "Container %s is not empty on the destination", table);
                CosmosChangeFeedRequestOptions now = CosmosChangeFeedRequestOptions.createForProcessingFromNow(FeedRange.forFullRange());
                positions.put(table, new Position(here.getResourceId(),
                        from.queryChangeFeed(now, ObjectNode.class).byPage().blockLast().getContinuationToken()));
            }
            reportPosition();
        }
    }

    private static CosmosContainerProperties properties(CosmosAsyncContainer container, String side) {
        try {
            return container.read().block().getProperties();
        } catch (CosmosException e) {
            throw new IllegalStateException("Cannot use container " + container.getId() + " on the " + side + ": " + e.getShortMessage(), e);
        }
    }

    void follow(boolean cutover) {
        if (params.getResumeAfter() != null) {
            try {
                positions = new HashMap<>(JSON.readValue(params.getResumeAfter(), CURSOR));
            } catch (JsonProcessingException e) {
                throw new UncheckedIOException(e);
            }
        }
        while (true) {
            try (CosmosAsyncClient src = source.get(); CosmosAsyncClient dst = dest.get()) {
                List<Pair> pairs = tables.stream().map(table -> pair(src, dst, table)).toList();
                if (cutover) {
                    cutOver(pairs);
                    return;
                }
                while (true) {
                    if (applyInTurn(pairs) == 0) {
                        pause(IDLE_MS);
                    }
                }
            } catch (RuntimeException e) {
                CosmosException cause = ExceptionUtils.throwableOfType(e, CosmosException.class);
                if (cause == null || !PASSING.contains(cause.getStatusCode()) || System.nanoTime() - lastSuccess > RETRY_LIMIT_NANOS) {
                    throw e;
                }
                log.warn("Live sync of {} connects again: {}", tables, cause.getShortMessage());
            }
            pause(RETRY_MS);
        }
    }

    private Pair pair(CosmosAsyncClient src, CosmosAsyncClient dst, String table) {
        CosmosAsyncContainer from = src.getDatabase(sourceDatabase).getContainer(table);
        CosmosContainerProperties here = properties(from, "source");
        return new Pair(table, here.getResourceId(), new CosmosItems(from, here.getPartitionKeyDefinition()),
                CosmosItems.in(dst.getDatabase(destDatabase).getContainer(table)));
    }

    private void cutOver(List<Pair> pairs) {
        long began = System.nanoTime();
        while (applyInTurn(pairs) > 0) {
            Validate.validState(System.nanoTime() - began < CATCH_UP_LIMIT_NANOS, "There are still more changes to apply. Stop the writes, wait until the sync is not far behind and cut over again.");
        }
        pairs.forEach(this::deleteGone);
        pause(QUIET_MS);
        Validate.validState(applyInTurn(pairs) == 0, "The source was written to after the cutover began. Stop the writes and cut over again.");
        reportPosition();
    }

    /** Returns how many changes there were. */
    private long applyInTurn(List<Pair> pairs) {
        long changes = 0;
        for (Pair pair : pairs) {
            changes += apply(pair);
        }
        lastSuccess = System.nanoTime();
        return changes;
    }

    private long apply(Pair pair) {
        long began = System.nanoTime();
        Position position = positions.get(pair.table());
        // All items come again if it is not known where to go on. That is slow, but never wrong.
        CosmosChangeFeedRequestOptions after = position != null && position.rid().equals(pair.rid())
                ? CosmosChangeFeedRequestOptions.createForProcessingFromContinuation(position.token())
                : CosmosChangeFeedRequestOptions.createForProcessingFromBeginning(FeedRange.forFullRange());
        long changes = 0;
        long oldestMs = 0;
        int pages = 0;
        for (FeedResponse<ObjectNode> page : pair.source().container().queryChangeFeed(after.setMaxItemCount(PAGE_ITEMS), ObjectNode.class)
                .byPage().toIterable(1)) {
            // Changes come in the order of their time, so what is still to come is no older.
            long writtenAt = page.getResults().isEmpty() ? System.currentTimeMillis()
                    : TimeUnit.SECONDS.toMillis(page.getResults().get(page.getResults().size() - 1).path("_ts").asLong());
            for (List<ObjectNode> left = page.getResults(); !left.isEmpty(); left = pair.dest().upsert(left)) {
                proceed();
            }
            changes += page.getResults().size();
            oldestMs = Math.max(oldestMs, System.currentTimeMillis() - writtenAt);
            positions.put(pair.table(), new Position(pair.rid(), page.getContinuationToken()));
            proceed();
            if (++pages == PAGES_IN_TURN) {
                caughtUp.put(pair.table(), System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(oldestMs));
                return changes;
            }
        }
        caughtUp.put(pair.table(), began);
        return changes;
    }

    /** shortcut: 8 bytes in memory for each item of the source, compare by ranges of the partition key if that is ever too much. */
    private void deleteGone(Pair pair) {
        long[] here = StreamSupport.stream(pair.source().keys().spliterator(), false).peek(key -> proceed())
                .mapToLong(CosmosDBLiveSync::hash).sorted().toArray();
        List<ObjectNode> gone = new ArrayList<>();
        for (ObjectNode key : pair.dest().keys()) {
            if (Arrays.binarySearch(here, hash(key)) < 0) {
                gone.add(key);
            }
            if (gone.size() == PAGE_ITEMS) {
                pair.dest().deleteUnlessIn(pair.source(), gone);
                gone.clear();
            }
            proceed();
        }
        pair.dest().deleteUnlessIn(pair.source(), gone);
    }

    private static long hash(ObjectNode key) {
        return UUID.nameUUIDFromBytes(key.toString().getBytes(StandardCharsets.UTF_8)).getMostSignificantBits();
    }

    private void proceed() {
        if (params.controller().cancelled()) {
            reportPosition();
            throw new CancellationException("Cancelled");
        }
        if (System.nanoTime() - lastReport > REPORT_INTERVAL_NANOS) {
            lastReport = System.nanoTime();
            reportPosition();
            if (params.getSyncListener() != null && caughtUp.size() == tables.size()) {
                long behind = System.nanoTime() - caughtUp.values().stream().mapToLong(Long::longValue).min().orElseThrow();
                params.getSyncListener().accept(new SyncStatus(null, 0, TimeUnit.NANOSECONDS.toSeconds(behind)));
            }
        }
    }

    private void reportPosition() {
        if (params.getCursorListener() != null) {
            try {
                params.getCursorListener().advanced(JSON.writeValueAsString(positions), 0);
            } catch (JsonProcessingException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private void pause(long millis) {
        proceed();
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted");
        }
    }
}
