package io.laminarplatform.connector.dynamodb;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.SyncStatus;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.Validate;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamResponse;
import software.amazon.awssdk.services.dynamodb.model.ExpiredIteratorException;
import software.amazon.awssdk.services.dynamodb.model.GetRecordsResponse;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.LimitExceededException;
import software.amazon.awssdk.services.dynamodb.model.OperationType;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.model.Shard;
import software.amazon.awssdk.services.dynamodb.model.ShardIteratorType;
import software.amazon.awssdk.services.dynamodb.model.StreamStatus;
import software.amazon.awssdk.services.dynamodb.model.StreamViewType;
import software.amazon.awssdk.services.dynamodb.model.TableDescription;
import software.amazon.awssdk.services.dynamodb.model.TableStatus;
import software.amazon.awssdk.services.dynamodb.model.TrimmedDataAccessException;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/**
 * Keeps the destination's tables equal to the source's while the source is written to, from DynamoDB Streams. AWS
 * does not remember how far the destination is, so that is reported as a cursor and has to be given back.
 *
 * <p>A stream has many shards. Each ends after some hours, or when its part of the table is split, and has children that
 * go on. An item's changes are in order as long as a shard is read to its end before its children. Every change has
 * the whole item, so reading some of them again does no harm once the later ones are read too.
 *
 * <p>AWS does not say whether a shard was read up to now: an empty answer can also come before more records. So a
 * cutover compares the contents of the tables in the end.
 */
@Slf4j
final class DynamoDBLiveSync {

    private static final int THREADS = 16;
    /**
     * An answer can have 1 MB, so this limits the memory.
     * shortcut: the groups take turns, read them independently if a table with hundreds of busy shards falls behind.
     */
    private static final int SHARDS_AT_ONCE = 32;
    private static final int WRITE_BATCH = 25;
    private static final long REPORT_INTERVAL_MS = 1_000;
    private static final long IDLE_MS = 1_000;
    /** AWS allows 5 reads a second of each shard. */
    private static final long BUSY_MS = 250;
    /** A cutover has read everything when there was nothing more for this long. */
    private static final Duration QUIET = Duration.ofSeconds(5);
    /** How much the clocks of AWS and this server may differ, and how approximate a record's time may be. */
    private static final Duration CLOCKS = Duration.ofMinutes(5);
    private static final Duration LATE_WRITE = Duration.ofSeconds(5);
    /** AWS deletes records after 24 hours. */
    private static final Duration KEPT = Duration.ofHours(23);
    private static final Duration RECONNECT_LIMIT = Duration.ofMinutes(10);
    /** AWS allows few requests for the list of shards, and ended ones are kept for hours. */
    private static final Duration LISTING_INTERVAL = Duration.ofSeconds(5);
    private static final long STOP_WAIT_MS = 5_000;
    private static final long FIRST_RETRY_MS = 50;
    private static final long LAST_RETRY_MS = 5_000;
    private static final int SERVER_ERROR = 500;
    private static final String START_OVER = " The sync has to start over.";
    private static final ObjectMapper JSON = new ObjectMapper();

    private final List<String> tables;
    private final DynamoDbClient source;
    private final DynamoDbStreamsClient streams;
    private final DynamoDbClient dest;
    private final Duration quiet;

    DynamoDBLiveSync(List<String> tables, DynamoDbClient source, DynamoDbStreamsClient streams, DynamoDbClient dest) {
        this(tables, source, streams, dest, QUIET);
    }

    DynamoDBLiveSync(List<String> tables, DynamoDbClient source, DynamoDbStreamsClient streams, DynamoDbClient dest, Duration quiet) {
        Validate.notEmpty(tables, "A live sync needs tableNames");
        this.tables = tables;
        this.source = source;
        this.streams = streams;
        this.dest = dest;
        this.quiet = quiet;
    }

    /**
     * Times are in milliseconds. since: the copies have every change before it. upTo: every change before it is applied.
     * shortcut: has every shard of a large table, save it less often if thousands of shards make the events too large.
     */
    record Cursor(long since, long upTo, Map<String, Stream> tables) {
    }

    /** shards: the last sequence number that was applied, or one of the two below. */
    record Stream(String arn, Map<String, String> shards) {
    }

    private static final String FROM_ITS_START = "";
    private static final String ENDED = "ended";

    private record Key(String table, Map<String, AttributeValue> item) {
    }

    /** How far one shard is. */
    private static final class Reader {
        private final String table;
        private final String arn;
        private final String shard;
        private String position;
        private String iterator;
        /** Everything in it from before this is applied. */
        private Instant upTo;
        private boolean empty;

        Reader(String table, String arn, String shard, String position, Instant upTo) {
            this.table = table;
            this.arn = arn;
            this.shard = shard;
            this.position = position;
            this.upTo = upTo;
        }

        boolean ended() {
            return ENDED.equals(position);
        }
    }

    /** Where the changes start that the copies may miss. Can be repeated until the copies begin. */
    String start() {
        long now = System.currentTimeMillis();
        Map<String, Stream> positions = new LinkedHashMap<>();
        for (String table : tables) {
            TableDescription from = describe(source, table);
            TableDescription to = describe(dest, table);
            requireStream(from);
            Validate.validState(to.tableStatus() == TableStatus.ACTIVE || to.tableStatus() == TableStatus.UPDATING,
                    "Table %s is not ready on the destination: %s", table, to.tableStatusAsString());
            Validate.validState(key(from).equals(key(to)), "Table %s has another primary key on the destination. Source: %s. Destination: %s.",
                    table, key(from), key(to));
            Validate.validState(dest.scan(b -> b.tableName(table).consistentRead(true).limit(1)).items().isEmpty(),
                    "Table %s is not empty on the destination", table);
            Map<String, String> shards = new TreeMap<>();
            // What the ended ones have was written before now, and the copies read consistently.
            shards(from.latestStreamArn()).stream().filter(shard -> shard.sequenceNumberRange().endingSequenceNumber() == null)
                    .forEach(shard -> shards.put(shard.shardId(), FROM_ITS_START));
            Validate.validState(!shards.isEmpty(), "The stream of table %s has no shard yet. Try again in a minute.", table);
            positions.put(table, new Stream(from.latestStreamArn(), shards));
        }
        return toJson(new Cursor(now - CLOCKS.toMillis(), now, positions));
    }

    private static TableDescription describe(DynamoDbClient client, String table) {
        return client.describeTable(b -> b.tableName(table)).table();
    }

    private static void requireStream(TableDescription table) {
        Validate.validState(table.streamSpecification() != null && Boolean.TRUE.equals(table.streamSpecification().streamEnabled())
                && Set.of(StreamViewType.NEW_IMAGE, StreamViewType.NEW_AND_OLD_IMAGES).contains(table.streamSpecification().streamViewType()),
                "Table %s needs a stream on the source, with the view type NEW_IMAGE or NEW_AND_OLD_IMAGES", table.tableName());
    }

    /** Each attribute of the primary key with its role and type. */
    private static Map<String, String> key(TableDescription table) {
        Map<String, String> types = table.attributeDefinitions().stream()
                .collect(Collectors.toMap(AttributeDefinition::attributeName, AttributeDefinition::attributeTypeAsString));
        return new TreeMap<>(table.keySchema().stream().collect(Collectors.toMap(KeySchemaElement::attributeName,
                part -> part.keyTypeAsString() + " " + types.get(part.attributeName()))));
    }

    private List<Shard> shards(String arn) {
        List<Shard> shards = new ArrayList<>();
        DescribeStreamResponse page = null;
        do {
            String after = page == null ? null : page.streamDescription().lastEvaluatedShardId();
            page = streams.describeStream(b -> b.streamArn(arn).exclusiveStartShardId(after));
            Validate.validState(page.streamDescription().streamStatus() == StreamStatus.ENABLED, "The stream of table %s was turned off."
                    + START_OVER, page.streamDescription().tableName());
            shards.addAll(page.streamDescription().shards());
        } while (page.streamDescription().lastEvaluatedShardId() != null);
        return shards;
    }

    private static String toJson(Cursor cursor) {
        try {
            return JSON.writeValueAsString(cursor);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot write the cursor", e);
        }
    }

    private static Cursor parse(String cursor) {
        Validate.validState(cursor != null, "It is not known how far this sync was." + START_OVER);
        try {
            return JSON.readValue(cursor, Cursor.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Unrecognized cursor: " + cursor, e);
        }
    }

    /** Applies changes until cancelled or, for a cutover, until there are none left. Tries again when it has to. */
    void follow(DispatchParams params, boolean cutover) {
        try (Session session = new Session(parse(params.getResumeAfter()), params)) {
            Instant lastAnswer = Instant.now();
            while (true) {
                try {
                    session.requireSameTables();
                    if (cutover) {
                        session.cutOver();
                        return;
                    }
                    while (true) {
                        boolean any = session.round(null);
                        lastAnswer = Instant.now();
                        session.pause(any ? BUSY_MS : IDLE_MS);
                    }
                } catch (SdkException e) {
                    if (!passing(e) || Instant.now().isAfter(lastAnswer.plus(RECONNECT_LIMIT))) {
                        throw e;
                    }
                    log.warn("Live sync of {} tries again: {}", tables, e.getMessage());
                    session.pause(IDLE_MS);
                }
            }
        }
    }

    private static boolean passing(SdkException e) {
        return e instanceof SdkClientException || e instanceof LimitExceededException
                || e instanceof AwsServiceException service && (service.isThrottlingException() || service.statusCode() >= SERVER_ERROR);
    }

    private final class Session implements AutoCloseable {
        private final DispatchParams params;
        private final RateController controller;
        private final Instant since;
        private final Map<String, String> arns = new LinkedHashMap<>();
        /** By shard. An ended one stays until one of its children has ended, as its children may be listed one by one. */
        private final Map<String, Reader> readers = new LinkedHashMap<>();
        private final ExecutorService threads = Executors.newFixedThreadPool(THREADS);
        private long changes;
        private long lastReport;
        private Instant lastNews = Instant.now();
        private Instant nextListing = Instant.EPOCH;

        Session(Cursor cursor, DispatchParams params) {
            this.params = params;
            controller = params.controller();
            since = Instant.ofEpochMilli(cursor.since());
            Instant upTo = Instant.ofEpochMilli(cursor.upTo());
            cursor.tables().forEach((table, stream) -> {
                arns.put(table, stream.arn());
                stream.shards().forEach((shard, position) -> readers.put(shard, new Reader(table, stream.arn(), shard, position, upTo)));
            });
        }

        @Override
        public void close() {
            threads.shutdownNow();
            try { // a write that arrives late could replace a newer one of the next session
                if (!threads.awaitTermination(STOP_WAIT_MS, TimeUnit.MILLISECONDS)) {
                    log.warn("Live sync of {} still has requests that do not stop", tables);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        void requireSameTables() {
            for (String table : tables) {
                TableDescription now = describe(source, table);
                Validate.validState(now.latestStreamArn() != null && now.latestStreamArn().equals(arns.get(table)),
                        "Table %s was created again on the source, or its stream was turned off." + START_OVER, table);
                requireStream(now);
            }
        }

        private void pause(long millis) {
            if (controller.cancelled()) {
                throw new CancellationException("Cancelled");
            }
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CancellationException("Interrupted");
            }
        }

        void cutOver() {
            Instant began = Instant.now();
            lastNews = began;
            while (Instant.now().isBefore(lastNews.plus(quiet))) {
                round(began.plus(LATE_WRITE));
                pause(BUSY_MS);
            }
            for (String table : tables) {
                Future<ContentDigest> ofSource = threads.submit(() -> DynamoDBConnector.digest(source, table));
                Future<ContentDigest> ofDest = threads.submit(() -> DynamoDBConnector.digest(dest, table));
                long differing = ContentDigest.differingItems(await(ofSource), await(ofDest));
                Validate.validState(differing == 0, "At least %s items of table %s are not the same yet. Make sure that nothing writes to"
                        + " either table, and cut over again.", differing, table);
            }
            report();
        }

        /** Reads each shard once and writes what it had. Whether there was anything. lastWrite: fails for a change after it, or is null. */
        boolean round(Instant lastWrite) {
            boolean any = findChildren();
            List<Reader> open = readers.values().stream().filter(reader -> !reader.ended()).toList();
            for (int i = 0; i < open.size(); i += SHARDS_AT_ONCE) {
                any |= apply(open.subList(i, Math.min(i + SHARDS_AT_ONCE, open.size())), lastWrite);
            }
            if (any) {
                lastNews = Instant.now();
            }
            reportIfDue();
            return any;
        }

        private boolean apply(List<Reader> some, Instant lastWrite) {
            Map<Reader, Future<GetRecordsResponse>> answers = new LinkedHashMap<>();
            some.forEach(reader -> answers.put(reader, threads.submit(() -> read(reader))));
            Map<Key, WriteRequest> writes = new LinkedHashMap<>();
            boolean any = false;
            for (Map.Entry<Reader, Future<GetRecordsResponse>> answer : answers.entrySet()) {
                GetRecordsResponse records = await(answer.getValue());
                for (Record each : records.records()) {
                    Instant written = each.dynamodb().approximateCreationDateTime();
                    Validate.validState(lastWrite == null || written.isBefore(lastWrite),
                            "The source was written to after the cutover began. Stop the writes and cut over again.");
                    if (!written.isBefore(since)) {
                        writes.put(new Key(answer.getKey().table, each.dynamodb().keys()), write(each));
                        changes++;
                    }
                }
                any |= !records.records().isEmpty() || records.nextShardIterator() == null;
            }
            write(writes);
            answers.forEach((reader, answer) -> advance(reader, await(answer)));
            return any;
        }

        private static WriteRequest write(Record change) {
            return change.eventName() == OperationType.REMOVE
                    ? WriteRequest.builder().deleteRequest(b -> b.key(change.dynamodb().keys())).build()
                    : WriteRequest.builder().putRequest(b -> b.item(change.dynamodb().newImage())).build();
        }

        private void advance(Reader reader, GetRecordsResponse applied) {
            List<Record> records = applied.records();
            reader.empty = records.isEmpty();
            reader.iterator = applied.nextShardIterator();
            if (reader.empty) {
                reader.upTo = Instant.now();
            } else {
                Record last = records.get(records.size() - 1);
                reader.upTo = last.dynamodb().approximateCreationDateTime();
                reader.position = last.dynamodb().sequenceNumber();
            }
            if (reader.iterator == null) {
                reader.position = ENDED;
                nextListing = Instant.EPOCH;
            }
        }

        private GetRecordsResponse read(Reader reader) {
            Validate.validState(reader.upTo.isAfter(Instant.now().minus(KEPT)), "AWS keeps changes for 24 hours, and the next ones of"
                    + " table %s are older." + START_OVER, reader.table);
            if (reader.iterator == null) {
                reader.iterator = iterator(reader);
            }
            try {
                return streams.getRecords(b -> b.shardIterator(reader.iterator));
            } catch (ExpiredIteratorException e) { // after 15 minutes
                reader.iterator = iterator(reader);
                return streams.getRecords(b -> b.shardIterator(reader.iterator));
            }
        }

        private String iterator(Reader reader) {
            boolean fromStart = reader.position.equals(FROM_ITS_START);
            try {
                return streams.getShardIterator(b -> b.streamArn(reader.arn).shardId(reader.shard)
                        .shardIteratorType(fromStart ? ShardIteratorType.TRIM_HORIZON : ShardIteratorType.AFTER_SEQUENCE_NUMBER)
                        .sequenceNumber(fromStart ? null : reader.position)).shardIterator();
            } catch (TrimmedDataAccessException e) { // the last change it had is gone, but by upTo nothing that came after it is
                return streams.getShardIterator(b -> b.streamArn(reader.arn).shardId(reader.shard)
                        .shardIteratorType(ShardIteratorType.TRIM_HORIZON)).shardIterator();
            }
        }

        /** Whether there are new ones. They go on where an ended shard was. */
        private boolean findChildren() {
            if (readers.values().stream().noneMatch(Reader::ended) || Instant.now().isBefore(nextListing)) {
                return false;
            }
            nextListing = Instant.now().plus(LISTING_INTERVAL);
            boolean any = false;
            for (String arn : readers.values().stream().filter(Reader::ended).map(reader -> reader.arn).distinct().toList()) {
                for (Shard shard : shards(arn)) {
                    Reader parent = shard.parentShardId() == null ? null : readers.get(shard.parentShardId());
                    if (parent != null && parent.ended() && !readers.containsKey(shard.shardId())) {
                        readers.put(shard.shardId(), new Reader(parent.table, arn, shard.shardId(), FROM_ITS_START, parent.upTo));
                        any = true;
                    } else if (parent != null && parent.ended() && readers.get(shard.shardId()).ended()) {
                        readers.remove(shard.parentShardId());
                    }
                }
            }
            return any;
        }

        private void write(Map<Key, WriteRequest> writes) {
            List<Map.Entry<Key, WriteRequest>> all = List.copyOf(writes.entrySet());
            List<Future<Object>> batches = new ArrayList<>();
            for (int i = 0; i < all.size(); i += WRITE_BATCH) {
                Map<String, List<WriteRequest>> batch = new HashMap<>();
                all.subList(i, Math.min(i + WRITE_BATCH, all.size())).forEach(write ->
                        batch.computeIfAbsent(write.getKey().table(), table -> new ArrayList<>()).add(write.getValue()));
                batches.add(threads.submit(() -> write(batch, FIRST_RETRY_MS)));
            }
            SdkException failure = null;
            for (Future<Object> batch : batches) { // all of them, as one that arrives late could replace what the next try writes
                try {
                    await(batch);
                } catch (SdkException e) {
                    failure = e;
                }
            }
            if (failure != null) {
                throw failure;
            }
        }

        /** Waits for as long as the destination has no capacity. */
        private Object write(Map<String, List<WriteRequest>> batch, long firstWait) {
            Map<String, List<WriteRequest>> left = batch;
            for (long wait = firstWait;; wait = Math.min(wait * 2, LAST_RETRY_MS)) {
                try {
                    Map<String, List<WriteRequest>> now = left;
                    left = dest.batchWriteItem(b -> b.requestItems(now)).unprocessedItems();
                } catch (AwsServiceException e) {
                    if (!e.isThrottlingException()) {
                        throw e;
                    }
                }
                if (left.isEmpty()) {
                    return null;
                }
                pause(wait);
            }
        }

        /** Goes on reporting, because a caller may take silence for a failure. */
        private <T> T await(Future<T> future) {
            while (true) {
                try {
                    return future.get(REPORT_INTERVAL_MS, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    pause(0);
                    reportIfDue();
                } catch (ExecutionException e) {
                    throw e.getCause() instanceof RuntimeException cause ? cause : new IllegalStateException(e.getCause());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("Interrupted");
                }
            }
        }

        private void reportIfDue() {
            if (System.currentTimeMillis() - lastReport >= REPORT_INTERVAL_MS) {
                report();
            }
        }

        private void report() {
            Instant now = Instant.now();
            Instant upTo = readers.values().stream().filter(reader -> !reader.ended()).map(reader -> reader.upTo)
                    .min(Comparator.naturalOrder()).orElse(now);
            Map<String, Stream> positions = new LinkedHashMap<>();
            arns.forEach((table, arn) -> positions.put(table, new Stream(arn, new TreeMap<>())));
            readers.values().forEach(reader -> positions.get(reader.table).shards().put(reader.shard, reader.position));
            if (params.getCursorListener() != null) {
                params.getCursorListener().advanced(toJson(new Cursor(since.toEpochMilli(), upTo.toEpochMilli(), positions)), changes);
            }
            if (params.getSyncListener() != null) {
                long behind = readers.values().stream().allMatch(reader -> reader.ended() || reader.empty) ? 0
                        : Math.max(0, Duration.between(upTo, now).toSeconds());
                params.getSyncListener().accept(new SyncStatus(null, 0, behind));
            }
            lastReport = System.currentTimeMillis();
        }
    }
}
