package io.laminarplatform.connector.mongodb;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.WriteConcern;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.SyncStatus;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;

/**
 * Keeps the destination's collections equal to the source's while the source is written to, from a change stream. The
 * source does not remember how far the destination is, so that is reported as a cursor and has to be given back.
 *
 * <p>Every change brings the whole document: as it was written, or for an update as it is by the time it is read. So
 * the destination's documents can be from different times, and two of them can have the same unique value. Then one
 * of them has changed again since, and that change is still to come. Until it does, the document that does not fit is
 * left out, and the cursor stays before its change. See Session.flush.
 */
@Slf4j
final class MongoDBLiveSync {

    private static final int READ_BATCH_CHANGES = 1_000;
    private static final int MAX_PENDING_DOCUMENTS = 500;
    private static final int MAX_PENDING_BYTES = 4_000_000;
    private static final long REPORT_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();
    private static final long FLUSH_INTERVAL_NANOS = Duration.ofMillis(200).toNanos();
    /** How long the source waits for a change before it answers that there is none. */
    private static final long IDLE_MS = 200;
    private static final long RECONNECT_WAIT_MS = 1_000;
    /** A replica set may take minutes to have a primary again. */
    private static final long RECONNECT_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();
    /** MongoDB cannot lock a collection or list its open transactions, so a cutover watches for changes this long. */
    private static final int QUIET_SECONDS = 2;
    /** An idle replica set writes to its log every 10 seconds. */
    private static final long STALLED_NANOS = Duration.ofMinutes(1).toNanos();
    private static final int VERSION_6 = 17; // the wire version of MongoDB 6.0
    private static final int CHANGES_LOST = 286;
    private static final int IMMUTABLE_ID = 66;
    /** The member is no longer the primary, or is stopping. */
    private static final Set<Integer> STEPPED_DOWN = Set.of(91, 189, 10058, 10107, 11600, 11602, 13435, 13436);
    /** What a resume token starts with, before the 16 digits of its time. */
    private static final String TIMESTAMP = "82";
    private static final int TIME_END = 18;
    private static final int HEX = 16;
    private static final String START_OVER = " The sync has to start over.";

    private final List<String> tables;
    private final Supplier<MongoClient> source;
    private final Supplier<MongoClient> dest;
    private final String sourceDatabase;
    private final String destDatabase;
    private long lastAnswer = System.nanoTime();

    MongoDBLiveSync(List<String> tables, Supplier<MongoClient> source, String sourceDatabase, Supplier<MongoClient> dest,
            String destDatabase) {
        Validate.notEmpty(tables, "A live sync needs tableNames");
        this.tables = tables;
        this.source = source;
        this.dest = dest;
        this.sourceDatabase = sourceDatabase;
        this.destDatabase = destDatabase;
    }

    /** collections: see identity(). token: where the change stream goes on. */
    private record Cursor(String collections, String token) {
        static Cursor parse(String cursor) {
            Validate.validState(cursor != null, "It is not known how far this sync was." + START_OVER);
            return new Cursor(StringUtils.substringBefore(cursor, "/"), StringUtils.substringAfter(cursor, "/"));
        }

        @Override
        public String toString() {
            return collections + "/" + token;
        }
    }

    private record Key(String table, BsonValue id) {
    }

    /** document is null for one that was deleted. before: the token of the change before this one. fitsFrom: see Session.waiting. */
    private record Change(RawBsonDocument document, String before, BsonTimestamp fitsFrom) {
    }

    /** Where the changes start that the copies may miss. Can be repeated until the copies begin. */
    String start() {
        try (MongoClient src = source.get(); MongoClient dst = dest.get()) {
            BsonDocument server = hello(src);
            Validate.validState(server.containsKey("setName"), "A live sync needs a replica set on the source, not a standalone"
                    + " server or a sharded cluster");
            Validate.validState(server.getNumber("maxWireVersion").intValue() >= VERSION_6, "A live sync needs MongoDB 6.0 or later"
                    + " on the source");
            requirePrimary(server, "source");
            BsonDocument destServer = hello(dst);
            Validate.validState(!destServer.containsKey("msg"), "A live sync cannot write to a sharded cluster");
            requirePrimary(destServer, "destination");
            MongoDatabase from = src.getDatabase(sourceDatabase);
            MongoDatabase to = dst.getDatabase(destDatabase);
            checkCollections(from, to);
            for (String table : tables) {
                Validate.validState(to.getCollection(table).find().first() == null, "Collection %s is not empty on the destination", table);
            }
            String collections = identity(from);
            try (MongoChangeStreamCursor<ChangeStreamDocument<RawBsonDocument>> changes = changes(from, null)) {
                changes.tryNext(); // the driver has no token before; a change that came meanwhile is already visible to the copies
                String token = tokenOf(changes);
                timeOf(token);
                return new Cursor(collections, token).toString();
            }
        }
    }

    private static BsonDocument hello(MongoClient client) {
        return client.getDatabase("admin").runCommand(new BsonDocument("hello", BsonBoolean.TRUE), BsonDocument.class);
    }

    private static void requirePrimary(BsonDocument server, String side) {
        Validate.validState(server.getBoolean("isWritablePrimary").getValue(), "The %s's host is not the primary of its replica set,"
                + " which is now %s", side, server.getString("primary", new BsonString("unknown")).getValue());
    }

    /** The time of the last change that the source has in its log. */
    private static BsonTimestamp endOfLog(BsonDocument server) {
        return server.getDocument("lastWrite").getDocument("opTime").getTimestamp("ts");
    }

    private void checkCollections(MongoDatabase from, MongoDatabase to) {
        Map<String, BsonDocument> ofSource = collections(from);
        Map<String, BsonDocument> ofDest = collections(to);
        for (String table : tables) {
            BsonDocument src = ofSource.get(table);
            BsonDocument dst = ofDest.getOrDefault(table, src); // the copy creates it
            Validate.validState(src != null, "Collection %s is not on the source", table);
            for (BsonDocument side : List.of(src, dst)) {
                Validate.validState("collection".equals(side.getString("type").getValue()) && !options(side).containsKey("capped"),
                        "%s is a view, a time series or a capped collection, which a live sync cannot follow", table);
            }
            BsonValue collation = collation(options(src));
            Validate.validState(Objects.equals(collation, collation(ofDest.containsKey(table) ? options(dst) : new BsonDocument())),
                    "Collection %s has another collation on the destination. Create it there with the source's.", table);
            Set<BsonDocument> rules = rules(from, table);
            for (BsonDocument rule : rules(to, table)) {
                Validate.validState(rules.contains(rule), "Collection %s has a unique or expiring index on the destination that the"
                        + " source does not have: %s", table, rule.toJson());
            }
        }
    }

    private static Map<String, BsonDocument> collections(MongoDatabase database) {
        Map<String, BsonDocument> collections = new HashMap<>();
        database.listCollections(BsonDocument.class).forEach(each -> collections.put(each.getString("name").getValue(), each));
        return collections;
    }

    private static BsonDocument options(BsonDocument collection) {
        return collection.getDocument("options", new BsonDocument());
    }

    private static BsonValue collation(BsonDocument options) {
        BsonDocument collation = options.getDocument("collation", new BsonDocument()).clone();
        collation.remove("version"); // of the server's library
        return collation;
    }

    /** The indexes that refuse or delete documents, as far as it matters for that. */
    private static Set<BsonDocument> rules(MongoDatabase database, String table) {
        Set<BsonDocument> rules = new HashSet<>();
        for (BsonDocument index : database.getCollection(table).listIndexes(BsonDocument.class)) {
            if (index.containsKey("expireAfterSeconds") || index.getBoolean("unique", BsonBoolean.FALSE).getValue()) {
                BsonDocument rule = new BsonDocument("collation", collation(index));
                for (String part : List.of("key", "unique", "sparse", "partialFilterExpression")) {
                    rule.append(part, index.getOrDefault(part, BsonBoolean.FALSE));
                }
                // The servers may store the same number as different types.
                rule.append("expires", new BsonString(index.containsKey("expireAfterSeconds")
                        ? String.valueOf(index.getNumber("expireAfterSeconds").longValue()) : "never"));
                rules.add(rule);
            }
        }
        return rules;
    }

    /** A collection that is created again, or that is on another cluster, has another UUID, and its changes do not continue these. */
    private String identity(MongoDatabase from) {
        Map<String, BsonDocument> now = collections(from);
        StringBuilder ids = new StringBuilder();
        for (String table : tables) {
            BsonDocument collection = now.get(table);
            ids.append(table).append(collection == null ? null : collection.getDocument("info").get("uuid")).append('\n');
        }
        return UUID.nameUUIDFromBytes(ids.toString().getBytes(StandardCharsets.UTF_8)).toString();
    }

    private MongoChangeStreamCursor<ChangeStreamDocument<RawBsonDocument>> changes(MongoDatabase from, String after) {
        // Without the description of an update, a change is not much larger than its document, which can have the maximum size.
        List<Bson> pipeline = List.of(
                Aggregates.match(Filters.or(Filters.in("ns.coll", tables), Filters.in("to.coll", tables),
                        Filters.in("operationType", "dropDatabase", "invalidate"))),
                Aggregates.project(Projections.include("operationType", "ns", "documentKey", "fullDocument")));
        ChangeStreamIterable<RawBsonDocument> changes = from.watch(pipeline, RawBsonDocument.class).fullDocument(FullDocument.UPDATE_LOOKUP)
                .batchSize(READ_BATCH_CHANGES).maxAwaitTime(IDLE_MS, TimeUnit.MILLISECONDS);
        return (after == null ? changes : changes.resumeAfter(new BsonDocument("_data", new BsonString(after)))).cursor();
    }

    private static String tokenOf(MongoChangeStreamCursor<?> changes) {
        BsonDocument token = changes.getResumeToken();
        Validate.validState(token != null && token.isString("_data"), "The source does not say where its change stream is");
        return token.getString("_data").getValue();
    }

    private static BsonTimestamp timeOf(String token) {
        Validate.validState(token.startsWith(TIMESTAMP) && token.length() >= TIME_END, "The source's change stream has a position"
                + " of an unknown form: %s", token);
        return new BsonTimestamp(Long.parseUnsignedLong(token.substring(TIMESTAMP.length(), TIME_END), HEX));
    }

    /** Applies changes until cancelled or, for a cutover, until there are none left. Reconnects when it has to. */
    void follow(DispatchParams params, boolean cutover) {
        Cursor cursor = Cursor.parse(params.getResumeAfter());
        while (true) {
            try (MongoClient src = source.get(); MongoClient dst = dest.get(); Session session = new Session(src, dst, cursor, params)) {
                try {
                    if (cutover) {
                        session.cutOver();
                        return;
                    }
                    session.applyUntil(null);
                } finally {
                    cursor = session.cursor();
                }
            } catch (MongoException e) {
                Validate.validState(e.getCode() != CHANGES_LOST, "The source's oplog no longer has the changes that come next." + START_OVER);
                if (!passing(e) || System.nanoTime() - lastAnswer > RECONNECT_LIMIT_NANOS) {
                    throw e;
                }
                log.warn("Live sync of {} reconnects: {}", tables, e.getMessage());
            }
            pause(params);
        }
    }

    static boolean passing(MongoException e) {
        // The driver does not recognize an election that is reported for a write, and not for the whole command.
        if (STEPPED_DOWN.contains(e.getCode()) || e instanceof MongoBulkWriteException bulk
                && (bulk.getWriteErrors().stream().anyMatch(error -> STEPPED_DOWN.contains(error.getCode()))
                || bulk.getWriteConcernError() != null && STEPPED_DOWN.contains(bulk.getWriteConcernError().getCode()))) {
            return true;
        }
        return e instanceof MongoSocketException || e instanceof MongoTimeoutException || e instanceof MongoNotPrimaryException
                || e instanceof MongoNodeIsRecoveringException || e.hasErrorLabel("RetryableWriteError")
                || e.hasErrorLabel("ResumableChangeStreamError");
    }

    private static void pause(DispatchParams params) {
        if (params.controller().cancelled()) {
            throw new CancellationException("Cancelled");
        }
        try {
            Thread.sleep(RECONNECT_WAIT_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted");
        }
    }

    /** One set of connections. */
    private final class Session implements AutoCloseable {
        private final MongoClient src;
        private final MongoDatabase from;
        private final MongoDatabase to;
        private final DispatchParams params;
        private final String collections;
        private final MongoChangeStreamCursor<ChangeStreamDocument<RawBsonDocument>> stream;
        private final Map<Key, Change> pending = new LinkedHashMap<>();
        /**
         * Documents with a unique value that another one had on the destination. Each is
         * tried again when all changes up to fitsFrom are applied.
         * shortcut: all in memory, keep only the keys if many large documents exchange unique values.
         */
        private final Map<Key, Change> waiting = new LinkedHashMap<>();
        private long pendingBytes;
        private String received;
        /** Everything the source committed up to this is on the destination. */
        private String position;
        private long changes;
        private long lastFlush;
        private long lastReport;

        Session(MongoClient src, MongoClient dst, Cursor cursor, DispatchParams params) {
            this.src = src;
            this.from = src.getDatabase(sourceDatabase);
            this.to = dst.getDatabase(destDatabase).withWriteConcern(WriteConcern.MAJORITY);
            this.params = params;
            collections = cursor.collections();
            received = cursor.token();
            position = received;
            requireSameCollections();
            stream = changes(from, received);
        }

        Cursor cursor() {
            return new Cursor(collections, position);
        }

        @Override
        public void close() {
            stream.close();
        }

        private void requireSameCollections() {
            Validate.validState(collections.equals(identity(from)), "A collection was dropped, renamed or created again on the source,"
                    + " or the source is now another one." + START_OVER);
        }

        void cutOver() {
            applyUntil(endOfSource());
            long before = changes;
            for (int i = 0; i < QUIET_SECONDS; i++) {
                pause(params);
            }
            applyUntil(endOfSource());
            Validate.validState(changes == before, "The source was written to after the cutover began. Stop the writes and cut over again.");
            requireSameCollections();
            checkCollections(from, to);
            Validate.validState(waiting.isEmpty(), "%s documents do not fit the unique indexes of the destination, such as the one with"
                    + " _id %s. Something else wrote to it.%s", waiting.size(), waiting.keySet().stream().map(Key::id).findFirst().orElse(null), START_OVER);
            report();
        }

        private BsonTimestamp endOfSource() {
            BsonDocument server = hello(src);
            requirePrimary(server, "source"); // another member may not have the last changes yet
            return endOfLog(server);
        }

        /** end is null to go on until cancelled. */
        void applyUntil(BsonTimestamp end) {
            long lastAdvance = System.nanoTime();
            while (true) {
                if (params.controller().cancelled()) {
                    throw new CancellationException("Cancelled");
                }
                ChangeStreamDocument<RawBsonDocument> change = stream.tryNext();
                if (change != null) {
                    receive(change);
                }
                String reached = tokenOf(stream);
                if (!reached.equals(received)) {
                    received = reached;
                    lastAdvance = System.nanoTime();
                }
                if (change == null || pending.size() >= MAX_PENDING_DOCUMENTS || pendingBytes >= MAX_PENDING_BYTES
                        || System.nanoTime() - lastFlush > FLUSH_INTERVAL_NANOS) {
                    flush(false);
                }
                if (System.nanoTime() - lastReport > REPORT_INTERVAL_NANOS) {
                    report();
                }
                if (end != null) {
                    int order = timeOf(received).compareTo(end);
                    if (order > 0 || order == 0 && change == null) { // the changes of a transaction have the same time
                        flush(true);
                        for (int left = Integer.MAX_VALUE; !waiting.isEmpty() && waiting.size() < left;) { // one may wait for another
                            left = waiting.size();
                            flush(true);
                        }
                        return;
                    }
                    Validate.validState(System.nanoTime() - lastAdvance < STALLED_NANOS, "The source does not confirm its last writes."
                            + " Most members of its replica set have to be up.");
                }
            }
        }

        private void report() {
            BsonDocument server = hello(src);
            if (params.getCursorListener() != null) {
                params.getCursorListener().advanced(cursor().toString(), changes);
            }
            if (params.getSyncListener() != null) {
                long behind = Integer.toUnsignedLong(endOfLog(server).getTime()) - Integer.toUnsignedLong(timeOf(position).getTime());
                params.getSyncListener().accept(new SyncStatus(null, 0, Math.max(0, behind)));
            }
            lastReport = System.nanoTime();
            lastAnswer = lastReport;
        }

        private void receive(ChangeStreamDocument<RawBsonDocument> change) {
            switch (change.getOperationType()) {
                case INSERT, UPDATE, REPLACE, DELETE -> {
                    Key key = new Key(change.getNamespace().getCollectionName(), change.getDocumentKey().get("_id"));
                    RawBsonDocument document = change.getFullDocument(); // null too if it is gone by now
                    waiting.remove(key);
                    pending.put(key, new Change(document, received, null));
                    pendingBytes += document == null ? 0 : document.getByteBuffer().remaining();
                    changes++;
                }
                default -> throw new IllegalStateException("The source had a " + change.getOperationTypeString() + " of a collection of"
                        + " this sync or of its database, which a live sync cannot follow." + START_OVER);
            }
        }

        /** all: also those that have to wait for a change which may not have been received. */
        private void flush(boolean all) {
            BsonTimestamp reached = timeOf(received);
            Map<Key, Change> due = new LinkedHashMap<>();
            waiting.forEach((key, change) -> {
                if (all || change.fitsFrom().compareTo(reached) <= 0) {
                    due.put(key, change);
                }
            });
            due.putAll(pending);
            List<Key> unfit = new ArrayList<>();
            for (String table : tables) {
                unfit.addAll(write(table, due));
            }
            unfit.forEach(key -> waiting.putIfAbsent(key, due.get(key)));
            waiting.keySet().removeIf(key -> due.containsKey(key) && !unfit.contains(key));
            if (!unfit.isEmpty()) {
                BsonTimestamp now = endOfLog(hello(src)); // the change that another document still needs is not later
                unfit.forEach(key -> waiting.computeIfPresent(key, (k, change) -> new Change(change.document(), change.before(), now)));
            }
            pending.clear();
            pendingBytes = 0;
            // The oldest: the tokens of a source sort by time, and the documents are not in that order.
            position = waiting.values().stream().map(Change::before).min(Comparator.naturalOrder()).orElse(received);
            lastFlush = System.nanoTime();
        }

        /** Returns those that have the unique value of another document, which are then not on the destination. */
        private List<Key> write(String table, Map<Key, Change> due) {
            MongoCollection<RawBsonDocument> collection = to.getCollection(table, RawBsonDocument.class);
            List<BsonValue> gone = new ArrayList<>();
            List<Key> keys = new ArrayList<>();
            List<ReplaceOneModel<RawBsonDocument>> writes = new ArrayList<>();
            due.forEach((key, change) -> {
                if (key.table().equals(table) && change.document() == null) {
                    gone.add(key.id());
                } else if (key.table().equals(table)) {
                    keys.add(key);
                    writes.add(new ReplaceOneModel<>(Filters.eq("_id", key.id()), change.document(), new ReplaceOptions().upsert(true)));
                }
            });
            if (!gone.isEmpty()) { // first: 1 and 1.0 are two keys here and one on the server
                collection.deleteMany(Filters.in("_id", gone));
            }
            if (writes.isEmpty()) {
                return List.of();
            }
            try {
                collection.bulkWrite(writes, new BulkWriteOptions().ordered(false));
                return List.of();
            } catch (MongoBulkWriteException e) {
                if (e.getWriteConcernError() != null || e.getWriteErrors().stream().anyMatch(error ->
                        error.getCode() != MongoDBConnector.DUPLICATE_KEY && error.getCode() != IMMUTABLE_ID)) {
                    throw e;
                }
                List<Key> unfit = e.getWriteErrors().stream().map(error -> keys.get(error.getIndex())).toList();
                // Their old states may be what other documents wait for.
                collection.deleteMany(Filters.in("_id", unfit.stream().map(Key::id).toList()));
                return unfit;
            }
        }
    }
}
