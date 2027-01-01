package io.laminarplatform.connector.mongodb;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.Sorts;
import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.Staging;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class MongoDBConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "MONGODB";
    private static final String REPLICA_SET_STEP_DOWN_ACTION = "REPLICA_SET_STEP_DOWN";
    // Small batches: a rate-limited MongoDB API rejects a whole insert, so a smaller batch wastes
    // less work per rejection and gives the controller finer steps (the same 25 as DynamoDB).
    private static final int COPY_BATCH_DOCS = 25;
    private static final int READ_BATCH_DOCS = 1_000;
    private static final int MAX_ATTEMPTS_PER_BATCH = 50;
    /** The rate-limit error of MongoDB-API services such as Azure Cosmos DB (RequestRateTooLarge). */
    static final int RATE_LIMITED = 16500;
    /** A document with this _id is already there: an interrupted copy wrote it before. */
    static final int DUPLICATE_KEY = 11000;

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<MongoDBCredentials> credentialResolver;
    /** Holds exports on their way to the destination. Null means item copy only. */
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile MongoDBConnectionConfig lastUsedConfig;

    /** Item copy only. */
    public MongoDBConnector(TargetRegistry targetRegistry, CredentialResolver<MongoDBCredentials> credentialResolver,
            ConnectorRegistry connectorRegistry) {
        this(targetRegistry, credentialResolver, null, connectorRegistry);
    }

    @Autowired
    public MongoDBConnector(TargetRegistry targetRegistry, CredentialResolver<MongoDBCredentials> credentialResolver,
            AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry) {
        this.targetRegistry = targetRegistry;
        this.credentialResolver = credentialResolver;
        this.awsClientProvider = awsClientProvider;
        this.connectorRegistry = connectorRegistry;
    }

    private boolean exports() {
        return declareCapabilities().getMigrationModes().contains(MigrationMode.EXPORT_IMPORT);
    }

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportsOutOfBandTelemetry(true)
                .migrationModes(Stream.concat(AwsClientProvider.migrationModes(awsClientProvider).stream(), Stream.of(MigrationMode.LIVE_SYNC)).toList())
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(20)
                .supportedRemediationActions(List.of(
                        // TIER_2: stepping down a primary triggers an election and can't be undone,
                        // so it needs a PolicyEngine grant.
                        RemediationAction.builder().actionName(REPLICA_SET_STEP_DOWN_ACTION).tier(ReversibilityTier.TIER_2).build()))
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.READ_PROBE), Set.of(REPLICA_SET_STEP_DOWN_ACTION), 20);

    @Override
    public CapabilityManifest capabilityManifest() {
        return MANIFEST;
    }

    @Override
    public Optional<TelemetrySample> readTelemetry() {
        MongoDBConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return Optional.empty();
        }
        try (MongoClient client = connect(config)) {
            Document status = client.getDatabase("admin").runCommand(new Document("replSetGetStatus", 1));
            List<Document> members = status.getList("members", Document.class);
            if (members == null) {
                return Optional.empty();
            }
            Date primaryOptime = optimeOf(members, "PRIMARY");
            Date secondaryOptime = optimeOf(members, "SECONDARY");
            if (primaryOptime == null || secondaryOptime == null) {
                return Optional.empty();
            }
            double lagMs = Math.max(0.0, primaryOptime.getTime() - secondaryOptime.getTime());
            return Optional.of(TelemetrySample.builder().feedDelayMs(lagMs).capturedAt(Instant.now()).build());
        } catch (RuntimeException e) {
            log.warn("Unable to read MongoDB replica set lag telemetry: {}", e.getMessage());
            return Optional.empty();
        }
    }

    private Date optimeOf(List<Document> members, String stateStr) {
        return members.stream()
                .filter(m -> stateStr.equals(m.getString("stateStr")))
                .findFirst()
                .map(m -> m.getDate("optimeDate"))
                .orElse(null);
    }

    @Override
    public HealthStatus healthCheck() {
        MongoDBConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("MongoDBConnector: no bound target to health-check yet")
                    .build();
        }
        try (MongoClient client = connect(config)) {
            client.getDatabase("admin").runCommand(new Document("ping", 1));
            return HealthStatus.builder().healthy(true).detail("Connected to " + config.getHost()).build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    /** Writes each document's own BSON after its length, then a null. Indexes and collection options are not included. */
    private WorkUnitResult doExport(WorkUnit unit, DispatchParams params) {
        MongoDBConnectionConfig source = resolveConfig(unit.getSourceConnectionRef());
        try (MongoClient client = connect(source);
                MongoCursor<RawBsonDocument> documents = documents(client, source, unit.getTableName())) {
            return staging().exportValues(unit, documents, MongoDBConnector::bytes, params.controller());
        }
    }

    private WorkUnitResult doImport(WorkUnit unit, DispatchParams params) {
        MongoDBConnectionConfig dest = resolveConfig(unit.getDestConnectionRef());
        try (DataInputStream export = staging().open(unit); MongoClient client = connect(dest)) {
            MongoCollection<RawBsonDocument> target = client.getDatabase(dest.getDatabase())
                    .getCollection(unit.getTableName(), RawBsonDocument.class);
            Iterator<byte[]> values = Staging.values(export, params.controller());
            Iterator<RawBsonDocument> documents = new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return values.hasNext();
                }

                @Override
                public RawBsonDocument next() {
                    return new RawBsonDocument(values.next());
                }
            };
            return AdaptiveBatchPump.run(documents, COPY_BATCH_DOCS, batch -> insertBatch(target, batch),
                    params.controller(), MAX_ATTEMPTS_PER_BATCH).toWorkUnitResult();
        } catch (IOException e) {
            throw new IllegalStateException("Reading the export failed: " + e, e);
        }
    }

    private Staging staging() {
        return new Staging(awsClientProvider.getStagingS3Client(), awsClientProvider.getStagingBucket(), "mongodb");
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> exports() ? doExport(unit, params) : WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
                case IMPORT -> exports() ? doImport(unit, params) : WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                case COPY -> doCopy(unit, params);
                case SYNC_START -> {
                    params.getCursorListener().advanced(liveSync(unit).start(), 0);
                    yield SYNCED;
                }
                case SYNC, SYNC_CUTOVER -> {
                    liveSync(unit).follow(params, unit.getType() == WorkUnitType.SYNC_CUTOVER);
                    yield SYNCED;
                }
                case SYNC_STOP -> SYNCED; // the source keeps its oplog for as long as it is set to, sync or not
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for collection {} (operation {}): {}",
                    unit.getType(), ObjectUtils.firstNonNull(unit.getTableName(), unit.getTableNames()), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    private MongoDBLiveSync liveSync(WorkUnit unit) {
        MongoDBConnectionConfig source = resolveConfig(unit.getSourceConnectionRef());
        MongoDBConnectionConfig dest = resolveConfig(unit.getDestConnectionRef());
        return new MongoDBLiveSync(unit.getTableNames(), () -> connect(source), source.getDatabase(), () -> connect(dest), dest.getDatabase());
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        if (unit.isChecksum()) {
            return WorkUnitResult.compared(digest(resolveConfig(unit.getSourceConnectionRef()), unit.getTableName()),
                    digest(resolveConfig(unit.getDestConnectionRef()), unit.getTableName()));
        }
        long sourceCount = documentCount(resolveConfig(unit.getSourceConnectionRef()), unit.getTableName());
        long destCount = documentCount(resolveConfig(unit.getDestConnectionRef()), unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit) {
        if (!REPLICA_SET_STEP_DOWN_ACTION.equals(unit.getAction())) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        MongoDBConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        try (MongoClient client = connect(config)) {
            client.getDatabase("admin").runCommand(new Document("replSetStepDown", 60));
            log.info("REPLICA_SET_STEP_DOWN triggered on {}", config.getHost());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
        } catch (RuntimeException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    /** Field order counts: MongoDB treats documents whose fields are in another order as different. */
    private ContentDigest digest(MongoDBConnectionConfig config, String collectionName) {
        ContentDigest digest = new ContentDigest();
        try (MongoClient client = connect(config);
                MongoCursor<RawBsonDocument> documents = documents(client, config, collectionName)) {
            while (documents.hasNext()) {
                digest.add(bytes(documents.next())).endItem();
            }
        }
        return digest;
    }

    private static MongoCursor<RawBsonDocument> documents(MongoClient client, MongoDBConnectionConfig config, String collection) {
        return client.getDatabase(config.getDatabase()).getCollection(collection, RawBsonDocument.class).find()
                .batchSize(READ_BATCH_DOCS).iterator();
    }

    private static byte[] bytes(RawBsonDocument document) {
        ByteBuffer bson = document.getByteBuffer().asNIO();
        byte[] bytes = new byte[bson.remaining()];
        bson.get(bytes);
        return bytes;
    }

    private long documentCount(MongoDBConnectionConfig config, String collectionName) {
        try (MongoClient client = connect(config)) {
            MongoDatabase database = client.getDatabase(config.getDatabase());
            return database.getCollection(collectionName).countDocuments();
        }
    }

    private MongoClient connect(MongoDBConnectionConfig config) {
        lastUsedConfig = config;
        MongoDBCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        String uri = String.format("mongodb://%s:%s@%s:%d/%s?tls=%s%s",
                encode(credentials.getUsername()), encode(credentials.getPassword()), config.getHost(),
                config.getPort(), config.getDatabase(), config.isTls(),
                StringUtils.isBlank(config.getAuthSource()) ? "" : "&authSource=" + encode(config.getAuthSource()));
        return MongoClients.create(uri);
    }

    private static String encode(String value) {
        return URLEncoder.encode(StringUtils.defaultString(value), StandardCharsets.UTF_8);
    }

    /**
     * Streams the source collection into the destination collection through the RateController,
     * as unordered insertMany batches. A rate-limited batch, or the rate-limited documents of a
     * partly applied one, are retried; a duplicate _id counts as already written, so an
     * interrupted copy can be run again; any other write error fails the copy. Documents are read
     * in _id order, so the copy reports a resume cursor and a restart reads only later _ids.
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        RateController controller = params.controller();
        MongoDBConnectionConfig source = resolveConfig(unit.getSourceConnectionRef());
        MongoDBConnectionConfig dest = resolveConfig(unit.getDestConnectionRef());
        String collection = unit.getTableName();
        try (MongoClient sourceClient = connect(source); MongoClient destClient = connect(dest)) {
            MongoDatabase sourceDb = sourceClient.getDatabase(source.getDatabase());
            Document stats = sourceDb.runCommand(new Document("collStats", collection));
            controller.onSourceDescribed(((Number) stats.get("count", 0)).longValue(),
                    ((Number) stats.get("size", 0)).longValue());
            if (unit.getTableNames() != null) { // of a live sync: a write that a failover undoes is in no change stream
                sourceDb = sourceDb.withReadConcern(ReadConcern.MAJORITY);
            }
            MongoCollection<Document> target = destClient.getDatabase(dest.getDatabase()).getCollection(collection);
            AdaptiveBatchPump.Result result;
            Bson filter = params.getResumeAfter() == null ? new Document() : resumeFilter(params.getResumeAfter());
            try (MongoCursor<Document> docs = sourceDb.getCollection(collection).find(filter)
                    .sort(Sorts.ascending("_id")).batchSize(READ_BATCH_DOCS).iterator()) {
                result = AdaptiveBatchPump.run(docs, COPY_BATCH_DOCS, batch -> insertBatch(target, batch),
                        controller, MAX_ATTEMPTS_PER_BATCH, MongoDBConnector::cursorOf, params.getCursorListener());
            }
            log.info("COPY of collection {} (operation {}): {} documents, {} writes, {} rate-limited", collection,
                    unit.getOperationId(), result.getItemsWritten(), result.getOpsIssued(), result.getOpsThrottled());
            return result.toWorkUnitResult();
        }
    }

    private static final JsonWriterSettings CURSOR_JSON = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();

    /** The document's _id as a cursor, in extended JSON so its BSON type survives. */
    static String cursorOf(Document doc) {
        return new Document("k", doc.get("_id")).toJson(CURSOR_JSON);
    }

    /**
     * Documents after the cursor. $gt only matches _ids of the cursor's own type, so _ids of any
     * other type are read again too (rewritten as duplicates) rather than skipped.
     */
    static Bson resumeFilter(String cursor) {
        BsonValue after = BsonDocument.parse(cursor).get("k");
        Bson sameType = after.isNumber() ? Filters.type("_id", "number") : Filters.type("_id", after.getBsonType());
        return Filters.or(Filters.gt("_id", after), Filters.not(sameType));
    }

    public static <T> List<T> insertBatch(MongoCollection<T> target, List<T> batch) {
        try {
            target.insertMany(batch, new InsertManyOptions().ordered(false));
            return List.of();
        } catch (MongoBulkWriteException e) {
            if (e.getWriteConcernError() != null
                    || e.getWriteErrors().stream().anyMatch(w -> w.getCode() != RATE_LIMITED && w.getCode() != DUPLICATE_KEY)) {
                throw e;
            }
            List<T> rejected = new ArrayList<>();
            for (BulkWriteError error : e.getWriteErrors()) {
                if (error.getCode() == RATE_LIMITED) {
                    rejected.add(batch.get(error.getIndex()));
                }
            }
            return rejected;
        } catch (MongoException e) {
            if (e.getCode() == RATE_LIMITED) {
                throw new AdaptiveBatchPump.Throttled(e);
            }
            throw e;
        }
    }

    MongoDBConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String portValue = config.get("port");
        int port = StringUtils.isNotBlank(portValue) ? Integer.parseInt(portValue) : 27017;
        return MongoDBConnectionConfig.builder()
                .host(config.get("host"))
                .port(port)
                .database(config.get("database"))
                .credentialRef(target.getCredentialRef())
                .tls(!"false".equalsIgnoreCase(config.get("tls")))
                .authSource(config.get("authSource"))
                .build();
    }
}
