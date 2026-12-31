package io.laminarplatform.connector.mongodb;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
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
import io.laminarplatform.connector.JobStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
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
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

@Slf4j
@Component
public class MongoDBConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "MONGODB";
    private static final String S3_KEY_PREFIX = "mongodb/";
    private static final String REPLICA_SET_STEP_DOWN_ACTION = "REPLICA_SET_STEP_DOWN";
    // Small batches: a rate-limited MongoDB API rejects a whole insert, so a smaller batch wastes
    // less work per rejection and gives the controller finer steps (the same 25 as DynamoDB).
    private static final int COPY_BATCH_DOCS = 25;
    private static final int MAX_ATTEMPTS_PER_BATCH = 50;
    /** The rate-limit error of MongoDB-API services such as Azure Cosmos DB (RequestRateTooLarge). */
    static final int RATE_LIMITED = 16500;
    /** A document with this _id is already there: an interrupted copy wrote it before. */
    static final int DUPLICATE_KEY = 11000;

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<MongoDBCredentials> credentialResolver;
    /** Null means no EXPORT and IMPORT. */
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

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportsOutOfBandTelemetry(true)
                .migrationModes(awsClientProvider == null
                        ? List.of(MigrationMode.ITEM_COPY)
                        : List.of(MigrationMode.EXPORT_IMPORT, MigrationMode.ITEM_COPY))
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

    /** A job id is the process id of mongodump or mongorestore. */
    @Override
    public JobStatus queryJobStatus(String jobId) {
        return JobStatus.ofProcess(jobId);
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

    private WorkUnitResult doExport(WorkUnit unit) {
        MongoDBConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        MongoDBCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        try {
            Path dumpDir = Files.createTempDirectory("laminar-mongodump-");
            ProcessBuilder builder = new ProcessBuilder("mongodump",
                    "--host", config.getHost(), "--port", String.valueOf(config.getPort()),
                    "--username", credentials.getUsername(), "--password", credentials.getPassword(),
                    "--db", config.getDatabase(), "--collection", unit.getTableName(),
                    "--out", dumpDir.toString());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                deleteRecursively(dumpDir);
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("mongodump exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }

            S3Client s3 = awsClientProvider.getStagingS3Client();
            uploadDirectory(s3, dumpDir, unit);
            deleteRecursively(dumpDir);

            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .exportArn("s3://" + awsClientProvider.getStagingBucket() + "/" + s3Prefix(unit))
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("mongodump failed for collection " + unit.getTableName(), e);
        }
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        MongoDBConnectionConfig config = resolveConfig(unit.getDestConnectionRef());
        MongoDBCredentials credentials = credentialResolver.resolve(config.getCredentialRef());

        try {
            Path restoreDir = Files.createTempDirectory("laminar-mongorestore-");
            S3Client s3 = awsClientProvider.getStagingS3Client();
            downloadDirectory(s3, restoreDir, unit);

            ProcessBuilder builder = new ProcessBuilder("mongorestore",
                    "--host", config.getHost(), "--port", String.valueOf(config.getPort()),
                    "--username", credentials.getUsername(), "--password", credentials.getPassword(),
                    "--db", config.getDatabase(), "--collection", unit.getTableName(),
                    restoreDir.resolve(config.getDatabase()).resolve(unit.getTableName() + ".bson").toString());
            Process process = builder.start();
            long pid = process.pid();
            int exitCode = process.waitFor();
            deleteRecursively(restoreDir);

            if (exitCode != 0) {
                return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("mongorestore exited with code " + exitCode)
                        .jobId(Optional.of(String.valueOf(pid))).build();
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .jobId(Optional.of(String.valueOf(pid))).build();
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("mongorestore failed for collection " + unit.getTableName(), e);
        }
    }

    private String s3Prefix(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + "/";
    }

    private void uploadDirectory(S3Client s3, Path dir, WorkUnit unit) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                String key = s3Prefix(unit) + dir.relativize(file);
                s3.putObject(PutObjectRequest.builder().bucket(awsClientProvider.getStagingBucket()).key(key).build(),
                        RequestBody.fromFile(file));
            }
        }
    }

    private void downloadDirectory(S3Client s3, Path targetDir, WorkUnit unit) throws IOException {
        Path bsonFile = targetDir.resolve(resolveConfig(unit.getDestConnectionRef()).getDatabase())
                .resolve(unit.getTableName() + ".bson");
        Files.createDirectories(bsonFile.getParent());
        s3.getObject(GetObjectRequest.builder()
                .bucket(awsClientProvider.getStagingBucket())
                .key(s3Prefix(unit) + resolveConfig(unit.getDestConnectionRef()).getDatabase() + "/" + unit.getTableName() + ".bson")
                .build(), bsonFile);
    }

    private void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(dir)) {
            paths.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        }
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> awsClientProvider == null ? WorkUnitResult.unsupported(CONNECTOR_TYPE, unit) : doExport(unit);
                case IMPORT -> awsClientProvider == null ? WorkUnitResult.unsupported(CONNECTOR_TYPE, unit) : doImport(unit);
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                case COPY -> doCopy(unit, params);
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for collection {} (operation {}): {}",
                    unit.getType(), unit.getTableName(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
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
                MongoCursor<RawBsonDocument> documents = client.getDatabase(config.getDatabase())
                        .getCollection(collectionName, RawBsonDocument.class).find().batchSize(1_000).iterator()) {
            while (documents.hasNext()) {
                ByteBuffer bson = documents.next().getByteBuffer().asNIO();
                byte[] bytes = new byte[bson.remaining()];
                bson.get(bytes);
                digest.add(bytes).endItem();
            }
        }
        return digest;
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
        RateController controller = params.getRateController() != null
                ? params.getRateController()
                : RateController.fixed(params.getConcurrency());
        MongoDBConnectionConfig source = resolveConfig(unit.getSourceConnectionRef());
        MongoDBConnectionConfig dest = resolveConfig(unit.getDestConnectionRef());
        String collection = unit.getTableName();
        try (MongoClient sourceClient = connect(source); MongoClient destClient = connect(dest)) {
            MongoDatabase sourceDb = sourceClient.getDatabase(source.getDatabase());
            Document stats = sourceDb.runCommand(new Document("collStats", collection));
            controller.onSourceDescribed(((Number) stats.get("count", 0)).longValue(),
                    ((Number) stats.get("size", 0)).longValue());
            MongoCollection<Document> target = destClient.getDatabase(dest.getDatabase()).getCollection(collection);
            AdaptiveBatchPump.Result result;
            Bson filter = params.getResumeAfter() == null ? new Document() : resumeFilter(params.getResumeAfter());
            try (MongoCursor<Document> docs = sourceDb.getCollection(collection).find(filter)
                    .sort(Sorts.ascending("_id")).batchSize(1_000).iterator()) {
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

    public static List<Document> insertBatch(MongoCollection<Document> target, List<Document> batch) {
        try {
            target.insertMany(batch, new InsertManyOptions().ordered(false));
            return List.of();
        } catch (MongoBulkWriteException e) {
            if (e.getWriteConcernError() != null
                    || e.getWriteErrors().stream().anyMatch(w -> w.getCode() != RATE_LIMITED && w.getCode() != DUPLICATE_KEY)) {
                throw e;
            }
            List<Document> rejected = new ArrayList<>();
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
