package io.laminarplatform.connector.dynamodb;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.ExportDescription;
import software.amazon.awssdk.services.dynamodb.model.ExportFormat;
import software.amazon.awssdk.services.dynamodb.model.ExportStatus;
import software.amazon.awssdk.services.dynamodb.model.ExportType;
import software.amazon.awssdk.services.dynamodb.model.GlobalSecondaryIndex;
import software.amazon.awssdk.services.dynamodb.model.ImportStatus;
import software.amazon.awssdk.services.dynamodb.model.ImportTableDescription;
import software.amazon.awssdk.services.dynamodb.model.InputCompressionType;
import software.amazon.awssdk.services.dynamodb.model.InputFormat;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.Select;
import software.amazon.awssdk.services.dynamodb.model.TableDescription;
import software.amazon.awssdk.services.dynamodb.model.UpdateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;
import software.amazon.awssdk.services.s3.model.S3Object;

@Slf4j
@Component
public class DynamoDBConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "DYNAMODB";

    private static final int BATCH_WRITE_MAX_ITEMS = 25;
    private static final int MAX_ATTEMPTS_PER_BATCH = 50;
    private static final Duration JOB_POLL_INTERVAL = Duration.ofSeconds(15);
    private static final long THROTTLED_SCAN_WAIT_MS = 1_000;
    private static final int MAX_THROTTLED_SCANS_IN_A_ROW = 120;

    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;
    private final TargetRegistry targetRegistry;
    private final Duration pollEvery;

    @Autowired
    public DynamoDBConnector(AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry, TargetRegistry targetRegistry) {
        this(awsClientProvider, connectorRegistry, targetRegistry, JOB_POLL_INTERVAL);
    }

    DynamoDBConnector(AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry, TargetRegistry targetRegistry,
            Duration pollEvery) {
        this.awsClientProvider = awsClientProvider;
        this.connectorRegistry = connectorRegistry;
        this.targetRegistry = targetRegistry;
        this.pollEvery = pollEvery;
    }

    // A connection ref names a target (region + roleArn in its connectionConfig) or, in a
    // single-tenant deployment, a bare region. AwsClientProvider.roleFor refuses the bare region
    // otherwise.
    private DynamoDbClient sourceClient(WorkUnit unit) {
        String ref = unit.getSourceConnectionRef();
        return awsClientProvider.getSourceDynamoDbClient(region(ref), role(ref));
    }

    private DynamoDbClient destClient(WorkUnit unit) {
        String ref = unit.getDestConnectionRef();
        return awsClientProvider.getDestinationDynamoDbClient(region(ref), role(ref));
    }

    private Region region(String ref) {
        return targetRegistry.find(ref)
                .map(t -> t.getConnectionConfig() == null ? null : t.getConnectionConfig().get("region"))
                .map(Region::of)
                .orElseGet(() -> Region.of(ref));
    }

    private AwsClientProvider.TenantRole role(String ref) {
        if (awsClientProvider.dynamoDbEndpointOverridden()) {
            return null;
        }
        return awsClientProvider.roleFor(targetRegistry.find(ref).orElse(null));
    }

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .migrationModes(Stream.concat(AwsClientProvider.migrationModes(awsClientProvider).stream(), Stream.of(MigrationMode.LIVE_SYNC)).toList())
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE))
                .maxConcurrentOps(100)
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK),
            Set.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE), Set.of(), 100);

    @Override
    public CapabilityManifest capabilityManifest() {
        return MANIFEST;
    }

    @Override
    public HealthStatus healthCheck() {
        return HealthStatus.builder().healthy(true).detail("DynamoDBConnector: nothing to check until a table is copied")
                .build();
    }

    private boolean exports() {
        return declareCapabilities().getMigrationModes().contains(MigrationMode.EXPORT_IMPORT);
    }

    /**
     * AWS writes the export itself, using none of the table's read capacity. The table needs point-in-time recovery,
     * and the source target's role needs to be able to write to the staging bucket.
     */
    private WorkUnitResult doExport(WorkUnit unit, DispatchParams params) {
        DynamoDbClient client = sourceClient(unit);
        String tableArn = describeTable(client, unit).tableArn();
        ExportDescription export = client.exportTableToPointInTime(b -> b.tableArn(tableArn).clientToken(jobToken(unit))
                .s3Bucket(awsClientProvider.getStagingBucket()).s3BucketOwner(bucketOwner(unit.getSourceConnectionRef()))
                .s3Prefix(s3Prefix(unit)).exportType(ExportType.FULL_EXPORT).exportFormat(ExportFormat.DYNAMODB_JSON))
                .exportDescription();
        String arn = export.exportArn();
        do {
            pause(params.controller(), "export " + arn);
            export = client.describeExport(b -> b.exportArn(arn)).exportDescription();
        } while (export.exportStatus() == ExportStatus.IN_PROGRESS);
        if (export.exportStatus() != ExportStatus.COMPLETED) {
            return failed("Export " + export.exportStatusAsString() + ": " + export.failureCode() + " " + export.failureMessage());
        }
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).exportArn(arn).jobId(Optional.of(arn))
                .bytesTransferred(ObjectUtils.defaultIfNull(export.billedSizeBytes(), 0L)).build();
    }

    /** AWS creates the destination table as part of the import, with the source's key and global indexes, on demand. */
    private WorkUnitResult doImport(WorkUnit unit, DispatchParams params) {
        TableDescription source = describeTable(sourceClient(unit), unit);
        if (source.hasLocalSecondaryIndexes()) {
            // They can only be made with their table, and an import cannot make them.
            return failed("Table " + unit.getTableName() + " has local secondary indexes, which an import cannot create."
                    + " Create the destination table and use ITEM_COPY");
        }
        List<GlobalSecondaryIndex> indexes = source.globalSecondaryIndexes().stream().map(index -> GlobalSecondaryIndex.builder()
                .indexName(index.indexName()).keySchema(index.keySchema()).projection(index.projection()).build()).toList();
        DynamoDbClient client = destClient(unit);
        String data = exportedData(unit);
        String arn = client.importTable(b -> b.clientToken(jobToken(unit))
                .s3BucketSource(s -> s.s3Bucket(awsClientProvider.getStagingBucket())
                        .s3BucketOwner(bucketOwner(unit.getDestConnectionRef())).s3KeyPrefix(data))
                .inputFormat(InputFormat.DYNAMODB_JSON).inputCompressionType(InputCompressionType.GZIP)
                .tableCreationParameters(table -> table.tableName(unit.getTableName())
                        .attributeDefinitions(source.attributeDefinitions()).keySchema(source.keySchema())
                        .globalSecondaryIndexes(indexes.isEmpty() ? null : indexes)
                        .billingMode(BillingMode.PAY_PER_REQUEST))).importTableDescription().importArn();
        ImportTableDescription current;
        do {
            pause(params.controller(), "import " + arn);
            current = client.describeImport(b -> b.importArn(arn)).importTableDescription();
        } while (current.importStatus() == ImportStatus.IN_PROGRESS || current.importStatus() == ImportStatus.CANCELLING);
        if (current.importStatus() != ImportStatus.COMPLETED) {
            return failed("Import " + current.importStatusAsString() + ": " + current.failureCode() + " " + current.failureMessage());
        }
        // AWS calls an import completed even when it skipped items.
        if (ObjectUtils.defaultIfNull(current.errorCount(), 0L) > 0) {
            return failed(current.errorCount() + " items were not imported; the reasons are in the CloudWatch log group "
                    + current.cloudWatchLogGroupArn());
        }
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).jobId(Optional.of(arn)).build();
    }

    /**
     * The same for a table every time its operation runs it, so AWS hands a restarted server the job that is already
     * running instead of starting a second one.
     * shortcut: AWS forgets a token after 8 hours, and then an import finds its table already there and fails; keep the
     * job's ARN with the work unit when a server may be down that long.
     */
    private static String jobToken(WorkUnit unit) {
        return UUID.nameUUIDFromBytes((unit.getOperationId() + "/" + unit.getTableName()).getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static WorkUnitResult failed(String reason) {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(reason).build();
    }

    private void pause(RateController controller, String job) {
        if (controller.cancelled()) {
            throw new CancellationException("Cancelled. AWS still finishes the " + job);
        }
        try {
            Thread.sleep(pollEvery.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the " + job, e);
        }
    }

    private static TableDescription describeTable(DynamoDbClient client, WorkUnit unit) {
        return client.describeTable(b -> b.tableName(unit.getTableName())).table();
    }

    /** Null, which means the caller's own account, unless a tenant's role is used. */
    private String bucketOwner(String ref) {
        return role(ref) == null ? null : awsClientProvider.getStagingBucketOwner();
    }

    /** Begins with the tenant, so a bucket policy can keep each tenant's role to its own exports. */
    private String s3Prefix(WorkUnit unit) {
        AwsClientProvider.TenantRole role = role(unit.getSourceConnectionRef());
        return "dynamodb/" + (role == null || StringUtils.isBlank(role.externalId()) ? "" : role.externalId() + "/")
                + unit.getOperationId() + "/" + unit.getTableName();
    }

    /** Where AWS put the data files: importing the whole export would also read its manifests as items. */
    private String exportedData(WorkUnit unit) {
        String exports = s3Prefix(unit) + "/AWSDynamoDB/";
        String summary = "/manifest-summary.json"; // written once the export is complete
        return awsClientProvider.getStagingS3Client()
                .listObjectsV2Paginator(b -> b.bucket(awsClientProvider.getStagingBucket()).prefix(exports))
                .contents().stream().map(S3Object::key).filter(key -> key.endsWith(summary))
                .max(Comparator.naturalOrder()) // an export's name begins with its time
                .map(key -> StringUtils.removeEnd(key, summary) + "/data/")
                .orElseThrow(() -> new IllegalStateException("No finished export under " + exports));
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> exports() ? doExport(unit, params) : WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
                case IMPORT -> exports() ? doImport(unit, params) : WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
                case VALIDATE -> doValidate(unit);
                case RIGHTSIZE -> doRightsize(unit);
                case COPY -> doCopy(unit, params);
                case SYNC_START -> {
                    params.getCursorListener().advanced(liveSync(unit).start(), 0);
                    yield SYNCED;
                }
                case SYNC, SYNC_CUTOVER -> {
                    liveSync(unit).follow(params, unit.getType() == WorkUnitType.SYNC_CUTOVER);
                    yield SYNCED;
                }
                case SYNC_STOP -> SYNCED; // a stream keeps its changes for 24 hours, sync or not
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for table {} (operation {}): {}",
                    unit.getType(), ObjectUtils.firstNonNull(unit.getTableName(), unit.getTableNames()), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    private DynamoDBLiveSync liveSync(WorkUnit unit) {
        String ref = unit.getSourceConnectionRef();
        return new DynamoDBLiveSync(unit.getTableNames(), sourceClient(unit),
                awsClientProvider.getSourceDynamoDbStreamsClient(region(ref), role(ref)), destClient(unit));
    }

    /**
     * Scans the source table and writes every item to the destination table, which must already
     * exist. Write concurrency follows the RateController, so the engine's control loop sets it.
     * Scan order is fixed for a table, so the resume cursor is the last written item's primary key,
     * passed back to Scan as ExclusiveStartKey (what LastEvaluatedKey holds at a page boundary).
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        RateController controller = params.controller();
        DynamoDbClient source = sourceClient(unit);
        DynamoDbClient dest = awsClientProvider.getDestinationDynamoDbClientWithoutRetries(
                region(unit.getDestConnectionRef()), role(unit.getDestConnectionRef()), controller.maxConcurrency());
        String table = unit.getTableName();
        TableDescription described = source.describeTable(DescribeTableRequest.builder().tableName(table).build()).table();
        controller.onSourceDescribed(described.itemCount(), described.tableSizeBytes());

        List<String> keyNames = described.keySchema().stream().map(KeySchemaElement::attributeName).toList();
        ScanRequest.Builder scan = ScanRequest.builder().tableName(table)
                .consistentRead(unit.getTableNames() != null); // of a live sync, which has only the changes since it started
        if (params.getResumeAfter() != null) {
            scan.exclusiveStartKey(decodeKey(params.getResumeAfter()));
        }
        Iterator<Map<String, AttributeValue>> items = source.scanPaginator(scan.build()).items().iterator();
        AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(items, BATCH_WRITE_MAX_ITEMS,
                batch -> writeBatch(dest, table, batch), controller, MAX_ATTEMPTS_PER_BATCH,
                item -> encodeKey(item, keyNames), params.getCursorListener());

        log.info("COPY of table {} (operation {}): {} items, {} writes, {} throttled",
                table, unit.getOperationId(), result.getItemsWritten(), result.getOpsIssued(), result.getOpsThrottled());
        return result.toWorkUnitResult();
    }

    private static final ObjectMapper CURSOR_JSON = new ObjectMapper();

    /** The item's primary key as a cursor: attribute name to "S:", "N:" or "B:" (base64) value; null if unsupported. */
    static String encodeKey(Map<String, AttributeValue> item, List<String> keyNames) {
        Map<String, String> key = new LinkedHashMap<>();
        for (String name : keyNames) {
            AttributeValue v = item.get(name);
            if (v == null) {
                return null;
            } else if (v.s() != null) {
                key.put(name, "S:" + v.s());
            } else if (v.n() != null) {
                key.put(name, "N:" + v.n());
            } else if (v.b() != null) {
                key.put(name, "B:" + Base64.getEncoder().encodeToString(v.b().asByteArray()));
            } else {
                return null;
            }
        }
        try {
            return CURSOR_JSON.writeValueAsString(key);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode a scan cursor", e);
        }
    }

    static Map<String, AttributeValue> decodeKey(String cursor) {
        Map<String, String> key;
        try {
            key = CURSOR_JSON.readValue(cursor, new TypeReference<Map<String, String>>() { });
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Unrecognized scan cursor: " + cursor, e);
        }
        Map<String, AttributeValue> result = new LinkedHashMap<>();
        key.forEach((name, typed) -> {
            String value = typed.substring(2);
            result.put(name, switch (typed.substring(0, 2)) {
                case "S:" -> AttributeValue.fromS(value);
                case "N:" -> AttributeValue.fromN(value);
                case "B:" -> AttributeValue.fromB(SdkBytes.fromByteArray(Base64.getDecoder().decode(value)));
                default -> throw new IllegalArgumentException("Unrecognized scan cursor: " + cursor);
            });
        });
        return result;
    }

    private static List<Map<String, AttributeValue>> writeBatch(DynamoDbClient dest, String table,
            List<Map<String, AttributeValue>> batch) {
        List<WriteRequest> puts = batch.stream()
                .map(item -> WriteRequest.builder().putRequest(PutRequest.builder().item(item).build()).build())
                .toList();
        try {
            BatchWriteItemResponse response = dest.batchWriteItem(b -> b.requestItems(Map.of(table, puts)));
            return response.unprocessedItems().getOrDefault(table, List.of()).stream()
                    .map(w -> w.putRequest().item())
                    .toList();
        } catch (AwsServiceException e) {
            if (e.isThrottlingException()) {
                throw new AdaptiveBatchPump.Throttled(e);
            }
            throw e;
        }
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        if (unit.isChecksum()) {
            return WorkUnitResult.compared(digest(sourceClient(unit), unit.getTableName()),
                    digest(destClient(unit), unit.getTableName()));
        }
        long sourceCount = itemCount(sourceClient(unit),
                unit.getTableName());
        long destCount = itemCount(destClient(unit),
                unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    /**
     * Counts by scanning: DescribeTable's ItemCount is refreshed about every six hours, so after a
     * copy it read 0 at the destination (or a stale 0 at both ends, passing without checking anything).
     */
    private long itemCount(DynamoDbClient client, String tableName) {
        return countItems(client, tableName, THROTTLED_SCAN_WAIT_MS);
    }

    static long countItems(DynamoDbClient client, String tableName, long throttleSleepMs) {
        AtomicLong count = new AtomicLong();
        scan(client, ScanRequest.builder().tableName(tableName).select(Select.COUNT).build(), throttleSleepMs,
                page -> count.addAndGet(page.count()));
        return count.get();
    }

    /** Reads consistently, at twice the read cost, or an item written moments ago could look missing. */
    static ContentDigest digest(DynamoDbClient client, String tableName) {
        ContentDigest digest = new ContentDigest();
        scan(client, ScanRequest.builder().tableName(tableName).consistentRead(true).build(), THROTTLED_SCAN_WAIT_MS, page -> page.items().forEach(item -> {
            digest.add(canonical(AttributeValue.fromM(item))).endItem();
        }));
        return digest;
    }

    /** The same text for equal values: DynamoDB returns map entries and set members in no fixed order. */
    static String canonical(AttributeValue value) {
        return switch (value.type()) {
            case M -> value.m().entrySet().stream().sorted(Map.Entry.comparingByKey())
                    .map(e -> text(e.getKey()) + canonical(e.getValue())).collect(Collectors.joining(",", "M{", "}"));
            case L -> value.l().stream().map(DynamoDBConnector::canonical).collect(Collectors.joining(",", "L[", "]"));
            case SS -> value.ss().stream().sorted().map(DynamoDBConnector::text).collect(Collectors.joining(",", "SS[", "]"));
            case NS -> value.ns().stream().sorted().collect(Collectors.joining(",", "NS[", "]"));
            case BS -> value.bs().stream().map(DynamoDBConnector::base64).sorted().collect(Collectors.joining(",", "BS[", "]"));
            case S -> "S" + text(value.s());
            case N -> "N" + value.n();
            case B -> "B" + base64(value.b());
            case BOOL -> "BOOL" + value.bool();
            case NUL -> "NULL";
            default -> throw new IllegalStateException("Cannot compare a DynamoDB value of an unknown type");
        };
    }

    /** With its length first, so no text can imitate the punctuation around it. */
    private static String text(String value) {
        return value.length() + ":" + value;
    }

    private static String base64(SdkBytes value) {
        return Base64.getEncoder().encodeToString(value.asByteArray());
    }

    private static void scan(DynamoDbClient client, ScanRequest request, long throttleSleepMs, Consumer<ScanResponse> onPage) {
        Map<String, AttributeValue> startKey = null;
        int throttledInARow = 0;
        while (true) {
            ScanResponse page;
            try {
                page = client.scan(request.toBuilder().exclusiveStartKey(startKey).build());
            } catch (AwsServiceException e) {
                // A scan at a few hundred RCU outruns the table; wait and resume from the same page.
                if (!e.isThrottlingException() || ++throttledInARow > MAX_THROTTLED_SCANS_IN_A_ROW) {
                    throw e;
                }
                try {
                    Thread.sleep(throttleSleepMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted reading " + request.tableName(), ie);
                }
                continue;
            }
            throttledInARow = 0;
            onPage.accept(page);
            if (!page.hasLastEvaluatedKey() || page.lastEvaluatedKey().isEmpty()) {
                return;
            }
            startKey = page.lastEvaluatedKey();
        }
    }

    private WorkUnitResult doRightsize(WorkUnit unit) {
        if (unit.getNewCapacity() == null) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("RIGHTSIZE work unit missing newCapacity").build();
        }
        DynamoDbClient client = sourceClient(unit);
        TableDescription table = client.describeTable(
                DescribeTableRequest.builder().tableName(unit.getTableName()).build()).table();
        long currentReadCapacity = table.provisionedThroughput() != null && table.provisionedThroughput().readCapacityUnits() != null
                ? table.provisionedThroughput().readCapacityUnits()
                : 5L;

        client.updateTable(UpdateTableRequest.builder()
                .tableName(unit.getTableName())
                .provisionedThroughput(ProvisionedThroughput.builder()
                        .readCapacityUnits(currentReadCapacity)
                        .writeCapacityUnits((long) Math.ceil(unit.getNewCapacity()))
                        .build())
                .build());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
    }
}
