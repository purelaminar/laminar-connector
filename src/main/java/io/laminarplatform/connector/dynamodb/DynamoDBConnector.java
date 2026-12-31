package io.laminarplatform.connector.dynamodb;

import java.time.Instant;
import java.util.Base64;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JobStatus;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.dynamodb.support.ExportResponse;
import io.laminarplatform.connector.dynamodb.support.DynamoDBHelper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.ExportFormat;
import software.amazon.awssdk.services.dynamodb.model.ExportTableToPointInTimeRequest;
import software.amazon.awssdk.services.dynamodb.model.ExportTableToPointInTimeResponse;
import software.amazon.awssdk.services.dynamodb.model.ExportType;
import software.amazon.awssdk.services.dynamodb.model.ImportTableRequest;
import software.amazon.awssdk.services.dynamodb.model.ImportTableResponse;
import software.amazon.awssdk.services.dynamodb.model.InputCompressionType;
import software.amazon.awssdk.services.dynamodb.model.InputFormat;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.S3BucketSource;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.TableCreationParameters;
import software.amazon.awssdk.services.dynamodb.model.TableDescription;
import software.amazon.awssdk.services.dynamodb.model.UpdateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

@Slf4j
@Component
@RequiredArgsConstructor
public class DynamoDBConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "DYNAMODB";

    private static final int BATCH_WRITE_MAX_ITEMS = 25;
    private static final int MAX_ATTEMPTS_PER_BATCH = 50;

    private final AwsClientProvider awsClientProvider;
    private final DynamoDBHelper dynamoDBHelper;
    private final ConnectorRegistry connectorRegistry;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .migrationModes(List.of(MigrationMode.EXPORT_IMPORT, MigrationMode.ITEM_COPY))
                .supportsOutOfBandTelemetry(false)
                .supportsMultiBottleneckReporting(false)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE))
                .maxConcurrentOps(100)
                .sdkMajorVersion(1)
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
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> doExport(unit);
                case IMPORT -> doImport(unit);
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("DynamoDBConnector does not support REMEDIATE work units").build();
                case RIGHTSIZE -> doRightsize(unit);
                case BOOTSTRAP -> unsupportedBootstrap();
                case COPY -> doCopy(unit, params);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for table {} (operation {}): {}",
                    unit.getType(), unit.getTableName(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    @Override
    public Optional<TelemetrySample> readTelemetry() {
        return Optional.empty();
    }

    @Override
    public JobStatus queryJobStatus(String jobId) {
        return JobStatus.UNKNOWN;
    }

    @Override
    public HealthStatus healthCheck() {
        return HealthStatus.builder().healthy(true).detail("DynamoDBConnector: no bound target to health-check yet")
                .build();
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        DynamoDbClient client = awsClientProvider.getSourceDynamoDbClient(Region.of(unit.getSourceConnectionRef()));
        String tableArn = client.describeTable(
                DescribeTableRequest.builder().tableName(unit.getTableName()).build()).table().tableArn();

        ExportTableToPointInTimeResponse response = client.exportTableToPointInTime(
                ExportTableToPointInTimeRequest.builder()
                        .tableArn(tableArn)
                        .exportTime(Instant.now())
                        .s3Bucket(awsClientProvider.getStagingBucket())
                        .s3Prefix(s3Prefix(unit))
                        .exportType(ExportType.FULL_EXPORT)
                        .exportFormat(ExportFormat.DYNAMODB_JSON)
                        .build());
        ExportResponse captured = dynamoDBHelper.captureExportResponse(response.exportDescription());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).exportArn(captured.getExportArn())
                .jobId(Optional.ofNullable(captured.getExportArn())).build();
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        DynamoDbClient sourceClient = awsClientProvider.getSourceDynamoDbClient(Region.of(unit.getSourceConnectionRef()));
        DynamoDbClient destClient = awsClientProvider.getDestinationDynamoDbClient(Region.of(unit.getDestConnectionRef()));
        TableDescription sourceTable = sourceClient.describeTable(
                DescribeTableRequest.builder().tableName(unit.getTableName()).build()).table();

        ImportTableResponse response = destClient.importTable(ImportTableRequest.builder()
                .s3BucketSource(S3BucketSource.builder()
                        .s3Bucket(awsClientProvider.getStagingBucket())
                        .s3KeyPrefix(s3Prefix(unit))
                        .build())
                .inputFormat(InputFormat.DYNAMODB_JSON)
                .inputCompressionType(InputCompressionType.GZIP)
                .tableCreationParameters(TableCreationParameters.builder()
                        .tableName(unit.getTableName())
                        .attributeDefinitions(sourceTable.attributeDefinitions())
                        .keySchema(sourceTable.keySchema())
                        .billingMode(BillingMode.PAY_PER_REQUEST)
                        .build())
                .build());
        dynamoDBHelper.captureImportResponse(response.importTableDescription());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
    }

    /**
     * Scans the source table and writes every item to the destination table, which must already
     * exist. Write concurrency follows the RateController, so the engine's control loop sets it.
     * Scan order is fixed for a table, so the resume cursor is the last written item's primary key,
     * passed back to Scan as ExclusiveStartKey (what LastEvaluatedKey holds at a page boundary).
     */
    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        RateController controller = params.getRateController() != null
                ? params.getRateController()
                : RateController.fixed(params.getConcurrency());
        DynamoDbClient source = awsClientProvider.getSourceDynamoDbClient(Region.of(unit.getSourceConnectionRef()));
        DynamoDbClient dest = awsClientProvider.getDestinationDynamoDbClientWithoutRetries(
                Region.of(unit.getDestConnectionRef()), controller.maxConcurrency());
        String table = unit.getTableName();
        TableDescription described = source.describeTable(DescribeTableRequest.builder().tableName(table).build()).table();
        controller.onSourceDescribed(described.itemCount(), described.tableSizeBytes());

        List<String> keyNames = described.keySchema().stream().map(KeySchemaElement::attributeName).toList();
        ScanRequest.Builder scan = ScanRequest.builder().tableName(table);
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
        long sourceCount = itemCount(awsClientProvider.getSourceDynamoDbClient(Region.of(unit.getSourceConnectionRef())),
                unit.getTableName());
        long destCount = itemCount(awsClientProvider.getDestinationDynamoDbClient(Region.of(unit.getDestConnectionRef())),
                unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private long itemCount(DynamoDbClient client, String tableName) {
        return client.describeTable(DescribeTableRequest.builder().tableName(tableName).build()).table().itemCount();
    }

    private WorkUnitResult doRightsize(WorkUnit unit) {
        if (unit.getNewCapacity() == null) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("RIGHTSIZE work unit missing newCapacity").build();
        }
        DynamoDbClient client = awsClientProvider.getSourceDynamoDbClient(Region.of(unit.getSourceConnectionRef()));
        TableDescription table = client.describeTable(
                DescribeTableRequest.builder().tableName(unit.getTableName()).build()).table();
        long currentReadCapacity = table.provisionedThroughput() != null && table.provisionedThroughput().readCapacityUnits() != null
                ? table.provisionedThroughput().readCapacityUnits()
                : 5L;

        client.updateTable(UpdateTableRequest.builder()
                .tableName(unit.getTableName())
                .provisionedThroughput(ProvisionedThroughput.builder()
                        .readCapacityUnits(currentReadCapacity)
                        .writeCapacityUnits(unit.getNewCapacity().longValue())
                        .build())
                .build());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
    }

    private String s3Prefix(WorkUnit unit) {
        return unit.getOperationId() + "/" + unit.getTableName();
    }

    private WorkUnitResult unsupportedBootstrap() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("DynamoDBConnector does not support BOOTSTRAP work units").build();
    }
}
