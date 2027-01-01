package io.laminarplatform.connector.dynamodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.DescribeExportRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeExportResponse;
import software.amazon.awssdk.services.dynamodb.model.DescribeImportRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeImportResponse;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse;
import software.amazon.awssdk.services.dynamodb.model.ExportStatus;
import software.amazon.awssdk.services.dynamodb.model.ExportTableToPointInTimeRequest;
import software.amazon.awssdk.services.dynamodb.model.ExportTableToPointInTimeResponse;
import software.amazon.awssdk.services.dynamodb.model.ImportStatus;
import software.amazon.awssdk.services.dynamodb.model.ImportTableRequest;
import software.amazon.awssdk.services.dynamodb.model.ImportTableResponse;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProjectionType;
import software.amazon.awssdk.services.dynamodb.model.TableDescription;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.paginators.ListObjectsV2Iterable;

/** Against a mocked AWS: no emulator has these calls. */
@SuppressWarnings("unchecked") // the SDK builders take generic varargs
class DynamoExportImportTest {

    private static final String EXPORTS = "dynamodb/acme/op/orders/AWSDynamoDB/";

    private final DynamoDbClient dynamo = mock(DynamoDbClient.class);
    private final S3Client s3 = mock(S3Client.class);
    private final Queue<DescribeExportResponse> exports = new ArrayDeque<>();
    private final Queue<DescribeImportResponse> imports = new ArrayDeque<>();
    private ExportTableToPointInTimeRequest exportRequest;
    private ImportTableRequest importRequest;
    private DynamoDBConnector connector;
    private List<String> keys;

    @BeforeEach
    void setUp() {
        AwsClientProvider aws = new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "staging", "us-east-1", "", true) {
            @Override
            public DynamoDbClient getSourceDynamoDbClient(Region region, TenantRole role) {
                return dynamo;
            }

            @Override
            public DynamoDbClient getDestinationDynamoDbClient(Region region, TenantRole role) {
                return dynamo;
            }

            @Override
            public S3Client getStagingS3Client() {
                return s3;
            }

            @Override
            public String getStagingBucketOwner() {
                return "111122223333";
            }
        };
        TargetRegistry targets = new TargetRegistry();
        for (String id : List.of("src", "dst")) {
            targets.register(Target.builder().targetId(id).tenantId("acme").connectorType("DYNAMODB")
                    .connectionConfig(Map.of("region", "us-east-1", "roleArn", "arn:aws:iam::444455556666:role/laminar")).build());
        }
        connector = new DynamoDBConnector(aws, new ConnectorRegistry(), targets, Duration.ofMillis(1));

        table(t -> t.globalSecondaryIndexes(g -> g.indexName("by-day").keySchema(k -> k.attributeName("day").keyType(KeyType.HASH))
                .projection(p -> p.projectionType(ProjectionType.ALL)).indexArn("ignored")));
        when(dynamo.exportTableToPointInTime(DynamoExportImportTest.<ExportTableToPointInTimeRequest.Builder>anyRequest())).thenAnswer(call -> {
            exportRequest = ExportTableToPointInTimeRequest.builder().applyMutation(call.getArgument(0)).build();
            return ExportTableToPointInTimeResponse.builder()
                    .exportDescription(e -> e.exportArn("export").exportStatus(ExportStatus.IN_PROGRESS)).build();
        });
        when(dynamo.describeExport(DynamoExportImportTest.<DescribeExportRequest.Builder>anyRequest())).thenAnswer(call -> exports.remove());
        when(dynamo.importTable(DynamoExportImportTest.<ImportTableRequest.Builder>anyRequest())).thenAnswer(call -> {
            importRequest = ImportTableRequest.builder().applyMutation(call.getArgument(0)).build();
            return ImportTableResponse.builder()
                    .importTableDescription(i -> i.importArn("import").importStatus(ImportStatus.IN_PROGRESS)).build();
        });
        when(dynamo.describeImport(DynamoExportImportTest.<DescribeImportRequest.Builder>anyRequest())).thenAnswer(call -> imports.remove());
        listTheBucket();
        bucketHolds(EXPORTS + "01-a/manifest-summary.json", EXPORTS + "01-a/data/x.json.gz",
                EXPORTS + "02-b/manifest-summary.json", EXPORTS + "02-b/data/y.json.gz", EXPORTS + "03-unfinished/data/z.json.gz");
    }

    private static <T> Consumer<T> anyRequest() {
        return any();
    }

    private void table(Consumer<TableDescription.Builder> more) {
        doReturn(DescribeTableResponse.builder()
                .table(t -> more.accept(t.tableArn("table").keySchema(k -> k.attributeName("id").keyType(KeyType.HASH))
                        .attributeDefinitions(a -> a.attributeName("id").attributeType("S"), a -> a.attributeName("day").attributeType("S"))))
                .build()).when(dynamo).describeTable(DynamoExportImportTest.<DescribeTableRequest.Builder>anyRequest());
    }

    private void bucketHolds(String... names) {
        keys = List.of(names);
    }

    private void listTheBucket() {
        when(s3.listObjectsV2(any(ListObjectsV2Request.class))).thenAnswer(call -> ListObjectsV2Response.builder()
                .contents(keys.stream().filter(key -> key.startsWith(call.<ListObjectsV2Request>getArgument(0).prefix()))
                        .map(key -> S3Object.builder().key(key).build()).toList()).build());
        when(s3.listObjectsV2Paginator(DynamoExportImportTest.<ListObjectsV2Request.Builder>anyRequest())).thenAnswer(call ->
                new ListObjectsV2Iterable(s3, ListObjectsV2Request.builder().applyMutation(call.getArgument(0)).build()));
    }

    private WorkUnitResult run(WorkUnitType type) {
        return connector.execute(WorkUnit.builder().operationId("op").tableName("orders").type(type)
                .sourceConnectionRef("src").destConnectionRef("dst").build(), DispatchParams.builder().concurrency(1).build());
    }

    private void exportBecomes(ExportStatus... statuses) {
        Stream.of(statuses).forEach(status -> exports.add(DescribeExportResponse.builder().exportDescription(e -> e.exportArn("export")
                .exportStatus(status).billedSizeBytes(7L).failureCode("S3AccessDenied").failureMessage("no")).build()));
    }

    private void importBecomes(long errors, ImportStatus... statuses) {
        Stream.of(statuses).forEach(status -> imports.add(DescribeImportResponse.builder().importTableDescription(i -> i.importArn("import")
                .importStatus(status).errorCount(errors).failureCode("Bad").failureMessage("no")).build()));
    }

    @Test
    void anExportSucceedsOnlyOnceAwsHasFinishedIt() {
        exportBecomes(ExportStatus.IN_PROGRESS, ExportStatus.COMPLETED);

        WorkUnitResult result = run(WorkUnitType.EXPORT);

        assertThat(result.getFailureReason()).isNull();
        assertThat(result.getBytesTransferred()).isEqualTo(7);
        assertThat(exports).isEmpty();
        assertThat(exportRequest.s3Prefix()).isEqualTo("dynamodb/acme/op/orders");
        assertThat(exportRequest.s3BucketOwner()).isEqualTo("111122223333");

        exportBecomes(ExportStatus.IN_PROGRESS, ExportStatus.FAILED);
        assertThat(run(WorkUnitType.EXPORT).getFailureReason()).contains("FAILED", "S3AccessDenied");
    }

    @Test
    void anImportReadsTheLatestFinishedExportAndKeepsTheIndexes() {
        importBecomes(0, ImportStatus.IN_PROGRESS, ImportStatus.COMPLETED);

        assertThat(run(WorkUnitType.IMPORT).getFailureReason()).isNull();

        assertThat(imports).isEmpty();
        assertThat(importRequest.s3BucketSource().s3KeyPrefix()).isEqualTo(EXPORTS + "02-b/data/");
        assertThat(importRequest.tableCreationParameters().globalSecondaryIndexes()).singleElement()
                .satisfies(index -> assertThat(index.indexName()).isEqualTo("by-day"));
    }

    /** With the same token, AWS answers with the job it already has. */
    @Test
    void aTableRunAgainAfterARestartAsksForTheSameJobs() {
        exportBecomes(ExportStatus.COMPLETED, ExportStatus.COMPLETED, ExportStatus.COMPLETED);
        run(WorkUnitType.EXPORT);
        String export = exportRequest.clientToken();
        run(WorkUnitType.EXPORT);
        assertThat(exportRequest.clientToken()).isNotBlank().isEqualTo(export);

        importBecomes(0, ImportStatus.COMPLETED, ImportStatus.COMPLETED);
        run(WorkUnitType.IMPORT);
        String imported = importRequest.clientToken();
        run(WorkUnitType.IMPORT);
        assertThat(importRequest.clientToken()).isNotBlank().isEqualTo(imported);
        connector.execute(WorkUnit.builder().operationId("op").tableName("customers").type(WorkUnitType.EXPORT)
                .sourceConnectionRef("src").destConnectionRef("dst").build(), DispatchParams.builder().concurrency(1).build());
        assertThat(exportRequest.clientToken()).as("another table is another job").isNotEqualTo(export);
    }

    @Test
    void anImportThatFailedOrSkippedItemsIsNotASuccess() {
        importBecomes(3, ImportStatus.COMPLETED);
        assertThat(run(WorkUnitType.IMPORT).getFailureReason()).startsWith("3 items were not imported");
        importBecomes(0, ImportStatus.CANCELLING, ImportStatus.CANCELLED);
        assertThat(run(WorkUnitType.IMPORT).getFailureReason()).contains("CANCELLED");

        importRequest = null;
        bucketHolds(EXPORTS + "03-unfinished/data/z.json.gz");
        assertThat(run(WorkUnitType.IMPORT).getFailureReason()).startsWith("No finished export");
        table(t -> t.localSecondaryIndexes(i -> i.indexName("local")));
        assertThat(run(WorkUnitType.IMPORT).getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(importRequest).as("nothing was started").isNull();
    }
}
