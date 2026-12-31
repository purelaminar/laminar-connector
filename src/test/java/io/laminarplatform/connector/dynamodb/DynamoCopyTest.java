package io.laminarplatform.connector.dynamodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;
import software.amazon.awssdk.services.dynamodb.paginators.ScanIterable;

class DynamoCopyTest {

    private static final int ITEMS = 60;

    private final DynamoDbClient source = mock(DynamoDbClient.class);
    private final DynamoDbClient dest = mock(DynamoDbClient.class);
    private final AtomicReference<ScanRequest> firstScan = new AtomicReference<>();
    private final Set<String> written = ConcurrentHashMap.newKeySet();
    private DynamoDBConnector connector;

    @BeforeEach
    void setUp() {
        AwsClientProvider clients = mock(AwsClientProvider.class);
        when(clients.getSourceDynamoDbClient(any(), any())).thenReturn(source);
        when(clients.getDestinationDynamoDbClientWithoutRetries(any(), any(), anyInt())).thenReturn(dest);
        connector = new DynamoDBConnector(clients, new ConnectorRegistry(), mock(TargetRegistry.class));

        when(source.describeTable(any(DescribeTableRequest.class))).thenReturn(DescribeTableResponse.builder()
                .table(t -> t.itemCount((long) ITEMS).tableSizeBytes(6000L)
                        .keySchema(KeySchemaElement.builder().attributeName("pk").keyType(KeyType.HASH).build())).build());
        when(source.scanPaginator(any(ScanRequest.class))).thenAnswer(call -> {
            firstScan.set(call.getArgument(0));
            return new ScanIterable(source, call.getArgument(0));
        });
        when(source.scan(any(ScanRequest.class))).thenAnswer(call -> {
            ScanRequest request = call.getArgument(0);
            return request.hasExclusiveStartKey()
                    ? ScanResponse.builder().items(items(ITEMS / 2, ITEMS)).build()
                    : ScanResponse.builder().items(items(0, ITEMS / 2)).lastEvaluatedKey(item(ITEMS / 2 - 1)).build();
        });
    }

    @Test
    void writesEveryItemDespiteAThrottledBatchAndOnesDynamoLeftUnprocessed() {
        AtomicInteger calls = new AtomicInteger();
        onWrite(request -> {
            List<WriteRequest> puts = request.requestItems().get("orders");
            int call = calls.incrementAndGet();
            if (call == 1) {
                throw ProvisionedThroughputExceededException.builder().awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode("ProvisionedThroughputExceededException").build()).build();
            }
            List<WriteRequest> unprocessed = call == 2 ? puts.subList(0, 3) : List.of();
            puts.subList(unprocessed.size(), puts.size()).forEach(p -> written.add(p.putRequest().item().get("pk").s()));
            return BatchWriteItemResponse.builder()
                    .unprocessedItems(unprocessed.isEmpty() ? Map.of() : Map.of("orders", unprocessed)).build();
        });

        WorkUnitResult result = copy(null);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(written).hasSize(ITEMS);
    }

    @Test
    void aResumedCopyStartsAfterItsCursor() {
        onWrite(request -> BatchWriteItemResponse.builder().unprocessedItems(Map.of()).build());

        copy(DynamoDBConnector.encodeKey(item(29), List.of("pk")));

        assertThat(firstScan.get().exclusiveStartKey()).isEqualTo(item(29));
    }

    @Test
    void aMissingDestinationTableFailsTheCopy() {
        onWrite(request -> {
            throw ResourceNotFoundException.builder().message("no such table").awsErrorDetails(
                    AwsErrorDetails.builder().errorCode("ResourceNotFoundException").errorMessage("no such table").build()).build();
        });

        assertThat(copy(null).getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
    }

    private WorkUnitResult copy(String resumeAfter) {
        return connector.execute(WorkUnit.builder().operationId("op-1").tableName("orders").type(WorkUnitType.COPY)
                .sourceConnectionRef("us-east-1").destConnectionRef("us-west-2").build(),
                DispatchParams.builder().concurrency(2).resumeAfter(resumeAfter).build());
    }

    private void onWrite(Function<BatchWriteItemRequest, BatchWriteItemResponse> behaviour) {
        when(dest.batchWriteItem(ArgumentMatchers.<Consumer<BatchWriteItemRequest.Builder>>any())).thenAnswer(call -> {
            BatchWriteItemRequest.Builder request = BatchWriteItemRequest.builder();
            call.<Consumer<BatchWriteItemRequest.Builder>>getArgument(0).accept(request);
            return behaviour.apply(request.build());
        });
    }

    private static List<Map<String, AttributeValue>> items(int from, int to) {
        return IntStream.range(from, to).mapToObj(DynamoCopyTest::item).toList();
    }

    private static Map<String, AttributeValue> item(int i) {
        return Map.of("pk", AttributeValue.fromS("item-" + i));
    }

    @Test
    void aChecksumReadsEveryPageOfBothTablesConsistently() {
        AwsClientProvider clients = mock(AwsClientProvider.class);
        when(clients.getSourceDynamoDbClient(any(), any())).thenReturn(source);
        when(clients.getDestinationDynamoDbClient(any(), any())).thenReturn(dest);
        List<ScanRequest> destScans = new ArrayList<>();
        List<Map<String, AttributeValue>> copied = new ArrayList<>(items(0, ITEMS));
        when(dest.scan(any(ScanRequest.class))).thenAnswer(call -> {
            destScans.add(call.getArgument(0));
            return ScanResponse.builder().items(copied).build();
        });
        DynamoDBConnector checking = new DynamoDBConnector(clients, new ConnectorRegistry(), mock(TargetRegistry.class));
        WorkUnit unit = WorkUnit.builder().operationId("op").tableName("orders").type(WorkUnitType.VALIDATE).checksum(true)
                .sourceConnectionRef("us-east-1").destConnectionRef("us-west-2").build();

        WorkUnitResult same = checking.execute(unit, null);
        assertThat(same.getFailureReason()).isNull();
        assertThat(same.getItemsDiffering()).isZero();
        assertThat(same.getSourceCount()).isEqualTo(ITEMS);
        assertThat(destScans.get(0).consistentRead()).isTrue();

        copied.set(5, Map.of("pk", AttributeValue.fromS("item-5"), "extra", AttributeValue.fromNul(true)));
        assertThat(checking.execute(unit, null).getItemsDiffering()).isEqualTo(1);
    }

    @Test
    void equalValuesReadTheSameWhateverOrderDynamoReturnsThemIn() {
        assertThat(DynamoDBConnector.canonical(AttributeValue.fromSs(List.of("b", "a"))))
                .isEqualTo(DynamoDBConnector.canonical(AttributeValue.fromSs(List.of("a", "b"))));
        assertThat(DynamoDBConnector.canonical(AttributeValue.fromL(List.of(AttributeValue.fromN("1"), AttributeValue.fromN("2")))))
                .isNotEqualTo(DynamoDBConnector.canonical(AttributeValue.fromL(List.of(AttributeValue.fromN("2"), AttributeValue.fromN("1")))));
        assertThat(DynamoDBConnector.canonical(AttributeValue.fromS("1"))).isNotEqualTo(DynamoDBConnector.canonical(AttributeValue.fromN("1")));
        // Text that looks like the punctuation between values must not pass for it.
        assertThat(DynamoDBConnector.canonical(AttributeValue.fromSs(List.of("a,1:b"))))
                .isNotEqualTo(DynamoDBConnector.canonical(AttributeValue.fromSs(List.of("a", "b"))));
    }
}
