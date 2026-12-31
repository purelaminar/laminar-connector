package io.laminarplatform.connector.dynamodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;

class DynamoCountItemsTest {

    @Test
    void countsEveryPageAndResumesFromTheSamePageAfterAThrottle() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        Map<String, AttributeValue> afterPage1 = Map.of("pk", AttributeValue.fromS("item-0060000"));
        List<ScanRequest> requests = new ArrayList<>();
        when(client.scan(any(ScanRequest.class))).thenAnswer(inv -> {
            ScanRequest r = inv.getArgument(0);
            requests.add(r);
            return switch (requests.size()) {
                case 1 -> ScanResponse.builder().count(60_000).lastEvaluatedKey(afterPage1).build();
                case 2 -> throw ProvisionedThroughputExceededException.builder().message("throttled")
                        .awsErrorDetails(AwsErrorDetails.builder().errorCode("ProvisionedThroughputExceededException").build())
                        .build();
                default -> ScanResponse.builder().count(60_000).build();
            };
        });

        assertThat(DynamoDBConnector.countItems(client, "bench-120000", 0)).isEqualTo(120_000);
        assertThat(requests).hasSize(3);
        assertThat(requests.get(0).hasExclusiveStartKey()).isFalse();
        assertThat(requests.get(1).exclusiveStartKey()).isEqualTo(afterPage1);
        assertThat(requests.get(2).exclusiveStartKey()).isEqualTo(afterPage1);
    }
}
