package io.laminarplatform.connector.dynamodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

class DynamoScanCursorTest {

    @Test
    void theItemsPrimaryKeyRoundTripsAsAnExclusiveStartKey() {
        Map<String, AttributeValue> item = Map.of(
                "pk", AttributeValue.fromS("item-0000042"),
                "sk", AttributeValue.fromN("7"),
                "payload", AttributeValue.fromS("not part of the key"));
        String cursor = DynamoDBConnector.encodeKey(item, List.of("pk", "sk"));

        assertThat(DynamoDBConnector.decodeKey(cursor)).isEqualTo(Map.of(
                "pk", AttributeValue.fromS("item-0000042"), "sk", AttributeValue.fromN("7")));

        Map<String, AttributeValue> binary = Map.of("pk", AttributeValue.fromB(SdkBytes.fromUtf8String("ab")));
        assertThat(DynamoDBConnector.decodeKey(DynamoDBConnector.encodeKey(binary, List.of("pk")))).isEqualTo(binary);
    }

    @Test
    void anItemWithoutItsKeyGetsNoCursor() {
        assertThat(DynamoDBConnector.encodeKey(Map.of("other", AttributeValue.fromS("x")), List.of("pk"))).isNull();
    }
}
