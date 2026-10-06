package io.laminarplatform.connector.dynamodb.support;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.stereotype.Component;

import io.laminarplatform.connector.dynamodb.support.ExportResponse;
import io.laminarplatform.connector.dynamodb.support.ExportStatus;
import io.laminarplatform.connector.dynamodb.support.ImportResponse;
import io.laminarplatform.connector.dynamodb.support.ImportStatus;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.enhanced.dynamodb.Expression;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.Key.Builder;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse;
import software.amazon.awssdk.services.dynamodb.model.ExportDescription;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ImportTableDescription;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.TableCreationParameters;
import software.amazon.awssdk.services.dynamodb.model.TableStatus;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;

@Slf4j
@Component
public final class DynamoDBHelper {

    public static class FilterExpressionBuilder {
        private final Map<String, AttributeValue> expressionValues = new HashMap<>();
        private final StringBuilder expression = new StringBuilder();

        public FilterExpressionBuilder addCondition(String fieldName, String operator, AttributeValue value) {
            if (expression.length() > 0) {
                expression.append(" AND ");
            }
            String placeholder = ":" + fieldName;
            expression.append(String.format("%s %s %s", fieldName, operator, placeholder));
            expressionValues.put(placeholder, value);
            return this;
        }

        public Expression build() {
            return Expression.builder()
                    .expression(expression.toString())
                    .expressionValues(expressionValues)
                    .build();
        }
    }

    public QueryConditional buildQueryConditional(String partitionKey, String sortKey) {
        Builder keyBuilder = Key.builder().partitionValue(partitionKey);
        if (StringUtils.isNotBlank(sortKey)) {
            keyBuilder = keyBuilder.sortValue(sortKey);
        }
        return QueryConditional.keyEqualTo(keyBuilder.build());
    }

    public AttributeValue buildStringAttributeValue(String value) {
        return AttributeValue.builder().s(value).build();
    }

    public AttributeValue buildBooleanAttributeValue(Boolean value) {
        return AttributeValue.builder().bool(value).build();
    }

    public ImportResponse captureImportResponse(ImportTableDescription tableDescription) {
        TableCreationParameters tableCreationParameters = tableDescription.tableCreationParameters();
        Validate.notNull(tableCreationParameters, "TableCreationParameters is null in the response");
        try {
            final ImportStatus importStatus = ImportStatus.fromString(tableDescription.importStatus().toString());
            return ImportResponse.builder()
                    .importStatus(importStatus)
                    .importArn(tableDescription.importArn())
                    .startTime(tableDescription.startTime())
                    .endTime(tableDescription.endTime())
                    .errorCount(tableDescription.errorCount())
                    .processedItemCount(tableDescription.processedItemCount())
                    .importedItemCount(tableDescription.importedItemCount())
                    .build();
        } catch (final Exception e) {
            throw new RuntimeException("Failed to flatten ImportTableResponse", e);
        }
    }

    public ExportResponse captureExportResponse(ExportDescription exportDescription) {
        try {
            final ExportStatus exportStatus = Optional.ofNullable(exportDescription.exportStatus())
                    .map(status -> ExportStatus.fromString(status.toString()))
                    .orElse(null);
            return ExportResponse.builder()
                    .exportArn(exportDescription.exportArn())
                    .exportStatus(exportStatus)
                    .startTime(exportDescription.startTime())
                    .endTime(exportDescription.endTime())
                    .build();
        } catch (final Exception e) {
            throw new RuntimeException("Failed to capture ExportDescription", e);
        }
    }

    public boolean doesTableExist(DynamoDbClient dynamoDbClient, String tableName) {
        try {
            final DescribeTableResponse response = dynamoDbClient.describeTable(
                    DescribeTableRequest.builder().tableName(tableName).build());
            return response.table().tableStatus() == TableStatus.ACTIVE;
        } catch (final Exception e) {
            log.error("Error checking if table exists: {}", tableName, e);
            return false;
        }
    }

    public void createTable(DynamoDbClient dynamoDbClient, String tableName) {
        final CreateTableRequest request = CreateTableRequest.builder()
                .tableName(tableName)
                .keySchema(
                        KeySchemaElement.builder().attributeName("requestId").keyType(KeyType.HASH).build(),
                        KeySchemaElement.builder().attributeName("migrationId").keyType(KeyType.RANGE).build())
                .attributeDefinitions(List.of(
                        AttributeDefinition.builder().attributeName("requestId").attributeType("S").build(),
                        AttributeDefinition.builder().attributeName("migrationId").attributeType("S").build()))
                .billingMode(BillingMode.PAY_PER_REQUEST)
                .build();
        dynamoDbClient.createTable(request);
        verifyTableReadWriteAccess(dynamoDbClient, tableName);
    }

    public void verifyTableReadWriteAccess(DynamoDbClient dynamoDbClient, String tableName) {
        final String testItemKey = "test-item";
        final String testItemSortKey = "test-sort-item";
        final Map<String, AttributeValue> testItemAttributes = new HashMap<>();
        testItemAttributes.put("requestId", buildStringAttributeValue(testItemKey));
        testItemAttributes.put("migrationId", buildStringAttributeValue(testItemSortKey));
        testItemAttributes.put("tableValue", buildStringAttributeValue("test-value"));

        putItem(dynamoDbClient, tableName, testItemAttributes);
        log.info("Successful [PREFLIGHT]-[putItem] in: {}", tableName);

        getItem(dynamoDbClient, tableName, Map.of(
                "requestId", buildStringAttributeValue(testItemKey),
                "migrationId", buildStringAttributeValue(testItemSortKey)));
        log.info("Successful [PREFLIGHT]-[getItem] in: {}", tableName);

        updateItem(dynamoDbClient, tableName,
                Map.of("requestId", buildStringAttributeValue(testItemKey),
                        "migrationId", buildStringAttributeValue(testItemSortKey)),
                "SET tableValue = :newValue",
                Map.of(":newValue", buildStringAttributeValue("updated-value")));
        log.info("Successful [PREFLIGHT]-[updateItem] in: {}", tableName);

        deleteItem(dynamoDbClient, tableName,
                Map.of("requestId", buildStringAttributeValue(testItemKey),
                        "migrationId", buildStringAttributeValue(testItemSortKey)));
        log.info("Successful [PREFLIGHT]-[deleteItem] in: {}", tableName);
    }

    public void putItem(DynamoDbClient dynamoDbClient, String tableName, Map<String, AttributeValue> itemAttributes) {
        try {
            dynamoDbClient.putItem(PutItemRequest.builder().tableName(tableName).item(itemAttributes).build());
        } catch (ResourceNotFoundException e) {
            throw new RuntimeException("DynamoDB table not found: " + tableName, e);
        } catch (final Exception e) {
            throw new RuntimeException("Failed to write to DynamoDB table: " + tableName, e);
        }
    }

    public void getItem(DynamoDbClient dynamoDbClient, String tableName, Map<String, AttributeValue> key) {
        try {
            dynamoDbClient.getItem(GetItemRequest.builder().tableName(tableName).key(key).build());
        } catch (final Exception e) {
            throw new RuntimeException("Failed to read from DynamoDB table: " + tableName, e);
        }
    }

    public void updateItem(DynamoDbClient dynamoDbClient, String tableName, Map<String, AttributeValue> key,
            String updateExpression, Map<String, AttributeValue> expressionAttributeValues) {
        try {
            dynamoDbClient.updateItem(UpdateItemRequest.builder()
                    .tableName(tableName).key(key)
                    .updateExpression(updateExpression)
                    .expressionAttributeValues(expressionAttributeValues)
                    .build());
        } catch (final Exception e) {
            throw new RuntimeException("Failed to update item in DynamoDB table: " + tableName, e);
        }
    }

    public void deleteItem(DynamoDbClient dynamoDbClient, String tableName, Map<String, AttributeValue> key) {
        try {
            dynamoDbClient.deleteItem(DeleteItemRequest.builder().tableName(tableName).key(key).build());
        } catch (final Exception e) {
            throw new RuntimeException("Failed to delete item from DynamoDB table: " + tableName, e);
        }
    }
}
