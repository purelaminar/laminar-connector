package io.laminarplatform.connector.dynamodb;

import org.junit.jupiter.api.BeforeEach;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.dynamodb.support.DynamoDBHelper;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

class DynamoDBConnectorHarnessTest extends ConnectorTestHarness {

    private DynamoDBConnector connector;

    @BeforeEach
    void setUp() {
        connector = new DynamoDBConnector(
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new DynamoDBHelper(),
                new ConnectorRegistry(), new TargetRegistry());
    }

    @Override
    protected LaminarConnector connector() {
        return connector;
    }

    @Override
    protected WorkUnit sampleExportWorkUnit() {
        return WorkUnit.builder()
                .workUnitId("wu-dynamodb-export").operationId("op-dynamodb").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef("us-east-1").destConnectionRef("us-west-2")
                .build();
    }
}
