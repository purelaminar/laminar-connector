package io.laminarplatform.connector.cosmosdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.util.CosmosPagedIterable;

import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

class CosmosDBConnectorTest extends ConnectorTestHarness {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private CosmosDBConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        CredentialResolver<CosmosDBCredentials> credentialResolver = ref -> new CosmosDBCredentials("unused-mocked-key");

        connector = new CosmosDBConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry(), objectMapper);

        Target target = targetRegistry.register(Target.builder()
                .targetId("cosmosdb-target")
                .connectorType(CosmosDBConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "endpoint", "https://laminar-nonexistent-test-account.documents.azure.com:443/",
                        "database", "laminar"))
                .credentialRef("unused-mocked-ref")
                .build());
        targetId = target.getTargetId();
    }

    @Override
    protected LaminarConnector connector() {
        return connector;
    }

    @Override
    protected WorkUnit sampleExportWorkUnit() {
        return WorkUnit.builder()
                .workUnitId("wu-cosmosdb-export").operationId("op-cosmosdb").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderAzureCosmosdbConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        CosmosDBConnector self = new CosmosDBConnector(new TargetRegistry(), ref -> null,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                registry, objectMapper);
        self.register();
        assertThat(registry.get("AZURE_COSMOSDB")).isSameAs(self);
    }

    @Test
    void resolveConfigDefaultsPartitionKeyPathToId() {
        CosmosDBConnectionConfig config = connector.resolveConfig(targetId);

        assertThat(config.getEndpoint()).isEqualTo("https://laminar-nonexistent-test-account.documents.azure.com:443/");
        assertThat(config.getDatabase()).isEqualTo("laminar");
        assertThat(config.getPartitionKeyPath()).isEqualTo("/id");
    }

    @Test
    void resolveConfigHonorsAnExplicitPartitionKeyPathOverride() {
        TargetRegistry targetRegistry = new TargetRegistry();
        CosmosDBConnector isolatedConnector = new CosmosDBConnector(targetRegistry, ref -> null,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry(), objectMapper);
        Target target = targetRegistry.register(Target.builder()
                .targetId("cosmosdb-custom-pk-target")
                .connectorType(CosmosDBConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("endpoint", "https://example.documents.azure.com:443/",
                        "database", "laminar", "partitionKeyPath", "/customerId"))
                .credentialRef("unused")
                .build());

        CosmosDBConnectionConfig config = isolatedConnector.resolveConfig(target.getTargetId());

        assertThat(config.getPartitionKeyPath()).isEqualTo("/customerId");
    }

    @Test
    @SuppressWarnings("unchecked")
    void validateBetweenReportsRealCountsFromBothContainers() {
        CosmosContainer sourceContainer = mock(CosmosContainer.class);
        CosmosContainer destContainer = mock(CosmosContainer.class);
        stubCount(sourceContainer, 5L);
        stubCount(destContainer, 3L);

        var result = connector.validateBetween(sourceContainer, destContainer);

        assertThat(result.getOutcome().name()).isEqualTo("SUCCESS");
        assertThat(result.getSourceCount()).isEqualTo(5L);
        assertThat(result.getDestCount()).isEqualTo(3L);
        assertThat(result.isValidationMismatch()).isTrue();
    }

    @SuppressWarnings("unchecked")
    private void stubCount(CosmosContainer container, long count) {
        CosmosPagedIterable<Long> iterable = mock(CosmosPagedIterable.class);
        when(iterable.iterator()).thenReturn(List.of(count).iterator());
        when(container.queryItems(any(String.class), any(CosmosQueryRequestOptions.class), org.mockito.ArgumentMatchers.eq(Long.class)))
                .thenReturn(iterable);
    }

    @Test
    void aChecksumIgnoresFieldOrderAndWhatCosmosAddsButNotAChangedValue() throws Exception {
        ContentDigest original = connector.digest(containing("{\"id\":\"1\",\"o\":{\"a\":1,\"b\":[1,2]},\"_ts\":5,\"_etag\":\"x\"}"));

        assertThat(ContentDigest.differingItems(original,
                connector.digest(containing("{\"_ts\":9,\"o\":{\"b\":[1,2],\"a\":1},\"id\":\"1\"}")))).isZero();
        assertThat(ContentDigest.differingItems(original,
                connector.digest(containing("{\"id\":\"1\",\"o\":{\"a\":1,\"b\":[2,1]}}")))).isEqualTo(1);
    }

    @SuppressWarnings("unchecked")
    private CosmosContainer containing(String json) throws Exception {
        CosmosPagedIterable<ObjectNode> items = mock(CosmosPagedIterable.class);
        when(items.iterator()).thenReturn(List.of((ObjectNode) objectMapper.readTree(json)).iterator());
        CosmosContainer container = mock(CosmosContainer.class);
        when(container.queryItems(any(String.class), any(CosmosQueryRequestOptions.class),
                org.mockito.ArgumentMatchers.eq(ObjectNode.class))).thenReturn(items);
        return container;
    }
}
