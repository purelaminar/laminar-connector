package io.laminarplatform.connector.cosmosdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosItemResponse;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.util.CosmosPagedIterable;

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
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

class CosmosDBConnectorTest extends ConnectorTestHarness {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private CosmosDBConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        SecretsManagerCredentialResolver credentialResolver = mock(SecretsManagerCredentialResolver.class);
        when(credentialResolver.resolve(any())).thenReturn(new CosmosDBCredentials("unused-mocked-key"));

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
        CosmosDBConnector self = new CosmosDBConnector(new TargetRegistry(), mock(SecretsManagerCredentialResolver.class),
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
        CosmosDBConnector isolatedConnector = new CosmosDBConnector(targetRegistry, mock(SecretsManagerCredentialResolver.class),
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
    void exportFromWritesEveryItemAsJsonLinesAndUploadsToS3() throws Exception {
        CosmosContainer container = mock(CosmosContainer.class);
        JsonNode item1 = objectMapper.readTree("{\"id\":\"1\",\"name\":\"a\"}");
        JsonNode item2 = objectMapper.readTree("{\"id\":\"2\",\"name\":\"b\"}");
        CosmosPagedIterable<JsonNode> iterable = mock(CosmosPagedIterable.class);
        when(iterable.iterator()).thenReturn(List.of(item1, item2).iterator());
        when(container.queryItems(any(String.class), any(CosmosQueryRequestOptions.class), org.mockito.ArgumentMatchers.eq(JsonNode.class)))
                .thenReturn(iterable);

        S3Client s3Client = mock(S3Client.class);
        when(s3Client.putObject(any(PutObjectRequest.class), any(software.amazon.awssdk.core.sync.RequestBody.class)))
                .thenReturn(PutObjectResponse.builder().build());

        AwsClientProvider mockedAwsClientProvider = mock(AwsClientProvider.class);
        when(mockedAwsClientProvider.getStagingS3Client()).thenReturn(s3Client);
        CosmosDBConnector mockedConnector = new CosmosDBConnector(new TargetRegistry(),
                mock(SecretsManagerCredentialResolver.class), mockedAwsClientProvider, new ConnectorRegistry(), objectMapper);

        WorkUnit unit = sampleExportWorkUnit();
        var result = mockedConnector.exportFrom(container, unit);

        assertThat(result.getOutcome().name()).isEqualTo("SUCCESS");
        assertThat(result.getOpsCompleted()).isEqualTo(2);
        assertThat(result.getExportArn()).contains("cosmosdb/" + unit.getOperationId() + "/" + unit.getTableName());
        assertThat(result.getJobId()).isPresent();
        verify(s3Client).putObject(any(PutObjectRequest.class), any(software.amazon.awssdk.core.sync.RequestBody.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void importIntoUpsertsEveryStagedItemWithItsExtractedPartitionKey() throws Exception {
        Path staged = Files.createTempFile("cosmosdb-import-test-", ".jsonl");
        Files.writeString(staged, "{\"id\":\"1\",\"name\":\"a\"}\n{\"id\":\"2\",\"name\":\"b\"}\n");

        S3Client s3Client = mock(S3Client.class);
        when(s3Client.getObject(any(GetObjectRequest.class), any(Path.class))).thenAnswer(invocation -> {
            Path dest = invocation.getArgument(1);
            Files.copy(staged, dest, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            return GetObjectResponse.builder().build();
        });

        AwsClientProvider mockedAwsClientProvider = mock(AwsClientProvider.class);
        when(mockedAwsClientProvider.getStagingS3Client()).thenReturn(s3Client);
        CosmosDBConnector mockedConnector = new CosmosDBConnector(new TargetRegistry(),
                mock(SecretsManagerCredentialResolver.class), mockedAwsClientProvider, new ConnectorRegistry(), objectMapper);

        CosmosContainer container = mock(CosmosContainer.class);
        CosmosItemResponse<JsonNode> upsertResponse = mock(CosmosItemResponse.class);
        when(container.upsertItem(any(JsonNode.class), any(PartitionKey.class), any(CosmosItemRequestOptions.class)))
                .thenReturn(upsertResponse);

        WorkUnit unit = sampleExportWorkUnit();
        var result = mockedConnector.importInto(container, new CosmosDBConnectionConfig("endpoint", "db", "ref", "/id"), unit);

        assertThat(result.getOutcome().name()).isEqualTo("SUCCESS");
        assertThat(result.getOpsCompleted()).isEqualTo(2);
        verify(container).upsertItem(org.mockito.ArgumentMatchers.eq(objectMapper.readTree("{\"id\":\"1\",\"name\":\"a\"}")),
                org.mockito.ArgumentMatchers.eq(new PartitionKey("1")), any(CosmosItemRequestOptions.class));
        verify(container).upsertItem(org.mockito.ArgumentMatchers.eq(objectMapper.readTree("{\"id\":\"2\",\"name\":\"b\"}")),
                org.mockito.ArgumentMatchers.eq(new PartitionKey("2")), any(CosmosItemRequestOptions.class));
        Files.deleteIfExists(staged);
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
}
