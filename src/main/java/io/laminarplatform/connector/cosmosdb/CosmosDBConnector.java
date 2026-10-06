package io.laminarplatform.connector.cosmosdb;

import java.io.IOException;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import com.azure.cosmos.ConsistencyLevel;
import com.azure.cosmos.CosmosClient;
import com.azure.cosmos.CosmosClientBuilder;
import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JobStatus;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

@Slf4j
@Component
@RequiredArgsConstructor
public class CosmosDBConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "AZURE_COSMOSDB";
    private static final String S3_KEY_PREFIX = "cosmosdb/";
    private static final String COUNT_QUERY = "SELECT VALUE COUNT(1) FROM c";
    private static final String SELECT_ALL_QUERY = "SELECT * FROM c";

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<CosmosDBCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;
    private final ObjectMapper objectMapper;

    private volatile CosmosDBConnectionConfig lastUsedConfig;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsOutOfBandTelemetry(false)
                .supportsMultiBottleneckReporting(false)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(50)
                .sdkMajorVersion(1)
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK),
            Set.of(ProbeShape.READ_PROBE), Set.of(), 50);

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
                        .failureReason("CosmosDBConnector does not support REMEDIATE work units").build();
                case RIGHTSIZE -> WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("CosmosDBConnector does not support RIGHTSIZE work units").build();
                case COPY -> WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("CosmosDBConnector does not support COPY work units").build();
                case BOOTSTRAP -> WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("CosmosDBConnector does not support BOOTSTRAP work units").build();
            };
        } catch (RuntimeException | IOException e) {
            log.error("{} work unit failed for container {} (operation {}): {}",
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
        CosmosDBConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("CosmosDBConnector: no bound target to health-check yet")
                    .build();
        }
        try (CosmosClient client = buildClient(config)) {
            client.getDatabase(config.getDatabase()).read();
            return HealthStatus.builder().healthy(true).detail("Connected to database " + config.getDatabase()).build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) throws IOException {
        CosmosDBConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        try (CosmosClient client = buildClient(config)) {
            return exportFrom(container(client, config, unit.getTableName()), unit);
        }
    }

    private WorkUnitResult doImport(WorkUnit unit) throws IOException {
        CosmosDBConnectionConfig config = resolveConfig(unit.getDestConnectionRef());
        try (CosmosClient client = buildClient(config)) {
            return importInto(container(client, config, unit.getTableName()), config, unit);
        }
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        CosmosDBConnectionConfig sourceConfig = resolveConfig(unit.getSourceConnectionRef());
        CosmosDBConnectionConfig destConfig = resolveConfig(unit.getDestConnectionRef());
        try (CosmosClient sourceClient = buildClient(sourceConfig); CosmosClient destClient = buildClient(destConfig)) {
            return validateBetween(container(sourceClient, sourceConfig, unit.getTableName()),
                    container(destClient, destConfig, unit.getTableName()));
        }
    }

    WorkUnitResult exportFrom(CosmosContainer container, WorkUnit unit) throws IOException {
        Path dumpFile = Files.createTempFile("laminar-cosmosdb-export-", ".jsonl");
        long itemCount = 0;
        CosmosPagedIterable<JsonNode> items = container.queryItems(SELECT_ALL_QUERY, new CosmosQueryRequestOptions(), JsonNode.class);
        try (BufferedWriter writer = Files.newBufferedWriter(dumpFile, StandardCharsets.UTF_8)) {
            for (JsonNode item : items) {
                writer.write(objectMapper.writeValueAsString(item));
                writer.newLine();
                itemCount++;
            }
        }

        S3Client s3 = awsClientProvider.getStagingS3Client();
        String key = s3Key(unit);
        long bytes = Files.size(dumpFile);
        s3.putObject(PutObjectRequest.builder().bucket(awsClientProvider.getStagingBucket()).key(key).build(),
                RequestBody.fromFile(dumpFile));
        Files.deleteIfExists(dumpFile);

        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                .exportArn("s3://" + awsClientProvider.getStagingBucket() + "/" + key)
                .bytesTransferred(bytes)
                .opsCompleted((int) itemCount)
                .jobId(Optional.of(key))
                .build();
    }

    /** Cosmos partition-key paths such as "/id" are valid JSON Pointers. */
    WorkUnitResult importInto(CosmosContainer container, CosmosDBConnectionConfig config, WorkUnit unit) throws IOException {
        Path stagingFile = Files.createTempFile("laminar-cosmosdb-import-", ".jsonl");
        S3Client s3 = awsClientProvider.getStagingS3Client();
        s3.getObject(GetObjectRequest.builder().bucket(awsClientProvider.getStagingBucket()).key(s3Key(unit)).build(),
                stagingFile);

        long itemCount = 0;
        try (BufferedReader reader = Files.newBufferedReader(stagingFile, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (StringUtils.isBlank(line)) {
                    continue;
                }
                JsonNode item = objectMapper.readTree(line);
                String partitionKeyValue = item.at(config.getPartitionKeyPath()).asText();
                container.upsertItem(item, new PartitionKey(partitionKeyValue), new CosmosItemRequestOptions());
                itemCount++;
            }
        } finally {
            Files.deleteIfExists(stagingFile);
        }
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted((int) itemCount).build();
    }

    WorkUnitResult validateBetween(CosmosContainer sourceContainer, CosmosContainer destContainer) {
        long sourceCount = itemCount(sourceContainer);
        long destCount = itemCount(destContainer);
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    private long itemCount(CosmosContainer container) {
        CosmosPagedIterable<Long> results = container.queryItems(COUNT_QUERY, new CosmosQueryRequestOptions(), Long.class);
        for (Long count : results) {
            return count != null ? count : 0L;
        }
        return 0L;
    }

    private CosmosContainer container(CosmosClient client, CosmosDBConnectionConfig config, String containerName) {
        return client.getDatabase(config.getDatabase()).getContainer(containerName);
    }

    private CosmosClient buildClient(CosmosDBConnectionConfig config) {
        lastUsedConfig = config;
        CosmosDBCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        return new CosmosClientBuilder()
                .endpoint(config.getEndpoint())
                .key(credentials.getAccountKey())
                .consistencyLevel(ConsistencyLevel.SESSION)
                .buildClient();
    }

    CosmosDBConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String partitionKeyPath = config.get("partitionKeyPath");
        CosmosDBConnectionConfig.CosmosDBConnectionConfigBuilder builder = CosmosDBConnectionConfig.builder()
                .endpoint(config.get("endpoint"))
                .database(config.get("database"))
                .credentialRef(target.getCredentialRef());
        if (StringUtils.isNotBlank(partitionKeyPath)) {
            builder.partitionKeyPath(partitionKeyPath);
        }
        return builder.build();
    }

    private String s3Key(WorkUnit unit) {
        return S3_KEY_PREFIX + unit.getOperationId() + "/" + unit.getTableName() + ".jsonl";
    }
}
