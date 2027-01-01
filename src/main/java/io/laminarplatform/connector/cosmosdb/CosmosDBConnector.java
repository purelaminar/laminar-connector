package io.laminarplatform.connector.cosmosdb;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.azure.cosmos.ConsistencyLevel;
import com.azure.cosmos.CosmosAsyncClient;
import com.azure.cosmos.CosmosAsyncContainer;
import com.azure.cosmos.CosmosClient;
import com.azure.cosmos.CosmosClientBuilder;
import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.ThrottlingRetryOptions;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKeyDefinition;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.laminarplatform.connector.AdaptiveBatchPump;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.Staging;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class CosmosDBConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "AZURE_COSMOSDB";
    private static final String COUNT_QUERY = "SELECT VALUE COUNT(1) FROM c";
    private static final String SELECT_ALL_QUERY = "SELECT * FROM c";

    /** Set by Cosmos DB itself, so they differ between containers. */
    static final List<String> SYSTEM_FIELDS = List.of("_rid", "_self", "_etag", "_attachments", "_ts");
    private static final int BATCH_ITEMS = 25;
    private static final int MAX_ATTEMPTS_PER_BATCH = 10;
    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
    private static final ObjectMapper SORTED_JSON = new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<CosmosDBCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile CosmosDBConnectionConfig lastUsedConfig;
    private final ObjectMapper objectMapper;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .migrationModes(List.of(MigrationMode.EXPORT_IMPORT, MigrationMode.LIVE_SYNC))
                .supportsChecksum(true)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(50)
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

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> doExport(unit, params);
                case IMPORT -> doImport(unit, params);
                case VALIDATE -> doValidate(unit);
                case COPY -> doCopy(unit, params);
                case SYNC_START, SYNC, SYNC_CUTOVER -> doSync(unit, params);
                case SYNC_STOP -> SYNCED; // the source keeps nothing for a sync
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException | IOException e) {
            log.error("{} work unit failed for container {} (operation {}): {}",
                    unit.getType(), ObjectUtils.defaultIfNull(unit.getTableName(), unit.getTableNames()), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit, DispatchParams params) {
        CosmosDBConnectionConfig config = resolveConfig(unit.getSourceConnectionRef());
        try (CosmosClient client = buildClient(config)) {
            return exportFrom(container(client, config, unit.getTableName()), unit, params.controller());
        }
    }

    private WorkUnitResult doImport(WorkUnit unit, DispatchParams params) throws IOException {
        CosmosDBConnectionConfig config = resolveConfig(unit.getDestConnectionRef());
        try (CosmosClient client = buildClient(config)) {
            return importInto(container(client, config, unit.getTableName()), config, unit, params.controller());
        }
    }

    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        CosmosDBConnectionConfig from = resolveConfig(unit.getSourceConnectionRef());
        CosmosDBConnectionConfig to = resolveConfig(unit.getDestConnectionRef());
        // The pump has to see every rejected write, to find the speed that the destination takes.
        try (CosmosAsyncClient source = clientBuilder(from).buildAsyncClient(); CosmosAsyncClient dest = clientBuilder(to)
                .throttlingRetryOptions(new ThrottlingRetryOptions().setMaxRetryAttemptsOnThrottledRequests(0)).buildAsyncClient()) {
            CosmosAsyncContainer items = source.getDatabase(from.getDatabase()).getContainer(unit.getTableName());
            CosmosItems written = CosmosItems.in(dest.getDatabase(to.getDatabase()).getContainer(unit.getTableName()));
            AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(
                    items.queryItems(SELECT_ALL_QUERY, new CosmosQueryRequestOptions(), ObjectNode.class).toIterable().iterator(),
                    BATCH_ITEMS, written::upsert, params.controller(), MAX_ATTEMPTS_PER_BATCH);
            log.info("COPY of container {} (operation {}): {} items, {} writes, {} throttled", unit.getTableName(), unit.getOperationId(),
                    result.getItemsWritten(), result.getOpsIssued(), result.getOpsThrottled());
            return result.toWorkUnitResult();
        }
    }

    private WorkUnitResult doSync(WorkUnit unit, DispatchParams params) {
        CosmosDBConnectionConfig from = resolveConfig(unit.getSourceConnectionRef());
        CosmosDBConnectionConfig to = resolveConfig(unit.getDestConnectionRef());
        CosmosDBLiveSync sync = new CosmosDBLiveSync(() -> clientBuilder(from).buildAsyncClient(), from.getDatabase(),
                () -> clientBuilder(to).buildAsyncClient(), to.getDatabase(), unit.getTableNames(), params);
        if (unit.getType() == WorkUnitType.SYNC_START) {
            sync.start();
        } else {
            sync.follow(unit.getType() == WorkUnitType.SYNC_CUTOVER);
        }
        return SYNCED;
    }

    private WorkUnitResult doValidate(WorkUnit unit) throws IOException {
        CosmosDBConnectionConfig sourceConfig = resolveConfig(unit.getSourceConnectionRef());
        CosmosDBConnectionConfig destConfig = resolveConfig(unit.getDestConnectionRef());
        try (CosmosClient sourceClient = buildClient(sourceConfig); CosmosClient destClient = buildClient(destConfig)) {
            CosmosContainer source = container(sourceClient, sourceConfig, unit.getTableName());
            CosmosContainer dest = container(destClient, destConfig, unit.getTableName());
            return unit.isChecksum() ? WorkUnitResult.compared(digest(source), digest(dest)) : validateBetween(source, dest);
        }
    }

    WorkUnitResult exportFrom(CosmosContainer container, WorkUnit unit, RateController controller) {
        return staging().exportValues(unit, container.queryItems(SELECT_ALL_QUERY, new CosmosQueryRequestOptions(), JsonNode.class)
                .iterator(), objectMapper::writeValueAsBytes, controller);
    }

    WorkUnitResult importInto(CosmosContainer container, CosmosDBConnectionConfig config, WorkUnit unit, RateController controller)
            throws IOException {
        long itemCount = 0;
        PartitionKeyDefinition partitionKey = new PartitionKeyDefinition().setPaths(List.of(config.getPartitionKeyPath()));
        try (DataInputStream export = staging().open(unit)) {
            for (Iterator<byte[]> items = Staging.values(export, controller); items.hasNext(); itemCount++) {
                JsonNode item = objectMapper.readTree(items.next());
                container.upsertItem(item, CosmosItems.partitionKey(item, partitionKey), new CosmosItemRequestOptions());
            }
        }
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted((int) itemCount).build();
    }

    private Staging staging() {
        return new Staging(awsClientProvider.getStagingS3Client(), awsClientProvider.getStagingBucket(), "cosmosdb");
    }

    ContentDigest digest(CosmosContainer container) throws IOException {
        ContentDigest digest = new ContentDigest();
        for (ObjectNode item : container.queryItems(SELECT_ALL_QUERY, new CosmosQueryRequestOptions(), ObjectNode.class)) {
            item.remove(SYSTEM_FIELDS);
            digest.add(SORTED_JSON.writeValueAsString(SORTED_JSON.treeToValue(item, Object.class))).endItem();
        }
        return digest;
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
        return clientBuilder(config).buildClient();
    }

    private CosmosClientBuilder clientBuilder(CosmosDBConnectionConfig config) {
        lastUsedConfig = config;
        CosmosDBCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
        CosmosClientBuilder builder = new CosmosClientBuilder()
                .endpoint(config.getEndpoint())
                .key(credentials.getAccountKey())
                .consistencyLevel(ConsistencyLevel.SESSION);
        return config.isGatewayMode() ? builder.gatewayMode() : builder;
    }

    CosmosDBConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String partitionKeyPath = config.get("partitionKeyPath");
        CosmosDBConnectionConfig.CosmosDBConnectionConfigBuilder builder = CosmosDBConnectionConfig.builder()
                .endpoint(config.get("endpoint"))
                .database(config.get("database"))
                .gatewayMode(Boolean.parseBoolean(config.get("gatewayMode")))
                .credentialRef(target.getCredentialRef());
        if (StringUtils.isNotBlank(partitionKeyPath)) {
            builder.partitionKeyPath(partitionKeyPath);
        }
        return builder.build();
    }
}
