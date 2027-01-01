package io.laminarplatform.connector.bigtable;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.core.ApiFuture;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.ApiExceptions;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.models.Mutation;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.cloud.bigtable.data.v2.models.RowMutation;
import com.google.cloud.bigtable.data.v2.models.TableId;
import com.google.protobuf.ByteString;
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
import io.laminarplatform.connector.Staging;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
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
public class BigtableConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "GCP_BIGTABLE";

    private static final int BATCH_ROWS = 25;
    private static final int MAX_ATTEMPTS_PER_BATCH = 10;
    private static final WorkUnitResult SYNCED = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();

    private final TargetRegistry targetRegistry;
    private final CredentialResolver<BigtableCredentials> credentialResolver;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile BigtableConnectionConfig lastUsedConfig;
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
        BigtableConnectionConfig config = lastUsedConfig;
        if (config == null) {
            return HealthStatus.builder().healthy(true).detail("BigtableConnector: no bound target to health-check yet")
                    .build();
        }
        try (BigtableDataClient client = connect(config)) {
            client.sampleRowKeys(TableId.of("laminar-healthcheck-probe"));
            return HealthStatus.builder().healthy(true).detail("Connected to instance " + config.getInstanceId()).build();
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
            log.error("{} work unit failed for table {} (operation {}): {}",
                    unit.getType(), ObjectUtils.defaultIfNull(unit.getTableName(), unit.getTableNames()), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    /** Every version of every cell. Bigtable returns them in a fixed order. */
    private ContentDigest digest(BigtableConnectionConfig config, String tableId) {
        ContentDigest digest = new ContentDigest();
        try (BigtableDataClient client = connect(config)) {
            for (Row row : client.readRows(Query.create(TableId.of(tableId)))) {
                digest.add(row.getKey().toByteArray());
                row.getCells().forEach(cell -> digest.add(cell.getFamily()).add(cell.getQualifier().toByteArray())
                        .add(String.valueOf(cell.getTimestamp())).add(cell.getValue().toByteArray()));
                digest.endItem();
            }
        }
        return digest;
    }

    private WorkUnitResult doExport(WorkUnit unit, DispatchParams params) {
        try (BigtableDataClient client = connect(resolveConfig(unit.getSourceConnectionRef()))) {
            return staging().exportValues(unit, client.readRows(Query.create(TableId.of(unit.getTableName()))).iterator(),
                    row -> objectMapper.writeValueAsBytes(toRecord(row)), params.controller());
        }
    }

    private WorkUnitResult doImport(WorkUnit unit, DispatchParams params) throws IOException {
        try (DataInputStream export = staging().open(unit);
                BigtableDataClient client = connect(resolveConfig(unit.getDestConnectionRef()))) {
            long rowCount = 0;
            for (Iterator<byte[]> rows = Staging.values(export, params.controller()); rows.hasNext(); rowCount++) {
                client.mutateRow(fromRecord(unit.getTableName(), objectMapper.readValue(rows.next(), RowRecord.class)));
            }
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted((int) rowCount).build();
        }
    }

    private WorkUnitResult doCopy(WorkUnit unit, DispatchParams params) {
        TableId table = TableId.of(unit.getTableName());
        try (BigtableDataClient source = connect(resolveConfig(unit.getSourceConnectionRef()));
                BigtableDataClient dest = connect(resolveConfig(unit.getDestConnectionRef()))) {
            Query query = Query.create(table);
            if (params.getResumeAfter() != null) {
                query.range(ByteStringRange.unbounded().startOpen(unbase64(params.getResumeAfter())));
            }
            AdaptiveBatchPump.Result result = AdaptiveBatchPump.run(source.readRows(query).iterator(), BATCH_ROWS,
                    rows -> write(dest, table, rows), params.controller(), MAX_ATTEMPTS_PER_BATCH, row -> base64(row.getKey()),
                    params.getCursorListener());
            log.info("COPY of table {} (operation {}): {} rows, {} writes, {} throttled", unit.getTableName(), unit.getOperationId(),
                    result.getItemsWritten(), result.getOpsIssued(), result.getOpsThrottled());
            return result.toWorkUnitResult();
        }
    }

    /** Returns the rows that the destination could not take now. */
    private static List<Row> write(BigtableDataClient dest, TableId table, List<Row> rows) {
        List<ApiFuture<Void>> writes = rows.stream().map(row -> dest.mutateRowAsync(RowMutation.create(table, row.getKey(), replacing(row)))).toList();
        List<Row> rejected = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) {
            try {
                ApiExceptions.callAndTranslateApiException(writes.get(i));
            } catch (ApiException e) {
                if (!e.isRetryable()) {
                    throw e;
                }
                rejected.add(rows.get(i));
            }
        }
        return rejected;
    }

    /** All at once, so that nobody sees the row without its cells. Bigtable takes at most 100,000 changes at once. */
    static Mutation replacing(Row row) {
        Mutation mutation = Mutation.create().deleteRow();
        row.getCells().forEach(cell -> mutation.setCell(cell.getFamily(), cell.getQualifier(), cell.getTimestamp(), cell.getValue()));
        return mutation;
    }

    private WorkUnitResult doSync(WorkUnit unit, DispatchParams params) {
        try (BigtableDataClient source = connect(resolveConfig(unit.getSourceConnectionRef()));
                BigtableDataClient dest = connect(resolveConfig(unit.getDestConnectionRef()));
                BigtableLiveSync sync = new BigtableLiveSync(source, dest, unit.getTableNames(), params)) {
            switch (unit.getType()) {
                case SYNC_START -> sync.check();
                case SYNC -> sync.follow();
                default -> sync.cutOver();
            }
            return SYNCED;
        }
    }

    private Staging staging() {
        return new Staging(awsClientProvider.getStagingS3Client(), awsClientProvider.getStagingBucket(), "bigtable");
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        if (unit.isChecksum()) {
            return WorkUnitResult.compared(digest(resolveConfig(unit.getSourceConnectionRef()), unit.getTableName()),
                    digest(resolveConfig(unit.getDestConnectionRef()), unit.getTableName()));
        }
        long sourceCount = rowCount(resolveConfig(unit.getSourceConnectionRef()), unit.getTableName());
        long destCount = rowCount(resolveConfig(unit.getDestConnectionRef()), unit.getTableName());
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceCount != destCount)
                .sourceCount(sourceCount)
                .destCount(destCount)
                .build();
    }

    /** Bigtable has no server-side row count, so this is a full-table scan. */
    private long rowCount(BigtableConnectionConfig config, String tableId) {
        try (BigtableDataClient client = connect(config)) {
            long count = 0;
            for (Row ignored : client.readRows(Query.create(TableId.of(tableId)))) {
                count++;
            }
            return count;
        }
    }

    private RowRecord toRecord(Row row) {
        List<CellRecord> cells = new ArrayList<>();
        for (RowCell cell : row.getCells()) {
            cells.add(new CellRecord(cell.getFamily(), base64(cell.getQualifier()), cell.getTimestamp(),
                    base64(cell.getValue())));
        }
        return new RowRecord(base64(row.getKey()), cells);
    }

    private RowMutation fromRecord(String tableId, RowRecord record) {
        RowMutation mutation = RowMutation.create(TableId.of(tableId), unbase64(record.rowKey()));
        for (CellRecord cell : record.cells()) {
            mutation.setCell(cell.family(), unbase64(cell.qualifier()), cell.timestamp(), unbase64(cell.value()));
        }
        return mutation;
    }

    private String base64(ByteString bytes) {
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    private ByteString unbase64(String encoded) {
        return ByteString.copyFrom(Base64.getDecoder().decode(encoded));
    }

    /** Base64 because Bigtable row keys and values are arbitrary bytes. */
    private record RowRecord(String rowKey, List<CellRecord> cells) {
    }

    private record CellRecord(String family, String qualifier, long timestamp, String value) {
    }

    private BigtableDataClient connect(BigtableConnectionConfig config) {
        lastUsedConfig = config;
        try {
            BigtableDataSettings.Builder builder;
            if (StringUtils.isNotBlank(config.getEmulatorHost())) {
                builder = BigtableDataSettings.newBuilderForEmulator(config.getEmulatorHost(), config.getEmulatorPort())
                        .setCredentialsProvider(NoCredentialsProvider.create());
            } else {
                BigtableCredentials credentials = credentialResolver.resolve(config.getCredentialRef());
                GoogleCredentials googleCredentials = GoogleCredentials.fromStream(
                        new ByteArrayInputStream(credentials.getServiceAccountJson().getBytes(StandardCharsets.UTF_8)));
                builder = BigtableDataSettings.newBuilder().setCredentialsProvider(FixedCredentialsProvider.create(googleCredentials));
            }
            builder.setProjectId(config.getProjectId()).setInstanceId(config.getInstanceId());
            if (StringUtils.isNotBlank(config.getAppProfileId())) {
                builder.setAppProfileId(config.getAppProfileId());
            }
            return BigtableDataClient.create(builder.build());
        } catch (IOException e) {
            throw new IllegalStateException("Unable to create Bigtable client for instance " + config.getInstanceId(), e);
        }
    }

    BigtableConnectionConfig resolveConfig(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        String emulatorPortValue = config.get("emulatorPort");
        return BigtableConnectionConfig.builder()
                .projectId(config.get("projectId"))
                .instanceId(config.get("instanceId"))
                .appProfileId(config.get("appProfileId"))
                .credentialRef(target.getCredentialRef())
                .emulatorHost(config.get("emulatorHost"))
                .emulatorPort(StringUtils.isNotBlank(emulatorPortValue) ? Integer.parseInt(emulatorPortValue) : 0)
                .build();
    }
}
