package io.laminarplatform.connector.bigtable;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.BigtableEmulatorContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClient;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminSettings;
import com.google.cloud.bigtable.admin.v2.models.CreateTableRequest;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.models.RowMutation;
import com.google.cloud.bigtable.data.v2.models.TableId;

import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.StagingBucket;
import io.laminarplatform.connector.TestcontainerConnector;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

@Tag("testcontainers")
@Testcontainers
@TestcontainerConnector(image = "gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators")
class BigtableConnectorTest extends ConnectorTestHarness {

    private static final String PROJECT_ID = "laminar-test-project";
    private static final String SOURCE_INSTANCE_ID = "laminar-test-instance-src";
    private static final String DEST_INSTANCE_ID = "laminar-test-instance-dst";
    private static final String COLUMN_FAMILY = "cf";

    @Container
    static final BigtableEmulatorContainer BIGTABLE = new BigtableEmulatorContainer(
            DockerImageName.parse("gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators")
                    .asCompatibleSubstituteFor("gcr.io/google.com/cloudsdktool/cloud-sdk"));

    @Container
    static final StagingBucket BUCKET = new StagingBucket();

    private BigtableConnector connector;
    private TargetRegistry targetRegistry;
    private String sourceTargetId;
    private String destTargetId;

    @BeforeAll
    static void createTables() throws IOException {
        createTableIn(SOURCE_INSTANCE_ID, "orders");
        createTableIn(SOURCE_INSTANCE_ID, "orders-empty");
        createTableIn(DEST_INSTANCE_ID, "orders");
        createTableIn(DEST_INSTANCE_ID, "orders-empty");
    }

    private static void createTableIn(String instanceId, String tableName) throws IOException {
        BigtableTableAdminSettings adminSettings = BigtableTableAdminSettings
                .newBuilderForEmulator(BIGTABLE.getHost(), BIGTABLE.getEmulatorPort())
                .setProjectId(PROJECT_ID).setInstanceId(instanceId)
                .setCredentialsProvider(NoCredentialsProvider.create())
                .build();
        try (BigtableTableAdminClient adminClient = BigtableTableAdminClient.create(adminSettings)) {
            adminClient.createTable(CreateTableRequest.of(tableName).addFamily(COLUMN_FAMILY));
        }
    }

    @AfterAll
    static void tearDown() {
    }

    @BeforeEach
    void setUp() {
        targetRegistry = new TargetRegistry();
        CredentialResolver<BigtableCredentials> credentialResolver = ref -> new BigtableCredentials(null);

        connector = new BigtableConnector(targetRegistry, credentialResolver, BUCKET.provider(),
                new ConnectorRegistry(), new ObjectMapper());

        sourceTargetId = registerTarget("bigtable-source", SOURCE_INSTANCE_ID);
        destTargetId = registerTarget("bigtable-dest", DEST_INSTANCE_ID);
    }

    private String registerTarget(String targetId, String instanceId) {
        Target target = targetRegistry.register(Target.builder()
                .targetId(targetId)
                .connectorType(BigtableConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "projectId", PROJECT_ID,
                        "instanceId", instanceId,
                        "emulatorHost", BIGTABLE.getHost(),
                        "emulatorPort", String.valueOf(BIGTABLE.getEmulatorPort())))
                .credentialRef("unused-mocked-ref")
                .build());
        return target.getTargetId();
    }

    @Override
    protected LaminarConnector connector() {
        return connector;
    }

    @Override
    protected WorkUnit sampleExportWorkUnit() {
        return WorkUnit.builder()
                .workUnitId("wu-bigtable-export").operationId("op-bigtable").tableName("orders-empty").partitionKey("orders-empty")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(sourceTargetId).destConnectionRef(destTargetId)
                .build();
    }

    @Test
    void registersItselfUnderGcpBigtableConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        BigtableConnector self = new BigtableConnector(new TargetRegistry(), ref -> null,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                registry, new ObjectMapper());
        self.register();
        assertThat(registry.get("GCP_BIGTABLE")).isSameAs(self);
    }

    @Test
    void resolveConfigReadsProjectAndInstanceFromTheTarget() {
        BigtableConnectionConfig config = connector.resolveConfig(sourceTargetId);

        assertThat(config.getProjectId()).isEqualTo(PROJECT_ID);
        assertThat(config.getInstanceId()).isEqualTo(SOURCE_INSTANCE_ID);
        assertThat(config.getEmulatorHost()).isEqualTo(BIGTABLE.getHost());
        assertThat(config.getEmulatorPort()).isEqualTo(BIGTABLE.getEmulatorPort());
    }

    @Test
    void validateReportsMatchingRowCountsAgainstTheRealEmulator() {
        seedRows(SOURCE_INSTANCE_ID, "orders", 3);
        seedRows(DEST_INSTANCE_ID, "orders", 3);

        WorkUnitResult result = connector.execute(validateUnit("orders"), dispatchParams());

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(result.getSourceCount()).isEqualTo(3);
        assertThat(result.getDestCount()).isEqualTo(3);
        assertThat(result.isValidationMismatch()).isFalse();
    }

    @Test
    void aChecksumFindsAChangedCellThatTheRowCountMisses() throws IOException {
        createTableIn(SOURCE_INSTANCE_ID, "cells");
        createTableIn(DEST_INSTANCE_ID, "cells");
        for (String instance : List.of(SOURCE_INSTANCE_ID, DEST_INSTANCE_ID)) {
            setCell(instance, "row-1", "same");
            setCell(instance, "row-2", "same");
        }
        WorkUnit unit = validateUnit("cells").toBuilder().checksum(true).build();
        assertThat(connector.execute(unit, dispatchParams()).getItemsDiffering()).isZero();

        setCell(DEST_INSTANCE_ID, "row-2", "changed");

        WorkUnitResult result = connector.execute(unit, dispatchParams());
        assertThat(result.getItemsDiffering()).isEqualTo(1);
        assertThat(result.getDestCount()).isEqualTo(result.getSourceCount()).isEqualTo(2);
    }

    @Test
    void anExportAndImportCopiesEveryCell() throws IOException {
        createTableIn(SOURCE_INSTANCE_ID, "staged");
        createTableIn(DEST_INSTANCE_ID, "staged");
        seedRows(SOURCE_INSTANCE_ID, "staged", 50);
        WorkUnit unit = validateUnit("staged").toBuilder().checksum(true).build();

        for (WorkUnitType step : List.of(WorkUnitType.EXPORT, WorkUnitType.IMPORT)) {
            assertThat(connector.execute(unit.toBuilder().type(step).build(), dispatchParams()).getFailureReason()).isNull();
        }

        WorkUnitResult checked = connector.execute(unit, dispatchParams());
        assertThat(checked.getItemsDiffering()).isZero();
        assertThat(checked.getDestCount()).isEqualTo(50);
    }

    private static void setCell(String instanceId, String row, String value) throws IOException {
        try (BigtableDataClient client = BigtableDataClient.create(BigtableDataSettings
                .newBuilderForEmulator(BIGTABLE.getHost(), BIGTABLE.getEmulatorPort()).setProjectId(PROJECT_ID)
                .setInstanceId(instanceId).setCredentialsProvider(NoCredentialsProvider.create()).build())) {
            client.mutateRow(RowMutation.create(TableId.of("cells"), row).setCell(COLUMN_FAMILY, "col", 1_000L, value));
        }
    }

    @Test
    void validateReportsAMismatchWhenRowCountsGenuinelyDiffer() {
        seedRows(SOURCE_INSTANCE_ID, "orders-empty", 2);

        WorkUnitResult result = connector.execute(validateUnit("orders-empty"), dispatchParams());

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(result.getSourceCount()).isEqualTo(2);
        assertThat(result.getDestCount()).isEqualTo(0);
        assertThat(result.isValidationMismatch()).isTrue();
    }

    private WorkUnit validateUnit(String tableName) {
        return WorkUnit.builder()
                .workUnitId("wu-bigtable-validate-" + tableName).operationId("op-bigtable-validate")
                .tableName(tableName).partitionKey(tableName)
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(sourceTargetId).destConnectionRef(destTargetId)
                .build();
    }

    private DispatchParams dispatchParams() {
        return DispatchParams.builder().concurrency(1).issueRateOpsPerSec(1.0).leaseTimeout(Duration.ofMinutes(1)).build();
    }

    private void seedRows(String instanceId, String tableName, int count) {
        BigtableDataSettings dataSettings = BigtableDataSettings
                .newBuilderForEmulator(BIGTABLE.getHost(), BIGTABLE.getEmulatorPort())
                .setProjectId(PROJECT_ID).setInstanceId(instanceId)
                .setCredentialsProvider(NoCredentialsProvider.create())
                .build();
        try (BigtableDataClient client = BigtableDataClient.create(dataSettings)) {
            for (int i = 0; i < count; i++) {
                client.mutateRow(RowMutation.create(TableId.of(tableName), "row-" + i)
                        .setCell(COLUMN_FAMILY, "col", "value-" + i));
            }
        } catch (IOException e) {
            throw new IllegalStateException("Unable to seed rows for test", e);
        }
    }
}
