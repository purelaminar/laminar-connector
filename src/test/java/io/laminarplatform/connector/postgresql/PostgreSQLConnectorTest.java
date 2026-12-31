package io.laminarplatform.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.ParameterizedTest;
import java.util.HashMap;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;


import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JobStatus;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.subprocess.ConnectorProcessSupervisor;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.FeatureFlags;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

class PostgreSQLConnectorTest {

    private PostgreSQLConnector connector;
    private TargetRegistry targetRegistry;
    private FeatureFlags featureFlagStore;
    private ConnectorProcessSupervisor connectorProcessSupervisor;

    @BeforeEach
    void setUp() {
        targetRegistry = new TargetRegistry();
        AwsClientProvider awsClientProvider = new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1");
        featureFlagStore = mock(FeatureFlags.class);
        connectorProcessSupervisor = mock(ConnectorProcessSupervisor.class);
        connector = new PostgreSQLConnector(targetRegistry,
                ref -> null, awsClientProvider, new ConnectorRegistry(),
                featureFlagStore, connectorProcessSupervisor);
    }

    @Test
    void declaresOutOfBandTelemetryAndBothProbeShapes() {
        CapabilitySet capabilities = connector.declareCapabilities();
        assertThat(capabilities.isSupportsOutOfBandTelemetry()).isTrue();
        assertThat(capabilities.getSupportedProbeShapes()).containsExactly(ProbeShape.READ_PROBE, ProbeShape.WRITE_PROBE);
        assertThat(capabilities.getMaxConcurrentOps()).isEqualTo(20);
    }

    @Test
    void registersItselfUnderPostgresqlConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        PostgreSQLConnector self = new PostgreSQLConnector(targetRegistry,
                ref -> null,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                registry, featureFlagStore, connectorProcessSupervisor);
        self.register();
        assertThat(registry.get("POSTGRESQL")).isSameAs(self);
        assertThat(registry.get("postgresql")).isSameAs(self);
    }

    @Test
    void healthCheckWithNoBoundTargetYetIsHealthyPlaceholder() {
        HealthStatus status = connector.healthCheck();
        assertThat(status.isHealthy()).isTrue();
    }

    @Test
    void queryJobStatusForCurrentJvmPidIsRunning() {
        long currentPid = ProcessHandle.current().pid();
        assertThat(connector.queryJobStatus(String.valueOf(currentPid))).isEqualTo(JobStatus.RUNNING);
    }

    @Test
    void queryJobStatusForNonNumericJobIdIsUnknown() {
        assertThat(connector.queryJobStatus("not-a-pid")).isEqualTo(JobStatus.UNKNOWN);
    }

    @Test
    void executeExportFailsCleanlyWhenSourceTargetNotRegistered() {
        WorkUnit unit = WorkUnit.builder()
                .workUnitId("wu-1").operationId("op-1").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(io.laminarplatform.connector.spi.WorkUnitStatus.PENDING)
                .sourceConnectionRef("unregistered-target").destConnectionRef("unregistered-target")
                .build();

        WorkUnitResult result = connector.execute(unit, DispatchParams.builder().concurrency(1).build());

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(result.getFailureReason()).isNotBlank();
    }

    @Test
    void executeRemediateRejectsUnsupportedActionWithoutTouchingAnyTarget() {
        WorkUnit unit = WorkUnit.builder()
                .workUnitId("wu-2").operationId("op-1").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.REMEDIATE).status(io.laminarplatform.connector.spi.WorkUnitStatus.PENDING)
                .sourceConnectionRef("unregistered-target").destConnectionRef("unregistered-target")
                .action("SOME_OTHER_ACTION")
                .build();

        WorkUnitResult result = connector.execute(unit, DispatchParams.builder().concurrency(1).build());

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(result.getFailureReason()).contains("Unsupported remediation action");
    }

    @Test
    void resolveConfigDefaultsSslModeToVerifyFullWhenNotSpecified() {
        Target target = targetRegistry.register(Target.builder()
                .targetId("pg-no-ssl-mode-specified")
                .connectorType(PostgreSQLConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("host", "db.example.com", "port", "5432", "database", "orders"))
                .credentialRef("unused")
                .build());

        PostgreSQLConnectionConfig config = connector.resolveConfig(target.getTargetId());

        assertThat(config.getSslMode()).isEqualTo("verify-full");
    }

    @Test
    void resolveConfigHonorsAnExplicitSslModeOverride() {
        Target target = targetRegistry.register(Target.builder()
                .targetId("pg-explicit-ssl-mode")
                .connectorType(PostgreSQLConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("host", "db.example.com", "port", "5432", "database", "orders", "sslMode", "prefer"))
                .credentialRef("unused")
                .build());

        PostgreSQLConnectionConfig config = connector.resolveConfig(target.getTargetId());

        assertThat(config.getSslMode()).isEqualTo("prefer");
    }

    @SuppressWarnings("unchecked")
    @Test
    void executeRoutesThroughConnectorProcessSupervisorWhenSubprocessIsolationFlagIsEnabled() {
        TargetRegistry isolatedTargetRegistry = new TargetRegistry();
        CredentialResolver<PostgreSQLCredentials> mockedCredentialResolver = mock(CredentialResolver.class);
        when(mockedCredentialResolver.resolve("isolated-cred-ref"))
                .thenReturn(new PostgreSQLCredentials("iso-user", "iso-pass"));
        PostgreSQLConnector isolatedConnector = new PostgreSQLConnector(isolatedTargetRegistry, mockedCredentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry(), featureFlagStore, connectorProcessSupervisor);

        Target target = isolatedTargetRegistry.register(Target.builder()
                .targetId("pg-isolated-target")
                .connectorType(PostgreSQLConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("host", "db.example.com", "port", "5432", "database", "orders"))
                .credentialRef("isolated-cred-ref")
                .build());
        when(featureFlagStore.isEnabled(PostgreSQLConnector.SUBPROCESS_ISOLATION_FLAG, "isolated-cred-ref"))
                .thenReturn(true);
        WorkUnitResult isolatedResult = WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
        when(connectorProcessSupervisor.execute(eq(PostgreSQLSubprocessWorker.class.getName()), any(), any(), any(),
                eq(null), eq(null))).thenReturn(isolatedResult);

        WorkUnit unit = WorkUnit.builder()
                .workUnitId("wu-3").operationId("op-1").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(io.laminarplatform.connector.spi.WorkUnitStatus.PENDING)
                .sourceConnectionRef(target.getTargetId()).destConnectionRef(target.getTargetId())
                .build();

        WorkUnitResult result = isolatedConnector.execute(unit, DispatchParams.builder().concurrency(1).build());

        assertThat(result).isSameAs(isolatedResult);
        verify(connectorProcessSupervisor).execute(eq(PostgreSQLSubprocessWorker.class.getName()), eq(unit),
                eq(Map.of("host", "db.example.com", "port", "5432", "database", "orders", "sslMode", "verify-full")),
                any(), eq(null), eq(null));
    }

    @ParameterizedTest
    @CsvSource({"host,evil:5432/x?socketFactory=a.B&y=", "database,x?socketFactory=a.B", "sslMode,disable&socketFactory=a.B"})
    void aTargetCannotAddDriverPropertiesThroughItsConfig(String field, String value) {
        Map<String, String> config = new HashMap<>(Map.of("host", "localhost", "port", "1", "database", "db"));
        config.put(field, value);
        targetRegistry.register(Target.builder().targetId("evil").connectorType("POSTGRESQL")
                .connectionConfig(config).build());
        CredentialResolver<PostgreSQLCredentials> credentials = ref -> new PostgreSQLCredentials("u", "p");
        PostgreSQLConnector target = new PostgreSQLConnector(targetRegistry, credentials, new ConnectorRegistry());

        WorkUnitResult result = target.execute(WorkUnit.builder().workUnitId("wu").operationId("op")
                .tableName("orders").type(WorkUnitType.VALIDATE).sourceConnectionRef("evil").destConnectionRef("evil")
                .build(), DispatchParams.builder().concurrency(1).build());

        assertThat(result.getFailureReason()).startsWith("Invalid");
    }

    @Test
    void copyIsRefusedWhileEitherSideIsIsolated() {
        targetRegistry.register(Target.builder().targetId("plain").connectorType("POSTGRESQL").credentialRef("plain-ref")
                .connectionConfig(Map.of("host", "h", "database", "d")).build());
        targetRegistry.register(Target.builder().targetId("isolated").connectorType("POSTGRESQL").credentialRef("isolated-ref")
                .connectionConfig(Map.of("host", "h", "database", "d")).build());
        when(featureFlagStore.isEnabled(PostgreSQLConnector.SUBPROCESS_ISOLATION_FLAG, "isolated-ref")).thenReturn(true);

        WorkUnitResult result = connector.execute(WorkUnit.builder().workUnitId("wu").operationId("op").tableName("orders")
                .type(WorkUnitType.COPY).sourceConnectionRef("plain").destConnectionRef("isolated").build(),
                DispatchParams.builder().concurrency(1).build());

        assertThat(result.getFailureReason()).contains("subprocess isolation");
    }

    @Test
    void withoutAStagingProviderItOffersItemCopyOnly() {
        PostgreSQLConnector copyOnly = new PostgreSQLConnector(targetRegistry, ref -> null, new ConnectorRegistry());

        assertThat(copyOnly.declareCapabilities().getMigrationModes()).containsExactly(MigrationMode.ITEM_COPY);
        assertThat(copyOnly.execute(WorkUnit.builder().workUnitId("wu").operationId("op").tableName("orders")
                .type(WorkUnitType.EXPORT).build(), DispatchParams.builder().concurrency(1).build()).getFailureReason())
                .contains("EXPORT");
    }
}
