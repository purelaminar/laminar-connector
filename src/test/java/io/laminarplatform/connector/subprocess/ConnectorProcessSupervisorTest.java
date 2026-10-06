package io.laminarplatform.connector.subprocess;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;

class ConnectorProcessSupervisorTest {

    private ConnectorProcessSupervisor supervisor;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .registerModule(new Jdk8Module());
        // /tmp, not @TempDir or java.io.tmpdir: Unix socket paths have a short length limit.
        supervisor = new ConnectorProcessSupervisor(new ConnectorSandbox("512M", "200%"), objectMapper,
                java.nio.file.Path.of("/tmp"));
        supervisor.permit(FakeConnectorSubprocessWorker.class.getName(), new io.laminarplatform.connector.CapabilityManifest(
                "FAKE", java.util.Set.of(ConnectorOp.values()), null, null, 0));
    }

    @Test
    void opOutsideTheWorkersManifestIsRefusedWithoutLaunchingIt() {
        supervisor.permit(FakeConnectorSubprocessWorker.class.getName(), new io.laminarplatform.connector.CapabilityManifest(
                "FAKE", java.util.Set.of(ConnectorOp.EXECUTE), null, null, 0));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> supervisor.healthCheck(
                FakeConnectorSubprocessWorker.class.getName(), Map.of("host", "h"), new SubprocessCredentials("u", "p")))
                .isInstanceOf(ConnectorSubprocessException.class)
                .hasMessageContaining("HEALTH_CHECK is not in the capability manifest");
    }

    @Test
    void unpermittedWorkerClassIsRefused() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> supervisor.execute("com.example.UnknownWorker",
                unit("orders"), Map.of(), null, null, null))
                .isInstanceOf(ConnectorSubprocessException.class);
    }

    private WorkUnit unit(String tableName) {
        return WorkUnit.builder()
                .workUnitId("wu-1").operationId("op-1").tableName(tableName).partitionKey(tableName)
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef("src").destConnectionRef("dest")
                .build();
    }

    @Test
    void executeRealSubprocessRoundTripReturnsWorkerResult() {
        WorkUnitResult result = supervisor.execute(FakeConnectorSubprocessWorker.class.getName(), unit("orders"),
                Map.of("host", "source-host"), new SubprocessCredentials("source-user", "source-pass"),
                Map.of("host", "dest-host"), new SubprocessCredentials("dest-user", "dest-pass"));

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
    }

    @Test
    void executeCarriesConnectionConfigAcrossTheProcessBoundary() {
        WorkUnitResult result = supervisor.execute(FakeConnectorSubprocessWorker.class.getName(), unit("orders"),
                Map.of("host", "source-host"), new SubprocessCredentials("source-user", "source-pass"),
                Map.of("host", "dest-host"), new SubprocessCredentials("dest-user", "dest-pass"));

        assertThat(result.getExportArn()).isEqualTo("source-user@source-host");
        assertThat(result.getFailureReason()).isEqualTo("dest-user@dest-host");
    }

    @Test
    void executeCarriesCredentialsViaSubprocessEnvironmentNotTheRequestJson() {
        WorkUnitResult result = supervisor.execute(FakeConnectorSubprocessWorker.class.getName(), unit("orders"),
                Map.of("host", "h"), new SubprocessCredentials("real-secret-user", "real-secret-pass"), null, null);

        assertThat(result.getExportArn()).isEqualTo("real-secret-user@h");
    }

    @Test
    void executeSurfacesAnUncaughtWorkerExceptionAsAFailedResultNotACrash() {
        WorkUnitResult result = supervisor.execute(FakeConnectorSubprocessWorker.class.getName(), unit("boom"),
                Map.of("host", "h"), new SubprocessCredentials("u", "p"), null, null);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(result.getFailureReason()).contains("synthetic failure for isolation test");
    }

    @Test
    void healthCheckRealSubprocessRoundTrip() {
        HealthStatus status = supervisor.healthCheck(FakeConnectorSubprocessWorker.class.getName(),
                Map.of("host", "h"), new SubprocessCredentials("u", "p"));

        assertThat(status.isHealthy()).isTrue();
        assertThat(status.getDetail()).isEqualTo("u@h");
    }

    @Test
    void readTelemetryRealSubprocessRoundTripWithASample() {
        Optional<TelemetrySample> sample = supervisor.readTelemetry(FakeConnectorSubprocessWorker.class.getName(),
                Map.of("host", "h"), new SubprocessCredentials("u", "p"));

        assertThat(sample).isPresent();
        assertThat(sample.get().getFeedDelayMs()).isEqualTo(42.0);
    }

    @Test
    void readTelemetryRealSubprocessRoundTripWithNoSampleStaysEmpty() {
        Optional<TelemetrySample> sample = supervisor.readTelemetry(FakeConnectorSubprocessWorker.class.getName(),
                Map.of("host", "no-sample"), new SubprocessCredentials("u", "p"));

        assertThat(sample).isEmpty();
    }
}
