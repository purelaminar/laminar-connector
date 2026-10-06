package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;

public abstract class ConnectorTestHarness {

    protected abstract LaminarConnector connector();

    protected abstract WorkUnit sampleExportWorkUnit();

    @Test
    void testDeclareCapabilities_returnsNonNull() {
        CapabilitySet capabilities = connector().declareCapabilities();
        assertThat(capabilities).isNotNull();
        assertThat(capabilities.getSupportedProbeShapes()).isNotNull();
        assertThat(capabilities.getSupportedRemediationActions()).isNotNull();
    }

    @Test
    void testHealthCheck_returnsHealthy() {
        HealthStatus status = connector().healthCheck();
        assertThat(status).isNotNull();
        assertThat(status.isHealthy()).isTrue();
        assertThat(status.getDetail()).isNotBlank();
    }

    @Test
    void testExecuteExport_producesJobId() {
        WorkUnitResult result = connector().execute(sampleExportWorkUnit(), DispatchParams.builder()
                .concurrency(1).issueRateOpsPerSec(1.0).leaseTimeout(Duration.ofMinutes(1)).build());
        assertThat(result).isNotNull();
        if (result.getOutcome() == WorkUnitOutcome.SUCCESS) {
            assertThat(result.getJobId()).isPresent();
        } else {
            assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
            assertThat(result.getFailureReason()).isNotBlank();
        }
    }

    @Test
    void testQueryJobStatus_returnsValidStatus() {
        JobStatus status = connector().queryJobStatus("nonexistent-job-id");
        assertThat(status).isNotNull();
    }
}
