package io.laminarplatform.connector;

import java.util.Optional;

import io.laminarplatform.connector.spi.WorkUnit;

public interface LaminarConnector {

    CapabilitySet declareCapabilities();

    /**
     * The permissions this connector may use; ConnectorRegistry refuses to register it if
     * declareCapabilities() asks for more. Null means undeclared, which only air-gap mode refuses.
     */
    default CapabilityManifest capabilityManifest() {
        return null;
    }

    WorkUnitResult execute(WorkUnit unit, DispatchParams params);

    Optional<TelemetrySample> readTelemetry();

    JobStatus queryJobStatus(String jobId);

    HealthStatus healthCheck();
}
