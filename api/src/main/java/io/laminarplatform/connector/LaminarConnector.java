package io.laminarplatform.connector;

import java.util.Optional;

import io.laminarplatform.connector.spi.WorkUnit;

/**
 * One database or storage system. Laminar calls only declareCapabilities and execute; the other methods are
 * for programs that use this library on their own, so a connector may leave them out.
 */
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

    default Optional<TelemetrySample> readTelemetry() {
        return Optional.empty();
    }

    default JobStatus queryJobStatus(String jobId) {
        return JobStatus.UNKNOWN;
    }

    default HealthStatus healthCheck() {
        return HealthStatus.builder().healthy(false).detail("This connector has no health check").build();
    }
}
