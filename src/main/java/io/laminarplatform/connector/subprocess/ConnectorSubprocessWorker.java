package io.laminarplatform.connector.subprocess;

import java.util.Map;
import java.util.Optional;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnit;

public interface ConnectorSubprocessWorker {

    /**
     * Source slots are set for EXPORT, VALIDATE and REMEDIATE; dest slots for IMPORT and VALIDATE.
     * Unused slots are null.
     */
    WorkUnitResult execute(WorkUnit unit, Map<String, String> sourceConnectionConfig,
            SubprocessCredentials sourceCredentials, Map<String, String> destConnectionConfig,
            SubprocessCredentials destCredentials);

    HealthStatus healthCheck(Map<String, String> connectionConfig, SubprocessCredentials credentials);

    Optional<TelemetrySample> readTelemetry(Map<String, String> connectionConfig, SubprocessCredentials credentials);
}
