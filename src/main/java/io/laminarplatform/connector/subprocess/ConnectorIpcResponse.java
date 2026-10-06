package io.laminarplatform.connector.subprocess;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class ConnectorIpcResponse {
    WorkUnitResult workUnitResult;
    HealthStatus healthStatus;
    TelemetrySample telemetrySample;
    String errorMessage;
}
