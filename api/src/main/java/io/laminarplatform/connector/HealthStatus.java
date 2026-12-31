package io.laminarplatform.connector;

import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class HealthStatus {
    boolean healthy;
    String detail;
}
