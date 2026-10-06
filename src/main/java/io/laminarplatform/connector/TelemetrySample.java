package io.laminarplatform.connector;

import java.time.Instant;

import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class TelemetrySample {
    double feedDelayMs;
    Instant capturedAt;
}
