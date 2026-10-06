package io.laminarplatform.connector;

import java.util.List;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class CapabilitySet {
    boolean supportsOutOfBandTelemetry;
    boolean supportsMultiBottleneckReporting;
    List<ProbeShape> supportedProbeShapes;
    int maxConcurrentOps;
    int sdkMajorVersion;

    @Builder.Default
    List<RemediationAction> supportedRemediationActions = List.of();
}
