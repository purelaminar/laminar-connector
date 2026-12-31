package io.laminarplatform.connector;

import java.util.List;

import io.laminarplatform.connector.spi.MigrationMode;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class CapabilitySet {
    /** The modes this connector can run. Laminar uses the first when a migration names none. */
    @Builder.Default
    List<MigrationMode> migrationModes = List.of(MigrationMode.EXPORT_IMPORT);
    /** Whether a VALIDATE with checksum set compares contents. */
    boolean supportsChecksum;
    boolean supportsOutOfBandTelemetry;
    boolean supportsMultiBottleneckReporting;
    List<ProbeShape> supportedProbeShapes;
    int maxConcurrentOps;
    int sdkMajorVersion;

    @Builder.Default
    List<RemediationAction> supportedRemediationActions = List.of();
}
