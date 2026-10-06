package io.laminarplatform.connector.ebs;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JobStatus;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.CopySnapshotRequest;
import software.amazon.awssdk.services.ec2.model.CopySnapshotResponse;
import software.amazon.awssdk.services.ec2.model.CreateSnapshotRequest;
import software.amazon.awssdk.services.ec2.model.DescribeSnapshotsRequest;
import software.amazon.awssdk.services.ec2.model.ModifyVolumeRequest;
import software.amazon.awssdk.services.ec2.model.Snapshot;
import software.amazon.awssdk.services.ec2.model.SnapshotState;

@Slf4j
@Component
@RequiredArgsConstructor
public class EbsConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "EBS";
    private static final String RESIZE_ACTION_PREFIX = "VOLUME_RESIZE";
    private static final Duration SNAPSHOT_POLL_TIMEOUT = Duration.ofMinutes(2);
    private static final Duration SNAPSHOT_POLL_INTERVAL = Duration.ofSeconds(5);

    private final TargetRegistry targetRegistry;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    /** Last used snapshot and region. The connector tracks one snapshot's progress at a time. */
    private volatile String lastSnapshotId;
    private volatile Region lastSnapshotRegion;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsOutOfBandTelemetry(true)
                .supportsMultiBottleneckReporting(false)
                .supportedProbeShapes(List.of(ProbeShape.NOOP_PROBE))
                .maxConcurrentOps(10)
                .sdkMajorVersion(1)
                .supportedRemediationActions(List.of(
                        RemediationAction.builder().actionName(RESIZE_ACTION_PREFIX).tier(ReversibilityTier.TIER_1).build()))
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK, ConnectorOp.READ_TELEMETRY),
            Set.of(ProbeShape.NOOP_PROBE), Set.of(RESIZE_ACTION_PREFIX), 10);

    @Override
    public CapabilityManifest capabilityManifest() {
        return MANIFEST;
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> doExport(unit);
                case IMPORT -> doImport(unit);
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                case RIGHTSIZE -> unsupportedRightsize();
                case COPY -> WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                        .failureReason("EbsConnector does not support COPY work units").build();
                case BOOTSTRAP -> unsupportedBootstrap();
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for volume (operation {}): {}",
                    unit.getType(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        Target source = targetRegistry.require(unit.getSourceConnectionRef());
        Map<String, String> config = ObjectUtils.defaultIfNull(source.getConnectionConfig(), Map.of());
        String volumeId = config.get("volumeId");
        Region sourceRegion = Region.of(config.get("region"));
        Ec2Client ec2 = awsClientProvider.getSourceEc2Client(sourceRegion);

        String snapshotId = ec2.createSnapshot(CreateSnapshotRequest.builder()
                .volumeId(volumeId)
                .description("Laminar migration snapshot for operation " + unit.getOperationId())
                .build()).snapshotId();
        lastSnapshotId = snapshotId;
        lastSnapshotRegion = sourceRegion;

        Optional<Snapshot> completed = pollUntilTerminal(ec2, snapshotId);
        if (completed.isEmpty() || completed.get().state() != SnapshotState.COMPLETED) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Snapshot " + snapshotId + " did not complete within " + SNAPSHOT_POLL_TIMEOUT)
                    .jobId(Optional.of(snapshotId)).build();
        }
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                .exportArn(snapshotId)
                .jobId(Optional.of(snapshotId)).build();
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        Target dest = targetRegistry.require(unit.getDestConnectionRef());
        Map<String, String> destConfig = ObjectUtils.defaultIfNull(dest.getConnectionConfig(), Map.of());
        Region destRegion = Region.of(destConfig.get("region"));
        String sourceSnapshotId = lastSnapshotId;
        Region sourceRegion = lastSnapshotRegion;
        if (StringUtils.isBlank(sourceSnapshotId) || sourceRegion == null) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("No source snapshot available to copy. EXPORT must run before IMPORT").build();
        }

        Ec2Client destEc2 = awsClientProvider.getDestinationEc2Client(destRegion);
        CopySnapshotResponse response = destEc2.copySnapshot(CopySnapshotRequest.builder()
                .sourceRegion(sourceRegion.id())
                .sourceSnapshotId(sourceSnapshotId)
                .description("Laminar migration snapshot copy for operation " + unit.getOperationId())
                .build());
        String copiedSnapshotId = response.snapshotId();
        lastSnapshotId = copiedSnapshotId;
        lastSnapshotRegion = destRegion;

        Optional<Snapshot> completed = pollUntilTerminal(destEc2, copiedSnapshotId);
        if (completed.isEmpty() || completed.get().state() != SnapshotState.COMPLETED) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Snapshot copy " + copiedSnapshotId + " did not complete within " + SNAPSHOT_POLL_TIMEOUT)
                    .jobId(Optional.of(copiedSnapshotId)).build();
        }
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                .jobId(Optional.of(copiedSnapshotId)).build();
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        Target source = targetRegistry.require(unit.getSourceConnectionRef());
        Target dest = targetRegistry.require(unit.getDestConnectionRef());
        Map<String, String> sourceConfig = ObjectUtils.defaultIfNull(source.getConnectionConfig(), Map.of());
        Map<String, String> destConfig = ObjectUtils.defaultIfNull(dest.getConnectionConfig(), Map.of());

        long sourceSize = latestSnapshotVolumeSize(Region.of(sourceConfig.get("region")), sourceConfig.get("volumeId"))
                .orElse(-1L);
        long destSize = lastSnapshotId != null && lastSnapshotRegion != null
                ? snapshotVolumeSize(awsClientProvider.getDestinationEc2Client(lastSnapshotRegion), lastSnapshotId).orElse(-1L)
                : -1L;

        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceSize != destSize)
                .sourceCount(sourceSize)
                .destCount(destSize)
                .build();
    }

    private WorkUnitResult doRemediate(WorkUnit unit) {
        String action = StringUtils.defaultString(unit.getAction());
        String[] parts = action.split(":", 2);
        if (parts.length != 2 || !RESIZE_ACTION_PREFIX.equals(parts[0])) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        int newSizeGiB;
        try {
            newSizeGiB = Integer.parseInt(parts[1].trim());
        } catch (NumberFormatException e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unable to parse target size from remediation action: " + unit.getAction()).build();
        }

        Target dest = targetRegistry.require(unit.getDestConnectionRef());
        Map<String, String> destConfig = ObjectUtils.defaultIfNull(dest.getConnectionConfig(), Map.of());
        Region destRegion = Region.of(destConfig.get("region"));
        String volumeId = destConfig.get("volumeId");
        Ec2Client ec2 = awsClientProvider.getDestinationEc2Client(destRegion);

        ec2.modifyVolume(ModifyVolumeRequest.builder().volumeId(volumeId).size(newSizeGiB).build());
        log.info("VOLUME_RESIZE requested {} GiB for volume {} in {}", newSizeGiB, volumeId, destRegion);
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
    }

    /** Not a real latency: less progress remaining is modeled as more delay. */
    @Override
    public Optional<TelemetrySample> readTelemetry() {
        String snapshotId = lastSnapshotId;
        Region region = lastSnapshotRegion;
        if (snapshotId == null || region == null) {
            return Optional.empty();
        }
        Ec2Client ec2 = awsClientProvider.getDestinationEc2Client(region);
        return describeSnapshot(ec2, snapshotId)
                .map(Snapshot::progress)
                .flatMap(this::parsePercent)
                .map(percent -> TelemetrySample.builder()
                        .feedDelayMs((100.0 - percent) * 1000.0)
                        .capturedAt(Instant.now())
                        .build());
    }

    @Override
    public JobStatus queryJobStatus(String jobId) {
        if (StringUtils.isBlank(jobId) || lastSnapshotRegion == null) {
            return JobStatus.UNKNOWN;
        }
        Ec2Client ec2 = awsClientProvider.getDestinationEc2Client(lastSnapshotRegion);
        return describeSnapshot(ec2, jobId)
                .map(Snapshot::state)
                .map(this::toJobStatus)
                .orElse(JobStatus.UNKNOWN);
    }

    @Override
    public HealthStatus healthCheck() {
        Region region = lastSnapshotRegion;
        if (region == null) {
            return HealthStatus.builder().healthy(true).detail("EbsConnector: no bound target to health-check yet").build();
        }
        try {
            Ec2Client ec2 = awsClientProvider.getDestinationEc2Client(region);
            ec2.describeRegions();
            return HealthStatus.builder().healthy(true).detail("Connected to EC2 in " + region).build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    private Optional<Snapshot> pollUntilTerminal(Ec2Client ec2, String snapshotId) {
        Instant deadline = Instant.now().plus(SNAPSHOT_POLL_TIMEOUT);
        while (Instant.now().isBefore(deadline)) {
            Optional<Snapshot> snapshot = describeSnapshot(ec2, snapshotId);
            if (snapshot.isPresent()
                    && (snapshot.get().state() == SnapshotState.COMPLETED || snapshot.get().state() == SnapshotState.ERROR)) {
                return snapshot;
            }
            try {
                Thread.sleep(SNAPSHOT_POLL_INTERVAL.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return snapshot;
            }
        }
        return describeSnapshot(ec2, snapshotId);
    }

    private Optional<Snapshot> describeSnapshot(Ec2Client ec2, String snapshotId) {
        try {
            List<Snapshot> snapshots = ec2.describeSnapshots(
                    DescribeSnapshotsRequest.builder().snapshotIds(snapshotId).build()).snapshots();
            return snapshots.isEmpty() ? Optional.empty() : Optional.of(snapshots.get(0));
        } catch (RuntimeException e) {
            log.warn("Unable to describe EBS snapshot {}: {}", snapshotId, e.getMessage());
            return Optional.empty();
        }
    }

    private Optional<Long> latestSnapshotVolumeSize(Region region, String volumeId) {
        if (lastSnapshotId == null || lastSnapshotRegion == null) {
            return Optional.empty();
        }
        return snapshotVolumeSize(awsClientProvider.getSourceEc2Client(region), lastSnapshotId);
    }

    private Optional<Long> snapshotVolumeSize(Ec2Client ec2, String snapshotId) {
        return describeSnapshot(ec2, snapshotId).map(s -> s.volumeSize().longValue());
    }

    private Optional<Integer> parsePercent(String progress) {
        try {
            return Optional.of(Integer.parseInt(StringUtils.remove(StringUtils.defaultString(progress), "%").trim()));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    private JobStatus toJobStatus(SnapshotState state) {
        return switch (state) {
            case PENDING -> JobStatus.RUNNING;
            case COMPLETED -> JobStatus.COMPLETED;
            case ERROR -> JobStatus.FAILED;
            default -> JobStatus.UNKNOWN;
        };
    }

    private WorkUnitResult unsupportedRightsize() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("EbsConnector does not support RIGHTSIZE work units. Use its own VOLUME_RESIZE "
                        + "remediation action instead").build();
    }

    private WorkUnitResult unsupportedBootstrap() {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason("EbsConnector does not support BOOTSTRAP work units").build();
    }
}
