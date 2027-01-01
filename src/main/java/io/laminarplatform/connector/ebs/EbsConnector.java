package io.laminarplatform.connector.ebs;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;

import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.JobStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.CopySnapshotRequest;
import software.amazon.awssdk.services.ec2.model.CreateSnapshotRequest;
import software.amazon.awssdk.services.ec2.model.DescribeSnapshotsRequest;
import software.amazon.awssdk.services.ec2.model.Filter;
import software.amazon.awssdk.services.ec2.model.ModifyVolumeRequest;
import software.amazon.awssdk.services.ec2.model.Snapshot;
import software.amazon.awssdk.services.ec2.model.SnapshotState;

@Slf4j
@Component
public class EbsConnector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "EBS";
    private static final String RESIZE_ACTION_PREFIX = "VOLUME_RESIZE";
    private static final Duration SNAPSHOT_POLL_INTERVAL = Duration.ofSeconds(15);

    private final TargetRegistry targetRegistry;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;
    private final Duration pollEvery;

    /** The newest snapshot of any operation. Only for health and telemetry, which are not about one operation. */
    private volatile StartedSnapshot lastSnapshot;

    private record StartedSnapshot(String snapshotId, Region region, AwsClientProvider.TenantRole role) {
    }

    @Autowired
    public EbsConnector(TargetRegistry targetRegistry, AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry) {
        this(targetRegistry, awsClientProvider, connectorRegistry, SNAPSHOT_POLL_INTERVAL);
    }

    EbsConnector(TargetRegistry targetRegistry, AwsClientProvider awsClientProvider, ConnectorRegistry connectorRegistry,
            Duration pollEvery) {
        this.targetRegistry = targetRegistry;
        this.awsClientProvider = awsClientProvider;
        this.connectorRegistry = connectorRegistry;
        this.pollEvery = pollEvery;
    }

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsOutOfBandTelemetry(true)
                .supportedProbeShapes(List.of(ProbeShape.NOOP_PROBE))
                .maxConcurrentOps(10)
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

    /** Not a real latency: less progress remaining is modeled as more delay. */
    @Override
    public Optional<TelemetrySample> readTelemetry() {
        StartedSnapshot last = lastSnapshot;
        if (last == null) {
            return Optional.empty();
        }
        Ec2Client ec2 = awsClientProvider.getDestinationEc2Client(last.region(), last.role());
        return describeSnapshot(ec2, last.snapshotId())
                .map(Snapshot::progress)
                .flatMap(this::parsePercent)
                .map(percent -> TelemetrySample.builder()
                        .feedDelayMs((100.0 - percent) * 1000.0)
                        .capturedAt(Instant.now())
                        .build());
    }

    @Override
    public JobStatus queryJobStatus(String jobId) {
        StartedSnapshot last = lastSnapshot;
        if (StringUtils.isBlank(jobId) || last == null) {
            return JobStatus.UNKNOWN;
        }
        Ec2Client ec2 = awsClientProvider.getDestinationEc2Client(last.region(), last.role());
        return describeSnapshot(ec2, jobId)
                .map(Snapshot::state)
                .map(this::toJobStatus)
                .orElse(JobStatus.UNKNOWN);
    }

    @Override
    public HealthStatus healthCheck() {
        StartedSnapshot last = lastSnapshot;
        if (last == null) {
            return HealthStatus.builder().healthy(true).detail("EbsConnector: no bound target to health-check yet").build();
        }
        try {
            awsClientProvider.getDestinationEc2Client(last.region(), last.role()).describeRegions();
            return HealthStatus.builder().healthy(true).detail("Connected to EC2 in " + last.region()).build();
        } catch (RuntimeException e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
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

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> doExport(unit, params);
                case IMPORT -> doImport(unit, params);
                case VALIDATE -> unit.isChecksum()
                        ? WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                                .failureReason("EBS snapshots can be compared by size only").build()
                        : doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for volume (operation {}): {}",
                    unit.getType(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit, DispatchParams params) {
        Side source = side(unit.getSourceConnectionRef());
        Ec2Client ec2 = awsClientProvider.getSourceEc2Client(source.region(), source.role());
        String snapshotId = ec2.createSnapshot(CreateSnapshotRequest.builder()
                .volumeId(source.volumeId())
                .description(exported(unit))
                .build()).snapshotId();
        lastSnapshot = new StartedSnapshot(snapshotId, source.region(), source.role());
        awaitCompleted(ec2, snapshotId, params.controller());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                .exportArn(snapshotId)
                .jobId(Optional.of(snapshotId)).build();
    }

    private WorkUnitResult doImport(WorkUnit unit, DispatchParams params) {
        Side source = side(unit.getSourceConnectionRef());
        Side dest = side(unit.getDestConnectionRef());
        Snapshot snapshot = findSnapshot(awsClientProvider.getSourceEc2Client(source.region(), source.role()), exported(unit), source);
        Ec2Client destEc2 = awsClientProvider.getDestinationEc2Client(dest.region(), dest.role());
        String copiedSnapshotId = destEc2.copySnapshot(CopySnapshotRequest.builder()
                .sourceRegion(source.region().id())
                .sourceSnapshotId(snapshot.snapshotId())
                .description(imported(unit))
                .build()).snapshotId();
        lastSnapshot = new StartedSnapshot(copiedSnapshotId, dest.region(), dest.role());
        awaitCompleted(destEc2, copiedSnapshotId, params.controller());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                .jobId(Optional.of(copiedSnapshotId)).build();
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        Side source = side(unit.getSourceConnectionRef());
        Side dest = side(unit.getDestConnectionRef());
        long sourceSize = findSnapshot(awsClientProvider.getSourceEc2Client(source.region(), source.role()),
                exported(unit), source).volumeSize();
        long destSize = findSnapshot(awsClientProvider.getDestinationEc2Client(dest.region(), dest.role()),
                imported(unit), dest).volumeSize();
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceSize != destSize)
                .sourceCount(sourceSize)
                .destCount(destSize)
                .build();
    }

    private record Side(String volumeId, Region region, AwsClientProvider.TenantRole role) {
    }

    private Side side(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        return new Side(config.get("volumeId"), Region.of(config.get("region")), awsClientProvider.roleFor(target));
    }

    // A snapshot's description is how a later work unit finds the one that belongs to its own operation.
    private static String exported(WorkUnit unit) {
        return "Laminar migration snapshot for operation " + unit.getOperationId();
    }

    private static String imported(WorkUnit unit) {
        return "Laminar migration snapshot copy for operation " + unit.getOperationId();
    }

    private static Snapshot findSnapshot(Ec2Client ec2, String description, Side side) {
        return ec2.describeSnapshotsPaginator(request -> request.ownerIds("self")
                        .filters(Filter.builder().name("description").values(description).build())).snapshots().stream()
                // EC2 reads * and ? in a filter as wildcards
                .filter(snapshot -> description.equals(snapshot.description()) && snapshot.state() == SnapshotState.COMPLETED)
                .max(Comparator.comparing(Snapshot::startTime))
                .orElseThrow(() -> new IllegalStateException("No finished \"" + description + "\" in " + side.region()));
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

        Side dest = side(unit.getDestConnectionRef());
        awsClientProvider.getDestinationEc2Client(dest.region(), dest.role())
                .modifyVolume(ModifyVolumeRequest.builder().volumeId(dest.volumeId()).size(newSizeGiB).build());
        log.info("VOLUME_RESIZE requested {} GiB for volume {} in {}", newSizeGiB, dest.volumeId(), dest.region());
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).opsCompleted(1).build();
    }

    /** Without a time limit: the first snapshot of a large volume takes hours. */
    private void awaitCompleted(Ec2Client ec2, String snapshotId, RateController controller) {
        while (true) {
            Snapshot snapshot = ec2.describeSnapshots(request -> request.snapshotIds(snapshotId)).snapshots().get(0);
            if (snapshot.state() == SnapshotState.COMPLETED) {
                return;
            }
            Validate.validState(snapshot.state() != SnapshotState.ERROR, "Snapshot %s failed: %s", snapshotId, snapshot.stateMessage());
            if (controller.cancelled()) {
                throw new CancellationException("Cancelled. AWS still finishes snapshot " + snapshotId);
            }
            try {
                Thread.sleep(pollEvery.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for snapshot " + snapshotId, e);
            }
        }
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
}
