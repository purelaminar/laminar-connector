package io.laminarplatform.connector.ebs;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.CopySnapshotRequest;
import software.amazon.awssdk.services.ec2.model.CopySnapshotResponse;
import software.amazon.awssdk.services.ec2.model.CreateSnapshotRequest;
import software.amazon.awssdk.services.ec2.model.CreateSnapshotResponse;
import software.amazon.awssdk.services.ec2.model.DescribeSnapshotsRequest;
import software.amazon.awssdk.services.ec2.model.DescribeSnapshotsResponse;
import software.amazon.awssdk.services.ec2.model.Snapshot;
import software.amazon.awssdk.services.ec2.model.SnapshotState;

class EbsConnectorTest extends ConnectorTestHarness {

    private EbsConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        connector = new EbsConnector(targetRegistry,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());

        Target target = targetRegistry.register(Target.builder()
                .targetId("ebs-target")
                .connectorType(EbsConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("volumeId", "vol-0000000000nonexistent", "region", "us-east-1"))
                .build());
        targetId = target.getTargetId();
    }

    @Override
    protected LaminarConnector connector() {
        return connector;
    }

    @Override
    protected WorkUnit sampleExportWorkUnit() {
        return WorkUnit.builder()
                .workUnitId("wu-ebs-export").operationId("op-ebs").tableName("unused").partitionKey("unused")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderEbsConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        EbsConnector self = new EbsConnector(new TargetRegistry(),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"), registry);
        self.register();
        assertThat(registry.get("EBS")).isSameAs(self);
    }

    @Test
    void aChecksumIsRefusedRatherThanPassedOnSizeAlone() {
        WorkUnitResult result = connector.execute(sampleExportWorkUnit().toBuilder().type(WorkUnitType.VALIDATE).checksum(true).build(), null);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(result.getItemsDiffering()).isNull();
        assertThat(connector.declareCapabilities().isSupportsChecksum()).isFalse();
    }

    /** Snapshots finish on the second look. */
    private static final class FakeEc2 implements Ec2Client {
        private final List<Snapshot> snapshots = new ArrayList<>();
        private final List<String> copiedFrom = new ArrayList<>();
        private final String region;

        FakeEc2(String region) {
            this.region = region;
        }

        private String add(String description, int size) {
            String id = "snap-" + region + "-" + snapshots.size();
            snapshots.add(Snapshot.builder().snapshotId(id).description(description).volumeSize(size)
                    .startTime(Instant.ofEpochSecond(snapshots.size())).state(SnapshotState.PENDING).build());
            return id;
        }

        @Override
        public CreateSnapshotResponse createSnapshot(CreateSnapshotRequest request) {
            return CreateSnapshotResponse.builder().snapshotId(add(request.description(), request.volumeId().length())).build();
        }

        @Override
        public CopySnapshotResponse copySnapshot(CopySnapshotRequest request) {
            copiedFrom.add(request.sourceSnapshotId());
            return CopySnapshotResponse.builder().snapshotId(add(request.description(), 7)).build();
        }

        @Override
        public DescribeSnapshotsResponse describeSnapshots(DescribeSnapshotsRequest request) {
            List<Snapshot> found = snapshots.stream().filter(s -> request.snapshotIds().isEmpty()
                    || request.snapshotIds().contains(s.snapshotId())).toList();
            if (!request.snapshotIds().isEmpty()) {
                snapshots.replaceAll(s -> found.contains(s) ? s.toBuilder().state(SnapshotState.COMPLETED).build() : s);
            }
            return DescribeSnapshotsResponse.builder().snapshots(found).build();
        }

        @Override
        public String serviceName() {
            return "ec2";
        }

        @Override
        public void close() {
            // nothing is open
        }
    }

    @Test
    void eachOperationImportsAndComparesItsOwnSnapshotAcrossRegions() {
        Map<Region, FakeEc2> ec2 = Map.of(Region.US_EAST_1, new FakeEc2("east"), Region.EU_WEST_1, new FakeEc2("west"));
        TargetRegistry targets = new TargetRegistry();
        for (String[] target : new String[][] {{"a", "1234567", "us-east-1"}, {"b", "123456789", "us-east-1"}, {"dest", "x", "eu-west-1"}}) {
            targets.register(Target.builder().targetId(target[0]).connectorType("EBS")
                    .connectionConfig(Map.of("volumeId", target[1], "region", target[2])).build());
        }
        EbsConnector ebs = new EbsConnector(targets, new AwsClientProvider(AnonymousCredentialsProvider.create(),
                AnonymousCredentialsProvider.create(), "", "") {
            @Override
            public Ec2Client getSourceEc2Client(Region region, TenantRole role) {
                return ec2.get(region);
            }

            @Override
            public Ec2Client getDestinationEc2Client(Region region, TenantRole role) {
                return ec2.get(region);
            }
        }, new ConnectorRegistry(), Duration.ofMillis(1));
        DispatchParams params = DispatchParams.builder().concurrency(1).build();
        WorkUnit a = WorkUnit.builder().operationId("op-a").sourceConnectionRef("a").destConnectionRef("dest").build();
        WorkUnit b = a.toBuilder().operationId("op-b").sourceConnectionRef("b").build();

        String snapshotOfA = ebs.execute(a.toBuilder().type(WorkUnitType.EXPORT).build(), params).getExportArn();
        ebs.execute(b.toBuilder().type(WorkUnitType.EXPORT).build(), params);
        assertThat(ebs.execute(a.toBuilder().type(WorkUnitType.IMPORT).build(), params).getFailureReason()).isNull();

        assertThat(ec2.get(Region.EU_WEST_1).copiedFrom).containsExactly(snapshotOfA);
        WorkUnitResult checked = ebs.execute(a.toBuilder().type(WorkUnitType.VALIDATE).build(), params);
        assertThat(checked.getSourceCount()).isEqualTo(7).isEqualTo(checked.getDestCount());
        assertThat(ebs.execute(a.toBuilder().operationId("op-*").type(WorkUnitType.IMPORT).build(), params).getFailureReason())
                .contains("No finished");
    }
}
