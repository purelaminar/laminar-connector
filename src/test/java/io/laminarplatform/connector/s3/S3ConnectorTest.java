package io.laminarplatform.connector.s3;

import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.mock;
import static org.mockito.ArgumentMatchers.any;
import static org.assertj.core.api.Assertions.assertThat;

import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.PutBucketLifecycleConfigurationRequest;
import software.amazon.awssdk.services.s3.model.LifecycleRule;
import software.amazon.awssdk.services.s3.model.GetBucketLifecycleConfigurationResponse;
import software.amazon.awssdk.services.s3.model.GetBucketLifecycleConfigurationRequest;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import org.mockito.ArgumentMatchers;
import org.mockito.ArgumentCaptor;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.DispatchParams;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

class S3ConnectorTest extends ConnectorTestHarness {

    private S3Connector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        connector = new S3Connector(targetRegistry,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());

        Target target = targetRegistry.register(Target.builder()
                .targetId("s3-target")
                .connectorType(S3Connector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("bucket", "laminar-nonexistent-test-bucket", "region", "us-east-1"))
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
                .workUnitId("wu-s3-export").operationId("op-s3").tableName("orders/export.json").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderS3ConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        S3Connector self = new S3Connector(new TargetRegistry(),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"), registry);
        self.register();
        assertThat(registry.get("S3")).isSameAs(self);
    }

    @Test
    void declaresNoOutOfBandTelemetryPerInterfaceContract() {
        assertThat(connector.declareCapabilities().isSupportsOutOfBandTelemetry()).isFalse();
        assertThat(connector.readTelemetry()).isEmpty();
    }

    @Test
    void theLifecycleActionKeepsTheBucketsOwnRules() {
        LifecycleRule theirs = LifecycleRule.builder().id("expire-logs-after-30-days").build();
        S3Client s3 = mock(S3Client.class);
        when(s3.getBucketLifecycleConfiguration(ArgumentMatchers.<Consumer<GetBucketLifecycleConfigurationRequest.Builder>>any()))
                .thenReturn(GetBucketLifecycleConfigurationResponse.builder().rules(theirs).build());

        WorkUnitResult result = remediateWith(s3);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        ArgumentCaptor<PutBucketLifecycleConfigurationRequest> put =
                ArgumentCaptor.forClass(PutBucketLifecycleConfigurationRequest.class);
        verify(s3).putBucketLifecycleConfiguration(put.capture());
        assertThat(put.getValue().lifecycleConfiguration().rules()).hasSize(2).contains(theirs);
    }

    @Test
    void theLifecycleActionChangesNothingWhenTheExistingRulesCannotBeRead() {
        S3Client s3 = mock(S3Client.class);
        when(s3.getBucketLifecycleConfiguration(ArgumentMatchers.<Consumer<GetBucketLifecycleConfigurationRequest.Builder>>any()))
                .thenThrow(S3Exception.builder().statusCode(403).message("denied").build());

        assertThat(remediateWith(s3).getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        verify(s3, never()).putBucketLifecycleConfiguration(any(PutBucketLifecycleConfigurationRequest.class));
    }

    private static WorkUnitResult remediateWith(S3Client s3) {
        AwsClientProvider aws = mock(AwsClientProvider.class);
        when(aws.getDestinationS3Client(any(), any())).thenReturn(s3);
        TargetRegistry targets = new TargetRegistry();
        targets.register(Target.builder().targetId("t").connectorType(S3Connector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("bucket", "b", "region", "us-east-1")).build());
        return new S3Connector(targets, aws, new ConnectorRegistry()).execute(WorkUnit.builder()
                .workUnitId("wu").operationId("op").tableName("t").type(WorkUnitType.REMEDIATE)
                .status(WorkUnitStatus.PENDING).sourceConnectionRef("t").destConnectionRef("t")
                .action("LIFECYCLE_POLICY_UPDATE").build(), DispatchParams.builder().concurrency(1).build());
    }

    @Test
    void aChecksumReadsBothObjects() {
        assertThat(checksum("same", "same").getItemsDiffering()).isZero();
        assertThat(checksum("same", "size").getItemsDiffering()).isEqualTo(1);
    }

    private static WorkUnitResult checksum(String source, String dest) {
        S3Client from = mock(S3Client.class);
        S3Client to = mock(S3Client.class);
        when(from.getObject(ArgumentMatchers.<Consumer<GetObjectRequest.Builder>>any())).thenReturn(object(source));
        when(to.getObject(ArgumentMatchers.<Consumer<GetObjectRequest.Builder>>any())).thenReturn(object(dest));
        AwsClientProvider aws = mock(AwsClientProvider.class);
        when(aws.getSourceS3Client(any(), any())).thenReturn(from);
        when(aws.getDestinationS3Client(any(), any())).thenReturn(to);
        TargetRegistry targets = new TargetRegistry();
        targets.register(Target.builder().targetId("t").connectorType(S3Connector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("bucket", "b", "region", "us-east-1")).build());
        return new S3Connector(targets, aws, new ConnectorRegistry()).execute(WorkUnit.builder().operationId("op")
                .tableName("key").type(WorkUnitType.VALIDATE).checksum(true).sourceConnectionRef("t").destConnectionRef("t").build(), null);
    }

    private static ResponseInputStream<GetObjectResponse> object(String content) {
        return new ResponseInputStream<>(GetObjectResponse.builder().build(),
                new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)));
    }
}
