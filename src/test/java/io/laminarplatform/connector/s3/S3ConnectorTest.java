package io.laminarplatform.connector.s3;

import static org.assertj.core.api.Assertions.assertThat;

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
}
