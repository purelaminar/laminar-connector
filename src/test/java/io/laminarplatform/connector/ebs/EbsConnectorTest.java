package io.laminarplatform.connector.ebs;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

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
}
