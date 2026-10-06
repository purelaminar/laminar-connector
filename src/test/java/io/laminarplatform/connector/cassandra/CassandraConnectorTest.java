package io.laminarplatform.connector.cassandra;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.TestcontainerConnector;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

@Tag("testcontainers")
@Testcontainers
@TestcontainerConnector(image = "cassandra:4.1")
class CassandraConnectorTest extends ConnectorTestHarness {

    @Container
    static final CassandraContainer CASSANDRA = new CassandraContainer("cassandra:4.1");

    private CassandraConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        SecretsManagerCredentialResolver credentialResolver = mock(SecretsManagerCredentialResolver.class);
        when(credentialResolver.resolve(any())).thenReturn(new CassandraCredentials(null, null));

        connector = new CassandraConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());

        Target target = targetRegistry.register(Target.builder()
                .targetId("cassandra-target")
                .name("orders")
                .connectorType(CassandraConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "contactPoint", CASSANDRA.getHost(),
                        "port", String.valueOf(CASSANDRA.getFirstMappedPort()),
                        "localDatacenter", CASSANDRA.getLocalDatacenter(),
                        "dataDirectory", "/var/lib/cassandra/data"))
                .credentialRef("unused-mocked-ref")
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
                .workUnitId("wu-cassandra-export").operationId("op-cassandra").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderCassandraConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        CassandraConnector self = new CassandraConnector(new TargetRegistry(), mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"), registry);
        self.register();
        assertThat(registry.get("CASSANDRA")).isSameAs(self);
    }

    @Test
    void resolveConfigDefaultsTlsToTrueWhenNotSpecified() {
        CassandraConnectionConfig config = connector.resolveConfig(targetId, "orders");

        assertThat(config.isTls()).isTrue();
    }

    @Test
    void resolveConfigHonorsAnExplicitTlsFalseOverride() {
        TargetRegistry targetRegistry = new TargetRegistry();
        CassandraConnector isolatedConnector = new CassandraConnector(targetRegistry, mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());
        Target target = targetRegistry.register(Target.builder()
                .targetId("cassandra-no-tls-target")
                .connectorType(CassandraConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("contactPoint", "localhost", "port", "9042", "localDatacenter", "dc1", "tls", "false"))
                .credentialRef("unused")
                .build());

        CassandraConnectionConfig config = isolatedConnector.resolveConfig(target.getTargetId(), "orders");

        assertThat(config.isTls()).isFalse();
    }
}
