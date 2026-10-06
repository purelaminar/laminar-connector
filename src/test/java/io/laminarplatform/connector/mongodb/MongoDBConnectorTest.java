package io.laminarplatform.connector.mongodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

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
@TestcontainerConnector(image = "mongo:6.0")
class MongoDBConnectorTest extends ConnectorTestHarness {

    @Container
    static final MongoDBContainer MONGODB = new MongoDBContainer(DockerImageName.parse("mongo:6.0"));

    private MongoDBConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        SecretsManagerCredentialResolver credentialResolver = mock(SecretsManagerCredentialResolver.class);
        when(credentialResolver.resolve(any())).thenReturn(new MongoDBCredentials("root", "root"));

        connector = new MongoDBConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());

        Target target = targetRegistry.register(Target.builder()
                .targetId("mongodb-target")
                .connectorType(MongoDBConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "host", MONGODB.getHost(),
                        "port", String.valueOf(MONGODB.getFirstMappedPort()),
                        "database", "laminar"))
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
                .workUnitId("wu-mongodb-export").operationId("op-mongodb").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderMongodbConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        MongoDBConnector self = new MongoDBConnector(new TargetRegistry(), mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"), registry);
        self.register();
        assertThat(registry.get("MONGODB")).isSameAs(self);
    }

    @Test
    void resolveConfigDefaultsTlsToTrueWhenNotSpecified() {
        MongoDBConnectionConfig config = connector.resolveConfig(targetId);

        assertThat(config.isTls()).isTrue();
    }

    @Test
    void resolveConfigHonorsAnExplicitTlsFalseOverride() {
        TargetRegistry targetRegistry = new TargetRegistry();
        MongoDBConnector isolatedConnector = new MongoDBConnector(targetRegistry, mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());
        Target target = targetRegistry.register(Target.builder()
                .targetId("mongodb-no-tls-target")
                .connectorType(MongoDBConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("host", "localhost", "port", "27017", "database", "laminar", "tls", "false"))
                .credentialRef("unused")
                .build());

        MongoDBConnectionConfig config = isolatedConnector.resolveConfig(target.getTargetId());

        assertThat(config.isTls()).isFalse();
    }
}
