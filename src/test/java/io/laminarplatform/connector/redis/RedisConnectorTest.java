package io.laminarplatform.connector.redis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ConnectorTestHarness;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TestcontainerConnector;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

@Tag("testcontainers")
@Testcontainers
@TestcontainerConnector(image = "redis:7-alpine")
class RedisConnectorTest extends ConnectorTestHarness {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    private RedisConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        SecretsManagerCredentialResolver credentialResolver = mock(SecretsManagerCredentialResolver.class);
        when(credentialResolver.resolve(any())).thenReturn(new RedisCredentials(null, null));

        connector = new RedisConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());

        Target target = targetRegistry.register(Target.builder()
                .targetId("redis-target")
                .connectorType(RedisConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "host", REDIS.getHost(),
                        "port", String.valueOf(REDIS.getMappedPort(6379)),
                        "rdbFilePath", "/nonexistent/dump.rdb",
                        // The container has no TLS listener, so opt out of the tls=true default.
                        "tls", "false"))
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
                .workUnitId("wu-redis-export").operationId("op-redis").tableName("default").partitionKey("default")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderRedisConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        RedisConnector self = new RedisConnector(new TargetRegistry(), mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"), registry);
        self.register();
        assertThat(registry.get("REDIS")).isSameAs(self);
    }

    @Test
    void validateAgainstLiveContainerReportsMatchingDbsize() {
        WorkUnit validateUnit = WorkUnit.builder()
                .workUnitId("wu-redis-validate").operationId("op-redis").tableName("default").partitionKey("default")
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
        WorkUnitResult result = connector.execute(validateUnit, null);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(result.isValidationMismatch()).isFalse();
        assertThat(result.getSourceCount()).isEqualTo(result.getDestCount());
    }

    @Test
    void healthCheckAgainstBoundLiveContainerIsHealthy() {
        connector.execute(sampleExportWorkUnit(), null);
        HealthStatus status = connector.healthCheck();
        assertThat(status.isHealthy()).isTrue();
    }

    @Test
    void resolveConfigDefaultsTlsToTrueWhenNotSpecified() {
        TargetRegistry targetRegistry = new TargetRegistry();
        RedisConnector isolatedConnector = new RedisConnector(targetRegistry, mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());
        Target target = targetRegistry.register(Target.builder()
                .targetId("redis-no-tls-specified")
                .connectorType(RedisConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("host", "localhost", "port", "6379"))
                .credentialRef("unused")
                .build());

        RedisConnectionConfig config = isolatedConnector.resolveConfig(target.getTargetId());

        assertThat(config.isTls()).isTrue();
    }
}
