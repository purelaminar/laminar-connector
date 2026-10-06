package io.laminarplatform.connector.postgresql;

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
import io.laminarplatform.connector.TestcontainerConnector;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.subprocess.ConnectorProcessSupervisor;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.FeatureFlags;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

@Tag("testcontainers")
@Testcontainers
@TestcontainerConnector(image = "postgres:16-alpine")
class PostgreSQLConnectorHarnessTest extends ConnectorTestHarness {

    @Container
    static final GenericContainer<?> POSTGRES = new GenericContainer<>(DockerImageName.parse("postgres:16-alpine"))
            .withEnv("POSTGRES_PASSWORD", "postgres")
            .withExposedPorts(5432);

    private PostgreSQLConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        SecretsManagerCredentialResolver credentialResolver = mock(SecretsManagerCredentialResolver.class);
        when(credentialResolver.resolve(any())).thenReturn(new PostgreSQLCredentials("postgres", "postgres"));

        connector = new PostgreSQLConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry(), mock(FeatureFlags.class), mock(ConnectorProcessSupervisor.class));

        Target target = targetRegistry.register(Target.builder()
                .targetId("postgresql-harness-target")
                .connectorType(PostgreSQLConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "host", POSTGRES.getHost(),
                        "port", String.valueOf(POSTGRES.getMappedPort(5432)),
                        "database", "postgres",
                        // The container has no TLS certificate, so opt out of the verify-full
                        // sslMode default.
                        "sslMode", "prefer"))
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
                .workUnitId("wu-postgresql-export").operationId("op-postgresql").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void validateAgainstLiveContainerReportsMatchingRowCounts() throws Exception {
        String jdbcUrl = String.format("jdbc:postgresql://%s:%d/postgres", POSTGRES.getHost(), POSTGRES.getMappedPort(5432));
        try (var connection = java.sql.DriverManager.getConnection(jdbcUrl, "postgres", "postgres");
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY)");
            statement.execute("INSERT INTO orders (id) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM orders WHERE id = 1)");
        }

        WorkUnit validateUnit = WorkUnit.builder()
                .workUnitId("wu-postgresql-validate").operationId("op-postgresql").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
        WorkUnitResult result = connector.execute(validateUnit, null);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(result.getSourceCount()).isEqualTo(result.getDestCount());
    }
}
