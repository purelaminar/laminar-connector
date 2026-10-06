package io.laminarplatform.connector.mysql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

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
@TestcontainerConnector(image = "mysql:8.0")
class MySQLConnectorTest extends ConnectorTestHarness {

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0");

    private MySQLConnector connector;
    private TargetRegistry targetRegistry;
    private String targetId;

    @BeforeEach
    void setUp() {
        targetRegistry = new TargetRegistry();
        SecretsManagerCredentialResolver credentialResolver = mock(SecretsManagerCredentialResolver.class);
        when(credentialResolver.resolve(any())).thenReturn(new MySQLCredentials(MYSQL.getUsername(), MYSQL.getPassword()));

        connector = new MySQLConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());

        Target target = targetRegistry.register(Target.builder()
                .targetId("mysql-target")
                .connectorType(MySQLConnector.CONNECTOR_TYPE)
                .connectionConfig(java.util.Map.of(
                        "host", MYSQL.getHost(),
                        "port", String.valueOf(MYSQL.getFirstMappedPort()),
                        "database", MYSQL.getDatabaseName(),
                        // The container has no TLS, so opt out of the REQUIRED sslMode default.
                        "sslMode", "PREFERRED"))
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
                .workUnitId("wu-mysql-export").operationId("op-mysql").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderMysqlConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        MySQLConnector self = new MySQLConnector(targetRegistry, mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"), registry);
        self.register();
        assertThat(registry.get("MYSQL")).isSameAs(self);
    }

    @Test
    void validateAgainstLiveContainerReportsMatchingRowCounts() throws Exception {
        try (var connection = java.sql.DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY)");
            statement.execute("INSERT IGNORE INTO orders (id) VALUES (1), (2), (3)");
        }

        WorkUnit validateUnit = WorkUnit.builder()
                .workUnitId("wu-mysql-validate").operationId("op-mysql").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
        WorkUnitResult result = connector.execute(validateUnit, null);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(result.isValidationMismatch()).isFalse();
        assertThat(result.getSourceCount()).isEqualTo(result.getDestCount());
    }

    @Test
    void healthCheckAgainstBoundLiveContainerIsHealthy() throws Exception {
        try (var connection = java.sql.DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword())) {
            connection.isValid(2);
        }
        WorkUnit validateUnit = WorkUnit.builder()
                .workUnitId("wu-mysql-bind").operationId("op-mysql").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
        connector.execute(validateUnit, null);

        HealthStatus status = connector.healthCheck();
        assertThat(status.isHealthy()).isTrue();
    }

    @Test
    void resolveConfigDefaultsSslModeToRequiredWhenNotSpecified() {
        Target target = targetRegistry.register(Target.builder()
                .targetId("mysql-no-ssl-mode-specified")
                .connectorType(MySQLConnector.CONNECTOR_TYPE)
                .connectionConfig(java.util.Map.of("host", "db.example.com", "port", "3306", "database", "orders"))
                .credentialRef("unused")
                .build());

        MySQLConnectionConfig config = connector.resolveConfig(target.getTargetId());

        assertThat(config.getSslMode()).isEqualTo("REQUIRED");
        assertThat(config.getEnabledTlsProtocols()).isEqualTo("TLSv1.3");
    }
}
