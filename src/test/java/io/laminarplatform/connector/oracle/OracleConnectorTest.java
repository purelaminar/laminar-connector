package io.laminarplatform.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.containers.OracleContainer;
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
// gvenzl/oracle-xe is amd64-only. Under arm64 emulation first-boot init never finishes inside the
// startup wait.
@EnabledIfSystemProperty(named = "os.arch", matches = "(amd64|x86_64)")
@Testcontainers
@TestcontainerConnector(image = "gvenzl/oracle-xe:21-slim-faststart")
class OracleConnectorTest extends ConnectorTestHarness {

    @Container
    static final OracleContainer ORACLE = new OracleContainer("gvenzl/oracle-xe:21-slim-faststart")
            // Oracle XE init routinely exceeds Testcontainers' default startup wait, even with the
            // faststart image.
            .withStartupTimeout(java.time.Duration.ofMinutes(8));

    private OracleConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        SecretsManagerCredentialResolver credentialResolver = mock(SecretsManagerCredentialResolver.class);
        when(credentialResolver.resolve(any())).thenReturn(new OracleCredentials(ORACLE.getUsername(), ORACLE.getPassword()));

        connector = new OracleConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());

        Target target = targetRegistry.register(Target.builder()
                .targetId("oracle-target")
                .connectorType(OracleConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "host", ORACLE.getHost(),
                        "port", String.valueOf(ORACLE.getFirstMappedPort()),
                        "serviceName", ORACLE.getDatabaseName(),
                        // The default tcps protocol needs a client wallet this test doesn't have.
                        "protocol", "tcp"))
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
                .workUnitId("wu-oracle-export").operationId("op-oracle").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
    }

    @Test
    void registersItselfUnderOracleConnectorType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        OracleConnector self = new OracleConnector(new TargetRegistry(), mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"), registry);
        self.register();
        assertThat(registry.get("ORACLE")).isSameAs(self);
    }

    @Test
    void validateAgainstLiveContainerReportsMatchingRowCounts() throws Exception {
        try (var connection = java.sql.DriverManager.getConnection(ORACLE.getJdbcUrl(), ORACLE.getUsername(), ORACLE.getPassword());
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE orders (id NUMBER PRIMARY KEY)");
            statement.execute("INSERT INTO orders (id) VALUES (1)");
        }

        WorkUnit validateUnit = WorkUnit.builder()
                .workUnitId("wu-oracle-validate").operationId("op-oracle").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();
        var result = connector.execute(validateUnit, null);

        assertThat(result.getOutcome()).isEqualTo(io.laminarplatform.connector.spi.WorkUnitOutcome.SUCCESS);
        assertThat(result.getSourceCount()).isEqualTo(result.getDestCount());
    }

    @Test
    void resolveConfigDefaultsProtocolToTcpsWhenNotSpecified() {
        TargetRegistry targetRegistry = new TargetRegistry();
        OracleConnector isolatedConnector = new OracleConnector(targetRegistry, mock(SecretsManagerCredentialResolver.class),
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry());
        Target target = targetRegistry.register(Target.builder()
                .targetId("oracle-no-protocol-specified")
                .connectorType(OracleConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of("host", "db.example.com", "port", "1521", "serviceName", "ORCL"))
                .credentialRef("unused")
                .build());

        OracleConnectionConfig config = isolatedConnector.resolveConfig(target.getTargetId());

        assertThat(config.getProtocol()).isEqualTo("tcps");
    }
}
