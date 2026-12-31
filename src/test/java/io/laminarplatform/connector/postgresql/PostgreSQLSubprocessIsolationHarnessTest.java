package io.laminarplatform.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.subprocess.ConnectorProcessSupervisor;
import io.laminarplatform.connector.subprocess.ConnectorSandbox;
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
class PostgreSQLSubprocessIsolationHarnessTest {

    @Container
    static final GenericContainer<?> POSTGRES = new GenericContainer<>(DockerImageName.parse("postgres:16-alpine"))
            .withEnv("POSTGRES_PASSWORD", "postgres")
            .withExposedPorts(5432);

    private PostgreSQLConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        CredentialResolver<PostgreSQLCredentials> credentialResolver = ref -> new PostgreSQLCredentials("postgres", "postgres");

        FeatureFlags featureFlagStore = (flag, subject) -> PostgreSQLConnector.SUBPROCESS_ISOLATION_FLAG.equals(flag);

        ObjectMapper ipcObjectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .registerModule(new Jdk8Module());
        ConnectorProcessSupervisor supervisor = new ConnectorProcessSupervisor(
                new ConnectorSandbox("512M", "200%"), ipcObjectMapper, "/tmp", "test-staging-bucket", "us-east-1");

        connector = new PostgreSQLConnector(targetRegistry, credentialResolver,
                new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "test-staging-bucket", "us-east-1"),
                new ConnectorRegistry(), featureFlagStore, supervisor);
        connector.register(); // production path: registers and permits the worker's manifest ops

        Target target = targetRegistry.register(Target.builder()
                .targetId("postgresql-isolation-target")
                .connectorType(PostgreSQLConnector.CONNECTOR_TYPE)
                .connectionConfig(Map.of(
                        "host", POSTGRES.getHost(),
                        "port", String.valueOf(POSTGRES.getMappedPort(5432)),
                        "database", "postgres",
                        "sslMode", "prefer"))
                .credentialRef("isolation-cred-ref")
                .build());
        targetId = target.getTargetId();
    }

    @Test
    void validateRoutesThroughARealSubprocessAgainstARealPostgresContainer() throws Exception {
        String jdbcUrl = String.format("jdbc:postgresql://%s:%d/postgres", POSTGRES.getHost(), POSTGRES.getMappedPort(5432));
        try (var connection = java.sql.DriverManager.getConnection(jdbcUrl, "postgres", "postgres");
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS isolation_orders (id INT PRIMARY KEY)");
            statement.execute(
                    "INSERT INTO isolation_orders (id) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM isolation_orders WHERE id = 1)");
        }

        WorkUnit validateUnit = WorkUnit.builder()
                .workUnitId("wu-isolated-validate").operationId("op-isolated").tableName("isolation_orders")
                .partitionKey("isolation_orders")
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build();

        WorkUnitResult result = connector.execute(validateUnit, null);

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(result.getSourceCount()).isEqualTo(1);
        assertThat(result.getSourceCount()).isEqualTo(result.getDestCount());
        assertThat(result.getItemsDiffering()).isNull();

        WorkUnitResult checksum = connector.execute(validateUnit.toBuilder().checksum(true).build(), null);
        assertThat(checksum.getFailureReason()).isNull();
        assertThat(checksum.getItemsDiffering()).isZero();
    }

    @Test
    void healthCheckRoutesThroughARealSubprocessAgainstARealPostgresContainer() {
        // healthCheck() needs a bound target, so run a VALIDATE first.
        connector.execute(WorkUnit.builder()
                .workUnitId("wu-warm").operationId("op-isolated").tableName("isolation_orders").partitionKey("isolation_orders")
                .type(WorkUnitType.VALIDATE).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef(targetId).destConnectionRef(targetId)
                .build(), null);

        assertThat(connector.healthCheck().isHealthy()).isTrue();
    }
}
