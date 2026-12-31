package io.laminarplatform.connector.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;

import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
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

    @Container
    static final GenericContainer<?> WITH_LOGIN = new GenericContainer<>("mongo:6.0").withExposedPorts(27017)
            .withEnv("MONGO_INITDB_ROOT_USERNAME", "root").withEnv("MONGO_INITDB_ROOT_PASSWORD", "pw")
            .waitingFor(Wait.forLogMessage("(?i).*waiting for connections.*", 2));

    private MongoDBConnector connector;
    private String targetId;

    @BeforeEach
    void setUp() {
        TargetRegistry targetRegistry = new TargetRegistry();
        CredentialResolver<MongoDBCredentials> credentialResolver = ref -> new MongoDBCredentials("root", "root");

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
        MongoDBConnector self = new MongoDBConnector(new TargetRegistry(), ref -> null,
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
        MongoDBConnector isolatedConnector = new MongoDBConnector(targetRegistry, ref -> null,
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

    @Test
    void aChecksumPassesAfterACopyAndFindsAChangedValue() {
        TargetRegistry targets = new TargetRegistry();
        for (String database : List.of("src", "dst")) {
            targets.register(Target.builder().targetId(database).connectorType("MONGODB").credentialRef("ref").connectionConfig(Map.of(
                    "host", WITH_LOGIN.getHost(), "port", String.valueOf(WITH_LOGIN.getFirstMappedPort()),
                    "database", database, "tls", "false", "authSource", "admin")).build());
        }
        MongoDBConnector copying = new MongoDBConnector(targets, ref -> new MongoDBCredentials("root", "pw"),
                new ConnectorRegistry());
        try (MongoClient client = MongoClients.create("mongodb://root:pw@" + WITH_LOGIN.getHost() + ":" + WITH_LOGIN.getFirstMappedPort())) {
            client.getDatabase("src").getCollection("items").insertMany(List.of(
                    new Document("_id", 1).append("name", "é").append("price", new Decimal128(new BigDecimal("1.10")))
                            .append("at", new Date(1_000)).append("raw", new Binary(new byte[] {0, -1}))
                            .append("nested", new Document("z", 1L).append("a", Arrays.asList(1, null, 2.5))),
                    new Document("_id", "two")));
            WorkUnit copy = WorkUnit.builder().operationId("op").tableName("items").type(WorkUnitType.COPY)
                    .sourceConnectionRef("src").destConnectionRef("dst").build();
            assertThat(copying.execute(copy, DispatchParams.builder().concurrency(1).build()).getFailureReason()).isNull();
            WorkUnit checksum = copy.toBuilder().type(WorkUnitType.VALIDATE).checksum(true).build();
            assertThat(copying.execute(checksum, null).getItemsDiffering()).isZero();

            // 1 as another type of number: equal to a query, but not the same data
            client.getDatabase("dst").getCollection("items").updateOne(new Document("_id", 1),
                    new Document("$set", new Document("nested.z", 1.0)));

            assertThat(copying.execute(checksum, null).getItemsDiffering()).isEqualTo(1);
        }
    }
}
