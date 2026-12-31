package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.laminarplatform.connector.mongodb.MongoDBConnector;
import io.laminarplatform.connector.mongodb.MongoDBCredentials;
import io.laminarplatform.connector.mysql.MySQLConnector;
import io.laminarplatform.connector.mysql.MySQLCredentials;
import io.laminarplatform.connector.postgresql.PostgreSQLConnector;
import io.laminarplatform.connector.postgresql.PostgreSQLCredentials;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

/** Source and destination are two databases on one server. JdbcChecksumTest does the same for each type of column. */
@Tag("testcontainers")
@Testcontainers
class ExportImportTest {

    @Container
    static final StagingBucket BUCKET = new StagingBucket();
    @Container
    static final GenericContainer<?> POSTGRES = new GenericContainer<>("postgres:16-alpine")
            .withEnv("POSTGRES_PASSWORD", "pw").withExposedPorts(5432)
            .waitingFor(Wait.forLogMessage(".*ready to accept connections.*\\n", 2));
    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0").withPassword("pw");
    @Container
    static final GenericContainer<?> MONGO = new GenericContainer<>("mongo:7").withExposedPorts(27017)
            .withEnv("MONGO_INITDB_ROOT_USERNAME", "root").withEnv("MONGO_INITDB_ROOT_PASSWORD", "pw")
            .waitingFor(Wait.forLogMessage(".*Waiting for connections.*\\n", 2));

    private static PostgreSQLConnector postgres;

    @BeforeAll
    static void createDatabases() throws SQLException {
        for (String[] server : new String[][] {{postgresUrl("postgres"), "postgres"}, {mysqlUrl("test"), "root"}}) {
            sql(server[0], server[1], "CREATE DATABASE src");
            sql(server[0], server[1], "CREATE DATABASE dst");
        }
        postgres = new PostgreSQLConnector(targets("POSTGRESQL", POSTGRES, 5432, Map.of("sslMode", "prefer")),
                ref -> new PostgreSQLCredentials("postgres", "pw"), BUCKET.provider(), new ConnectorRegistry());
    }

    @Test
    void aTableOfSeveralPartsArrivesWhole() throws SQLException {
        both("CREATE TABLE big (id INT PRIMARY KEY, noise BYTEA)");
        // Random bytes, so 40 MB stays 40 MB when compressed: three parts.
        sql(postgresUrl("src"), "postgres", "INSERT INTO big SELECT i, (SELECT string_agg(uuid_send(gen_random_uuid()), '') "
                + "FROM generate_series(1, 640) WHERE i > 0) FROM generate_series(1, 4000) i");

        WorkUnitResult exported = run(postgres, "big", WorkUnitType.EXPORT, null);
        assertThat(exported.getFailureReason()).isNull();
        assertThat(exported.getBytesTransferred()).isGreaterThan(2L * Staging.PART_BYTES);
        assertThat(exported.getExportArn()).isEqualTo("s3://staging/postgresql/op/big.gz");

        assertThat(run(postgres, "big", WorkUnitType.IMPORT, null).getFailureReason()).isNull();
        WorkUnitResult checked = run(postgres, "big", WorkUnitType.VALIDATE, null);
        assertThat(checked.getItemsDiffering()).isZero();
        assertThat(checked.getDestCount()).isEqualTo(4000);
    }

    @Test
    void userDefinedTypesAndGeneratedCommandsAreOnlyData() throws SQLException {
        both("CREATE TYPE mood AS ENUM ('ok', 'bad'); CREATE TABLE odd (id INT PRIMARY KEY, m mood, ms mood[], r INT4RANGE, note TEXT)");
        sql(postgresUrl("src"), "postgres", "INSERT INTO odd VALUES (1, 'bad', '{ok,bad}', '[1,5)', E'\\\\! touch /tmp/ran\\n\\\\.\\n; DROP TABLE odd;')");

        for (WorkUnitType[] way : new WorkUnitType[][] {{WorkUnitType.EXPORT, WorkUnitType.IMPORT}, {WorkUnitType.COPY}}) {
            sql(postgresUrl("dst"), "postgres", "DELETE FROM odd");
            for (WorkUnitType step : way) {
                assertThat(run(postgres, "odd", step, null).getFailureReason()).as(step.name()).isNull();
            }
            assertThat(run(postgres, "odd", WorkUnitType.VALIDATE, null).getItemsDiffering()).isZero();
        }
    }

    @Test
    void aFailedOrCancelledExportLeavesNothingToImport() throws SQLException {
        both("CREATE TABLE doomed (id INT PRIMARY KEY, v INT)");
        sql(postgresUrl("src"), "postgres", "INSERT INTO doomed SELECT i, 1 FROM generate_series(1, 5000) i");
        sql(postgresUrl("src"), "postgres", "CREATE VIEW failing AS SELECT id, 1 / (3000 - id) AS v FROM doomed");

        assertThat(run(postgres, "failing", WorkUnitType.EXPORT, null).getFailureReason()).contains("division by zero");
        assertThat(run(postgres, "doomed", WorkUnitType.EXPORT, new Cancelled()).getFailureReason()).contains("Cancelled");

        S3Client s3 = BUCKET.client();
        assertThat(s3.listObjectsV2(b -> b.bucket("staging")).contents()).noneMatch(o -> o.key().contains("failing") || o.key().contains("doomed"));
        assertThat(s3.listMultipartUploads(b -> b.bucket("staging")).uploads()).isEmpty();
        assertThat(run(postgres, "doomed", WorkUnitType.IMPORT, null).getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
    }

    @Test
    void anImportThatDidNotWriteEveryRowFails() throws SQLException {
        both("CREATE TABLE strict (id INT PRIMARY KEY, v INT)");
        sql(postgresUrl("dst"), "postgres", "ALTER TABLE strict ADD CHECK (v < 500)");
        sql(postgresUrl("src"), "postgres", "INSERT INTO strict SELECT i, i FROM generate_series(1, 600) i");
        assertThat(run(postgres, "strict", WorkUnitType.EXPORT, null).getFailureReason()).isNull();
        assertThat(run(postgres, "strict", WorkUnitType.IMPORT, null).getFailureReason()).contains("strict_v_check");
        assertThat(run(postgres, "strict", WorkUnitType.IMPORT, new Cancelled()).getFailureReason()).contains("Cancelled");

        // An object cut short, as only someone writing to the bucket could leave it.
        S3Client s3 = BUCKET.client();
        String key = "postgresql/op/strict.gz";
        byte[] whole = s3.getObjectAsBytes(b -> b.bucket("staging").key(key)).asByteArray();
        s3.putObject(b -> b.bucket("staging").key(key), RequestBody.fromBytes(java.util.Arrays.copyOf(whole, whole.length / 2)));
        assertThat(run(postgres, "strict", WorkUnitType.IMPORT, null).getFailureReason()).contains("Reading the export failed");
    }

    @Test
    void aMysqlTimestampKeepsItsInstantOnAServerInAnotherTimeZone() throws SQLException {
        MySQLConnector mysql = new MySQLConnector(targets("MYSQL", MYSQL, 3306, Map.of("sslMode", "PREFERRED")),
                ref -> new MySQLCredentials("root", "pw"), BUCKET.provider(), new ConnectorRegistry());
        for (String database : List.of("src", "dst")) {
            sql(mysqlUrl(database), "root", "CREATE TABLE events (id INT PRIMARY KEY, at TIMESTAMP)");
        }
        sql(mysqlUrl("src"), "root", "INSERT INTO events VALUES (1, FROM_UNIXTIME(1767323045))");
        assertThat(run(mysql, "events", WorkUnitType.EXPORT, null).getFailureReason()).isNull();
        sql(mysqlUrl("dst"), "root", "SET GLOBAL time_zone = '+05:30'");
        try {
            assertThat(run(mysql, "events", WorkUnitType.IMPORT, null).getFailureReason()).isNull();
        } finally {
            sql(mysqlUrl("dst"), "root", "SET GLOBAL time_zone = 'SYSTEM'");
        }
        try (Connection c = DriverManager.getConnection(mysqlUrl("dst"), "root", "pw"); Statement s = c.createStatement();
                ResultSet rows = s.executeQuery("SELECT UNIX_TIMESTAMP(at) FROM events")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(1767323045);
        }
    }

    @Test
    void mongodbDocumentsKeepTheirTypes() {
        MongoDBConnector mongo = new MongoDBConnector(targets("MONGODB", MONGO, 27017, Map.of("tls", "false", "authSource", "admin")),
                ref -> new MongoDBCredentials("root", "pw"), BUCKET.provider(), new ConnectorRegistry());
        try (MongoClient client = MongoClients.create("mongodb://root:pw@" + MONGO.getHost() + ":" + MONGO.getFirstMappedPort())) {
            client.getDatabase("src").getCollection("items").insertMany(List.of(
                    new Document("_id", 1).append("price", Decimal128.parse("1.10")).append("n", 1L),
                    new Document("_id", "two").append("nested", new Document("z", null).append("a", List.of(1, 2.5)))));

            assertThat(run(mongo, "items", WorkUnitType.EXPORT, new Cancelled()).getFailureReason()).contains("Cancelled");
            assertThat(run(mongo, "items", WorkUnitType.IMPORT, null).getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
            assertThat(run(mongo, "items", WorkUnitType.EXPORT, null).getFailureReason()).isNull();
            for (int i = 0; i < 2; i++) { // a repeated import changes nothing
                assertThat(run(mongo, "items", WorkUnitType.IMPORT, null).getFailureReason()).isNull();
                WorkUnitResult checked = run(mongo, "items", WorkUnitType.VALIDATE, null);
                assertThat(checked.getItemsDiffering()).isZero();
                assertThat(checked.getDestCount()).isEqualTo(2);
            }
        }
    }

    private static final class Cancelled implements RateController {
        @Override
        public int concurrency() {
            return 1;
        }

        @Override
        public int maxConcurrency() {
            return 1;
        }

        @Override
        public void onOp(OpSample sample) {
        }

        @Override
        public boolean cancelled() {
            return true;
        }
    }

    private static WorkUnitResult run(LaminarConnector connector, String table, WorkUnitType type, RateController controller) {
        return connector.execute(WorkUnit.builder().operationId("op").tableName(table).type(type).checksum(true)
                .sourceConnectionRef("src").destConnectionRef("dst").build(),
                DispatchParams.builder().concurrency(4).rateController(controller).build());
    }

    private static TargetRegistry targets(String type, GenericContainer<?> server, int port, Map<String, String> more) {
        TargetRegistry targets = new TargetRegistry();
        for (String database : List.of("src", "dst")) {
            Map<String, String> config = new java.util.HashMap<>(more);
            config.putAll(Map.of("host", server.getHost(), "port", String.valueOf(server.getMappedPort(port)), "database", database));
            targets.register(Target.builder().targetId(database).connectorType(type).credentialRef("ref").connectionConfig(config).build());
        }
        return targets;
    }

    private static String postgresUrl(String database) {
        return "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/" + database;
    }

    private static String mysqlUrl(String database) {
        return "jdbc:mysql://" + MYSQL.getHost() + ":" + MYSQL.getFirstMappedPort() + "/" + database;
    }

    private static void both(String statement) throws SQLException {
        sql(postgresUrl("src"), "postgres", statement);
        sql(postgresUrl("dst"), "postgres", statement);
    }

    private static void sql(String url, String user, String statement) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, "pw"); Statement s = c.createStatement()) {
            s.execute(statement);
        }
    }
}
