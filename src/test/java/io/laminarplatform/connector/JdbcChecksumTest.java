package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.laminarplatform.connector.mysql.MySQLConnector;
import io.laminarplatform.connector.mysql.MySQLCredentials;
import io.laminarplatform.connector.postgresql.PostgreSQLConnector;
import io.laminarplatform.connector.postgresql.PostgreSQLCredentials;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.IsolatedConnector;

/** Source and destination are two databases on one server. */
@Tag("testcontainers")
@Testcontainers
class JdbcChecksumTest {

    @Container
    static final GenericContainer<?> POSTGRES = new GenericContainer<>("postgres:16-alpine")
            .withEnv("POSTGRES_PASSWORD", "pw").withExposedPorts(5432)
            .waitingFor(Wait.forLogMessage(".*ready to accept connections.*\\n", 2));
    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0").withPassword("pw");

    @Container
    static final StagingBucket BUCKET = new StagingBucket();

    @Test
    void postgresqlNoticesAChangeInAnyColumn() throws SQLException {
        String server = "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/";
        TargetRegistry targets = targets("POSTGRESQL", POSTGRES.getHost(), POSTGRES.getMappedPort(5432), "prefer");
        CredentialResolver<PostgreSQLCredentials> login = ref -> new PostgreSQLCredentials("postgres", "pw");

        checkEveryColumn(new PostgreSQLConnector(targets, login, BUCKET.provider(), new ConnectorRegistry()), isolated(PostgreSQLConnector.class, targets, login), server, "postgres", "postgres",
                "id INT PRIMARY KEY, \"Mixed Case\" TEXT, r REAL, d FLOAT8, n NUMERIC(20,6), ts TIMESTAMPTZ, day DATE, raw BYTEA,"
                        + " doc JSONB, tags TEXT[], u UUID, ok BOOLEAN, t TIME, tz TIMETZ, ip INET, span INTERVAL, flags BIT(3)",
                "1, 'é😀', 1.2345678, 0.1, 12345678901234.000001, '2026-01-02 03:04:05.678901+05:30', '2026-01-02', '\\x00ff80',"
                        + " '{\"b\": 1, \"a\": [2]}', '{x,NULL}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', true, '01:02:03.456789', '01:02:03.456789+05:30', '10.0.0.1/8', '1 mon -2 days 03:04:05.6', B'101'",
                List.of("\"Mixed Case\" = 'é😁'", "\"Mixed Case\" = NULL", "r = 1.2345679", "d = 0.10000000000000002",
                        "n = 12345678901234.000002", "ts = '2026-01-02 03:04:05.678902+05:30'", "day = '2026-01-03'",
                        "raw = '\\x00ff81'", "doc = '{\"b\": 1, \"a\": [3]}'", "tags = '{x,y}'", "ok = false", "t = '01:02:03.45679'", "tz = '01:02:03.45679+05:30'"));
    }

    @Test
    void mysqlNoticesAChangeInAnyColumn() throws SQLException {
        String server = "jdbc:mysql://" + MYSQL.getHost() + ":" + MYSQL.getFirstMappedPort() + "/";
        TargetRegistry targets = targets("MYSQL", MYSQL.getHost(), MYSQL.getFirstMappedPort(), "PREFERRED");
        CredentialResolver<MySQLCredentials> login = ref -> new MySQLCredentials("root", "pw");

        checkEveryColumn(new MySQLConnector(targets, login, BUCKET.provider(), new ConnectorRegistry()), isolated(MySQLConnector.class, targets, login), server, "test", "root",
                "id INT PRIMARY KEY, note VARCHAR(50), f FLOAT, d DOUBLE, n DECIMAL(20,6), big BIGINT UNSIGNED, small TINYINT(1),"
                        + " bits BIT(8), dt DATETIME(6), ts TIMESTAMP(6), t TIME(6), y YEAR, raw VARBINARY(10), img BLOB, doc JSON, e ENUM('a','b'), s SET('a','b'), g POINT SRID 4326, el TIME",
                "1, 'é😀', 1.2345678, 0.1, 12345678901234.000001, 18446744073709551615, 2, b'10000001',"
                        + " '2026-01-02 03:04:05.678901', '2026-01-02 03:04:05.678901', '01:02:03.456789', 2026, x'00ff80', x'80', '{\"a\": 1}', 'a', 'a,b', ST_GeomFromText('POINT(1 2)', 4326), '23:59:59'",
                List.of("note = 'é😁'", "note = NULL", "f = 1.2345679", "d = 0.10000000000000002", "n = 12345678901234.000002",
                        "big = 18446744073709551614", "small = 1", "bits = b'10000010'", "dt = '2026-01-02 03:04:05.678902'",
                        "ts = '2026-01-02 03:04:05.678902'", "t = '01:02:03.45679'", "y = 2027", "raw = x'00ff81'", "img = x'81'",
                        "doc = '{\"a\": 2}'", "e = 'b'"));
    }

    /** Copies one row, expects no difference, then changes one column at a time and expects one. */
    private static void checkEveryColumn(LaminarConnector connector, LaminarConnector isolated, String server, String database, String user,
            String columns, String values, List<String> changes) throws SQLException {
        try (Connection admin = DriverManager.getConnection(server + database, user, "pw"); Statement sql = admin.createStatement()) {
            sql.execute("CREATE DATABASE src");
            sql.execute("CREATE DATABASE dst");
        }
        try (Connection source = DriverManager.getConnection(server + "src", user, "pw"); Statement src = source.createStatement();
                Connection dest = DriverManager.getConnection(server + "dst", user, "pw"); Statement dst = dest.createStatement()) {
            src.execute("CREATE TABLE items (" + columns + ")");
            dst.execute("CREATE TABLE items (" + columns + ")");
            src.execute("INSERT INTO items VALUES (" + values + ")");
            try (Connection opened = ((JdbcConnector) connector).connectionTo("src").open()) {
                assertThat(opened.getNetworkTimeout()).as("a long query may take as long as it needs").isZero();
            }
            assertThat(run(connector, WorkUnitType.COPY).getFailureReason()).isNull();
            assertThat(run(connector, WorkUnitType.VALIDATE).getItemsDiffering()).as("after a copy").isZero();

            for (String change : changes) {
                dst.execute("DELETE FROM items");
                dst.execute("INSERT INTO items VALUES (" + values + ")");
                assertThat(run(connector, WorkUnitType.VALIDATE).getItemsDiffering()).as("before " + change).isZero();
                dst.execute("UPDATE items SET " + change);
                WorkUnitResult result = run(connector, WorkUnitType.VALIDATE);
                assertThat(result.getItemsDiffering()).as(change).isEqualTo(1);
                assertThat(result.isValidationMismatch()).isTrue();
                assertThat(result.getDestCount()).isEqualTo(result.getSourceCount());
            }

            // Through S3: once written there, the source is no longer needed.
            dst.execute("DELETE FROM items");
            assertThat(run(connector, WorkUnitType.EXPORT).getFailureReason()).isNull();
            src.execute("ALTER TABLE items RENAME TO hidden");
            for (int i = 0; i < 2; i++) { // a repeated import changes nothing
                assertThat(run(connector, WorkUnitType.IMPORT).getFailureReason()).isNull();
            }
            src.execute("ALTER TABLE hidden RENAME TO items");
            assertThat(run(connector, WorkUnitType.VALIDATE).getItemsDiffering()).as("after an import").isZero();
            dst.execute("UPDATE items SET " + changes.get(0));

            // In a process of its own it finds the same difference and makes the same copy.
            assertThat(run(isolated, WorkUnitType.VALIDATE).getItemsDiffering()).isEqualTo(1);
            dst.execute("DELETE FROM items");
            assertThat(run(isolated, WorkUnitType.COPY).getFailureReason()).isNull();
            assertThat(run(connector, WorkUnitType.VALIDATE).getItemsDiffering()).isZero();
        }
    }

    private static LaminarConnector isolated(Class<?> type, TargetRegistry targets, CredentialResolver<?> login) {
        return new IsolatedConnector(new IsolatedConnector.Code(type.getName(), null), targets, login,
                new IsolatedConnector.Limits("128m", false, Duration.ofHours(1), Duration.ofHours(1), List.of()));
    }

    private static WorkUnitResult run(LaminarConnector connector, WorkUnitType type) {
        return connector.execute(WorkUnit.builder().operationId("op").tableName("items").type(type).checksum(true)
                .sourceConnectionRef("src").destConnectionRef("dst").build(), DispatchParams.builder().concurrency(1).build());
    }

    private static TargetRegistry targets(String type, String host, int port, String sslMode) {
        TargetRegistry targets = new TargetRegistry();
        for (String database : List.of("src", "dst")) {
            targets.register(Target.builder().targetId(database).connectorType(type).credentialRef("ref").connectionConfig(Map.of(
                    "host", host, "port", String.valueOf(port), "database", database, "sslMode", sslMode)).build());
        }
        return targets;
    }
}
