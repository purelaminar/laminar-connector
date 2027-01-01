package io.laminarplatform.connector.oracle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.oracle.OracleContainer;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.spi.TargetRegistry;

/** Source and destination are two users of one Oracle database. */
@Tag("testcontainers")
@Testcontainers
class OracleConnectorTest {

    private static final String BIG_TEXT = "é".repeat(50_000);

    @Container
    static final OracleContainer ORACLE = new OracleContainer("gvenzl/oracle-free:23-slim-faststart")
            .withUsername("src").withPassword("pw");

    private static OracleConnector connector;

    @BeforeAll
    static void setUp() throws Exception {
        ExecResult created = ORACLE.execInContainer("createAppUser", "dst", "pw", ORACLE.getDatabaseName());
        assertThat(created.getExitCode()).as(created.getStdout() + created.getStderr()).isZero();

        TargetRegistry targets = new TargetRegistry();
        for (String user : new String[] {"src", "dst"}) {
            targets.register(Target.builder().targetId(user).connectorType("ORACLE").credentialRef(user)
                    .connectionConfig(Map.of("host", ORACLE.getHost(), "port", String.valueOf(ORACLE.getOraclePort()),
                            "serviceName", ORACLE.getDatabaseName(), "protocol", "tcp")).build());
        }
        connector = new OracleConnector(targets, user -> new OracleCredentials(user, "pw"), new ConnectorRegistry());
    }

    @Test
    void copiesEveryTypeOfValueAndCanBeRunAgain() throws Exception {
        for (String user : new String[] {"src", "dst"}) {
            run(user, "CREATE TABLE ORDERS (ID NUMBER PRIMARY KEY, NOTE VARCHAR2(50), WIDE NVARCHAR2(50), PRICE NUMBER(12,4),"
                    + " DAY DATE, AT TIMESTAMP(6), ATZ TIMESTAMP(6) WITH TIME ZONE, DOC CLOB, RAWDOC BLOB,"
                    + " RATIO BINARY_DOUBLE, RATIO4 BINARY_FLOAT)");
        }
        run("src", "INSERT INTO ORDERS (ID, NOTE, WIDE, PRICE, DAY, AT, ATZ, RATIO, RATIO4) SELECT LEVEL, 'note ' || LEVEL, UNISTR('\\4F60\\597D'),"
                + " LEVEL / 8, DATE '2026-01-02' + LEVEL / 24, TIMESTAMP '2026-01-02 03:04:05.678901',"
                + " TIMESTAMP '2026-01-02 03:04:05.678901 +05:30', LEVEL / 3, LEVEL / 3 FROM DUAL CONNECT BY LEVEL <= 1000");
        run("src", "INSERT INTO ORDERS (ID, RATIO, RATIO4) VALUES (1001, BINARY_DOUBLE_NAN, BINARY_FLOAT_INFINITY)");
        try (Connection c = open("src")) {
            assertThat(c.getNetworkTimeout()).as("a long query may take as long as it needs").isZero();
        }
        try (Connection c = open("src"); PreparedStatement update = c.prepareStatement(
                "UPDATE ORDERS SET DOC = ?, RAWDOC = ? WHERE ID IN (7, 500)")) {
            update.setString(1, BIG_TEXT);
            update.setBytes(2, new byte[100_000]);
            update.executeUpdate();
        }
        // A row an earlier, interrupted copy already wrote; it must be skipped, not fail or be replaced.
        run("dst", "INSERT INTO ORDERS (ID, NOTE) VALUES (3, 'already here')");

        assertThat(copy("ORDERS", null).getFailureReason()).isNull();
        assertThat(copy("ORDERS", null).getFailureReason()).isNull();

        WorkUnitResult counts = connector.execute(unit(WorkUnitType.VALIDATE, "ORDERS"), null);
        assertThat(counts.getSourceCount()).isEqualTo(1001);
        assertThat(counts.getDestCount()).isEqualTo(1001);
        assertThat(text("dst", "SELECT NOTE FROM ORDERS WHERE ID = 3")).isEqualTo("already here");
        assertThat(text("dst", "SELECT DOC FROM ORDERS WHERE ID = 7")).isEqualTo(BIG_TEXT);
        assertThat(text("dst", "SELECT DBMS_LOB.GETLENGTH(RAWDOC) FROM ORDERS WHERE ID = 500")).isEqualTo("100000");
        String fields = "SELECT NOTE || '|' || WIDE || '|' || PRICE || '|' || TO_CHAR(DAY, 'YYYY-MM-DD HH24:MI:SS') || '|'"
                + " || TO_CHAR(AT, 'YYYY-MM-DD HH24:MI:SS.FF6') || '|' || TO_CHAR(ATZ, 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')"
                + " FROM ORDERS WHERE ID = 42";
        assertThat(text("dst", fields)).isEqualTo(text("src", fields)).contains("你好");

        // Only row 3 differs, until another does.
        assertThat(checksum("ORDERS").getItemsDiffering()).isEqualTo(1);
        run("dst", "UPDATE ORDERS SET NOTE = 'note 3', WIDE = UNISTR('\\4F60\\597D'), PRICE = 3 / 8, DAY = DATE '2026-01-02' + 3 / 24,"
                + " AT = TIMESTAMP '2026-01-02 03:04:05.678901', ATZ = TIMESTAMP '2026-01-02 03:04:05.678901 +05:30', RATIO = 1, RATIO4 = 1 WHERE ID = 3");
        assertThat(checksum("ORDERS").getItemsDiffering()).isZero();
        run("dst", "UPDATE ORDERS SET RAWDOC = HEXTORAW('00') WHERE ID = 500");
        assertThat(checksum("ORDERS").getItemsDiffering()).isEqualTo(1);
    }

    private static WorkUnitResult checksum(String table) {
        return connector.execute(unit(WorkUnitType.VALIDATE, table).toBuilder().checksum(true).build(), null);
    }

    @Test
    void resumesAfterTheCursorItReported() throws Exception {
        for (String user : new String[] {"src", "dst"}) {
            run(user, "CREATE TABLE PARTS (ID NUMBER PRIMARY KEY)");
        }
        run("src", "INSERT INTO PARTS SELECT LEVEL FROM DUAL CONNECT BY LEVEL <= 300");
        String[] cursor = new String[1];
        DispatchParams params = DispatchParams.builder().concurrency(2).cursorListener((c, n) -> cursor[0] = c).build();
        assertThat(connector.execute(unit(WorkUnitType.COPY, "PARTS"), params).getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(cursor[0]).isEqualTo("D:300");

        run("dst", "TRUNCATE TABLE PARTS");
        assertThat(copy("PARTS", "D:200").getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);

        assertThat(text("dst", "SELECT MIN(ID) || '-' || COUNT(*) FROM PARTS")).isEqualTo("201-100");
    }

    @Test
    void aTableWithATwoColumnKeyCanBeCopiedTwice() throws Exception {
        for (String user : new String[] {"src", "dst"}) {
            run(user, "CREATE TABLE LINES (A NUMBER, B VARCHAR2(5), PRIMARY KEY (A, B))");
        }
        run("src", "INSERT INTO LINES VALUES (1, 'x')");
        run("src", "INSERT INTO LINES VALUES (1, 'y')");

        copy("LINES", null);

        assertThat(copy("LINES", null).getFailureReason()).isNull();
        assertThat(text("dst", "SELECT COUNT(*) FROM LINES")).isEqualTo("2");
    }

    @Test
    void onlyDuplicateKeysAreSkipped() throws Exception {
        run("src", "CREATE TABLE STRICT (ID NUMBER PRIMARY KEY, NOTE VARCHAR2(5))");
        run("dst", "CREATE TABLE STRICT (ID NUMBER PRIMARY KEY, NOTE VARCHAR2(5) NOT NULL)");
        run("src", "INSERT INTO STRICT VALUES (1, 'x')");
        run("src", "INSERT INTO STRICT VALUES (2, NULL)");
        run("dst", "INSERT INTO STRICT VALUES (1, 'x')");

        assertThat(copy("STRICT", null).getFailureReason()).contains("ORA-01400");
    }

    @Test
    void refusesHostsAndServicesThatCouldAddDriverSettings() {
        assertThat(OracleConnector.jdbcUrl(Map.of("host", "db.example.com", "serviceName", "ORCL")))
                .isEqualTo("jdbc:oracle:thin:@tcps://db.example.com:1521/ORCL");
        assertThatThrownBy(() -> OracleConnector.jdbcUrl(Map.of("host", "db", "serviceName", "X?wallet_location=/etc")))
                .hasMessageContaining("service name");
        assertThatThrownBy(() -> OracleConnector.jdbcUrl(Map.of("host", "a,b/c", "serviceName", "X")))
                .hasMessageContaining("host");
    }

    private static WorkUnitResult copy(String table, String resumeAfter) {
        return connector.execute(unit(WorkUnitType.COPY, table),
                DispatchParams.builder().concurrency(4).resumeAfter(resumeAfter).build());
    }

    private static WorkUnit unit(WorkUnitType type, String table) {
        return WorkUnit.builder().operationId("op").tableName(table).type(type)
                .sourceConnectionRef("src").destConnectionRef("dst").build();
    }

    private static Connection open(String user) throws SQLException {
        return connector.connectionTo(user).open();
    }

    private static void run(String user, String sql) throws SQLException {
        try (Connection c = open(user); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    private static String text(String user, String sql) throws SQLException {
        try (Connection c = open(user); Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    @Test
    void readsDataGuardLag() {
        assertThat(OracleConnector.parseLagMs("+01 02:03:04")).contains(93_784_000.0);
        assertThat(OracleConnector.parseLagMs(null)).isEmpty();
    }

    @Test
    void healthFollowsTheTargetLastUsed() {
        connector.execute(unit(WorkUnitType.VALIDATE, "ANY"), DispatchParams.builder().concurrency(1).build());

        assertThat(connector.healthCheck()).isEqualTo(HealthStatus.builder().healthy(true).detail("Connected").build());
        assertThat(connector.readTelemetry()).isEmpty(); // not a standby
    }
}
