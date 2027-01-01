package io.laminarplatform.connector.cassandra;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.NodeUnavailableException;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.servererrors.InvalidQueryException;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.spi.TargetRegistry;

/** Source and destination are two keyspaces of one Cassandra node. */
@Tag("testcontainers")
@Testcontainers
class CassandraConnectorTest {

    @Container
    static final CassandraContainer CASSANDRA = new CassandraContainer("cassandra:4.1")
            .withEnv("MAX_HEAP_SIZE", "768M").withEnv("HEAP_NEWSIZE", "128M");

    private static CqlSession cql;
    private static CassandraConnector connector;

    @BeforeAll
    static void setUp() {
        cql = CqlSession.builder().addContactPoint(CASSANDRA.getContactPoint())
                .withLocalDatacenter(CASSANDRA.getLocalDatacenter()).build();
        TargetRegistry targets = new TargetRegistry();
        for (String keyspace : List.of("src", "dst")) {
            cql.execute("CREATE KEYSPACE " + keyspace
                    + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}");
            targets.register(Target.builder().targetId(keyspace).connectorType("CASSANDRA").credentialRef("ref")
                    .connectionConfig(Map.of("contactPoint", CASSANDRA.getContactPoint().getHostString(),
                            "port", String.valueOf(CASSANDRA.getContactPoint().getPort()),
                            "localDatacenter", CASSANDRA.getLocalDatacenter(), "keyspace", keyspace, "tls", "false")).build());
        }
        connector = new CassandraConnector(targets, ref -> new CassandraCredentials("cassandra", "cassandra"),
                new ConnectorRegistry());
    }

    @AfterAll
    static void tearDown() {
        cql.close();
    }

    @Test
    void copiesValuesWithTheirWriteTimeAndExpiry() {
        both("CREATE TABLE %s.orders (id int, line text, note text, price decimal, tags set<text>, PRIMARY KEY (id, line))");
        cql.execute("INSERT INTO src.orders (id, line, note, price, tags) VALUES (1, 'a', 'hello', 9.99, {'x', 'y'}) USING TIMESTAMP 1000");
        cql.execute("UPDATE src.orders USING TIMESTAMP 2000 AND TTL 5000 SET note = 'later' WHERE id = 1 AND line = 'a'");
        cql.execute("INSERT INTO src.orders (id, line) VALUES (2, 'bare')");
        cql.execute("INSERT INTO src.orders (id, line, tags) VALUES (3, 'tags', {'z'})");

        assertThat(copy("orders", null).getFailureReason()).isNull();

        Row row = cql.execute("SELECT note, price, tags, WRITETIME(note) AS nw, WRITETIME(price) AS pw, TTL(note) AS nt,"
                + " TTL(price) AS pt FROM dst.orders WHERE id = 1").one();
        assertThat(row.getString("note")).isEqualTo("later");
        assertThat(row.getBigDecimal("price")).isEqualByComparingTo("9.99");
        assertThat(row.getSet("tags", String.class)).isEqualTo(Set.of("x", "y"));
        assertThat(row.getLong("nw")).isEqualTo(2000);
        assertThat(row.getLong("pw")).isEqualTo(1000);
        assertThat(row.getInt("nt")).isBetween(4000, 5000);
        assertThat(row.isNull("pt")).isTrue();
        assertThat(cql.execute("SELECT tags FROM dst.orders WHERE id = 3").one().getSet("tags", String.class)).containsExactly("z");
        assertThat(count("orders").getDestCount()).isEqualTo(3);

        assertThat(differing("orders")).isZero();
        cql.execute("UPDATE dst.orders SET tags = tags + {'w'} WHERE id = 1 AND line = 'a'");
        assertThat(differing("orders")).isEqualTo(1);
        cql.execute("UPDATE dst.orders SET note = '' WHERE id = 2 AND line = 'bare'"); // empty is not the same as unset
        assertThat(count("orders").isValidationMismatch()).isFalse();
        cql.execute("UPDATE dst.orders SET tags = tags - {'w'} WHERE id = 1 AND line = 'a'");
        assertThat(differing("orders")).isEqualTo(1);
    }

    private static Long differing(String table) {
        return connector.execute(unit(WorkUnitType.VALIDATE, table).toBuilder().checksum(true).build(), null).getItemsDiffering();
    }

    @Test
    void aRerunKeepsNewerDestinationValuesAndACursorSkipsWhatIsDone() {
        both("CREATE TABLE %s.parts (id int PRIMARY KEY, note text)");
        PreparedStatement insert = cql.prepare("INSERT INTO src.parts (id, note) VALUES (?, 'copied')");
        for (int i = 0; i < 3_000; i++) {
            cql.execute(insert.bind(i));
        }
        AtomicReference<String> cursor = new AtomicReference<>();
        DispatchParams params = DispatchParams.builder().concurrency(4).cursorListener((c, n) -> cursor.set(c)).build();
        assertThat(connector.execute(unit(WorkUnitType.COPY, "parts"), params).getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        WorkUnitResult counts = count("parts");
        assertThat(counts.getSourceCount()).isEqualTo(3_000);
        assertThat(counts.getDestCount()).isEqualTo(3_000);

        cql.execute("UPDATE dst.parts SET note = 'edited since' WHERE id = 5");
        copy("parts", null);
        assertThat(cql.execute("SELECT note FROM dst.parts WHERE id = 5").one().getString(0)).isEqualTo("edited since");

        cql.execute("TRUNCATE dst.parts");
        assertThat(copy("parts", cursor.get()).getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        // The last partition is read again on purpose.
        assertThat(count("parts").getDestCount()).isEqualTo(1);
    }

    @Test
    void aFullConnectionIsOverloadAndAnInvalidQueryIsNot() {
        assertThat(CassandraConnector.isOverload(new NodeUnavailableException(cql.getMetadata().getNodes().values().iterator().next()))).isTrue();
        assertThat(CassandraConnector.isOverload(new InvalidQueryException(null, "no such column"))).isFalse();
    }

    @Test
    void refusesTablesItWouldCopyWrongly() {
        both("CREATE TABLE %s.hits (id int PRIMARY KEY, n counter)");
        both("CREATE TABLE %s.shared (id int, line int, s text STATIC, PRIMARY KEY (id, line))");
        cql.execute("CREATE TABLE src.mixed (id int PRIMARY KEY, v int)");
        cql.execute("CREATE TABLE dst.mixed (id int PRIMARY KEY, v text)");

        assertThat(copy("hits", null).getFailureReason()).contains("Counter tables are not supported");
        assertThat(copy("shared", null).getFailureReason()).contains("static columns are not supported");
        assertThat(copy("mixed", null).getFailureReason()).contains("no column v of the same type");
        assertThat(copy("absent", null).getFailureReason()).contains("No table absent");
    }

    private static void both(String ddl) {
        cql.execute(String.format(ddl, "src"));
        cql.execute(String.format(ddl, "dst"));
    }

    private static WorkUnitResult count(String table) {
        return connector.execute(unit(WorkUnitType.VALIDATE, table), null);
    }

    private static WorkUnitResult copy(String table, String resumeAfter) {
        return connector.execute(unit(WorkUnitType.COPY, table),
                DispatchParams.builder().concurrency(4).resumeAfter(resumeAfter).build());
    }

    private static WorkUnit unit(WorkUnitType type, String table) {
        return WorkUnit.builder().operationId("op").tableName(table).type(type)
                .sourceConnectionRef("src").destConnectionRef("dst").build();
    }

    @Test
    void healthFollowsTheTargetLastUsed() {
        count("any");

        assertThat(connector.healthCheck()).isEqualTo(HealthStatus.builder().healthy(true).detail("Connected").build());
    }
}
