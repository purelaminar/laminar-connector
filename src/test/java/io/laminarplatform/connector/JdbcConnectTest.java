package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.laminarplatform.connector.mysql.MySQLConnector;
import io.laminarplatform.connector.mysql.MySQLCredentials;
import io.laminarplatform.connector.oracle.OracleConnector;
import io.laminarplatform.connector.oracle.OracleCredentials;
import io.laminarplatform.connector.postgresql.PostgreSQLConnector;
import io.laminarplatform.connector.postgresql.PostgreSQLCredentials;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;

class JdbcConnectTest {

    @Test
    @Timeout(60)
    void aServerThatAcceptsButNeverAnswersIsGivenUpOn() throws IOException {
        InetAddress local = InetAddress.getLoopbackAddress();
        try (ServerSocket silent = new ServerSocket(0, 50, local)) { // the system accepts for it
            TargetRegistry targets = new TargetRegistry();
            targets.register(Target.builder().targetId("db").credentialRef("ref").connectionConfig(Map.of(
                    "host", local.getHostAddress(), "port", String.valueOf(silent.getLocalPort()), "database", "d",
                    "serviceName", "d", "protocol", "tcp")).build());
            ConnectorRegistry registry = new ConnectorRegistry();
            List<JdbcConnector> connectors = List.of(
                    new PostgreSQLConnector(targets, ref -> new PostgreSQLCredentials("u", "p"), registry),
                    new MySQLConnector(targets, ref -> new MySQLCredentials("u", "p"), registry),
                    new OracleConnector(targets, ref -> new OracleCredentials("u", "p"), registry));

            connectors.parallelStream().forEach(connector -> assertThatThrownBy(() -> connector.connectionTo("db").open())
                    .as(connector.getClass().getSimpleName()).isInstanceOf(SQLException.class));
        }
    }
}
