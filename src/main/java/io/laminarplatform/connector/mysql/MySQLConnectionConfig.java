package io.laminarplatform.connector.mysql;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class MySQLConnectionConfig {
    String host;
    int port;
    String database;
    String credentialRef;
    String sslMode;
    String enabledTlsProtocols;
}
