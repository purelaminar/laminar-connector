package io.laminarplatform.connector.postgresql;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class PostgreSQLConnectionConfig {
    String host;
    int port;
    String database;
    String credentialRef;
    String sslMode;
}
