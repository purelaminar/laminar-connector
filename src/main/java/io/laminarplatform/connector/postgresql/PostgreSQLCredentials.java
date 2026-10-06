package io.laminarplatform.connector.postgresql;

import lombok.Value;

@Value
public class PostgreSQLCredentials {
    String username;
    String password;
}
