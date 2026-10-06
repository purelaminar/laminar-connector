package io.laminarplatform.connector.cassandra;

import lombok.Value;

@Value
public class CassandraCredentials {
    String username;
    String password;
}
