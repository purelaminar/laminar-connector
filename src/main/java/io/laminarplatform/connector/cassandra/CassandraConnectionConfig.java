package io.laminarplatform.connector.cassandra;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class CassandraConnectionConfig {
    String contactPoint;
    int port;
    String localDatacenter;
    String keyspace;
    String dataDirectory;
    String credentialRef;
    boolean tls;
}
