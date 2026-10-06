package io.laminarplatform.connector.mongodb;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class MongoDBConnectionConfig {
    String host;
    int port;
    String database;
    String credentialRef;
    boolean tls;
    /** Database holding the user, when it isn't the target database (often "admin"). */
    String authSource;
}
