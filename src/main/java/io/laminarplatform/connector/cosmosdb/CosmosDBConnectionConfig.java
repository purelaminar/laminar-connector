package io.laminarplatform.connector.cosmosdb;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class CosmosDBConnectionConfig {
    String endpoint;
    String database;
    String credentialRef;
    /** All traffic over the endpoint's own port. Slower, for networks that do not let out the ports of direct connections. */
    boolean gatewayMode;

    @Builder.Default
    String partitionKeyPath = "/id";
}
