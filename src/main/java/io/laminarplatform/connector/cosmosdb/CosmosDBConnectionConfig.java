package io.laminarplatform.connector.cosmosdb;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class CosmosDBConnectionConfig {
    String endpoint;
    String database;
    String credentialRef;

    @Builder.Default
    String partitionKeyPath = "/id";
}
