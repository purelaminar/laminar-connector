package io.laminarplatform.connector.spi;

import java.time.Instant;
import java.util.Map;

import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder(toBuilder = true)
@Jacksonized
public class Target {
    String targetId;
    String tenantId;
    String name;
    String connectorType;
    Map<String, String> connectionConfig;
    String credentialRef;
    Instant createdAt;
}
