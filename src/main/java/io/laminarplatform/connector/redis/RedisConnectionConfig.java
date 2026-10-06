package io.laminarplatform.connector.redis;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class RedisConnectionConfig {
    String host;
    int port;
    String rdbFilePath;
    String credentialRef;
    boolean tls;
}
