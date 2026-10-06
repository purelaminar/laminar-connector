package io.laminarplatform.connector.redis;

import lombok.Value;

@Value
public class RedisCredentials {
    String username;
    String password;
}
