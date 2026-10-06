package io.laminarplatform.connector.oracle;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class OracleConnectionConfig {
    String host;
    int port;
    String serviceName;
    String credentialRef;
    String protocol;
}
