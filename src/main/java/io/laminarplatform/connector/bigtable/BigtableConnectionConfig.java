package io.laminarplatform.connector.bigtable;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class BigtableConnectionConfig {
    String projectId;
    String instanceId;
    String appProfileId;
    String credentialRef;
    String emulatorHost;
    int emulatorPort;
}
