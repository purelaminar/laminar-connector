package io.laminarplatform.connector.subprocess;

import java.util.Map;

import io.laminarplatform.connector.spi.WorkUnit;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class ConnectorIpcRequest {
    ConnectorOp op;
    WorkUnit workUnit;
    Map<String, String> sourceConnectionConfig;
    Map<String, String> destConnectionConfig;
}
