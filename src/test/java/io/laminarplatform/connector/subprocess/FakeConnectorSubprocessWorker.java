package io.laminarplatform.connector.subprocess;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;

public class FakeConnectorSubprocessWorker implements ConnectorSubprocessWorker {

    @Override
    public WorkUnitResult execute(WorkUnit unit, Map<String, String> sourceConnectionConfig,
            SubprocessCredentials sourceCredentials, Map<String, String> destConnectionConfig,
            SubprocessCredentials destCredentials) {
        if ("boom".equals(unit.getTableName())) {
            throw new IllegalStateException("synthetic failure for isolation test");
        }
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .exportArn(describe(sourceConnectionConfig, sourceCredentials))
                .failureReason(describe(destConnectionConfig, destCredentials))
                .build();
    }

    @Override
    public HealthStatus healthCheck(Map<String, String> connectionConfig, SubprocessCredentials credentials) {
        return HealthStatus.builder().healthy(true).detail(describe(connectionConfig, credentials)).build();
    }

    @Override
    public Optional<TelemetrySample> readTelemetry(Map<String, String> connectionConfig, SubprocessCredentials credentials) {
        if (connectionConfig != null && "no-sample".equals(connectionConfig.get("host"))) {
            return Optional.empty();
        }
        return Optional.of(TelemetrySample.builder().feedDelayMs(42.0).capturedAt(Instant.EPOCH).build());
    }

    private String describe(Map<String, String> config, SubprocessCredentials credentials) {
        if (config == null && credentials == null) {
            return null;
        }
        String host = config != null ? config.get("host") : "null-config";
        String username = credentials != null ? credentials.username() : "null-credentials";
        return username + "@" + host;
    }
}
