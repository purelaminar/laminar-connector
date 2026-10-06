package io.laminarplatform.connector.subprocess;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitStatus;
import io.laminarplatform.connector.spi.WorkUnitType;

class ConnectorIpcProtocolTest {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .registerModule(new Jdk8Module());

    @Test
    void connectorIpcRequestRoundTripsThroughJsonIncludingTheNestedWorkUnit() throws Exception {
        WorkUnit unit = WorkUnit.builder()
                .workUnitId("wu-1").operationId("op-1").tableName("orders").partitionKey("orders")
                .type(WorkUnitType.EXPORT).status(WorkUnitStatus.PENDING)
                .sourceConnectionRef("src").destConnectionRef("dest")
                .build();
        ConnectorIpcRequest request = ConnectorIpcRequest.builder()
                .op(ConnectorOp.EXECUTE)
                .workUnit(unit)
                .sourceConnectionConfig(Map.of("host", "h", "port", "5432"))
                .build();

        String json = objectMapper.writeValueAsString(request);
        ConnectorIpcRequest parsed = objectMapper.readValue(json, ConnectorIpcRequest.class);

        assertThat(parsed.getOp()).isEqualTo(ConnectorOp.EXECUTE);
        assertThat(parsed.getWorkUnit().getWorkUnitId()).isEqualTo("wu-1");
        assertThat(parsed.getWorkUnit().getType()).isEqualTo(WorkUnitType.EXPORT);
        assertThat(parsed.getSourceConnectionConfig()).containsEntry("host", "h");
        assertThat(parsed.getDestConnectionConfig()).isNull();
    }

    @Test
    void connectorIpcResponseRoundTripsAWorkUnitResultIncludingTheOptionalJobId() throws Exception {
        WorkUnitResult result = WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .jobId(Optional.of("12345"))
                .build();
        ConnectorIpcResponse response = ConnectorIpcResponse.builder().workUnitResult(result).build();

        String json = objectMapper.writeValueAsString(response);
        ConnectorIpcResponse parsed = objectMapper.readValue(json, ConnectorIpcResponse.class);

        assertThat(parsed.getWorkUnitResult().getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(parsed.getWorkUnitResult().getJobId()).contains("12345");
        assertThat(parsed.getHealthStatus()).isNull();
        assertThat(parsed.getErrorMessage()).isNull();
    }

    @Test
    void connectorIpcResponseRoundTripsHealthStatusAndTelemetrySample() throws Exception {
        ConnectorIpcResponse response = ConnectorIpcResponse.builder()
                .healthStatus(HealthStatus.builder().healthy(true).detail("ok").build())
                .telemetrySample(TelemetrySample.builder().feedDelayMs(1.5).capturedAt(java.time.Instant.EPOCH).build())
                .build();

        String json = objectMapper.writeValueAsString(response);
        ConnectorIpcResponse parsed = objectMapper.readValue(json, ConnectorIpcResponse.class);

        assertThat(parsed.getHealthStatus().isHealthy()).isTrue();
        assertThat(parsed.getTelemetrySample().getFeedDelayMs()).isEqualTo(1.5);
        assertThat(parsed.getTelemetrySample().getCapturedAt()).isEqualTo(java.time.Instant.EPOCH);
    }

    @Test
    void connectorIpcResponseRoundTripsAnErrorMessage() throws Exception {
        ConnectorIpcResponse response = ConnectorIpcResponse.builder().errorMessage("boom").build();

        String json = objectMapper.writeValueAsString(response);
        ConnectorIpcResponse parsed = objectMapper.readValue(json, ConnectorIpcResponse.class);

        assertThat(parsed.getErrorMessage()).isEqualTo("boom");
        assertThat(parsed.getWorkUnitResult()).isNull();
    }
}
