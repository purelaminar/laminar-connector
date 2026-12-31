package io.laminarplatform.connector;

import java.util.List;
import java.util.Optional;

import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class WorkUnitResult {
    WorkUnitOutcome outcome;

    String exportArn;

    boolean validationMismatch;
    long sourceCount;
    long destCount;
    /** Set only when the contents were compared: 0 if they match, otherwise at least how many items differ. */
    Long itemsDiffering;

    String failureReason;

    @Builder.Default
    int opsIssued = 0;
    @Builder.Default
    int opsCompleted = 0;
    @Builder.Default
    int opsFailed = 0;
    @Builder.Default
    long bytesTransferred = 0L;
    @Builder.Default
    double p50LatencyMs = 0.0;
    @Builder.Default
    double p99LatencyMs = 0.0;
    @Builder.Default
    boolean throttleSignalReceived = false;
    @Builder.Default
    List<String> errorCodes = List.of();

    @Builder.Default
    boolean workerSaturated = false;

    @Builder.Default
    Optional<String> jobId = Optional.empty();

    /** The result of a VALIDATE with checksum set. */
    public static WorkUnitResult compared(ContentDigest source, ContentDigest dest) {
        long differing = ContentDigest.differingItems(source, dest);
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                .sourceCount(source.count()).destCount(dest.count())
                .itemsDiffering(differing).validationMismatch(differing > 0).build();
    }

    public static WorkUnitResult unsupported(String connectorType, WorkUnit unit) {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                .failureReason(connectorType + " does not support " + unit.getType() + " work units").build();
    }
}
