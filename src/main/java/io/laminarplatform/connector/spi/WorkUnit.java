package io.laminarplatform.connector.spi;

import java.time.Instant;

import lombok.Builder;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.jackson.Jacksonized;

@Getter
@Setter
@Builder
@Jacksonized
public class WorkUnit {

    private final String workUnitId;
    private final String operationId;
    private final String tableName;
    private final String partitionKey;
    private final WorkUnitType type;
    private final String idempotencyKey;

    private final String sourceConnectionRef;
    private final String destConnectionRef;

    private final String action;

    private final Double newCapacity;

    private volatile WorkUnitStatus status;
    private volatile String exportArn;
    private volatile Instant dispatchedAt;
    private volatile Instant completedAt;

    private volatile String failureReason;
}
