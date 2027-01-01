package io.laminarplatform.connector.spi;

import java.time.Instant;
import java.util.List;

import lombok.Builder;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.jackson.Jacksonized;

@Getter
@Setter
@Builder(toBuilder = true)
@Jacksonized
public class WorkUnit {

    private final String workUnitId;
    private final String operationId;
    private final String tableName;
    /** Live sync only: every table of the sync. Its COPY units have tableName too. */
    private final List<String> tableNames;
    private final String partitionKey;
    private final WorkUnitType type;
    private final String idempotencyKey;

    private final String sourceConnectionRef;
    private final String destConnectionRef;

    private final String action;

    private final Double newCapacity;

    /** For VALIDATE: read both sides in full and compare contents, not only counts. */
    private final boolean checksum;

    private volatile WorkUnitStatus status;
    private volatile String exportArn;
    private volatile Instant dispatchedAt;
    private volatile Instant completedAt;

    private volatile String failureReason;
}
