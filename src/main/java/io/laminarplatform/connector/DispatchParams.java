package io.laminarplatform.connector;

import java.time.Duration;

import lombok.Builder;
import lombok.Value;

@Value
@Builder(toBuilder = true)
public class DispatchParams {
    int concurrency;

    double issueRateOpsPerSec;

    Duration leaseTimeout;

    /** Set for COPY work units; null means run at the fixed concurrency above. */
    RateController rateController;

    /** COPY only: a cursor an earlier copy of the table reported; the copy starts after it. Null copies every item. */
    String resumeAfter;

    /** COPY only: told as the copy's resume cursor advances. Null when nobody records it. */
    AdaptiveBatchPump.CursorListener cursorListener;
}
