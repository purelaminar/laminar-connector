package io.laminarplatform.connector;

import java.time.Duration;
import java.util.function.Consumer;

import lombok.Builder;
import lombok.Value;

@Value
@Builder(toBuilder = true)
public class DispatchParams {
    int concurrency;

    double issueRateOpsPerSec;

    Duration leaseTimeout;

    /** Null means run at the fixed concurrency above; see controller(). */
    RateController rateController;

    /** COPY only: a cursor an earlier copy of the table reported; the copy starts after it. Null copies every item. */
    String resumeAfter;

    /** COPY only: told as the copy's resume cursor advances. Null when nobody records it. */
    AdaptiveBatchPump.CursorListener cursorListener;

    /** SYNC and SYNC_CUTOVER only: told about once a second how far the sync is. Null when nobody reads it. */
    Consumer<SyncStatus> syncListener;

    /** The rateController, or one that stays at concurrency. */
    public RateController controller() {
        return rateController != null ? rateController : RateController.fixed(concurrency);
    }
}
