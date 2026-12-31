package io.laminarplatform.connector;

/**
 * Lets the engine change a work unit's concurrency while a connector is still running it. The
 * connector reports every completed operation through onOp and re-reads concurrency() before
 * issuing the next one.
 */
public interface RateController {

    int concurrency();

    /** The most concurrency this controller will ever ask for, so a connector can size its pool. */
    int maxConcurrency();

    void onOp(OpSample sample);

    /**
     * The connector's own figures for the source it is about to copy (for DynamoDB, DescribeTable's
     * ItemCount and TableSizeBytes; approximate on AWS, refreshed about every six hours). Progress
     * and data volume are reported against them.
     */
    default void onSourceDescribed(long itemCount, long sizeBytes) {
    }

    /** True once nobody wants the work unit's result; the connector should stop at the next batch. */
    default boolean cancelled() {
        return false;
    }

    /** True while a probe has concurrency above or below the model-based level. */
    default boolean probing() {
        return false;
    }

    /**
     * Why concurrency last changed (PROBE_START, PROBE_END, CEILING_CAP, MODEL_UPDATE), or null
     * if it never has. Observability only.
     */
    default String lastAdjustmentReason() {
        return null;
    }

    /** One completed target operation (for DynamoDB, one BatchWriteItem call). */
    record OpSample(int itemsCompleted, double latencyMs, boolean throttled) {
    }

    static RateController fixed(int concurrency) {
        int fixed = Math.max(1, concurrency);
        return new RateController() {
            @Override
            public int concurrency() {
                return fixed;
            }

            @Override
            public int maxConcurrency() {
                return fixed;
            }

            @Override
            public void onOp(OpSample sample) {
            }
        };
    }
}
