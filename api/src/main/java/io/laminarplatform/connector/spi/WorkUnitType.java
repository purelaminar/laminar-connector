package io.laminarplatform.connector.spi;

public enum WorkUnitType {
    EXPORT,
    IMPORT,
    VALIDATE,

    REMEDIATE,

    RIGHTSIZE,

    BOOTSTRAP,

    /** Item-level copy whose concurrency the engine adapts mid-run (see RateController). */
    COPY,

    /**
     * Live sync, each for all of WorkUnit.tableNames at once. SYNC_START checks both sides and makes the source
     * keep its changes; the tables are then copied with COPY.
     */
    SYNC_START,
    /** Applies the source's changes to the destination until it is cancelled. It can be run again at any time. */
    SYNC,
    /** Once the source is no longer written to: applies what is left, then sets the destination's sequences. */
    SYNC_CUTOVER,
    /** Makes the source stop keeping changes, whether or not the sync was finished. */
    SYNC_STOP
}
