package io.laminarplatform.connector.spi;

public enum MigrationMode {
    /** One managed export job then one managed import job per table. */
    EXPORT_IMPORT,
    /** Item-level copy per table, with concurrency set by the adaptive control loop. */
    ITEM_COPY,
    /** An item copy while the source is still written to, then its changes until a cutover. */
    LIVE_SYNC
}
