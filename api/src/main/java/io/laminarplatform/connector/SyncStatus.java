package io.laminarplatform.connector;

/**
 * behindBytes is how much of the source's log is not yet applied, including what belongs to other tables.
 * retainedBytes is how much of it the source keeps on its disk for this sync.
 */
public record SyncStatus(long behindBytes, long retainedBytes) {
}
