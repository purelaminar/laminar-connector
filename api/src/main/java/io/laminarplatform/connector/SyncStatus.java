package io.laminarplatform.connector;

/**
 * behindBytes is how much of the source's log is not yet applied, including what belongs to other tables. A source that
 * does not tell its log's size has behindSeconds instead, the age of the oldest change not yet applied. The other is null.
 * retainedBytes is how much of it the source keeps on its disk for this sync.
 */
public record SyncStatus(Long behindBytes, long retainedBytes, Long behindSeconds) {

    public SyncStatus(long behindBytes, long retainedBytes) {
        this(behindBytes, retainedBytes, null);
    }
}
