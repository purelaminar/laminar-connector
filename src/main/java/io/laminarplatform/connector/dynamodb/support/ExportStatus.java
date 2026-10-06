package io.laminarplatform.connector.dynamodb.support;

import java.util.Arrays;
import java.util.Locale;

public enum ExportStatus {
    IN_PROGRESS(Constants.IN_PROGRESS_VALUE),
    COMPLETED(Constants.COMPLETED_VALUE),
    FAILED(Constants.FAILED_VALUE);

    public static class Constants {
        public static final String IN_PROGRESS_VALUE = "IN_PROGRESS";
        public static final String COMPLETED_VALUE = "COMPLETED";
        public static final String FAILED_VALUE = "FAILED";
    }

    public static ExportStatus fromString(final String value) {
        return Arrays.stream(ExportStatus.values())
                .filter(status -> status.toString().equals(value.toUpperCase(Locale.ROOT)))
                .findFirst()
                .orElse(ExportStatus.FAILED);
    }

    private final String value;

    ExportStatus(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return this.value;
    }
}
