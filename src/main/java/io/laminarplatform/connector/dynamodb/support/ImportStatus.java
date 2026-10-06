package io.laminarplatform.connector.dynamodb.support;

import java.util.Arrays;
import java.util.Locale;

public enum ImportStatus {
    IN_PROGRESS(Constants.IN_PROGRESS_VALUE),
    COMPLETED(Constants.COMPLETED_VALUE),
    CANCELLING(Constants.CANCELLING_VALUE),
    CANCELLED(Constants.CANCELLED_VALUE),
    FAILED(Constants.FAILED_VALUE);

    public static class Constants {
        public static final String IN_PROGRESS_VALUE = "IN_PROGRESS";
        public static final String COMPLETED_VALUE = "COMPLETED";
        public static final String CANCELLING_VALUE = "CANCELLING";
        public static final String CANCELLED_VALUE = "CANCELLED";
        public static final String FAILED_VALUE = "FAILED";
    }

    public static ImportStatus fromString(final String value) {
        return Arrays.stream(ImportStatus.values())
                .filter(status -> status.toString().equals(value.toUpperCase(Locale.ROOT)))
                .findFirst()
                .orElse(ImportStatus.FAILED);
    }

    private final String value;

    ImportStatus(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return this.value;
    }
}
