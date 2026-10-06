package io.laminarplatform.connector.spi;

/** Host-supplied feature flags, keyed by flag name and a subject (e.g. a credentialRef). */
public interface FeatureFlags {
    boolean isEnabled(String flag, String subjectKey);
}
