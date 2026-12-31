package io.laminarplatform.connector.spi;

public enum WorkUnitType {
    EXPORT,
    IMPORT,
    VALIDATE,

    REMEDIATE,

    RIGHTSIZE,

    BOOTSTRAP,

    /** Item-level copy whose concurrency the engine adapts mid-run (see RateController). */
    COPY
}
