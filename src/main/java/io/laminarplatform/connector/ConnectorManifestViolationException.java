package io.laminarplatform.connector;

public class ConnectorManifestViolationException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ConnectorManifestViolationException(String message) {
        super(message);
    }
}
