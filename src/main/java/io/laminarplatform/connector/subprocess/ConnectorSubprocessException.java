package io.laminarplatform.connector.subprocess;

public class ConnectorSubprocessException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ConnectorSubprocessException(String message, Throwable cause) {
        super(message, cause);
    }

    public ConnectorSubprocessException(String message) {
        super(message);
    }
}
