package io.laminarplatform.connector;

import java.util.NoSuchElementException;

public class ConnectorNotFoundException extends NoSuchElementException {
    private static final long serialVersionUID = 1L;

    public ConnectorNotFoundException(String message) {
        super(message);
    }
}
