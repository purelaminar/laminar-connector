package io.laminarplatform.connector.spi;

import java.util.NoSuchElementException;

public class TargetNotFoundException extends NoSuchElementException {
    private static final long serialVersionUID = 1L;

    public TargetNotFoundException(String message) {
        super(message);
    }
}
