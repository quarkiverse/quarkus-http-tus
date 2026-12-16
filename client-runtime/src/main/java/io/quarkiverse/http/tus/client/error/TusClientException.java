package io.quarkiverse.http.tus.client.error;

import java.util.OptionalInt;

/**
 * An upload or a request failed. The subclasses name the reasons that a caller may want to handle;
 * the failure of the connection itself is not one of them, and is reported as the exception of the
 * HTTP client.
 */
public class TusClientException extends RuntimeException {

    private final Integer status;

    public TusClientException(String message) {
        this(message, (Integer) null);
    }

    public TusClientException(String message, Throwable cause) {
        super(message, cause);
        this.status = null;
    }

    /** @param status the status code that the server answered, or null if that is not the reason */
    protected TusClientException(String message, Integer status) {
        super(message);
        this.status = status;
    }

    /** The status code that the server answered, if that is the reason for the failure. */
    public OptionalInt status() {
        return status == null ? OptionalInt.empty() : OptionalInt.of(status);
    }
}
