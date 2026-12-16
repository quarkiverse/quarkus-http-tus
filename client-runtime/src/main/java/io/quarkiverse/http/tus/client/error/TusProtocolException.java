package io.quarkiverse.http.tus.client.error;

import java.util.OptionalInt;

/** The server's answer is not one that the TUS protocol allows or that the client can act on. */
public class TusProtocolException extends TusClientException {

    private final Integer status;

    public TusProtocolException(String message) {
        this(message, null);
    }

    public TusProtocolException(String message, Integer status) {
        super(message);
        this.status = status;
    }

    /** The status code, if that is what was unexpected: 401 or 403, for instance. */
    public OptionalInt status() {
        return status == null ? OptionalInt.empty() : OptionalInt.of(status);
    }
}
