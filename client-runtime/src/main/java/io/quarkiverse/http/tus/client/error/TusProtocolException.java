package io.quarkiverse.http.tus.client.error;

/**
 * The server's answer is not one that the TUS protocol allows or that the client can act on. If the
 * status code is what was unexpected, for instance 401 or 403, {@link #status()} has it.
 */
public class TusProtocolException extends TusClientException {

    public TusProtocolException(String message) {
        super(message);
    }

    public TusProtocolException(String message, Integer status) {
        super(message, status);
    }
}
