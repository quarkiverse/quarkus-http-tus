package io.quarkiverse.http.tus.client.error;

/** The server is at another offset than the client (status 409). */
public class TusOffsetMismatchException extends TusClientException {
    public TusOffsetMismatchException(String message) {
        super(message, 409);
    }
}
