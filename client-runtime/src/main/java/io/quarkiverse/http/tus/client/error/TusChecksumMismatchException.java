package io.quarkiverse.http.tus.client.error;

/** The server received other bytes than the client sent (status 460). */
public class TusChecksumMismatchException extends TusClientException {
    public TusChecksumMismatchException(String message) {
        super(message, 460);
    }
}
