package io.quarkiverse.httptus.client.error;

public class TusChecksumMismatchException extends TusClientException {
    public TusChecksumMismatchException(String message) {
        super(message);
    }
}
