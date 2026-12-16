package io.quarkiverse.httptus.client.runtime.error;

public class TusChecksumMismatchException extends TusClientException {
    public TusChecksumMismatchException(String message) {
        super(message);
    }
}
