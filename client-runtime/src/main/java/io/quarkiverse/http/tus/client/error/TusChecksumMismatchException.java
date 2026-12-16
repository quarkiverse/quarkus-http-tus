package io.quarkiverse.http.tus.client.error;

public class TusChecksumMismatchException extends TusClientException {
    public TusChecksumMismatchException(String message) {
        super(message);
    }
}
