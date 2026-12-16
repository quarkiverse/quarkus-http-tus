package io.quarkiverse.http.tus.client.error;

public class TusVersionMismatchException extends TusClientException {
    public TusVersionMismatchException(String message) {
        super(message);
    }
}
