package io.quarkiverse.http.tus.client.error;

public class TusOffsetMismatchException extends TusClientException {
    public TusOffsetMismatchException(String message) {
        super(message);
    }
}
