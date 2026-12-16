package io.quarkiverse.httptus.client.error;

public class TusOffsetMismatchException extends TusClientException {
    public TusOffsetMismatchException(String message) {
        super(message);
    }
}
