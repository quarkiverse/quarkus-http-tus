package io.quarkiverse.httptus.client.runtime.error;

public class TusOffsetMismatchException extends TusClientException {
    public TusOffsetMismatchException(String message) {
        super(message);
    }
}
