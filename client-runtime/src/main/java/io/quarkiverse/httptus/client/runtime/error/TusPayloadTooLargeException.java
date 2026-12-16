package io.quarkiverse.httptus.client.runtime.error;

public class TusPayloadTooLargeException extends TusClientException {
    public TusPayloadTooLargeException(String message) {
        super(message);
    }
}
