package io.quarkiverse.httptus.client.error;

public class TusPayloadTooLargeException extends TusClientException {
    public TusPayloadTooLargeException(String message) {
        super(message);
    }
}
