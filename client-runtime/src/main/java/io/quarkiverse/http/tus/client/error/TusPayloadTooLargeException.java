package io.quarkiverse.http.tus.client.error;

public class TusPayloadTooLargeException extends TusClientException {
    public TusPayloadTooLargeException(String message) {
        super(message);
    }
}
