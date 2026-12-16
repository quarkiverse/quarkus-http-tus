package io.quarkiverse.http.tus.client.error;

/** The upload or the chunk is larger than the server accepts. */
public class TusPayloadTooLargeException extends TusClientException {
    public TusPayloadTooLargeException(String message) {
        super(message);
    }

    public TusPayloadTooLargeException(String message, Integer status) {
        super(message, status);
    }
}
