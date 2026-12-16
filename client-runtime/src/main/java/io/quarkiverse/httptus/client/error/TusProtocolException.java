package io.quarkiverse.httptus.client.error;

public class TusProtocolException extends TusClientException {
    public TusProtocolException(String message) {
        super(message);
    }
}
