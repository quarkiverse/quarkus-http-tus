package io.quarkiverse.http.tus.client.error;

/** The server does not support version 1.0.0 of the TUS protocol (status 412). */
public class TusVersionMismatchException extends TusClientException {
    public TusVersionMismatchException(String message) {
        super(message, 412);
    }
}
