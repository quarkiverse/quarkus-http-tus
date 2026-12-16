package io.quarkiverse.http.tus.client.error;

/** The server failed to handle the request (status 500 or higher). */
public class TusServerErrorException extends TusClientException {

    public TusServerErrorException(String message, int status) {
        super(message, status);
    }
}
