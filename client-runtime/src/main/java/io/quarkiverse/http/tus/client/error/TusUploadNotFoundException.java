package io.quarkiverse.http.tus.client.error;

/** The upload does not exist (status 404), or no longer does (status 410). */
public class TusUploadNotFoundException extends TusClientException {
    private final boolean expired;

    public TusUploadNotFoundException(String message, boolean expired) {
        super(message, expired ? 410 : 404);
        this.expired = expired;
    }

    /** True if the server answered 410: the upload has expired or was terminated. */
    public boolean knownExpired() {
        return expired;
    }
}
