package io.quarkiverse.http.tus.client.error;

/** The server does not support a TUS extension that the upload needs. */
public class TusCapabilityException extends TusClientException {
    private final String extension;

    public TusCapabilityException(String message, String extension) {
        super(message);
        this.extension = extension;
    }

    /** The name of the extension, for example {@code checksum}. */
    public String missingExtension() {
        return extension;
    }
}
