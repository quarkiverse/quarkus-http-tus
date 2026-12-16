package io.quarkiverse.http.tus.spi;

/**
 * Raised when an operation comes with an {@link UploadLock} that is not the upload's current one:
 * it was released, or it was taken over after its holder seemed to be gone. The store must not
 * have changed anything. The extension maps this to {@code 423 Locked}.
 */
public class UploadLockLostException extends RuntimeException {

    public UploadLockLostException(UploadLock lock) {
        super("The lock on upload " + lock.uploadId() + " is no longer held by this request");
    }
}
