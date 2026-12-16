package io.quarkiverse.http.tus.spi;

import java.util.Objects;
import java.util.UUID;

/**
 * One acquisition of an upload's lock, as returned by {@link UploadStore#acquireLock}.
 * <p>
 * The token tells one holder from the next. A store that takes a lock away from a holder that
 * seems to be gone gives the next one another token, so whatever the first one still does is
 * recognised as late: its release does not free the lock of the next holder, and its bytes do not
 * end up in the upload. Two locks are equal if upload and token are, so a store can keep the
 * current one in a map, a database row or a Redis key and compare.
 *
 * @param uploadId the upload that the lock is for
 * @param token what tells this acquisition from every other one of the same upload
 */
public record UploadLock(String uploadId, String token) {

    public UploadLock {
        Objects.requireNonNull(uploadId, "uploadId");
        Objects.requireNonNull(token, "token");
    }

    /** A lock with a random token. A store whose backend issues tokens of its own uses the constructor. */
    public static UploadLock create(String uploadId) {
        return new UploadLock(uploadId, UUID.randomUUID().toString());
    }
}
