package io.quarkiverse.http.tus.it;

import java.time.Duration;
import java.util.Optional;

import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Uni;

/**
 * Awaits {@link UploadStore}'s asynchronous methods, for tests that poke the store directly.
 * A test is not a request: it can block, and everything it asserts on has settled by then.
 */
final class Stores {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private Stores() {
    }

    static <T> T await(Uni<T> uni) {
        return uni.await().atMost(TIMEOUT);
    }

    static Optional<UploadInfo> find(UploadStore store, String id) {
        return await(store.findUploadInfo(id));
    }

    static String create(UploadStore store, UploadInfo info) {
        return await(store.createUpload(info));
    }

    /** The lock, or an assertion failure if someone else holds it. */
    static UploadLock lock(UploadStore store, String id) {
        return tryLock(store, id).orElseThrow(() -> new AssertionError("upload " + id + " is locked"));
    }

    static Optional<UploadLock> tryLock(UploadStore store, String id) {
        return await(store.acquireLock(id));
    }

    static boolean isLocked(UploadStore store, String id) {
        Optional<UploadLock> lock = tryLock(store, id);
        lock.ifPresent(acquired -> unlock(store, acquired));
        return lock.isEmpty();
    }

    static void unlock(UploadStore store, UploadLock lock) {
        await(store.releaseLock(lock));
    }

    /** Takes the lock for it, as every caller in the extension does. */
    static void update(UploadStore store, String id, UploadInfo info) {
        UploadLock lock = lock(store, id);
        try {
            await(store.updateUploadInfo(lock, info));
        } finally {
            unlock(store, lock);
        }
    }

    static boolean discard(UploadStore store, String id) {
        UploadLock lock = lock(store, id);
        try {
            return await(store.discardUpload(lock));
        } finally {
            unlock(store, lock);
        }
    }
}
