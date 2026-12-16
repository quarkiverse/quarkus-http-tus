package io.quarkiverse.http.tus.it;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Singleton;

import io.quarkiverse.http.tus.spi.OffsetMismatchException;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadNotFoundException;
import io.quarkiverse.http.tus.spi.UploadStoreException;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.buffer.Buffer;

/**
 * An {@link InMemoryUploadStore} with knobs for behaving the way a hastily written third-party
 * store might: throwing synchronously instead of returning a failed {@code Uni}, or reporting a
 * stale offset. Records what the framework did in return.
 */
@Singleton
@Alternative
public class FaultyUploadStore extends InMemoryUploadStore {

    /** When set, {@link #stageChunk} throws {@link UploadNotFoundException} synchronously. */
    public final AtomicBoolean throwSyncFromStage = new AtomicBoolean();
    /** When >= 0, {@link #stageChunk} fails with {@link OffsetMismatchException} claiming this offset. */
    public final AtomicInteger reportStaleOffsetAs = new AtomicInteger(-1);
    /** When set, a failure of the body stream is wrapped in {@code UploadStoreException}, as an SDK might. */
    public final AtomicBoolean wrapStreamFailures = new AtomicBoolean();

    /** How long {@link #concatenate} takes, as it does for large uploads. */
    public volatile Duration concatenateDelay = Duration.ZERO;
    /** When set, ids are not UUIDs, as with a store that uses its database keys. */
    public final AtomicBoolean plainIds = new AtomicBoolean();
    private final AtomicInteger idCounter = new AtomicInteger();

    /** When set, {@link #createUpload} and {@link #concatenate} fail as a store does that is not reachable. */
    public final AtomicBoolean failCreate = new AtomicBoolean();
    public final AtomicBoolean failConcatenate = new AtomicBoolean();

    /** The next call of this SPI method finds that its lock was given to {@link #nextHolder}. */
    public volatile String loseLockBefore;
    public volatile UploadLock nextHolder;

    public final AtomicInteger abortCalls = new AtomicInteger();
    public final AtomicBoolean appendRanOnEventLoop = new AtomicBoolean();
    public volatile String lastCreatedId;
    /** Thread each SPI method was last called on, so a test can see where the framework calls from. */
    public final java.util.Map<String, String> callingThreads = new java.util.concurrent.ConcurrentHashMap<>();

    private void loseLock(String method, UploadLock lock) {
        if (method.equals(loseLockBefore)) {
            loseLockBefore = null;
            nextHolder = takeOver(lock.uploadId());
        }
    }

    public void reset() {
        loseLockBefore = null;
        nextHolder = null;
        callingThreads.clear();
        concatenateDelay = Duration.ZERO;
        plainIds.set(false);
        failCreate.set(false);
        failConcatenate.set(false);
        throwSyncFromStage.set(false);
        reportStaleOffsetAs.set(-1);
        wrapStreamFailures.set(false);
        abortCalls.set(0);
        appendRanOnEventLoop.set(false);
    }

    @Override
    public Uni<String> createUpload(io.quarkiverse.http.tus.spi.UploadInfo info) {
        callingThreads.put("createUpload", Thread.currentThread().getName());
        if (failCreate.get()) {
            return Uni.createFrom().failure(new UploadStoreException("the storage is not reachable"));
        }
        return super.createUpload(info).invoke(id -> lastCreatedId = id);
    }

    @Override
    protected String newId() {
        return plainIds.get() ? "upload_" + idCounter.incrementAndGet() : super.newId();
    }

    @Override
    public Uni<Void> concatenate(UploadLock finalLock, List<UploadLock> sourceLocks) {
        loseLock("concatenate", finalLock);
        if (failConcatenate.get()) {
            return Uni.createFrom().failure(new UploadStoreException("the storage is not reachable"));
        }
        if (concatenateDelay.isZero()) {
            return super.concatenate(finalLock, sourceLocks);
        }
        return Uni.createFrom().voidItem().onItem().delayIt().by(concatenateDelay)
                .chain(() -> super.concatenate(finalLock, sourceLocks));
    }

    @Override
    public Uni<java.util.Optional<UploadLock>> acquireLock(String id) {
        callingThreads.put("acquireLock", Thread.currentThread().getName());
        return super.acquireLock(id);
    }

    @Override
    public Uni<java.util.Optional<io.quarkiverse.http.tus.spi.UploadInfo>> findUploadInfo(String id) {
        callingThreads.putIfAbsent("findUploadInfo", Thread.currentThread().getName());
        return super.findUploadInfo(id);
    }

    @Override
    public Uni<Long> stageChunk(UploadLock lock, long offset, Multi<Buffer> data, long expectedLength) {
        if (throwSyncFromStage.get()) {
            throw new UploadNotFoundException(lock.uploadId());
        }
        int stale = reportStaleOffsetAs.get();
        if (stale >= 0) {
            return Uni.createFrom().failure(new OffsetMismatchException("stale offset", stale));
        }
        if (wrapStreamFailures.get()) {
            data = data.onFailure().transform(e -> new UploadStoreException("sdk wrapped: " + e, e));
        }
        return super.stageChunk(lock, offset, data, expectedLength);
    }

    @Override
    public Uni<Void> commitChunk(UploadLock lock, long offset, long bytesStaged) {
        loseLock("commitChunk", lock);
        return super.commitChunk(lock, offset, bytesStaged);
    }

    @Override
    public Uni<Void> updateUploadInfo(UploadLock lock, io.quarkiverse.http.tus.spi.UploadInfo info) {
        loseLock("updateUploadInfo", lock);
        return super.updateUploadInfo(lock, info);
    }

    @Override
    public Uni<Boolean> discardUpload(UploadLock lock) {
        loseLock("discardUpload", lock);
        return super.discardUpload(lock);
    }

    @Override
    public Uni<Void> abortChunk(UploadLock lock, long offset) {
        abortCalls.incrementAndGet();
        return super.abortChunk(lock, offset);
    }

    @Override
    protected void appendBytes(UploadLock lock, long offset, byte[] data) {
        if (Context.isOnEventLoopThread()) {
            appendRanOnEventLoop.set(true);
        }
        super.appendBytes(lock, offset, data);
    }
}
