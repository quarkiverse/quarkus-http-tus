package io.quarkiverse.http.tus.spi;

import java.io.ByteArrayOutputStream;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.vertx.core.buffer.Buffer;

/**
 * An {@link UploadStore} for backends that would rather append a whole {@code byte[]} than
 * consume a stream.
 * <p>
 * The staged-write contract is satisfied by holding each staged chunk in memory:
 * {@link #stageChunk} collects the stream, {@link #commitChunk} hands the bytes to
 * {@link #appendBytes} and advances the record, {@link #abortChunk} drops them. That buffers a
 * chunk per in-flight upload — which is the point of choosing this class. The chunks are held per
 * lock, so a lost lock is noticed when {@link #appendBytes} checks it, before anything is written. A store that cares
 * about memory implements the three methods directly.
 * <p>
 * Subclasses implement the record methods ({@link #findUploadInfo}, {@link #createUpload},
 * {@link #updateUploadInfo}), {@link #appendBytes}, {@link #concatenate}, {@link #discardUpload},
 * the lock pair and {@link #cleanupExpiredUploads}. Only {@link #appendBytes} may block; the
 * record methods are subscribed to on the event loop like every other SPI method, and a store
 * whose records are in memory simply returns {@code Uni.createFrom().item(...)}.
 */
public abstract class BufferingUploadStore implements UploadStore {

    private final Map<UploadLock, byte[]> staged = new ConcurrentHashMap<>();

    /**
     * Appends {@code data} to the upload's bytes. Called from {@link #commitChunk} while the
     * framework holds the upload's lock; {@code offset} is the upload's current offset, i.e.
     * where the first byte lands. Store bytes only — the adapter advances the record.
     * <p>
     * Write at {@code offset}, over whatever is there, rather than at the end: if this succeeds but
     * persisting the record then fails, the client sends the same bytes again. Throw
     * {@link UploadLockLostException} instead of writing if {@code lock} is not the current one.
     */
    protected abstract void appendBytes(UploadLock lock, long offset, byte[] data);

    @Override
    public Uni<Long> stageChunk(UploadLock lock, long offset, Multi<Buffer> data, long expectedLength) {
        String id = lock.uploadId();
        return findUploadInfo(id).chain(found -> {
            UploadInfo info = found.orElse(null);
            if (info == null) {
                return Uni.createFrom().failure(new UploadNotFoundException(id));
            }
            if (offset != info.getOffset()) {
                return Uni.createFrom().failure(new OffsetMismatchException(
                        "Write at offset " + offset + " but upload " + id + " is at offset " + info.getOffset(),
                        info.getOffset()));
            }
            return data.collect().in(ByteArrayOutputStream::new, (out, buf) -> out.writeBytes(buf.getBytes()))
                    .onItem().transform(out -> {
                        byte[] bytes = out.toByteArray();
                        staged.put(lock, bytes);
                        return (long) bytes.length;
                    });
        });
    }

    @Override
    public Uni<Void> commitChunk(UploadLock lock, long offset, long bytesStaged) {
        String id = lock.uploadId();
        byte[] bytes = staged.remove(lock);
        if (bytes == null) {
            if (bytesStaged != 0) {
                return Uni.createFrom().failure(new IllegalStateException(
                        "commitChunk(" + id + ") without a staged chunk"));
            }
            bytes = new byte[0];
        }
        final byte[] data = bytes;
        return findUploadInfo(id).chain(found -> {
            UploadInfo info = found.orElse(null);
            if (info == null) {
                return Uni.createFrom().<Void> failure(new UploadNotFoundException(id));
            }
            // appendBytes is synchronous by design — this class exists for stores whose client
            // blocks — so it must not run on the event loop the body arrived on.
            return Uni.createFrom().<Void> item(() -> {
                appendBytes(lock, offset, data);
                return null;
            })
                    .runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
                    .chain(() -> {
                        // On a copy: if the store refuses the update, the old record stays valid.
                        UploadInfo advanced = UploadInfo.fromJson(info.toJson());
                        advanced.setOffset(offset + data.length);
                        advanced.setLastActivity(Instant.now());
                        return updateUploadInfo(lock, advanced);
                    });
        });
    }

    @Override
    public Uni<Void> abortChunk(UploadLock lock, long offset) {
        staged.remove(lock);
        return Uni.createFrom().voidItem();
    }
}
