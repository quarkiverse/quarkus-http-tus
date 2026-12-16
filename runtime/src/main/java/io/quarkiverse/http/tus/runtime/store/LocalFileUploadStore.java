package io.quarkiverse.http.tus.runtime.store;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Inject;

import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.runtime.config.TusRuntimeConfig;
import io.quarkiverse.http.tus.spi.OffsetMismatchException;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadLockLostException;
import io.quarkiverse.http.tus.spi.UploadNotFoundException;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.quarkiverse.http.tus.spi.UploadStoreException;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.OpenOptions;
import io.vertx.mutiny.core.Vertx;

/**
 * The bundled store: uploads as files in a directory, records as JSON sidecars next to them.
 * <p>
 * A {@link Reserve} bean, so that an application's own {@link UploadStore} bean replaces it by
 * merely existing — a plain {@code @ApplicationScoped} implementation is enough, no
 * {@code @Alternative} and {@code @Priority} needed (though they still work).
 */
@ApplicationScoped
@Reserve
@Priority(0)
public class LocalFileUploadStore implements UploadStore {

    private static final Logger LOG = Logger.getLogger(LocalFileUploadStore.class);

    private static final String META_SUFFIX = ".meta";
    private static final String DIRECTORY_LOCK = ".lock";
    private static final String META_TMP_SUFFIX = ".meta.tmp";

    private static final Set<PosixFilePermission> OPEN_TO_OTHERS = Set.of(PosixFilePermission.OTHERS_READ,
            PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_EXECUTE);

    private final Map<String, UploadInfo> uploads = new ConcurrentHashMap<>();
    private final Map<String, Lock> activeLocks = new ConcurrentHashMap<>();
    private final AtomicBoolean initValidated = new AtomicBoolean(false);

    private Path uploadBaseDir;
    private FileChannel directoryLock;
    /** Zero disables reclamation: a lock is then held until released. */
    private long lockTimeoutMs;

    /**
     * The state of one acquisition of an upload's lock. Reclaiming a stale lock replaces it, so the
     * displaced holder is recognised by its token and can no longer write, commit, roll back or
     * release anything. Its stage is ended at once ({@code displaced}): with a stalled body it
     * would otherwise stay open until the connection times out.
     */
    private static final class Lock {
        final UploadLock handle;
        volatile long lastActivity;
        /** Store operations that hold this lock and cannot stall, so it is never stale while one runs. */
        final AtomicInteger pins = new AtomicInteger();
        /** Completes when another holder takes the lock over, which ends this holder's stage. */
        final CompletableFuture<Void> displaced = new CompletableFuture<>();

        Lock(UploadLock handle, long now) {
            this.handle = handle;
            this.lastActivity = now;
        }
    }

    @Inject
    Vertx vertx;

    @Inject
    TusRuntimeConfig tusRuntimeConfig;

    @PostConstruct
    void init() {
        this.uploadBaseDir = Path.of(tusRuntimeConfig.store().local().uploadDir()).normalize();
        this.lockTimeoutMs = tusRuntimeConfig.lockTimeout().toMillis();
        try {
            createPrivateDirectory(uploadBaseDir);
            LOG.debugf("The TUS uploads directory is %s", uploadBaseDir);
        } catch (IOException e) {
            throw new RuntimeException("Failed to create uploads directory " + uploadBaseDir, e);
        }

        if (!Files.isWritable(uploadBaseDir)) {
            throw new RuntimeException("TUS uploads directory is not writable: " + uploadBaseDir);
        }

        lockDirectory();
        initValidated.set(true);

        reloadPersistedUploads();
    }

    /**
     * Uploads are nobody else's business, and the default directory is inside one that all users of
     * the machine share. The permissions of an existing directory are left alone.
     */
    private static void createPrivateDirectory(Path directory) throws IOException {
        boolean posix = directory.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (!Files.isDirectory(directory)) {
            if (directory.getParent() != null) {
                Files.createDirectories(directory.getParent());
            }
            FileAttribute<?>[] attributes = posix
                    ? new FileAttribute<?>[] {
                            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")) }
                    : new FileAttribute<?>[0];
            Files.createDirectory(directory, attributes);
        } else if (posix && !Collections.disjoint(Files.getPosixFilePermissions(directory), OPEN_TO_OTHERS)) {
            LOG.warnf("All users of this machine can access the TUS uploads directory %s", directory);
        }
    }

    /**
     * Records and locks live in memory, so two processes on one directory would cut off and
     * overwrite each other's chunks without either noticing. The second one refuses to start.
     */
    private void lockDirectory() {
        try {
            directoryLock = FileChannel.open(uploadBaseDir.resolve(DIRECTORY_LOCK), StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE);
            if (directoryLock.tryLock() == null) {
                throw new IllegalStateException("The TUS uploads directory " + uploadBaseDir + " is in use by another"
                        + " process. Set quarkus.http-tus.store.local.upload-dir to a directory of its own.");
            }
        } catch (OverlappingFileLockException e) {
            // Two applications in one JVM, as in dev mode with continuous testing.
            LOG.warnf("The TUS uploads directory %s is in use by another application in this JVM", uploadBaseDir);
        } catch (IOException e) {
            LOG.warnf("Cannot lock the TUS uploads directory %s (%s); make sure that no other process uses it",
                    uploadBaseDir, e.getMessage());
        }
    }

    @PreDestroy
    void unlockDirectory() {
        if (directoryLock != null) {
            try {
                directoryLock.close();
            } catch (IOException e) {
                LOG.debugf("Failed to unlock %s: %s", uploadBaseDir, e.getMessage());
            }
        }
    }

    private void persistMetadata(String id, UploadInfo info) {
        try {
            Path tmpFile = uploadBaseDir.resolve(id + META_TMP_SUFFIX);
            Path metaFile = uploadBaseDir.resolve(id + META_SUFFIX);
            Files.writeString(tmpFile, info.toJson(), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmpFile, metaFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new UploadStoreException("Failed to persist the record of upload " + id, e);
        }
    }

    private void deleteMetadata(String id) {
        try {
            Files.deleteIfExists(uploadBaseDir.resolve(id + META_SUFFIX));
            Files.deleteIfExists(uploadBaseDir.resolve(id + META_TMP_SUFFIX));
        } catch (IOException e) {
            LOG.warnf(e, "Failed to delete metadata for upload %s", id);
        }
    }

    /**
     * Rescans the upload directory and reloads every persisted record. Runs at startup; a record
     * whose data file disagrees with the persisted offset is reconciled here. Public so that an
     * operator (or a test) can re-run it; it never touches an upload that is already loaded and
     * unchanged on disk beyond re-reading its record.
     */
    public void reloadPersistedUploads() {
        int loaded = 0, expired = 0, skipped = 0;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(uploadBaseDir, "*" + META_SUFFIX)) {
            for (Path metaFile : stream) {
                String fileName = metaFile.getFileName().toString();
                String id = fileName.substring(0, fileName.length() - META_SUFFIX.length());

                if (!io.quarkiverse.http.tus.runtime.TusUtils.isValidUuid(id)) {
                    skipped++;
                    continue;
                }

                // Staged bytes lie past the persisted offset until they are committed, so an upload
                // that a request is writing to must not be reconciled underneath it.
                UploadLock lock = tryLock(id);
                if (lock == null) {
                    skipped++;
                    continue;
                }
                try {
                    Path dataFile = safePath(id);
                    if (!Files.exists(dataFile)) {
                        LOG.warnf("Orphaned metadata file (no data file): %s — removing", fileName);
                        deleteMetadata(id);
                        skipped++;
                        continue;
                    }

                    try {
                        String json = Files.readString(metaFile);
                        UploadInfo info = UploadInfo.fromJson(json);

                        // Remove expired uploads
                        if (info.getExpiresAt() != null && Instant.now().isAfter(info.getExpiresAt())) {
                            Files.deleteIfExists(dataFile);
                            deleteMetadata(id);
                            expired++;
                            continue;
                        }

                        // Reconcile the data file with the persisted offset. Only committed offsets
                        // are ever persisted, while staged bytes reach the file before they are
                        // verified — so a file longer than the record holds an unverified tail from
                        // a crash mid-write, and it is cut off. A shorter file has really lost data;
                        // the record can only follow it.
                        long fileSize = Files.size(dataFile);
                        if (!info.isFinalConcat()) {
                            if (fileSize > info.getOffset()) {
                                LOG.warnf("Upload %s: data file (%d) is longer than persisted offset %d"
                                        + " — truncating unverified tail", id, fileSize, info.getOffset());
                                truncateToOffset(dataFile, info.getOffset());
                            } else if (fileSize < info.getOffset()) {
                                LOG.warnf("Upload %s: data file (%d) is shorter than persisted offset %d"
                                        + " — trusting file size", id, fileSize, info.getOffset());
                                info.setOffset(fileSize);
                            }
                        }

                        uploads.put(id, info);
                        loaded++;
                    } catch (Exception e) {
                        LOG.warnf(e, "Corrupt metadata file %s — skipping", fileName);
                        skipped++;
                    }
                } finally {
                    release(lock);
                }
            }
        } catch (IOException e) {
            LOG.warnf(e, "Failed to scan for persisted uploads in %s", uploadBaseDir);
        }

        // Clean up orphaned .meta.tmp files
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(uploadBaseDir, "*" + META_TMP_SUFFIX)) {
            for (Path tmpFile : stream) {
                Files.deleteIfExists(tmpFile);
            }
        } catch (IOException e) {
            LOG.warnf(e, "Failed to clean up tmp metadata files");
        }

        if (loaded > 0 || expired > 0 || skipped > 0) {
            LOG.debugf("Reloaded persisted uploads: loaded=%d, expired=%d, skipped=%d", loaded, expired, skipped);
        }
    }

    private Path safePath(String id) {
        Path resolved = uploadBaseDir.resolve(id).normalize();
        if (!resolved.startsWith(uploadBaseDir)) {
            throw new SecurityException("Path traversal attempt detected for id: " + id);
        }
        return resolved;
    }

    // Records live in memory, so reads and locks answer on the calling thread; anything that
    // touches a file or a sidecar runs on a worker, never on the event loop that subscribed.

    @Override
    public Uni<Optional<UploadInfo>> findUploadInfo(String id) {
        return Uni.createFrom().item(Optional.ofNullable(uploads.get(id)));
    }

    @Override
    public Uni<String> createUpload(UploadInfo info) {
        return blocking(() -> {
            String id = UUID.randomUUID().toString();
            Path file = safePath(id);
            // The record first: a data file without one is an orphan, which cleanup may remove at any time.
            persistMetadata(id, info);
            try {
                Files.createFile(file);
            } catch (IOException e) {
                deleteMetadata(id);
                throw new UploadStoreException("Failed to create upload file for " + id, e);
            }
            uploads.put(id, info);
            return id;
        });
    }

    @Override
    public Uni<Void> updateUploadInfo(UploadLock lock, UploadInfo info) {
        String id = lock.uploadId();
        if (!uploads.containsKey(id)) {
            return Uni.createFrom().voidItem();
        }
        return pinned(lock, () -> blocking(() -> {
            persistMetadata(id, info);
            uploads.put(id, info);
            return null;
        }));
    }

    /** Runs {@code work} on a Vert.x worker; a thrown exception fails the Uni. */
    private <T> Uni<T> blocking(java.util.concurrent.Callable<T> work) {
        return vertx.executeBlocking(() -> {
            try {
                return work.call();
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new UploadStoreException(e.getMessage(), e);
            }
        }, false);
    }

    @Override
    public Uni<Long> stageChunk(UploadLock lock, long offset, Multi<Buffer> data, long expectedLength) {
        String id = lock.uploadId();
        UploadInfo info = uploads.get(id);
        if (info == null) {
            return Uni.createFrom().failure(new UploadNotFoundException(id));
        }

        Lock owner = activeLocks.get(id);
        if (!isHeldBy(owner, lock)) {
            return Uni.createFrom().failure(new UploadLockLostException(lock));
        }

        // The caller's offset is never trusted: writing at a stale one would overwrite bytes
        // that were already stored and acknowledged. Callers holding the upload's lock have
        // already validated this, so a mismatch here means the write raced past validation.
        if (offset != info.getOffset()) {
            return Uni.createFrom().failure(new OffsetMismatchException(
                    "Write at offset " + offset + " but upload " + id
                            + " is at offset " + info.getOffset(),
                    info.getOffset()));
        }

        Path file = safePath(id);
        OpenOptions openOptions = new OpenOptions().setWrite(true).setCreate(false);

        // An AsyncFile may only be used on the context that opened it, and the body's buffers
        // do not necessarily arrive there — over HTTP/2 they come in on the stream's context,
        // and a worker thread may have opened the file — so every write hops onto the file's
        // context first.
        io.vertx.mutiny.core.Context fileContext = vertx.getOrCreateContext();
        Uni<Long> stage = vertx.fileSystem()
                .open(file.toString(), openOptions)
                .flatMap(asyncFile -> {
                    asyncFile.setWritePos(offset);
                    return data
                            .emitOn(command -> fileContext.runOnContext(command))
                            .onItem().transformToUniAndConcatenate(buf -> {
                                // A holder whose lock was reclaimed while it stalled must not
                                // write another byte: someone else owns this offset now. And the
                                // lock spans the whole transfer, so a slow client must not look
                                // abandoned while its bytes are still arriving.
                                if (!touch(lock)) {
                                    return Uni.createFrom().failure(displaced(lock));
                                }
                                return asyncFile.write(buf)
                                        .replaceWith((long) buf.length());
                            })
                            .collect().with(Collectors.summingLong(Long::longValue))
                            .eventually(asyncFile::close);
                })
                // A stage that ended after its lock was reclaimed staged nothing anyone may
                // commit: its bytes are interleaved with the new holder's.
                .chain(staged -> touch(lock)
                        ? Uni.createFrom().item(staged)
                        : Uni.createFrom().failure(displaced(lock)));
        Uni<Long> takenOver = Uni.createFrom().completionStage(() -> owner.displaced.copy())
                .chain(() -> Uni.createFrom().failure(displaced(lock)));
        return Uni.combine().any().of(stage, takenOver)
                .onFailure().call(e -> {
                    LOG.debugf("Upload %s: the chunk at %d stopped: %s", id, offset, e.getMessage());
                    // Not after the lock was lost: the file is the new holder's then, whatever this
                    // stage left in it is theirs to overwrite, and truncating would cut their bytes.
                    return pinned(lock, () -> truncateStaged(id, offset))
                            .onFailure().recoverWithNull();
                });
    }

    private static boolean isHeldBy(Lock current, UploadLock lock) {
        return current != null && current.handle.equals(lock);
    }

    private static UploadLockLostException displaced(UploadLock lock) {
        LOG.debugf("Upload %s: the lock was reclaimed while its holder was still writing", lock.uploadId());
        return new UploadLockLostException(lock);
    }

    /**
     * Refreshes the lock's timestamp, so that activity and not acquisition time decides staleness.
     * False if {@code lock} is no longer the current one. Both in one step: a lock that was just
     * refreshed cannot be reclaimed before the timeout has passed again.
     */
    private boolean touch(UploadLock lock) {
        return isHeldBy(activeLocks.computeIfPresent(lock.uploadId(), (id, held) -> {
            if (isHeldBy(held, lock)) {
                held.lastActivity = System.currentTimeMillis();
            }
            return held;
        }), lock);
    }

    /**
     * Pins the lock if {@code lock} still holds it: it cannot be reclaimed until {@link #unpin}.
     *
     * @throws UploadLockLostException if it does not
     */
    private Lock pin(UploadLock lock) {
        Lock current = activeLocks.computeIfPresent(lock.uploadId(), (id, held) -> {
            if (isHeldBy(held, lock)) {
                held.pins.incrementAndGet();
            }
            return held;
        });
        if (!isHeldBy(current, lock)) {
            throw new UploadLockLostException(lock);
        }
        return current;
    }

    private static void unpin(Lock lock) {
        lock.lastActivity = System.currentTimeMillis();
        lock.pins.decrementAndGet();
    }

    private <T> Uni<T> pinned(UploadLock lock, Supplier<Uni<? extends T>> work) {
        return pinned(List.of(lock), work);
    }

    /**
     * Runs {@code work} while every lock is pinned; fails without running it if one was lost. One
     * stage for all of them: a concatenation may have a thousand, and a stage for each would
     * overflow the stack.
     */
    private <T> Uni<T> pinned(List<UploadLock> locks, Supplier<Uni<? extends T>> work) {
        return Uni.createFrom().deferred(() -> {
            List<Lock> held = new ArrayList<>(locks.size());
            try {
                locks.forEach(lock -> held.add(pin(lock)));
            } catch (UploadLockLostException e) {
                held.forEach(LocalFileUploadStore::unpin);
                throw e;
            }
            return Uni.createFrom().deferred(work)
                    .eventually(() -> held.forEach(LocalFileUploadStore::unpin));
        });
    }

    @Override
    public Uni<Void> commitChunk(UploadLock lock, long offset, long bytesStaged) {
        String id = lock.uploadId();
        UploadInfo info = uploads.get(id);
        if (info == null) {
            return Uni.createFrom().failure(new UploadNotFoundException(id));
        }
        // Metadata persistence is blocking file I/O; keep it off the event loop.
        return pinned(lock, () -> vertx.<Void> executeBlocking(() -> {
            if (offset != info.getOffset()) {
                throw staleOffset("commit", id, offset, info);
            }
            // If the upload was discarded while this write was in flight, persisting
            // would recreate a .meta for an upload whose data file is gone.
            if (uploads.get(id) != info) {
                LOG.warnf("Upload %s was discarded during a write; discarding its result", id);
                return null;
            }
            // A holder that lost the lock may have left bytes past the ones of this chunk.
            truncateStagedTo(id, offset + bytesStaged);
            Instant lastActivity = info.getLastActivity();
            info.setOffset(offset + bytesStaged);
            info.setLastActivity(Instant.now());
            try {
                persistMetadata(id, info);
            } catch (UploadStoreException e) {
                info.setOffset(offset);
                info.setLastActivity(lastActivity);
                throw e;
            }
            return null;
        }, false));
    }

    private void truncateStagedTo(String id, long end) {
        try (FileChannel channel = FileChannel.open(safePath(id), StandardOpenOption.WRITE)) {
            if (channel.size() < end) {
                throw new UploadStoreException("The file of upload " + id + " has " + channel.size() + " bytes, not " + end);
            }
            channel.truncate(end);
        } catch (IOException e) {
            throw new UploadStoreException("Failed to write the file of upload " + id, e);
        }
    }

    @Override
    public Uni<Void> abortChunk(UploadLock lock, long offset) {
        String id = lock.uploadId();
        UploadInfo info = uploads.get(id);
        if (info == null) {
            // Nothing to roll back to; the discard took the file with it.
            return Uni.createFrom().voidItem();
        }
        return pinned(lock, () -> offset == info.getOffset()
                ? truncateStaged(id, offset)
                : Uni.createFrom().failure(staleOffset("abort", id, offset, info)));
    }

    private static OffsetMismatchException staleOffset(String what, String id, long offset, UploadInfo info) {
        return new OffsetMismatchException("Cannot " + what + " at offset " + offset + ": upload " + id
                + " is at offset " + info.getOffset(), info.getOffset());
    }

    /** Cuts the file back to {@code offset}, dropping whatever a stage left past it. */
    private Uni<Void> truncateStaged(String id, long offset) {
        return vertx.executeBlocking(() -> {
            Path file = safePath(id);
            if (Files.exists(file)) {
                truncateToOffset(file, offset);
            }
            return null;
        }, false).replaceWithVoid();
    }

    @Override
    public Uni<Void> concatenate(UploadLock finalLock, List<UploadLock> sourceLocks) {
        String finalId = finalLock.uploadId();
        List<String> sourceIds = sourceLocks.stream().map(UploadLock::uploadId).toList();
        UploadInfo finalInfo = uploads.get(finalId);
        if (finalInfo == null) {
            return Uni.createFrom().failure(new UploadNotFoundException(finalId));
        }
        for (String sourceId : sourceIds) {
            if (!uploads.containsKey(sourceId)) {
                return Uni.createFrom().failure(new UploadNotFoundException(sourceId));
            }
        }
        Path finalFile = safePath(finalId);

        OpenOptions writeOptions = new OpenOptions().setWrite(true).setCreate(true).setTruncateExisting(true);
        OpenOptions readOptions = new OpenOptions().setRead(true).setWrite(false).setCreate(false);

        // A copy of several gigabytes outlives the lock timeout without stalling; reclaiming the
        // locks under it let a second concatenation truncate the final file under the first.
        Uni<Void> join = Uni.createFrom().voidItem()
                .chain(() -> blocking(() -> existingFiles(sourceIds)))
                .flatMap(sources -> vertx.fileSystem().open(finalFile.toString(), writeOptions)
                        .flatMap(out -> Multi.createFrom().iterable(sources)
                                .onItem()
                                .transformToUniAndConcatenate(source -> vertx.fileSystem().open(source.toString(), readOptions)
                                        .flatMap(in -> in.pipe().endOnComplete(false).endOnFailure(false).to(out)
                                                .eventually(in::close)))
                                .collect().last()
                                .eventually(out::close)))
                .flatMap(v -> vertx.executeBlocking(() -> {
                    // A pipe does not report that its last write failed, and the partials are about
                    // to be removed.
                    long joined = Files.size(finalFile);
                    if (joined != finalInfo.getEntityLength()) {
                        throw new UploadStoreException("The partial uploads of " + finalId + " have " + joined
                                + " bytes together, not " + finalInfo.getEntityLength());
                    }
                    long offset = finalInfo.getOffset();
                    List<String> partialIds = finalInfo.getPartialIds();
                    Instant lastActivity = finalInfo.getLastActivity();
                    finalInfo.setOffset(finalInfo.getEntityLength());
                    finalInfo.setFinalConcat(false);
                    finalInfo.setPartialIds(null);
                    finalInfo.setLastActivity(Instant.now());
                    try {
                        persistMetadata(finalId, finalInfo);
                    } catch (UploadStoreException e) {
                        finalInfo.setOffset(offset);
                        finalInfo.setFinalConcat(true);
                        finalInfo.setPartialIds(partialIds);
                        finalInfo.setLastActivity(lastActivity);
                        throw e;
                    }
                    return null;
                }, false))
                .replaceWithVoid()
                .onFailure().call(e -> {
                    LOG.debugf("Upload %s: the concatenation stopped: %s", finalId, e.getMessage());
                    return truncateStaged(finalId, 0).onFailure().recoverWithNull();
                })
                .onFailure().transform(e -> e instanceof UploadStoreException || e instanceof UploadNotFoundException ? e
                        : new UploadStoreException("Failed to concatenate into " + finalId, e));
        List<UploadLock> locks = new ArrayList<>(sourceLocks);
        locks.add(finalLock);
        return pinned(locks, () -> join);
    }

    private List<Path> existingFiles(List<String> ids) {
        List<Path> files = new ArrayList<>();
        for (String id : ids) {
            Path file = safePath(id);
            if (!uploads.containsKey(id) || !Files.exists(file)) {
                throw new UploadNotFoundException(id);
            }
            files.add(file);
        }
        return files;
    }

    /**
     * Deletes an upload's bytes and record. The store's own cleanup jobs go through
     * {@link #discardIfUnlocked} instead, which takes the lock first so that they never delete
     * underneath an in-flight write.
     */
    @Override
    public Uni<Boolean> discardUpload(UploadLock lock) {
        String id = lock.uploadId();
        if (!uploads.containsKey(id)) {
            return Uni.createFrom().item(false);
        }
        return pinned(lock, () -> blocking(() -> discardLockedUpload(id)));
    }

    /**
     * For the store's own maintenance: takes the lock, discards, releases; false if in use. The
     * condition is checked again under the lock, since a client may have resumed the upload since.
     */
    private boolean discardIfUnlocked(String id, Predicate<UploadInfo> condition) {
        UploadLock lock = tryLock(id);
        if (lock == null) {
            return false;
        }
        try {
            UploadInfo info = uploads.get(id);
            return info != null && condition.test(info) && discardLockedUpload(id);
        } finally {
            release(lock);
        }
    }

    private boolean discardLockedUpload(String id) {
        UploadInfo removed = uploads.remove(id);

        Path file = safePath(id);
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            LOG.warnf(e, "Failed to delete upload file for %s", id);
        }
        deleteMetadata(id);

        return removed != null;
    }

    @Override
    public Uni<Optional<UploadLock>> acquireLock(String id) {
        return Uni.createFrom().item(Optional.ofNullable(tryLock(id)));
    }

    /** Null if someone else holds the lock. */
    private UploadLock tryLock(String id) {
        long now = System.currentTimeMillis();
        Lock fresh = new Lock(UploadLock.create(id), now);
        AtomicReference<Lock> reclaimed = new AtomicReference<>();
        Lock current = activeLocks.compute(id, (k, held) -> {
            if (held == null) {
                return fresh;
            }
            if (isStale(held, now)) {
                reclaimed.set(held);
                return fresh;
            }
            return held;
        });
        if (reclaimed.get() != null) {
            LOG.warnf("Reclaimed stale lock for upload %s (idle for %d ms)", id, now - reclaimed.get().lastActivity);
            // Off this thread: what follows is the displaced request's own failure handling.
            reclaimed.get().displaced.completeAsync(() -> null, Infrastructure.getDefaultWorkerPool());
        }
        return current == fresh ? fresh.handle : null;
    }

    private boolean isStale(Lock lock, long now) {
        return lockTimeoutMs > 0 && lock.pins.get() == 0 && now - lock.lastActivity > lockTimeoutMs;
    }

    @Override
    public Uni<Void> releaseLock(UploadLock lock) {
        release(lock);
        return Uni.createFrom().voidItem();
    }

    private void release(UploadLock lock) {
        activeLocks.computeIfPresent(lock.uploadId(), (id, held) -> isHeldBy(held, lock) ? null : held);
    }

    /**
     * Drops the idle locks of uploads that no longer exist. The lock of an upload that still exists
     * stays, even when idle: its holder may only be slow, and as long as nobody else wants the lock
     * there is no reason to make it fail. {@link #tryLock} reclaims such a lock on demand.
     */
    @Override
    public Uni<Void> cleanupStaleLocks() {
        long now = System.currentTimeMillis();
        activeLocks.entrySet().removeIf(entry -> {
            boolean stale = !uploads.containsKey(entry.getKey()) && isStale(entry.getValue(), now);
            if (stale) {
                LOG.warnf("Removing stale lock for upload %s (idle for %d ms)", entry.getKey(),
                        now - entry.getValue().lastActivity);
            }
            return stale;
        });
        return Uni.createFrom().voidItem();
    }

    private void truncateToOffset(Path file, long safeOffset) {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(safeOffset);
        } catch (IOException truncErr) {
            LOG.warnf(truncErr, "Failed to truncate file %s to offset %d", file, safeOffset);
        }
    }

    @Override
    public Uni<List<String>> cleanupExpiredUploads() {
        return blocking(this::cleanupExpiredUploadsNow);
    }

    private List<String> cleanupExpiredUploadsNow() {
        Instant now = Instant.now();
        Predicate<UploadInfo> expired = info -> info.getExpiresAt() != null && now.isAfter(info.getExpiresAt());
        List<String> expiredIds = idsOf(expired);

        // An upload being written is skipped rather than deleted underneath the write, and is
        // retried on the next run. Only what was actually removed is reported as cleaned.
        List<String> cleanedIds = new ArrayList<>();
        for (String id : expiredIds) {
            if (discardIfUnlocked(id, expired)) {
                cleanedIds.add(id);
            } else {
                LOG.debugf("Upload %s has expired but is in use, the next cleanup removes it", id);
            }
        }

        LOG.debugf("Removed expired uploads: %s", cleanedIds);
        return cleanedIds;
    }

    /**
     * Removes incomplete uploads that have had no activity for the given time.
     */
    @Override
    public Uni<List<String>> cleanupStaleUploads(Duration inactivity) {
        return blocking(() -> cleanupStaleUploadsNow(inactivity));
    }

    private List<String> cleanupStaleUploadsNow(Duration inactivity) {
        if (!inactivity.isPositive()) {
            return List.of();
        }

        Instant cutoff = Instant.now().minus(inactivity);
        Predicate<UploadInfo> stale = info -> isStale(info, cutoff);
        List<String> staleIds = idsOf(stale);

        List<String> cleanedIds = new ArrayList<>();
        for (String id : staleIds) {
            if (discardIfUnlocked(id, stale)) {
                cleanedIds.add(id);
            } else {
                LOG.debugf("Upload %s is stale but is in use, the next cleanup removes it", id);
            }
        }

        LOG.debugf("Removed stale uploads: %s", cleanedIds);
        return cleanedIds;
    }

    private boolean isStale(UploadInfo info, Instant cutoff) {
        // Only incomplete uploads
        if (info.getOffset() >= info.getEntityLength() && info.getEntityLength() >= 0 && !info.isFinalConcat()) {
            return false;
        }
        // A pending final has no activity of its own: it waits for as long as its partials exist.
        if (info.isFinalConcat() && info.getPartialIds() != null
                && info.getPartialIds().stream().allMatch(uploads::containsKey)) {
            return false;
        }
        return info.getLastActivity() != null && info.getLastActivity().isBefore(cutoff);
    }

    private List<String> idsOf(Predicate<UploadInfo> condition) {
        return uploads.entrySet().stream().filter(e -> condition.test(e.getValue())).map(Map.Entry::getKey).toList();
    }

    /**
     * Scans the upload directory for data files with no matching in-memory entry
     * and no .meta sidecar file. These are orphans from crashes or incomplete cleanup.
     */
    @Override
    public Uni<Integer> cleanupOrphanFiles() {
        return blocking(this::cleanupOrphanFilesNow);
    }

    private int cleanupOrphanFilesNow() {
        int cleaned = 0;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(uploadBaseDir)) {
            for (Path file : stream) {
                String name = file.getFileName().toString();
                // Skip metadata files
                if (name.endsWith(META_SUFFIX) || name.endsWith(META_TMP_SUFFIX)) {
                    continue;
                }
                // Only consider UUID-named files
                if (!io.quarkiverse.http.tus.runtime.TusUtils.isValidUuid(name)) {
                    continue;
                }
                // If there's no in-memory entry and no .meta file, it's an orphan
                if (!uploads.containsKey(name) && !Files.exists(uploadBaseDir.resolve(name + META_SUFFIX))) {
                    LOG.debugf("Removing the file %s, which belongs to no upload", name);
                    Files.deleteIfExists(file);
                    cleaned++;
                }
            }
        } catch (IOException e) {
            LOG.warnf(e, "Failed to scan for orphan files in %s", uploadBaseDir);
        }
        return cleaned;
    }
}
