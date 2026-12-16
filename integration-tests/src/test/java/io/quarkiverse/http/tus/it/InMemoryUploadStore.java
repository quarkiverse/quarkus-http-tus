package io.quarkiverse.http.tus.it;

import java.io.ByteArrayOutputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;

import io.quarkiverse.http.tus.spi.BufferingUploadStore;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadLockLostException;
import io.quarkiverse.http.tus.spi.UploadNotFoundException;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Uni;

/**
 * The simplest possible {@link UploadStore}: records and bytes in maps. It exists to prove that
 * a store needs to know nothing about the protocol — no events, no progress bookkeeping, no
 * checksums, no configuration — and to exercise {@link BufferingUploadStore}.
 */
@ApplicationScoped
@Alternative
public class InMemoryUploadStore extends BufferingUploadStore {

    private final Map<String, UploadInfo> uploads = new ConcurrentHashMap<>();
    private final Map<String, byte[]> dataStore = new ConcurrentHashMap<>();
    private final Map<String, UploadLock> locks = new ConcurrentHashMap<>();

    public boolean hasData(String id) {
        return dataStore.containsKey(id);
    }

    public byte[] getData(String id) {
        return dataStore.get(id);
    }

    // Maps answer immediately, so every method here is an already-resolved Uni — which is all
    // an in-memory store owes the asynchronous SPI.

    @Override
    public Uni<Optional<UploadInfo>> findUploadInfo(String id) {
        return Uni.createFrom().item(Optional.ofNullable(uploads.get(id)));
    }

    @Override
    public Uni<String> createUpload(UploadInfo info) {
        String id = newId();
        uploads.put(id, info);
        dataStore.put(id, new byte[0]);
        return Uni.createFrom().item(id);
    }

    protected String newId() {
        return UUID.randomUUID().toString();
    }

    @Override
    public Uni<Void> updateUploadInfo(UploadLock lock, UploadInfo info) {
        if (!uploads.containsKey(lock.uploadId())) {
            return Uni.createFrom().voidItem();
        }
        return whileHeld(lock, () -> {
            uploads.put(lock.uploadId(), info);
            return null;
        });
    }

    private <T> Uni<T> whileHeld(UploadLock lock, Supplier<T> work) {
        return Uni.createFrom().item(() -> {
            requireHeld(lock);
            return work.get();
        });
    }

    /** What a store with a lock timeout does to a request that stalls: someone else has the lock now. */
    protected UploadLock takeOver(String id) {
        UploadLock next = UploadLock.create(id);
        locks.put(id, next);
        return next;
    }

    private void requireHeld(UploadLock lock) {
        if (!lock.equals(locks.get(lock.uploadId()))) {
            throw new UploadLockLostException(lock);
        }
    }

    @Override
    protected void appendBytes(UploadLock lock, long offset, byte[] data) {
        requireHeld(lock);
        byte[] combined = Arrays.copyOf(dataStore.get(lock.uploadId()), (int) offset + data.length);
        System.arraycopy(data, 0, combined, (int) offset, data.length);
        dataStore.put(lock.uploadId(), combined);
    }

    @Override
    public Uni<Void> concatenate(UploadLock finalLock, List<UploadLock> sourceLocks) {
        UploadInfo finalInfo = uploads.get(finalLock.uploadId());
        if (finalInfo == null) {
            return Uni.createFrom().failure(new UploadNotFoundException(finalLock.uploadId()));
        }
        ByteArrayOutputStream merged = new ByteArrayOutputStream();
        for (UploadLock sourceLock : sourceLocks) {
            byte[] bytes = dataStore.get(sourceLock.uploadId());
            if (bytes == null) {
                return Uni.createFrom().failure(new UploadNotFoundException(sourceLock.uploadId()));
            }
            merged.writeBytes(bytes);
        }
        return whileHeld(finalLock, () -> {
            dataStore.put(finalLock.uploadId(), merged.toByteArray());
            finalInfo.setOffset(finalInfo.getEntityLength());
            finalInfo.setFinalConcat(false);
            finalInfo.setPartialIds(null);
            finalInfo.setLastActivity(Instant.now());
            return null;
        });
    }

    @Override
    public Uni<Boolean> discardUpload(UploadLock lock) {
        if (!uploads.containsKey(lock.uploadId())) {
            return Uni.createFrom().item(false);
        }
        return whileHeld(lock, () -> {
            dataStore.remove(lock.uploadId());
            return uploads.remove(lock.uploadId()) != null;
        });
    }

    @Override
    public Uni<Optional<UploadLock>> acquireLock(String id) {
        UploadLock lock = UploadLock.create(id);
        return Uni.createFrom().item(locks.putIfAbsent(id, lock) == null ? Optional.of(lock) : Optional.empty());
    }

    @Override
    public Uni<Void> releaseLock(UploadLock lock) {
        locks.remove(lock.uploadId(), lock);
        return Uni.createFrom().voidItem();
    }

    @Override
    public Uni<List<String>> cleanupExpiredUploads() {
        Instant now = Instant.now();
        List<String> cleaned = new ArrayList<>();
        for (Map.Entry<String, UploadInfo> entry : uploads.entrySet()) {
            Instant expiresAt = entry.getValue().getExpiresAt();
            if (expiresAt != null && now.isAfter(expiresAt)
                    && locks.putIfAbsent(entry.getKey(), UploadLock.create(entry.getKey())) == null) {
                try {
                    if (uploads.remove(entry.getKey()) != null) {
                        dataStore.remove(entry.getKey());
                        cleaned.add(entry.getKey());
                    }
                } finally {
                    locks.remove(entry.getKey());
                }
            }
        }
        return Uni.createFrom().item(cleaned);
    }
}
