package io.quarkiverse.http.tus.runtime;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadLockLostException;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;

/**
 * Turns a pending final upload into a real one by joining its partials, once they are all
 * complete. The framework may reach this from two directions — the POST that creates the final
 * upload, and a later HEAD on it — so the readiness check, the locking and the join live here
 * rather than in either caller.
 */
@ApplicationScoped
public class UploadConcatenator {

    private static final Logger LOG = Logger.getLogger(UploadConcatenator.class);

    @Inject
    UploadStore uploadStore;

    @Inject
    UploadEvents events;

    /**
     * Joins the partials into {@code finalId} if every one of them is complete, under the final
     * upload's lock and every partial's lock. Resolves to {@code true} if the concatenation
     * happened, {@code false} if it is not ready or another request is doing it; fails only if
     * the store's join failed.
     */
    public Uni<Boolean> finalizeIfReady(String finalId, UploadInfo finalInfo) {
        List<String> partialIds = finalInfo.getPartialIds();
        if (!finalInfo.isFinalConcat() || partialIds == null || partialIds.isEmpty()) {
            return Uni.createFrom().item(false);
        }
        return uploadStore.acquireLock(finalId).chain(acquired -> {
            if (acquired.isEmpty()) {
                return Uni.createFrom().item(false);
            }
            UploadLock finalLock = acquired.get();
            List<UploadLock> locked = new ArrayList<>();
            return lockCompletePartials(partialIds, locked)
                    // Re-read under the lock: a concurrent HEAD may already have finalized it.
                    .chain(ready -> ready ? uploadStore.findUploadInfo(finalId)
                            : Uni.createFrom().item(Optional.<UploadInfo> empty()))
                    .chain(currentOpt -> {
                        if (currentOpt.isEmpty() || !currentOpt.get().isFinalConcat()) {
                            return Uni.createFrom().item(false);
                        }
                        UploadInfo info = currentOpt.get();
                        return uploadStore.concatenate(finalLock, locked)
                                // The partials are discarded under the locks this request still
                                // holds, so a second final over the same partials cannot slip in
                                // between and find them half gone.
                                .chain(() -> discardAll(locked))
                                .emitOn(Infrastructure.getDefaultWorkerPool())
                                .invoke(() -> events.concatenationCompleted(finalId, partialIds, info))
                                .replaceWith(true);
                    })
                    // Another request holds one of the uploads now; this one changed nothing.
                    .onFailure(UploadLockLostException.class).recoverWithItem(false)
                    .eventually(() -> releaseAll(locked).chain(() -> uploadStore.releaseLock(finalLock)));
        });
    }

    /**
     * Takes each partial's lock in turn, recording what was taken in {@code locked} so the caller
     * can release it, and stops at the first partial that is locked elsewhere, missing or
     * incomplete. Resolves to whether every partial is locked and complete.
     */
    private Uni<Boolean> lockCompletePartials(List<String> partialIds, List<UploadLock> locked) {
        return Multi.createFrom().iterable(partialIds)
                .onItem().transformToUniAndConcatenate(partialId -> lockIfComplete(partialId, locked))
                .select().first(Boolean::booleanValue)
                .collect().with(Collectors.counting())
                .map(ready -> ready == partialIds.size());
    }

    private Uni<Boolean> lockIfComplete(String partialId, List<UploadLock> locked) {
        return uploadStore.acquireLock(partialId).chain(lock -> {
            if (lock.isEmpty()) {
                return Uni.createFrom().item(false);
            }
            locked.add(lock.get());
            return uploadStore.findUploadInfo(partialId).map(partial -> partial.isPresent()
                    && partial.get().getOffset() == partial.get().getEntityLength());
        });
    }

    /**
     * Discards every upload in turn, clearing its progress entry. The merge has succeeded by now,
     * so a partial that cannot be removed is left to the cleanup jobs.
     */
    private Uni<Void> discardAll(List<UploadLock> locks) {
        return Multi.createFrom().iterable(locks)
                .onItem().transformToUniAndConcatenate(lock -> uploadStore.discardUpload(lock)
                        .onFailure().recoverWithItem(e -> {
                            LOG.warnf(e, "Failed to remove partial upload %s after its concatenation", lock.uploadId());
                            return false;
                        })
                        .invoke(() -> events.uploadDiscarded(lock.uploadId())))
                .collect().last()
                .replaceWithVoid();
    }

    private Uni<Void> releaseAll(List<UploadLock> locks) {
        return Multi.createFrom().iterable(List.copyOf(locks))
                .onItem().transformToUniAndConcatenate(uploadStore::releaseLock)
                .collect().last()
                .replaceWithVoid();
    }
}
