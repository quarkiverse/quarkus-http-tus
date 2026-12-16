package io.quarkiverse.http.tus.runtime;

import java.util.List;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.event.TusChunkReceivedEvent;
import io.quarkiverse.http.tus.event.TusConcatenationCompletedEvent;
import io.quarkiverse.http.tus.event.TusUploadCompletedEvent;
import io.quarkiverse.http.tus.event.TusUploadCreatedEvent;
import io.quarkiverse.http.tus.event.TusUploadTerminatedEvent;
import io.quarkiverse.http.tus.runtime.model.UploadProgress;
import io.quarkiverse.http.tus.runtime.sse.TusSseStreams;
import io.quarkiverse.http.tus.spi.UploadInfo;

/**
 * Everything the extension tells the outside world about an upload: the CDI lifecycle events,
 * the progress bookkeeping behind them, and the SSE stream. Nothing else fires an
 * {@code Event<...>}, so what an application observes is decided in one place rather than in
 * whichever code path happened to reach the milestone.
 * <p>
 * Observers are application code, so callers arrange to be off the event loop before calling in.
 * They run after the fact: by then the bytes are stored or gone, so an observer that throws is
 * logged and changes neither the response nor what is announced next.
 */
@ApplicationScoped
public class UploadEvents {

    private static final Logger LOG = Logger.getLogger(UploadEvents.class);

    @Inject
    UploadProgressService uploadProgressService;

    @Inject
    Instance<TusSseStreams> sseServiceInstance;

    @Inject
    Event<TusUploadCreatedEvent> uploadCreatedEvent;

    @Inject
    Event<TusChunkReceivedEvent> chunkReceivedEvent;

    @Inject
    Event<TusUploadTerminatedEvent> uploadTerminatedEvent;

    @Inject
    Event<TusUploadCompletedEvent> uploadCompletedEvent;

    @Inject
    Event<TusConcatenationCompletedEvent> concatenationCompletedEvent;

    private static <T> void fire(Event<T> event, String uploadId, T payload) {
        try {
            event.fire(payload);
        } catch (Exception e) {
            LOG.errorf(e, "An observer of %s failed for upload %s", payload.getClass().getSimpleName(), uploadId);
        }
    }

    /** An upload record now exists. A deferred length has nothing to track progress against yet. */
    public void uploadCreated(String uploadId, long size, boolean deferredLength, boolean partial, String metadata,
            String uploaderId) {
        if (!deferredLength) {
            uploadProgressService.startUpload(uploadId, size);
        }
        fire(uploadCreatedEvent, uploadId,
                new TusUploadCreatedEvent(uploadId, size, deferredLength, partial, metadata, uploaderId));
    }

    /**
     * A deferred length became known, so progress has something to measure against. The
     * {@code offset} bytes that arrived while the length was deferred count as uploaded.
     */
    public void lengthKnown(String uploadId, long length, long offset) {
        uploadProgressService.startUpload(uploadId, length);
        uploadProgressService.updateProgress(uploadId, offset);
    }

    /**
     * A chunk landed — including the empty one some clients send to poll, which advances nothing
     * but should still say where the upload stands.
     */
    public void chunkReceived(String uploadId, long chunkSize, long newOffset, long entityLength) {
        if (chunkSize > 0) {
            uploadProgressService.updateProgress(uploadId, chunkSize);
        }
        fire(chunkReceivedEvent, uploadId, new TusChunkReceivedEvent(uploadId, chunkSize, newOffset, entityLength));
        sendProgress(uploadId, newOffset, entityLength);
    }

    /**
     * The last byte is in. The progress stream has already been told 100% by the chunk event
     * and has nothing more to say, so it is closed here; the events stream is the bridge's,
     * which closes it on the completion event unless a consumer holds it open.
     */
    public void uploadCompleted(String uploadId, UploadInfo info) {
        uploadProgressService.finishUpload(uploadId);
        fire(uploadCompletedEvent, uploadId, new TusUploadCompletedEvent(
                uploadId, info.getEntityLength(), info.isPartial(), info.getMetadata(), info.getUploaderId()));
        if (sseServiceInstance.isResolvable()) {
            sseServiceInstance.get().unregister(uploadId);
        }
    }

    public void uploadTerminated(String uploadId) {
        if (sseServiceInstance.isResolvable()) {
            sseServiceInstance.get().unregister(uploadId);
        }
        fire(uploadTerminatedEvent, uploadId, new TusUploadTerminatedEvent(uploadId));
    }

    /** A final upload has no chunks of its own: its progress stream goes to 100% at once, and ends. */
    public void concatenationCompleted(String finalId, List<String> partialIds, UploadInfo info) {
        uploadProgressService.finishUpload(finalId);
        sendProgress(finalId, info.getEntityLength(), info.getEntityLength());
        if (sseServiceInstance.isResolvable()) {
            sseServiceInstance.get().unregister(finalId);
        }
        fire(concatenationCompletedEvent, finalId, new TusConcatenationCompletedEvent(
                finalId, List.copyOf(partialIds), info.getEntityLength(),
                info.getMetadata(), info.getUploaderId()));
    }

    /**
     * An upload is gone — deleted, expired, merged away or abandoned. Nothing will ever be
     * sent about it again, so both of its streams close with it; a stream held open past a
     * completion that already happened is left to its consumer's {@code finish} or the backstop.
     */
    public void uploadDiscarded(String uploadId) {
        uploadProgressService.finishUpload(uploadId);
        if (sseServiceInstance.isResolvable()) {
            TusSseStreams sse = sseServiceInstance.get();
            sse.unregister(uploadId);
            sse.onUploadDiscarded(uploadId);
        }
    }

    /**
     * Tells the progress stream where the upload stands. Progress entries live in memory, so
     * after a restart the store knows the upload but the progress service does not — the event
     * is then built from the offset itself, or a watcher would stall on the previous chunk and
     * never see 100%.
     */
    private void sendProgress(String uploadId, long offset, long entityLength) {
        if (!sseServiceInstance.isResolvable()) {
            return;
        }
        UploadProgress progress = uploadProgressService.getProgress(uploadId);
        if (progress == null && entityLength >= 0) {
            progress = new UploadProgress(entityLength);
            progress.uploadedBytes = offset;
        }
        if (progress != null) {
            sseServiceInstance.get().sendProgress(uploadId, progress);
        }
    }
}
