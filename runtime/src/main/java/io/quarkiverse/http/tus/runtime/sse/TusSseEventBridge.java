package io.quarkiverse.http.tus.runtime.sse;

import java.util.Locale;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

import io.quarkiverse.http.tus.event.TusChunkReceivedEvent;
import io.quarkiverse.http.tus.event.TusConcatenationCompletedEvent;
import io.quarkiverse.http.tus.event.TusUploadCompletedEvent;
import io.quarkiverse.http.tus.event.TusUploadTerminatedEvent;

/**
 * Feeds the {@code /tus/events/{uploadId}} stream from the CDI lifecycle events.
 * <p>
 * The stream previously delivered only its opening {@code connected} event: the sink map was
 * written to on subscribe and read on unsubscribe, but nothing ever sent to it, so a client saw a
 * healthy connection that never updated. The events already existed and fired; they just were not
 * connected to the stream.
 * <p>
 * {@code complete} and {@code terminated} also close the stream, which is what the documentation
 * promises ("stays open until the upload completes") and is the only path that removes a sink on a
 * normal, successful upload.
 */
@ApplicationScoped
public class TusSseEventBridge {

    /** Before the application's observers: one that throws ends the notification of those after it. */
    private static final int FIRST = 1;

    @Inject
    TusSseStreams sseService;

    void onChunk(@Observes @Priority(FIRST) TusChunkReceivedEvent event) {
        sseService.sendUploadEvent(event.uploadId(), "progress", String.format(Locale.ROOT,
                "{\"bytesUploaded\": %d, \"totalBytes\": %d, \"chunkSize\": %d}",
                event.newOffset(), event.totalSize(), event.chunkSize()));
    }

    // The resource fires the chunk event before the completion event, so by the time this runs
    // the stream has already reached 100%; a zero-length upload completes with no chunk at all.
    // Completion normally also ends the stream, but a consumer that holds it open keeps sending
    // its own events past this point and closes it with TusSseService.finish.
    void onCompleted(@Observes @Priority(FIRST) TusUploadCompletedEvent event) {
        sseService.sendComplete(event.uploadId(), event.totalSize());
        sseService.onUploadCompleted(event.uploadId());
    }

    void onConcatenated(@Observes @Priority(FIRST) TusConcatenationCompletedEvent event) {
        sseService.sendComplete(event.finalUploadId(), event.totalSize());
        sseService.onUploadCompleted(event.finalUploadId());
    }

    void onTerminated(@Observes @Priority(FIRST) TusUploadTerminatedEvent event) {
        sseService.sendUploadEvent(event.uploadId(), "terminated", "{}");
        sseService.unregisterUpload(event.uploadId());
    }
}
