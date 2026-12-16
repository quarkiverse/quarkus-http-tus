package io.quarkiverse.http.tus.sse;

/**
 * Lets the application add its own events to the {@code /tus/events} stream of an upload. Inject it as a
 * CDI bean; it is present when {@code quarkus.http-tus.sse-enabled} is {@code true}.
 */
public interface TusSseService {

    /**
     * Asks for the upload's events stream to stay open past completion. Call any time before
     * the upload completes; without it, completion closes the stream as always.
     */
    void holdOpen(String uploadId);

    /**
     * Sends an event on the upload's events stream. Does nothing when no client is listening.
     *
     * @param uploadId the upload whose stream to write to
     * @param eventName the SSE event name, e.g. {@code progress} or {@code complete}
     * @param json the payload; {@code null} sends an empty object
     */
    void sendUploadEvent(String uploadId, String eventName, String json);

    /**
     * Ends a held-open stream: the consumer's pipeline is done, nothing more will be sent.
     * Idempotent, and harmless on an upload that was never held open.
     */
    void finish(String uploadId);
}
