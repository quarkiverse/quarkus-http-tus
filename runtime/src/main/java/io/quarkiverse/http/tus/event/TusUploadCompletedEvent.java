package io.quarkiverse.http.tus.event;

/**
 * The server has all bytes of an upload. For the final upload of a concatenation, {@link TusConcatenationCompletedEvent}
 * is fired instead.
 *
 * @param uploadId the ID of the upload
 * @param totalSize the length of the upload in bytes
 * @param partial whether this is one part of a parallel upload
 * @param metadata the value of the {@code Upload-Metadata} header, or null; decode it with
 *        {@link io.quarkiverse.http.tus.TusMetadata#parse}
 * @param uploaderId the name of the user who created the upload, or null
 */
public record TusUploadCompletedEvent(
        String uploadId,
        long totalSize,
        boolean partial,
        String metadata,
        String uploaderId) {
}
