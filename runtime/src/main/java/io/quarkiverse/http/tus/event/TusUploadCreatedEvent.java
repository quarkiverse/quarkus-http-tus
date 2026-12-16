package io.quarkiverse.http.tus.event;

/**
 * A client has created an upload.
 *
 * @param uploadId the ID of the upload
 * @param totalSize the length of the upload in bytes, or -1 if the client has not declared it yet
 * @param deferredLength whether the client declares the length later
 * @param partial whether this is one part of a parallel upload
 * @param metadata the value of the {@code Upload-Metadata} header, or null; decode it with
 *        {@link io.quarkiverse.http.tus.TusMetadata#parse}
 * @param uploaderId the name of the user who created the upload, or null
 */
public record TusUploadCreatedEvent(
        String uploadId,
        long totalSize,
        boolean deferredLength,
        boolean partial,
        String metadata,
        String uploaderId) {
}
