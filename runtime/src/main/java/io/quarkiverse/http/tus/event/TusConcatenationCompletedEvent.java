package io.quarkiverse.http.tus.event;

import java.util.List;

/**
 * The server has joined partial uploads into a final upload.
 *
 * @param finalUploadId the ID of the final upload
 * @param partialUploadIds the IDs of the uploads that were joined, in the order of their bytes; the server has removed them
 * @param totalSize the length of the upload in bytes
 * @param metadata the value of the {@code Upload-Metadata} header, or null; decode it with
 *        {@link io.quarkiverse.http.tus.TusMetadata#parse}
 * @param uploaderId the name of the user who created the upload, or null
 */
public record TusConcatenationCompletedEvent(
        String finalUploadId,
        List<String> partialUploadIds,
        long totalSize,
        String metadata,
        String uploaderId) {
}
