package io.quarkiverse.http.tus.event;

/**
 * A client has deleted an upload.
 *
 * @param uploadId the ID of the upload
 */
public record TusUploadTerminatedEvent(
        String uploadId) {
}
