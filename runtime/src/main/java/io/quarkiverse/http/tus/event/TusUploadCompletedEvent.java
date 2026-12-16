package io.quarkiverse.http.tus.event;

public record TusUploadCompletedEvent(
        String uploadId,
        long totalSize,
        boolean partial,
        String metadata,
        String uploaderId) {
}
