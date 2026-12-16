package io.quarkiverse.httptus.event;

public record TusUploadCompletedEvent(
        String uploadId,
        long totalSize,
        boolean partial,
        String metadata,
        String uploaderId) {
}
