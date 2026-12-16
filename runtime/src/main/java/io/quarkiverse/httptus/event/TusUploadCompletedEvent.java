package io.quarkiverse.httptus.event;

public record TusUploadCompletedEvent(
        String uploadId,
        long totalSize,
        String metadata,
        String uploaderId) {
}
