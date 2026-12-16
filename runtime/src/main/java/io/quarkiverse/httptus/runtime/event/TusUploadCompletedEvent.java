package io.quarkiverse.httptus.runtime.event;

public record TusUploadCompletedEvent(
        String uploadId,
        long totalSize,
        String metadata,
        String uploaderId) {
}
