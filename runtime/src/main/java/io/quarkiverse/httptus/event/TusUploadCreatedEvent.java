package io.quarkiverse.httptus.event;

public record TusUploadCreatedEvent(
        String uploadId,
        long totalSize,
        boolean deferredLength,
        boolean partial,
        String metadata,
        String uploaderId) {
}
