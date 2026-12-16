package io.quarkiverse.httptus.runtime.event;

public record TusUploadCreatedEvent(
        String uploadId,
        long totalSize,
        boolean deferredLength,
        boolean partial,
        String metadata) {
}
