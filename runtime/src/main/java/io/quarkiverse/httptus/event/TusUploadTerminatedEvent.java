package io.quarkiverse.httptus.event;

public record TusUploadTerminatedEvent(
        String uploadId) {
}
