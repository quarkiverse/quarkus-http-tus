package io.quarkiverse.httptus.runtime.event;

public record TusUploadTerminatedEvent(
        String uploadId) {
}
