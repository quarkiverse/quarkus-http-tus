package io.quarkiverse.http.tus.event;

public record TusUploadTerminatedEvent(
        String uploadId) {
}
