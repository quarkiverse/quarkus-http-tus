package io.quarkiverse.httptus.event;

public record TusConcatenationCompletedEvent(
        String finalUploadId,
        String[] partialUploadIds,
        long totalSize,
        String metadata,
        String uploaderId) {
}
