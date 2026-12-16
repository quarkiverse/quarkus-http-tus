package io.quarkiverse.http.tus.event;

public record TusChunkReceivedEvent(
        String uploadId,
        long chunkSize,
        long newOffset,
        long totalSize) {
}
