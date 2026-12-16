package io.quarkiverse.httptus.event;

public record TusChunkReceivedEvent(
        String uploadId,
        long chunkSize,
        long newOffset,
        long totalSize) {
}
