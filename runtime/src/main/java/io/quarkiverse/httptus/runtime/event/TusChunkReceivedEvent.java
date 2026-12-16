package io.quarkiverse.httptus.runtime.event;

public record TusChunkReceivedEvent(
        String uploadId,
        long chunkSize,
        long newOffset,
        long totalSize) {
}
