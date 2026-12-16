package io.quarkiverse.http.tus.event;

/**
 * The server has stored a chunk. A PATCH without bytes fires this event too, with a {@code chunkSize} of 0.
 *
 * @param uploadId the ID of the upload
 * @param chunkSize the number of bytes in the chunk
 * @param newOffset the number of bytes that the server has now
 * @param totalSize the length of the upload in bytes, or -1 if the client has not declared it yet
 */
public record TusChunkReceivedEvent(
        String uploadId,
        long chunkSize,
        long newOffset,
        long totalSize) {
}
