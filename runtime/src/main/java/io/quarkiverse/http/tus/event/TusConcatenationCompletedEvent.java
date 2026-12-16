package io.quarkiverse.http.tus.event;

import java.util.List;

public record TusConcatenationCompletedEvent(
        String finalUploadId,
        List<String> partialUploadIds,
        long totalSize,
        String metadata,
        String uploaderId) {
}
