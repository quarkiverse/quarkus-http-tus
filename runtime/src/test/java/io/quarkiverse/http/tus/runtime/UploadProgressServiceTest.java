package io.quarkiverse.http.tus.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.runtime.model.UploadProgress;

class UploadProgressServiceTest {

    private final UploadProgressService service = new UploadProgressService();

    @Test
    void addsUpTheChunks() {
        service.startUpload("u1", 10);
        service.updateProgress("u1", 3);
        service.updateProgress("u1", 2);
        service.updateProgress("unknown", 2);

        assertEquals(50, service.getProgress("u1").getPercentage());
        assertNull(service.getProgress("unknown"));

        service.finishUpload("u1");
        assertNull(service.getProgress("u1"));
    }

    @Test
    void forgetsOnlyTheUploadsWithoutActivity() {
        service.startUpload("u1", 10);

        service.cleanupExpiredEntries();
        assertNotNull(service.getProgress("u1"));

        service.removeEntriesUpdatedBefore(System.currentTimeMillis() + 1_000);
        assertNull(service.getProgress("u1"));
    }

    @Test
    void thePercentageStaysBetween0And100() {
        assertEquals(0, percentage(0, 5));
        assertEquals(0, percentage(-1, 5));
        assertEquals(0, percentage(10, -5));
        assertEquals(33, percentage(3, 1));
        assertEquals(100, percentage(10, 15));
    }

    private static int percentage(long total, long uploaded) {
        UploadProgress progress = new UploadProgress(total);
        progress.uploadedBytes = uploaded;
        return progress.getPercentage();
    }
}
