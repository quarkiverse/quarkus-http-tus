package io.quarkiverse.http.tus.runtime;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.runtime.ratelimit.TusRateLimitService;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Uni;

class UploadExpirationSchedulerTest {

    private final UploadExpirationScheduler scheduler = new UploadExpirationScheduler();

    @BeforeEach
    void setUp() {
        scheduler.uploadStore = mock(UploadStore.class);
        scheduler.uploadProgressService = mock(UploadProgressService.class);
        scheduler.events = mock(UploadEvents.class);
        scheduler.rateLimitService = mock(TusRateLimitService.class);
        scheduler.tusRuntimeConfig = TestConfig.with("stale-upload-timeout", "2H");
    }

    /** Whoever follows an upload must learn that it is gone. */
    @Test
    void reportsEachExpiredUpload() {
        when(scheduler.uploadStore.cleanupExpiredUploads()).thenReturn(Uni.createFrom().item(List.of("a", "b")));
        scheduler.cleanupExpiredUploads();
        verify(scheduler.events).uploadDiscarded("a");
        verify(scheduler.events).uploadDiscarded("b");
    }

    @Test
    void reportsNothingIfNothingExpired() {
        when(scheduler.uploadStore.cleanupExpiredUploads()).thenReturn(Uni.createFrom().item(List.of()));
        scheduler.cleanupExpiredUploads();
        verifyNoInteractions(scheduler.events);
    }

    @Test
    void reportsEachStaleUpload() {
        when(scheduler.uploadStore.cleanupStaleUploads(Duration.ofHours(2)))
                .thenReturn(Uni.createFrom().item(List.of("a")));
        scheduler.cleanupStaleUploads();
        verify(scheduler.events).uploadDiscarded("a");
    }

    @Test
    void keepsStaleUploadsIfTheTimeoutIsZero() {
        scheduler.tusRuntimeConfig = TestConfig.with("stale-upload-timeout", "0S");
        scheduler.cleanupStaleUploads();
        verify(scheduler.uploadStore, never()).cleanupStaleUploads(any());
    }

    @Test
    void cleansUpEverythingElse() {
        when(scheduler.uploadStore.cleanupStaleLocks()).thenReturn(Uni.createFrom().voidItem());
        when(scheduler.uploadStore.cleanupOrphanFiles()).thenReturn(Uni.createFrom().item(2));

        scheduler.cleanupStaleLocks();
        scheduler.cleanupOrphanFiles();
        scheduler.cleanupStaleProgress();
        scheduler.cleanupIdleRateLimitBuckets();

        verify(scheduler.uploadStore).cleanupStaleLocks();
        verify(scheduler.uploadStore).cleanupOrphanFiles();
        verify(scheduler.uploadProgressService).cleanupExpiredEntries();
        verify(scheduler.rateLimitService).cleanupIdleBuckets();
    }
}
