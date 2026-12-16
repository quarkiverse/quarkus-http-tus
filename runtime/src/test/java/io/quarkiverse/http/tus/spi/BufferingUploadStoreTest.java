package io.quarkiverse.http.tus.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

class BufferingUploadStoreTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final UploadLock lock = UploadLock.create("u1");
    private BufferingUploadStore store;

    @BeforeEach
    void setUp() {
        store = mock(BufferingUploadStore.class,
                withSettings().useConstructor().defaultAnswer(Mockito.CALLS_REAL_METHODS));
        recordAtOffset(3);
        doReturn(Uni.createFrom().voidItem()).when(store).updateUploadInfo(any(), any());
        Mockito.doNothing().when(store).appendBytes(any(), anyLong(), any());
    }

    private void recordAtOffset(long offset) {
        UploadInfo info = new UploadInfo();
        info.setEntityLength(10);
        info.setOffset(offset);
        doReturn(Uni.createFrom().item(Optional.of(info))).when(store).findUploadInfo("u1");
    }

    private long stage(long offset) {
        return store.stageChunk(lock, offset, Multi.createFrom().items(Buffer.buffer("ab"), Buffer.buffer("c")), 3)
                .await().atMost(TIMEOUT);
    }

    private void commit(long offset, long staged) {
        store.commitChunk(lock, offset, staged).await().atMost(TIMEOUT);
    }

    @Test
    void aCommitAppendsTheWholeChunkAndMovesTheOffset() {
        assertEquals(3, stage(3));
        verify(store, never()).appendBytes(any(), anyLong(), any());

        commit(3, 3);

        verify(store).appendBytes(eq(lock), eq(3L), eq("abc".getBytes()));
        ArgumentCaptor<UploadInfo> saved = ArgumentCaptor.forClass(UploadInfo.class);
        verify(store).updateUploadInfo(eq(lock), saved.capture());
        assertEquals(6, saved.getValue().getOffset());
    }

    @Test
    void anAbortedChunkCannotBeCommitted() {
        stage(3);
        store.abortChunk(lock, 3).await().atMost(TIMEOUT);

        assertThrows(IllegalStateException.class, () -> commit(3, 3));
        verify(store, never()).appendBytes(any(), anyLong(), any());
    }

    @Test
    void aChunkWithoutBytesNeedsNoStage() {
        commit(3, 0);
        verify(store).appendBytes(eq(lock), eq(3L), eq(new byte[0]));
    }

    @Test
    void refusesAnotherOffsetThanTheOneOfTheUpload() {
        assertEquals(3, assertThrows(OffsetMismatchException.class, () -> stage(0)).getExpectedOffset());
    }

    @Test
    void failsIfTheUploadIsGone() {
        stage(3);
        doReturn(Uni.createFrom().item(Optional.empty())).when(store).findUploadInfo("u1");

        assertThrows(UploadNotFoundException.class, () -> commit(3, 3));
        assertThrows(UploadNotFoundException.class, () -> stage(3));
        verify(store, never()).appendBytes(any(), anyLong(), any());
    }

    @Test
    void theCleanupMethodsThatAreNotImplementedDoNothing() {
        store.cleanupStaleLocks().await().atMost(TIMEOUT);
        assertEquals(List.of(), store.cleanupStaleUploads(Duration.ofHours(1)).await().atMost(TIMEOUT));
        assertEquals(0, store.cleanupOrphanFiles().await().atMost(TIMEOUT));
    }
}
