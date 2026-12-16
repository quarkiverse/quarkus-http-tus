package io.quarkiverse.http.tus.tck;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.spi.OffsetMismatchException;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadNotFoundException;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.vertx.core.buffer.Buffer;

/**
 * The {@link UploadStore} contract as executable assertions.
 * <p>
 * Extend this class in your own test module, return your store from {@link #store()}, and every
 * rule the extension relies on is checked against it: staged writes that do not move the offset
 * until committed, aborts that leave no trace, stale-offset rejection, concatenation, locking,
 * expiry cleanup. A store that fails one of these will misbehave in a way the HTTP-level tests may
 * not show. What a test cannot see from outside stays the responsibility of the store: that no method
 * blocks the thread that subscribes, and that locks are shared if several nodes share the storage.
 * <p>
 * The store is exercised the way the extension exercises it: records are built here and handed
 * to {@link UploadStore#createUpload}, and the store's lock is held around each staged write.
 * Override {@link #readBytes} to let the content assertions run too — the SPI has no read API,
 * so without it only offsets are checked.
 * <p>
 * Typical use inside a Quarkus application:
 *
 * <pre>
 * {
 *     &#64;code
 *     &#64;QuarkusTest
 *     class MyStoreContractTest extends AbstractUploadStoreContractTest {
 *         &#64;Inject
 *         UploadStore store;
 *
 *         @Override
 *         protected UploadStore store() {
 *             return store;
 *         }
 *     }
 * }
 * </pre>
 */
public abstract class AbstractUploadStoreContractTest {

    /** How long one call to the store may take. Override it for a slow backend. */
    protected Duration timeout() {
        return Duration.ofSeconds(10);
    }

    /** The store under test. Called once per assertion; return the same instance each time. */
    protected abstract UploadStore store();

    /**
     * The bytes currently stored for {@code id}, if the store can produce them. Default: empty,
     * which skips the content assertions.
     */
    protected Optional<byte[]> readBytes(String id) {
        return Optional.empty();
    }

    // ---- helpers ----

    protected static UploadInfo record(long entityLength) {
        UploadInfo info = new UploadInfo();
        info.setEntityLength(entityLength);
        info.setOffset(0);
        Instant now = Instant.now();
        info.setLastActivity(now);
        info.setExpiresAt(now.plus(1, ChronoUnit.HOURS));
        return info;
    }

    protected static Multi<Buffer> bytes(String... chunks) {
        return Multi.createFrom().iterable(List.of(chunks))
                .onItem().transform(s -> Buffer.buffer(s.getBytes(StandardCharsets.UTF_8)));
    }

    protected <T> T await(Uni<T> uni) {
        return uni.await().atMost(timeout());
    }

    /**
     * Calls {@code stageChunk} and awaits it, failing the test if the store threw synchronously
     * instead of returning a failed {@code Uni}. The framework tolerates a synchronous throw, but
     * it is not the contract: a failure must be a failure of the returned {@code Uni}.
     */
    protected long stage(String id, long offset, Multi<Buffer> data, long expectedLength) {
        Uni<Long> staged;
        try {
            staged = store().stageChunk(id, offset, data, expectedLength);
        } catch (RuntimeException e) {
            throw new AssertionError("stageChunk must return a failed Uni, not throw synchronously: " + e, e);
        }
        return await(staged);
    }

    protected String create(long entityLength) {
        return createRecord(record(entityLength));
    }

    // Every SPI method is asynchronous; a contract test is not, so each is awaited through one
    // of these. Anything a test asserts on has already settled by the time it looks.

    protected Optional<UploadInfo> find(String id) {
        return await(store().findUploadInfo(id));
    }

    protected String createRecord(UploadInfo info) {
        return await(store().createUpload(info));
    }

    protected void update(String id, UploadInfo info) {
        await(store().updateUploadInfo(id, info));
    }

    protected boolean discard(String id) {
        return await(store().discardUpload(id));
    }

    protected boolean lock(String id) {
        return await(store().acquireLock(id));
    }

    protected void unlock(String id) {
        await(store().releaseLock(id));
    }

    protected List<String> cleanupExpired() {
        return await(store().cleanupExpiredUploads());
    }

    protected UploadInfo info(String id) {
        return find(id).orElseThrow(() -> new AssertionError("upload " + id + " vanished"));
    }

    /** Stage + commit under the lock, as the extension does. Returns the new offset. */
    protected long write(String id, long offset, String content) {
        assertTrue(lock(id), "lock must be free");
        try {
            long staged = stage(id, offset, bytes(content), content.length());
            await(store().commitChunk(id, offset, staged));
            return offset + staged;
        } finally {
            unlock(id);
        }
    }

    protected void assertContent(String id, String expected) {
        readBytes(id).ifPresent(
                actual -> assertEquals(expected, new String(actual, StandardCharsets.UTF_8), "stored bytes for " + id));
    }

    // ---- records ----

    @Test
    public void createUploadReturnsIdAndPersistsRecord() {
        UploadInfo record = record(42);
        record.setMetadata("filename dGVzdA==");
        record.setPartial(true);
        record.setUploaderId("alice");
        String id = createRecord(record);

        assertNotNull(id);
        assertFalse(id.isBlank());
        assertTrue(id.matches("[A-Za-z0-9_-][A-Za-z0-9._~-]{0,254}"),
                "an id must be usable as one segment of a URL as it is, but was: " + id);
        UploadInfo found = info(id);
        assertEquals(42, found.getEntityLength());
        assertEquals(0, found.getOffset());
        assertEquals("filename dGVzdA==", found.getMetadata());
        assertTrue(found.isPartial());
        assertEquals("alice", found.getUploaderId());
        assertNotNull(found.getExpiresAt());
    }

    @Test
    public void findUploadInfoIsEmptyForUnknownId() {
        assertTrue(find(UUID.randomUUID().toString()).isEmpty());
        // A client can put anything in the URL, whatever the store's own ids look like.
        assertTrue(find("not-an-id-of-this-store").isEmpty());
    }

    @Test
    public void updateUploadInfoPersistsProtocolChanges() {
        UploadInfo record = record(-1);
        record.setDeferredLength(true);
        String id = createRecord(record);

        UploadInfo current = info(id);
        current.setUploaderId("bob");
        current.setEntityLength(500);
        current.setDeferredLength(false);
        update(id, current);

        UploadInfo reread = info(id);
        assertEquals("bob", reread.getUploaderId());
        assertEquals(500, reread.getEntityLength());
        assertFalse(reread.isDeferredLength());
    }

    @Test
    public void updateUploadInfoOnUnknownIdIsANoOp() {
        String id = UUID.randomUUID().toString();
        update(id, record(10));
        assertTrue(find(id).isEmpty(), "updateUploadInfo must not create records");
    }

    // ---- staged writes ----

    @Test
    public void stageDoesNotAdvanceOffsetUntilCommit() {
        String id = create(10);
        assertTrue(lock(id));
        try {
            long staged = await(store().stageChunk(id, 0, bytes("hello"), 5));
            assertEquals(5, staged);
            assertEquals(0, info(id).getOffset(), "offset must not move on stage");

            await(store().commitChunk(id, 0, staged));
            assertEquals(5, info(id).getOffset(), "commit advances by the staged count");
            assertNotNull(info(id).getLastActivity());
        } finally {
            unlock(id);
        }
        assertContent(id, "hello");
    }

    @Test
    public void commitAdvancesByExactlyTheStagedCountAcrossChunks() {
        String id = create(11);
        assertEquals(5, write(id, 0, "hello"));
        assertEquals(6, write(id, 5, " "));
        assertEquals(11, write(id, 6, "world"));
        assertEquals(11, info(id).getOffset());
        assertContent(id, "hello world");
    }

    @Test
    public void multiBufferStageSumsTheBuffers() {
        String id = create(9);
        assertTrue(lock(id));
        try {
            long staged = await(store().stageChunk(id, 0, bytes("abc", "def", "ghi"), 9));
            assertEquals(9, staged);
            await(store().commitChunk(id, 0, staged));
        } finally {
            unlock(id);
        }
        assertEquals(9, info(id).getOffset());
        assertContent(id, "abcdefghi");
    }

    @Test
    public void abortAfterStageLeavesOffsetAndBytesUntouched() {
        String id = create(10);
        write(id, 0, "ab");

        assertTrue(lock(id));
        try {
            long staged = await(store().stageChunk(id, 2, bytes("XXXX"), 4));
            assertEquals(4, staged);
            await(store().abortChunk(id, 2));
            assertEquals(2, info(id).getOffset(), "abort must leave the offset where it was");
        } finally {
            unlock(id);
        }
        assertContent(id, "ab");

        // The same offset must be writable again, and nothing from the aborted stage may leak.
        write(id, 2, "cd");
        assertEquals(4, info(id).getOffset());
        assertContent(id, "abcd");
    }

    @Test
    public void abortWithoutStageIsANoOp() {
        String id = create(10);
        write(id, 0, "abc");
        assertTrue(lock(id));
        try {
            await(store().abortChunk(id, 3));
            await(store().abortChunk(id, 3));
        } finally {
            unlock(id);
        }
        assertEquals(3, info(id).getOffset());
        assertContent(id, "abc");
    }

    @Test
    public void stageAtStaleOffsetIsRejected() {
        String id = create(10);
        write(id, 0, "abc");

        assertTrue(lock(id));
        try {
            OffsetMismatchException e = assertThrows(OffsetMismatchException.class,
                    () -> stage(id, 0, bytes("ZZ"), 2));
            assertEquals(3, e.getExpectedOffset(), "the exception must carry the real offset");
            assertEquals(3, info(id).getOffset());
            assertContent(id, "abc");

            assertThrows(OffsetMismatchException.class,
                    () -> stage(id, 7, bytes("ZZ"), 2), "an offset past the end is stale too");
        } finally {
            unlock(id);
        }
    }

    /**
     * The body stream can fail part-way — the client hung up, or the framework cut it off at a
     * limit. The store must surface that failure as-is (the framework decides the response from
     * its type) and, once aborted, leave the upload exactly as it was.
     */
    @Test
    public void failedStreamLeavesNothingVisibleAfterAbort() {
        String id = create(10);
        write(id, 0, "abc");
        IllegalStateException boom = new IllegalStateException("stream cut");
        Multi<Buffer> failing = Multi.createBy().concatenating().streams(bytes("de"), Multi.createFrom().failure(boom));

        assertTrue(lock(id));
        try {
            Throwable seen = assertThrows(Throwable.class, () -> stage(id, 3, failing, -1));
            assertSame(boom, seen, "the stream's failure must be propagated unwrapped");
            await(store().abortChunk(id, 3));
        } finally {
            unlock(id);
        }
        assertEquals(3, info(id).getOffset());
        assertContent(id, "abc");
        assertEquals(6, write(id, 3, "fgh"), "the upload must still accept the next chunk");
    }

    @Test
    public void stageOnUnknownUploadFails() {
        assertThrows(UploadNotFoundException.class,
                () -> stage(UUID.randomUUID().toString(), 0, bytes("x"), 1));
    }

    @Test
    public void zeroLengthStageIsAbortedAndLeavesOffsetAlone() {
        String id = create(10);
        write(id, 0, "abc");
        assertTrue(lock(id));
        try {
            long staged = await(store().stageChunk(id, 3, Multi.createFrom().empty(), 0));
            assertEquals(0, staged);
            await(store().abortChunk(id, 3));
        } finally {
            unlock(id);
        }
        assertEquals(3, info(id).getOffset());
        assertContent(id, "abc");
    }

    @Test
    public void unknownExpectedLengthIsAccepted() {
        String id = create(10);
        assertTrue(lock(id));
        try {
            long staged = await(store().stageChunk(id, 0, bytes("hello"), -1));
            assertEquals(5, staged);
            await(store().commitChunk(id, 0, staged));
        } finally {
            unlock(id);
        }
        assertEquals(5, info(id).getOffset());
    }

    // ---- concatenation ----

    @Test
    public void concatenateFillsTheFinalUploadInOrder() {
        String a = create(5);
        write(a, 0, "hello");
        String b = create(6);
        write(b, 0, " world");

        UploadInfo finalRecord = record(11);
        finalRecord.setFinalConcat(true);
        finalRecord.setPartialIds(List.of(a, b));
        finalRecord.setUploadConcatMergedValue("final;/tus/" + a + " /tus/" + b);
        String finalId = createRecord(finalRecord);
        assertEquals(0, info(finalId).getOffset());
        assertTrue(info(finalId).isFinalConcat());

        assertTrue(lock(finalId));
        assertTrue(lock(a));
        assertTrue(lock(b));
        try {
            await(store().concatenate(finalId, List.of(a, b)));
        } finally {
            unlock(b);
            unlock(a);
            unlock(finalId);
        }

        UploadInfo done = info(finalId);
        assertEquals(11, done.getOffset(), "a concatenated upload is complete");
        assertEquals(11, done.getEntityLength());
        assertFalse(done.isFinalConcat());
        assertNull(done.getPartialIds());
        assertEquals("final;/tus/" + a + " /tus/" + b, done.getUploadConcatMergedValue(),
                "the verbatim Upload-Concat value must survive");
        assertContent(finalId, "hello world");

        assertTrue(find(a).isPresent(), "sources are the framework's to discard");
        assertTrue(find(b).isPresent());
    }

    @Test
    public void concatenateOnUnknownFinalFails() {
        String a = create(1);
        write(a, 0, "x");
        assertThrows(UploadNotFoundException.class,
                () -> await(store().concatenate(UUID.randomUUID().toString(), List.of(a))));
    }

    @Test
    public void failedConcatenationCanBeRetried() {
        String a = create(5);
        write(a, 0, "hello");
        String b = create(6);
        write(b, 0, " world");
        UploadInfo finalRecord = record(11);
        finalRecord.setFinalConcat(true);
        finalRecord.setPartialIds(List.of(a, b));
        String finalId = createRecord(finalRecord);

        assertTrue(lock(finalId));
        assertTrue(lock(a));
        assertTrue(lock(b));
        try {
            assertThrows(UploadNotFoundException.class,
                    () -> await(store().concatenate(finalId, List.of(a, UUID.randomUUID().toString()))));
            assertTrue(info(finalId).isFinalConcat(), "a failed join must leave the final upload pending");
            assertEquals(0, info(finalId).getOffset());

            await(store().concatenate(finalId, List.of(a, b)));
        } finally {
            unlock(b);
            unlock(a);
            unlock(finalId);
        }
        assertEquals(11, info(finalId).getOffset());
        assertContent(finalId, "hello world");
    }

    // ---- discard and locks ----

    @Test
    public void discardRemovesRecordAndBytes() {
        String id = create(3);
        write(id, 0, "abc");
        assertTrue(discard(id));
        assertTrue(find(id).isEmpty());
        assertTrue(readBytes(id).isEmpty() || readBytes(id).get().length == 0, "bytes must be gone");
        assertFalse(discard(id), "discarding again reports nothing removed");
        assertFalse(discard(UUID.randomUUID().toString()));
    }

    /**
     * The framework holds the upload's lock when it discards — DELETE takes it, and a finished
     * concatenation discards its partials under the locks it already holds — so the store must
     * delete under a held lock rather than refuse. Whether anyone else may be writing is the
     * framework's problem, and it has already answered it by holding the lock.
     */
    @Test
    public void discardWhileTheCallerHoldsTheLockRemovesTheUpload() {
        String id = create(3);
        write(id, 0, "abc");
        assertTrue(lock(id));
        try {
            assertTrue(discard(id), "discard under the caller's own lock must succeed");
            assertTrue(find(id).isEmpty());
            assertTrue(readBytes(id).isEmpty() || readBytes(id).get().length == 0, "bytes must be gone");
        } finally {
            unlock(id);
        }
    }

    @Test
    public void lockIsExclusiveAndReleasable() {
        String id = create(3);
        assertTrue(lock(id));
        assertFalse(lock(id), "second acquisition must fail while held");
        unlock(id);
        assertTrue(lock(id), "acquirable again after release");
        unlock(id);
        unlock(id); // releasing an unheld lock is harmless
    }

    @Test
    public void onlyOneOfSeveralConcurrentRequestsGetsTheLock() {
        String id = create(3);
        List<Boolean> acquired = await(Multi.createFrom().range(0, 16)
                .onItem().transformToUni(i -> Uni.createFrom().deferred(() -> store().acquireLock(id))
                        .runSubscriptionOn(Infrastructure.getDefaultWorkerPool()))
                .merge(16)
                .collect().asList());
        unlock(id);
        assertEquals(1, acquired.stream().filter(Boolean::booleanValue).count());
    }

    // ---- expiry ----

    @Test
    public void cleanupExpiredUploadsSkipsLockedUploads() {
        UploadInfo expired = record(3);
        expired.setExpiresAt(Instant.now().minus(1, ChronoUnit.HOURS));
        String id = createRecord(expired);

        assertTrue(lock(id));
        try {
            assertFalse(cleanupExpired().contains(id), "an upload that is being written to must survive");
            assertTrue(find(id).isPresent());
        } finally {
            unlock(id);
        }
        assertTrue(cleanupExpired().contains(id), "and be removed once it is released");
    }

    /** {@code quarkus.http-tus.expiration=0} gives uploads no expiry at all. */
    @Test
    public void cleanupExpiredUploadsKeepsUploadsWithoutExpiry() {
        UploadInfo record = record(3);
        record.setExpiresAt(null);
        String id = createRecord(record);

        assertFalse(cleanupExpired().contains(id));
        assertTrue(find(id).isPresent());
        assertNull(info(id).getExpiresAt());
    }

    @Test
    public void cleanupExpiredUploadsRemovesOnlyExpiredRecords() {
        UploadInfo expired = record(3);
        expired.setExpiresAt(Instant.now().minus(1, ChronoUnit.HOURS));
        String expiredId = createRecord(expired);
        String liveId = create(3);

        List<String> cleaned = cleanupExpired();

        assertTrue(cleaned.contains(expiredId), "expired upload must be reported as cleaned");
        assertFalse(cleaned.contains(liveId));
        assertTrue(find(expiredId).isEmpty());
        assertTrue(find(liveId).isPresent());
    }
}
