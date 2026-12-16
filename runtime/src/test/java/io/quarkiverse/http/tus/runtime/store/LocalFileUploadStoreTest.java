package io.quarkiverse.http.tus.runtime.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.quarkiverse.http.tus.runtime.TestConfig;
import io.quarkiverse.http.tus.spi.OffsetMismatchException;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadLockLostException;
import io.quarkiverse.http.tus.spi.UploadNotFoundException;
import io.quarkiverse.http.tus.spi.UploadStoreException;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;
import io.vertx.mutiny.core.Vertx;

/** What the contract test cannot see: the files, a restart, and a disk that fails. */
class LocalFileUploadStoreTest {

    private static Vertx vertx;

    @TempDir
    Path dir;

    private final List<LocalFileUploadStore> started = new ArrayList<>();
    private LocalFileUploadStore store;

    @BeforeAll
    static void startVertx() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stopVertx() {
        vertx.closeAndAwait();
    }

    @BeforeEach
    void setUp() {
        store = start(dir);
    }

    @AfterEach
    void tearDown() {
        started.forEach(LocalFileUploadStore::unlockDirectory);
    }

    private LocalFileUploadStore start(Path directory) {
        return start(directory, "1M");
    }

    private LocalFileUploadStore start(Path directory, String lockTimeout) {
        LocalFileUploadStore created = new LocalFileUploadStore();
        created.vertx = vertx;
        created.tusRuntimeConfig = TestConfig.with("store.local.upload-dir", directory.toString(),
                "lock-timeout", lockTimeout);
        created.init();
        started.add(created);
        return created;
    }

    /** The store after a restart of the application. */
    private LocalFileUploadStore restart() {
        store.unlockDirectory();
        store = start(dir);
        return store;
    }

    private static <T> T await(Uni<T> uni) {
        return uni.await().atMost(Duration.ofSeconds(10));
    }

    private static UploadInfo info(long length) {
        UploadInfo info = new UploadInfo();
        info.setEntityLength(length);
        info.setLastActivity(Instant.now());
        return info;
    }

    private String create(UploadInfo info, String data) {
        String id = await(store.createUpload(info));
        UploadLock lock = lock(id);
        commit(lock, 0, stage(lock, 0, data));
        await(store.releaseLock(lock));
        return id;
    }

    private UploadLock lock(String id) {
        return await(store.acquireLock(id)).orElseThrow();
    }

    private long stage(UploadLock lock, long offset, String data) {
        return await(store.stageChunk(lock, offset, Multi.createFrom().item(Buffer.buffer(data)), data.length()));
    }

    private void commit(UploadLock lock, long offset, long staged) {
        await(store.commitChunk(lock, offset, staged));
    }

    private boolean exists(String id) {
        return await(store.findUploadInfo(id)).isPresent();
    }

    private long offset(String id) {
        return await(store.findUploadInfo(id)).orElseThrow().getOffset();
    }

    private Path record(String id) {
        return dir.resolve(id + ".meta");
    }

    /** The store writes a record to this file first, so a directory in its place makes that fail. */
    private Path breakRecord(String id) throws IOException {
        return Files.createDirectory(dir.resolve(id + ".meta.tmp"));
    }

    // ---------- Restart ----------

    @Test
    void anUploadContinuesAfterARestart() {
        String id = create(info(10), "hello");
        restart();

        assertEquals(5, offset(id));
        UploadLock lock = lock(id);
        commit(lock, 5, stage(lock, 5, "world"));
        assertEquals(10, offset(id));
    }

    /** A crash leaves bytes that nobody verified, and perhaps a record that was not finished. */
    @Test
    void whatACrashLeftBehindIsRemoved() throws Exception {
        String id = create(info(10), "hello");
        Files.writeString(dir.resolve(id), "XYZ", StandardOpenOption.APPEND);
        Path unfinished = Files.writeString(dir.resolve(id + ".meta.tmp"), "{\"entityLen");
        restart();

        assertEquals(5, offset(id));
        assertEquals("hello", Files.readString(dir.resolve(id)));
        assertFalse(Files.exists(unfinished));
    }

    @Test
    void aFileThatLostBytesContinuesFromWhatIsLeft() throws Exception {
        String id = create(info(10), "hello");
        Files.writeString(dir.resolve(id), "hel");
        restart();
        assertEquals(3, offset(id));
    }

    @Test
    void anUploadThatExpiredInTheMeantimeIsRemoved() {
        UploadInfo info = info(10);
        info.setExpiresAt(Instant.now().minusSeconds(1));
        String id = create(info, "hello");
        restart();

        assertFalse(exists(id));
        assertFalse(Files.exists(dir.resolve(id)));
        assertFalse(Files.exists(record(id)));
    }

    /** One bad file must not keep the others from loading. */
    @Test
    void recordsThatCannotBeUsedAreSkipped() throws Exception {
        String good = create(info(10), "hello");
        String corrupt = create(info(10), "hello");
        Files.writeString(record(corrupt), "{not json");
        String withoutFile = create(info(10), "hello");
        Files.delete(dir.resolve(withoutFile));
        Path foreign = Files.writeString(dir.resolve("notes.meta"), "not ours");
        restart();

        assertTrue(exists(good));
        assertFalse(exists(corrupt));
        assertTrue(Files.exists(record(corrupt)), "an operator may still want to repair it");
        assertFalse(exists(withoutFile));
        assertFalse(Files.exists(record(withoutFile)));
        assertTrue(Files.exists(foreign));
    }

    @Test
    void aReloadLeavesAnUploadInUseAlone() {
        String id = create(info(10), "hello");
        UploadLock lock = lock(id);
        long staged = stage(lock, 5, "world");

        store.reloadPersistedUploads();

        commit(lock, 5, staged);
        assertEquals(10, offset(id));
    }

    @Test
    void aFinalUploadThatWaitsForItsPartsIsKeptAsItIs() {
        String partial = create(info(5), "hello");
        String pending = await(store.createUpload(pendingFinal(5, partial)));
        restart();

        UploadInfo loaded = await(store.findUploadInfo(pending)).orElseThrow();
        assertTrue(loaded.isFinalConcat());
        assertEquals(List.of(partial), loaded.getPartialIds());
    }

    // ---------- Directory ----------

    @Test
    void doesNotStartWithoutADirectoryThatItCanUse() throws Exception {
        Path file = Files.createFile(dir.resolve("file"));
        assertThrows(RuntimeException.class, () -> start(file));
        assertThrows(RuntimeException.class, () -> start(file.resolve("uploads")));
    }

    @Test
    void doesNotStartWithADirectoryThatIsReadOnly() throws Exception {
        Path readOnly = Files.createDirectory(dir.resolve("read-only"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("r-x------")));
        assumeFalse(Files.isWritable(readOnly), "root can write to it");
        var e = assertThrows(RuntimeException.class, () -> start(readOnly));
        assertTrue(e.getMessage().contains("not writable"), e.getMessage());
    }

    @Test
    void leavesThePermissionsOfAnExistingDirectoryAlone() throws Exception {
        Path open = Files.createDirectory(dir.resolve("open"));
        Files.setPosixFilePermissions(open, PosixFilePermissions.fromString("rwxr-xr-x"));
        start(open);
        assertEquals("rwxr-xr-x", PosixFilePermissions.toString(Files.getPosixFilePermissions(open)));
    }

    /** As in dev mode with continuous testing. */
    @Test
    void twoApplicationsInOneJvmCanShareTheDirectory() {
        String id = create(info(10), "hello");
        LocalFileUploadStore second = start(dir);
        assertTrue(await(second.findUploadInfo(id)).isPresent());
    }

    // ---------- Failures of the disk ----------

    @Test
    void anUploadWhoseFilesCannotBeCreatedDoesNotExist() throws Exception {
        Path gone = Files.createDirectory(dir.resolve("gone"));
        LocalFileUploadStore broken = start(gone);
        Files.delete(gone.resolve(".lock"));
        Files.delete(gone);
        assertThrows(UploadStoreException.class, () -> await(broken.createUpload(info(10))));

        broken.reloadPersistedUploads();
        assertEquals(0, await(broken.cleanupOrphanFiles()));
    }

    /** The client must not be told an offset that a restart would lose. */
    @Test
    void aChunkWhoseRecordCannotBeSavedIsNotPartOfTheUpload() throws Exception {
        String id = create(info(10), "hello");
        UploadLock lock = lock(id);
        long staged = stage(lock, 5, "world");
        Path obstacle = breakRecord(id);

        assertThrows(UploadStoreException.class, () -> commit(lock, 5, staged));
        assertEquals(5, offset(id));

        Files.delete(obstacle);
        commit(lock, 5, stage(lock, 5, "world"));
        assertEquals(10, offset(id));
    }

    @Test
    void doesNotCommitMoreThanTheFileHas() throws Exception {
        String id = create(info(10), "hello");
        UploadLock lock = lock(id);
        assertThrows(UploadStoreException.class, () -> commit(lock, 5, 5));
        Files.delete(dir.resolve(id));
        assertThrows(UploadStoreException.class, () -> commit(lock, 5, 0));
        assertEquals(5, offset(id));
    }

    @Test
    void anUploadWithoutItsFileTakesNoChunks() throws Exception {
        String id = create(info(10), "hello");
        Files.delete(dir.resolve(id));
        UploadLock lock = lock(id);
        assertThrows(RuntimeException.class, () -> stage(lock, 5, "world"));
        await(store.abortChunk(lock, 5));
        assertEquals(5, offset(id));
    }

    @Test
    void refusesToMoveFromAnotherOffset() {
        String id = create(info(10), "hello");
        UploadLock lock = lock(id);
        assertEquals(5, assertThrows(OffsetMismatchException.class, () -> commit(lock, 3, 2)).getExpectedOffset());
        assertEquals(5, assertThrows(OffsetMismatchException.class, () -> await(store.abortChunk(lock, 3)))
                .getExpectedOffset());
        assertEquals(5, offset(id));
    }

    @Test
    void anUploadIsGoneEvenIfItsFileCannotBeDeleted() throws Exception {
        String id = create(info(10), "hello");
        Files.delete(dir.resolve(id));
        Files.createDirectories(dir.resolve(id).resolve("not-empty"));
        Files.delete(record(id));
        Files.createDirectories(record(id).resolve("not-empty"));

        assertTrue(await(store.discardUpload(lock(id))));
        assertFalse(exists(id));
    }

    @Test
    void operationsOnAnUnknownUpload() {
        UploadLock lock = lock(UUID.randomUUID().toString());
        assertThrows(UploadNotFoundException.class, () -> commit(lock, 0, 0));
        await(store.abortChunk(lock, 0));
        await(store.updateUploadInfo(lock, info(10)));
        assertFalse(exists(lock.uploadId()));
    }

    // ---------- Concatenation ----------

    private static UploadInfo pendingFinal(long length, String... partialIds) {
        UploadInfo info = info(length);
        info.setFinalConcat(true);
        info.setPartialIds(List.of(partialIds));
        return info;
    }

    private void concatenate(String finalId, String... partialIds) {
        List<UploadLock> locks = new ArrayList<>();
        for (String id : partialIds) {
            locks.add(lock(id));
        }
        UploadLock finalLock = lock(finalId);
        try {
            await(store.concatenate(finalLock, locks));
        } finally {
            locks.add(finalLock);
            locks.forEach(lock -> await(store.releaseLock(lock)));
        }
    }

    private void assertStillPending(String finalId, String... partialIds) {
        UploadInfo info = await(store.findUploadInfo(finalId)).orElseThrow();
        assertTrue(info.isFinalConcat());
        assertEquals(0, info.getOffset());
        assertEquals(List.of(partialIds), info.getPartialIds());
    }

    @Test
    void aConcatenationWhoseRecordCannotBeSavedCanBeRepeated() throws Exception {
        String a = create(info(5), "hello");
        String b = create(info(5), "world");
        String joined = await(store.createUpload(pendingFinal(10, a, b)));
        Path obstacle = breakRecord(joined);

        assertThrows(UploadStoreException.class, () -> concatenate(joined, a, b));
        assertStillPending(joined, a, b);

        Files.delete(obstacle);
        concatenate(joined, a, b);
        assertEquals("helloworld", Files.readString(dir.resolve(joined)));
        assertEquals(10, offset(joined));
    }

    @Test
    void aConcatenationNeedsTheFilesOfAllParts() throws Exception {
        String a = create(info(5), "hello");
        String b = create(info(5), "world");
        String joined = await(store.createUpload(pendingFinal(10, a, b)));
        Files.delete(dir.resolve(b));

        assertThrows(UploadNotFoundException.class, () -> concatenate(joined, a, b));
        assertStillPending(joined, a, b);
        assertArrayEquals("hello".getBytes(), Files.readAllBytes(dir.resolve(a)));
    }

    @Test
    void aConcatenationReportsAFailureToReadAsItsOwn() throws Exception {
        String a = create(info(5), "hello");
        String joined = await(store.createUpload(pendingFinal(5, a)));
        Files.delete(dir.resolve(joined));
        Files.createDirectory(dir.resolve(joined));

        var e = assertThrows(UploadStoreException.class, () -> concatenate(joined, a));
        assertTrue(e.getMessage().contains(joined), e.getMessage());
        assertStillPending(joined, a);
    }

    // ---------- Cleanup ----------

    @Test
    void removesExpiredUploadsThatNobodyUses() {
        UploadInfo past = info(10);
        past.setExpiresAt(Instant.now().minusSeconds(1));
        UploadInfo future = info(10);
        future.setExpiresAt(Instant.now().plusSeconds(60));
        String expired = create(past, "hello");
        String valid = create(future, "hello");
        String forever = create(info(10), "hello");
        UploadLock lock = lock(expired);

        assertEquals(List.of(), await(store.cleanupExpiredUploads()));
        await(store.releaseLock(lock));
        assertEquals(List.of(expired), await(store.cleanupExpiredUploads()));
        assertFalse(exists(expired));
        assertTrue(exists(valid) && exists(forever));
    }

    @Test
    void removesOnlyIncompleteUploadsWithoutActivity() throws Exception {
        String incomplete = create(info(10), "hello");
        String complete = create(info(5), "hello");
        String unknownLength = create(info(-1), "hello");
        String waiting = await(store.createUpload(pendingFinal(5, complete)));
        String orphaned = await(store.createUpload(pendingFinal(5, UUID.randomUUID().toString())));
        assertEquals(List.of(), await(store.cleanupStaleUploads(Duration.ofHours(1))));
        assertEquals(List.of(), await(store.cleanupStaleUploads(Duration.ZERO)));
        Thread.sleep(20);

        UploadLock lock = lock(incomplete);
        assertEquals(List.of(orphaned, unknownLength).stream().sorted().toList(),
                await(store.cleanupStaleUploads(Duration.ofMillis(1))).stream().sorted().toList());
        await(store.releaseLock(lock));
        assertEquals(List.of(incomplete), await(store.cleanupStaleUploads(Duration.ofMillis(1))));
        assertTrue(exists(complete) && exists(waiting));
    }

    @Test
    void removesOnlyFilesThatBelongToNoUpload() throws Exception {
        String id = create(info(10), "hello");
        Path orphan = Files.createFile(dir.resolve(UUID.randomUUID().toString()));
        String unloaded = UUID.randomUUID().toString();
        Files.createFile(dir.resolve(unloaded));
        Files.createFile(record(unloaded));
        Path foreign = Files.createFile(dir.resolve("notes.txt"));
        Files.createFile(dir.resolve(unloaded + ".meta.tmp"));

        assertEquals(1, await(store.cleanupOrphanFiles()));
        assertFalse(Files.exists(orphan));
        assertTrue(Files.exists(dir.resolve(id)) && Files.exists(dir.resolve(unloaded)) && Files.exists(foreign));
    }

    /** A slow client keeps its lock until somebody else wants it. */
    @Test
    void theCleanupDoesNotTakeTheLockOfAnUpload() throws Exception {
        store = start(Files.createDirectory(dir.resolve("short-timeout")), "0.2S");
        String id = create(info(10), "hello");
        UploadLock slow = lock(id);
        lock(UUID.randomUUID().toString()); // of an upload that does not exist
        Thread.sleep(300);

        await(store.cleanupStaleLocks());

        long staged = stage(slow, 5, "world");
        Thread.sleep(300);
        lock(id);
        assertThrows(UploadLockLostException.class, () -> commit(slow, 5, staged));
        assertThrows(UploadLockLostException.class, () -> stage(slow, 5, "world"));
    }
}
