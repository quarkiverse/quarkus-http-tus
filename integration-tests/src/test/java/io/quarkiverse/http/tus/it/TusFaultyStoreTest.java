package io.quarkiverse.http.tus.it;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Set;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.spi.UploadStore;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;

/**
 * How the framework copes with a store that bends the SPI contract. A third-party store is
 * the least tested code in any deployment; the framework must not turn its slips into leaked
 * locks or lost bytes.
 */
@QuarkusTest
@TestProfile(TusFaultyStoreTest.FaultyStoreProfile.class)
class TusFaultyStoreTest extends TusUploadTestBase {

    public static class FaultyStoreProfile implements QuarkusTestProfile {
        @Override
        public Set<Class<?>> getEnabledAlternatives() {
            return Set.of(FaultyUploadStore.class);
        }
    }

    @Inject
    TusTestObserver observer;

    @Inject
    UploadStore uploadStore;

    private FaultyUploadStore store() {
        return (FaultyUploadStore) uploadStore;
    }

    @BeforeEach
    void resetStore() {
        store().reset();
    }

    /**
     * A stale offset from the store means nothing was staged, and the record's offset is the
     * truth. Aborting "at the caller's offset" would tell the store to roll the upload back
     * below where it really is.
     */
    @Test
    void staleOffsetFromStoreIsNotAbortedAtTheStaleOffset() {
        String location = createUpload(100);
        store().reportStaleOffsetAs.set(40);

        given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Offset", "0")
                .contentType("application/offset+octet-stream")
                .body(new byte[10])
                .when().patch(location)
                .then()
                .statusCode(409)
                .header("Upload-Offset", "40");

        assertEquals(0, store().abortCalls.get(), "nothing was staged, so nothing to abort");
    }

    /** A store that throws instead of failing the Uni still gets the mapped status on PATCH. */
    @Test
    void synchronousThrowFromStageOnPatchIsMappedNotInternalError() {
        String location = createUpload(100);
        store().throwSyncFromStage.set(true);

        given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Offset", "0")
                .contentType("application/offset+octet-stream")
                .body(new byte[10])
                .when().patch(location)
                .then()
                .statusCode(404);

        store().throwSyncFromStage.set(false);
        uploadData(location, new byte[10], 0); // lock was released
    }

    /**
     * ...and creation-with-upload must not leak the lock it took before calling the store. The
     * half-created upload is discarded too: the client got an error, not a Location, so it will
     * create again rather than resume.
     */
    @Test
    void synchronousThrowFromStageOnCreationWithUploadReleasesTheLockAndDiscards() {
        store().throwSyncFromStage.set(true);
        given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Length", "100")
                .contentType("application/offset+octet-stream")
                .body(new byte[10])
                .when().post("/tus")
                .then()
                .statusCode(404);
        store().throwSyncFromStage.set(false);

        String id = store().lastCreatedId;
        assertNotNull(id);
        assertFalse(Stores.isLocked(store(), id), "lock leaked by the failed creation-with-upload");
        assertTrue(Stores.find(store(), id).isEmpty(), "failed creation-with-upload left its upload behind");
    }

    /**
     * When the client goes away mid-chunk, Quarkus REST cancels the request's pipeline rather
     * than failing it. The bytes that arrived are stored all the same, so that the client can
     * resume from there.
     */
    @Test
    void clientDisconnectMidChunkKeepsWhatArrived() throws Exception {
        String location = createUpload(10_000);
        String id = extractId(location);
        RawHttp.hangUp("PATCH " + location + " HTTP/1.1\r\nTus-Resumable: 1.0.0\r\nUpload-Offset: 0\r\n"
                + "Content-Type: application/offset+octet-stream", 1000, new byte[400]);

        awaitTrue(() -> Stores.find(store(), id).orElseThrow().getOffset() == 400 && !Stores.isLocked(store(), id),
                "the 400 bytes that arrived were not stored");
        assertEquals(0, store().abortCalls.get());
        uploadData(location, new byte[100], 400);
    }

    /**
     * A checksum covers the whole chunk, so a part of it cannot be verified. The store was promised
     * an abort for every stage that does not commit, and it must get one before the lock is
     * released, so nobody stages into the same place while the abort is still rolling back.
     */
    @Test
    void clientDisconnectInAChunkWithAChecksumAbortsTheStagedChunk() throws Exception {
        String location = createUpload(10_000);
        String id = extractId(location);
        RawHttp.hangUp("PATCH " + location + " HTTP/1.1\r\nTus-Resumable: 1.0.0\r\nUpload-Offset: 0\r\n"
                + "Upload-Checksum: sha1 Kq5sNclPz7QV2+lfQIuc6R7oRu0=\r\n"
                + "Content-Type: application/offset+octet-stream", 1000, new byte[400]);

        awaitTrue(() -> store().abortCalls.get() == 1 && !Stores.isLocked(store(), id),
                "the store was not told to abort the interrupted chunk");
        assertEquals(0, Stores.find(store(), id).orElseThrow().getOffset());
        uploadData(location, new byte[100], 0); // the upload is still usable
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition, String message)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), message);
    }

    /**
     * The framework cuts the body off at max-chunk-size by failing the stream, but a store (or
     * its SDK) may wrap that failure in its own type. The 413 is the framework's decision from
     * what it counted, not a matter of the store returning the right exception.
     */
    @Test
    void chunkOverrunIsStill413WhenTheStoreWrapsStreamFailures() throws Exception {
        String location = createUpload(10_000);
        String id = extractId(location);
        store().wrapStreamFailures.set(true);
        int port = Integer.getInteger("quarkus.http.test-port", 8081);
        try (java.net.Socket socket = new java.net.Socket("localhost", port)) {
            socket.setSoTimeout(10_000);
            java.io.OutputStream out = socket.getOutputStream();
            out.write(("PATCH /tus/" + id + " HTTP/1.1\r\nHost: localhost\r\nTus-Resumable: 1.0.0\r\n"
                    + "Upload-Offset: 0\r\nContent-Type: application/offset+octet-stream\r\n"
                    + "Transfer-Encoding: chunked\r\n\r\n").getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            byte[] part = new byte[600];
            for (int i = 0; i < 2; i++) { // 1200 bytes > max-chunk-size of 1024
                out.write((Integer.toHexString(part.length) + "\r\n").getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                out.write(part);
                out.write("\r\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                out.flush();
            }
            String statusLine = new java.io.BufferedReader(
                    new java.io.InputStreamReader(socket.getInputStream(), java.nio.charset.StandardCharsets.US_ASCII))
                    .readLine();
            assertTrue(statusLine.startsWith("HTTP/1.1 413"), statusLine);
        }
        assertEquals(1, store().abortCalls.get());
        assertEquals(0, Stores.find(store(), id).orElseThrow().getOffset());
    }

    /**
     * Every SPI method is asynchronous, so the framework has no reason to offload a request to a
     * worker before touching the store — and it must not go back to doing so, because that is the
     * whole point of the change: a store that talks to a remote service keeps no local index and
     * still never occupies a thread while it waits.
     */
    @Test
    void theStoreIsCalledFromTheEventLoopNotAWorker() {
        String location = createUpload(100);
        uploadData(location, new byte[10], 0);
        given().header("Tus-Resumable", "1.0.0").when().head(location).then().statusCode(200);

        assertEventLoop("createUpload"); // POST
        assertEventLoop("findUploadInfo"); // HEAD/PATCH entry
        assertEventLoop("acquireLock"); // PATCH under lock
    }

    private void assertEventLoop(String method) {
        String thread = store().callingThreads.get(method);
        assertNotNull(thread, method + " was never called");
        assertTrue(thread.startsWith("vert.x-eventloop"),
                method + " ran on " + thread + ", so something is still offloading to a worker");
    }

    /** BufferingUploadStore exists for stores whose append blocks; it must not run on the event loop. */
    @Test
    void bufferingStoreAppendRunsOffTheEventLoop() {
        String location = createUpload(100);
        uploadData(location, new byte[10], 0);
        assertFalse(store().appendRanOnEventLoop.get(), "appendBytes ran on a Vert.x event loop thread");
    }

    /** Quarkus REST cancels the response when the client goes away; a merge that began must still finish. */
    @Test
    void aMergeFinishesAfterTheClientHasGone() throws Exception {
        String partial = createPartialUpload(3);
        uploadData(partial, "abc".getBytes(), 0);
        store().concatenateDelay = java.time.Duration.ofSeconds(2);

        try (java.net.Socket socket = new java.net.Socket("localhost", io.restassured.RestAssured.port)) {
            socket.getOutputStream().write(("POST /tus HTTP/1.1\r\nHost: localhost\r\nTus-Resumable: 1.0.0\r\n"
                    + "Upload-Concat: final;" + partial + "\r\nContent-Length: 0\r\n\r\n").getBytes());
            socket.getOutputStream().flush();
            Thread.sleep(500);
        }

        String finalId = store().lastCreatedId;
        long deadline = System.currentTimeMillis() + 8_000;
        while (observer.concatEvents.stream().noneMatch(e -> e.finalUploadId().equals(finalId))
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertTrue(observer.concatEvents.stream().anyMatch(e -> e.finalUploadId().equals(finalId)),
                "the merge was cancelled with the request");
        assertEquals(3, Stores.find(store(), finalId).orElseThrow().getOffset());
    }

    /** The SPI promises that ids are opaque, so one that is no UUID works on every endpoint. */
    @Test
    void idsNeedNotBeUuids() {
        store().plainIds.set(true);
        String partial = createPartialUpload(3);
        assertTrue(partial.startsWith("/tus/upload_"), partial);
        uploadData(partial, "abc".getBytes(), 0);
        given().header("Tus-Resumable", "1.0.0").when().head(partial).then().statusCode(200);
        String merged = given().header("Tus-Resumable", "1.0.0").header("Upload-Concat", "final;" + partial)
                .when().post("/tus").then().statusCode(201).extract().header("Location");
        given().header("Tus-Resumable", "1.0.0").when().delete(merged).then().statusCode(204);
    }

    /**
     * A request whose lock was given to another one gets 423, so the client asks for the offset and
     * resumes. What the other request has is left alone: its lock, and the upload.
     */
    @Test
    void aPatchThatLostItsLockGets423AndChangesNothing() {
        String location = createUpload(100);
        String id = extractId(location);
        store().loseLockBefore = "commitChunk";

        given().header("Tus-Resumable", "1.0.0").header("Upload-Offset", "0")
                .contentType("application/offset+octet-stream").body(new byte[10])
                .when().patch(location).then().statusCode(423);

        assertEquals(0, store().abortCalls.get(), "an abort would hit what the next holder has staged");
        assertEquals(0, Stores.find(store(), id).orElseThrow().getOffset());
        assertTrue(Stores.isLocked(store(), id), "the late release freed the next holder's lock");
        Stores.unlock(store(), store().nextHolder);
        uploadData(location, new byte[10], 0);
    }

    @Test
    void declaringTheLengthWithALostLockGets423() {
        String location = given().header("Tus-Resumable", "1.0.0").header("Upload-Defer-Length", "1")
                .when().post("/tus").then().statusCode(201).extract().header("Location");
        String id = extractId(location);
        store().loseLockBefore = "updateUploadInfo";

        given().header("Tus-Resumable", "1.0.0").header("Upload-Offset", "0").header("Upload-Length", "10")
                .contentType("application/offset+octet-stream").body(new byte[10])
                .when().patch(location).then().statusCode(423);

        assertTrue(Stores.find(store(), id).orElseThrow().isDeferredLength(), "the length was declared all the same");
        assertTrue(Stores.isLocked(store(), id), "the late release freed the next holder's lock");
    }

    @Test
    void aDeleteThatLostItsLockGets423AndKeepsTheUpload() {
        String location = createUpload(100);
        store().loseLockBefore = "discardUpload";

        given().header("Tus-Resumable", "1.0.0").when().delete(location).then().statusCode(423);

        Stores.unlock(store(), store().nextHolder);
        given().header("Tus-Resumable", "1.0.0").when().head(location).then().statusCode(200);
    }

    /** The merge is left to the next request: the partials stay, and so does the pending final. */
    @Test
    void aMergeThatLostItsLockIsDoneByTheNextRequest() {
        String partial = createPartialUpload(3);
        uploadData(partial, "abc".getBytes(), 0);
        store().loseLockBefore = "concatenate";

        String merged = given().header("Tus-Resumable", "1.0.0").header("Upload-Concat", "final;" + partial)
                .when().post("/tus").then().statusCode(201).extract().header("Location");
        String id = extractId(merged);
        assertTrue(Stores.find(store(), id).orElseThrow().isFinalConcat());
        assertTrue(Stores.find(store(), extractId(partial)).isPresent(), "a partial was discarded without a merge");

        Stores.unlock(store(), store().nextHolder);
        given().header("Tus-Resumable", "1.0.0").when().head(merged).then().statusCode(200);
        assertArrayEquals("abc".getBytes(), store().getData(id));
    }

    @Test
    void aFailureToCreateAnUploadIsA500WithoutDetails() {
        String partial = createPartialUpload(3);
        uploadData(partial, "abc".getBytes(), 0);
        store().failCreate.set(true);

        given().header("Tus-Resumable", "1.0.0").header("Upload-Length", "10")
                .when().post("/tus").then().statusCode(500).body(not(containsString("reachable")));
        given().header("Tus-Resumable", "1.0.0").header("Upload-Concat", "final;" + partial)
                .when().post("/tus").then().statusCode(500).body(not(containsString("reachable")));

        given().header("Tus-Resumable", "1.0.0").when().head(partial).then().statusCode(200);
    }

    /** The client can send the same request again, because the parts are still there. */
    @Test
    void aFailedConcatenationKeepsThePartsAndRemovesTheFinalUpload() {
        String partial = createPartialUpload(3);
        uploadData(partial, "abc".getBytes(), 0);
        store().failConcatenate.set(true);

        given().header("Tus-Resumable", "1.0.0").header("Upload-Concat", "final;" + partial)
                .when().post("/tus").then().statusCode(500).body(not(containsString("reachable")));
        assertTrue(Stores.find(store(), store().lastCreatedId).isEmpty());

        store().failConcatenate.set(false);
        given().header("Tus-Resumable", "1.0.0").header("Upload-Concat", "final;" + partial)
                .when().post("/tus").then().statusCode(201);
    }

    /** HEAD joins the parts if they are complete by now. A failure leaves that to the next request. */
    @Test
    void aFailedConcatenationDoesNotBreakHead() {
        String partial = createPartialUpload(3);
        String pending = given().header("Tus-Resumable", "1.0.0").header("Upload-Concat", "final;" + partial)
                .when().post("/tus").then().statusCode(201).extract().header("Location");
        store().failConcatenate.set(true);
        uploadData(partial, "abc".getBytes(), 0);

        given().header("Tus-Resumable", "1.0.0").when().head(pending).then().statusCode(200);
        assertTrue(Stores.find(store(), extractId(pending)).orElseThrow().isFinalConcat());

        store().failConcatenate.set(false);
        given().header("Tus-Resumable", "1.0.0").when().head(pending).then().statusCode(200)
                .header("Upload-Length", "3");
        assertArrayEquals("abc".getBytes(), store().getData(extractId(pending)));
    }
}
