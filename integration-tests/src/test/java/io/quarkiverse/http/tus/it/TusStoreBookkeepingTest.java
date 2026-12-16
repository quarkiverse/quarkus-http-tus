package io.quarkiverse.http.tus.it;

import static io.restassured.RestAssured.given;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;

import jakarta.inject.Inject;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.runtime.UploadProgressService;
import io.quarkiverse.http.tus.runtime.model.UploadProgress;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.mutiny.Multi;
import io.vertx.core.buffer.Buffer;

/** Progress and persisted records must agree with what the client was told. */
@QuarkusTest
class TusStoreBookkeepingTest {

    @Inject
    UploadStore uploadStore;

    @Inject
    UploadProgressService uploadProgressService;

    @ConfigProperty(name = "quarkus.http-tus.store.local.upload-dir")
    String uploadDir;

    /** Bytes sent while the length was deferred still count once the length is known. */
    @Test
    void declaringADeferredLengthKeepsTheBytesAlreadyReceived() {
        String location = given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Defer-Length", "1")
                .when().post("/tus")
                .then().statusCode(201)
                .extract().header("Location");
        given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Offset", "0")
                .contentType("application/offset+octet-stream")
                .body(new byte[10])
                .when().patch(location)
                .then().statusCode(204);
        given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Offset", "10")
                .header("Upload-Length", "20")
                .contentType("application/offset+octet-stream")
                .body(new byte[0])
                .when().patch(location)
                .then().statusCode(204);

        String id = location.substring(location.lastIndexOf('/') + 1);
        UploadProgress progress = uploadProgressService.getProgress(id);
        assertNotNull(progress);
        assertEquals(20, progress.totalBytes);
        assertEquals(10, progress.uploadedBytes, "declaring the length reset the progress");
    }

    /**
     * A commit whose record could not be written must fail, so that the client is not told an
     * offset a restart would lose.
     */
    @Test
    void aCommitWhoseRecordCannotBeWrittenFails() throws Exception {
        UploadInfo info = new UploadInfo();
        info.setEntityLength(100L);
        info.setOffset(0L);
        String id = Stores.create(uploadStore, info);
        UploadLock lock = Stores.lock(uploadStore, id);
        Path blocker = Path.of(uploadDir, id + ".meta.tmp");
        try {
            assertEquals(10L, Stores.await(uploadStore.stageChunk(lock, 0,
                    Multi.createFrom().item(Buffer.buffer(new byte[10])), 10)));
            Files.createDirectory(blocker); // the record's temporary file cannot be written now

            assertThrows(Exception.class, () -> Stores.await(uploadStore.commitChunk(lock, 0, 10)));
            assertEquals(0, Stores.find(uploadStore, id).orElseThrow().getOffset(),
                    "the offset advanced although its record was not written");
        } finally {
            Files.deleteIfExists(blocker);
            Stores.await(uploadStore.abortChunk(lock, 0).onFailure().recoverWithNull());
            Stores.unlock(uploadStore, lock);
            Stores.discard(uploadStore, id);
        }
    }
}
