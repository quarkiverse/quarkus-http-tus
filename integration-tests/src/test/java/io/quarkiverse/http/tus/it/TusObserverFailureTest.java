package io.quarkiverse.http.tus.it;

import static io.restassured.RestAssured.given;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;

import jakarta.inject.Inject;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.runtime.config.TusRuntimeConfig;
import io.quarkus.test.junit.QuarkusTest;

/**
 * Observers run after the bytes are stored, so one that throws must not change what the client is
 * told, must not lose another event, and above all must not cost any data.
 */
@QuarkusTest
class TusObserverFailureTest {

    @Inject
    TusTestObserver observer;

    @Inject
    TusRuntimeConfig config;

    @BeforeEach
    @AfterEach
    void reset() {
        observer.reset();
    }

    @Test
    void aThrowingConcatenationObserverDoesNotDeleteTheMergedUpload() throws Exception {
        String a = create("Upload-Length", "3", "Upload-Concat", "partial");
        String b = create("Upload-Length", "3", "Upload-Concat", "partial");
        patch(a, 0, "abc".getBytes(), 204);
        patch(b, 0, "def".getBytes(), 204);

        observer.failConcat = true;
        String merged = create("Upload-Concat", "final;" + a + " " + b);

        given().header("Tus-Resumable", "1.0.0").when().head(merged).then()
                .statusCode(200).header("Upload-Offset", "6");
        assertArrayEquals("abcdef".getBytes(),
                Files.readAllBytes(Path.of(config.store().local().uploadDir(), id(merged))));
    }

    @Test
    void aThrowingChunkObserverDoesNotLoseTheCompletionEvent() {
        String location = create("Upload-Length", "4");
        observer.failChunkFor.add(id(location));
        patch(location, 0, new byte[4], 204);
        assertEquals(1, observer.completedEvents.stream().filter(e -> e.uploadId().equals(id(location))).count());
    }

    @Test
    void aThrowingCreationObserverDoesNotFailTheCreation() {
        observer.failCreated = true;
        String location = create("Upload-Length", "4");
        patch(location, 0, new byte[4], 204);
    }

    private static String id(String location) {
        return location.substring(location.lastIndexOf('/') + 1);
    }

    private static String create(String... headers) {
        var request = given().header("Tus-Resumable", "1.0.0");
        for (int i = 0; i < headers.length; i += 2) {
            request = request.header(headers[i], headers[i + 1]);
        }
        return request.when().post("/tus").then().statusCode(201).extract().header("Location");
    }

    private static void patch(String location, long offset, byte[] data, int status) {
        given().header("Tus-Resumable", "1.0.0").header("Upload-Offset", String.valueOf(offset))
                .contentType("application/offset+octet-stream").body(data)
                .when().patch(location).then().statusCode(status);
    }
}
