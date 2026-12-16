package io.quarkiverse.http.tus.it;

import static io.restassured.RestAssured.given;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;

/**
 * Zero means "off" for every duration in the configuration, the way {@code stale-upload-timeout}
 * already documents it. It used to mean the opposite for these two: an upload with
 * {@code expiration=0} expired the instant it was created (every HEAD answered 410), and
 * {@code lock-timeout=0} made every lock reclaimable by the next request, which is no
 * lock at all.
 */
@QuarkusTest
@TestProfile(TusZeroConfigTest.ZeroDurationsProfile.class)
class TusZeroConfigTest {

    public static class ZeroDurationsProfile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.http-tus.expiration", "0",
                    "quarkus.http-tus.lock-timeout", "0");
        }
    }

    @Inject
    UploadStore uploadStore;

    @Test
    void zeroExpirationHoursMeansUploadsNeverExpire() {
        String location = given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Length", "100")
                .when().post("/tus")
                .then()
                .statusCode(201)
                .header("Upload-Expires", nullValue())
                .extract().header("Location");

        given()
                .header("Tus-Resumable", "1.0.0")
                .when().head(location)
                .then()
                .statusCode(200)
                .header("Upload-Expires", nullValue());

        String id = location.substring(location.lastIndexOf('/') + 1);
        assertNull(Stores.find(uploadStore, id).orElseThrow().getExpiresAt(), "no deadline should be recorded");
        assertTrue(Stores.await(uploadStore.cleanupExpiredUploads()).isEmpty(),
                "the expiry sweep must leave never-expiring uploads alone");
        assertTrue(Stores.find(uploadStore, id).isPresent());
    }

    @Test
    void zeroLockTimeoutMeansLocksAreNeverReclaimed() throws Exception {
        UploadInfo info = new UploadInfo();
        info.setEntityLength(100L);
        info.setOffset(0L);
        String id = Stores.create(uploadStore, info);
        UploadLock lock = Stores.lock(uploadStore, id);
        try {
            Thread.sleep(200);
            assertTrue(Stores.isLocked(uploadStore, id), "an idle lock was reclaimed with the timeout disabled");
            Stores.await(uploadStore.cleanupStaleLocks());
            assertTrue(Stores.isLocked(uploadStore, id), "the stale-lock sweep removed a lock with the timeout disabled");
        } finally {
            Stores.unlock(uploadStore, lock);
            Stores.discard(uploadStore, id);
        }
    }
}
