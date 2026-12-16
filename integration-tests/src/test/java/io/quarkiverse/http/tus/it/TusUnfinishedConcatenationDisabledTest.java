package io.quarkiverse.http.tus.it;

import static io.restassured.RestAssured.given;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;

/** Uploads can be joined, but only when all their bytes have arrived. */
@QuarkusTest
@TestProfile(TusUnfinishedConcatenationDisabledTest.WithoutUnfinished.class)
class TusUnfinishedConcatenationDisabledTest {

    public static class WithoutUnfinished implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.http-tus.extensions", "creation,concatenation");
        }
    }

    private static int join(String partial) {
        return given().header("Tus-Resumable", "1.0.0").header("Upload-Concat", "final;" + partial)
                .when().post("/tus").statusCode();
    }

    @Test
    void joinsOnlyCompleteUploads() {
        String partial = given().header("Tus-Resumable", "1.0.0").header("Upload-Length", "3")
                .header("Upload-Concat", "partial").when().post("/tus")
                .then().statusCode(201).extract().header("Location");
        assertEquals(400, join(partial));

        given().header("Tus-Resumable", "1.0.0").header("Upload-Offset", "0")
                .contentType("application/offset+octet-stream").body("abc".getBytes())
                .when().patch(partial).then().statusCode(204);
        assertEquals(201, join(partial));
    }
}
