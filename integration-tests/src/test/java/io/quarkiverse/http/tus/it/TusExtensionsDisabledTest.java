package io.quarkiverse.http.tus.it;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.specification.RequestSpecification;

/** An extension that is not in {@code quarkus.http-tus.extensions} is refused, not only left out of OPTIONS. */
@QuarkusTest
@TestProfile(TusExtensionsDisabledTest.OnlyCreation.class)
class TusExtensionsDisabledTest {

    public static class OnlyCreation implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.http-tus.extensions", "creation");
        }
    }

    private static RequestSpecification tus() {
        return given().header("Tus-Resumable", "1.0.0");
    }

    private static String create() {
        return tus().header("Upload-Length", "10").when().post("/tus").then().statusCode(201)
                .header("Upload-Expires", nullValue()).extract().header("Location");
    }

    @Test
    void optionsAnnouncesOnlyWhatIsSupported() {
        given().when().options("/tus").then().statusCode(204)
                .header("Tus-Extension", equalTo("creation"))
                .header("Tus-Checksum-Algorithm", nullValue());
    }

    @Test
    void termination() {
        String location = create();
        tus().when().delete(location).then().statusCode(405).header("Tus-Resumable", "1.0.0");
        tus().when().head(location).then().statusCode(200);
    }

    @Test
    void checksum() {
        tus().header("Upload-Offset", "0").header("Upload-Checksum", "sha1 Kq5sNclPz7QV2+lfQIuc6R7oRu0=")
                .contentType("application/offset+octet-stream").body("hello world".substring(0, 10).getBytes())
                .when().patch(create()).then().statusCode(400);
    }

    @Test
    void concatenation() {
        tus().header("Upload-Length", "10").header("Upload-Concat", "partial")
                .when().post("/tus").then().statusCode(400);
        tus().header("Upload-Concat", "final;" + create())
                .when().post("/tus").then().statusCode(400);
    }

    @Test
    void deferredLength() {
        tus().header("Upload-Defer-Length", "1").when().post("/tus").then().statusCode(400);
    }

    /** The answer has no Upload-Offset, which tells the client that the body was not stored. */
    @Test
    void creationWithUpload() {
        String location = tus().header("Upload-Length", "10").contentType("application/offset+octet-stream")
                .body(new byte[10]).when().post("/tus").then().statusCode(201)
                .header("Upload-Offset", nullValue()).extract().header("Location");
        tus().when().head(location).then().statusCode(200).header("Upload-Offset", "0");
    }
}
