package io.quarkiverse.http.tus.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.client.error.TusProtocolException;

class TusProtocolClientResolveLocationTest {

    @Test
    void absoluteLocationIsReturnedAsIs() {
        assertEquals("http://other-host:9000/uploads/abc",
                TusProtocolClient.resolveLocation("http://localhost:8080/tus", "http://other-host:9000/uploads/abc"));
    }

    @Test
    void relativeAbsolutePathLocationResolvesAgainstTargetWithoutTrailingSlash() {
        assertEquals("http://localhost:8080/tus/abc",
                TusProtocolClient.resolveLocation("http://localhost:8080/tus", "/tus/abc"));
    }

    @Test
    void relativeAbsolutePathLocationResolvesAgainstTargetWithTrailingSlash() {
        assertEquals("http://localhost:8080/tus/abc",
                TusProtocolClient.resolveLocation("http://localhost:8080/tus/", "/tus/abc"));
    }

    /** RFC 3986: a relative reference replaces the last segment of the target. */
    @Test
    void relativeLocationWithoutTrailingSlash() {
        assertEquals("http://localhost:8080/files/abc",
                TusProtocolClient.resolveLocation("http://localhost:8080/files", "files/abc"));
    }

    @Test
    void relativeLocationWithTrailingSlash() {
        assertEquals("http://localhost:8080/tus/abc",
                TusProtocolClient.resolveLocation("http://localhost:8080/tus/", "abc"));
    }

    @Test
    void theTargetsQueryIsNotPartOfTheUploadUrl() {
        assertEquals("http://localhost:8080/tus/abc",
                TusProtocolClient.resolveLocation("http://localhost:8080/tus/?tenant=1", "abc"));
    }

    @Test
    void aLocationThatDropsTlsIsRefused() {
        assertThrows(TusProtocolException.class,
                () -> TusProtocolClient.resolveLocation("https://example.com/tus", "http://example.com/tus/abc"));
    }
}
