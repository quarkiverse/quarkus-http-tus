package io.quarkiverse.http.tus.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.vertx.core.http.HttpVersion;

class TusUtilsTest {

    @ParameterizedTest
    @ValueSource(strings = { "a", "upload_1", "-x", "a.b~c-d_e", "550e8400-e29b-41d4-a716-446655440000" })
    void acceptsIdsThatAreOnePathSegment(String id) {
        assertTrue(TusUtils.isValidUploadId(id));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = { "", ".", "..", ".meta", "~a", "a/b", "a%2Fb", "a\\b", "a b", "a\n" })
    void refusesOtherIds(String id) {
        assertFalse(TusUtils.isValidUploadId(id));
    }

    @Test
    void limitsTheLengthOfIds() {
        assertTrue(TusUtils.isValidUploadId("a".repeat(255)));
        assertFalse(TusUtils.isValidUploadId("a".repeat(256)));
    }

    @Test
    void recognisesUuids() {
        assertTrue(TusUtils.isValidUuid("550E8400-e29b-41d4-a716-446655440000"));
        assertFalse(TusUtils.isValidUuid("550e8400-e29b-41d4-a716-44665544000"));
        assertFalse(TusUtils.isValidUuid(" "));
        assertFalse(TusUtils.isValidUuid(null));
    }

    @Test
    void onlyThePathsOfTheEndpointsAreTusPaths() {
        assertTrue(TusUtils.isTusPath("/tus"));
        assertTrue(TusUtils.isTusPath("tus/some-id"));
        assertFalse(TusUtils.isTusPath("/tusk"));
        assertFalse(TusUtils.isTusPath("/api/tus"));
        assertFalse(TusUtils.isTusPath(null));
    }

    @Test
    void aChecksumIsAnAlgorithmAndAValue() {
        assertEquals("sha1", TusUtils.parseChecksumHeader("sha1 abc=").orElseThrow().algorithm());
        assertEquals(Optional.empty(), TusUtils.parseChecksumHeader("sha1"));
        assertEquals(Optional.empty(), TusUtils.parseChecksumHeader("sha1 abc= def="));
        assertEquals(Optional.empty(), TusUtils.parseChecksumHeader(null));
    }

    @Test
    void partialUploadsAreNamedByPathOrUrl() {
        assertArrayEquals(new String[] { "a", "b", "c" }, TusUtils.extractPartialUploadIds(
                new String[] { "/tus/a", "https://example.com/tus/b?x=1", "c", "/tus/.bad" }));
    }

    @Test
    void http2AndHttp3CarrySeveralRequestsAtOnce() {
        assertTrue(TusUtils.isMultiplexed(HttpVersion.HTTP_2));
        assertTrue(TusUtils.isMultiplexed(HttpVersion.HTTP_3));
        assertFalse(TusUtils.isMultiplexed(HttpVersion.HTTP_1_1));
    }
}
