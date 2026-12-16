package io.quarkiverse.http.tus.client;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.Map;
import java.util.OptionalInt;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.client.error.*;

class TusClientUtilsTest {

    @Test
    void encodesMetadataAsBase64Pairs() {
        var encoded = TusClientUtils.encodeMetadata(new TreeMap<>(Map.of("filename", "cat.png", "flag", "")));
        assertEquals("filename Y2F0LnBuZw==,flag", encoded);
    }

    @Test
    void emptyMetadataEncodesToEmptyString() {
        assertEquals("", TusClientUtils.encodeMetadata(Map.of()));
    }

    @Test
    void mapsStatusesToTypedExceptions() {
        assertInstanceOf(TusOffsetMismatchException.class, TusClientUtils.fromStatus(409, false));
        assertInstanceOf(TusUploadNotFoundException.class, TusClientUtils.fromStatus(404, false));
        assertTrue(((TusUploadNotFoundException) TusClientUtils.fromStatus(410, true)).knownExpired());
        assertInstanceOf(TusVersionMismatchException.class, TusClientUtils.fromStatus(412, false));
        assertInstanceOf(TusPayloadTooLargeException.class, TusClientUtils.fromStatus(413, false));
        assertInstanceOf(TusChecksumMismatchException.class, TusClientUtils.fromStatus(460, false));
        assertInstanceOf(TusServerErrorException.class, TusClientUtils.fromStatus(503, false));
        for (int status : new int[] { 401, 404, 409, 410, 412, 413, 423, 460, 500, 503 }) {
            assertEquals(OptionalInt.of(status), TusClientUtils.fromStatus(status, status == 410).status());
        }
        assertInstanceOf(TusProtocolException.class, TusClientUtils.fromStatus(302, false));
    }

    @Test
    void rejectsMetadataKeyWithSpace() {
        var ex = assertThrows(IllegalArgumentException.class,
                () -> TusClientUtils.encodeMetadata(Map.of("file name", "test.txt")));
        assertTrue(ex.getMessage().contains("file name"));
    }

    @Test
    void rejectsMetadataKeyWithComma() {
        var ex = assertThrows(IllegalArgumentException.class,
                () -> TusClientUtils.encodeMetadata(Map.of("a,b", "value")));
        assertTrue(ex.getMessage().contains("a,b"));
    }

    @Test
    void rejectsMetadataKeyWithNewline() {
        var ex = assertThrows(IllegalArgumentException.class,
                () -> TusClientUtils.encodeMetadata(Map.of("key\nvalue", "test")));
        assertTrue(ex.getMessage().contains("key\nvalue"));
    }

    @Test
    void rejectsNullMetadataKey() {
        var map = new java.util.HashMap<String, String>();
        map.put(null, "value");
        assertThrows(IllegalArgumentException.class,
                () -> TusClientUtils.encodeMetadata(map));
    }

    @Test
    void rejectsEmptyMetadataKey() {
        var ex = assertThrows(IllegalArgumentException.class,
                () -> TusClientUtils.encodeMetadata(Map.of("", "value")));
        assertTrue(ex.getMessage().contains("empty"));
    }
}
