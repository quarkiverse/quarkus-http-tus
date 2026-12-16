package io.quarkiverse.http.tus.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

/** A store saves the record as JSON, so whatever does not survive the conversion is lost with a restart. */
class UploadInfoTest {

    @Test
    void aFullRecordSurvivesTheConversion() {
        UploadInfo info = new UploadInfo();
        info.setEntityLength(5_000_000_000L);
        info.setOffset(4_000_000_000L);
        info.setMetadata("filename YQ==");
        info.setPartial(true);
        info.setUploadConcatMergedValue("final;/tus/a /tus/b");
        info.setExpiresAt(Instant.parse("2030-01-02T03:04:05.678Z"));
        info.setDeferredLength(true);
        info.setFinalConcat(true);
        info.setPartialIds(List.of("a", "b"));
        info.setUploaderId("alice \"the\" admin");
        info.setLastActivity(Instant.parse("2029-01-02T03:04:05Z"));

        UploadInfo read = UploadInfo.fromJson(info.toJson());

        assertEquals(5_000_000_000L, read.getEntityLength());
        assertEquals(4_000_000_000L, read.getOffset());
        assertEquals("filename YQ==", read.getMetadata());
        assertTrue(read.isPartial());
        assertEquals("final;/tus/a /tus/b", read.getUploadConcatMergedValue());
        assertEquals(info.getExpiresAt(), read.getExpiresAt());
        assertTrue(read.isDeferredLength());
        assertTrue(read.isFinalConcat());
        assertEquals(List.of("a", "b"), read.getPartialIds());
        assertEquals("alice \"the\" admin", read.getUploaderId());
        assertEquals(info.getLastActivity(), read.getLastActivity());
    }

    @Test
    void whatIsNotSetStaysNull() {
        assertOnlyLengthAndOffset(UploadInfo.fromJson("{\"entityLength\":10,\"offset\":3}"));
        assertOnlyLengthAndOffset(UploadInfo.fromJson("{\"entityLength\":10,\"offset\":3,\"metadata\":null,"
                + "\"uploadConcatMergedValue\":null,\"expiresAt\":null,\"partialIds\":null,\"uploaderId\":null,"
                + "\"lastActivity\":null}"));
    }

    private static void assertOnlyLengthAndOffset(UploadInfo info) {
        assertEquals(10, info.getEntityLength());
        assertEquals(3, info.getOffset());
        assertFalse(info.isPartial() || info.isDeferredLength() || info.isFinalConcat());
        assertNull(info.getMetadata());
        assertNull(info.getUploadConcatMergedValue());
        assertNull(info.getExpiresAt());
        assertNull(info.getPartialIds());
        assertNull(info.getUploaderId());
        assertNull(info.getLastActivity());
    }

    @Test
    void theTextFormDoesNotNameTheUser() {
        UploadInfo info = new UploadInfo();
        info.setEntityLength(10);
        info.setUploaderId("alice");
        assertTrue(info.toString().contains("entityLength=10"));
        assertFalse(info.toString().contains("alice"));
    }
}
