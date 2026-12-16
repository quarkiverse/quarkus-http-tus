package io.quarkiverse.http.tus.runtime;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.quarkiverse.http.tus.runtime.config.TusRuntimeConfig;
import io.quarkiverse.http.tus.spi.UploadStore;

class UploadStoreStartupTest {

    private static void start(TusRuntimeConfig config) {
        new UploadStoreStartup().onStart(null, mock(UploadStore.class), config);
    }

    @Test
    void theDefaultsAreValid() {
        assertDoesNotThrow(() -> start(TestConfig.with()));
    }

    @Test
    void zeroSwitchesATimeoutOff() {
        assertDoesNotThrow(() -> start(TestConfig.with("lock-timeout", "0S", "expiration", "0S",
                "stale-upload-timeout", "0S", "sse-hold-open-timeout", "0S")));
    }

    /** The application does not start, and the message names the property. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "lock-timeout|PT-1S",
            "expiration|PT-1S",
            "stale-upload-timeout|PT-1S",
            "sse-hold-open-timeout|PT-1S",
            "rate-limit-requests-per-minute|0",
            "rate-limit-burst-size|0",
            "max-concat-parts|0",
            "max-chunk-size|101G",
            "checksum-algorithms|sha1,crc32",
            "extensions|creation,unknown",
            "extensions|concatenation",
            "extensions|creation,concatenation-unfinished" })
    void refusesAValueThatCannotWork(String property, String value) {
        var e = assertThrows(IllegalArgumentException.class, () -> start(TestConfig.with(property, value)));
        assertTrue(e.getMessage().contains("quarkus.http-tus." + property), e.getMessage());
    }
}
