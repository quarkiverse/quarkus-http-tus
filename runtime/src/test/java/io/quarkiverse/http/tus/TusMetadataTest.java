package io.quarkiverse.http.tus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class TusMetadataTest {

    private static String base64(int length) {
        return Base64.getEncoder().encodeToString(new byte[length]);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = { "", "  " })
    void noMetadataIsAnEmptyMap(String header) {
        assertEquals(Optional.of(Map.of()), TusMetadata.parse(header));
    }

    @Test
    void decodesTheValuesAndKeepsTheOrder() {
        Map<String, String> metadata = TusMetadata.parse("filename w6kudHh0, is_confidential,empty ").orElseThrow();

        assertEquals(Map.of("filename", "\u00e9.txt", "is_confidential", "", "empty", ""), metadata);
        assertEquals(List.of("filename", "is_confidential", "empty"), List.copyOf(metadata.keySet()));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "a YQ==,,b Yg==", // an empty field
            "a YQ==,a Yg==", // the same key twice
            "a not-base64!",
            "a YQ== YQ==", // two values
            "caf\u00e9 YQ==", "tab\there YQ==" })
    void refusesWhatTheProtocolDoesNotAllow(String header) {
        assertTrue(TusMetadata.parse(header).isEmpty());
    }

    @Test
    void limitsTheSizeOfKeysAndValues() {
        assertTrue(TusMetadata.parse("k".repeat(64)).isPresent());
        assertTrue(TusMetadata.parse("k".repeat(65)).isEmpty());
        assertTrue(TusMetadata.parse("k " + base64(4096)).isPresent());
        assertTrue(TusMetadata.parse("k " + base64(4097)).isEmpty());
    }

    @Test
    void limitsTheNumberOfFieldsAndTheWholeHeader() {
        assertEquals(20, TusMetadata.parse(fields(20)).orElseThrow().size());
        assertTrue(TusMetadata.parse(fields(21)).isEmpty());
        assertTrue(TusMetadata.parse("a " + base64(4000) + ",b " + base64(4000)).isEmpty());
    }

    private static String fields(int count) {
        return IntStream.range(0, count).mapToObj(i -> "k" + i).collect(Collectors.joining(","));
    }
}
