package io.quarkiverse.http.tus;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Decodes the {@code Upload-Metadata} header: comma-separated keys, each with an optional base64 value.
 */
public final class TusMetadata {

    private TusMetadata() {
    }

    private static final int MAX_METADATA_HEADER_BYTES = 8192;
    private static final int MAX_METADATA_FIELDS = 20;
    private static final int MAX_METADATA_KEY_LENGTH = 64;
    private static final int MAX_METADATA_VALUE_DECODED_LENGTH = 4096;
    /** The spec: not empty, no spaces, no commas, ASCII. Control characters are refused too. */
    private static final Pattern METADATA_KEY_PATTERN = Pattern.compile("^[\\x21-\\x2B\\x2D-\\x7E]+$");

    /**
     * Parses and validates an {@code Upload-Metadata} header value.
     *
     * @param header the raw header value, as carried by the events and by {@code UploadInfo}
     * @return the decoded key-value pairs, in header order; an empty map when there is no metadata, and
     *         an empty {@link Optional} when the header is not valid
     */
    public static Optional<Map<String, String>> parse(String header) {
        if (header == null || header.isBlank()) {
            return Optional.of(Map.of());
        }

        if (header.getBytes(StandardCharsets.UTF_8).length > MAX_METADATA_HEADER_BYTES) {
            return Optional.empty();
        }

        String[] fields = header.split(",");
        if (fields.length > MAX_METADATA_FIELDS) {
            return Optional.empty();
        }

        Map<String, String> result = new LinkedHashMap<>();
        for (String field : fields) {
            String trimmed = field.trim();
            if (trimmed.isEmpty()) {
                return Optional.empty();
            }

            String[] parts = trimmed.split(" ", 2);
            String key = parts[0].trim();

            if (!isValidKey(key)) {
                return Optional.empty();
            }

            if (result.containsKey(key)) {
                return Optional.empty();
            }

            String value = "";
            if (parts.length == 2) {
                String encodedValue = parts[1].trim();
                if (!encodedValue.isEmpty()) {
                    try {
                        byte[] decoded = Base64.getDecoder().decode(encodedValue);
                        if (decoded.length > MAX_METADATA_VALUE_DECODED_LENGTH) {
                            return Optional.empty();
                        }
                        value = new String(decoded, StandardCharsets.UTF_8);
                    } catch (IllegalArgumentException e) {
                        return Optional.empty();
                    }
                }
            }

            result.put(key, value);
        }

        return Optional.of(result);
    }

    /**
     * Validates a metadata key: printable ASCII without spaces or commas; max 64 chars.
     */
    private static boolean isValidKey(String key) {
        if (key == null || key.isEmpty() || key.length() > MAX_METADATA_KEY_LENGTH) {
            return false;
        }
        return METADATA_KEY_PATTERN.matcher(key).matches();
    }
}
