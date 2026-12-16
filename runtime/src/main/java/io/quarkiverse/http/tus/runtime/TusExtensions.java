package io.quarkiverse.http.tus.runtime;

import java.util.List;
import java.util.Map;

/** The names of the TUS extensions that the server implements, as they appear in {@code Tus-Extension}. */
final class TusExtensions {

    static final String CREATION = "creation";
    static final String CREATION_WITH_UPLOAD = "creation-with-upload";
    static final String CREATION_DEFER_LENGTH = "creation-defer-length";
    static final String TERMINATION = "termination";
    static final String CHECKSUM = "checksum";
    static final String EXPIRATION = "expiration";
    static final String CONCATENATION = "concatenation";
    static final String CONCATENATION_UNFINISHED = "concatenation-unfinished";

    /** Each extension and the one that it builds on, or itself if there is none. */
    private static final Map<String, String> REQUIRES = Map.of(
            CREATION, CREATION,
            CREATION_WITH_UPLOAD, CREATION,
            CREATION_DEFER_LENGTH, CREATION,
            TERMINATION, TERMINATION,
            CHECKSUM, CHECKSUM,
            EXPIRATION, EXPIRATION,
            CONCATENATION, CREATION,
            CONCATENATION_UNFINISHED, CONCATENATION);

    private TusExtensions() {
    }

    /** Refuses a name that the server does not implement, and an extension without the one that it builds on. */
    static void validate(List<String> extensions) {
        for (String extension : extensions) {
            String required = REQUIRES.get(extension);
            if (required == null) {
                throw new IllegalArgumentException("quarkus.http-tus.extensions contains '" + extension
                        + "', which is not one of " + String.join(", ", REQUIRES.keySet().stream().sorted().toList()));
            }
            if (!extensions.contains(required)) {
                throw new IllegalArgumentException("quarkus.http-tus.extensions contains '" + extension
                        + "', which needs '" + required + "'");
            }
        }
    }
}
