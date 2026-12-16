package io.quarkiverse.http.tus.runtime;

import java.util.Arrays;
import java.util.Optional;
import java.util.regex.Pattern;

public final class TusUtils {

    private TusUtils() {
    }

    public static final Pattern UUID_PATTERN = Pattern.compile(
            "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            Pattern.CASE_INSENSITIVE);

    public static boolean isValidUuid(String id) {
        if (id == null || id.isBlank()) {
            return false;
        }
        return UUID_PATTERN.matcher(id).matches();
    }

    private static final Pattern UPLOAD_ID_PATTERN = Pattern.compile("^[A-Za-z0-9_-][A-Za-z0-9._~-]{0,254}$");

    /** Whether {@code id} has the form that {@code UploadStore.createUpload} may return: one URL path segment. */
    public static boolean isValidUploadId(String id) {
        return id != null && UPLOAD_ID_PATTERN.matcher(id).matches();
    }

    /**
     * Whether a request path falls under the TUS endpoints. Compares against
     * where the resources are actually mounted.
     */
    public static boolean isTusPath(String requestPath) {
        if (requestPath == null) {
            return false;
        }
        String normalized = requestPath.startsWith("/") ? requestPath : "/" + requestPath;
        return normalized.equals(TusUploadResource.TUS_PATH)
                || normalized.startsWith(TusUploadResource.TUS_PATH + "/");
    }

    /** Whether the connection carries several requests at once, so closing it would end the others too. */
    public static boolean isMultiplexed(io.vertx.core.http.HttpVersion version) {
        return version == io.vertx.core.http.HttpVersion.HTTP_2 || version == io.vertx.core.http.HttpVersion.HTTP_3;
    }

    public static Optional<ChecksumInfo> parseChecksumHeader(String headerValue) {
        if (headerValue == null)
            return Optional.empty();
        String[] pair = headerValue.split(" ");
        if (pair.length == 2) {
            return Optional.of(new ChecksumInfo(pair[0], pair[1]));
        }
        return Optional.empty();
    }

    public static String[] extractPartialUploadIds(String[] fullParts) {
        return Arrays.stream(fullParts)
                .map(TusUtils::getLastBitFromUrl)
                .filter(TusUtils::isValidUploadId)
                .toArray(String[]::new);
    }

    private static String getLastBitFromUrl(final String url) {
        return url.replaceFirst(".*/([^/?]+).*", "$1");
    }
}
