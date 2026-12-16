package io.quarkiverse.http.tus.client.error;

import java.time.Duration;
import java.util.Optional;

/** The server refused the request because there are too many of them (status 429). */
public class TusRateLimitedException extends TusClientException {

    private final Duration retryAfter;

    public TusRateLimitedException(String message, Duration retryAfter) {
        super(message, 429);
        this.retryAfter = retryAfter;
    }

    /** How long the server asks to wait ({@code Retry-After}), if it says so. */
    public Optional<Duration> retryAfter() {
        return Optional.ofNullable(retryAfter);
    }
}
