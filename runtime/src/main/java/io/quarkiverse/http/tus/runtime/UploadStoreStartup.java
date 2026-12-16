package io.quarkiverse.http.tus.runtime;

import java.time.Duration;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;

import io.quarkiverse.http.tus.runtime.config.TusRuntimeConfig;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.quarkus.arc.ClientProxy;
import io.quarkus.runtime.StartupEvent;

/**
 * Creates the {@link UploadStore} at application startup. A store checks its configuration and
 * loads its records when it is created; done lazily, a bad configuration would only fail the
 * first request, and the loading would run on that request's event loop.
 */
@ApplicationScoped
public class UploadStoreStartup {

    void onStart(@Observes StartupEvent event, UploadStore uploadStore, TusRuntimeConfig config) {
        validate(config);
        ClientProxy.unwrap(uploadStore);
    }

    /** Here rather than in a store, so that it holds whichever store the application uses. */
    private static void validate(TusRuntimeConfig config) {
        requireNotNegative("lock-timeout", config.lockTimeout());
        requireNotNegative("expiration", config.expiration());
        requireNotNegative("stale-upload-timeout", config.staleUploadTimeout());
        requireNotNegative("sse-hold-open-timeout", config.sseHoldOpenTimeout());

        requirePositive("rate-limit-requests-per-minute", config.rateLimitRequestsPerMinute());
        requirePositive("rate-limit-burst-size", config.rateLimitBurstSize());
        requirePositive("max-concat-parts", config.maxConcatParts());
        TusExtensions.validate(config.extensions());

        long maxChunkSize = config.maxChunkSize().asLongValue();
        long maxSize = config.maxSize().asLongValue();
        if (maxChunkSize > maxSize) {
            throw new IllegalArgumentException("quarkus.http-tus.max-chunk-size (" + maxChunkSize
                    + ") must not exceed quarkus.http-tus.max-size (" + maxSize + ")");
        }
        for (String algorithm : config.checksumAlgorithms()) {
            // The server advertises these, so one that it cannot compute would refuse every chunk.
            if (ChunkStream.digestFor(algorithm).isEmpty()) {
                throw new IllegalArgumentException("quarkus.http-tus.checksum-algorithms contains '" + algorithm
                        + "', which is not one of sha1, md5 and sha256");
            }
        }
    }

    private static void requirePositive(String property, long value) {
        if (value < 1) {
            throw new IllegalArgumentException("quarkus.http-tus." + property + " must be at least 1: " + value);
        }
    }

    private static void requireNotNegative(String property, Duration value) {
        if (value.isNegative()) {
            throw new IllegalArgumentException("quarkus.http-tus." + property + " must not be negative: " + value);
        }
    }
}
