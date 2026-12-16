package io.quarkiverse.httptus.client.runtime.config;

import java.time.Duration;
import java.util.Optional;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.quarkus.runtime.configuration.MemorySize;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

@ConfigMapping(prefix = "quarkus.http-tus.client")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface TusClientRuntimeConfig {

    /**
     * Base URL of the TUS server (optional).
     */
    Optional<String> url();

    /**
     * Chunk size for uploads.
     */
    @WithDefault("10M")
    MemorySize chunkSize();

    /**
     * Checksum algorithm to use (optional).
     */
    Optional<String> checksumAlgorithm();

    /**
     * Maximum number of retries for failed requests.
     */
    @WithDefault("3")
    int maxRetries();

    /**
     * Initial backoff duration for retries.
     */
    @WithDefault("1S")
    Duration retryBackoff();

    /**
     * Maximum backoff duration for retries.
     */
    @WithDefault("30S")
    Duration retryBackoffMax();

    /**
     * Number of parallel upload streams.
     */
    @WithDefault("1")
    int parallelism();

    /**
     * Connection timeout (optional).
     */
    Optional<Duration> connectTimeout();

    /**
     * Request timeout (optional).
     */
    Optional<Duration> requestTimeout();
}
