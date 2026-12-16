package io.quarkiverse.http.tus.client.runtime.config;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalInt;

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
     * Time after which a connection on which nothing has been sent or received is closed, so that an
     * upload resumes on a new one instead of waiting for ever. Zero disables it.
     */
    @WithDefault("5M")
    Duration idleTimeout();

    /**
     * The largest number of HTTP/1.1 connections to the server, shared by all uploads of the client.
     * The default is 5, or `parallelism` if that is more.
     */
    OptionalInt maxPoolSize();

    /**
     * Request timeout (optional).
     */
    Optional<Duration> requestTimeout();
}
