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
     * The URL of the TUS server, for example {@code https://uploads.example.com/tus}. If it is not
     * set, the application starts, but each use of the injected client fails.
     */
    Optional<String> url();

    /**
     * The number of bytes that the client sends in one request. The client keeps up to one chunk in
     * memory for each request. The value must be less than 2 GB.
     */
    @WithDefault("10M")
    MemorySize chunkSize();

    /**
     * The algorithm for the checksum of each chunk: {@code sha1}, {@code md5} or {@code sha256}. The
     * server must support it. If it is not set, the client sends no checksums.
     */
    Optional<String> checksumAlgorithm();

    /**
     * The number of failures in a row after which the client gives up. Each time the server has stored
     * more bytes, the client counts from zero again.
     */
    @WithDefault("3")
    int maxRetries();

    /**
     * The time to wait after the first failure. It doubles with each further failure.
     */
    @WithDefault("1S")
    Duration retryBackoff();

    /**
     * The maximum time to wait after a failure.
     */
    @WithDefault("30S")
    Duration retryBackoffMax();

    /**
     * The number of parts that the client uploads at the same time. With more than 1, the server must
     * support the {@code concatenation} extension.
     */
    @WithDefault("1")
    int parallelism();

    /**
     * The maximum time to open a connection. If it is not set, the default of the Vert.x HTTP client
     * applies.
     */
    Optional<Duration> connectTimeout();

    /**
     * The time without any bytes after which the client closes a connection, and continues the upload
     * on a new one. It must be longer than the server needs for its slowest answer, for example to
     * join the parts of a large upload. With 0, there is no limit.
     */
    @WithDefault("5M")
    Duration idleTimeout();

    /**
     * The maximum number of HTTP/1.1 connections to the server. All uploads of the client share them.
     * The default is 5, or {@code parallelism} if that is more.
     */
    OptionalInt maxPoolSize();

    /**
     * The maximum time for one request, including the time to send its chunk. With a value that is too
     * short for your bandwidth, every chunk fails. If it is not set, only {@code quarkus.http-tus.client.idle-timeout} applies.
     */
    Optional<Duration> requestTimeout();
}
