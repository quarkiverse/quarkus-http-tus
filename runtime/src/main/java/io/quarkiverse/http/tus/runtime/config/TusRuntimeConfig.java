package io.quarkiverse.http.tus.runtime.config;

import java.time.Duration;
import java.util.List;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.quarkus.runtime.configuration.MemorySize;
import io.quarkus.runtime.configuration.TrimmedStringConverter;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithConverter;
import io.smallrye.config.WithDefault;

@ConfigMapping(prefix = "quarkus.http-tus")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface TusRuntimeConfig {

    /**
     * The maximum size of an upload. The server refuses a larger one with status 413.
     */
    @WithDefault("100G")
    MemorySize maxSize();

    /**
     * The TUS protocol extensions that the server supports. The server announces them to clients, and
     * refuses requests that need one that is not in the list. For example, clients cannot delete
     * uploads if you remove {@code termination}.
     * <p>
     * All extensions except {@code checksum}, {@code expiration} and {@code termination} need
     * {@code creation}. The {@code concatenation-unfinished} extension also needs
     * {@code concatenation}. The application does not start if the list contains any other name.
     */
    @WithDefault("creation,termination,checksum,expiration,concatenation,concatenation-unfinished,creation-with-upload,creation-defer-length")
    List<@WithConverter(TrimmedStringConverter.class) String> extensions();

    /**
     * The time after which the server removes an upload. It starts when the client creates the upload,
     * and applies to complete uploads too. Move a complete upload to its destination before that.
     * <p>
     * With 0, uploads do not expire. The value must not be negative.
     */
    @WithDefault("24H")
    Duration expiration();

    /**
     * The algorithms that clients can use for checksums: {@code sha1}, {@code md5} and {@code sha256}.
     * The application does not start if the list contains any other name.
     */
    @WithDefault("sha1,md5,sha256")
    List<@WithConverter(TrimmedStringConverter.class) String> checksumAlgorithms();

    /**
     * The number of POST and PATCH requests that each client can send per minute, if
     * {@code quarkus.http-tus.rate-limit-enabled} is {@code true}. Must be at least 1.
     */
    @WithDefault("60")
    int rateLimitRequestsPerMinute();

    /**
     * The number of requests that a client can send at once before the limit per minute applies. Must
     * be at least 1.
     */
    @WithDefault("10")
    int rateLimitBurstSize();

    /**
     * The bundled store.
     */
    StoreConfig store();

    /**
     * The maximum number of bytes in one request. The server refuses a larger request with status 413.
     * It must not exceed {@code quarkus.http-tus.max-size}.
     * <p>
     * Quarkus has a limit for requests too: {@code quarkus.http.limits.max-body-size}, with a default
     * of {@code 10240K}. To allow larger chunks, increase both.
     * <p>
     * If the connection breaks in the middle of a chunk, the server keeps the bytes that have arrived.
     * If the chunk has a checksum, the client must send the whole chunk again.
     */
    @WithDefault("10M")
    MemorySize maxChunkSize();

    /**
     * The time after the last chunk after which the server removes an incomplete upload. With 0,
     * incomplete uploads stay until they expire. The value must not be negative.
     */
    @WithDefault("6H")
    Duration staleUploadTimeout();

    /**
     * The time without any bytes after which another request can take over the lock of an upload. A
     * request that has lost its lock can no longer change the upload. Set this above the longest pause
     * that a working client makes in a chunk.
     * <p>
     * With 0, a request keeps its lock until it ends. The value must not be negative. This applies to
     * the bundled store.
     */
    @WithDefault("30S")
    Duration lockTimeout();

    /**
     * The time after which the server closes an event stream that the application holds open with
     * {@code TusSseService.holdOpen}. It starts when the upload is complete.
     */
    @WithDefault("5M")
    Duration sseHoldOpenTimeout();

    /**
     * The maximum number of partial uploads that a client can join in one request. Must be at least 1.
     */
    @WithDefault("1000")
    int maxConcatParts();

    interface StoreConfig {
        /**
         * The store that writes uploads to a local directory.
         */
        LocalConfig local();

        interface LocalConfig {
            /**
             * The directory for the uploads. The default directory is inside the temporary directory
             * of the operating system, so set another one in production.
             * <p>
             * If the directory does not exist, it is created, and only the user who runs the
             * application can access it. Only one application can use the directory at a time.
             */
            @WithDefault("${java.io.tmpdir}/quarkus-http-tus-uploads")
            String uploadDir();
        }
    }
}
