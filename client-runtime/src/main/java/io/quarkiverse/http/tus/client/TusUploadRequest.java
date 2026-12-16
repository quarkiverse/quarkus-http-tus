package io.quarkiverse.http.tus.client;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.Consumer;

import io.quarkiverse.http.tus.client.model.TusUpload;
import io.quarkiverse.http.tus.client.model.TusUploadProgress;
import io.quarkiverse.http.tus.client.source.UploadSource;

/**
 * One upload request: the bytes to send plus everything about how to send them. Anything left
 * unset here falls back to the owning {@link TusClient}'s {@link TusClientOptions} defaults.
 */
public final class TusUploadRequest {

    private final UploadSource source;
    private final Map<String, String> metadata;
    private final Long chunkSize;
    private final String checksumAlgorithm;
    private final Integer parallelism;
    private final Consumer<TusUploadProgress> onProgress;
    private final Consumer<TusUpload> onCreated;

    private TusUploadRequest(Builder builder) {
        this.source = builder.source;
        // Not Map.copyOf: a null value is allowed, and means a key without one.
        this.metadata = Collections.unmodifiableMap(new LinkedHashMap<>(builder.metadata));
        this.chunkSize = builder.chunkSize == null
                ? null
                : TusClientOptions.validateChunkSize(builder.chunkSize, "chunkSize");
        this.checksumAlgorithm = builder.checksumAlgorithm;
        this.parallelism = builder.parallelism == null
                ? null
                : (Integer) TusClientOptions.atLeast(1, builder.parallelism, "parallelism");
        this.onProgress = builder.onProgress;
        this.onCreated = builder.onCreated;
    }

    public static Builder builder(UploadSource source) {
        return new Builder(source);
    }

    public UploadSource source() {
        return source;
    }

    public Map<String, String> metadata() {
        return metadata;
    }

    public OptionalLong chunkSize() {
        return chunkSize == null ? OptionalLong.empty() : OptionalLong.of(chunkSize);
    }

    public Optional<String> checksumAlgorithm() {
        return Optional.ofNullable(checksumAlgorithm);
    }

    public OptionalInt parallelism() {
        return parallelism == null ? OptionalInt.empty() : OptionalInt.of(parallelism);
    }

    public Optional<Consumer<TusUploadProgress>> onProgress() {
        return Optional.ofNullable(onProgress);
    }

    public Optional<Consumer<TusUpload>> onCreated() {
        return Optional.ofNullable(onCreated);
    }

    public static final class Builder {
        private final UploadSource source;
        private Map<String, String> metadata = Map.of();
        private Long chunkSize;
        private String checksumAlgorithm;
        private Integer parallelism;
        private Consumer<TusUploadProgress> onProgress;
        private Consumer<TusUpload> onCreated;

        private Builder(UploadSource source) {
            this.source = source;
        }

        public Builder metadata(Map<String, String> metadata) {
            this.metadata = metadata;
            return this;
        }

        public Builder chunkSize(long chunkSize) {
            this.chunkSize = chunkSize;
            return this;
        }

        public Builder checksumAlgorithm(String checksumAlgorithm) {
            this.checksumAlgorithm = checksumAlgorithm;
            return this;
        }

        public Builder parallelism(int parallelism) {
            this.parallelism = parallelism;
            return this;
        }

        /**
         * Called with each upload that the client creates on the server, before its first byte is
         * sent. Keep the URL to delete the upload with {@link TusProtocolClient#terminate} if the
         * transfer fails or is cancelled.
         * <p>
         * A parallel upload creates one upload for each part and then the final one, so the callback
         * runs several times, possibly at the same time on different threads. It must not block. If it
         * throws, the upload goes on.
         */
        public Builder onCreated(Consumer<TusUpload> onCreated) {
            this.onCreated = onCreated;
            return this;
        }

        /**
         * Called each time that the server has stored more bytes. It must not block. If it throws, the
         * upload goes on.
         */
        public Builder onProgress(Consumer<TusUploadProgress> onProgress) {
            this.onProgress = onProgress;
            return this;
        }

        public TusUploadRequest build() {
            return new TusUploadRequest(this);
        }
    }
}
