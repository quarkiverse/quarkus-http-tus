package io.quarkiverse.http.tus.client;

import java.time.Duration;
import java.util.Optional;

import io.vertx.core.http.PoolOptions;

/**
 * Everything the protocol client needs to know about one TUS server: its endpoint URL, timeouts,
 * and an optional request customizer.
 */
public final class TusTarget {

    private final String url;
    private final Duration connectTimeout;
    private final Duration requestTimeout;
    private final Duration idleTimeout;
    private final int maxPoolSize;
    private final TusRequestCustomizer customizer;
    private final TusHttpClientCustomizer httpClientOptions;

    private TusTarget(Builder builder) {
        this.url = builder.url;
        this.connectTimeout = builder.connectTimeout;
        this.requestTimeout = builder.requestTimeout;
        this.idleTimeout = builder.idleTimeout;
        this.maxPoolSize = builder.maxPoolSize;
        this.customizer = builder.customizer;
        this.httpClientOptions = builder.httpClientOptions;
    }

    public static Builder builder(String url) {
        return new Builder(url);
    }

    public String url() {
        return url;
    }

    public Optional<Duration> connectTimeout() {
        return Optional.ofNullable(connectTimeout);
    }

    public Optional<Duration> requestTimeout() {
        return Optional.ofNullable(requestTimeout);
    }

    public Optional<Duration> idleTimeout() {
        return Optional.ofNullable(idleTimeout);
    }

    public int maxPoolSize() {
        return maxPoolSize;
    }

    public Optional<TusRequestCustomizer> customizer() {
        return Optional.ofNullable(customizer);
    }

    public Optional<TusHttpClientCustomizer> httpClientOptions() {
        return Optional.ofNullable(httpClientOptions);
    }

    public static final class Builder {
        private final String url;
        private Duration connectTimeout;
        private Duration requestTimeout;
        private Duration idleTimeout;
        private int maxPoolSize = PoolOptions.DEFAULT_MAX_POOL_SIZE;
        private TusRequestCustomizer customizer;
        private TusHttpClientCustomizer httpClientOptions;

        private Builder(String url) {
            this.url = url;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        /** Closes a connection on which nothing has been sent or received for this long. */
        public Builder idleTimeout(Duration idleTimeout) {
            this.idleTimeout = idleTimeout;
            return this;
        }

        /** The largest number of HTTP/1.1 connections to the server; further requests wait for one. */
        public Builder maxPoolSize(int maxPoolSize) {
            this.maxPoolSize = maxPoolSize;
            return this;
        }

        public Builder customizer(TusRequestCustomizer customizer) {
            this.customizer = customizer;
            return this;
        }

        public Builder httpClientOptions(TusHttpClientCustomizer httpClientOptions) {
            this.httpClientOptions = httpClientOptions;
            return this;
        }

        public TusTarget build() {
            return new TusTarget(this);
        }
    }
}
