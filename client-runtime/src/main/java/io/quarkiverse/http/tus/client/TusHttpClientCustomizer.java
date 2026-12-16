package io.quarkiverse.http.tus.client;

import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.PoolOptions;

/**
 * Hook to configure the Vert.x {@link HttpClientOptions} and {@link PoolOptions} the client's HTTP client is built from,
 * once, at client creation -- TLS trust for a private CA, an egress proxy, connection pool sizing,
 * and so on. Programmatically, pass it through {@link TusClientOptions.Builder#httpClientOptions};
 * under CDI, expose exactly one bean of this type and the injected {@link TusClient} picks it up
 * (like {@link TusRequestCustomizer}, a second bean makes the client an unavailable shim rather
 * than choosing one arbitrarily).
 *
 * <p>
 * The connect timeout, idle timeout and pool size from {@code TusClientOptions} are
 * applied before this hook runs, so the hook can override it.
 */
@FunctionalInterface
public interface TusHttpClientCustomizer {
    void customize(HttpClientOptions options, PoolOptions poolOptions);
}
