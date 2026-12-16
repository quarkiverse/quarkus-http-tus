package io.quarkiverse.http.tus.client;

import io.vertx.core.MultiMap;

/**
 * Hook to add or override headers on every request the client sends, e.g. for authentication. It is
 * called for each request, retries included, on the thread that sends it, so it must not block.
 */
public interface TusRequestCustomizer {
    void customize(String method, String url, MultiMap headers);

    /**
     * Whether to customize requests to another origin than that of the configured URL too. A server
     * may place an upload on any host, and by default the credentials that this hook adds are not
     * sent there.
     */
    default boolean appliesToOtherOrigins() {
        return false;
    }
}
