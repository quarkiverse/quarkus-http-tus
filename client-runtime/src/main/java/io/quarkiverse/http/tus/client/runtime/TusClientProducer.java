package io.quarkiverse.http.tus.client.runtime;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;

import io.quarkiverse.http.tus.client.TusClient;
import io.quarkiverse.http.tus.client.TusClientOptions;
import io.quarkiverse.http.tus.client.TusHttpClientCustomizer;
import io.quarkiverse.http.tus.client.TusRequestCustomizer;
import io.quarkiverse.http.tus.client.runtime.config.TusClientRuntimeConfig;
import io.quarkus.arc.DefaultBean;
import io.quarkus.runtime.StartupEvent;
import io.vertx.core.Vertx;

/**
 * Produces the CDI-scoped {@link TusClient} from {@link TusClientRuntimeConfig}.
 *
 * <p>
 * Neither an unset {@code quarkus.http-tus.client.url} nor an ambiguous {@link TusRequestCustomizer}
 * (or {@link TusHttpClientCustomizer}) fails the boot: both conditions instead produce a {@link TusClient#unavailable(String)}
 * shim that
 * fails on first use, matching the config-validation style used by the server side of this project
 * (fail loud, but only when the feature is actually exercised). A value that can never work, on the
 * other hand -- a chunk size of zero or one too large for a buffer -- is a misconfiguration and
 * fails the boot from {@link #validateConfig}.
 */
@ApplicationScoped
public class TusClientProducer {

    static final String URL_NOT_SET_REASON = "quarkus.http-tus.client.url is not set";

    /**
     * Pure decision logic factored out of the producer method so it can be unit-tested without a CDI
     * container: given whether {@code Instance<TusRequestCustomizer>} resolution is ambiguous, returns
     * the {@link TusClient#unavailable(String)} reason to use, or {@code null} if resolution should
     * proceed normally (not ambiguous).
     */
    static String ambiguousCustomizerReason(boolean isAmbiguous) {
        return ambiguousReason(isAmbiguous, "TusRequestCustomizer", "customizer");
    }

    static String ambiguousHttpClientCustomizerReason(boolean isAmbiguous) {
        return ambiguousReason(isAmbiguous, "TusHttpClientCustomizer", "httpClientOptions hook");
    }

    private static String ambiguousReason(boolean isAmbiguous, String type, String builderName) {
        if (!isAmbiguous) {
            return null;
        }
        return "Multiple " + type + " beans are present; the client cannot pick one. "
                + "Leave exactly one " + type + " bean, or build TusClientOptions "
                + "programmatically with an explicit " + builderName + ".";
    }

    /**
     * Boot-time validation of the settings that have no valid interpretation. Runs whether or not
     * the client is ever injected, so a bad {@code quarkus.http-tus.client} value fails startup
     * instead of the first upload.
     */
    void validateConfig(@Observes StartupEvent event, TusClientRuntimeConfig config) {
        try {
            options(config.url().orElse("http://localhost"), config).build();
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid quarkus.http-tus.client configuration: " + e.getMessage(), e);
        }
        config.checksumAlgorithm().filter(algorithm -> !TusClient.CHECKSUM_ALGORITHMS.contains(algorithm))
                .ifPresent(algorithm -> {
                    throw new IllegalArgumentException("Invalid quarkus.http-tus.client configuration: checksumAlgorithm"
                            + " must be one of " + TusClient.CHECKSUM_ALGORITHMS + ", was " + algorithm);
                });
    }

    private static TusClientOptions.Builder options(String url, TusClientRuntimeConfig config) {
        TusClientOptions.Builder builder = TusClientOptions.builder(url)
                .chunkSize(config.chunkSize().asLongValue())
                .maxRetries(config.maxRetries())
                .retryBackoff(config.retryBackoff())
                .retryBackoffMax(config.retryBackoffMax())
                .parallelism(config.parallelism())
                .idleTimeout(config.idleTimeout());
        config.maxPoolSize().ifPresent(builder::maxPoolSize);
        config.checksumAlgorithm().ifPresent(builder::checksumAlgorithm);
        config.connectTimeout().ifPresent(builder::connectTimeout);
        config.requestTimeout().ifPresent(builder::requestTimeout);
        return builder;
    }

    @Produces
    @DefaultBean
    @ApplicationScoped
    public TusClient tusClient(Vertx vertx, TusClientRuntimeConfig config,
            Instance<TusRequestCustomizer> customizers,
            Instance<TusHttpClientCustomizer> httpClientCustomizers) {
        if (config.url().isEmpty()) {
            return TusClient.unavailable(URL_NOT_SET_REASON);
        }
        String ambiguityReason = ambiguousCustomizerReason(customizers.isAmbiguous());
        if (ambiguityReason != null) {
            return TusClient.unavailable(ambiguityReason);
        }
        String httpAmbiguityReason = ambiguousHttpClientCustomizerReason(httpClientCustomizers.isAmbiguous());
        if (httpAmbiguityReason != null) {
            return TusClient.unavailable(httpAmbiguityReason);
        }

        TusClientOptions.Builder builder = options(config.url().get(), config);
        if (!customizers.isUnsatisfied()) {
            builder.customizer(customizers.get());
        }
        if (!httpClientCustomizers.isUnsatisfied()) {
            builder.httpClientOptions(httpClientCustomizers.get());
        }

        return TusClient.create(vertx, builder.build());
    }

    public void disposeTusClient(@Disposes TusClient tusClient) {
        tusClient.close();
    }
}
