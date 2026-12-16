package io.quarkiverse.http.tus.client.runtime;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalInt;

import jakarta.enterprise.inject.Instance;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.client.TusClient;
import io.quarkiverse.http.tus.client.TusHttpClientCustomizer;
import io.quarkiverse.http.tus.client.TusRequestCustomizer;
import io.quarkiverse.http.tus.client.error.TusClientException;
import io.quarkiverse.http.tus.client.runtime.config.TusClientRuntimeConfig;
import io.quarkus.runtime.configuration.MemorySize;
import io.vertx.core.Vertx;

/** The client that an application injects. */
class TusClientProducerTest {

    private final TusClientProducer producer = new TusClientProducer();
    private final TusClientRuntimeConfig config = mock(TusClientRuntimeConfig.class);
    private final Instance<TusRequestCustomizer> requestCustomizers = noBean();
    private final Instance<TusHttpClientCustomizer> httpClientCustomizers = noBean();
    private Vertx vertx;

    @BeforeEach
    void setUp() {
        vertx = Vertx.vertx();
        when(config.url()).thenReturn(Optional.of("http://localhost:1/tus"));
        when(config.chunkSize()).thenReturn(new MemorySize(java.math.BigInteger.TEN));
        when(config.maxRetries()).thenReturn(0);
        when(config.retryBackoff()).thenReturn(Duration.ofMillis(1));
        when(config.retryBackoffMax()).thenReturn(Duration.ofMillis(1));
        when(config.parallelism()).thenReturn(1);
        when(config.idleTimeout()).thenReturn(Duration.ofSeconds(5));
        when(config.maxPoolSize()).thenReturn(OptionalInt.of(2));
        when(config.checksumAlgorithm()).thenReturn(Optional.of("sha256"));
        when(config.connectTimeout()).thenReturn(Optional.of(Duration.ofSeconds(1)));
        when(config.requestTimeout()).thenReturn(Optional.of(Duration.ofSeconds(5)));
    }

    @AfterEach
    void tearDown() {
        vertx.close().toCompletionStage().toCompletableFuture().join();
    }

    @SuppressWarnings("unchecked")
    private static <T> Instance<T> noBean() {
        Instance<T> instance = mock(Instance.class);
        when(instance.isUnsatisfied()).thenReturn(true);
        return instance;
    }

    private TusClient produce() {
        return producer.tusClient(vertx, config, requestCustomizers, httpClientCustomizers);
    }

    private void assertUnusableBecause(String reason) {
        TusClient client = produce();
        var e = assertThrows(TusClientException.class, client::protocol);
        assertTrue(e.getMessage().contains(reason), e.getMessage());
        assertDoesNotThrow(() -> producer.disposeTusClient(client));
    }

    @Test
    void withoutAUrlOnlyTheUseFails() {
        when(config.url()).thenReturn(Optional.empty());
        assertDoesNotThrow(() -> producer.validateConfig(null, config));
        assertUnusableBecause("quarkus.http-tus.client.url");
    }

    @Test
    void cannotChooseBetweenSeveralRequestCustomizers() {
        when(requestCustomizers.isUnsatisfied()).thenReturn(false);
        when(requestCustomizers.isAmbiguous()).thenReturn(true);
        assertUnusableBecause("TusRequestCustomizer");
    }

    @Test
    void cannotChooseBetweenSeveralHttpClientCustomizers() {
        when(httpClientCustomizers.isUnsatisfied()).thenReturn(false);
        when(httpClientCustomizers.isAmbiguous()).thenReturn(true);
        assertUnusableBecause("TusHttpClientCustomizer");
    }

    @Test
    void usesTheBeansOfTheApplication() {
        TusRequestCustomizer request = mock(TusRequestCustomizer.class);
        TusHttpClientCustomizer httpClient = mock(TusHttpClientCustomizer.class);
        when(requestCustomizers.isUnsatisfied()).thenReturn(false);
        when(requestCustomizers.get()).thenReturn(request);
        when(httpClientCustomizers.isUnsatisfied()).thenReturn(false);
        when(httpClientCustomizers.get()).thenReturn(httpClient);

        TusClient client = produce();
        verify(httpClient).customize(any(), any());
        assertThrows(Exception.class, () -> client.protocol().options().await().atMost(Duration.ofSeconds(5)));
        verify(request).customize(any(), any(), any());
        producer.disposeTusClient(client);
    }

    @Test
    void refusesAChecksumAlgorithmThatTheClientDoesNotHave() {
        assertDoesNotThrow(() -> producer.validateConfig(null, config));
        when(config.checksumAlgorithm()).thenReturn(Optional.of("crc32"));
        var e = assertThrows(IllegalArgumentException.class, () -> producer.validateConfig(null, config));
        assertTrue(e.getMessage().contains("crc32"), e.getMessage());
    }
}
