package io.quarkiverse.http.tus.it;

import jakarta.inject.Inject;

import io.quarkiverse.http.tus.client.TusClient;
import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class TusClientInjectionTest extends TusClientTestBase {

    @Inject
    TusClient tusClient;

    @Override
    protected TusClient client() {
        return tusClient;
    }
}
