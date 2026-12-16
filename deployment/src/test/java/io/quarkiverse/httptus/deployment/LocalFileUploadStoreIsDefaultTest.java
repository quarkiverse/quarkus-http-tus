package io.quarkiverse.httptus.deployment;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.httptus.runtime.spi.UploadStore;
import io.quarkiverse.httptus.runtime.store.LocalFileUploadStore;
import io.quarkus.arc.ClientProxy;
import io.quarkus.test.QuarkusExtensionTest;

/**
 * Without an application store, the bundled local file store is the {@link UploadStore}.
 */
public class LocalFileUploadStoreIsDefaultTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest();

    @Inject
    UploadStore store;

    @Test
    public void usesTheLocalFileStore() {
        assertInstanceOf(LocalFileUploadStore.class, ClientProxy.unwrap(store));
    }
}
