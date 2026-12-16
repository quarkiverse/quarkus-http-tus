package io.quarkiverse.httptus.it;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.Optional;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.quarkiverse.httptus.runtime.spi.UploadStore;
import io.quarkiverse.httptus.tck.AbstractUploadStoreContractTest;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;

/**
 * The in-memory store must pass the contract too — it is the proof that a store built on
 * {@link io.quarkiverse.httptus.runtime.spi.BufferingUploadStore} with no protocol
 * knowledge at all is a correct store.
 */
@QuarkusTest
@TestProfile(TusCustomStoreTest.CustomStoreProfile.class)
class InMemoryUploadStoreContractTest extends AbstractUploadStoreContractTest {

    @Inject
    UploadStore uploadStore;

    @Override
    protected UploadStore store() {
        return uploadStore;
    }

    @Override
    protected Optional<byte[]> readBytes(String id) {
        return Optional.ofNullable(((InMemoryUploadStore) uploadStore).getData(id));
    }

    @Test
    void storeUnderTestIsTheInMemoryStore() {
        assertInstanceOf(InMemoryUploadStore.class, uploadStore);
    }
}
