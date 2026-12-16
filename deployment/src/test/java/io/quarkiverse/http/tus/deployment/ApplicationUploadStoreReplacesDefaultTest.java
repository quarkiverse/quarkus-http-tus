package io.quarkiverse.http.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;
import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.quarkus.arc.ClientProxy;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * A plain {@code @ApplicationScoped} store of the application replaces the bundled local file store,
 * without {@code @Alternative} or {@code @Priority}.
 */
public class ApplicationUploadStoreReplacesDefaultTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClass(ApplicationStore.class));

    @Inject
    UploadStore store;

    @Test
    public void usesTheApplicationStore() {
        assertInstanceOf(ApplicationStore.class, ClientProxy.unwrap(store));
    }

    @ApplicationScoped
    public static class ApplicationStore implements UploadStore {

        @Override
        public Uni<Optional<UploadInfo>> findUploadInfo(String id) {
            return Uni.createFrom().item(Optional.empty());
        }

        @Override
        public Uni<String> createUpload(UploadInfo info) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }

        @Override
        public Uni<Void> updateUploadInfo(UploadLock lock, UploadInfo info) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Long> stageChunk(UploadLock lock, long offset, Multi<Buffer> data, long expectedLength) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }

        @Override
        public Uni<Void> commitChunk(UploadLock lock, long offset, long bytesStaged) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> abortChunk(UploadLock lock, long offset) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> concatenate(UploadLock finalLock, List<UploadLock> sourceLocks) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Boolean> discardUpload(UploadLock lock) {
            return Uni.createFrom().item(false);
        }

        @Override
        public Uni<Optional<UploadLock>> acquireLock(String id) {
            return Uni.createFrom().item(Optional.of(UploadLock.create(id)));
        }

        @Override
        public Uni<Void> releaseLock(UploadLock lock) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<List<String>> cleanupExpiredUploads() {
            return Uni.createFrom().item(List.of());
        }
    }
}
