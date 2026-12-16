package io.quarkiverse.httptus.dev;

import java.util.Map;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import io.quarkiverse.httptus.runtime.TusUploadResource;
import io.quarkiverse.httptus.runtime.config.TusRuntimeConfig;
import io.quarkiverse.httptus.spi.UploadStore;
import io.quarkus.arc.ClientProxy;

@ApplicationScoped
public class TusDevUIJsonRpcService {

    @Inject
    TusRuntimeConfig tusRuntimeConfig;

    @Inject
    UploadStore uploadStore;

    public Map<String, Object> getConfig() {
        return Map.of(
                "version", TusUploadResource.TUS_VERSION,
                "maxSize", tusRuntimeConfig.maxSize().asLongValue(),
                "maxChunkSize", tusRuntimeConfig.maxChunkSize().asLongValue(),
                "extensions", String.join(", ", tusRuntimeConfig.extensions()),
                "checksumAlgorithms", String.join(", ", tusRuntimeConfig.checksumAlgorithms()),
                "expirationSeconds", tusRuntimeConfig.expiration().toSeconds());
    }

    public String getStoreType() {
        return ClientProxy.unwrap(uploadStore).getClass().getSimpleName();
    }
}
