package io.quarkiverse.httptus.runtime.devui;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.json.Json;
import jakarta.json.JsonObject;

import io.quarkiverse.httptus.runtime.config.TusRuntimeConfig;
import io.quarkiverse.httptus.runtime.spi.UploadStore;

@ApplicationScoped
public class TusDevUIJsonRpcService {

    @Inject
    TusRuntimeConfig tusRuntimeConfig;

    @Inject
    UploadStore uploadStore;

    public JsonObject getConfig() {
        return Json.createObjectBuilder()
                .add("version", tusRuntimeConfig.version())
                .add("maxSize", tusRuntimeConfig.maxSize())
                .add("maxChunkSize", tusRuntimeConfig.maxChunkSize())
                .add("extensions", tusRuntimeConfig.extensions())
                .add("checksumAlgorithms", tusRuntimeConfig.checksumAlgorithms())
                .add("expirationHours", tusRuntimeConfig.expirationHours())
                .build();
    }

    public String getStoreType() {
        return uploadStore.getClass().getSimpleName();
    }
}
