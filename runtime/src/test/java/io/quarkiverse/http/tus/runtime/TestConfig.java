package io.quarkiverse.http.tus.runtime;

import java.util.HashMap;
import java.util.Map;

import io.quarkiverse.http.tus.runtime.config.TusRuntimeConfig;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;

/** The configuration as Quarkus reads it, defaults included. */
public final class TestConfig {

    private TestConfig() {
    }

    /** @param overrides names without {@code quarkus.http-tus.}, each followed by its value */
    public static TusRuntimeConfig with(String... overrides) {
        Map<String, String> properties = new HashMap<>();
        for (int i = 0; i < overrides.length; i += 2) {
            properties.put("quarkus.http-tus." + overrides[i], overrides[i + 1]);
        }
        return new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .addDiscoveredConverters()
                .addSystemSources()
                .withSources(new PropertiesConfigSource(properties, "test", 1_000))
                .withMapping(TusRuntimeConfig.class)
                .build()
                .getConfigMapping(TusRuntimeConfig.class);
    }
}
