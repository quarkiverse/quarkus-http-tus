package io.quarkiverse.http.tus.runtime.config;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

@ConfigMapping(prefix = "quarkus.http-tus")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface TusBuildTimeConfig {

    /**
     * Whether SSE (Server-Sent Events) endpoints and beans are registered.
     */
    @WithDefault("true")
    boolean sseEnabled();

    /**
     * Whether the authentication filter is registered.
     */
    @WithDefault("false")
    boolean authEnabled();

    /**
     * Whether the rate limit filter is registered.
     */
    @WithDefault("false")
    boolean rateLimitEnabled();

    /**
     * Whether the {@code X-HTTP-Method-Override} filter is registered. Required by the TUS
     * core protocol, so enabled by default; disable it if a proxy in front of the application
     * enforces rules based on the HTTP method.
     */
    @WithDefault("true")
    boolean methodOverrideEnabled();

    /**
     * Whether a readiness check for the upload store is registered when the SmallRye Health extension
     * is present.
     */
    @WithName("health.enabled")
    @WithDefault("true")
    boolean healthEnabled();
}
