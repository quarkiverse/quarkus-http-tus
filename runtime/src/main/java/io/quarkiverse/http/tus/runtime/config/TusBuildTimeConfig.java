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
     * Whether the server streams the progress of uploads with Server-Sent Events, at {@code /tus/events/<id>} and
     * {@code /tus/progress/<id>}.
     */
    @WithDefault("true")
    boolean sseEnabled();

    /**
     * Whether uploads require an authenticated user. The user who creates an upload is then the only
     * one who can access it. Requests without a user get status 401, except OPTIONS.
     */
    @WithDefault("false")
    boolean authEnabled();

    /**
     * Whether the server limits how many POST and PATCH requests each client can send. Behind a proxy,
     * also set {@code quarkus.http.proxy.proxy-address-forwarding} and {@code quarkus.http.proxy.trusted-proxies}. Otherwise
     * all clients share one limit.
     */
    @WithDefault("false")
    boolean rateLimitEnabled();

    /**
     * Whether a client can send a POST with the header {@code X-HTTP-Method-Override} in place of
     * another method. The TUS protocol requires this, because some proxies do not allow PATCH and
     * DELETE. Disable it if your application or a proxy has rules for single HTTP methods.
     */
    @WithDefault("true")
    boolean methodOverrideEnabled();

    /**
     * Whether the readiness check of the application includes the upload store. This needs the
     * SmallRye Health extension.
     */
    @WithName("health.enabled")
    @WithDefault("true")
    boolean healthEnabled();
}
