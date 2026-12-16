package io.quarkiverse.http.tus.runtime.health;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.Readiness;
import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.spi.UploadStore;

@Readiness
@ApplicationScoped
public class TusHealthCheck implements HealthCheck {

    private static final Logger LOG = Logger.getLogger(TusHealthCheck.class);

    @Inject
    UploadStore uploadStore;

    @Override
    public HealthCheckResponse call() {
        try {
            uploadStore.findUploadInfo("00000000-0000-0000-0000-000000000000").await().atMost(java.time.Duration.ofSeconds(5));
            return HealthCheckResponse.named("TUS Upload Store").up().build();
        } catch (Exception e) {
            // Logged, not returned: the message can name internal paths, and the endpoint is often public.
            LOG.warn("The TUS upload store is not ready", e);
            return HealthCheckResponse.named("TUS Upload Store").down().build();
        }
    }
}
