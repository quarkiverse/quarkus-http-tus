package io.quarkiverse.http.tus.deployment;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.not;

import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkiverse.http.tus.deployment.ApplicationUploadStoreReplacesDefaultTest.ApplicationStore;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkus.test.QuarkusExtensionTest;
import io.restassured.RestAssured;
import io.smallrye.mutiny.Uni;

/**
 * A store that fails turns the readiness check {@code DOWN}, and the cause stays out of the response.
 */
public class HealthCheckTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(FailingStore.class, ApplicationStore.class)
                    .addClass(ApplicationUploadStoreReplacesDefaultTest.class))
            .overrideConfigKey("quarkus.arc.exclude-types", ApplicationStore.class.getName());

    @Test
    public void downWithoutTheCause() {
        RestAssured.when().get("/q/health/ready")
                .then()
                .statusCode(503)
                .body(containsString("TUS Upload Store"))
                .body(not(containsString("/secret/path")));
    }

    @ApplicationScoped
    public static class FailingStore extends ApplicationStore {
        @Override
        public Uni<Optional<UploadInfo>> findUploadInfo(String id) {
            return Uni.createFrom().failure(new IllegalStateException("cannot read /secret/path"));
        }
    }
}
