package io.quarkiverse.http.tus.deployment;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.not;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;
import io.restassured.RestAssured;

public class HealthCheckDisabledTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.http-tus.health.enabled", "false");

    @Test
    public void noCheckIsRegistered() {
        RestAssured.when().get("/q/health/ready")
                .then()
                .statusCode(200)
                .body(not(containsString("TUS Upload Store")));
    }
}
