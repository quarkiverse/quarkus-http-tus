package io.quarkiverse.http.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/**
 * The local store checks its configuration when it starts. That must happen at application
 * startup, not lazily on the first request.
 */
public class InvalidStoreConfigFailsStartupTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .overrideConfigKey("quarkus.http-tus.lock-timeout", "-1S")
            .assertException(e -> {
                Throwable cause = e;
                boolean found = false;
                while (cause != null) {
                    found |= String.valueOf(cause.getMessage()).contains("quarkus.http-tus.lock-timeout ");
                    cause = cause.getCause();
                }
                assertTrue(found, "unexpected startup failure: " + e);
            });

    @Test
    public void startupFails() {
        fail("the application started with an invalid configuration");
    }
}
