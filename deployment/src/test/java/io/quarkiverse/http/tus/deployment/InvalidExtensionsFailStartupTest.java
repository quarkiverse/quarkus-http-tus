package io.quarkiverse.http.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** A misspelt name would otherwise turn off the extension that was meant. */
public class InvalidExtensionsFailStartupTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.http-tus.extensions", "creation, terminate")
            .assertException(e -> {
                boolean found = false;
                for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                    found |= String.valueOf(cause.getMessage()).contains("'terminate'");
                }
                assertTrue(found, "unexpected startup failure: " + e);
            });

    @Test
    public void startupFails() {
        fail("the application started with an extension that it does not know");
    }
}
