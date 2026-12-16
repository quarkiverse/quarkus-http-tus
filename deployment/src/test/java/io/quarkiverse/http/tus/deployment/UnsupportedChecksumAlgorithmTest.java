package io.quarkiverse.http.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** The server would advertise the algorithm and then refuse every chunk that uses it. */
public class UnsupportedChecksumAlgorithmTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.http-tus.checksum-algorithms", "sha1,crc32")
            .assertException(e -> {
                boolean found = false;
                for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                    found |= String.valueOf(cause.getMessage()).contains("'crc32'");
                }
                assertTrue(found, "unexpected startup failure: " + e);
            });

    @Test
    public void startupFails() {
        fail("the application started with a checksum algorithm that it cannot compute");
    }
}
