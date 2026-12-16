package io.quarkiverse.http.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/** The default directory is inside the one for temporary files, which every user can read. */
@DisabledOnOs(OS.WINDOWS)
public class UploadDirectoryPermissionsTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.http-tus.store.local.upload-dir", newDirectory());

    // The test runs in another class loader than the configuration above, so it cannot use a constant.
    @ConfigProperty(name = "quarkus.http-tus.store.local.upload-dir")
    Path directory;

    @Test
    public void aNewDirectoryIsPrivate() throws IOException {
        assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(directory)));
    }

    private static String newDirectory() {
        try {
            return Files.createTempDirectory("http-tus-permissions").resolve("uploads").toString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
