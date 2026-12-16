package io.quarkiverse.http.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;

/**
 * Two processes on one upload directory would corrupt each other's uploads, so the second one does
 * not start.
 */
public class UploadDirectoryInUseTest {

    private static final Path DIRECTORY = createDirectory();
    private static Process other;

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withEmptyApplication()
            .overrideConfigKey("quarkus.http-tus.store.local.upload-dir", DIRECTORY.toString().replace('\\', '/'))
            .setBeforeAllCustomizer(UploadDirectoryInUseTest::startOtherProcess)
            .setAfterAllCustomizer(() -> other.destroyForcibly())
            .assertException(e -> {
                boolean found = false;
                for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                    found |= String.valueOf(cause.getMessage()).contains("is in use by another process");
                }
                assertTrue(found, "unexpected startup failure: " + e);
            });

    @Test
    public void startupFails() {
        fail("the application started on a directory that another process uses");
    }

    private static Path createDirectory() {
        try {
            return Files.createTempDirectory("http-tus-in-use");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void startOtherProcess() {
        try {
            Path classes = Path.of(UploadDirectoryInUseTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            other = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", classes.toString(), Holder.class.getName(), DIRECTORY.toString()).start();
            assertEquals('L', other.getInputStream().read(), "the other process did not get the lock");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static class Holder {
        public static void main(String[] args) throws Exception {
            try (FileChannel channel = FileChannel.open(Path.of(args[0], ".lock"), StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE)) {
                channel.lock();
                System.out.print("L");
                System.out.flush();
                Thread.sleep(120_000);
            }
        }
    }
}
