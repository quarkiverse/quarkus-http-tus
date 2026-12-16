package io.quarkiverse.http.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.devui.tests.DevUIJsonRPCTest;
import io.quarkus.test.QuarkusDevModeTest;
import tools.jackson.databind.JsonNode;

/**
 * The Dev UI service lives in a module that exists in dev mode only.
 */
public class TusDevUIJsonRpcTest extends DevUIJsonRPCTest {

    @RegisterExtension
    static final QuarkusDevModeTest TEST = new QuarkusDevModeTest().withEmptyApplication();

    public TusDevUIJsonRpcTest() {
        super("quarkus-http-tus");
    }

    @Test
    public void showsTheConfiguration() throws Exception {
        JsonNode config = super.executeJsonRPCMethod("getConfig");
        assertEquals("1.0.0", config.get("version").asString());
        assertEquals(100L * 1024 * 1024 * 1024, config.get("maxSize").asLong());
        assertEquals(24 * 3600, config.get("expirationSeconds").asLong());
    }

    @Test
    public void showsTheStoreImplementation() throws Exception {
        assertEquals("LocalFileUploadStore", super.executeJsonRPCMethod(String.class, "getStoreType"));
    }
}
