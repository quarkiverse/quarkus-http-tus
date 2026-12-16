package io.quarkiverse.http.tus.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.quarkiverse.http.tus.client.ScriptedTusServer.Canned;
import io.quarkiverse.http.tus.client.error.TusCapabilityException;
import io.quarkiverse.http.tus.client.error.TusClientException;
import io.quarkiverse.http.tus.client.error.TusPayloadTooLargeException;
import io.quarkiverse.http.tus.client.error.TusProtocolException;
import io.quarkiverse.http.tus.client.source.UploadSource;
import io.smallrye.mutiny.Multi;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/** What the client refuses: a request that cannot work, and an answer that cannot be true. */
class TusClientRefusalTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private Vertx vertx;
    private ScriptedTusServer server;
    private TusClient client;

    @BeforeEach
    void start() throws Exception {
        vertx = Vertx.vertx();
        server = new ScriptedTusServer(vertx);
        server.start();
        client = TusClient.create(vertx, TusClientOptions.builder(server.url())
                .retryBackoff(Duration.ofMillis(1)).maxRetries(2).maxPoolSize(4).build());
        capabilities("creation,creation-defer-length,concatenation,checksum", "Tus-Checksum-Algorithm", "sha1");
        server.handle("POST", "/tus", r -> answer(201, "Location", "/tus/u1"));
        server.handle("PATCH", "/tus/u1", r -> answer(204, "Upload-Offset",
                String.valueOf(Integer.parseInt(r.headers().get("Upload-Offset")) + r.body().length())));
    }

    @AfterEach
    void stop() {
        client.close();
        server.close();
        vertx.close().toCompletionStage().toCompletableFuture().join();
    }

    private static Canned answer(int status, String... headers) {
        Map<String, String> all = new HashMap<>(Map.of("Tus-Resumable", "1.0.0"));
        for (int i = 0; i < headers.length; i += 2) {
            all.put(headers[i], headers[i + 1]);
        }
        return Canned.of(status, all);
    }

    private void capabilities(String extensions, String... headers) {
        List<String> all = new ArrayList<>(List.of("Tus-Version", "1.0.0", "Tus-Extension", extensions));
        all.addAll(List.of(headers));
        server.handle("OPTIONS", "/tus", r -> answer(204, all.toArray(String[]::new)));
    }

    /** Can be read again, unlike a one-shot source. */
    private static UploadSource source(String text, long length) {
        Buffer data = Buffer.buffer(text);
        return new UploadSource() {
            @Override
            public long length() {
                return length;
            }

            @Override
            public Multi<Buffer> slice(long fromOffset) {
                return Multi.createFrom().item(data.getBuffer((int) fromOffset, data.length()));
            }
        };
    }

    private static UploadSource oneShot(String text, long length) {
        return UploadSource.oneShot(Multi.createFrom().item(Buffer.buffer(text)), length);
    }

    private <T extends Throwable> T uploadFails(Class<T> type, TusUploadRequest.Builder request) {
        return assertThrows(type, () -> client.upload(request.build()).await().atMost(TIMEOUT));
    }

    private long requests(String method) {
        return server.recorded().stream().filter(r -> r.method().equals(method)).count();
    }

    // ---------- Requests that cannot work ----------

    @Test
    void aSourceThatCannotBeReadAgainHasNoPartsAndNoChecksums() {
        uploadFails(TusClientException.class, TusUploadRequest.builder(oneShot("hello", 5)).parallelism(2));
        uploadFails(TusClientException.class, TusUploadRequest.builder(oneShot("hello", 5)).checksumAlgorithm("sha1"));
        assertEquals(0, server.recorded().size());
    }

    @Test
    void anUnknownLengthAllowsNoPartsAndNoChecksums() {
        uploadFails(TusClientException.class, TusUploadRequest.builder(source("hello", -1)).parallelism(2));
        uploadFails(TusClientException.class, TusUploadRequest.builder(source("hello", -1)).checksumAlgorithm("sha1"));
        assertEquals(0, server.recorded().size());
    }

    @Test
    void refusesAChecksumAlgorithmThatItDoesNotHave() {
        var e = uploadFails(TusCapabilityException.class,
                TusUploadRequest.builder(source("hello", 5)).checksumAlgorithm("crc32"));
        assertEquals("checksum", e.missingExtension());
        assertEquals(0, server.recorded().size());
    }

    /** Without this, the client would find out after it has created an upload that nobody completes. */
    @Test
    void createsNothingIfTheServerLacksAnExtension() {
        assertEquals("checksum", uploadFails(TusCapabilityException.class,
                TusUploadRequest.builder(source("hello", 5)).checksumAlgorithm("sha256")).missingExtension());

        client.close();
        client = TusClient.create(vertx, TusClientOptions.builder(server.url()).build());
        capabilities("creation");
        assertEquals("checksum", uploadFails(TusCapabilityException.class,
                TusUploadRequest.builder(source("hello", 5)).checksumAlgorithm("sha1")).missingExtension());
        assertEquals("concatenation", uploadFails(TusCapabilityException.class,
                TusUploadRequest.builder(source("hello", 5)).parallelism(2)).missingExtension());
        assertEquals("creation-defer-length", uploadFails(TusCapabilityException.class,
                TusUploadRequest.builder(oneShot("hello", -1))).missingExtension());
        assertEquals(0, requests("POST"));
    }

    @Test
    void createsNothingThatTheServerWouldNotAccept() {
        capabilities("creation", "Tus-Max-Size", "4");
        uploadFails(TusPayloadTooLargeException.class, TusUploadRequest.builder(source("hello", 5)));
        assertEquals(0, requests("POST"));
    }

    @Test
    void aMaximumSizeOfZeroIsNoLimit() {
        capabilities("creation", "Tus-Max-Size", "0");
        assertEquals(5, client.upload(TusUploadRequest.builder(source("hello", 5)).build())
                .await().atMost(TIMEOUT).bytesUploaded());
    }

    // ---------- Answers that cannot be true ----------

    @ParameterizedTest
    @ValueSource(strings = { "0", "-1", "6" })
    void refusesAnOffsetThatDoesNotFitTheBytesItSent(String offset) {
        server.handle("PATCH", "/tus/u1", r -> answer(204, "Upload-Offset", offset));
        uploadFails(TusProtocolException.class, TusUploadRequest.builder(source("hello", 5)));
        uploadFails(TusProtocolException.class, TusUploadRequest.builder(oneShot("hello", 5)));
        assertEquals(2, requests("PATCH"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "-1", "6" })
    void refusesToContinueOutsideOfTheUpload(String offset) {
        server.handle("PATCH", "/tus/u1", r -> answer(500));
        server.handle("HEAD", "/tus/u1", r -> answer(200, "Upload-Offset", offset));
        uploadFails(TusProtocolException.class, TusUploadRequest.builder(source("hello", 5)));
        assertEquals(1, requests("PATCH"));
    }

    @Test
    void refusesAnswersWithoutWhatTheProtocolRequires() {
        TusProtocolClient protocol = client.protocol();
        server.handle("HEAD", "/tus/u1", r -> answer(200));
        assertThrows(TusProtocolException.class,
                () -> protocol.offset(server.url() + "/u1").await().atMost(TIMEOUT));
        server.handle("HEAD", "/tus/u1", r -> answer(200, "Upload-Offset", "five"));
        assertThrows(TusProtocolException.class,
                () -> protocol.offset(server.url() + "/u1").await().atMost(TIMEOUT));

        TusCreateOptions options = TusCreateOptions.builder().length(5).build();
        server.handle("POST", "/tus", r -> answer(201));
        assertThrows(TusProtocolException.class, () -> protocol.create(options).await().atMost(TIMEOUT));
        server.handle("POST", "/tus", r -> answer(201, "Location", "http://[bad"));
        assertThrows(TusProtocolException.class, () -> protocol.create(options).await().atMost(TIMEOUT));
    }

    // ---------- Failures on the way ----------

    @Test
    void aSourceShorterThanItsLengthIsAFailure() {
        var e = uploadFails(TusClientException.class, TusUploadRequest.builder(oneShot("hel", 5)));
        assertTrue(e.getMessage().contains("3 bytes, but declared 5"), e.getMessage());
    }

    @Test
    void retriesNoFailedChunkOfASourceThatCannotBeReadAgain() {
        server.handle("PATCH", "/tus/u1", r -> answer(500));
        uploadFails(TusClientException.class, TusUploadRequest.builder(oneShot("hello", 5)));
        assertEquals(1, requests("PATCH"));
        assertEquals(0, requests("HEAD"));
    }

    @Test
    void givesUpAfterTheLastRetry() {
        server.handle("PATCH", "/tus/u1", r -> answer(503));
        server.handle("HEAD", "/tus/u1", r -> answer(503));
        uploadFails(TusClientException.class, TusUploadRequest.builder(source("hello", 5)));
        assertEquals(1, requests("PATCH"));
        assertEquals(2, requests("HEAD"), "one for each retry");
    }

    /** The answer to the first attempt may have been lost after the server joined the parts. */
    @Test
    void saysThatThePartsMayHaveBeenJoined() {
        server.handle("POST", "/tus", r -> {
            if (!String.valueOf(r.headers().get("Upload-Concat")).startsWith("final")) {
                return answer(201, "Location", "/tus/u1");
            }
            long joins = server.recorded().stream()
                    .filter(q -> String.valueOf(q.headers().get("Upload-Concat")).startsWith("final")).count();
            return answer(joins == 1 ? 500 : 400);
        });
        var e = uploadFails(TusClientException.class, TusUploadRequest.builder(source("helloworld", 10)).parallelism(2));
        assertTrue(e.getMessage().contains("may have been joined"), e.getMessage());
        assertInstanceOf(TusClientException.class, e.getCause());
    }

    // ---------- Progress and timeouts ----------

    @Test
    void thePartsOfAParallelUploadReportOneProgress() {
        List<Long> reported = Collections.synchronizedList(new ArrayList<>());
        client.upload(TusUploadRequest.builder(source("helloworld", 10)).parallelism(2).chunkSize(2)
                .metadata(Map.of("filename", "a.txt"))
                .onProgress(progress -> reported.add(progress.bytesSent())).build()).await().atMost(TIMEOUT);

        assertEquals(reported.stream().sorted().toList(), reported);
        assertEquals(10, reported.getLast());
        var join = server.recorded().getLast();
        assertTrue(join.headers().get("Upload-Concat").startsWith("final;"));
        assertEquals("filename YS50eHQ=", join.headers().get("Upload-Metadata"));
    }

    @Test
    void aRequestEndsAfterItsTimeout() throws Exception {
        client.close();
        var silent = vertx.createHttpServer().requestHandler(request -> {
        });
        int port = silent.listen(0, "localhost").toCompletionStage().toCompletableFuture().get().actualPort();
        client = TusClient.create(vertx, TusClientOptions.builder("http://localhost:" + port + "/tus")
                .requestTimeout(Duration.ofMillis(200)).maxRetries(0).build());
        assertThrows(TimeoutException.class, () -> {
            try {
                client.protocol().options().await().atMost(TIMEOUT);
            } catch (java.util.concurrent.CompletionException e) {
                throw e.getCause();
            }
        });
    }
}
