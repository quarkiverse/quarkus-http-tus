package io.quarkiverse.http.tus.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.quarkiverse.http.tus.client.error.TusClientException;
import io.quarkiverse.http.tus.client.error.TusOffsetMismatchException;
import io.quarkiverse.http.tus.client.error.TusProtocolException;
import io.smallrye.mutiny.Multi;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

class TusProtocolClientTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private Vertx vertx;
    private ScriptedTusServer server;
    private TusProtocolClient client;

    @BeforeEach
    void setUp() throws InterruptedException {
        vertx = Vertx.vertx();
        server = new ScriptedTusServer(vertx);
        server.start();
        client = new TusProtocolClient(vertx, TusTarget.builder(server.url()).build());
    }

    @AfterEach
    void tearDown() {
        client.close();
        server.close();
        vertx.close();
    }

    @Test
    void optionsParsesCapabilities() {
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of(
                "Tus-Resumable", "1.0.0", "Tus-Version", "1.0.0",
                "Tus-Extension", "creation,termination,checksum", "Tus-Max-Size", "1073741824",
                "Tus-Checksum-Algorithm", "sha1,md5")));
        var caps = client.options().await().atMost(TIMEOUT);
        assertTrue(caps.supports("checksum"));
        assertEquals(OptionalLong.of(1073741824L), caps.maxSize());
        assertEquals(Set.of("sha1", "md5"), caps.checksumAlgorithms());
        var sent = server.recorded().getFirst();
        assertEquals("OPTIONS", sent.method());
        assertNull(sent.headers().get("Tus-Resumable"), "the protocol exempts OPTIONS");
    }

    @Test
    void optionsAccepts200AsWellAs204() {
        // The spec allows either 200 or 204 for OPTIONS, and tusd answers 200.
        server.enqueue(ScriptedTusServer.Canned.of(200, Map.of(
                "Tus-Resumable", "1.0.0", "Tus-Version", "1.0.0", "Tus-Extension", "creation,termination")));
        var caps = client.options().await().atMost(TIMEOUT);
        assertTrue(caps.supports("termination"));
    }

    @Test
    void createSendsLengthAndMetadataAndResolvesRelativeLocation() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/abc123")));
        var upload = client.create(TusCreateOptions.builder().length(42)
                .metadata(Map.of("filename", "cat.png")).build()).await().atMost(TIMEOUT);
        assertEquals(server.url() + "/abc123", upload.url());
        assertEquals(0, upload.offset());
        assertEquals(42, upload.length());
        var sent = server.recorded().getFirst();
        assertEquals("POST", sent.method());
        assertEquals("42", sent.headers().get("Upload-Length"));
        assertEquals("filename Y2F0LnBuZw==", sent.headers().get("Upload-Metadata"));
    }

    @Test
    void createWithUploadStreamsTheBodyAndReturnsTheOffset() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0",
                "Location", "/tus/abc", "Upload-Offset", "5")));
        var upload = client.create(TusCreateOptions.builder().length(10)
                .body(Multi.createFrom().item(Buffer.buffer("hello")), 5).build()).await().atMost(TIMEOUT);
        assertEquals(5, upload.offset());
        var sent = server.recorded().getFirst();
        assertEquals("application/offset+octet-stream", sent.headers().get("Content-Type"));
        assertEquals("hello", sent.body().toString());
    }

    @Test
    void deferLengthSendsTheDeferHeader() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/x")));
        client.create(TusCreateOptions.builder().deferLength().build()).await().atMost(TIMEOUT);
        assertEquals("1", server.recorded().getFirst().headers().get("Upload-Defer-Length"));
    }

    @Test
    void partialCreateSendsUploadConcatPartial() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/p1")));
        client.create(TusCreateOptions.builder().length(5).partial().build()).await().atMost(TIMEOUT);
        assertEquals("partial", server.recorded().getFirst().headers().get("Upload-Concat"));
    }

    @Test
    void malformedUploadExpiresFailsAsTusProtocolException() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0",
                "Location", "/tus/x", "Upload-Expires", "not-a-valid-date")));
        var uni = client.create(TusCreateOptions.builder().length(1).build());
        assertThrows(TusProtocolException.class, () -> uni.await().atMost(TIMEOUT));
    }

    @Test
    void offsetReadsUploadOffsetFromHead() {
        server.enqueue(ScriptedTusServer.Canned.of(200, Map.of("Tus-Resumable", "1.0.0",
                "Upload-Offset", "17", "Cache-Control", "no-store")));
        assertEquals(17L, client.offset(server.url() + "/abc").await().atMost(TIMEOUT));
        assertEquals("HEAD", server.recorded().getFirst().method());
    }

    @Test
    void patchStreamsAtOffsetAndReturnsTheNewOffset() {
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "10")));
        long newOffset = client.patch(server.url() + "/abc", 5,
                Multi.createFrom().item(Buffer.buffer("hello")),
                TusPatchOptions.builder().contentLength(5).build()).await().atMost(TIMEOUT);
        assertEquals(10L, newOffset);
        var sent = server.recorded().getFirst();
        assertEquals("PATCH", sent.method());
        assertEquals("5", sent.headers().get("Upload-Offset"));
        assertEquals("application/offset+octet-stream", sent.headers().get("Content-Type"));
        assertEquals("5", sent.headers().get("Content-Length"));
        assertEquals("hello", sent.body().toString());
    }

    @Test
    void patchCanCarryChecksumAndDeclaredLength() {
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "5")));
        client.patch(server.url() + "/abc", 0, Multi.createFrom().item(Buffer.buffer("hello")),
                TusPatchOptions.builder().contentLength(5)
                        .checksum("sha1", "qvTGHdzF6KLavt4PO0gs2a6pQ00=")
                        .declareUploadLength(5).build())
                .await().atMost(TIMEOUT);
        var sent = server.recorded().getFirst();
        assertEquals("sha1 qvTGHdzF6KLavt4PO0gs2a6pQ00=", sent.headers().get("Upload-Checksum"));
        assertEquals("5", sent.headers().get("Upload-Length"));
    }

    @Test
    void patchOffsetMismatchIsTyped() {
        server.enqueue(ScriptedTusServer.Canned.of(409, Map.of("Tus-Resumable", "1.0.0")));
        assertThrows(TusOffsetMismatchException.class,
                () -> client.patch(server.url() + "/abc", 3, Multi.createFrom().item(Buffer.buffer("x")),
                        TusPatchOptions.none()).await().atMost(TIMEOUT));
    }

    @Test
    void terminateSendsDelete() {
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0")));
        client.terminate(server.url() + "/abc").await().atMost(TIMEOUT);
        assertEquals("DELETE", server.recorded().getFirst().method());
    }

    @Test
    void concatenateJoinsPartialUrlsSpaceSeparated() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/final1")));
        var fin = client.concatenate(List.of(server.url() + "/p1", server.url() + "/p2"),
                TusCreateOptions.builder().build()).await().atMost(TIMEOUT);
        var sent = server.recorded().getFirst();
        assertEquals("final;" + server.url() + "/p1 " + server.url() + "/p2",
                sent.headers().get("Upload-Concat"));
        assertNull(sent.headers().get("Upload-Length")); // spec: final creation has no Upload-Length
    }

    @Test
    void httpClientOptionsHookConfiguresTheUnderlyingVertxClient() {
        // The hook is what lets a deployment behind a private CA or an egress proxy configure TLS
        // trust or a proxy on the Vert.x HttpClient. Observable end to end via a setting that
        // changes the wire: decompression support makes Vert.x send Accept-Encoding.
        client.close();
        var seen = new java.util.concurrent.atomic.AtomicReference<io.vertx.core.http.HttpClientOptions>();
        client = new TusProtocolClient(vertx, TusTarget.builder(server.url())
                .httpClientOptions((opts, pool) -> {
                    seen.set(opts);
                    opts.setDecompressionSupported(true);
                })
                .build());
        server.enqueue(ScriptedTusServer.Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "0")));
        client.offset(server.url() + "/abc").await().atMost(TIMEOUT);
        assertTrue(seen.get() != null, "the hook must be handed the HttpClientOptions the client is built from");
        assertTrue(server.recorded().getFirst().headers().contains("Accept-Encoding"),
                "a setting made through the hook must reach the wire");
    }

    /** Every row of the mapping table, exercised through a real HTTP exchange. */
    @ParameterizedTest
    @CsvSource({ "404,TusUploadNotFoundException", "410,TusUploadNotFoundException",
            "412,TusVersionMismatchException", "413,TusPayloadTooLargeException",
            "423,TusUploadLockedException", "460,TusChecksumMismatchException", "500,TusServerErrorException",
            "503,TusServerErrorException" })
    void errorStatusesAreTyped(int status, String exceptionSimpleName) {
        server.enqueue(ScriptedTusServer.Canned.of(status, Map.of("Tus-Resumable", "1.0.0")));
        var failure = assertThrows(TusClientException.class,
                () -> client.offset(server.url() + "/abc").await().atMost(TIMEOUT));
        assertEquals(exceptionSimpleName, failure.getClass().getSimpleName());
    }

    @Test
    void offsetAccepts204AsWellAs200() {
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "17")));
        assertEquals(17L, client.offset(server.url() + "/abc").await().atMost(TIMEOUT));
    }

    @Test
    void requestsWithoutABodySaySo() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/x")));
        client.create(TusCreateOptions.builder().length(5).build()).await().atMost(TIMEOUT);
        assertEquals("0", server.recorded().getFirst().headers().get("Content-Length"));
    }

    @Test
    void anEmptyBodyIsAllowed() {
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/x")));
        client.create(TusCreateOptions.builder().length(5).body(Multi.createFrom().empty(), 0).build())
                .await().atMost(TIMEOUT);
        assertEquals(0, server.recorded().getFirst().body().length());
    }

    @Test
    void sameOriginWorksWithHostNamesThatJavaDoesNotParse() {
        assertTrue(TusProtocolClient.sameOrigin("http://my_server:8080/tus", "http://my_server:8080/tus/1"));
        assertFalse(TusProtocolClient.sameOrigin("http://my_server:8080/tus", "http://other_server:8080/tus/1"));
        assertFalse(TusProtocolClient.sameOrigin("http://my_server:8080/tus", "http://localhost:8080/tus/1"));
    }

    @Test
    void aHeaderThatHttpDoesNotAllowFailsWithoutItsValueAndWithoutAConnection() {
        client.close();
        client = new TusProtocolClient(vertx, TusTarget.builder(server.url()).maxPoolSize(1)
                .customizer((method, url, headers) -> {
                    if (!"OPTIONS".equals(method)) {
                        headers.set("Authorization", "Bearer secret\n");
                    }
                }).build());
        for (int i = 0; i < 3; i++) {
            TusClientException e = assertThrows(TusClientException.class,
                    () -> client.offset(server.url() + "/abc").await().atMost(TIMEOUT));
            assertTrue(e.getMessage().contains("Authorization"), e.getMessage());
            for (Throwable t = e; t != null; t = t.getCause()) {
                assertFalse(String.valueOf(t.getMessage()).contains("secret"), "the credential is in the message");
            }
        }
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Version", "1.0.0")));
        client.options().await().atMost(TIMEOUT); // the only connection of the pool is free
    }

    @Test
    void readsRetryAfterAsSecondsOrAsADate() {
        assertEquals(Duration.ofSeconds(7), TusProtocolClient.parseRetryAfter(" 7 "));
        assertEquals(Duration.ZERO, TusProtocolClient.parseRetryAfter("-7"));
        assertEquals(Duration.ZERO, TusProtocolClient.parseRetryAfter("Wed, 21 Oct 2015 07:28:00 GMT"));
        Duration future = TusProtocolClient.parseRetryAfter(java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME
                .format(java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).plusMinutes(5)));
        assertTrue(future.compareTo(Duration.ofMinutes(4)) > 0 && future.compareTo(Duration.ofMinutes(5)) <= 0);
        assertNull(TusProtocolClient.parseRetryAfter("soon"));
        assertNull(TusProtocolClient.parseRetryAfter(null));
    }

    /** Credentials go only to the origin that the application has chosen. */
    @Test
    void anOriginIsSchemeHostAndPort() {
        assertTrue(TusProtocolClient.sameOrigin("https://example.com/tus", "HTTPS://EXAMPLE.com:443/other"));
        assertTrue(TusProtocolClient.sameOrigin("http://example.com:80/tus", "http://example.com/tus/a"));
        assertFalse(TusProtocolClient.sameOrigin("https://example.com/tus", "http://example.com/tus"));
        assertFalse(TusProtocolClient.sameOrigin("https://example.com/tus", "https://example.org/tus"));
        assertFalse(TusProtocolClient.sameOrigin("https://example.com/tus", "https://example.com:8443/tus"));
    }

    @Test
    void anOriginMayHaveAHostNameThatJavaDoesNotParse() {
        assertTrue(TusProtocolClient.sameOrigin("http://my_host:81/tus", "http://MY_HOST:81/tus/a"));
        assertFalse(TusProtocolClient.sameOrigin("http://my_host:81/tus", "http://my_host:82/tus"));
        assertFalse(TusProtocolClient.sameOrigin("http://my_host/tus", "https://my_host/tus"));
        assertFalse(TusProtocolClient.sameOrigin("http://my_host/tus", "http://example.com/tus"));
        assertFalse(TusProtocolClient.sameOrigin("http://example.com/tus", "http://my_host/tus"));
    }

    @Test
    void resolvesALocationAgainstAUrlWithoutAPath() {
        assertEquals("http://example.com/files/a", TusProtocolClient.resolveLocation("http://example.com", "files/a"));
    }

    /** Over HTTP/2, only the stream of the failed request ends. The connection stays for the others. */
    @Test
    void aFailedBodyOverHttp2LeavesTheConnectionOpen() {
        client.close();
        client = new TusProtocolClient(vertx, TusTarget.builder(server.url()).requestTimeout(TIMEOUT)
                .httpClientOptions((options, pool) -> options
                        .setProtocolVersion(io.vertx.core.http.HttpVersion.HTTP_2)
                        .setHttp2ClearTextUpgrade(false))
                .build());
        server.handle("HEAD", "/tus/u1", r -> ScriptedTusServer.Canned.of(200, Map.of("Upload-Offset", "3")));
        Multi<Buffer> broken = Multi.createBy().concatenating().streams(Multi.createFrom().item(Buffer.buffer("abc")),
                Multi.createFrom().failure(new IllegalStateException("disk")));

        var e = assertThrows(IllegalStateException.class, () -> client.patch(server.url() + "/u1", 0, broken,
                TusPatchOptions.builder().contentLength(10).build()).await().atMost(TIMEOUT));
        assertEquals("disk", e.getMessage());
        assertEquals(3, client.offset(server.url() + "/u1").await().atMost(TIMEOUT));
    }
}
