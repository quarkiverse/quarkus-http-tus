package io.quarkiverse.http.tus.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.client.ScriptedTusServer.Canned;
import io.quarkiverse.http.tus.client.error.TusPayloadTooLargeException;
import io.quarkiverse.http.tus.client.error.TusProtocolException;
import io.quarkiverse.http.tus.client.error.TusServerErrorException;
import io.quarkiverse.http.tus.client.model.TusUploadProgress;
import io.quarkiverse.http.tus.client.source.UploadSource;
import io.smallrye.mutiny.Multi;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClientAgent;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.net.NetServer;

/** What the client does when servers, networks and callers misbehave. */
class TusClientRobustnessTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private Vertx vertx;
    private ScriptedTusServer server;
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @BeforeEach
    void start() throws Exception {
        vertx = Vertx.vertx();
        server = new ScriptedTusServer(vertx);
        server.start();
    }

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        server.close();
        vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private TusClient client(TusClientOptions.Builder options) {
        TusClient client = TusClient.create(vertx, options.build());
        closeables.add(client::close);
        return client;
    }

    private TusClientOptions.Builder options() {
        return TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10));
    }

    private static Canned answer(int status, String... headers) {
        Map<String, String> all = new java.util.HashMap<>(Map.of("Tus-Resumable", "1.0.0"));
        for (int i = 0; i < headers.length; i += 2) {
            all.put(headers[i], headers[i + 1]);
        }
        return Canned.of(status, all);
    }

    private static Canned capabilities(String... headers) {
        String[] all = new String[headers.length + 4];
        all[0] = "Tus-Version";
        all[1] = "1.0.0";
        all[2] = "Tus-Extension";
        all[3] = "creation,creation-defer-length,concatenation";
        System.arraycopy(headers, 0, all, 4, headers.length);
        return answer(204, all);
    }

    private static UploadSource source(String text) {
        Buffer data = Buffer.buffer(text);
        return new UploadSource() {
            @Override
            public long length() {
                return data.length();
            }

            @Override
            public Multi<Buffer> slice(long fromOffset) {
                return Multi.createFrom().item(data.getBuffer((int) fromOffset, data.length()));
            }
        };
    }

    private long requests(String method) {
        return server.recorded().stream().filter(r -> r.method().equals(method)).count();
    }

    @Test
    void credentialsAreNotSentToAnotherHost() throws Exception {
        ScriptedTusServer other = new ScriptedTusServer(vertx);
        other.start();
        closeables.add(other);
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", other.url() + "/u1"));
        other.enqueue(answer(204, "Upload-Offset", "5"));

        client(options().customizer((method, url, headers) -> headers.set("Authorization", "Bearer secret")))
                .upload(TusUploadRequest.builder(source("hello")).build()).await().atMost(TIMEOUT);

        assertEquals("Bearer secret", server.recorded().get(0).headers().get("Authorization"));
        assertEquals(1, other.recorded().size());
        assertNull(other.recorded().get(0).headers().get("Authorization"), "the token went to another host");
    }

    @Test
    void aFailedPatchReleasesTheSource() throws Exception {
        NetServer dropping = vertx.createNetServer().connectHandler(socket -> {
            AtomicInteger received = new AtomicInteger();
            socket.handler(buffer -> {
                if (received.addAndGet(buffer.length()) > 256 * 1024) {
                    socket.close();
                }
            });
        });
        int port = dropping.listen(0, "localhost").toCompletionStage().toCompletableFuture()
                .get(5, TimeUnit.SECONDS).actualPort();
        CountDownLatch released = new CountDownLatch(1);
        Multi<Buffer> body = Multi.createBy().repeating().supplier(() -> Buffer.buffer(new byte[64 * 1024])).indefinitely()
                .onTermination().invoke(released::countDown);
        long length = 100L * 1024 * 1024;

        TusProtocolClient protocol = client(options()).protocol();
        assertThrows(Exception.class, () -> protocol.patch("http://localhost:" + port + "/tus/u1", 0,
                BufferLimiter.limit(body, length), TusPatchOptions.builder().contentLength(length).build())
                .await().atMost(TIMEOUT));

        assertTrue(released.await(5, TimeUnit.SECONDS), "the source stays open after its PATCH failed");
    }

    @Test
    void cancelledRequestsDoNotUseUpTheConnectionPool() throws Exception {
        ConcurrentLinkedQueue<HttpServerRequest> held = new ConcurrentLinkedQueue<>();
        AtomicInteger seen = new AtomicInteger();
        HttpServer holding = vertx.createHttpServer().requestHandler(request -> {
            if (seen.incrementAndGet() <= 5) {
                held.add(request);
            } else {
                request.response().setStatusCode(204).end();
            }
        });
        int port = holding.listen(0, "localhost").toCompletionStage().toCompletableFuture()
                .get(5, TimeUnit.SECONDS).actualPort();
        TusProtocolClient protocol = client(TusClientOptions.builder("http://localhost:" + port + "/tus")).protocol();

        for (int i = 0; i < 5; i++) {
            protocol.options().subscribe().with(ok -> {
            }, failure -> {
            });
        }
        long deadline = System.currentTimeMillis() + 5_000;
        while (held.size() < 5 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        for (int i = 0; i < 5; i++) {
            protocol.options().subscribe().with(ok -> {
            }).cancel();
        }
        held.forEach(request -> request.response().setStatusCode(204).end());

        protocol.options().await().atMost(Duration.ofSeconds(5));
    }

    @Test
    void theConnectionPoolIsAsLargeAsTheParallelism() {
        int parallelism = 8;
        AtomicInteger current = new AtomicInteger();
        AtomicInteger highest = new AtomicInteger();
        HttpServer counting = vertx.createHttpServer().requestHandler(request -> request.bodyHandler(body -> {
            var response = request.response().putHeader("Tus-Resumable", "1.0.0");
            switch (request.method().name()) {
                case "OPTIONS" ->
                    response.putHeader("Tus-Version", "1.0.0").putHeader("Tus-Extension", "creation,concatenation")
                            .setStatusCode(204).end();
                case "POST" -> response.putHeader("Location", "/tus/u").setStatusCode(201).end();
                default -> {
                    highest.accumulateAndGet(current.incrementAndGet(), Math::max);
                    vertx.setTimer(500, t -> {
                        current.decrementAndGet();
                        response.putHeader("Upload-Offset", "1").setStatusCode(204).end();
                    });
                }
            }
        }));
        int port = io.smallrye.mutiny.Uni.createFrom().completionStage(holdingPort(counting)).await().atMost(TIMEOUT);

        client(TusClientOptions.builder("http://localhost:" + port + "/tus").parallelism(parallelism))
                .upload(TusUploadRequest.builder(source("12345678")).build()).await().atMost(TIMEOUT);

        assertEquals(parallelism, highest.get());
    }

    private static CompletableFuture<Integer> holdingPort(HttpServer server) {
        return server.listen(0, "localhost").map(HttpServer::actualPort).toCompletionStage().toCompletableFuture();
    }

    @Test
    void aOneShotUploadResendsWhatTheServerDidNotAccept() {
        StringBuilder stored = new StringBuilder();
        server.handle("OPTIONS", "/tus", r -> capabilities());
        server.handle("POST", "/tus", r -> answer(201, "Location", "/tus/u1"));
        server.handle("PATCH", "/tus/u1", r -> {
            assertEquals(String.valueOf(stored.length()), r.headers().get("Upload-Offset"));
            String body = r.body().toString();
            stored.append(stored.isEmpty() ? body.substring(0, 2) : body);
            return answer(204, "Upload-Offset", String.valueOf(stored.length()));
        });

        var result = client(options()).upload(TusUploadRequest.builder(
                UploadSource.oneShot(Multi.createFrom().item(Buffer.buffer("abcdefgh")), -1)).chunkSize(4).build())
                .await().atMost(TIMEOUT);

        assertEquals("abcdefgh", stored.toString());
        assertEquals(8, result.bytesUploaded());
    }

    @Test
    void retryingTheUploadAlsoRetriesTheCapabilities() {
        server.enqueue(answer(503));
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(204, "Upload-Offset", "5"));

        client(options()).upload(TusUploadRequest.builder(source("hello")).build())
                .onFailure().retry().atMost(2)
                .await().atMost(TIMEOUT);
    }

    @Test
    void aZeroBackoffRetriesAtOnce() {
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(500));
        server.enqueue(answer(200, "Upload-Offset", "0"));
        server.enqueue(answer(204, "Upload-Offset", "5"));

        client(options().retryBackoff(Duration.ZERO)).upload(TusUploadRequest.builder(source("hello")).build())
                .await().atMost(TIMEOUT);
    }

    @Test
    void negativeRetrySettingsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> options().retryBackoff(Duration.ofSeconds(-1)).build());
        assertThrows(IllegalArgumentException.class, () -> options().retryBackoffMax(Duration.ofSeconds(-1)).build());
        assertThrows(IllegalArgumentException.class, () -> options().maxRetries(-1).build());
        assertThrows(IllegalArgumentException.class, () -> options().parallelism(0).build());
    }

    @Test
    void invalidMetadataFailsBeforeAnythingIsSent() {
        assertThrows(IllegalArgumentException.class,
                () -> client(options()).upload(TusUploadRequest.builder(source("hello")).parallelism(2)
                        .metadata(Map.of("bad key", "x")).build()).await().atMost(TIMEOUT));
        assertEquals(0, server.recorded().size());
    }

    @Test
    void anUploadAboveTheServersMaximumIsNotStarted() {
        server.handle("OPTIONS", "/tus", r -> capabilities("Tus-Max-Size", "4"));
        for (int parallelism : new int[] { 1, 2 }) {
            assertThrows(TusPayloadTooLargeException.class, () -> client(options()).upload(
                    TusUploadRequest.builder(source("hello")).parallelism(parallelism).build()).await().atMost(TIMEOUT));
        }
        assertEquals(0, requests("POST"));
    }

    @Test
    void theClientWaitsWhenTheServerLimitsItsRate() {
        server.enqueue(capabilities());
        server.enqueue(answer(429, "Retry-After", "1"));
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(429, "Retry-After", "1"));
        server.enqueue(answer(200, "Upload-Offset", "0"));
        server.enqueue(answer(204, "Upload-Offset", "5"));

        long start = System.nanoTime();
        client(options()).upload(TusUploadRequest.builder(source("hello")).build()).await().atMost(TIMEOUT);
        assertTrue(Duration.ofNanos(System.nanoTime() - start).toMillis() >= 1_900, "Retry-After was not honoured");
    }

    @Test
    void theFinalConcatenationIsRetried() {
        AtomicInteger finals = new AtomicInteger();
        server.handle("OPTIONS", "/tus", r -> capabilities());
        server.handle("POST", "/tus", r -> r.headers().get("Upload-Concat").equals("partial")
                ? answer(201, "Location", "/tus/u1")
                : finals.incrementAndGet() == 1 ? answer(503) : answer(201, "Location", "/tus/final"));
        server.handle("PATCH", "/tus/u1", r -> answer(204, "Upload-Offset", String.valueOf(r.body().length())));

        var result = client(options()).upload(TusUploadRequest.builder(source("12345678")).parallelism(2).build())
                .await().atMost(TIMEOUT);
        assertTrue(result.url().endsWith("/tus/final"));
    }

    @Test
    void aMalformedOffsetIsAProtocolErrorAndNotRetried() {
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(204, "Upload-Offset", "five"));
        assertThrows(TusProtocolException.class, () -> client(options())
                .upload(TusUploadRequest.builder(source("hello")).build()).await().atMost(TIMEOUT));
        assertEquals(0, requests("HEAD"));
    }

    @Test
    void progressReachesTheEndWhenOnlyTheLastResponseWasLost() {
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(500));
        server.enqueue(answer(200, "Upload-Offset", "5"));
        List<TusUploadProgress> progress = new ArrayList<>();
        client(options()).upload(TusUploadRequest.builder(source("hello")).onProgress(progress::add).build())
                .await().atMost(TIMEOUT);
        assertFalse(progress.isEmpty());
        assertEquals(5, progress.getLast().bytesSent());
    }

    /** The source completes on another thread than the one that handles the PATCH responses. */
    @Test
    void aOneShotUploadAlwaysNoticesTheEndOfItsSource() {
        server.handle("OPTIONS", "/tus", r -> capabilities());
        server.handle("POST", "/tus", r -> answer(201, "Location", "/tus/u1"));
        server.handle("PATCH", "/tus/u1", r -> answer(204, "Upload-Offset",
                String.valueOf(Integer.parseInt(r.headers().get("Upload-Offset")) + r.body().length())));
        TusClient client = client(options());
        for (int i = 0; i < 500; i++) {
            Multi<Buffer> source = Multi.createFrom().<Buffer> emitter(emitter -> new Thread(() -> {
                emitter.emit(Buffer.buffer("abcd"));
                Thread.onSpinWait();
                emitter.complete();
            }).start());
            client.upload(TusUploadRequest.builder(UploadSource.oneShot(source, -1)).chunkSize(4).build())
                    .await().atMost(TIMEOUT);
        }
    }

    /** The thread that sends a request may be slower than the server that answers it. */
    @Test
    void aResponseMayBeOverBeforeTheSenderContinues() {
        server.handle("PATCH", "/tus/u1", r -> answer(204, "Upload-Offset", "4"));
        TusProtocolClient client = new TusProtocolClient(withSlowSender(vertx), TusTarget.builder(server.url()).build());
        closeables.add(client::close);

        assertEquals(4, client.patch(server.url() + "/u1", 0, Multi.createFrom().item(Buffer.buffer("abcd")),
                TusPatchOptions.builder().build()).await().atMost(TIMEOUT));
    }

    /** The calling thread sends the requests of its HTTP clients, and then pauses. */
    private static Vertx withSlowSender(Vertx vertx) {
        UnaryOperator<Object> pause = response -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return response;
        };
        // Unlike the future of Vert.x, a succeeded future runs its listeners on the calling thread.
        UnaryOperator<Object> open = opening -> Future.succeededFuture(intercept(HttpClientRequest.class,
                (HttpClientRequest) ((Future<?>) opening).toCompletionStage().toCompletableFuture().join(), "send", pause));
        return intercept(Vertx.class, vertx, "createHttpClient", httpClient -> intercept(HttpClientAgent.class,
                (HttpClientAgent) httpClient, "request", open));
    }

    private static <T> T intercept(Class<T> type, T delegate, String methodName, UnaryOperator<Object> onResult) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
            Object result = method.invoke(delegate, args);
            return method.getName().equals(methodName) ? onResult.apply(result) : result;
        }));
    }

    @Test
    void anUploadResumesWhenTheServerStopsAnswering() throws Exception {
        AtomicInteger patches = new AtomicInteger();
        HttpServer stalling = vertx.createHttpServer().requestHandler(request -> request.bodyHandler(body -> {
            var response = request.response().putHeader("Tus-Resumable", "1.0.0");
            switch (request.method().name()) {
                case "OPTIONS" -> response.putHeader("Tus-Version", "1.0.0").putHeader("Tus-Extension", "creation")
                        .setStatusCode(204).end();
                case "POST" -> response.putHeader("Location", "/tus/u").setStatusCode(201).end();
                case "HEAD" -> response.putHeader("Upload-Offset", "0").setStatusCode(200).end();
                default -> {
                    if (patches.incrementAndGet() > 1) {
                        response.putHeader("Upload-Offset", "5").setStatusCode(204).end();
                    }
                }
            }
        }));
        int port = holdingPort(stalling).get(5, TimeUnit.SECONDS);

        client(TusClientOptions.builder("http://localhost:" + port + "/tus").idleTimeout(Duration.ofMillis(500))
                .retryBackoff(Duration.ofMillis(10)))
                .upload(TusUploadRequest.builder(source("hello")).build()).await().atMost(TIMEOUT);
        assertEquals(2, patches.get());
    }

    @Test
    void cancellingAnUploadReleasesTheSourceWhileTheServerStalls() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        NetServer silent = vertx.createNetServer().connectHandler(socket -> {
            socket.pause();
            received.countDown();
        });
        int port = silent.listen(0, "localhost").toCompletionStage().toCompletableFuture()
                .get(5, TimeUnit.SECONDS).actualPort();
        CountDownLatch released = new CountDownLatch(1);
        Multi<Buffer> body = Multi.createBy().repeating().supplier(() -> Buffer.buffer(new byte[64 * 1024])).indefinitely()
                .onTermination().invoke(released::countDown);
        long length = 100L * 1024 * 1024;

        var upload = client(options().idleTimeout(Duration.ofSeconds(1))).protocol()
                .patch("http://localhost:" + port + "/tus/u1", 0,
                        BufferLimiter.limit(body, length), TusPatchOptions.builder().contentLength(length).build())
                .subscribe().with(offset -> {
                });
        assertTrue(received.await(5, TimeUnit.SECONDS));
        Thread.sleep(300);
        upload.cancel();
        assertTrue(released.await(5, TimeUnit.SECONDS), "the source stays open after the upload was cancelled");
    }

    @Test
    void aLargeBufferIsCutIntoChunksInOrder() {
        StringBuilder stored = new StringBuilder();
        server.handle("OPTIONS", "/tus", r -> capabilities());
        server.handle("POST", "/tus", r -> answer(201, "Location", "/tus/u1"));
        server.handle("PATCH", "/tus/u1", r -> {
            assertTrue(r.body().length() <= 4);
            stored.append(r.body());
            return answer(204, "Upload-Offset", String.valueOf(stored.length()));
        });
        client(options()).upload(TusUploadRequest.builder(UploadSource.oneShot(
                Multi.createFrom().items(Buffer.buffer("ab"), Buffer.buffer("cdefghijklmno"), Buffer.buffer("p")), -1))
                .chunkSize(4).build()).await().atMost(TIMEOUT);
        assertEquals("abcdefghijklmnop", stored.toString());
    }

    @Test
    void theCapabilitiesRequestIsRetried() {
        server.enqueue(answer(503));
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(204, "Upload-Offset", "5"));

        client(options()).upload(TusUploadRequest.builder(source("hello")).build()).await().atMost(TIMEOUT);

        assertEquals(2, requests("OPTIONS"));
    }

    /** A proxy may answer OPTIONS itself while the server behind it is starting. */
    @Test
    void capabilitiesWithoutAVersionAreNotKept() {
        TusClient client = client(options());
        for (Canned first : List.of(answer(204), capabilities())) {
            server.enqueue(first);
            server.enqueue(answer(201, "Location", "/tus/u1"));
            server.enqueue(answer(204, "Upload-Offset", "5"));
            client.upload(TusUploadRequest.builder(source("hello")).build()).await().atMost(TIMEOUT);
        }
        assertEquals(2, requests("OPTIONS"));
    }

    /** Each attempt loses its answer, but the server keeps some bytes, so the upload gets there. */
    @Test
    void bytesThatTheServerKeptResetTheRetryBudget() {
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1"));
        for (int kept = 1; kept <= 4; kept++) {
            server.enqueue(answer(500));
            server.enqueue(answer(200, "Upload-Offset", String.valueOf(kept)));
        }
        server.enqueue(answer(204, "Upload-Offset", "5"));

        var result = client(options().maxRetries(1)).upload(TusUploadRequest.builder(source("hello")).build())
                .await().atMost(TIMEOUT);

        assertEquals(5, result.bytesUploaded());
    }

    @Test
    void offsetsBeyondWhatWasSentAreRefused() {
        // Creation sent no bytes.
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1", "Upload-Offset", "3"));
        TusClient client = client(options());
        TusUploadRequest request = TusUploadRequest.builder(source("hello")).chunkSize(2).build();
        assertThrows(TusProtocolException.class, () -> client.upload(request).await().atMost(TIMEOUT));

        // The chunk had two bytes.
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(204, "Upload-Offset", "4"));
        assertThrows(TusProtocolException.class, () -> client.upload(request).await().atMost(TIMEOUT));

        // The upload has five bytes.
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(500));
        server.enqueue(answer(200, "Upload-Offset", "6"));
        assertThrows(TusProtocolException.class, () -> client.upload(request).await().atMost(TIMEOUT));
    }

    @Test
    void onCreatedHasTheUrlEvenIfTheUploadFails() {
        server.enqueue(capabilities());
        server.enqueue(answer(201, "Location", "/tus/u1"));
        server.enqueue(answer(403));
        List<String> created = new java.util.concurrent.CopyOnWriteArrayList<>();

        assertThrows(TusProtocolException.class, () -> client(options()).upload(
                TusUploadRequest.builder(source("hello")).onCreated(upload -> {
                    created.add(upload.url());
                    throw new IllegalStateException("a failing callback does not change the upload");
                }).build()).await().atMost(TIMEOUT));

        assertEquals(List.of(server.url() + "/u1"), created);
        assertEquals(1, requests("PATCH"));
    }

    /** The answer is in the headers, so an endless body must neither fill the heap nor hold the request. */
    @Test
    void anEndlessResponseBodyIsCutOff() throws Exception {
        CountDownLatch closed = new CountDownLatch(1);
        HttpServer endless = vertx.createHttpServer().requestHandler(request -> {
            request.connection().closeHandler(v -> closed.countDown());
            request.response().setChunked(true).setStatusCode(503);
            vertx.setPeriodic(1, id -> {
                if (request.response().closed()) {
                    vertx.cancelTimer(id);
                } else {
                    request.response().write(Buffer.buffer(new byte[8 * 1024]));
                }
            });
        });
        int port = endless.listen(0, "localhost").toCompletionStage().toCompletableFuture()
                .get(5, TimeUnit.SECONDS).actualPort();
        TusProtocolClient protocol = client(TusClientOptions.builder("http://localhost:" + port + "/tus")).protocol();

        assertThrows(TusServerErrorException.class, () -> protocol.options().await().atMost(TIMEOUT));

        assertTrue(closed.await(5, TimeUnit.SECONDS), "the connection is still open");
    }

    @Test
    void invalidOptionsAreRefused() {
        for (String url : new String[] { null, "", "/tus", "ftp://localhost/tus", "http:// localhost" }) {
            assertThrows(IllegalArgumentException.class, () -> TusClientOptions.builder(url).build());
        }
        assertThrows(IllegalArgumentException.class, () -> options().connectTimeout(Duration.ofSeconds(-1)).build());
        assertThrows(IllegalArgumentException.class, () -> options().requestTimeout(Duration.ofSeconds(-1)).build());
        client(options().connectTimeout(Duration.ofDays(365)));
    }
}
