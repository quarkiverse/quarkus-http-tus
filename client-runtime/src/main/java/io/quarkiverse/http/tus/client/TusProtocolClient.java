package io.quarkiverse.http.tus.client;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.client.error.TusProtocolException;
import io.quarkiverse.http.tus.client.error.TusRateLimitedException;
import io.quarkiverse.http.tus.client.model.TusServerCapabilities;
import io.quarkiverse.http.tus.client.model.TusUpload;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.TimeoutException;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.http.PoolOptions;
import io.vertx.core.http.RequestOptions;
import io.vertx.mutiny.core.Vertx;
import io.vertx.mutiny.core.http.HttpClient;
import io.vertx.mutiny.core.http.HttpClientResponse;

/**
 * Speaks the base TUS protocol plus the creation and creation-with-upload extensions over HTTP.
 */
public class TusProtocolClient implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(TusProtocolClient.class);

    private static final String TUS_RESUMABLE = "1.0.0";

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final TusTarget target;
    private final HttpClient httpClient;

    public TusProtocolClient(io.vertx.core.Vertx vertx, TusTarget target) {
        this.target = target;
        HttpClientOptions options = new HttpClientOptions();
        target.connectTimeout().ifPresent(d -> options.setConnectTimeout((int) d.toMillis()));
        target.idleTimeout().ifPresent(d -> options.setIdleTimeoutUnit(TimeUnit.MILLISECONDS)
                .setIdleTimeout((int) Math.min(d.toMillis(), Integer.MAX_VALUE)));
        PoolOptions poolOptions = new PoolOptions().setHttp1MaxSize(target.maxPoolSize());
        // Last, so the hook can override anything set above.
        target.httpClientOptions().ifPresent(hook -> hook.customize(options, poolOptions));
        this.httpClient = Vertx.newInstance(vertx).createHttpClient(options, poolOptions);
    }

    public Uni<TusServerCapabilities> options() {
        // The spec allows a 200 or a 204 for OPTIONS; tusd answers 200, this project's server 204.
        return request(HttpMethod.OPTIONS, target.url(), MultiMap.caseInsensitiveMultiMap(), null, -1, Set.of(200, 204))
                .map(this::toCapabilities);
    }

    public Uni<TusUpload> create(TusCreateOptions opts) {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        if (opts.length().isPresent()) {
            headers.set("Upload-Length", Long.toString(opts.length().getAsLong()));
        }
        if (opts.deferLength()) {
            headers.set("Upload-Defer-Length", "1");
        }
        if (!opts.metadata().isEmpty()) {
            headers.set("Upload-Metadata", TusClientUtils.encodeMetadata(opts.metadata()));
        }
        if (opts.partial()) {
            headers.set("Upload-Concat", "partial");
        }

        Multi<io.vertx.core.buffer.Buffer> body = opts.body().orElse(null);
        long bodyLength = opts.body().isPresent() ? opts.bodyLength() : -1;
        if (opts.body().isPresent()) {
            headers.set("Content-Type", "application/offset+octet-stream");
        }

        long declaredLength = opts.length().isPresent() ? opts.length().getAsLong() : -1L;
        return request(HttpMethod.POST, target.url(), headers, body, bodyLength, Set.of(201))
                .map(resp -> toUpload(resp, declaredLength));
    }

    public Uni<Long> offset(String uploadUrl) {
        return request(HttpMethod.HEAD, uploadUrl, MultiMap.caseInsensitiveMultiMap(), null, -1, Set.of(200))
                .map(this::readUploadOffset);
    }

    public Uni<Long> patch(String uploadUrl, long offset, Multi<io.vertx.core.buffer.Buffer> data, TusPatchOptions opts) {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        headers.set("Content-Type", "application/offset+octet-stream");
        headers.set("Upload-Offset", Long.toString(offset));
        if (opts.checksumAlgorithm().isPresent()) {
            // TusPatchOptions.checksum(algorithm, digest) always sets both together, so the digest
            // is guaranteed present here; fail fast instead of silently sending a blank digest.
            headers.set("Upload-Checksum", opts.checksumAlgorithm().get() + " " + opts.checksumDigest().orElseThrow());
        }
        if (opts.declaredUploadLength().isPresent()) {
            headers.set("Upload-Length", Long.toString(opts.declaredUploadLength().getAsLong()));
        }
        long bodyLength = opts.contentLength().isPresent() ? opts.contentLength().getAsLong() : -1;

        return request(HttpMethod.PATCH, uploadUrl, headers, data, bodyLength, Set.of(200, 204))
                .map(this::readUploadOffset);
    }

    public Uni<Void> terminate(String uploadUrl) {
        return request(HttpMethod.DELETE, uploadUrl, MultiMap.caseInsensitiveMultiMap(), null, -1, Set.of(204))
                .replaceWithVoid();
    }

    public Uni<TusUpload> concatenate(List<String> partialUrls, TusCreateOptions opts) {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        headers.set("Upload-Concat", "final;" + String.join(" ", partialUrls));
        if (!opts.metadata().isEmpty()) {
            headers.set("Upload-Metadata", TusClientUtils.encodeMetadata(opts.metadata()));
        }
        // Spec: the final creation request carries no Upload-Length, even if opts carries one.
        return request(HttpMethod.POST, target.url(), headers, null, -1, Set.of(201))
                .map(resp -> toUpload(resp, -1L));
    }

    private long readUploadOffset(HttpClientResponse resp) {
        String offsetHeader = resp.getHeader("Upload-Offset");
        if (offsetHeader == null) {
            throw new TusProtocolException("Missing required Upload-Offset header");
        }
        return parseLong("Upload-Offset", offsetHeader);
    }

    private static long parseLong(String header, String value) {
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new TusProtocolException("Malformed " + header + " header: " + value);
        }
    }

    /**
     * Closes the underlying HTTP client, releasing pooled connections.
     *
     * <p>
     * <strong>Must not be called from a Vert.x event-loop context</strong> (e.g. from inside a
     * handler running on the Vert.x context this client's {@code Vertx} belongs to): it blocks the
     * calling thread waiting for the close to complete, and blocking the event loop that the close
     * itself depends on deadlocks. Call it from a worker thread, a shutdown hook, or after leaving
     * the Vert.x context.
     */
    @Override
    public void close() {
        try {
            httpClient.close().await().atMost(CLOSE_TIMEOUT);
        } catch (TimeoutException e) {
            // Vert.x first flushes what has been written, which a server that stopped reading
            // prevents. The idle timeout ends such a connection.
            LOG.debugf("Some connections to %s are still open after %s", target.url(), CLOSE_TIMEOUT);
        }
    }

    private Uni<HttpClientResponse> request(HttpMethod method, String url, MultiMap headers,
            Multi<io.vertx.core.buffer.Buffer> body, long bodyLength, Set<Integer> expectedStatuses) {
        // Deferred, so that each subscription is a request of its own, with headers of its own.
        return Uni.createFrom().deferred(() -> {
            RequestOptions options = new RequestOptions()
                    .setMethod(method)
                    .setAbsoluteURI(url);
            target.requestTimeout().ifPresent(d -> options.setTimeout(d.toMillis()));

            MultiMap requestHeaders = MultiMap.caseInsensitiveMultiMap().addAll(headers);
            requestHeaders.set("Tus-Resumable", TUS_RESUMABLE);
            target.customizer().filter(c -> c.appliesToOtherOrigins() || sameOrigin(target.url(), url))
                    .ifPresent(c -> c.customize(method.name(), url, requestHeaders));

            Exchange exchange = new Exchange();
            // Not the Mutiny variant: cancelling that does not give back a connection which the pool
            // hands over later.
            Future<HttpClientRequest> opening = httpClient.getDelegate().request(options).onSuccess(exchange::opened);
            return Uni.createFrom().completionStage(opening.toCompletionStage())
                    .map(io.vertx.mutiny.core.http.HttpClientRequest::newInstance)
                    .invoke(req -> requestHeaders.forEach(entry -> req.putHeader(entry.getKey(), entry.getValue())))
                    .flatMap(req -> {
                        if (body == null) {
                            return req.send();
                        }
                        if (bodyLength >= 0) {
                            req.putHeader("Content-Length", Long.toString(bodyLength));
                        } else {
                            req.putHeader("Transfer-Encoding", "chunked");
                        }
                        return req.send(exchange.track(body)).onFailure().transform(exchange::cause);
                    })
                    .flatMap(resp -> resp.body().map(ignored -> resp))
                    .onTermination().invoke(exchange::terminated)
                    .flatMap(resp -> {
                        if (expectedStatuses.contains(resp.statusCode())) {
                            return Uni.createFrom().item(resp);
                        }
                        if (resp.statusCode() == 429) {
                            return Uni.createFrom().failure(new TusRateLimitedException("Too many requests",
                                    parseRetryAfter(resp.getHeader("Retry-After"))));
                        }
                        boolean expired = resp.statusCode() == 410;
                        return Uni.createFrom().failure(TusClientUtils.fromStatus(resp.statusCode(), expired));
                    });
        });
    }

    /**
     * What must be released when a request ends early: the source of its body, which the Vert.x pipe
     * never cancels, and its connection, which is of no use to another request once this one is cut off.
     */
    private static final class Exchange {

        private HttpClientRequest request;
        private Flow.Subscription bodySubscription;
        private Throwable bodyFailure;
        private boolean bodyPending;
        private boolean terminated;

        synchronized void opened(HttpClientRequest request) {
            this.request = request;
            if (terminated) {
                request.reset();
            }
        }

        Multi<io.vertx.core.buffer.Buffer> track(Multi<io.vertx.core.buffer.Buffer> body) {
            synchronized (this) {
                bodyPending = true;
            }
            return body
                    .onSubscription().invoke(this::bodySubscribed)
                    .onCompletion().invoke(this::bodyCompleted)
                    .onFailure().invoke(this::bodyFailed);
        }

        /** The failure of the body, if there is one: that is why the request failed. */
        synchronized Throwable cause(Throwable requestFailure) {
            return bodyFailure != null ? bodyFailure : requestFailure;
        }

        private synchronized void bodySubscribed(Flow.Subscription subscription) {
            bodySubscription = subscription;
            if (terminated) {
                subscription.cancel();
            }
        }

        private synchronized void bodyCompleted() {
            bodyPending = false;
        }

        private void bodyFailed(Throwable failure) {
            synchronized (this) {
                bodyFailure = failure;
                bodyPending = false;
            }
            cutOff(failure);
        }

        void terminated(Object response, Throwable failure, boolean cancelled) {
            Flow.Subscription unfinishedBody;
            HttpClientRequest openRequest;
            synchronized (this) {
                terminated = true;
                unfinishedBody = bodyPending ? bodySubscription : null;
                openRequest = request;
            }
            if (unfinishedBody != null) {
                unfinishedBody.cancel();
                cutOff(failure);
            } else if (cancelled && openRequest != null) {
                openRequest.reset();
            }
        }

        /**
         * Ends a request whose body is incomplete; the server would wait for the rest until its idle
         * timeout. On HTTP/1.x a reset does not reliably reach the server, so the connection is closed.
         * If the server has stopped reading, that takes effect after the idle timeout of this client.
         */
        private void cutOff(Throwable reason) {
            if (request.version() == HttpVersion.HTTP_1_1 || request.version() == HttpVersion.HTTP_1_0) {
                request.connection().close();
            } else {
                request.reset(0, reason);
            }
        }
    }

    /** {@code Retry-After} is a number of seconds or a date; anything else is ignored. */
    static Duration parseRetryAfter(String header) {
        if (header == null) {
            return null;
        }
        try {
            return Duration.ofSeconds(Math.max(0, Long.parseLong(header.trim())));
        } catch (NumberFormatException notSeconds) {
            try {
                Instant at = Instant.from(DateTimeFormatter.RFC_1123_DATE_TIME.parse(header.trim()));
                Duration wait = Duration.between(Instant.now(), at);
                return wait.isNegative() ? Duration.ZERO : wait;
            } catch (DateTimeParseException notADate) {
                return null;
            }
        }
    }

    static boolean sameOrigin(String first, String second) {
        URI a = URI.create(first);
        URI b = URI.create(second);
        return a.getScheme().equalsIgnoreCase(b.getScheme())
                && String.valueOf(a.getHost()).equalsIgnoreCase(String.valueOf(b.getHost()))
                && port(a) == port(b);
    }

    private static int port(URI uri) {
        return uri.getPort() >= 0 ? uri.getPort() : "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    private TusServerCapabilities toCapabilities(HttpClientResponse resp) {
        List<String> versions = splitCsv(resp.getHeader("Tus-Version"));
        Set<String> extensions = new HashSet<>(splitCsv(resp.getHeader("Tus-Extension")));
        Set<String> checksumAlgorithms = new HashSet<>(splitCsv(resp.getHeader("Tus-Checksum-Algorithm")));
        String maxSizeHeader = resp.getHeader("Tus-Max-Size");
        OptionalLong maxSize = maxSizeHeader == null ? OptionalLong.empty()
                : OptionalLong.of(parseLong("Tus-Max-Size", maxSizeHeader));
        return new TusServerCapabilities(versions, extensions, maxSize, checksumAlgorithms);
    }

    private TusUpload toUpload(HttpClientResponse resp, long declaredLength) {
        String location = resp.getHeader("Location");
        if (location == null) {
            throw new TusProtocolException("Missing required Location header in create response");
        }
        String resolvedUrl = resolveLocation(target.url(), location);

        String offsetHeader = resp.getHeader("Upload-Offset");
        long offset = offsetHeader == null ? 0L : parseLong("Upload-Offset", offsetHeader);

        Optional<Instant> expiresAt = parseUploadExpires(resp.getHeader("Upload-Expires"));

        return new TusUpload(resolvedUrl, offset, declaredLength, expiresAt);
    }

    /** Resolves {@code Location} as RFC 3986 says, and refuses one that would send the upload without TLS. */
    static String resolveLocation(String targetUrl, String location) {
        URI resolved;
        try {
            URI base = URI.create(targetUrl);
            if (base.getRawPath().isEmpty()) {
                base = base.resolve("/");
            }
            resolved = base.resolve(location);
            if ("https".equalsIgnoreCase(base.getScheme()) && "http".equalsIgnoreCase(resolved.getScheme())) {
                throw new TusProtocolException("The server placed the upload at " + resolved + ", which does not use TLS"
                        + " although " + targetUrl + " does. If the server is behind a proxy, it must use the"
                        + " forwarded scheme.");
            }
        } catch (IllegalArgumentException e) {
            throw new TusProtocolException("Malformed Location header: " + location);
        }
        return resolved.toString();
    }

    static Optional<Instant> parseUploadExpires(String header) {
        if (header == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(Instant.from(DateTimeFormatter.RFC_1123_DATE_TIME.parse(header)));
        } catch (DateTimeParseException e) {
            throw new TusProtocolException("Malformed Upload-Expires header: " + header);
        }
    }

    private static List<String> splitCsv(String header) {
        if (header == null || header.isBlank()) {
            return List.of();
        }
        return Arrays.stream(header.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }
}
