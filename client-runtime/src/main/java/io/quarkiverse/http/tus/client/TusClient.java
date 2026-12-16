package io.quarkiverse.http.tus.client;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.client.error.TusCapabilityException;
import io.quarkiverse.http.tus.client.error.TusChecksumMismatchException;
import io.quarkiverse.http.tus.client.error.TusClientException;
import io.quarkiverse.http.tus.client.error.TusOffsetMismatchException;
import io.quarkiverse.http.tus.client.error.TusPayloadTooLargeException;
import io.quarkiverse.http.tus.client.error.TusProtocolException;
import io.quarkiverse.http.tus.client.error.TusRateLimitedException;
import io.quarkiverse.http.tus.client.error.TusServerErrorException;
import io.quarkiverse.http.tus.client.error.TusUploadLockedException;
import io.quarkiverse.http.tus.client.model.TusServerCapabilities;
import io.quarkiverse.http.tus.client.model.TusUpload;
import io.quarkiverse.http.tus.client.model.TusUploadProgress;
import io.quarkiverse.http.tus.client.model.TusUploadResult;
import io.quarkiverse.http.tus.client.source.UploadSource;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * High-level TUS client: capability discovery, creation, and the chunked upload loop, on top of the
 * low-level {@link TusProtocolClient}.
 *
 * <p>
 * Covers the sequential chunk loop, checksum digesting ({@code Upload-Checksum} per chunk),
 * defer-length and one-shot sources (a paced, single-pass drain), and parallel upload via the
 * concatenation extension. Anything the server or the source can't support is rejected eagerly with
 * a typed {@link TusClientException} before any request goes out, never silently downgraded.
 *
 * <p>
 * <strong>Retry/resume:</strong> a chunk PATCH that fails with a retryable error — a 5xx
 * ({@link io.quarkiverse.http.tus.client.error.TusServerErrorException}), a 409 offset
 * conflict ({@link io.quarkiverse.http.tus.client.error.TusOffsetMismatchException}), a
 * 423 lock still held ({@link io.quarkiverse.http.tus.client.error.TusUploadLockedException}),
 * a 460 checksum mismatch
 * ({@link io.quarkiverse.http.tus.client.error.TusChecksumMismatchException}), or any
 * failure that isn't a {@link io.quarkiverse.http.tus.client.error.TusClientException} at
 * all (treated as an I/O-level failure, e.g. a reset connection) — is retried, provided the source is
 * {@link UploadSource#replayable()}: the loop waits {@code min(retryBackoff * 2^attempt,
 * retryBackoffMax)} (via {@code Uni.onItem().delayIt()}, never a blocking sleep), re-resolves the true
 * offset with a HEAD ({@link TusProtocolClient#offset(String)}), and resumes the chunk loop from
 * there. The resync HEAD is under the same budget: if it fails retryably too, that counts as one more
 * consecutive failure and is backed off and re-issued. Every other {@code TusClientException} (4xx
 * client errors like 413, protocol errors, etc.) fails fast with no retry. A retryable failure against
 * a non-replayable source fails immediately with a message naming that. Attempts are
 * consecutive-failure counters: every byte that the server has stored resets the counter to zero, so {@code maxRetries}
 * bounds a run of consecutive failures, not the whole upload. The initial {@code create()} call is
 * only retried after a 429 (too many requests); any other failure there propagates as-is, since the
 * server may have created the upload.
 *
 * <p>
 * <strong>Memory:</strong> one chunk is held in memory per in-flight PATCH (the checksum path
 * collects it to digest it; the plain path holds at most that much in the request pipeline), so the
 * heap footprint is roughly {@code parallelism × chunkSize}.
 */
public class TusClient implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(TusClient.class);

    private static final Map<String, String> JAVA_DIGESTS = Map.of("sha1", "SHA-1", "sha256", "SHA-256", "md5", "MD5");

    /** The checksum algorithms that the client can compute, by their TUS names. */
    public static final Set<String> CHECKSUM_ALGORITHMS = JAVA_DIGESTS.keySet();

    private final TusClientOptions options;
    private final TusProtocolClient protocol;
    private volatile TusServerCapabilities capabilities;
    private final String unavailableReason;

    private TusClient(TusClientOptions options, TusProtocolClient protocol) {
        this.options = options;
        this.protocol = protocol;
        this.unavailableReason = null;
    }

    private TusClient(String unavailableReason) {
        this.options = null;
        this.protocol = null;
        this.unavailableReason = unavailableReason;
    }

    /**
     * What the server supports, asked once per client. Only a result is kept, so a failed request is
     * made again by the next upload or retry. Uploads that start before there is a result each ask
     * for themselves: sharing one request would continue them all on the first one's Vert.x context.
     */
    private Uni<TusServerCapabilities> capabilities() {
        return Uni.createFrom().deferred(() -> {
            TusServerCapabilities known = capabilities;
            return known != null
                    ? Uni.createFrom().item(known)
                    : retrying(protocol::options, this::isRetryable, 0).invoke(answer -> {
                        // An answer without a version is not from the TUS server, but for example
                        // from a proxy in front of one that is starting.
                        if (!answer.versions().isEmpty()) {
                            capabilities = answer;
                        }
                    });
        });
    }

    public static TusClient create(io.vertx.core.Vertx vertx, TusClientOptions options) {
        TusTarget.Builder targetBuilder = TusTarget.builder(options.url());
        options.connectTimeout().ifPresent(targetBuilder::connectTimeout);
        options.requestTimeout().ifPresent(targetBuilder::requestTimeout);
        targetBuilder.idleTimeout(options.idleTimeout()).maxPoolSize(options.maxPoolSize());
        options.customizer().ifPresent(targetBuilder::customizer);
        options.httpClientOptions().ifPresent(targetBuilder::httpClientOptions);
        TusProtocolClient protocol = new TusProtocolClient(vertx, targetBuilder.build());
        return new TusClient(options, protocol);
    }

    /**
     * A client that boots cleanly but fails every use with {@code reason}. Used by CDI producers
     * that cannot fail at boot (e.g. config not yet set, or an ambiguous dependency) but must not
     * silently produce a working-looking client either.
     */
    public static TusClient unavailable(String reason) {
        return new TusClient(reason);
    }

    private void requireAvailable() {
        if (unavailableReason != null) {
            throw new TusClientException(unavailableReason);
        }
    }

    public TusProtocolClient protocol() {
        requireAvailable();
        return protocol;
    }

    public Uni<TusUploadResult> upload(TusUploadRequest request) {
        requireAvailable();
        int parallelism = request.parallelism().orElse(options.parallelism());
        UploadSource source = request.source();

        if (parallelism > 1) {
            // Both checked synchronously, before any request goes out -- same rationale as the
            // checksum/replayable guard below. The third guard (the "concatenation" extension itself)
            // can only be known after an OPTIONS round trip, so it's checked inside the capabilities
            // flatMap alongside the other capability checks, not here.
            if (!source.replayable()) {
                throw new TusClientException(
                        "parallelism > 1 requires a replayable source, but this source is not "
                                + "replayable (one-shot sources cannot be split into concurrently "
                                + "uploaded ranges)");
            }
            if (source.length() < 0) {
                throw new TusClientException(
                        "parallelism > 1 requires a known length, but this source's length is not "
                                + "known up front (defer-length and parallel upload are mutually "
                                + "exclusive)");
            }
        }

        long length = source.length();
        String checksumAlgorithm = request.checksumAlgorithm().orElse(options.checksumAlgorithm().orElse(null));
        if (checksumAlgorithm != null) {
            if (!source.replayable()) {
                // Checksumming re-reads the chunk to digest it before sending, and a mismatch is
                // retried by re-sending the same chunk -- neither is possible against a
                // source that can only be consumed once. Fail fast, synchronously, before any request
                // goes out, rather than discovering this mid-upload.
                throw new TusClientException(
                        "checksumAlgorithm requires a replayable source, but this source is not "
                                + "replayable (one-shot sources cannot be re-read to be digested or retried)");
            }
            if (length < 0) {
                // A source can be replayable() yet still report an unknown length (defer-length).
                // uploadDeferLength's paced-drain loop never attaches Upload-Checksum, so letting
                // this through would silently drop the checksum instead of computing or rejecting
                // it -- the spec's rule is no silent fallback. Fail fast, synchronously, same as
                // the replayable() guard above, rather than discovering it mid-upload.
                throw new TusClientException(
                        "checksumAlgorithm requires a known-length source, but this source's length "
                                + "is not known up front (defer-length uploads cannot carry an "
                                + "Upload-Checksum)");
            }
            // Validated eagerly (not deferred into the capability-check flatMap below) so an unknown
            // algorithm name fails at request time with a clear, typed error instead of surfacing
            // later as an opaque NoSuchAlgorithmException from inside the chunk loop.
            javaDigestName(checksumAlgorithm);
        }

        // Parallel uploads send the metadata last, with the final concatenation; find out now.
        TusClientUtils.encodeMetadata(request.metadata());

        long chunkSize = request.chunkSize().orElse(options.chunkSize());
        Consumer<TusUploadProgress> onProgress = request.onProgress().orElse(null);
        Consumer<TusUpload> onCreated = request.onCreated().orElse(null);

        if (parallelism > 1) {
            return capabilities().flatMap(caps -> {
                requireFits(caps, length);
                requireChecksumCapability(caps, checksumAlgorithm);
                requireConcatenationCapability(caps);
                return uploadParallel(source, length, parallelism, chunkSize, request.metadata(), onProgress,
                        onCreated, checksumAlgorithm);
            });
        }

        boolean deferLength = length < 0;
        // A known length but a non-replayable (one-shot) source: uploadChunks/uploadRange re-slice
        // the source at each new offset to support retry and range-limited reads, but a one-shot
        // source can only ever be sliced once, from offset zero -- the second chunk's slice(offset
        // > 0) always throws. The paced-drain loop below (uploadOneShot, shared with the
        // defer-length path) reads the source's single Multi exactly once regardless of how many
        // chunks it's cut into, so it's what a known-length one-shot source needs too; the only
        // difference from the defer-length case is that the length is already known, so creation
        // declares it normally and there's no trailing empty declaring PATCH.
        boolean oneShotKnownLength = !deferLength && !source.replayable();
        TusCreateOptions createOptions = deferLength
                ? TusCreateOptions.builder().deferLength().metadata(request.metadata()).build()
                : TusCreateOptions.builder().length(length).metadata(request.metadata()).build();

        return capabilities()
                .flatMap(caps -> {
                    requireFits(caps, length);
                    requireChecksumCapability(caps, checksumAlgorithm);
                    if (deferLength) {
                        requireDeferLengthCapability(caps);
                    }
                    return createEmpty(createOptions, onCreated);
                })
                .flatMap(created -> {
                    if (deferLength) {
                        return uploadOneShot(created, source, chunkSize, onProgress, -1)
                                .map(finalOffset -> new TusUploadResult(created.url(), finalOffset));
                    }
                    if (oneShotKnownLength) {
                        return uploadOneShot(created, source, chunkSize, onProgress, length)
                                .map(finalOffset -> new TusUploadResult(created.url(), finalOffset));
                    }
                    return uploadRange(created, source, created.offset(), length, chunkSize, onProgress,
                            checksumAlgorithm)
                            .map(finalOffset -> new TusUploadResult(created.url(), finalOffset));
                });
    }

    /**
     * One contiguous byte range of a parallel upload, and the index it must be placed back at (in the
     * source's original order) once all ranges have finished uploading concurrently and in whatever
     * order they happen to complete.
     */
    private record PartialRange(int index, long from, long to) {
        long length() {
            return to - from;
        }
    }

    /**
     * Splits {@code [0, length)} into {@code parallelism} contiguous, non-overlapping ranges; the
     * last range absorbs whatever remainder doesn't divide evenly.
     */
    private static List<PartialRange> splitRanges(long length, int parallelism) {
        List<PartialRange> ranges = new ArrayList<>(parallelism);
        // Ceiling division: every range but the last is exactly `base` bytes, and the last one takes
        // whatever's left over (equal to `base` when length divides evenly, smaller otherwise -- e.g.
        // 11 bytes over 3 ranges is 4, 4, 3, not 3, 3, 5).
        long base = (length + parallelism - 1) / parallelism;
        long from = 0;
        for (int i = 0; i < parallelism; i++) {
            long to = (i == parallelism - 1) ? length : Math.min(from + base, length);
            ranges.add(new PartialRange(i, from, to));
            from = to;
        }
        return ranges;
    }

    /**
     * Uploads {@code source} as {@code parallelism} concurrently-uploaded TUS partial uploads, then
     * concatenates them (in source-range order) into one final upload. Each partial is created with
     * {@code Upload-Concat: partial} and no metadata -- the request's metadata is carried only by the
     * final concatenating creation, per the TUS concatenation extension. Each partial gets its own
     * retry budget: {@link #uploadRange} (via {@link #attemptFromOffset}) is reused unchanged per
     * partial, so a transient failure on one partial doesn't spend down another partial's retries.
     * Bounded to {@code parallelism} concurrent partials at a time; the final concatenate lists the
     * partials' URLs in their original range order regardless of which one finished uploading first.
     *
     * <p>
     * <strong>Fail-fast:</strong> {@code merge} propagates the first partial's failure as soon as
     * it occurs and cancels every other still-in-flight partial's {@code Uni} rather than waiting for
     * the remaining partials to finish first -- one partial exhausting its retry budget ends the whole
     * parallel upload promptly instead of after every sibling partial has also run to completion or
     * exhaustion. Cancelling a partial stops its chunk loop (no further PATCH is issued and the source
     * slice feeding the current one is cancelled), and its connection is closed, but the server may still store what it
     * received of the PATCH that was cut off. The partial's URL is left for the server's expiration to reclaim.
     */
    private Uni<TusUploadResult> uploadParallel(UploadSource source, long length, int parallelism, long chunkSize,
            Map<String, String> metadata, Consumer<TusUploadProgress> onProgress, Consumer<TusUpload> onCreated,
            String checksumAlgorithm) {
        List<PartialRange> ranges = splitRanges(length, parallelism);
        AtomicLong totalConfirmed = new AtomicLong(0);

        return Multi.createFrom().iterable(ranges)
                .onItem().transformToUni(
                        range -> uploadPartial(source, range, chunkSize, totalConfirmed, length, onProgress,
                                onCreated, checksumAlgorithm))
                .merge(parallelism)
                .collect().asList()
                .flatMap(indexedUrls -> {
                    List<String> orderedUrls = indexedUrls.stream()
                            .sorted(Comparator.comparingInt(IndexedUrl::index))
                            .map(IndexedUrl::url)
                            .toList();
                    TusCreateOptions concatOptions = TusCreateOptions.builder().metadata(metadata).build();
                    return concatenate(orderedUrls, concatOptions)
                            .invoke(finalUpload -> notify("onCreated", onCreated, finalUpload))
                            .map(finalUpload -> new TusUploadResult(finalUpload.url(), length));
                });
    }

    private record IndexedUrl(int index, String url) {
    }

    /**
     * Creates and fully uploads one partial (a {@link PartialRange} slice of {@code source}), through
     * the same retry-wrapped range loop the sequential path uses ({@link #uploadRange}). The slice is
     * exposed to that loop as a fresh, offset-shifted {@link UploadSource} so the loop can keep
     * addressing it as {@code [0, range.length())} exactly like a whole, non-parallel upload -- the
     * shift back to the range's true position in {@code source} happens once, in
     * {@link #rangeSource}.
     */
    private Uni<IndexedUrl> uploadPartial(UploadSource source, PartialRange range, long chunkSize,
            AtomicLong totalConfirmed, long totalLength, Consumer<TusUploadProgress> onProgress,
            Consumer<TusUpload> onCreated, String checksumAlgorithm) {
        UploadSource slice = rangeSource(source, range.from(), range.to());
        TusCreateOptions partialCreateOptions = TusCreateOptions.builder().length(range.length()).partial().build();
        AtomicLong lastReportedForThisPartial = new AtomicLong(0);
        Consumer<TusUploadProgress> aggregatedProgress = onProgress == null
                ? null
                : progress -> {
                    // One at a time, so that the partials together report a growing total.
                    synchronized (totalConfirmed) {
                        long delta = progress.bytesSent() - lastReportedForThisPartial.getAndSet(progress.bytesSent());
                        long overall = totalConfirmed.addAndGet(delta);
                        reportProgress(onProgress, overall, totalLength);
                    }
                };
        return createEmpty(partialCreateOptions, onCreated)
                .flatMap(created -> uploadRange(created, slice, created.offset(), range.length(), chunkSize,
                        aggregatedProgress, checksumAlgorithm)
                        .map(finalOffset -> new IndexedUrl(range.index(), created.url())));
    }

    /** Creates an upload without sending any of its bytes, so the server cannot have any. */
    private Uni<TusUpload> createEmpty(TusCreateOptions createOptions, Consumer<TusUpload> onCreated) {
        return this.<TusUpload> whenAllowed(() -> protocol.create(createOptions)).invoke(created -> {
            if (created.offset() != 0) {
                throw new TusProtocolException(
                        "Server answered Upload-Offset " + created.offset() + " for an upload without any bytes");
            }
            notify("onCreated", onCreated, created);
        });
    }

    /**
     * An offset-shifted view of {@code base} covering only {@code [from, to)}: {@code length()}
     * reports the range's own length rather than the whole source's, and {@code slice(fromOffset)}
     * translates a range-relative offset back into {@code base}'s absolute one. This is what lets
     * {@link #uploadRange}/{@link #uploadChunks} -- written against a single, whole-source upload --
     * drive one partial's range without any change to that loop.
     */
    private static UploadSource rangeSource(UploadSource base, long from, long to) {
        return new UploadSource() {
            @Override
            public long length() {
                return to - from;
            }

            @Override
            public Multi<Buffer> slice(long fromOffset) {
                return base.slice(from + fromOffset);
            }

            @Override
            public boolean replayable() {
                return base.replayable();
            }
        };
    }

    /** Requires the whole upload to fit; its partials would, and the final concatenation would then fail. */
    private void requireFits(TusServerCapabilities caps, long length) {
        if (caps.maxSize().isPresent() && caps.maxSize().getAsLong() > 0 && length > caps.maxSize().getAsLong()) {
            throw new TusPayloadTooLargeException("The upload has " + length + " bytes, and the server accepts at most "
                    + caps.maxSize().getAsLong());
        }
    }

    /**
     * Joins the partials, under a retry budget of its own: every byte has been sent by now. The
     * answer to an attempt may get lost after the server has joined and removed the partials, so a
     * refusal after a failed attempt does not mean that there is no final upload.
     */
    private Uni<TusUpload> concatenate(List<String> partialUrls, TusCreateOptions concatOptions) {
        AtomicInteger attempts = new AtomicInteger();
        return retrying(() -> {
            attempts.incrementAndGet();
            return protocol.concatenate(partialUrls, concatOptions);
        }, this::isRetryable, 0)
                .onFailure(e -> attempts.get() > 1 && !isRetryable(e)).transform(e -> new TusClientException(
                        "The server refused to join the partial uploads (" + e.getMessage() + ") after an attempt whose"
                                + " outcome is unknown. They may have been joined by that attempt: " + partialUrls,
                        e));
    }

    /**
     * Requires the server to advertise {@code concatenation}, needed whenever {@code parallelism > 1}
     * (parallel upload is implemented as several partial uploads joined by the concatenation
     * extension).
     */
    private void requireConcatenationCapability(TusServerCapabilities caps) {
        if (!caps.supports("concatenation")) {
            throw new TusCapabilityException(
                    "Server does not advertise the concatenation extension, required for parallel "
                            + "uploads (parallelism > 1)",
                    "concatenation");
        }
    }

    /**
     * Requires the server to advertise {@code creation-defer-length}, needed whenever the source's
     * length isn't known up front.
     */
    private void requireDeferLengthCapability(TusServerCapabilities caps) {
        if (!caps.supports("creation-defer-length")) {
            throw new TusCapabilityException(
                    "Server does not advertise the creation-defer-length extension, required for "
                            + "uploads whose length is not known up front",
                    "creation-defer-length");
        }
    }

    /**
     * Requires the server to advertise both the {@code checksum} extension and the requested
     * algorithm, if a checksum algorithm was requested. A no-op when {@code checksumAlgorithm} is
     * {@code null}.
     */
    private void requireChecksumCapability(TusServerCapabilities caps, String checksumAlgorithm) {
        if (checksumAlgorithm == null) {
            return;
        }
        if (!caps.supports("checksum") || !caps.checksumAlgorithms().contains(checksumAlgorithm)) {
            throw new TusCapabilityException(
                    "Server does not support checksum algorithm '" + checksumAlgorithm
                            + "' (checksum extension and/or that algorithm not advertised)",
                    "checksum");
        }
    }

    /**
     * Maps a TUS wire algorithm name to the {@link MessageDigest} algorithm name Java understands.
     * An unrecognized name is treated the same as a server that doesn't support it: a
     * {@link TusCapabilityException} naming {@code checksum}.
     */
    private static String javaDigestName(String tusAlgorithm) {
        String javaName = JAVA_DIGESTS.get(tusAlgorithm);
        if (javaName == null) {
            throw new TusCapabilityException("Unsupported checksum algorithm: " + tusAlgorithm, "checksum");
        }
        return javaName;
    }

    /**
     * Uploads {@code [from, to)} of {@code source} to {@code upload}'s URL.
     *
     * <p>
     * This is the single retry-budget entry point: it wraps one "attempt" — a run of
     * {@link #uploadChunks} over the whole remaining range — in exactly one failure handler per
     * attempt, sharing a single mutable {@code attempt} counter across every retry, so the budget
     * is scoped to the whole range rather than to any one chunk. {@code uploadChunks} itself carries
     * no failure handler of its own: a chunk failure propagates straight out of the loop to this one
     * recovery point, undecorated, no matter how many chunks preceded it.
     */
    private Uni<Long> uploadRange(TusUpload upload, UploadSource source, long from, long to, long chunkSize,
            Consumer<TusUploadProgress> onProgress, String checksumAlgorithm) {
        return attemptFromOffset(upload, source, from, to, chunkSize, onProgress,
                new AtomicLong(from), new AtomicInteger(0), checksumAlgorithm);
    }

    /**
     * One attempt: upload the remaining range starting at {@code from}, and if it fails
     * retryably, hand off to {@link #retryFromOffset}. {@code confirmedOffset} and {@code attempt}
     * are shared, mutable, and updated in place by {@link #uploadChunks} as chunks succeed — they are
     * NOT re-created per attempt, which is what keeps the retry budget scoped to the whole upload
     * rather than to any single chunk.
     */
    private Uni<Long> attemptFromOffset(TusUpload upload, UploadSource source, long from, long to, long chunkSize,
            Consumer<TusUploadProgress> onProgress, AtomicLong confirmedOffset,
            AtomicInteger attempt, String checksumAlgorithm) {
        return uploadChunks(upload, source, from, to, chunkSize, onProgress, confirmedOffset, attempt, checksumAlgorithm)
                .onFailure(this::isRetryable)
                .recoverWithUni(failure -> retryFromOffset(upload, source, to, chunkSize, onProgress,
                        confirmedOffset, attempt, failure, checksumAlgorithm));
    }

    /**
     * Uploads {@code [from, to)} one {@code chunkSize} slice at a time, as an <em>iterative</em>
     * repetition ({@code Multi.createBy().repeating()}) with NO failure handler attached anywhere —
     * a failure on any chunk propagates, undecorated, straight out to whichever single caller attached
     * a handler (that's {@link #attemptFromOffset}, exactly once per attempt).
     *
     * <p>
     * Iterative on purpose: an earlier version chained one nested {@code flatMap} per chunk, so
     * completing chunk N unwound through N frames. Past roughly ten thousand chunks that overflowed
     * the stack — and on a Vert.x event loop a {@code StackOverflowError} is swallowed, so the
     * {@code Uni} simply never completed. The repetition runs every chunk through the same shallow
     * operator chain, so stack depth is constant regardless of chunk count. Kept range-capable
     * (rather than always starting at 0 and running to the source's full length) so the parallel
     * path can drive one partial's sub-range with it unchanged.
     */
    private Uni<Long> uploadChunks(TusUpload upload, UploadSource source, long from, long to, long chunkSize,
            Consumer<TusUploadProgress> onProgress, AtomicLong confirmedOffset,
            AtomicInteger attempt, String checksumAlgorithm) {
        if (from >= to) {
            return Uni.createFrom().item(from);
        }
        return Multi.createBy().repeating()
                .uni(() -> new AtomicLong(from), cursor -> {
                    long start = cursor.get();
                    return sendChunk(upload, source, start, to, chunkSize, checksumAlgorithm)
                            .invoke(newOffset -> {
                                // An offset that does not advance would make this loop send the same
                                // bytes for ever. One beyond the chunk would make it skip bytes.
                                long end = Math.min(start + chunkSize, to);
                                if (newOffset <= start || newOffset > end) {
                                    throw new TusProtocolException("Server answered Upload-Offset " + newOffset
                                            + " to the bytes from " + start + " to " + end);
                                }
                                cursor.set(newOffset);
                                reportProgress(onProgress, newOffset, to);
                                confirmedOffset.set(newOffset);
                                // A successful chunk resets the attempt counter: only *consecutive*
                                // failures count against maxRetries, so a long upload that hits one
                                // transient error every so often keeps making progress instead of
                                // eventually exhausting its retry budget on unrelated,
                                // already-recovered-from failures.
                                attempt.set(0);
                            });
                })
                // whilst() emits the item and then tests it, so the final offset (>= to) is emitted
                // and ends the repetition; collect().last() is exactly that final offset.
                .whilst(newOffset -> newOffset < to)
                .collect().last();
    }

    /** One chunk's PATCH: {@code [start, min(start + chunkSize, to))} of {@code source}. */
    private Uni<Long> sendChunk(TusUpload upload, UploadSource source, long start, long to, long chunkSize,
            String checksumAlgorithm) {
        long end = Math.min(start + chunkSize, to);
        long len = end - start;
        Multi<Buffer> limited = BufferLimiter.limit(source.slice(start), len);
        return checksumAlgorithm == null
                ? protocol.patch(upload.url(), start, limited, TusPatchOptions.builder().contentLength(len).build())
                : digestAndPatch(upload, start, len, limited, checksumAlgorithm);
    }

    /**
     * The checksum path: unlike the pure-streaming path above, this collects the whole chunk into one
     * {@link Buffer} before sending it. That's a deliberate, bounded buffer — bounded because
     * {@code limited} is already capped at {@code len} (at most one {@code chunkSize}) by
     * {@link BufferLimiter} — not an accidental whole-upload buffering: it's the only way to compute a
     * digest of the chunk before the PATCH that carries it, since the TUS checksum extension puts the
     * digest in a request header rather than a trailer. The collected buffer is then sent as a
     * single-item {@code Multi}.
     */
    private Uni<Long> digestAndPatch(TusUpload upload, long from, long len, Multi<Buffer> limited,
            String checksumAlgorithm) {
        MessageDigest digest = digestFor(checksumAlgorithm);
        return limited.collect().in(() -> Buffer.buffer((int) len), (collected, part) -> {
            // Part by part as they are read: digesting a whole chunk at once would block the event loop.
            digest.update(part.getBytes());
            collected.appendBuffer(part);
        }).flatMap(collected -> {
            TusPatchOptions patchOptions = TusPatchOptions.builder()
                    .contentLength(len)
                    .checksum(checksumAlgorithm, Base64.getEncoder().encodeToString(digest.digest()))
                    .build();
            return protocol.patch(upload.url(), from, Multi.createFrom().item(collected), patchOptions);
        });
    }

    private static MessageDigest digestFor(String checksumAlgorithm) {
        try {
            return MessageDigest.getInstance(javaDigestName(checksumAlgorithm));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every JDK has SHA-1, SHA-256 and MD5", e);
        }
    }

    /**
     * Uploads a one-shot source -- one whose {@link UploadSource#slice(long)} can only ever be
     * called once, from offset zero -- one {@code chunkSize} slice at a time, over a single PATCH
     * loop paced by the source's own demand rather than the slice-per-chunk loop
     * ({@link #uploadChunks}) the replayable path uses. Two callers share this: an unknown-length
     * source under the {@code creation-defer-length} extension ({@code knownLength == -1}, upload
     * created with {@code Upload-Defer-Length: 1}), and a known-length source that just happens not
     * to be replayable ({@code knownLength >= 0}, upload created with an ordinary
     * {@code Upload-Length}) -- {@link #uploadChunks} would re-slice such a source at each new
     * chunk's offset, which a one-shot source rejects past the first slice.
     *
     * <p>
     * One serial pipeline: the source is cut into chunks, and the next of its buffers is requested
     * only when every chunk of the previous one is stored, so at most one chunk waits in memory
     * besides the source's own buffer. A failed chunk ends the upload, since the bytes cannot be
     * read again; only a chunk that the server turned away because of its rate limit is sent again.
     * Failure and cancellation both cancel the source.
     *
     * <p>
     * A defer-length upload ends with an empty PATCH that declares {@code Upload-Length}, even for
     * a completely empty source. With a known length there is nothing left to declare.
     */
    private Uni<Long> uploadOneShot(TusUpload upload, UploadSource source, long chunkSize,
            Consumer<TusUploadProgress> onProgress, long knownLength) {
        return Uni.createFrom().deferred(() -> {
            Chunker chunker = new Chunker((int) chunkSize);
            AtomicLong offset = new AtomicLong(upload.offset());
            Multi<Buffer> chunks = Multi.createBy().concatenating().streams(
                    source.slice(0).onItem().transformToMultiAndConcatenate(
                            buffer -> Multi.createFrom().iterable(chunker.add(buffer))),
                    Multi.createFrom().deferred(() -> Multi.createFrom().iterable(chunker.remainder())));
            return chunks
                    .onItem().transformToUniAndConcatenate(
                            chunk -> sendWhole(upload, chunk, offset, onProgress, knownLength))
                    .onItem().ignoreAsUni()
                    .chain(() -> {
                        if (knownLength < 0) {
                            return declareFinalLength(upload, offset.get());
                        }
                        return offset.get() == knownLength
                                ? Uni.createFrom().item(knownLength)
                                : Uni.createFrom().failure(new TusClientException("Upload source ended after "
                                        + offset.get() + " bytes, but declared " + knownLength));
                    });
        });
    }

    /** Sends one chunk, and again whatever part of it the server did not store. */
    private Uni<Void> sendWhole(TusUpload upload, Buffer chunk, AtomicLong offset,
            Consumer<TusUploadProgress> onProgress, long knownLength) {
        long start = offset.get();
        return whenAllowed(() -> protocol.patch(upload.url(), start, Multi.createFrom().item(chunk),
                TusPatchOptions.builder().contentLength(chunk.length()).build()))
                .chain(newOffset -> {
                    long stored = newOffset - start;
                    if (stored <= 0 || stored > chunk.length()) {
                        return Uni.createFrom().failure(new TusProtocolException("Server answered Upload-Offset "
                                + newOffset + " to " + chunk.length() + " bytes at offset " + start));
                    }
                    offset.set(newOffset);
                    reportProgress(onProgress, newOffset, knownLength);
                    return stored == chunk.length()
                            ? Uni.createFrom().voidItem()
                            : sendWhole(upload, chunk.slice((int) stored, chunk.length()), offset, onProgress, knownLength);
                });
    }

    private Uni<Long> declareFinalLength(TusUpload upload, long length) {
        // No body at all rather than an empty one: an empty Multi completes while it is being
        // subscribed to, before Vert.x has set the end handler, which then throws.
        return whenAllowed(() -> protocol.patch(upload.url(), length, null,
                TusPatchOptions.builder().contentLength(0).declareUploadLength(length).build()));
    }

    /** Cuts a stream of buffers of any size into chunks of one size, the last one excepted. */
    private static final class Chunker {

        private final int chunkSize;
        private Buffer pending = Buffer.buffer();

        Chunker(int chunkSize) {
            this.chunkSize = chunkSize;
        }

        List<Buffer> add(Buffer buffer) {
            List<Buffer> chunks = new ArrayList<>();
            int position = 0;
            while (buffer.length() - position >= chunkSize - pending.length()) {
                int end = position + chunkSize - pending.length();
                chunks.add(pending.length() == 0
                        ? buffer.slice(position, end)
                        : pending.appendBuffer(buffer, position, end - position));
                pending = Buffer.buffer();
                position = end;
            }
            pending.appendBuffer(buffer, position, buffer.length() - position);
            return chunks;
        }

        List<Buffer> remainder() {
            return pending.length() == 0 ? List.of() : List.of(pending);
        }
    }

    /**
     * Handles one retryable failure of the current attempt: gives up (propagating {@code failure})
     * if the source can't be replayed or the retry budget is exhausted, otherwise backs off, resyncs
     * the true offset with a HEAD, and starts a fresh attempt from there. The HEAD itself is under
     * the same budget: if it fails retryably (the outage that killed the PATCH is usually still going
     * on), that is one more consecutive failure — backed off and re-issued through this same method
     * — rather than a reason to end the upload with retries still unspent.
     */
    private Uni<Long> retryFromOffset(TusUpload upload, UploadSource source, long to, long chunkSize,
            Consumer<TusUploadProgress> onProgress, AtomicLong confirmedOffset,
            AtomicInteger attempt, Throwable failure, String checksumAlgorithm) {
        if (!source.replayable()) {
            return Uni.createFrom().failure(new TusClientException(
                    "Upload failed and the source is not replayable, so it cannot be resumed: "
                            + failure.getMessage(),
                    failure));
        }
        int priorAttempt = attempt.get();
        int nextAttempt = attempt.incrementAndGet();
        if (nextAttempt > options.maxRetries()) {
            return Uni.createFrom().failure(failure);
        }
        LOG.debugf(failure, "TUS chunk upload failed (attempt %d/%d), backing off and resyncing offset",
                nextAttempt, options.maxRetries());
        return pause(priorAttempt, failure)
                .flatMap(ignored -> protocol.offset(upload.url())
                        .onFailure(this::isRetryable)
                        .recoverWithUni(headFailure -> retryFromOffset(upload, source, to, chunkSize, onProgress,
                                confirmedOffset, attempt, headFailure, checksumAlgorithm)))
                .invoke(offset -> {
                    if (offset < 0 || offset > to) {
                        throw new TusProtocolException("Server answered Upload-Offset " + offset + " for an upload of "
                                + to + " bytes");
                    }
                    // The PATCH whose answer was lost may have been stored, in part or up to the last
                    // byte. That is progress too, so the failures before it no longer count.
                    if (offset > confirmedOffset.getAndSet(offset)) {
                        attempt.set(0);
                        reportProgress(onProgress, offset, to);
                    }
                })
                .flatMap(resyncedOffset -> attemptFromOffset(upload, source, resyncedOffset, to, chunkSize,
                        onProgress, confirmedOffset, attempt, checksumAlgorithm));
    }

    /** Runs {@code call}, and again as long as the server refuses it because of its rate limit. */
    private <T> Uni<T> whenAllowed(Supplier<Uni<? extends T>> call) {
        return retrying(call, TusRateLimitedException.class::isInstance, 0);
    }

    private <T> Uni<T> retrying(Supplier<Uni<? extends T>> call, Predicate<Throwable> retryable, int failures) {
        return Uni.createFrom().deferred(call)
                .onFailure(retryable).recoverWithUni(failure -> failures >= options.maxRetries()
                        ? Uni.createFrom().failure(failure)
                        : pause(failures, failure).chain(() -> this.<T> retrying(call, retryable, failures + 1)));
    }

    /**
     * Waits before a retry: the backoff, or as long as the server asked for if that is longer, but
     * never more than {@code retryBackoffMax}.
     */
    private Uni<Void> pause(int priorFailures, Throwable failure) {
        Duration delay = backoffFor(priorFailures);
        if (failure instanceof TusRateLimitedException limited && limited.retryAfter().isPresent()
                && limited.retryAfter().get().compareTo(delay) > 0) {
            Duration asked = limited.retryAfter().get();
            Duration max = options.retryBackoffMax();
            delay = asked.compareTo(max) > 0 ? max : asked;
        }
        // Mutiny does not accept a delay of zero.
        return delay.isZero() ? Uni.createFrom().voidItem() : Uni.createFrom().voidItem().onItem().delayIt().by(delay);
    }

    /**
     * {@code min(retryBackoff * 2^attempt, retryBackoffMax)}. {@code attempt} is the number of prior
     * consecutive failures (0 for the delay before the first retry), so the wait doubles on each
     * further consecutive failure.
     */
    private Duration backoffFor(int attempt) {
        long multiplier = 1L << Math.min(attempt, 30);
        Duration backoff = options.retryBackoff().multipliedBy(multiplier);
        Duration max = options.retryBackoffMax();
        return backoff.compareTo(max) > 0 ? max : backoff;
    }

    /**
     * Retryable: a 5xx, a 409 offset conflict, a 423 lock still held, a 460 checksum mismatch,
     * a 429 rate limit, or anything that isn't even a {@link io.quarkiverse.http.tus.client.error.TusClientException}
     * (treated as an I/O-level failure). Every other {@code TusClientException} — 4xx client errors,
     * protocol errors, etc. — fails fast.
     */
    private boolean isRetryable(Throwable failure) {
        return failure instanceof TusServerErrorException
                || failure instanceof TusOffsetMismatchException
                || failure instanceof TusUploadLockedException
                || failure instanceof TusChecksumMismatchException
                || failure instanceof TusRateLimitedException
                || !(failure instanceof TusClientException);
    }

    private static void reportProgress(Consumer<TusUploadProgress> onProgress, long bytesSent, long total) {
        notify("onProgress", onProgress, new TusUploadProgress(bytesSent, total));
    }

    /** Runs a callback of the application. One that throws must not break the upload, nor vanish silently. */
    private static <T> void notify(String name, Consumer<T> callback, T value) {
        if (callback == null) {
            return;
        }
        try {
            callback.accept(value);
        } catch (RuntimeException e) {
            LOG.debugf(e, "The %s callback of an upload failed for %s", name, value);
        }
    }

    /**
     * Closes the underlying HTTP client. Same event-loop caveat as {@link TusProtocolClient#close()}.
     */
    @Override
    public void close() {
        if (protocol != null) {
            protocol.close();
        }
    }
}
