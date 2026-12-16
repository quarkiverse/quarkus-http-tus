package io.quarkiverse.http.tus.runtime;

import static jakarta.ws.rs.core.Response.Status.*;

import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;

import org.eclipse.microprofile.openapi.annotations.Operation;
import org.eclipse.microprofile.openapi.annotations.responses.APIResponse;
import org.eclipse.microprofile.openapi.annotations.tags.Tag;
import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.TusMetadata;
import io.quarkiverse.http.tus.runtime.config.TusRuntimeConfig;
import io.quarkiverse.http.tus.spi.OffsetMismatchException;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadLock;
import io.quarkiverse.http.tus.spi.UploadLockLostException;
import io.quarkiverse.http.tus.spi.UploadNotFoundException;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.vertx.ext.web.RoutingContext;

/**
 * The TUS endpoints. This class owns the protocol: it validates every rule, decides what each
 * request means, and fires the lifecycle events. The {@link UploadStore} underneath only keeps
 * records and moves bytes.
 * <p>
 * Request bodies are never materialised. POST and PATCH declare no body parameter, which makes
 * Quarkus REST leave the request paused; {@link ChunkStream} then drains it straight into the
 * store's {@code stageChunk} with backpressure, and the framework commits or aborts the staged
 * bytes once it knows whether the checksum matched and the limits held.
 */
@jakarta.enterprise.context.ApplicationScoped
@jakarta.ws.rs.Path(TusUploadResource.TUS_PATH)
@Tag(name = "TUS Upload", description = "TUS v1.0.0 resumable upload protocol")
public class TusUploadResource {

    /**
     * The path the TUS endpoints are actually mounted at. JAX-RS requires a compile-time
     * constant here, so the path is not configurable.
     */
    public static final String TUS_PATH = "/tus";

    /** The protocol version this extension implements. */
    public static final String TUS_VERSION = "1.0.0";

    private static final Logger LOG = Logger.getLogger(TusUploadResource.class);

    private static final String OFFSET_OCTET_STREAM = "application/offset+octet-stream";

    @Inject
    TusRuntimeConfig tusRuntimeConfig;

    @Inject
    UploadStore uploadStore;

    @Inject
    TusUploadAuthorizer authorizer;

    @Inject
    UploadWriter writer;

    @Inject
    UploadConcatenator concatenator;

    @Inject
    UploadEvents events;

    // ---------- OPTIONS: server capabilities ----------

    @OPTIONS
    @Operation(summary = "TUS capability discovery")
    @APIResponse(responseCode = "204", description = "Server capabilities returned in headers")
    public Response options() {
        return Response.noContent()
                .header("Tus-Resumable", TUS_VERSION)
                .header("Tus-Version", TUS_VERSION)
                .header("Tus-Max-Size", tusRuntimeConfig.maxSize().asLongValue())
                .header("Tus-Extension", String.join(",", tusRuntimeConfig.extensions()))
                .header("Tus-Checksum-Algorithm", supports(TusExtensions.CHECKSUM)
                        ? String.join(",", tusRuntimeConfig.checksumAlgorithms())
                        : null)
                .build();
    }

    private boolean supports(String extension) {
        return tusRuntimeConfig.extensions().contains(extension);
    }

    private Duration expiration() {
        return supports(TusExtensions.EXPIRATION) ? tusRuntimeConfig.expiration() : Duration.ZERO;
    }

    // ---------- HEAD: upload status ----------

    @HEAD
    @jakarta.ws.rs.Path("/{uploadID}")
    @Operation(summary = "Query upload status")
    @APIResponse(responseCode = "200", description = "Upload status returned in headers")
    @APIResponse(responseCode = "404", description = "Upload not found")
    @APIResponse(responseCode = "410", description = "Upload expired")
    public Uni<Response> head(
            @PathParam("uploadID") String uploadID,
            @HeaderParam("Tus-Resumable") String tusResumable,
            @Context SecurityContext securityContext) {

        if (tusResumable == null || !tusResumable.equals(TUS_VERSION)) {
            return Uni.createFrom().item(Response.status(412)
                    .header("Tus-Version", TUS_VERSION)
                    .build());
        }

        if (!TusUtils.isValidUploadId(uploadID)) {
            return Uni.createFrom().item(tus(BAD_REQUEST).entity("Invalid upload ID format").build());
        }

        String currentUserId = getCurrentUserId(securityContext);
        return uploadStore.findUploadInfo(uploadID).chain(infoOpt -> {
            if (infoOpt.isEmpty() || isOwnershipDenied(infoOpt.get(), currentUserId)) {
                return Uni.createFrom().item(tus(NOT_FOUND).build());
            }
            UploadInfo info = infoOpt.get();

            if (isExpired(info)) {
                return discard(uploadID).replaceWith(() -> tus(410).entity("Upload has expired").build());
            }

            if (!info.isFinalConcat()) {
                return Uni.createFrom().item(headResponse(info));
            }

            // Auto-finalize an unfinished concatenation once every partial is complete.
            return detached(concatenator.finalizeIfReady(uploadID, info))
                    .onFailure().recoverWithItem(e -> {
                        LOG.errorf(e, "Failed to concatenate into upload %s", uploadID);
                        return false;
                    })
                    .chain(finalized -> uploadStore.findUploadInfo(uploadID))
                    .map(current -> headResponse(current.orElse(info)));
        });
    }

    private Response headResponse(UploadInfo info) {
        Response.ResponseBuilder builder = tus(OK)
                .header("Cache-Control", "no-store");
        // The concatenation extension: no offset for a final upload until it is concatenated.
        if (!info.isFinalConcat()) {
            builder.header("Upload-Offset", Long.toString(info.getOffset()));
        }

        if (info.getEntityLength() >= 0) {
            builder.header("Upload-Length", Long.toString(info.getEntityLength()));
        }
        if (info.isDeferredLength() && info.getEntityLength() < 0) {
            builder.header("Upload-Defer-Length", "1");
        }
        if (info.getMetadata() != null) {
            builder.header("Upload-Metadata", info.getMetadata());
        }
        if (info.isPartial()) {
            builder.header("Upload-Concat", "partial");
        } else if (info.getUploadConcatMergedValue() != null) {
            builder.header("Upload-Concat", info.getUploadConcatMergedValue());
        }
        String expires = expiresHeader(info);
        if (expires != null) {
            builder.header("Upload-Expires", expires);
        }
        return builder.build();
    }

    // ---------- POST: create upload or final concat ----------

    // No @Blocking anywhere: every store method is asynchronous, so no request thread waits on
    // storage. What still needs a worker is application code — the lifecycle events — and the
    // chains hop onto one before firing them.
    @POST
    @Operation(summary = "Create upload or concatenation")
    @APIResponse(responseCode = "201", description = "Upload created")
    @APIResponse(responseCode = "400", description = "Invalid request")
    @APIResponse(responseCode = "413", description = "Upload size exceeds maximum")
    public Uni<Response> postCreate(
            @HeaderParam("Tus-Resumable") String tusResumable,
            @HeaderParam("Upload-Length") Long uploadLength,
            @HeaderParam("Upload-Concat") String uploadConcat,
            @HeaderParam("Upload-Metadata") String uploadMetadata,
            @HeaderParam("Upload-Defer-Length") Integer uploadDeferLength,
            @HeaderParam("Upload-Checksum") String uploadChecksum,
            @HeaderParam("Content-Length") Long contentLength,
            @Context SecurityContext securityContext,
            @Context RoutingContext routingContext) {
        Uni<Response> result;
        try {
            result = doPost(tusResumable, uploadLength, uploadConcat, uploadMetadata, uploadDeferLength,
                    uploadChecksum, contentLength, securityContext, routingContext);
        } catch (RuntimeException e) {
            result = Uni.createFrom().failure(e);
        }
        return result
                .onFailure().recoverWithItem(e -> {
                    LOG.error("Failed to create an upload", e);
                    return tus(INTERNAL_SERVER_ERROR).entity("Internal server error").build();
                })
                .eventually(() -> UnreadBody.discard(routingContext, contentLength,
                        tusRuntimeConfig.maxChunkSize().asLongValue()));
    }

    private Uni<Response> doPost(String tusResumable, Long uploadLength, String uploadConcat,
            String uploadMetadata, Integer uploadDeferLength, String uploadChecksum, Long contentLength,
            SecurityContext securityContext, RoutingContext routingContext) {
        if (tusResumable == null || !tusResumable.equals(TUS_VERSION)) {
            return Uni.createFrom().item(Response.status(412)
                    .header("Tus-Version", TUS_VERSION)
                    .entity("Tus-Resumable header is required and must be " + TUS_VERSION)
                    .build());
        }

        if (!supports(TusExtensions.CREATION)) {
            return Uni.createFrom().item(tus(METHOD_NOT_ALLOWED).header("Allow", "OPTIONS").build());
        }
        if (uploadConcat != null && !supports(TusExtensions.CONCATENATION)) {
            return Uni.createFrom().item(notSupported(TusExtensions.CONCATENATION));
        }
        if (uploadDeferLength != null && !supports(TusExtensions.CREATION_DEFER_LENGTH)) {
            return Uni.createFrom().item(notSupported(TusExtensions.CREATION_DEFER_LENGTH));
        }

        String concatHeader = uploadConcat == null ? "" : uploadConcat;
        boolean isPartial = "partial".equals(concatHeader);
        boolean isDeferredLength = uploadDeferLength != null && uploadDeferLength == 1;
        String currentUserId = getCurrentUserId(securityContext);

        if (uploadMetadata != null && TusMetadata.parse(uploadMetadata).isEmpty()) {
            return Uni.createFrom().item(tus(BAD_REQUEST).entity("Invalid Upload-Metadata header").build());
        }

        if (concatHeader.startsWith("final;")) {
            return createFinalConcat(uploadConcat, uploadMetadata, currentUserId, uploadUrl(routingContext, ""));
        }

        if (uploadLength == null && !isDeferredLength) {
            return Uni.createFrom().item(tus(BAD_REQUEST)
                    .entity("Upload-Length or Upload-Defer-Length: 1 is required").build());
        }

        long uploadSize = isDeferredLength ? -1 : uploadLength;
        if (!isDeferredLength && uploadSize < 0) {
            return Uni.createFrom().item(tus(BAD_REQUEST).entity("Upload-Length must be non-negative").build());
        }
        if (!isDeferredLength && uploadSize > tusRuntimeConfig.maxSize().asLongValue()) {
            return Uni.createFrom().item(tus(REQUEST_ENTITY_TOO_LARGE).build());
        }

        BodyChecksum checksum = bodyChecksum(uploadChecksum);
        if (checksum.error() != null) {
            return Uni.createFrom().item(tus(BAD_REQUEST).entity(checksum.error()).build());
        }

        UploadInfo info = UploadRecords.newUpload(uploadSize, uploadMetadata, isPartial, isDeferredLength,
                currentUserId, expiration());
        final long size = uploadSize;
        final boolean deferred = isDeferredLength;
        final boolean partial = isPartial;

        // Detached: a client that goes away while its upload is being created must not leave half of it.
        return detached(uploadStore.createUpload(info)
                .onFailure().recoverWithUni(e -> {
                    LOG.error("The upload store failed to create an upload", e);
                    return Uni.createFrom().nullItem();
                })
                .chain(uploadId -> uploadId == null
                        ? Uni.createFrom().item(tus(INTERNAL_SERVER_ERROR).build())
                        : afterCreate(uploadId, info, size, deferred, partial, uploadMetadata,
                                checksum, contentLength, routingContext)));
    }

    /**
     * The part of creation that follows the store having a record: events, then the optional
     * body. Runs on a worker — the events reach application code, which may do anything — and
     * inside the chain, so an observer has run before the client sees the Location.
     */
    private Uni<Response> afterCreate(String uploadId, UploadInfo info, long uploadSize, boolean isDeferredLength,
            boolean isPartial, String uploadMetadata, BodyChecksum checksum, Long contentLength,
            RoutingContext routingContext) {
        return Uni.createFrom().voidItem()
                .emitOn(Infrastructure.getDefaultWorkerPool())
                .chain(() -> announceAndWrite(uploadId, info, uploadSize, isDeferredLength, isPartial,
                        uploadMetadata, checksum, contentLength, routingContext));
    }

    private Uni<Response> announceAndWrite(String uploadId, UploadInfo info, long uploadSize,
            boolean isDeferredLength, boolean isPartial, String uploadMetadata,
            BodyChecksum checksum, Long contentLength, RoutingContext routingContext) {
        events.uploadCreated(uploadId, uploadSize, isDeferredLength, isPartial, uploadMetadata,
                info.getUploaderId());

        // A zero-length upload is complete the moment it exists; there will never be a chunk
        // to make the transition.
        if (!isDeferredLength && uploadSize == 0) {
            events.uploadCompleted(uploadId, info);
        }

        String location = uploadUrl(routingContext, uploadId);
        String expires = expiresHeader(info);

        // Without a Content-Length, HTTP/1.1 announces a body with Transfer-Encoding: chunked;
        // HTTP/2 and HTTP/3 have no such header — a streamed body is just DATA frames — so there the
        // creation-with-upload content type is what tells a body from a plain creation.
        String contentType = routingContext.request().getHeader("Content-Type");
        boolean hasBody = contentLength != null ? contentLength > 0
                : "chunked".equalsIgnoreCase(routingContext.request().getHeader("Transfer-Encoding"))
                        || (TusUtils.isMultiplexed(routingContext.request().version())
                                && contentType != null && contentType.startsWith(OFFSET_OCTET_STREAM));

        if (!hasBody || !supports(TusExtensions.CREATION_WITH_UPLOAD)) {
            return Uni.createFrom().item(createdResponse(location, expires, isDeferredLength, null));
        }

        // Creation-with-upload: the body is the first chunk.
        if (contentType == null || !contentType.startsWith(OFFSET_OCTET_STREAM)) {
            return discard(uploadId).replaceWith(() -> tus(BAD_REQUEST)
                    .entity("Content-Type must be " + OFFSET_OCTET_STREAM + " for creation-with-upload")
                    .build());
        }
        if (contentLength != null && contentLength > tusRuntimeConfig.maxChunkSize().asLongValue()) {
            return discard(uploadId).replaceWith(() -> tus(REQUEST_ENTITY_TOO_LARGE)
                    .entity("Chunk size exceeds maximum allowed size").build());
        }
        if (!isDeferredLength && contentLength != null && contentLength > uploadSize) {
            return discard(uploadId).replaceWith(() -> tus(REQUEST_ENTITY_TOO_LARGE)
                    .entity("Body exceeds declared Upload-Length").build());
        }

        return uploadStore.acquireLock(uploadId).chain(acquired -> {
            if (acquired.isEmpty()) {
                return Uni.createFrom().item(tus(423).entity("Upload is currently being processed").build());
            }
            UploadLock lock = acquired.get();
            return writer.write(lock, info, 0, routingContext, checksum.expected(), checksum.digest(), contentLength,
                    // The client does not know the upload yet, so it cannot resume.
                    false)
                    .onItem().transform(newOffset -> createdResponse(location, expires, isDeferredLength, newOffset))
                    .onFailure(ChunkLimitExceededException.class)
                    .recoverWithItem(e -> tus(REQUEST_ENTITY_TOO_LARGE).entity(e.getMessage()).build())
                    .plug(u -> recoverWriteFailures(u, uploadId))
                    .eventually(() -> uploadStore.releaseLock(lock))
                    // The client gets an error and no Location, so it will create again rather
                    // than resume: leaving the upload behind only makes work for the cleanup jobs.
                    .call(response -> response.getStatus() == CREATED.getStatusCode()
                            ? Uni.createFrom().voidItem()
                            : discard(uploadId).replaceWithVoid());
        });
    }

    private Response createdResponse(String location, String expires, boolean deferred, Long offset) {
        Response.ResponseBuilder builder = tus(CREATED).header("Location", location);
        if (expires != null) {
            builder.header("Upload-Expires", expires);
        }
        if (deferred) {
            builder.header("Upload-Defer-Length", "1");
        }
        // Required when the request had a body, even if none of it was accepted.
        if (offset != null) {
            builder.header("Upload-Offset", String.valueOf(offset));
        }
        return builder.build();
    }

    /**
     * The URL path of upload {@code uploadId}, built from the creation request's own path so
     * that it carries {@code quarkus.http.root-path} and {@code quarkus.rest.path}.
     */
    private static String uploadUrl(RoutingContext routingContext, String uploadId) {
        String collection = routingContext.request().path();
        int end = collection.length();
        while (end > 0 && collection.charAt(end - 1) == '/') {
            end--;
        }
        return collection.substring(0, end) + "/" + uploadId;
    }

    // ---------- Concatenation ----------

    private Uni<Response> createFinalConcat(String uploadConcatHeader, String uploadMetadata,
            String currentUserId, String collectionUrl) {
        String[] parts = uploadConcatHeader.substring("final;".length()).trim().split(" ");
        if (parts.length < 1 || (parts.length == 1 && parts[0].isEmpty())) {
            return Uni.createFrom().item(tus(BAD_REQUEST)
                    .entity("Upload-Concat final requires at least one partial upload").build());
        }

        String[] ids = TusUtils.extractPartialUploadIds(parts);
        if (ids.length != parts.length) {
            return Uni.createFrom().item(tus(BAD_REQUEST)
                    .entity("Upload-Concat references an invalid partial upload").build());
        }

        // Bounds the work one request can schedule; otherwise the only ceiling is the
        // HTTP header size limit, which is not a deliberate bound.
        if (ids.length > tusRuntimeConfig.maxConcatParts()) {
            return Uni.createFrom().item(tus(BAD_REQUEST)
                    .entity("Upload-Concat references more than " + tusRuntimeConfig.maxConcatParts()
                            + " partial uploads")
                    .build());
        }

        // Every referenced partial is validated up front. Denied and missing partials share one
        // response so it cannot be used to probe for other users' upload IDs.
        //
        // Repeating a reference is rejected rather than de-duplicated: each occurrence used to
        // be summed and copied, so one uploaded partial could be inflated into a file many times
        // its size.
        Set<String> seen = new HashSet<>();
        for (String partialId : ids) {
            if (!seen.add(partialId)) {
                return Uni.createFrom().item(tus(BAD_REQUEST)
                        .entity("Upload-Concat references the same partial upload more than once").build());
            }
        }

        return Multi.createFrom().iterable(List.of(ids))
                .onItem().transformToUniAndConcatenate(uploadStore::findUploadInfo)
                .collect().asList()
                .chain(partials -> {
                    boolean allPartialsComplete = true;
                    long totalLength = 0;
                    for (Optional<UploadInfo> partialOpt : partials) {
                        if (partialOpt.isEmpty() || isOwnershipDenied(partialOpt.get(), currentUserId)) {
                            return Uni.createFrom().item(mergeFailureResponse());
                        }
                        UploadInfo partial = partialOpt.get();
                        if (!partial.isPartial() || partial.getEntityLength() < 0) {
                            return Uni.createFrom().item(mergeFailureResponse());
                        }
                        if (partial.getOffset() != partial.getEntityLength()) {
                            allPartialsComplete = false;
                        }
                        totalLength += partial.getEntityLength();
                    }

                    if (totalLength > tusRuntimeConfig.maxSize().asLongValue()) {
                        return Uni.createFrom().item(tus(REQUEST_ENTITY_TOO_LARGE)
                                .entity("Concatenated upload would exceed the maximum size").build());
                    }

                    if (!allPartialsComplete && !supports(TusExtensions.CONCATENATION_UNFINISHED)) {
                        return Uni.createFrom().item(notSupported(TusExtensions.CONCATENATION_UNFINISHED));
                    }

                    UploadInfo finalInfo = UploadRecords.newFinalConcat(totalLength, uploadMetadata, currentUserId,
                            List.of(ids), uploadConcatHeader, expiration());
                    final boolean ready = allPartialsComplete;
                    return detached(uploadStore.createUpload(finalInfo)
                            .onFailure().recoverWithUni(e -> {
                                LOG.error("The upload store failed to create a final upload", e);
                                return Uni.createFrom().nullItem();
                            })
                            .chain(finalId -> {
                                if (finalId == null) {
                                    return Uni.createFrom().item(tus(INTERNAL_SERVER_ERROR).build());
                                }
                                Response created = createdResponse(collectionUrl + finalId, expiresHeader(finalInfo), false,
                                        null);
                                if (!ready) {
                                    return Uni.createFrom().item(created);
                                }
                                return concatenator.finalizeIfReady(finalId, finalInfo)
                                        .replaceWith(created)
                                        .onFailure().recoverWithUni(e -> {
                                            LOG.errorf(e, "Failed to concatenate into upload %s", finalId);
                                            return discard(finalId).replaceWith(() -> tus(INTERNAL_SERVER_ERROR)
                                                    .entity("Failed to merge partial uploads").build());
                                        });
                            }));
                });
    }

    // ---------- PATCH: add bytes ----------

    @PATCH
    @jakarta.ws.rs.Path("/{uploadID}")
    @Consumes(OFFSET_OCTET_STREAM)
    @Operation(summary = "Upload a chunk of data")
    @APIResponse(responseCode = "204", description = "Chunk accepted")
    @APIResponse(responseCode = "404", description = "Upload not found")
    @APIResponse(responseCode = "409", description = "Offset mismatch")
    @APIResponse(responseCode = "413", description = "Chunk size exceeds maximum")
    @APIResponse(responseCode = "423", description = "Upload locked")
    @APIResponse(responseCode = "460", description = "Checksum mismatch")
    public Uni<Response> patch(
            @PathParam("uploadID") String uploadID,
            @HeaderParam("Tus-Resumable") String tusResumable,
            @HeaderParam("Upload-Offset") Long uploadOffset,
            @HeaderParam("Content-Length") Long contentLength,
            @HeaderParam("Upload-Checksum") String uploadChecksum,
            @HeaderParam("Upload-Length") Long uploadLength,
            @Context RoutingContext routingContext,
            @Context SecurityContext securityContext) {
        Uni<Response> result;
        try {
            result = doPatch(uploadID, tusResumable, uploadOffset, contentLength, uploadChecksum, uploadLength,
                    routingContext, securityContext);
        } catch (RuntimeException e) {
            result = Uni.createFrom().failure(e);
        }
        return result
                .onFailure().recoverWithItem(e -> {
                    LOG.errorf(e, "Failed to handle a PATCH on upload %s", uploadID);
                    return tus(INTERNAL_SERVER_ERROR).entity("Internal server error").build();
                })
                .eventually(() -> UnreadBody.discard(routingContext, contentLength,
                        tusRuntimeConfig.maxChunkSize().asLongValue()));
    }

    private Uni<Response> doPatch(String uploadID, String tusResumable, Long uploadOffset, Long contentLength,
            String uploadChecksum, Long uploadLength, RoutingContext routingContext,
            SecurityContext securityContext) {
        if (tusResumable == null || !tusResumable.equals(TUS_VERSION)) {
            return Uni.createFrom().item(Response.status(412)
                    .header("Tus-Version", TUS_VERSION)
                    .entity("Tus-Resumable header is required and must be " + TUS_VERSION)
                    .build());
        }

        if (!TusUtils.isValidUploadId(uploadID)) {
            return Uni.createFrom().item(tus(BAD_REQUEST).entity("Invalid upload ID format").build());
        }

        if (uploadOffset == null || uploadOffset < 0) {
            return Uni.createFrom().item(tus(BAD_REQUEST)
                    .entity("Upload-Offset header is required and must be non-negative").build());
        }

        String currentUserId = getCurrentUserId(securityContext);
        final long offset = uploadOffset;
        return uploadStore.findUploadInfo(uploadID).chain(uploadInfoOpt -> {
            if (uploadInfoOpt.isEmpty() || isOwnershipDenied(uploadInfoOpt.get(), currentUserId)) {
                return Uni.createFrom().item(tus(NOT_FOUND).build());
            }

            UploadInfo info = uploadInfoOpt.get();

            if (isExpired(info)) {
                return discard(uploadID).replaceWith(() -> tus(410).entity("Upload has expired").build());
            }

            // TUS spec: PATCH on a final upload URL is forbidden, whether or not the
            // concatenation has been finalized yet (isFinalConcat means "merge still pending").
            if (info.getUploadConcatMergedValue() != null || info.isFinalConcat()) {
                return Uni.createFrom().item(tus(FORBIDDEN)
                        .entity("Cannot patch a final concatenated upload").build());
            }

            if (contentLength != null && contentLength > tusRuntimeConfig.maxChunkSize().asLongValue()) {
                return Uni.createFrom().item(tus(REQUEST_ENTITY_TOO_LARGE)
                        .entity("Chunk size exceeds maximum allowed size").build());
            }

            // Parsed before the lock is taken so that a rejection cannot leak it.
            BodyChecksum checksum = bodyChecksum(uploadChecksum);
            if (checksum.error() != null) {
                return Uni.createFrom().item(tus(BAD_REQUEST).entity(checksum.error()).build());
            }

            return detached(uploadStore.acquireLock(uploadID).chain(acquired -> {
                if (acquired.isEmpty()) {
                    return Uni.createFrom().item(tus(423).entity("Upload is currently being processed").build());
                }
                // From here the lock is held for the whole of the locked section — the checks
                // that need the record as it stands, a deferred length becoming known, and the
                // write — and one eventually releases it whatever happens in there. Detached,
                // because Quarkus REST cancels the response the moment the client goes away,
                // and a cancelled pipeline would skip the release. Validating the offset outside
                // the lock allowed two requests to both pass validation and then write in turn,
                // the second silently overwriting the first.
                UploadLock lock = acquired.get();
                return patchUnderLockValidated(lock, offset, contentLength, uploadLength,
                        checksum.expected(), checksum.digest(), routingContext)
                        .eventually(() -> uploadStore.releaseLock(lock));
            }));
        });
    }

    /**
     * The checks that must happen under the upload's lock — the record as it stands now, a
     * deferred length becoming known, the offset — and then the write. The caller holds the
     * lock and releases it when the returned pipeline terminates; nothing in here does.
     */
    private Uni<Response> patchUnderLockValidated(UploadLock lock, long uploadOffset, Long contentLength,
            Long uploadLength, ChecksumInfo checksumInfo,
            MessageDigest digest, RoutingContext routingContext) {
        String uploadID = lock.uploadId();
        return uploadStore.findUploadInfo(uploadID).chain(lockedInfoOpt -> {
            if (lockedInfoOpt.isEmpty()) {
                return Uni.createFrom().item(tus(NOT_FOUND).build());
            }
            UploadInfo info = lockedInfoOpt.get();

            // Nothing is changed before every check has passed: the spec wants a refused PATCH
            // to leave the upload as it was, its deferred length included.
            if (uploadOffset != info.getOffset()) {
                return Uni.createFrom().item(tus(CONFLICT)
                        .header("Upload-Offset", String.valueOf(info.getOffset()))
                        .entity("Upload offset mismatch").build());
            }

            // Per the creation-defer-length extension, Upload-Length may be announced on ANY
            // PATCH, not necessarily the first one carrying data -- a client streaming a
            // source of unknown length has to send chunks while the length is still
            // deferred, and only learns (and declares) it once its source runs dry. So a
            // PATCH that leaves the length still deferred is not itself an error.
            boolean deferred = info.isDeferredLength() && info.getEntityLength() < 0;
            boolean declaresLength = deferred && uploadLength != null;
            if (declaresLength) {
                if (uploadLength < 0 || uploadLength > tusRuntimeConfig.maxSize().asLongValue()) {
                    return Uni.createFrom().item(tus(BAD_REQUEST).entity("Failed to set upload length").build());
                }
                // Bytes already stored past the declared length contradict it.
                if (uploadLength < info.getOffset()) {
                    return Uni.createFrom().item(tus(BAD_REQUEST)
                            .entity("Upload-Length is below the upload's current offset").build());
                }
            }

            long entityLength = declaresLength ? uploadLength : info.getEntityLength();
            if (entityLength >= 0 && contentLength != null
                    && !fitsWithin(contentLength, uploadOffset, entityLength)) {
                return Uni.createFrom().item(
                        tus(CONFLICT).entity("Chunk exceeds declared upload size").build());
            }

            // While the length stays deferred there is no entity length to check against -- so
            // nothing else stops a client from PATCHing data forever without ever declaring it.
            // Enforce the server-wide cap directly against the running offset instead, the same
            // limit and same 413 the declared-length paths already use.
            if (entityLength < 0 && contentLength != null
                    && !fitsWithin(contentLength, uploadOffset, tusRuntimeConfig.maxSize().asLongValue())) {
                return Uni.createFrom().item(
                        tus(REQUEST_ENTITY_TOO_LARGE).entity("Upload exceeds maximum allowed size").build());
            }

            Uni<UploadInfo> current = declaresLength ? declareLength(lock, info, uploadLength)
                    : Uni.createFrom().item(info);
            return current.chain(record -> patchUnderLock(lock, record, uploadOffset, routingContext,
                    checksumInfo, digest, contentLength))
                    .plug(u -> recoverWriteFailures(u, uploadID));
        });
    }

    /**
     * Stores the length of an upload whose length was deferred, and resolves to the new record. The
     * change is made on a copy, so that a store which fails to persist it keeps the old one.
     */
    private Uni<UploadInfo> declareLength(UploadLock lock, UploadInfo info, long uploadLength) {
        String uploadID = lock.uploadId();
        UploadInfo declared = UploadInfo.fromJson(info.toJson());
        declared.setEntityLength(uploadLength);
        declared.setDeferredLength(false);
        declared.setLastActivity(Instant.now());
        return uploadStore.updateUploadInfo(lock, declared)
                // Observers are application code and must not run on the event loop the store
                // may have answered on.
                .emitOn(Infrastructure.getDefaultWorkerPool())
                .invoke(() -> {
                    events.lengthKnown(uploadID, uploadLength, declared.getOffset());
                    LOG.debugf("Upload %s: the client declared a length of %d", uploadID, uploadLength);
                    // The declaring PATCH itself may carry no data (data-first, declare-last):
                    // all the bytes already landed while the length was still deferred, so the
                    // offset already equals the length being declared here and nothing downstream
                    // will ever see the write that "reaches" it. Fire completion now instead.
                    // Covers uploadLength==0 too, since offset is then also 0.
                    if (declared.getOffset() == uploadLength) {
                        events.uploadCompleted(uploadID, declared);
                    }
                })
                .replaceWith(declared);
    }

    /**
     * Writes the body and builds the response. The caller holds the upload's lock for the
     * whole of the returned pipeline and releases it afterwards.
     */
    private Uni<Response> patchUnderLock(UploadLock lock, UploadInfo info, long uploadOffset,
            RoutingContext routingContext, ChecksumInfo checksumInfo,
            MessageDigest digest, Long contentLength) {
        String uploadID = lock.uploadId();
        final String expires = expiresHeader(info);
        final long entityLength = info.getEntityLength();

        // Some clients poll with an empty PATCH; the store never sees a chunk it could not write.
        Uni<Long> write = contentLength != null && contentLength == 0
                ? writer.writeNothing(uploadID, uploadOffset, entityLength)
                : writer.write(lock, info, uploadOffset, routingContext, checksumInfo, digest,
                        contentLength, true);

        return write
                .onItem().transform(newOffset -> {
                    Response.ResponseBuilder builder = tus(NO_CONTENT)
                            .header("Upload-Offset", String.valueOf(newOffset));
                    if (expires != null) {
                        builder.header("Upload-Expires", expires);
                    }
                    return builder.build();
                });
    }

    /**
     * Runs {@code pipeline} to its natural end even if Quarkus REST cancels the response — which
     * it does the moment the client goes away. Cancellation would skip every failure handler in
     * the write pipeline: the abort the store was promised, the events after a commit that
     * already happened, the completion. Detached, a disconnect instead surfaces as the body
     * stream's own failure and takes the ordinary abort → release path; the response simply
     * has nobody left to read it.
     */
    private static <T> Uni<T> detached(Uni<T> pipeline) {
        return Uni.createFrom().emitter(emitter -> pipeline.subscribe().with(emitter::complete, emitter::fail));
    }

    /** Maps the failures {@link UploadWriter} can produce to their TUS responses. */
    private Uni<Response> recoverWriteFailures(Uni<Response> write, String uploadID) {
        return write
                .onFailure(OffsetMismatchException.class).recoverWithItem(e -> {
                    long expected = ((OffsetMismatchException) e).getExpectedOffset();
                    LOG.debugf("Upload %s: refused a chunk at a stale offset: %s", uploadID, e.getMessage());
                    return tus(CONFLICT)
                            .header("Upload-Offset", String.valueOf(expected))
                            .entity("Upload offset mismatch").build();
                })
                .onFailure(UploadLockLostException.class).recoverWithItem(e -> {
                    LOG.debugf("Upload %s: another request took the lock over, this chunk is discarded", uploadID);
                    return tus(423).entity("Upload is currently being processed").build();
                })
                .onFailure(ChecksumMismatch.class).recoverWithItem(e -> {
                    LOG.debugf("Upload %s: the checksum of a chunk does not match", uploadID);
                    return tus(460).entity("Checksum mismatch").build();
                })
                .onFailure(ChunkLimitExceededException.class).recoverWithItem(e -> {
                    ChunkLimitExceededException limit = (ChunkLimitExceededException) e;
                    return switch (limit.kind()) {
                        case CHUNK_SIZE ->
                            tus(REQUEST_ENTITY_TOO_LARGE).entity("Chunk size exceeds maximum allowed size").build();
                        case MAX_SIZE ->
                            tus(REQUEST_ENTITY_TOO_LARGE).entity("Upload exceeds maximum allowed size").build();
                        case ENTITY_LENGTH ->
                            tus(CONFLICT).entity("Chunk exceeds declared upload size").build();
                    };
                })
                .onFailure(UploadNotFoundException.class).recoverWithItem(e -> tus(NOT_FOUND).build())
                .onFailure().recoverWithItem(e -> {
                    LOG.errorf(e, "Failed to write to upload %s", uploadID);
                    return tus(INTERNAL_SERVER_ERROR).entity("Internal server error").build();
                });
    }

    private static boolean fitsWithin(long contentLength, long offset, long entityLength) {
        try {
            return Math.addExact(contentLength, offset) <= entityLength;
        } catch (ArithmeticException e) {
            return false;
        }
    }

    // ---------- DELETE: termination extension ----------

    @DELETE
    @jakarta.ws.rs.Path("/{uploadID}")
    @Operation(summary = "Terminate and delete upload")
    @APIResponse(responseCode = "204", description = "Upload terminated")
    public Uni<Response> delete(
            @PathParam("uploadID") String uploadID,
            @HeaderParam("Tus-Resumable") String tusResumable,
            @Context SecurityContext securityContext) {
        if (tusResumable == null || !tusResumable.equals(TUS_VERSION)) {
            return Uni.createFrom().item(Response.status(412)
                    .header("Tus-Version", TUS_VERSION)
                    .build());
        }

        if (!supports(TusExtensions.TERMINATION)) {
            return Uni.createFrom().item(tus(METHOD_NOT_ALLOWED).header("Allow", "HEAD, PATCH").build());
        }

        if (!TusUtils.isValidUploadId(uploadID)) {
            return Uni.createFrom().item(tus(BAD_REQUEST).entity("Invalid upload ID format").build());
        }

        String currentUserId = getCurrentUserId(securityContext);
        return uploadStore.findUploadInfo(uploadID).chain(infoOpt -> {
            if (infoOpt.isPresent() && isOwnershipDenied(infoOpt.get(), currentUserId)) {
                return Uni.createFrom().item(tus(NOT_FOUND).build());
            }
            // A write holding the lock means the client should retry.
            return detached(discard(uploadID, true))
                    .map(outcome -> {
                        if (outcome == Discard.LOCKED) {
                            return tus(423).entity("Upload is currently being processed").build();
                        }
                        if (outcome == Discard.ABSENT) {
                            return tus(NOT_FOUND).build();
                        }
                        LOG.debugf("Upload %s: terminated by the client", uploadID);
                        return tus(NO_CONTENT).build();
                    });
        });
    }

    // ---------- helpers ----------

    private enum Discard {
        REMOVED,
        ABSENT,
        LOCKED
    }

    /**
     * Discards an upload the way every path in here must: under its lock, so nothing is deleted
     * underneath an in-flight write, and with the framework's own progress bookkeeping cleared.
     */
    private Uni<Discard> discard(String uploadId) {
        return discard(uploadId, false);
    }

    /** @param terminated whether the client asked for it, which is announced before the streams close */
    private Uni<Discard> discard(String uploadId, boolean terminated) {
        return uploadStore.acquireLock(uploadId).chain(acquired -> {
            if (acquired.isEmpty()) {
                return Uni.createFrom().item(Discard.LOCKED);
            }
            UploadLock lock = acquired.get();
            return uploadStore.discardUpload(lock)
                    .eventually(() -> uploadStore.releaseLock(lock))
                    .emitOn(Infrastructure.getDefaultWorkerPool())
                    .invoke(removed -> {
                        if (removed && terminated) {
                            events.uploadTerminated(uploadId);
                        }
                        events.uploadDiscarded(uploadId);
                    })
                    .map(removed -> removed ? Discard.REMOVED : Discard.ABSENT)
                    .onFailure(UploadLockLostException.class).recoverWithItem(Discard.LOCKED);
        });
    }

    private Response notSupported(String extension) {
        return tus(BAD_REQUEST).entity("The server does not support the " + extension + " extension").build();
    }

    private Response.ResponseBuilder tus(Response.Status status) {
        return Response.status(status).header("Tus-Resumable", TUS_VERSION);
    }

    private Response.ResponseBuilder tus(int status) {
        return Response.status(status).header("Tus-Resumable", TUS_VERSION);
    }

    private static boolean isExpired(UploadInfo info) {
        return info.getExpiresAt() != null && Instant.now().isAfter(info.getExpiresAt());
    }

    /** The preferred HTTP date format (RFC 9110, 5.6.7). The JDK's RFC 1123 formatter prints one-digit days as such. */
    private static final DateTimeFormatter HTTP_DATE = DateTimeFormatter
            .ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.ENGLISH).withZone(ZoneOffset.UTC);

    private static String expiresHeader(UploadInfo info) {
        if (info.getExpiresAt() == null) {
            return null;
        }
        return HTTP_DATE.format(info.getExpiresAt());
    }

    private String getCurrentUserId(SecurityContext securityContext) {
        return authorizer.currentUserId(securityContext);
    }

    private boolean isOwnershipDenied(UploadInfo info, String currentUserId) {
        return authorizer.isDenied(info, currentUserId);
    }

    /** What a request says about the checksum of its body; {@code error} is set if that is not usable. */
    private record BodyChecksum(ChecksumInfo expected, MessageDigest digest, String error) {
    }

    /**
     * A blank header is treated as absent. One that is present but unusable is a client error, not
     * something to skip: the client believes that its data is being verified.
     */
    private BodyChecksum bodyChecksum(String header) {
        if (header == null || header.isBlank()) {
            return new BodyChecksum(null, null, null);
        }
        Optional<ChecksumInfo> parsed = TusUtils.parseChecksumHeader(header);
        if (parsed.isEmpty()) {
            return new BodyChecksum(null, null, "Malformed Upload-Checksum header");
        }
        Optional<MessageDigest> digest = isSupportedChecksumAlgorithm(parsed.get().algorithm())
                ? ChunkStream.digestFor(parsed.get().algorithm())
                : Optional.empty();
        if (digest.isEmpty()) {
            return new BodyChecksum(null, null, "Unsupported checksum algorithm");
        }
        return new BodyChecksum(parsed.get(), digest.get(), null);
    }

    private boolean isSupportedChecksumAlgorithm(String algorithm) {
        if (algorithm == null || algorithm.isBlank() || !supports(TusExtensions.CHECKSUM)) {
            return false;
        }
        for (String supported : tusRuntimeConfig.checksumAlgorithms()) {
            if (supported.equalsIgnoreCase(algorithm.trim())) {
                return true;
            }
        }
        return false;
    }

    private Response mergeFailureResponse() {
        return tus(BAD_REQUEST)
                .entity("Failed to merge partial uploads - ensure all partials exist")
                .build();
    }
}
