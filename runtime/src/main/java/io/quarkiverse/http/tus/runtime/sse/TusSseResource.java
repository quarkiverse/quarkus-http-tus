package io.quarkiverse.http.tus.runtime.sse;

import java.time.Duration;

import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.SecurityContext;
import jakarta.ws.rs.sse.Sse;
import jakarta.ws.rs.sse.SseEventSink;

import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.runtime.TusUploadAuthorizer;
import io.quarkiverse.http.tus.runtime.TusUtils;
import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

@Path("/tus/events")
public class TusSseResource {

    private static final Logger LOG = Logger.getLogger(TusSseResource.class);

    @Inject
    TusBuildTimeConfig buildTimeConfig;

    @Inject
    TusSseStreams sseService;

    @Inject
    UploadStore uploadStore;

    @Inject
    TusUploadAuthorizer authorizer;

    @Inject
    Sse sse;

    private static final Duration STORE_TIMEOUT = Duration.ofSeconds(10);

    // The returned Uni keeps the response uncommitted until the lookup is done: a void sink method
    // would commit the 200 as soon as it returns, and a 404 could no longer be sent.
    @GET
    @Path("/{uploadId}")
    @Produces(MediaType.SERVER_SENT_EVENTS)
    public Uni<Void> streamUploadEvents(
            @PathParam("uploadId") String uploadId,
            @Context SecurityContext securityContext,
            @Context SseEventSink eventSink) {
        if (!buildTimeConfig.sseEnabled()) {
            throw new NotFoundException();
        }
        if (!TusUtils.isValidUploadId(uploadId)) {
            throw new NotFoundException();
        }

        String currentUserId = authorizer.currentUserId(securityContext);
        var requestContext = Vertx.currentContext();
        return uploadStore.findUploadInfo(uploadId)
                .ifNoItem().after(STORE_TIMEOUT).fail()
                // A store may complete on any thread; the request goes on where it started.
                .emitOn(command -> requestContext.runOnContext(v -> command.run()))
                .invoke(found -> {
                    // Registering a sink displaces any existing subscriber, so an unknown or unowned ID
                    // must not get this far. 404 rather than 403 keeps a denial indistinguishable from a
                    // missing upload.
                    UploadInfo info = found.orElse(null);
                    if (info == null || authorizer.isDenied(info, currentUserId)) {
                        throw new NotFoundException();
                    }
                    openStream(uploadId, eventSink);
                })
                // Again, now that the sink is registered: an upload that ended before that sends no
                // event any more, so nothing else would end this stream.
                .chain(() -> uploadStore.findUploadInfo(uploadId)
                        .ifNoItem().after(STORE_TIMEOUT).fail()
                        .emitOn(command -> requestContext.runOnContext(v -> command.run()))
                        .invoke(found -> endIfOver(uploadId, found.orElse(null)))
                        .onFailure().invoke(e -> LOG.debugf(e, "Upload %s: cannot tell whether it has ended", uploadId))
                        .onFailure().recoverWithNull())
                .replaceWithVoid();
    }

    private void openStream(String uploadId, SseEventSink eventSink) {
        LOG.debugf("Upload %s: a client opened the events stream", uploadId);

        sseService.registerForUpload(uploadId, eventSink);

        try {
            eventSink.send(sse.newEventBuilder()
                    .name("connected")
                    .data("{\"uploadId\": \"" + uploadId + "\"}")
                    .build());
        } catch (Exception e) {
            LOG.debugf("Upload %s: cannot send to the events stream: %s", uploadId, e.getMessage());
            sseService.unregisterUpload(uploadId);
        }
    }

    private void endIfOver(String uploadId, UploadInfo info) {
        if (info == null) {
            sseService.onUploadDiscarded(uploadId);
        } else if (!info.isFinalConcat() && info.getOffset() == info.getEntityLength()) {
            sseService.uploadAlreadyComplete(uploadId, info.getEntityLength());
        }
    }
}
