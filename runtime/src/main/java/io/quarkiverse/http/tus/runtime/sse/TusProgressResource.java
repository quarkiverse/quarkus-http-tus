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
import jakarta.ws.rs.sse.SseEventSink;

import org.jboss.logging.Logger;

import io.quarkiverse.http.tus.runtime.TusUploadAuthorizer;
import io.quarkiverse.http.tus.runtime.TusUtils;
import io.quarkiverse.http.tus.runtime.UploadProgressService;
import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;
import io.quarkiverse.http.tus.runtime.model.UploadProgress;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkiverse.http.tus.spi.UploadStore;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

@Path("/tus/progress")
public class TusProgressResource {

    private static final Logger LOG = Logger.getLogger(TusProgressResource.class);

    @Inject
    TusBuildTimeConfig buildTimeConfig;

    @Inject
    TusSseStreams sseService;

    @Inject
    UploadProgressService uploadProgressService;

    @Inject
    UploadStore uploadStore;

    @Inject
    TusUploadAuthorizer authorizer;

    private static final Duration STORE_TIMEOUT = Duration.ofSeconds(10);

    // The returned Uni keeps the response uncommitted until the lookup is done: a void sink method
    // would commit the 200 as soon as it returns, and a 404 could no longer be sent.
    @GET
    @Path("/{uploadID}")
    @Produces(MediaType.SERVER_SENT_EVENTS)
    public Uni<Void> streamProgress(
            @PathParam("uploadID") String uploadID,
            @Context SecurityContext securityContext,
            @Context SseEventSink eventSink) {
        if (!buildTimeConfig.sseEnabled()) {
            throw new NotFoundException();
        }

        // The stream reveals an upload's size and live byte counts, and registering a sink
        // displaces any existing subscriber — so an unknown or unowned ID must not get this
        // far. 404 rather than 403 keeps a denial indistinguishable from a missing upload.
        if (!TusUtils.isValidUploadId(uploadID)) {
            throw new NotFoundException();
        }
        String currentUserId = authorizer.currentUserId(securityContext);
        var requestContext = Vertx.currentContext();
        return uploadStore.findUploadInfo(uploadID)
                .ifNoItem().after(STORE_TIMEOUT).fail()
                // A store may complete on any thread; the request goes on where it started.
                .emitOn(command -> requestContext.runOnContext(v -> command.run()))
                .invoke(found -> {
                    UploadInfo info = found.orElse(null);
                    if (info == null || authorizer.isDenied(info, currentUserId)) {
                        throw new NotFoundException();
                    }
                    openStream(uploadID, eventSink);
                })
                // Again, now that the sink is registered: an upload that ended before that sends no
                // progress any more, so nothing else would end this stream.
                .chain(() -> uploadStore.findUploadInfo(uploadID)
                        .ifNoItem().after(STORE_TIMEOUT).fail()
                        .emitOn(command -> requestContext.runOnContext(v -> command.run()))
                        .invoke(found -> endIfOver(uploadID, found.orElse(null)))
                        .onFailure().invoke(e -> LOG.debugf(e, "Upload %s: cannot tell whether it has ended", uploadID))
                        .onFailure().recoverWithNull())
                .replaceWithVoid();
    }

    private void openStream(String uploadID, SseEventSink eventSink) {
        LOG.debugf("Upload %s: a client opened the progress stream", uploadID);
        sseService.register(uploadID, eventSink);

        UploadProgress current = uploadProgressService.getProgress(uploadID);
        if (current != null) {
            sseService.sendProgress(uploadID, current);
        }
    }

    private void endIfOver(String uploadID, UploadInfo info) {
        if (info == null) {
            sseService.unregister(uploadID);
        } else if (!info.isFinalConcat() && info.getOffset() == info.getEntityLength()) {
            UploadProgress done = new UploadProgress(info.getEntityLength());
            done.uploadedBytes = info.getOffset();
            sseService.sendProgress(uploadID, done);
            sseService.unregister(uploadID);
        }
    }
}
