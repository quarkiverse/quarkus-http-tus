package io.quarkiverse.http.tus.runtime;

import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;

/**
 * Ends a request body that the resource did not read, because it refused the request. Otherwise the
 * body stays paused in Vert.x, and the next request on the connection waits behind it.
 */
final class UnreadBody {

    private static final String READ = UnreadBody.class.getName() + ".read";

    private UnreadBody() {
    }

    /** Someone reads the body of this request, so there is nothing to discard. */
    static void markRead(RoutingContext routingContext) {
        routingContext.put(READ, Boolean.TRUE);
    }

    /**
     * Reads and drops the body, unless its declared length is above {@code limit}. Then the client is
     * cut off after the response. HTTP/2 and HTTP/3 carry other requests on the same connection, so
     * there only the stream of this request is reset.
     */
    static void discard(RoutingContext routingContext, Long contentLength, long limit) {
        HttpServerRequest request = routingContext.request();
        if (routingContext.get(READ) != null || request.isEnded()) {
            return;
        }
        if (contentLength != null && contentLength > limit) {
            if (TusUtils.isMultiplexed(request.version())) {
                // A reset with no error after a complete response tells the client to stop sending (RFC 9113, 8.1).
                routingContext.response().endHandler(v -> routingContext.response().reset());
            } else {
                routingContext.response().endHandler(v -> request.connection().close());
            }
            return;
        }
        request.handler(null);
        request.resume();
    }
}
