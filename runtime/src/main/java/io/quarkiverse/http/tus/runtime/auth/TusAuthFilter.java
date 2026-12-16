package io.quarkiverse.http.tus.runtime.auth;

import jakarta.inject.Inject;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.Provider;

import io.quarkiverse.http.tus.runtime.TusUtils;
import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;

@Provider
public class TusAuthFilter implements ContainerRequestFilter {

    @Inject
    TusBuildTimeConfig buildTimeConfig;

    @Override
    public void filter(ContainerRequestContext requestContext) {
        if (!buildTimeConfig.authEnabled()) {
            return;
        }

        // Matched against where the endpoints are actually mounted, never against
        // configuration: a mismatch would silently let every TUS request through.
        if (!TusUtils.isTusPath(requestContext.getUriInfo().getPath())) {
            return;
        }

        // Allow OPTIONS through unconditionally (TUS discovery)
        if ("OPTIONS".equalsIgnoreCase(requestContext.getMethod())) {
            return;
        }

        if (requestContext.getSecurityContext().getUserPrincipal() == null) {
            requestContext.abortWith(
                    Response.status(Response.Status.UNAUTHORIZED)
                            .entity("Authentication required")
                            .build());
        }
    }

}
