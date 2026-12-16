package io.quarkiverse.http.tus.runtime;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.SecurityContext;

import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;
import io.quarkiverse.http.tus.spi.UploadInfo;

/**
 * Decides whether a request may act on a given upload.
 * <p>
 * Shared by every endpoint that takes an upload ID — the TUS resource and both SSE streams —
 * so the rule cannot drift between them. Callers answer {@code 404} rather than {@code 403} on
 * denial, keeping the response indistinguishable from an upload that does not exist so it
 * cannot be used to probe for other users' upload IDs.
 */
@ApplicationScoped
public class TusUploadAuthorizer {

    @Inject
    TusBuildTimeConfig tusBuildTimeConfig;

    /**
     * Whether the caller may not act on this upload. Uploads with no recorded uploader —
     * created while authentication was disabled — stay accessible, so enabling auth does not
     * strand them. Pure: the caller passes the record it already fetched, so this never goes
     * to the store.
     */
    public boolean isDenied(UploadInfo info, String currentUserId) {
        if (!tusBuildTimeConfig.authEnabled() || info == null) {
            return false;
        }
        String ownerId = info.getUploaderId();
        return ownerId != null && !ownerId.equals(currentUserId);
    }

    public String currentUserId(SecurityContext securityContext) {
        if (securityContext != null && securityContext.getUserPrincipal() != null) {
            return securityContext.getUserPrincipal().getName();
        }
        return null;
    }
}
