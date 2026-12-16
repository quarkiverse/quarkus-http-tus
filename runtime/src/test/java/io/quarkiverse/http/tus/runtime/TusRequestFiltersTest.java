package io.quarkiverse.http.tus.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.Response;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;

/** The filters run for every request of the application, so they must leave the other endpoints alone. */
class TusRequestFiltersTest {

    private final TusMethodOverrideFilter override = new TusMethodOverrideFilter();
    private final TusResumableResponseFilter resumable = new TusResumableResponseFilter();

    @BeforeEach
    void setUp() {
        override.buildTimeConfig = mock(TusBuildTimeConfig.class);
        when(override.buildTimeConfig.methodOverrideEnabled()).thenReturn(true);
    }

    private static ContainerRequestContext post(String path, String method) {
        ContainerRequestContext request = mock(ContainerRequestContext.class, RETURNS_DEEP_STUBS);
        when(request.getMethod()).thenReturn("POST");
        when(request.getUriInfo().getPath()).thenReturn(path);
        when(request.getHeaderString(TusMethodOverrideFilter.OVERRIDE_HEADER)).thenReturn(method);
        return request;
    }

    @Test
    void aPostCanStandForAnotherMethod() {
        ContainerRequestContext request = post("/tus/u1", " patch ");
        override.filter(request);
        verify(request).setMethod("PATCH");
    }

    @Test
    void refusesAMethodThatTheProtocolDoesNotUse() {
        ContainerRequestContext request = post("/tus/u1", "TRACE");
        override.filter(request);
        ArgumentCaptor<Response> response = ArgumentCaptor.forClass(Response.class);
        verify(request).abortWith(response.capture());
        assertEquals(400, response.getValue().getStatus());
        verify(request, never()).setMethod(any());
    }

    @Test
    void doesNotOverrideElsewhere() {
        assertNotOverridden(post("/orders/1", "DELETE"));
        assertNotOverridden(post("/tus/u1", null));
        assertNotOverridden(post("/tus/u1", " "));
        when(override.buildTimeConfig.methodOverrideEnabled()).thenReturn(false);
        assertNotOverridden(post("/tus/u1", "DELETE"));
    }

    private void assertNotOverridden(ContainerRequestContext request) {
        override.filter(request);
        verify(request, never()).setMethod(any());
        verify(request, never()).abortWith(any());
    }

    @Test
    void onlyResponsesOfTheEndpointsHaveTheProtocolHeader() {
        ContainerResponseContext response = mock(ContainerResponseContext.class);
        when(response.getHeaders()).thenReturn(new MultivaluedHashMap<>());

        resumable.filter(post("/orders", null), response);
        assertFalse(response.getHeaders().containsKey("Tus-Resumable"));

        resumable.filter(post("/tus", null), response);
        assertEquals("1.0.0", response.getHeaders().getFirst("Tus-Resumable"));
    }
}
