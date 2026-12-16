package io.quarkiverse.http.tus.runtime.ratelimit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.security.Principal;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Response;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import io.quarkiverse.http.tus.runtime.TestConfig;
import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;
import io.quarkus.vertx.http.runtime.CurrentVertxRequest;
import io.vertx.ext.web.RoutingContext;

class TusRateLimitTest {

    private final TusRateLimitService service = new TusRateLimitService();
    private final TusRateLimitFilter filter = new TusRateLimitFilter();

    @BeforeEach
    void setUp() {
        service.tusRuntimeConfig = TestConfig.with("rate-limit-burst-size", "2", "rate-limit-requests-per-minute", "6");
        filter.rateLimitService = service;
        filter.buildTimeConfig = mock(TusBuildTimeConfig.class);
        when(filter.buildTimeConfig.rateLimitEnabled()).thenReturn(true);
        filter.currentVertxRequest = mock(CurrentVertxRequest.class);
    }

    private static ContainerRequestContext request(String method, String path, String user) {
        ContainerRequestContext request = mock(ContainerRequestContext.class, RETURNS_DEEP_STUBS);
        when(request.getMethod()).thenReturn(method);
        when(request.getUriInfo().getPath()).thenReturn(path);
        when(request.getSecurityContext().getUserPrincipal()).thenReturn(user == null ? null : (Principal) () -> user);
        return request;
    }

    /** Sends the request three times, which is one more than the limit allows at once. */
    private ContainerRequestContext exceed(ContainerRequestContext request) {
        for (int i = 0; i < 3; i++) {
            filter.filter(request);
        }
        return request;
    }

    @Test
    void eachClientHasItsOwnLimit() {
        assertTrue(service.tryConsume("a").allowed());
        assertTrue(service.tryConsume("a").allowed());
        TusRateLimitService.RateLimitResult refused = service.tryConsume("a");
        assertFalse(refused.allowed());
        assertTrue(refused.retryAfterMs() > 9_000 && refused.retryAfterMs() <= 10_000, refused.toString());
        assertTrue(service.tryConsume("b").allowed());
    }

    @Test
    void forgetsOnlyTheClientsThatWentAway() {
        exceed(request("POST", "/tus", "a"));
        service.cleanupIdleBuckets();
        assertFalse(service.tryConsume("a").allowed());

        service.removeBucketsUnusedSince(System.currentTimeMillis() + 1_000);
        assertTrue(service.tryConsume("a").allowed());
    }

    @Test
    void tellsTheClientWhenToTryAgain() {
        ContainerRequestContext request = exceed(request("POST", "/tus", "alice"));
        ArgumentCaptor<Response> response = ArgumentCaptor.forClass(Response.class);
        verify(request, times(1)).abortWith(response.capture());
        assertEquals(429, response.getValue().getStatus());
        assertEquals("10", response.getValue().getHeaderString("Retry-After"));
    }

    /** Users behind one address do not use up each other's limit. */
    @Test
    void usersAreToldApartByName() {
        exceed(request("PATCH", "/tus/u1", "alice"));
        ContainerRequestContext other = request("PATCH", "/tus/u1", "bob");
        filter.filter(other);
        verify(other, never()).abortWith(any());
    }

    @Test
    void anonymousClientsAreToldApartByAddress() {
        RoutingContext connection = mock(RoutingContext.class, RETURNS_DEEP_STUBS);
        when(filter.currentVertxRequest.getCurrent()).thenReturn(connection);
        when(connection.request().remoteAddress().hostAddress()).thenReturn("192.0.2.1");
        verify(exceed(request("POST", "/tus", null))).abortWith(any());

        when(connection.request().remoteAddress().hostAddress()).thenReturn("192.0.2.2");
        ContainerRequestContext other = request("POST", "/tus", null);
        filter.filter(other);
        verify(other, never()).abortWith(any());
    }

    /** An unknown address must not be a way around the limit. */
    @Test
    void clientsWithoutAnAddressShareOneLimit() {
        verify(exceed(request("POST", "/tus", null))).abortWith(any());

        RoutingContext connection = mock(RoutingContext.class, RETURNS_DEEP_STUBS);
        when(filter.currentVertxRequest.getCurrent()).thenReturn(connection);
        when(connection.request().remoteAddress().hostAddress()).thenReturn(null);
        ContainerRequestContext next = request("POST", "/tus", null);
        filter.filter(next);
        verify(next).abortWith(any());
    }

    @Test
    void leavesOtherRequestsAlone() {
        verify(exceed(request("HEAD", "/tus/u1", "alice")), never()).abortWith(any());
        verify(exceed(request("POST", "/orders", "alice")), never()).abortWith(any());
        when(filter.buildTimeConfig.rateLimitEnabled()).thenReturn(false);
        verify(exceed(request("POST", "/tus", "alice")), never()).abortWith(any());
    }
}
