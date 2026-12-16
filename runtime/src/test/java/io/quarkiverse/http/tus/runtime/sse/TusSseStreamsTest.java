package io.quarkiverse.http.tus.runtime.sse;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import jakarta.ws.rs.sse.OutboundSseEvent;
import jakarta.ws.rs.sse.Sse;
import jakarta.ws.rs.sse.SseEventSink;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import io.quarkiverse.http.tus.runtime.TestConfig;
import io.quarkiverse.http.tus.runtime.model.UploadProgress;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;

/** A browser may go away at any time, and a stream that fails must neither stay open nor break the upload. */
class TusSseStreamsTest {

    private final TusSseStreams streams = new TusSseStreams();
    private final SseEventSink sink = mock(SseEventSink.class);
    private final OutboundSseEvent.Builder event = mock(OutboundSseEvent.Builder.class, RETURNS_SELF);

    @BeforeEach
    void setUp() {
        streams.sse = mock(Sse.class);
        when(streams.sse.newEventBuilder()).thenReturn(event);
        streams.vertx = mock(Vertx.class);
        streams.config = TestConfig.with("sse-hold-open-timeout", "2S");
    }

    private static UploadProgress halfDone() {
        UploadProgress progress = new UploadProgress(10);
        progress.uploadedBytes = 5;
        return progress;
    }

    @Test
    void sendsTheProgress() throws Exception {
        streams.register("u1", sink);
        streams.sendProgress("u1", halfDone());
        verify(event).name("upload-progress");
        verify(event).data("{\"percentage\": 50, \"uploadedBytes\": 5, \"totalBytes\": 10}");
        verify(sink).send(any());
    }

    @Test
    void sendsEventsWithAndWithoutData() throws Exception {
        streams.registerForUpload("u1", sink);
        streams.sendUploadEvent("u1", "scanned", "{\"clean\":true}");
        streams.sendUploadEvent("u1", "stored", null);
        verify(event).data("{\"clean\":true}");
        verify(event).data("{}");
        verify(sink, times(2)).send(any());
    }

    @Test
    void aStreamThatFailsIsClosedAndForgotten() throws Exception {
        when(sink.send(any())).thenThrow(new IllegalStateException("connection reset"));
        doThrow(new IllegalStateException("closed already")).when(sink).close();
        streams.register("u1", sink);
        streams.registerForUpload("u1", sink);

        for (int i = 0; i < 2; i++) {
            streams.sendProgress("u1", halfDone());
            streams.sendUploadEvent("u1", "progress", "{}");
        }

        verify(sink, times(2)).send(any()); // one for each stream
        verify(sink, times(2)).close();
    }

    @Test
    void aStreamThatTheClientClosedIsForgotten() throws Exception {
        when(sink.isClosed()).thenReturn(true, true, false);
        streams.register("u1", sink);
        streams.registerForUpload("u1", sink);

        for (int i = 0; i < 2; i++) {
            streams.sendProgress("u1", halfDone());
            streams.sendUploadEvent("u1", "progress", "{}");
        }

        verify(sink, never()).send(any());
    }

    @Test
    void aNewStreamReplacesTheOldOne() throws Exception {
        SseEventSink next = mock(SseEventSink.class);
        doThrow(new IllegalStateException("closed already")).when(sink).close();
        streams.register("u1", sink);
        streams.register("u1", next);
        streams.register("u1", next);

        streams.sendProgress("u1", halfDone());

        verify(sink).close();
        verify(next, never()).close();
        verify(next).send(any());
    }

    @Test
    void aStreamThatIsClosedIsNotClosedAgain() throws Exception {
        when(sink.isClosed()).thenReturn(true);
        streams.register("u1", sink);
        streams.register("u1", mock(SseEventSink.class));
        streams.register("u2", sink);
        streams.unregister("u2");
        streams.registerForUpload("u1", sink);
        streams.unregisterUpload("u1");
        verify(sink, never()).close();
    }

    @Test
    void aFailureToCloseIsIgnored() throws Exception {
        doThrow(new IllegalStateException("connection reset")).when(sink).close();
        streams.register("u1", sink);
        streams.registerForUpload("u1", sink);
        streams.unregister("u1");
        streams.unregisterUpload("u1");
        verify(sink, times(2)).close();
    }

    @Test
    void completionClosesTheStream() throws Exception {
        streams.registerForUpload("u1", sink);
        streams.onUploadCompleted("u1");
        verify(sink).close();
    }

    /** The application may never finish the work for which it holds the stream open. */
    @Test
    void aHeldStreamStaysOpenUntilTheTimeout() throws Exception {
        streams.registerForUpload("u1", sink);
        streams.holdOpen("u1");
        when(streams.vertx.setTimer(anyLong(), any())).thenReturn(7L, 8L);

        streams.onUploadCompleted("u1");
        streams.onUploadDiscarded("u1");
        verify(sink, never()).close();

        streams.onUploadCompleted("u1");
        verify(streams.vertx).cancelTimer(7L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Handler<Long>> timeout = ArgumentCaptor.forClass(Handler.class);
        verify(streams.vertx, times(2)).setTimer(eq(2_000L), timeout.capture());
        timeout.getValue().handle(8L);
        verify(sink).close();
    }

    @Test
    void aHeldStreamOfAnUploadThatNeverCompletedIsClosedWithIt() throws Exception {
        streams.registerForUpload("u1", sink);
        streams.holdOpen("u1");
        streams.onUploadDiscarded("u1");
        verify(sink).close();
    }

    @Test
    void ignoresCallsWithoutAnUploadOrAStream() throws Exception {
        streams.register(null, sink);
        streams.register("u1", null);
        streams.registerForUpload(null, sink);
        streams.registerForUpload("u1", null);
        streams.unregister(null);
        streams.unregisterUpload(null);
        streams.holdOpen(null);
        streams.onUploadCompleted(null);
        streams.onUploadDiscarded(null);
        streams.sendProgress(null, halfDone());
        streams.sendProgress("u1", null);
        streams.sendProgress("u1", halfDone());
        streams.sendUploadEvent(null, "progress", "{}");
        streams.sendUploadEvent("u1", null, "{}");
        streams.sendUploadEvent("u1", "progress", "{}");
        verifyNoInteractions(sink, streams.vertx);
    }
}
