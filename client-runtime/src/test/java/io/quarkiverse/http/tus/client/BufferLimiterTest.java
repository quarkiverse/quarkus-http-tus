package io.quarkiverse.http.tus.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import io.quarkiverse.http.tus.client.error.TusClientException;
import io.smallrye.mutiny.Multi;
import io.vertx.core.buffer.Buffer;

/** Cuts one chunk out of a source. */
class BufferLimiterTest {

    private static String read(Multi<Buffer> source, long maxBytes) {
        return BufferLimiter.limit(source, maxBytes)
                .collect().in(Buffer::buffer, Buffer::appendBuffer)
                .await().atMost(Duration.ofSeconds(5)).toString();
    }

    private static Multi<Buffer> source(String... parts) {
        return Multi.createFrom().items(parts).map(Buffer::buffer);
    }

    @Test
    void endsAtTheLimit() {
        assertEquals("abcd", read(source("abc", "def", "ghi"), 4));
        assertEquals("abcdef", read(source("abc", "def", "ghi"), 6));
        assertEquals("abc", read(source("abc"), 3));
    }

    @Test
    void readsNothingForAnEmptyChunk() {
        AtomicBoolean read = new AtomicBoolean();
        assertEquals("", read(source("abc").onSubscription().invoke(() -> read.set(true)), 0));
        assertEquals(false, read.get());
    }

    @Test
    void stopsReadingTheSourceAtTheLimit() {
        AtomicBoolean cancelled = new AtomicBoolean();
        Multi<Buffer> endless = Multi.createBy().repeating().supplier(() -> Buffer.buffer("abc")).indefinitely()
                .onCancellation().invoke(() -> cancelled.set(true));
        assertEquals("abcabca", read(endless, 7));
        assertTrue(cancelled.get());
    }

    @Test
    void aSourceThatEndsEarlyIsAFailure() {
        var e = assertThrows(TusClientException.class, () -> read(source("abc"), 5));
        assertTrue(e.getMessage().contains("expected 5 bytes, got 3"), e.getMessage());
    }

    @Test
    void passesOnTheFailureOfTheSource() {
        Multi<Buffer> broken = Multi.createBy().concatenating().streams(source("abc"),
                Multi.createFrom().failure(new IllegalStateException("disk")));
        assertEquals("disk", assertThrows(IllegalStateException.class, () -> read(broken, 5)).getMessage());
    }

    /** A source may deliver more than was asked for after the limit, which must not add bytes. */
    @Test
    void ignoresWhatComesAfterTheLimit() {
        Multi<Buffer> eager = Multi.createFrom().emitter(emitter -> {
            emitter.emit(Buffer.buffer("abc")).emit(Buffer.buffer("def")).complete();
        });
        assertEquals("abc", read(eager, 3));
    }
}
