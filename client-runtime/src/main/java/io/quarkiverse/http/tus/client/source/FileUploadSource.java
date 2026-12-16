package io.quarkiverse.http.tus.client.source;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

import io.quarkiverse.http.tus.client.error.TusClientException;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.OpenOptions;
import io.vertx.mutiny.core.file.AsyncFile;

/**
 * An {@link UploadSource} backed by a file on disk.
 *
 * <p>
 * Each {@link #slice(long)} call opens the file afresh via the Vert.x filesystem, on whatever
 * context the caller is subscribing from — {@code AsyncFile} is context-bound, so opening it once and
 * reusing it across subscribers is unsafe. Opening fresh per slice keeps every call independent and
 * makes the source fully re-readable.
 */
class FileUploadSource implements UploadSource {

    private final io.vertx.core.Vertx vertx;
    private final Path path;
    private final long length;

    FileUploadSource(io.vertx.core.Vertx vertx, Path path) {
        this.vertx = vertx;
        this.path = path;
        try {
            this.length = java.nio.file.Files.size(path);
        } catch (IOException e) {
            throw new TusClientException("Unable to determine the size of " + path, e);
        }
    }

    @Override
    public long length() {
        return length;
    }

    @Override
    public Multi<Buffer> slice(long fromOffset) {
        OpenOptions openOptions = new OpenOptions().setRead(true).setWrite(false).setCreate(false);
        return Multi.createFrom().deferred(() -> {
            Future<io.vertx.core.file.AsyncFile> opening = vertx.fileSystem().open(path.toString(), openOptions);
            // Whoever claims the file closes it: the stream that reads it, or a cancellation that
            // arrives while it is still being opened.
            AtomicBoolean claimed = new AtomicBoolean();
            return Uni.createFrom().completionStage(opening.toCompletionStage())
                    .onItem().transformToMulti(file -> claimed.compareAndSet(false, true)
                            ? readAndClose(AsyncFile.newInstance(file.setReadPos(fromOffset)))
                            : Multi.createFrom().<Buffer> empty())
                    .onCancellation().invoke(() -> {
                        if (claimed.compareAndSet(false, true)) {
                            opening.onSuccess(io.vertx.core.file.AsyncFile::close);
                        }
                    });
        });
    }

    private Multi<Buffer> readAndClose(AsyncFile asyncFile) {
        return asyncFile.toMulti()
                .onTermination().call((failure, cancelled) -> {
                    // A slice is usually cancelled once a chunk's worth has been read, while the file
                    // still has a read in flight. Closing completes that read with a
                    // ClosedChannelException, which the stream's exception handler would hand to an
                    // already-terminated subscriber and Mutiny would log as dropped. It is the
                    // expected outcome of the close, so swallow it here. A null handler would be
                    // worse: Vert.x then logs the exception itself.
                    asyncFile.getDelegate().exceptionHandler(ignored -> {
                    });
                    return asyncFile.close();
                });
    }
}
