# Quarkus HTTP TUS

<!-- ALL-CONTRIBUTORS-BADGE:START - Do not remove or modify this section -->
[![All Contributors](https://img.shields.io/badge/all_contributors-1-orange.svg?style=flat-square)](#contributors-)
<!-- ALL-CONTRIBUTORS-BADGE:END -->

[![Version](https://img.shields.io/maven-central/v/io.quarkiverse.http.tus/quarkus-http-tus-parent?logo=apache-maven&style=flat-square)](https://central.sonatype.com/artifact/io.quarkiverse.http.tus/quarkus-http-tus-parent)
[![Build](https://github.com/quarkiverse/quarkus-http-tus/actions/workflows/build.yml/badge.svg)](https://github.com/quarkiverse/quarkus-http-tus/actions/workflows/build.yml)

Quarkus extensions for the [TUS resumable upload protocol](https://tus.io/protocols/resumable-upload) (v1.0.0): a server and a client.

## Features

- TUS v1.0.0 core protocol, with the extensions creation, creation-with-upload, creation-defer-length, termination, checksum, expiration, concatenation and concatenation-unfinished
- The only extension that is not supported yet is `checksum-trailer`: it needs HTTP request trailers, which Vert.x adds in version 5.3. Send `Upload-Checksum` as a request header instead. See [Checksum Trailers](https://docs.quarkiverse.io/quarkus-http-tus/dev/configuration.html#checksum-trailers)
- Pluggable storage backends via SPI (`UploadStore` interface)
- CDI lifecycle events for upload created, chunk received, upload completed, upload terminated, and concatenation completed
- Optional SSE (Server-Sent Events) for real-time upload progress
- Optional authentication filter
- Checksum validation (SHA-1, MD5, SHA-256)
- Automatic expiration of uploads, complete or not, and removal of stale incomplete ones

## Compatibility

The extensions need Quarkus 4.0 or later and Java 21 or later.

## Getting started

Add the server extension, replacing `LATEST_VERSION` with the version shown in the badge above:

```xml
<dependency>
    <groupId>io.quarkiverse.http.tus</groupId>
    <artifactId>quarkus-http-tus</artifactId>
    <version>LATEST_VERSION</version>
</dependency>
```

Two more artifacts use the same group:

- `quarkus-http-tus-client` uploads *to* a TUS server. It is independent of the server extension. See [TUS Client](https://docs.quarkiverse.io/quarkus-http-tus/dev/client.html).
- `quarkus-http-tus-tck` is a contract test for authors of a custom storage backend. See [Custom Storage Backends](https://docs.quarkiverse.io/quarkus-http-tus/dev/storage-spi.html).

### Minimal Configuration

The extension works out of the box with sensible defaults. Add to `application.properties` to customize:

```properties
# Max upload size (default: 100 GB)
quarkus.http-tus.max-size=1G

# Upload storage directory (default: ${java.io.tmpdir}/quarkus-http-tus-uploads)
quarkus.http-tus.store.local.upload-dir=/var/uploads

# Time after creation at which an upload expires, complete or not (default: 24 hours)
quarkus.http-tus.expiration=48H
```

### TUS Endpoints

The extension registers the following endpoints at `/tus`:

| Method | Path | Description |
|---|---|---|
| `OPTIONS` | `/tus` | TUS capability discovery (protocol version, extensions, max size, checksum algorithms) |
| `POST` | `/tus` | Create a new upload (supports creation-with-upload and concatenation) |
| `HEAD` | `/tus/{id}` | Query upload status (offset, length, expiration) |
| `PATCH` | `/tus/{id}` | Upload a chunk of data (resumable) |
| `DELETE` | `/tus/{id}` | Terminate and delete an upload |

### Quick Example: Observing Upload Events

```java
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import io.quarkiverse.http.tus.event.*;

@ApplicationScoped
public class UploadEventHandler {

    void onCreated(@Observes TusUploadCreatedEvent event) {
        Log.infof("Upload started: %s (%d bytes)", event.uploadId(), event.totalSize());
    }

    void onCompleted(@Observes TusUploadCompletedEvent event) {
        Log.infof("Upload finished: %s", event.uploadId());
        // Process the completed file...
    }
}
```

Read the full [documentation](https://docs.quarkiverse.io/quarkus-http-tus/dev/index.html).

## Building

```shell
mvn clean install
```

The build formats the sources. The S3 store tests run only when `TUS_S3_ENDPOINT` points at an S3 server.

## Contributors ✨

Thanks goes to these wonderful people ([emoji key](https://allcontributors.org/docs/en/emoji-key)):

<!-- ALL-CONTRIBUTORS-LIST:START - Do not remove or modify this section -->
<!-- prettier-ignore-start -->
<!-- markdownlint-disable -->
<table>
  <tbody>
    <tr>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/jnbdz"><img src="https://avatars.githubusercontent.com/u/237008?v=4?s=100" width="100px;" alt="Jean-Nicolas Boulay Desjardins"/><br /><sub><b>Jean-Nicolas Boulay Desjardins</b></sub></a><br /><a href="https://github.com/quarkiverse/quarkus-http-tus/commits?author=jnbdz" title="Code">💻</a> <a href="#maintenance-jnbdz" title="Maintenance">🚧</a> <a href="https://github.com/quarkiverse/quarkus-http-tus/commits?author=jnbdz" title="Documentation">📖</a></td>
    </tr>
  </tbody>
</table>

<!-- markdownlint-restore -->
<!-- prettier-ignore-end -->

<!-- ALL-CONTRIBUTORS-LIST:END -->

This project follows the [all-contributors](https://github.com/all-contributors/all-contributors) specification. Contributions of any kind welcome!
