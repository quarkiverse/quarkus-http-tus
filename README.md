# Quarkus HTTP TUS

<!-- ALL-CONTRIBUTORS-BADGE:START - Do not remove or modify this section -->
[![All Contributors](https://img.shields.io/badge/all_contributors-1-orange.svg?style=flat-square)](#contributors-)
<!-- ALL-CONTRIBUTORS-BADGE:END -->

[![Version](https://img.shields.io/maven-central/v/io.quarkiverse.http.tus/quarkus-http-tus-parent?logo=apache-maven&style=flat-square)](https://central.sonatype.com/artifact/io.quarkiverse.http.tus/quarkus-http-tus-parent)
[![Build](https://github.com/quarkiverse/quarkus-http-tus/actions/workflows/build.yml/badge.svg)](https://github.com/quarkiverse/quarkus-http-tus/actions/workflows/build.yml)

Quarkus extensions for the [TUS resumable upload protocol](https://tus.io/protocols/resumable-upload) (v1.0.0): a server and a client.

If the connection breaks during an upload, the client asks the server how many bytes it has, and continues from there.

- `quarkus-http-tus` is the server. It receives uploads.
- `quarkus-http-tus-client` is the client. It sends uploads to any TUS server.

## Features

### TUS protocol

The server implements the core protocol 1.0.0 and all of its extensions except one:

| Protocol extension | Supported | What it does |
|---|---|---|
| `creation` | Yes | Create an upload |
| `creation-with-upload` | Yes | Send the first bytes in the request that creates the upload |
| `creation-defer-length` | Yes | Start an upload before its length is known |
| `termination` | Yes | Delete an upload |
| `checksum` | Yes | Verify each chunk with SHA-1, MD5 or SHA-256 |
| `checksum-trailer` | **Not yet** | Send the checksum after the chunk. This [needs Vert.x 5.3](https://docs.quarkiverse.io/quarkus-http-tus/dev/configuration.html#checksum-trailers). |
| `expiration` | Yes | Remove uploads after a time that you choose |
| `concatenation` | Yes | Upload parts in parallel, and join them |
| `concatenation-unfinished` | Yes | Ask for the join before all parts are complete |

### Server

- **[CDI events](https://docs.quarkiverse.io/quarkus-http-tus/dev/cdi-events.html)**: run your code when an upload is created, receives a chunk, is complete, is joined from parts or is deleted.
- **[Progress with SSE](https://docs.quarkiverse.io/quarkus-http-tus/dev/sse.html)**: show the progress of an upload in a browser. Optional.
- **[Storage](https://docs.quarkiverse.io/quarkus-http-tus/dev/storage-spi.html)**: use the local directory, or write a backend for S3, a database or any other storage. A contract test checks your backend.
- **[Authentication](https://docs.quarkiverse.io/quarkus-http-tus/dev/authentication.html)**: only the user who created an upload can access it. Optional.
- **[Rate limits](https://docs.quarkiverse.io/quarkus-http-tus/dev/deployment.html#rate-limiting)**: limit the requests of each client. Optional.
- **[Operations](https://docs.quarkiverse.io/quarkus-http-tus/dev/deployment.html)**: Micrometer metrics, a health check and the cleanup of abandoned uploads.

### Client

- **[Retries](https://docs.quarkiverse.io/quarkus-http-tus/dev/client.html#retries)**: continue after a failure from the last byte that the server has.
- **[Parallel uploads](https://docs.quarkiverse.io/quarkus-http-tus/dev/client.html#parallel)**: split a file into parts, and send them at the same time.
- **[Callbacks](https://docs.quarkiverse.io/quarkus-http-tus/dev/client.html#follow)**: get the URL when the server creates the upload, and follow the progress.
- **Checksums** and **streams of unknown length**.

Both extensions are reactive, and work in native executables.

## Getting started

The extensions need Java 21 or later and Quarkus 4.0 or later.

Add the server extension. Replace `LATEST_VERSION` with the version in the badge above:

```xml
<dependency>
    <groupId>io.quarkiverse.http.tus</groupId>
    <artifactId>quarkus-http-tus</artifactId>
    <version>LATEST_VERSION</version>
</dependency>
```

Your application now receives uploads at `/tus`. Choose a directory for them in `application.properties`:

```properties
quarkus.http-tus.store.local.upload-dir=/var/lib/my-app/uploads
```

Observe an event to work with a complete upload:

```java
import io.quarkiverse.http.tus.event.TusUploadCompletedEvent;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;

@ApplicationScoped
public class UploadLogger {

    void onCompleted(@Observes TusUploadCompletedEvent event) {
        Log.infof("Upload %s has %d bytes", event.uploadId(), event.totalSize());
    }
}
```

## Documentation

- [Getting Started](https://docs.quarkiverse.io/quarkus-http-tus/dev/index.html)
- [Use the Uploaded Files](https://docs.quarkiverse.io/quarkus-http-tus/dev/uploaded-files.html)
- [Deploy to Production](https://docs.quarkiverse.io/quarkus-http-tus/dev/deployment.html)
- [Upload to a TUS Server](https://docs.quarkiverse.io/quarkus-http-tus/dev/client.html)
- [Configuration Reference](https://docs.quarkiverse.io/quarkus-http-tus/dev/config-reference.html)

## Contributing

Build the project and run the tests:

```shell
mvn install
```

- The build formats the sources.
- The tests of the S3 store run only if `TUS_S3_ENDPOINT` has the URL of an S3 server.
- To test native executables, add `-Dnative`.
- After you change a file in `docs/diagrams`, run `scripts/render-diagrams.sh`.

The module `integration-tests` has a web page to try the protocol by hand. It shows each request and its TUS headers:

```shell
mvn install -DskipTests
mvn quarkus:dev -pl integration-tests
```

Then open <http://localhost:8080/>.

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
