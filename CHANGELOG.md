# Changelog

All notable changes to zax are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/), and this project adheres to
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.29.5] - 2026-12-16

### Fixed

- **The evented backend finishes what is under way when it shuts down** (`serveEvented`, `serveEventedTls`). It used to close every connection as soon as a worker saw the shutdown, so a request still arriving was lost and a response on its way to a slow client was cut off. Now each worker closes its listening socket and the connections that wait for a request, then serves the others until they end, within their usual `read_timeout_ms` deadlines; their answers say `connection: close`. HTTP/2 connections get a GOAWAY, their open streams are answered, and then they close. WebSocket sessions and streams of unknown length (such as SSE), which may never end, are still closed at once (HTTP/2 streams of that kind are reset); a stream of known length is finished.
- **Pipelined requests are answered during a shutdown** (both backends). A response made during a shutdown ended its connection even when complete requests waited behind it, which were then dropped. Now those are answered too, the last with `connection: close`. Half of a request at the end is still dropped; the client can send it again.
- **On the threaded backend over TLS, a record that has begun to arrive between requests gets `read_timeout_ms`** (30 s by default) to complete, like a request head that has begun, instead of `idle_timeout_ms` (60 s). During a shutdown, that is how long such a connection can hold it up.

### Known limits

- On the threaded backend, WebSocket sessions and open streams still hold up a shutdown until they end. On Windows, connections that wait for a request still do. With `read_timeout_ms = 0`, a client that stops sending in the middle of a request can hold up a shutdown on either backend.
- Nothing limits a drain as a whole: a large response to a slow client is finished, as long as the client keeps reading, even when that takes longer than a platform waits after SIGTERM.
- On the threaded backend over TLS, a record without data (such as a KeyUpdate) on a connection waiting for a request ends that wait after `read_timeout_ms` instead of `idle_timeout_ms`; the client connects again.

## [0.29.4] - 2026-12-15

### Fixed

- **A shutdown no longer waits for idle connections on the threaded backend** (`serve`, `serveTls`). An HTTP/1.1 connection waiting for its next request held up `requestShutdown` until `idle_timeout_ms` (60 s by default) ran out, which is longer than container platforms wait after SIGTERM; Cloud Run kills an instance after 10 s. Such connections, and new ones that have sent nothing yet, are now closed when the shutdown starts; a request that has started to arrive is still answered. A client may have sent a request at that very moment; as with any keep-alive connection a server closes, it can send it again. Not on Windows, where zax cannot tell whether input waits, so there the shutdown still waits for such connections. WebSocket sessions and open streams still hold up a shutdown until they end.
- On both backends, a request answered during a shutdown is the last of its connection and says so (`connection: close`).

### Added

- [`examples/cloud-run`](examples/cloud-run): a service for Google Cloud Run or a similar platform. It listens on `PORT`, speaks HTTP/2 to the front end (`--use-http2`), and stops on SIGTERM (`ZAX_EVENTED` and `ZAX_WORKERS` select the evented backend); its Dockerfile builds an image of about 2.5 MB. [docs/cloud-run.md](docs/cloud-run.md) covers deploying, HTTP/2, forwarded headers, the choice of backend and concurrency. Tested on Cloud Run with both backends and both execution environments: the evented backend's workers all get connections there.

## [0.29.3] - 2026-12-15

### Fixed

- **zax builds for Windows.** `serve` set `TCP_NODELAY` through libc's `setsockopt`, and `rateLimit` read the clock through libc's `clock_gettime`, so linking failed without libc. On Windows `rateLimit` now uses the performance counter, and `tcp_nodelay` has no effect there: std's sockets on Windows are AFD handles, which Winsock's `setsockopt` does not take. The `websocket-live` example reads its arguments in a way that works on Windows too. zax is built for Windows in CI but not run or tested there; the test suite runs on Linux and macOS.
- **On Linux, a full evented worker no longer closes connections that other workers had room for.** Each worker has its own `SO_REUSEPORT` socket, and the kernel kept giving connections to a worker whose `max_connections` slots were all in use, which closed them at once. Now such a worker closes its socket while another worker still listens, so the kernel sends new connections to the others, and opens it again when one of its connections closes. Connections already waiting on its socket at that moment are reset, as they would have been closed before. The last worker listening keeps its socket, so the port stays bound, and it still closes connections it has no room for. With one worker nothing changes.

### Added

- CI builds zax for Windows (x86_64, aarch64, x86), 32-bit Linux (x86, ARM) and FreeBSD, with and without TLS, together with `tools/portability-check`, a program that uses the platform-specific parts of the API (both backends, TLS, HTTP/2, middleware, files, WebSocket), and the examples for Windows.

## [0.29.2] - 2026-12-14

### Fixed

- **On macOS and the BSDs, the evented backend served every connection on one worker** (`serveEvented`, `serveEventedTls`). Each worker had its own `SO_REUSEPORT` socket, and unlike Linux these systems give all new connections to one of them, so the other workers sat idle. The workers there now share one socket. In a test with a handler that computes for about 40 µs, throughput went from 22k to 105k requests per second on an 18-core Mac, and p99 latency fell from 5.8 ms to 0.7 ms. Linux is unchanged.

### Changed

- On macOS and the BSDs, with more than one worker, a worker whose `max_connections` slots are all in use no longer accepts and closes new connections. It leaves them to the other workers, and when every worker is full, they wait in the listen backlog. Linux still closes them.
- With handlers that do almost no work, spreading connections costs more CPU per request than one busy worker does: on loopback, about 18% less throughput in our test. Set `.workers = 1` to keep the old behaviour there.

## [0.29.1] - 2026-12-14

### Fixed

- **`requestShutdown` could hang or crash the server on the threaded backend** (`serve`, `serveTls`, `acceptLoop`) when it came just as the server was about to wait for the next connection. On macOS both threads could hang for good, in release builds too, until the process was killed. In Debug builds it could panic, on Linux as well. The evented backend was not affected.

### Changed

- The port may now close just after `requestShutdown` returns instead of before, because `acceptLoop` closes the listening socket if it is waiting for a connection.
- `acceptLoop` always closes the listening socket before it returns, also when it was canceled; `app.server` is `null` after a cancelation. If you cancel it and then close `app.server` yourself, remove that close.
- `acceptLoop` accepts in a task of its own, which is one more thread per server with `Io.Threaded`, and counts towards a `concurrent_limit` that you set. If the `Io` cannot run one, an idle server takes up to 100 ms to notice a shutdown (on Windows, until the next connection).
- `acceptLoop` and `serveEvented` wait for a `requestShutdown` that is still running, so the app can be freed as soon as they return.

## [0.29.0] - 2026-12-14

### Added

- **HTTP/2 on the evented backend** (`serveEvented`, `serveEventedTls`), over TLS (ALPN `h2`) and without it ("prior knowledge"), with the same limits as on the threaded backend. Handlers need no changes, and a connection needs no thread. Handlers still run one at a time per worker, and all requests of one HTTP/2 connection go to the same worker, so keep those that block on the threaded backend. See [docs/http2.md](docs/http2.md#on-the-evented-backend).

### Changed

- **`http2 = true` now applies to `serveEvented` and `serveEventedTls` too.** Until now they ignored it. It stays off by default.

### Fixed

- On the evented backend, large files and other bodies of known length kept a worker busy for up to 1 MiB at a time, so a few downloads over TLS made its other clients wait for tens of milliseconds. It is now 256 KiB.

## [0.28.0] - 2026-12-14

### Added

- **HTTPS on the evented backend:** `app.serveEventedTls(io, addr, tls, opts)`, the counterpart of `serveTls`. TLS 1.3, HTTP/1.1, WebSocket (`wss://`), streams and files; handlers need no changes. Idle connections need no TLS buffers and no thread of their own. Prefer an EC key: an RSA handshake keeps its worker busy for over 2 ms. HTTP/2 is not available there. See [docs/deploy-https.md](docs/deploy-https.md#on-the-evented-backend).

### Fixed

- On the evented backend, a pull stream that was waiting for data used all of its worker's CPU time as soon as the client had sent anything more, such as the next request. Any client could do that on purpose.
- Calling `requestShutdown` again while `serveEvented` was returning could crash.

## [0.27.1] - 2026-12-14

### Fixed

- **A client that stopped reading could hold its connection forever on the threaded backend** (`serve`, `serveTls`; HTTP/1.1 and WebSocket), and `requestShutdown` with it. A write now fails once the client has taken nothing for `read_timeout_ms` (30 s by default, `0` = no limit), and the connection is closed. A slow client that keeps reading is not affected, unless it reads so little that nothing new gets through for that long (a few KB/s with large buffers). The evented backend and HTTP/2 already had a limit. No limit on Windows.
- Calling `requestShutdown` more than once panicked in Debug, and in release builds closed a file descriptor that may have belonged to something else by then.
- `etag` outside `cors`: its 304 lacked `access-control-allow-origin` and the other CORS headers, so browsers could refuse the response. It also keeps `content-location`, `expires` and every `vary` header now, not just the first.
- zax compiles for 32-bit targets.

## [0.27.0] - 2026-12-13

### Added

- **HTTP/2 on the threaded backend**, over TLS (ALPN `h2`) and without it ("prior knowledge"). It is **off by default**: set `.http2 = true` in the server options. Handlers, middleware, files, streams and SSE work unchanged; requests of one connection run at the same time, each in its own thread. Not included: `serveEvented`, WebSocket over HTTP/2, trailers (so no gRPC), server push. See [docs/http2.md](docs/http2.md).
- `http2_max_concurrent_requests` (32): requests of one HTTP/2 connection that run at once. **With HTTP/2 on, one connection can use that many threads and more** ([details](docs/http2.md#limits)), so review `max_in_flight`.
- `Request.version_major` (1 or 2).

### Fixed

- **Slow pull streams (`streamPull`, `ssePull`) arrived late on the threaded backend.** What the producer had made waited in the write buffer until `write_buffer_size` (8 KiB) was full or the stream ended. It is now sent as soon as the producer has nothing more ready.
- Over TLS, a client that kept sending empty records could get around every timeout and hold up `requestShutdown`.

## [0.26.0] - 2026-12-13

### Added

- **Conditional requests for files.** GET and HEAD responses of `Files.file` and `Files.dir` have a strong `etag` (modification time and size) and `last-modified`; `If-None-Match` and `If-Modified-Since` are answered with 304, and a failed `If-Match` or `If-Unmodified-Since` is `error.PreconditionFailed` (412). See [docs/http-semantics.md](docs/http-semantics.md#files-conditional-requests-and-ranges).
- **Byte ranges for files**, so downloads can resume and media players can seek: a GET with one `Range` gets 206 or 416, and `If-Range` is honored. Several ranges in one request get the whole file.
- `Files.whole(path)`: the whole file whatever the request asks for, for responses whose status you set.
- `PullStreamer.length`: a pull-streamed body of known length gets a `content-length` and keeps the connection open. `Response.bodyLen()`.
- `App.bindTls(io, addr, tls)`: the HTTPS counterpart of `bind`; serve with `acceptLoop`.
- **TLS can be left out:** with `.tls = false` in `b.dependency("zax", ...)` (or `-Dtls=false`) the tls.zig package is neither fetched nor compiled, and `serveTls` and `bindTls` are compile errors. The default is unchanged.
- `zax.conditional` (HTTP dates, entity-tag lists, preconditions, `Range`), and `Request.cleanup` with `zax.Cleanup` for work to do when a request is over.

### Changed

- **Large files are sent from disk** in pieces of at most 64 KiB instead of being read into memory, so there is no size limit: files over 16 MiB used to fail with `error.PayloadTooLarge`. This applies to files over 64 KiB, and to text files over 1 MiB, which `compress` therefore no longer gzips. For these files `Response.body` is empty and `pull_streamer` is set, and the `etag` middleware leaves them alone: **middleware that reads `response.body` must expect that.**
- **`Files.file` and `Files.dir` can now return 206, 304 and 416, and `error.PreconditionFailed`.** A handler that changes the status or the body of such a response, for example for a 404 page or a template, must use `Files.whole`; so must one that adds an `etag`, `last-modified` or `accept-ranges` of its own, which would otherwise be sent twice. A `Files` value you build yourself with only `io` and `arena` behaves as before. Both functions can also return `error.OutOfMemory`, so a handler that lists every error in a `switch` without `else` has to add these two.
- **`conn.close()` sends a WebSocket Close frame** with code 1000 before it ends the connection, on both backends, unless the handler already sent a Close frame. After a Close frame, `conn.send` fails with `error.WriteFailed`, and a client's own Close frame is no longer answered a second time.
- `compress` never gzips a 206. When it gzips a response with a strong `etag`, it sends the tag as a weak one and drops `accept-ranges`. It now also adds `vary: accept-encoding` to 206 responses and to 304 responses with an `etag`.
- `AccessRecord.bytes` is the `content-length` for streamed bodies of known length.
- **The tls.zig package is now a lazy dependency:** to prepare an offline build run `zig build --fetch=all`; plain `--fetch` no longer downloads it.

### Fixed

- **Requesting a named pipe through `Files` hung** until something wrote to the pipe, and on the evented backend took the worker with it. Anything but a regular file is now `error.NotFound`.
- Messages sent from `on_close` were silently dropped on the evented backend; they now go out if the client is still there.
- On the evented backend, a client that stopped reading right after a pull stream had paused was not subject to `read_timeout_ms` and could hold its connection open.

## [0.25.1] - 2026-12-13

### Fixed

- **A few idle connections could stop the threaded server from answering** (`serve` and `serveTls`). With the `Io` that Zig passes to `main`, only as many connections as the machine has CPUs, less one, got a thread of their own. The next one ran on the accept loop, and nobody else was served until it closed or `idle_timeout_ms` (60 s by default) expired. Every open connection now has its own thread, as documented. **This means more threads under load:** the CPU count no longer limits them, and neither does the `async_limit` of your own `Io.Threaded`, so **an app that relied on `async_limit` must set `max_in_flight`**, which caps open connections, or `concurrent_limit` as well. See [Limits & timeouts](README.md#limits--timeouts).
- **The threaded server stopped for good when accepting a connection failed**, for example because the process ran out of file descriptors: `serve` returned without an error once the open connections had ended. It now logs a warning (at most one every 10 s) and retries every 100 ms. Connections aborted before they were accepted are skipped.
- **An evented worker that ran out of file descriptors while it had no open connections never accepted again** (seen on Linux). Paused workers now retry every 100 ms as well. Accept errors such as a lack of memory, which made a worker retry without a pause, are handled the same way.
- `on_message` is no longer called after the handler has called `conn.close()`; frames received together with the last message were still delivered, on both backends. A Close frame among them is no longer answered on the threaded backend either; `conn.close()` itself sends none. On the evented backend the same now holds once a frame did not fit the send buffer, which ends the connection.
- `compress` decides by the `content-type` that is sent. It ignored one set in `Response.headers`, so it could compress an image or skip JSON.

### Added

- `Response.contentType()`: the content type that is sent.

## [0.25.0] - 2026-12-13

### Changed

- **Paths with doubled slashes no longer match routes.** The router skipped every empty path segment, so `//admin`, `/admin//` and `/a//b` ran the routes `/admin` and `/a/b`, and `//admin` evaded a check for the prefix `/admin` in global middleware or in a proxy in front of zax. They now match no static or `:param` route and get the fallback or a 404, for every method, unless a catch-all route matches. A path that starts with `//` matches no route at all, not even a catch-all; a doubled slash later in the path can still match one. One trailing slash is still ignored (`/admin/` matches `/admin`), but a catch-all keeps it in its tail (`/assets/a/` captures `a/`). Clients that build URLs such as `base/` + `/path` must send a single slash. Route patterns, `Request.path` and `Request.target` are unchanged. See [Protecting routes](README.md#protecting-routes).
- **Catch-all tails never start with a slash in the request:** `/assets//x` no longer matches `/assets/*path` (it captured `x`). Slashes inside the tail are kept as before. A path whose doubled slash now rules out a more specific route can reach a catch-all instead: with `/files/admin/x` and `/files/*path`, `/files/admin//x` runs the catch-all with `admin//x`. See [Wildcard routes](README.md#wildcard-routes).

### Fixed

- **A client could crash the threaded server on macOS** by resetting a connection right after opening it (`serve` and `serveTls`): setting `TCP_NODELAY` on the reset socket hit `unreachable`, a panic in Debug and ReleaseSafe builds and undefined behavior in ReleaseFast. The evented backend was not affected, and Linux did not crash in testing.
- **WebSocket frames sent together with the handshake (evented).** They were not processed until the client sent something more; now they are answered right after `on_open`. Messages sent from `on_open` were held back the same way, and were lost along with the connection when together they exceeded `write_buffer_size`; now they go out at once. If the client's FIN came with the handshake, the frames received so far are answered and the connection closes; [docs/http-semantics.md](docs/http-semantics.md#websocket-upgrades) describes the limits.
- The threaded backend built the access record of a WebSocket upgrade after the request had been overwritten by frames sent with the handshake, so observers could see a garbled path or request id.

## [0.24.0] - 2026-12-12

### Added

- `Request.headerValues(name)` (iterator over every line of a header, `request.HeaderValues`), `Request.headerHasToken(name, token)` and `Request.headerCombined(arena, name)`; `Headers.getCombined(arena, name)`; the shared `request.combineValues`.
- `syntax.splitAbsoluteForm` and `syntax.AbsoluteTarget`; `Context.auto_allow` (the `allow` value of the server's automatic OPTIONS answer, null otherwise); `server.min_write_buffer_size` (512).

### Changed

- **Absolute-form targets are routed by the URL.** For `GET http://host/path?q`, `Request.path` and `Request.query` come from the URL and the `Host` value is the URL's authority (RFC 9112 §3.2.2); `Request.target` keeps the raw text. These requests usually got 404; an app where a param route, a catch-all or a fallback matched the raw target now sees the real path and host. Schemes other than `http`/`https` and an empty or invalid authority (including userinfo) are now 400. **Protect routes with route or group middleware** (`getWith`, `group`), which runs on the matched route; do not rely on comparing `target` or `path` in global middleware. `target` may be a full URL, so a check for the prefix `/admin` on it lets `GET http://host/admin` through to the route. `path` is as received while the router ignores empty segments, so `//admin` and `/admin/` match `/admin`; this router behaviour is not new in this release. See [Protecting routes](README.md#protecting-routes).
- **Automatic OPTIONS.** A path without an OPTIONS route now answers OPTIONS with 204 and `allow` (it was 405), after the global middleware, without calling `on_error`. `OPTIONS *` is 204 without `allow`; it was 404, or reached a one-segment param route, a catch-all or the fallback with path `*`, which no longer happens. `allow` always lists `OPTIONS`, in 405 responses too.
- **The server owns the framing headers.** A handler-set `content-length` or `transfer-encoding` is ignored on every response (on buffered responses it was sent in addition to the server's own `content-length`), including a `content-length` set for the HEAD of a stream. A `content-type` in `Response.headers` now replaces `Response.content_type` instead of being sent as a second line.
- A WebSocket handshake with more than one `Sec-WebSocket-Key` or `Sec-WebSocket-Version` line gets 426.
- `write_buffer_size` below 512 is raised to 512 on both backends.
- Unit tests that pass a fake request to `WebSocket.fromContext`, `compress` or `etag` need the new `Request` helpers on it (`headerHasToken`, `headerValues`, `headerCombined`), or a real `Request`.

### Fixed

- **List headers repeated over several lines.** `Connection`, `Upgrade`, `Accept-Encoding` and `If-None-Match` were read from their first line only, so a `Connection: close` on a second line was missed, for example.
- A 426 for a failed WebSocket handshake carries `upgrade: websocket` and `connection: Upgrade` (RFC 9110 §15.5.22).
- The threaded backend records a completed WebSocket upgrade as 101 even when middleware changed the response's status.
- The evented backend no longer sends `100 Continue` to a client that has already shut down its sending side.
- A very small `write_buffer_size` made the evented backend write out of bounds when answering `Expect: 100-continue`.
- A transfer-coding name that is not a token (`g@zip, chunked`) is 400, not 501, and whitespace at the end of a chunk-size line is rejected consistently.
- `DateCache.get` no longer hits `unreachable` for a clock beyond the year 9999.

## [0.23.0] - 2026-12-12

### Added

- `response.plan(resp, method, version_minor, persistent) Plan`, `response.Plan` and `response.BodyMode`: the single response-framing decision both backends use (HEAD, 1xx/204/304, chunked vs close-delimited streams). `response.writesBody(status, method)`. `response.DateCache` and `Response.writeHeadPlanned(w, plan, date)`.
- `request.expectAction(req, framing, body_complete) ExpectAction` and `request.ExpectAction` (`none`, `send_continue`, `reject_417`).
- `docs/http-semantics.md`: every response-semantics and connection rule with its wire effect.

### Changed

- **Automatic HEAD.** A HEAD request to a path with a GET route but no HEAD route now runs the GET handler (with the same middleware) and gets the GET response's head with no body (it was 405). An explicit HEAD route still wins, and a 405 `allow` lists `HEAD` whenever it lists `GET`. GET handlers with side effects now also run for HEAD (RFC 9110 requires GET to be safe).
- **204 and 304** no longer carry `content-length`, `content-type` or a body (a handler-set body is dropped); other headers (`etag`, `vary`, ...) are kept.
- **`date` on every response** (both backends, including error and terminal responses), unless the handler set its own `Date`.
- **Evented idle close.** A new evented connection that sends nothing is now closed silently at `idle_timeout_ms` (it got a 408 at `read_timeout_ms`), matching keep-alive connections and the threaded backend. With `idle_timeout_ms = 0` such a connection now has no deadline (`read_timeout_ms` starts at the first byte).
- **WebSocket upgrades require GET.** A handshake with any other method gets 426. Needed because HEAD now falls back to GET routes.
- **HTTP/1.0 streams are close-delimited.** A streamed response to an HTTP/1.0 request with `Connection: keep-alive` is sent without `transfer-encoding: chunked` (which HTTP/1.0 does not define) and the connection closes after it.
- On the evented backend a push stream (`stream`/`sse`) is now rendered into the write buffer after the head (close-delimited), or replaced by a 500 + close when the producer fails or the output does not fit; it used to be sent as an empty `content-length: 0` body.
- Observers record `bytes = 0` for responses that write no body (HEAD, 1xx/204/304).
- Evented observers and `Conn.on_response` now run after the response is prepared instead of before, so they report the status actually written (e.g. the 500 when a push stream does not fit).
- `reactor_conn.RequestError` gained `ExpectationFailed`; `reactor_conn.State` gained `lingering` and `writing_continue`; `reactor_conn.ParseOutcome` gained `send_continue` (exhaustive switches need the new arms). `reactor_conn.Dispatcher` gained an optional `finishFn`. `reactor_transport.Transport` gained an optional `shutdownSendFn`; `Poller` gained `modNoHup`.

### Fixed

- **`Expect: 100-continue`.** A client that waits for `100 Continue` before sending its body no longer stalls until its own timeout: the server sends the interim response once, before waiting for the body (not when the body is too large: that is still 413). Any other expectation is now 417 + close instead of being ignored.
- **Lingering close.** After a terminal error (e.g. 413 while the client is still uploading) or a `close_connection` response, and after other closes with unread input buffered, the server half-closes and drains input (up to 2 s / 64 KiB) before closing, so the client reads the whole response instead of a connection reset.
- **Evented half-close.** Requests a client sent just before shutting down its sending side were dropped (the hup event closed the slot unread); they are now answered, including requests that arrive during a write or straddle the end of the read buffer, the last one with `connection: close` (which may be missing when the read buffer is full or the FIN is seen late). A pull stream with nothing ready after the client's FIN is closed.
- **`Vary` from compress.** Every compressible response now carries `vary: accept-encoding`, also when this request did not get it gzipped, and an existing `vary` (e.g. `origin` from CORS) is extended instead of duplicated.

## [0.22.0] - 2026-12-11

### Security

- **Request smuggling / desync (both backends).** Body framing is now decided once by the parser (`Parsed.framing`) and read only from that decision. An invalid `Content-Length` (`abc`, `-1`, `+5`, `1_0`, `5, 5`, overflow) used to be ignored, so the body was parsed as the next request; it is now 400. A `Transfer-Encoding` whose final coding is not `chunked` (`gzip`, `xchunked`, `chunked, gzip`) is 400, TE in HTTP/1.0 is 400, and other codings before `chunked` are 501. Header names must be tokens immediately followed by `:` (`Content-Length : 5` was silently a different header), obs-fold lines are rejected, header values may not contain NUL/CR/LF/other control bytes, and a bare CR or LF anywhere in the head is 400. Chunked bodies require strict hex sizes (`+5`, `0_5` were accepted) and valid extensions and trailers.
- **Response splitting.** A response whose header names are not tokens, or whose header values, `content_type` or `location` contain CR, LF or other control bytes (for example a redirect target taken from user input), is replaced by `500` with an empty body and the connection is closed (`Response.headersValid`).
- **Host.** HTTP/1.1 requests must carry exactly one valid `Host`; a missing, duplicated or malformed Host is 400.
- **Threaded slowloris.** On `serve`/`serveTls`, `read_timeout_ms` was reset by every received byte, so a client trickling one byte at a time could hold a connection indefinitely. It is now one absolute deadline measured from a request's first byte (as on the evented backend); expiry is 408.

### Changed

- **`Host` is now required on HTTP/1.1 requests** (RFC 9112 §3.2). Clients and tests that send raw HTTP/1.1 without `Host` now get 400.
- **New statuses:** 501 for an unknown method token (e.g. `PURGE`, was 400) or an unsupported transfer-coding; 505 for a well-formed non-1.x version (`HTTP/2.0`, was 400); 414 when the request line does not fit in the read buffer (was 431). `HTTP/1.2`-`HTTP/1.9` are now served as HTTP/1.1 (were 400).
- **Lenient inputs are now rejected** (400): request targets with control bytes or of the wrong form (`GET dump`, `GET *`, CONNECT without `host:port`), extra spaces in the request line, LF-only line endings (previously hung until the read timeout). Leading empty lines before the request line are now skipped (were 400). Every rule and its status is listed in [docs/http-parsing.md](docs/http-parsing.md).
- `parser.ParseError` gained `UnknownTransferCoding`, `UriTooLong`, `InvalidTarget`, `InvalidHost`, `InvalidFraming` and `BareLineFeed`; exhaustive switches over it need the new arms. `UnknownMethod` now means a valid token that is not a known method, and `UnsupportedVersion` a well-formed non-1.x version. `reactor_conn.RequestError` is now `parser.ParseError || error{ BodyTooLarge, MalformedBody }` (`Malformed` and `HeaderFieldsTooLarge` are gone).
- `Request.contentLength()` returns a value only for exactly one 1*DIGIT `Content-Length`; `Request.isChunked()` is true only when the last coding of the first TE field is `chunked`. The server no longer uses either.
- Additive API: `zax.syntax` (RFC 9110 grammar predicates), `zax.Framing`, `request.framingOf`/`framingFrom`, `parser.parseHeadFrom`, `parser.statusFor`, `parser.headOverflowError`, `Parsed.framing`, `Response.headersValid`, `Response.invalidHeaders` and `Response.close_connection`.

## [0.21.0] - 2026-12-11

### Added

- **Native TLS (threaded backend): `App.serveTls(io, addr, zax.Tls)`** serves HTTP/1.1 and `wss://` over TLS 1.3 using the pure-Zig [ianic/tls.zig](https://github.com/ianic/tls.zig) package, pinned to commit `99a8cd4` in `build.zig.zon` (zax's first package dependency; offline builds: `zig build --fetch`). Certificate and key are PEM from a path (resolved against the cwd) or from bytes: `zax.Tls{ .cert, .key }` with `zax.TlsSource = union(enum) { path, pem }`. The pair is loaded and validated **before binding**: unreadable/unparsable input, a certificate PEM with no usable certificate (`error.NoCertificate`; std drops expired certificates), a private key that does not match the leaf certificate (`error.KeyCertMismatch`), or an unsupported key (`error.UnsupportedKey`) all fail startup. EC P-256/P-384, RSA, and Ed25519 keys are supported. ALPN advertises `http/1.1`. Keep-alive, large bodies, streaming/SSE, WebSocket, timeouts, and terminal 408/400/413/431 responses all work over TLS; connections end with close_notify. The whole handshake is bounded by one absolute deadline (`read_timeout_ms`, else `idle_timeout_ms`); failed handshakes close silently without invoking observers. About 33 KiB of extra buffers per TLS connection; plain connections are unaffected.
- **`Context.secure`** — true on `serveTls` connections. `zax.Forwarded` reports `scheme = "https"` on them when `trust_forwarded` is off; with it on, `X-Forwarded-Proto` still wins and a missing header falls back to the connection's scheme.

### Changed

- `build.zig` pins the unit-test run step's working directory to the build root (so tests can open repo-relative fixtures from any invocation directory). `zig-pkg/` (Zig 0.17's project-local package directory) is git-ignored.

### Notes

- Limits of `serveTls`: threaded backend only (`serveEvented` is unchanged and has no TLS option), TLS 1.3 only, a single certificate (no SNI), no mTLS, no hot reload, no session resumption/0-RTT. A TLS-terminating reverse proxy remains the recommended production setup; see `docs/deploy-https.md` (now also documents `serveTls` and an HTTP→HTTPS redirect recipe).

## [0.20.0] - 2026-12-11

### Changed

- **Requires Zig 0.17.x** (built and tested on 0.17.1; `minimum_zig_version = "0.17.0"`). Zig 0.16 support is dropped — **v0.19.0 is the last release supporting Zig 0.16**. No public API or runtime behavior change. The port covers 0.17's removal of the `**` array-repetition operator, the struct-of-arrays `@typeInfo` layout (`param_types`, `field_names`/`field_types`), `std.Build.args` (now `Run.addPassthruArgs()`), and `EnumSet.initEmpty()` (now `.empty`). CI and release workflows pin Zig 0.17.1; the bench regression baseline is regenerated on 0.17.1; the source tree is reformatted with 0.17's `zig fmt`.

### Known issues

- The cross-framework benchmark's vendored httpz package under `benchmarks/cross/` does not build on Zig 0.17 yet (it still uses `b.args` and the old `@typeInfo` fields). It is outside zax's build and CI.

## [0.19.0] - 2026-06-25

### Added

- **Release pipeline** (`.github/workflows/release.yml`) — pushing a `vX.Y.Z` tag gates on the test suite, cross-compiles the demo server (ReleaseFast) for `x86_64`/`aarch64` Linux and macOS (host-matched build matrix), and publishes a GitHub Release whose notes are taken from the matching `## [X.Y.Z]` section of this changelog.

### Fixed

- **Evented backend: `incorrect alignment` panic on 64-bit Linux.** `ipAddrToSockaddr` cast a 16-byte, 2-aligned `std.posix.sockaddr` to `*sockaddr.in`/`.in6` (4-aligned, and `.in6` is 28 bytes); on x86_64-linux this trapped at `bind`/`accept` time. The sockaddr sinks now use an aligned, full-size `sockaddr.storage`. (macOS's layout masked it.)

### Changed

- **CI:** upgraded `mlugg/setup-zig` v1 → v2 (v1's mirror stopped resolving Zig 0.16.0, failing every run), added `timeout-minutes` to jobs, and hardened the concurrent tests against thread-pool starvation (`Io.Threaded` `async_limit = .unlimited`) that deadlocked the suite on low-core CI runners. CI is green on Linux and macOS again.

## [0.18.0] - 2026-06-24

### Added

- Built-in `etag` middleware (`zax.etag(Ctx, config)`) — post-processes buffered `200` responses to `GET` and `HEAD` requests: computes a Wyhash content hash and sets an `ETag` response header (strong `"<16hex>"` by default; weak `W/"<16hex>"` when `config.weak = true`). If the handler already set an `etag` header that value is used as-is (no re-hash). Evaluates `If-None-Match` using RFC 7232 weak comparison — supports `*` wildcard and comma-separated lists — and, on a match, returns `304 Not Modified` with an empty body, the `etag` header, and any `cache-control`/`vary` headers the handler set. Streaming responses (`streamer`/`pull_streamer`), WebSocket upgrades, non-`200` responses, and requests with unsafe methods (e.g. `POST`) pass through untouched — no `ETag` is added and `If-None-Match` is ignored. Zero heap beyond the request arena. Register `etag` **before** `compress` so the ETag covers the compressed representation (compress sets `Vary: Accept-Encoding`, giving each encoding its own cache entry).

## [0.17.0] - 2026-06-23

### Added

- Built-in `rateLimit` middleware (`zax.rateLimit(Ctx, config)`) — comptime-configured token-bucket throttle; keyed by the first hop of `x-forwarded-for` (or `x-real-ip` fallback) when the app trusts forwarded headers (`trust_forwarded`); when no key is derivable, `on_missing` selects a coarse shared bucket (`.shared`, default) or unconditional pass-through (`.bypass`); on every allowed response emits `x-ratelimit-limit`, `x-ratelimit-remaining`, and `x-ratelimit-reset`; on throttle returns `429 Too Many Requests` with those three headers plus `retry-after`; zero heap — state lives in a comptime-sized static slot table (`max_keys`, default 1024) guarded by an atomic spinlock; when the table is full the lowest-tokens key is evicted; keys longer than `key_max_len` (default 64, covers IPv6) are truncated.

## [docs] - 2026-06-23

Documentation-only release (untagged — no library change).

### Added

- **Example apps + cookbook + README logo** — four runnable example apps (`todo-api` REST/CRUD with mutable state + metrics, `auth-sessions` cookie sessions + guard middleware, `file-upload` multipart + static serving, `websocket-live` WS echo on both backends), a `docs/examples.md` cookbook, a README logo header, and a CI compile-check that builds every example. No library code change.

## [0.16.0] - 2026-06-23

### Added

- **WebSocket fragmentation, control frames, and message cap** — `on_message` now receives whole reassembled messages (continuation frames joined). The framework auto-replies to pings with pongs and performs the RFC 6455 close handshake (no longer raw TCP close). Reassembled messages are bounded by the new `ws_max_message_size` option (default 1 MiB); over-cap → `1009` close, protocol violations → `1002` close. Single-frame messages stay zero-copy. Both backends. WebSocket core protocol is now feature-complete.

### Changed

- **WebSocket `on_message` now delivers whole messages, not raw frames.** Continuation/ping/pong/close frames no longer reach `on_message` (the framework reassembles messages and handles control frames). Handlers that echo `(msg.opcode, msg.payload)` are unaffected.

## [0.15.0] - 2026-06-22

### Added

- **Evented WebSocket support** — WebSocket handlers now run on the evented (reactor) backend (`app.serveEvented`) as well as the threaded backend, with the same handler. The reactor performs the handshake non-blocking and drives the handler per readable event; `conn.send` is non-blocking with bounded outbound buffering (drained on writable; closes on overflow).

### Changed

- **WebSocket handler API unified (breaking).** The blocking `while (conn.read())` loop is replaced by a callback handler: `onUpgrade(.{ .on_message = fn, .on_open = ?fn, .on_close = ?fn })`. `WsConn.read()` is removed; `WsConn` now exposes `send`/`close`/`state`. The same handler runs on both `app.serve` and `app.serveEvented`. (Pre-1.0 API change.)

## [0.14.0] - 2026-06-22

### Added

- **WebSocket threaded upgrade + handler API** (`zax.WebSocket` extractor, `zax.WsConn`) — second WebSocket slice. A handler takes the `WebSocket` extractor and calls `onUpgrade(cb)`; the server validates the RFC 6455 handshake, sends `101 Switching Protocols` with the computed `Sec-WebSocket-Accept`, and runs a per-connection handler that receives client frames and can send frames back. `conn.send(opcode, payload)` writes one server frame; `conn.state(T)` reaches app state. Non-upgrade requests to a WebSocket route get `426 Upgrade Required`. Single-threaded per connection.

## [0.13.0] - 2026-06-22

### Added

- **WebSocket protocol primitives** (`zax.ws`) — first WebSocket slice: a pure RFC 6455 codec with no server integration yet. `acceptKey` computes the `Sec-WebSocket-Accept` handshake value; `parseFrame` decodes and unmasks one masked client frame in place (zero-copy payload slice), validating control-frame structure and reporting `Incomplete` for partial buffers; `writeFrame` serializes one unmasked server frame with the minimal 7/16/64-bit length form. Connection upgrade, takeover, fragmentation reassembly, and control-frame semantics follow in later releases.

## [0.12.0] - 2026-06-22

### Added

- Built-in `compress` middleware (`zax.compress(Ctx, config)`) — comptime-configured gzip compression for buffered responses; skips streaming responses, bodies below `min_length` (default 1024 bytes), clients not advertising `gzip` in `Accept-Encoding`, already-encoded responses, non-text content types, and cases where compression yields no size reduction; sets `Content-Encoding: gzip` and `Vary: Accept-Encoding` on compressed responses. Compression level configurable: `.fastest`, `.default`, `.best`.

## [0.11.0] - 2026-06-21

### Added

- Built-in `cors` middleware (`zax.cors(Ctx, config)`) — comptime-configured `Access-Control-*` headers; supports wildcard (`.any`) and exact-match allowlist (`.list`) origin policies; reflects the concrete origin with `Vary: Origin` when using `.list` or when `credentials = true`; configurable `methods`, `allow_headers`, `expose_headers`, `credentials`, and `max_age`. Auto-preflight: `OPTIONS` requests are answered with `204` and allow-headers without registering an `OPTIONS` route (dispatch runs the global chain for unrouted OPTIONS preflights).

## [0.10.0] - 2026-06-21

### Added

- `SetCookie` / `Response.withCookie` / `Response.expireCookie` — build and append `Set-Cookie` response headers (RFC 6265); supports `Max-Age`, `Domain`, `Path`, `Secure`, `HttpOnly`, and `SameSite` (`Strict`/`Lax`/`None`); name and value validated at serialize time (invalid name → `error.InvalidCookieName`, invalid value → `error.InvalidCookieValue`); value emitted raw (symmetric with the `Cookies` read extractor).

## [0.9.0] - 2026-06-21

### Added

- `Headers` extractor — zero-copy, case-insensitive access to every request header via `.get(name)`, `.has(name)`, `.getAll(arena, name)` (all values, arena-allocated slice), `.all()`, and `.count()`.
- `Multipart` extractor — parse `multipart/form-data` request bodies (file uploads) into a zero-copy list of parts (`mp.field` / `mp.file` / `mp.parts`); bounded by `max_body_size` and a 1024-part cap (malformed → 400, too many parts → 413).

## [0.8.2] - 2026-06-21

Tooling/infrastructure release — no library API or behavior change.

### Added

- **Continuous integration** (`.github/workflows/ci.yml`): `zig build test` on Linux (epoll) and macOS (kqueue) plus a benchmark compile-check, on every push and pull request. New `zig build bench-build` step (compile-check the bench exe without running it).
- **Fuzzing harness**: Zig-native fuzz tests for the request-head parser (`parseHead`) and the inbound chunked-body decoder (`decodeInPlace`) — run with `zig build test --fuzz`; the same tests run as a seed-corpus smoke under plain `zig build test`.
- **Benchmark tooling**: cross-framework memory (RSS) capture, a large-payload (`PAYLOAD_KB`) scenario, and a `soak.sh` leak check in `benchmarks/cross/`.

## [0.8.1] - 2026-06-20

### Security

- Reject ambiguous request framing with `400 Bad Request` — a request carrying both `Content-Length` and `Transfer-Encoding`, or duplicate `Content-Length` / multiple `Transfer-Encoding` headers (RFC 7230 §3.3.3) — to prevent HTTP request smuggling. Both backends.

## [0.8.0] - 2026-06-20

### Added

- Full standard HTTP status set as `Status` variants, plus `Response.fromCode(u16)` for arbitrary/non-standard codes (the `Status` enum is now non-exhaustive). Expanded the canonical `Error` set (`Gone`, `UnsupportedMediaType`, `NotAcceptable`, `PreconditionFailed`, `BadGateway`, `GatewayTimeout`) with `classify` mappings.

### Changed

- Evented reactor: per-connection buffers are now allocated lazily on first use and retained, instead of preallocated for the whole pool — idle RSS drops dramatically (footprint tracks peak concurrent connections; `max_connections` stays the cap).

### Fixed

- Evented reactor: buffered (non-streamed) responses larger than the write buffer (default 8 KB) are now sent correctly — the head is written from the buffer and the body is streamed in place — instead of returning 500. The threaded backend was unaffected.

## [0.7.0] - 2026-06-19

### Changed

- Threaded backend: pull streams (`streamPull`/`ssePull`) now back off (`Options.stream_repoll_ms`, default 5ms) instead of busy-looping on a not-ready (`chunk(0)`) producer, and honor `Options.stream_idle_timeout_ms` (idle cap, hard-close) — parity with the evented backend.

## [0.6.0] - 2026-06-19

### Added

- Evented reactor: `EventedOptions.stream_idle_timeout_ms` — opt-in whole-stream idle cap that hard-closes a pull stream (`streamPull`/`ssePull`) producing no data for N ms (default 0 = disabled).
- Inbound `Transfer-Encoding: chunked` request bodies are now decoded on both backends (previously rejected with 411). Bounded by `max_body_size`; chunk extensions and trailers tolerated; malformed framing → 400.

## [0.5.0] - 2026-06-18

### Added

- **Chunked transfer-encoding for streamed responses.** Streamed responses (`stream`, `sse`,
  `streamPull`, `ssePull`) now use `Transfer-Encoding: chunked` and keep the connection alive for
  HTTP/1.1 persistent clients, on both backends; connection-close framing remains the fallback
  for HTTP/1.0 / `Connection: close` / keep-alive-disabled.

## [0.4.0] - 2026-06-18

### Added

- **`Response.ssePull` — pull-model Server-Sent Events.** Emits SSE on **both** backends
  (the push `sse()` helper remains threaded-only). `nextFn(*Ctx) -> SsePull` returns
  `{ event, comment, not_ready, done }`; zax frames each event/comment via the SSE wire
  formatter. `not_ready` parks on the evented backend (no busy-spin); an event larger than the
  write buffer closes the connection.

## [0.3.0] - 2026-06-18

The headline is a second, opt-in server backend: an **evented reactor** that
runs natively on Linux (epoll) and macOS/BSD (kqueue). The default
thread-per-connection backend (`App.serve`) is unchanged.

### Added

- **Evented reactor backend (`App.serveEvented`):** N shared-nothing workers
  over `SO_REUSEPORT`, each owning a non-blocking per-connection state machine,
  an epoll (Linux) / kqueue (macOS/BSD) poller, and a coarse per-worker timer
  wheel. Opt-in and Linux+BSD/macOS only; the threaded backend remains the
  default. Worker count defaults to the CPU **affinity mask** (respects
  `taskset`/cgroup cpusets), `EventedOptions.workers` to override. Keep-alive
  and HTTP pipelining supported; transport-abstracted so the state machine is
  unit-tested via a fake transport.
- **True streaming on the evented backend:** `Response.streamPull()` with a
  `PullStreamer { nextFn(ctx, buf) -> PullResult }`, connection-close framing,
  backpressure-aware. Works on both backends.
- **Sparse-SSE readiness park:** when a pull producer returns `chunk(0)`
  (no data yet), the connection parks on the timer wheel instead of
  busy-spinning the poller. `EventedOptions.stream_repoll_ms` (default 5 ms;
  `0` = legacy behavior) tunes the re-poll backoff.
- **`request_id` parity** on the evented backend (matches the threaded path).
- **`Options.tcp_nodelay`** (default `true`): disable Nagle on accepted
  connections; opt out to restore Nagle.
- **`Options.max_in_flight`:** cap concurrent in-flight connections
  (`0` = unbounded, the default).
- **O(1) timer wheel** `nextDeadlineMs` via a lazily-cached min-deadline.

### Fixed

- Evented: arm a read deadline at accept time (no idle-connection fd leak) and
  fire observers on the evented path.
- Evented: arm a write-stall deadline so peers that stall mid-write are reaped.
- Evented: worker `EMFILE`/`ENFILE` backpressure (pause accept, recover).
- `serveEvented` spawn-failure cleanup is a single correct path (no
  double-deinit).
- Poller `wait` checks `errno` and never returns a sentinel count.

### Notes

- `std.Io.Evented` still cannot serve TCP in Zig 0.16 (Dispatch/Uring net ops
  are `*Unavailable` stubs), so the reactor is zax's own epoll/kqueue loop
  rather than the std evented backend. See
  `docs/superpowers/specs/2026-06-17-evented-io-decision.md`.
- Worst-case `max` latency under cloud-VM vCPU steal is an accepted
  characteristic of the shared-nothing model (p99.9 unaffected; throughput
  leader). Work-stealing was spiked and rejected as not-worth-it — see
  `docs/superpowers/specs/2026-06-18-work-stealing-spike.md`.

## [0.2.0] - 2026-06-17

Six themes landed since 0.1.0 — error handling, connection hardening,
extractor/response parity, routing parity, benchmarking, and observability.

### Added

- **Error handling:** a canonical `Error` set with `classify`; extractor and
  handler errors now map to real HTTP statuses; an `onError` hook for custom
  error rendering; 404/405 rendered through the hook with an `Allow` header on
  405; `429 Too Many Requests`.
- **Connection hardening:** `ConnReader` read path with header/body size limits
  (`413`/`431`) and read/idle timeouts (`408`).
- **Request extractors:** `Form`, `Cookies`, and `Bytes`; a shared `urlencoded`
  binder with percent-decoding; percent-decoded `Path` params.
- **Responses:** `Response.html` and typed `Response.json`; redirect constructors
  and `303`/`307`/`308`; streaming bodies (`Response.Streamer`, connection-close
  framing); Server-Sent Events (`Sse`, `Response.sse`).
- **Static files:** a `Files` extractor (`file`/`dir`) with traversal-safe
  `safeJoin`, content-type detection, and `PayloadTooLarge` handling.
- **Routing:** `App.fallback` (custom 404 / SPA index); `*name` wildcard /
  catch-all routes; per-route middleware (`getWith`/`routeWith`); route groups
  (`App.group` — shared prefix and middleware, nestable).
- **Observability:** a per-request observation hook (`App.observe`); a
  thread-safe `AccessLogger` (text or JSON); a `Metrics` collector with
  `snapshot()` and Prometheus exposition (`writePrometheus`); opt-in request-id /
  correlation (`Options.request_id`, the `RequestId` extractor, a validated
  incoming `x-request-id` or a generated id, echoed in the response and access
  log).
- **Benchmarking** (`zig build bench`): warmup + multi-sample median/stddev with
  CLI flags; allocation/memory metrics (bytes/req, peak RSS); coverage micros
  (middleware chain, extractors, wildcard/nested routing) plus e2e scenarios; a
  regression baseline (`--json` snapshot, `--check` gate against a committed
  baseline).

### Fixed

- `Path` parameters are now percent-decoded.
- `Files.safeJoin` rejects control bytes in the requested path.
- Benchmark micros no longer fold away under `ReleaseFast`; the bench rejects
  zero `--iters`/`--conns`/`--reqs`.

### Notes

- Requires Zig **0.16.0**.

## [0.1.0]

Initial release.

[0.8.2]: https://github.com/sirhco/zax/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/sirhco/zax/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/sirhco/zax/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/sirhco/zax/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/sirhco/zax/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/sirhco/zax/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/sirhco/zax/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/sirhco/zax/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/sirhco/zax/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sirhco/zax/releases/tag/v0.1.0
