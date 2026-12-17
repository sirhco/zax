# HTTP/2

zax speaks HTTP/2 when you turn it on, on both backends and with or without TLS:

```zig
var app = try zax.App(*const Db).init(init.gpa, &db, .{ .http2 = true });
```

- **HTTPS:** clients that offer `h2` (ALPN), as browsers do, get HTTP/2. All others
  get HTTP/1.1 as before.
- **Without TLS:** clients that start with HTTP/2 right away ("prior knowledge",
  `curl --http2-prior-knowledge`) get it, all others get HTTP/1.1 on the same port.
  This is for proxies and internal services; browsers use HTTP/2 only over HTTPS. The
  old `Upgrade: h2c` is not supported, and such a request is answered over HTTP/1.1.

The evented backend (`serveEvented`, `serveEventedTls`) differs in a few points, see
[below](#on-the-evented-backend).

## What changes for handlers

Nothing has to: routes, extractors, middleware, files, streams and SSE work the same.

- `req.version_major` is 2, and `version_minor` is 0.
- `:authority` is available as the `host` header, and a cookie that came in several
  fields as one `cookie` header.
- On the threaded backend, requests of one connection run **at the same time**, each in
  a thread of its own.
  With HTTP/1.1, requests of different connections already do, so state that is
  shared safely today still is.
- `connection`, `keep-alive`, `proxy-connection`, `transfer-encoding` and `upgrade`
  headers of a response are left out, because HTTP/2 forbids them. Header names are
  sent in lower case.
- WebSocket routes work over HTTP/1.1 only. Browsers open such a connection for
  `wss://` by themselves.
- A response that fails midway is cut off with a reset of its stream. The connection
  and its other requests go on.
- A canceled request (a closed tab, for example) ends its stream: the next write of
  the handler fails with `error.WriteFailed`, and a pull stream is not called again.
  A handler that writes nothing runs to its end.

Trailers sent by a client are checked and dropped, and handlers cannot send any, so
gRPC does not work. Server push and priorities are not implemented; clients do not
need them.

## Limits

| What | Limit |
|---|---|
| Requests of a connection at once | `http2_max_concurrent_requests` (32). One more is refused, and the client may send it again. A canceled request counts until its handler is done. |
| Request body | as with HTTP/1.1: `max_body_size`, at most `read_buffer_size` → 413 |
| Bodies of a connection together | 8 MiB, or four times the limit above if that is more |
| Header fields | 63 besides `host`, and `read_buffer_size` bytes, counted unpacked plus 32 bytes each → 431. A block in several frames that is more than twice that size closes the connection. Keep `read_buffer_size` at 1 KiB or more; browsers need several. |
| A request from its first to its last byte | `read_timeout_ms` → 408 |
| A client that takes no more of a response | `read_timeout_ms`, then the request is canceled, or the connection closed if the network takes nothing from us for that long |
| A connection without requests | `idle_timeout_ms` |
| Frames that are cheap to send and costly to handle (resets, pings, settings, empty frames) | 1000 at once, then 200 per second; more closes the connection |

`keep_alive` and `max_keep_alive_requests` do not apply. Bodies are read completely
before the handler runs. A client that closes its sending side ends the connection,
unanswered requests included; over HTTP/1.1 it still gets its answer.

**Threads** (threaded backend). A connection uses two threads, and one more for every request that runs.
An answered request no longer counts towards the limit above while its observers and
cleanup run, so a connection can use at most
`2 + 2 * http2_max_concurrent_requests` threads, and normally stays near half of
that. `max_in_flight` still counts connections. Set both on a server that untrusted
clients can reach.

If you limit the threads of your own `Io.Threaded`, leave room for these: without a
free thread a request is refused (the client may send it again), and a new HTTP/2
connection that does not get its second one is closed.

`requestShutdown` tells clients to send no more requests (GOAWAY) and finishes those
that run. As with HTTP/1.1, a stream that never ends holds it up, and so does a client that
stops reading if `read_timeout_ms` is 0.

## On the evented backend

Limits and timeouts are the same, and a connection needs no thread. These points differ:

- **Handlers run one at a time per worker.** All requests of a connection go to the same
  worker, so a handler that blocks holds up the client's other requests, and every other
  connection of that worker. With HTTP/1.1 a browser spreads its requests over several
  connections, and so over several workers. Use the threaded backend for handlers that
  block.
- Requests that wait for something else do not hold up others: a pull stream without data,
  a client that takes no more of one response, an upload that is still coming in.
- The output of a push `stream` or `sse` must fit into `write_buffer_size`, as over
  HTTP/1.1 ([details](evented-backend.md#streaming)); otherwise the answer is a 500. Use
  `streamPull` and `ssePull`.
- `stream_repoll_ms` and `stream_idle_timeout_ms` come from `EventedOptions`.
- On `requestShutdown`, clients get a GOAWAY and the streams that are open are answered,
  as on the threaded backend, except streams of unknown length (`streamPull` without a
  length, `ssePull`), which may never end: those are reset.
- An idle connection needs about 17 KB, or 20 to 32 KB with TLS (measured on Linux with the
  default buffer sizes); after bursts of 100 requests it was 25 to 55 KB, however many there
  were. One whose client does not keep up with its responses has an output buffer of 64 KB
  as well.

## Observers

Every answered request has an `AccessRecord`, as with HTTP/1.1. Requests that never
reach a handler (malformed, too large, timed out) and canceled ones have none.

## Speed

On one machine (Linux container with 4 cores, client included, `h2load`), with a
handler that returns a few bytes:

| | requests per second |
|---|---|
| HTTP/1.1, 32 connections | 181,000 |
| HTTP/2, 32 connections, 1 request at a time | 74,000 |
| HTTP/2, 2 connections, 16 requests at a time | 67,000 |
| HTTP/2, 8 connections, 32 requests at a time | 140,000 |

That was the threaded backend. The evented backend does not change threads; on a smaller
machine (2 cores, client included):

| | threaded | evented |
|---|---|---|
| HTTP/2, 8 connections, 1 request at a time | 150,000 | 288,000 |
| HTTP/2, 8 connections, 32 requests at a time | 299,000 | 1,480,000 |
| the same two over TLS | 103,000 and 251,000 | 131,000 and 930,000 |

Handing a request to another thread costs a few microseconds, which matters only for
handlers as quick as this one. Large files are about as fast as with HTTP/1.1. What
HTTP/2 gains is on slow networks: many requests share one connection and its TLS
handshake. For service-to-service calls on a fast network HTTP/1.1 is often the
better choice.

## Conformance

Checked with [h2spec](https://github.com/summerwind/h2spec), on both backends: over TLS 145 of 146 tests
pass and one is skipped. Without TLS one more fails by design: a connection that
starts with something else than HTTP/2 is an HTTP/1.1 connection there, and gets an
HTTP/1.1 error (400) before it is closed.

Requests are checked as strictly as over HTTP/1.1
([http-parsing.md](http-parsing.md)); a malformed one is reset with PROTOCOL_ERROR.
