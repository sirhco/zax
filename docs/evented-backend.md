# The evented backend (`serveEvented`)

zax ships two server backends:

- **`app.serve(io, addr)`** — the **default**: `std.Io.Threaded`, one OS thread per open connection
  (`max_in_flight` caps open connections, off by default; see [Limits & timeouts](../README.md#limits--timeouts)).
  Portable (every platform), simple, great median latency.
- **`app.serveEvented(io, addr, opts)`** — **opt-in**: a non-blocking epoll/kqueue reactor with
  N shared-nothing workers. Dramatically higher throughput and a flat tail
  under load. Linux (epoll) + macOS/BSD (kqueue).
  With HTTPS: `app.serveEventedTls(io, addr, tls, opts)`
  ([details](deploy-https.md#on-the-evented-backend)).

Both run the *same* handlers, router, middleware, extractors, and observers — only the IO layer
differs. Switching backends is one call; your application code doesn't change.

## When to use which

- **`serve` (default):** simplest deployments, lowest median latency, any platform, handlers
  that do blocking IO, or true keep-alive streaming with the push `streamer`.
- **`serveEvented`:** high connection counts / high throughput, latency-tail-sensitive services.
  Requires handlers to be non-blocking (see limitations).

## Usage

```zig
pub fn main(init: std.process.Init) !void {
    var app = try App(*Db).init(init.gpa, &db, .{});
    defer app.deinit();
    try app.get("/", hello);

    // Threaded (default, portable):
    // try app.serve(init.io, .{ .ip4 = .loopback(8080) });

    // Evented (opt-in; Linux + macOS/BSD):
    try app.serveEvented(init.io, .{ .ip4 = .loopback(8080) }, .{ .workers = 0 });
}
```

`EventedOptions`:
- `workers: usize = 0` — number of worker threads. `0` = the CPU **affinity** count
  (`sched_getaffinity` / online CPUs), so it respects `taskset`/cgroup/container limits.
- `max_connections: usize = 1024` — per-worker cap; excess connections are shed (accept+close).
  With more than one worker, a full worker leaves new connections to the other workers instead.
  On Linux it closes its socket until it has room again (the last worker listening keeps its
  socket and sheds). On macOS and the BSDs, when all are full, connections wait in the listen
  backlog.

**How connections reach the workers.** On Linux each worker has its own `SO_REUSEPORT` socket and
the kernel spreads new connections over them. macOS and the BSDs would give them all to one of
those sockets, so there the workers share one socket instead, and each takes one connection per
wake-up. Each connection then stays on the worker that accepted it.

**Lazy connection buffers.** Each worker's per-connection read/write buffers are allocated on the
first accept into a slot and retained for reuse, so an idle worker commits almost no per-connection
memory. The footprint grows with the peak number of concurrent connections (high-water-mark) rather
than `max_connections × buffer size`. `max_connections` is the cap, not an upfront commitment.

The rest comes from the app's existing `Options` (buffer sizes, `keep_alive`,
`max_keep_alive_requests`, `max_body_size`, `read_timeout_ms`, `idle_timeout_ms`, `tcp_nodelay`,
`request_id`, `http2`). HTTP/2 is described in [http2.md](http2.md#on-the-evented-backend).

`serveEvented` returns `error.EventedUnsupported` on platforms without a poller backend
(Windows/WASM); use `serve` there.

## Performance

Core-pinned cross-framework benchmarks (see `benchmarks/cross/results.md`) consistently show the
evented backend as the **throughput and p99.9 leader**, scaling with cores:

| metric | `serve` (threaded) | `serveEvented` | axum (tokio) |
|---|---|---|---|
| throughput | baseline | **~1.7–1.9× axum** | — |
| p99.9 | tens of ms (thread-park tail) | **sub-ms, best-in-class** | sub-ms |
| median (p50) | best | excellent | higher |

The threaded backend's multi-ms p99.9 tail (a `std.Io.Threaded` thread-park artifact) is
eliminated by the reactor. The only metric where tokio can edge the reactor is worst-case `max`
on overcommitted cloud VMs (work-stealing vs shared-nothing — see limitations).

## Streaming

For large or unbounded bodies, use the pull streamer (`streamPull`) — it streams in bounded
chunks without buffering the whole body, with backpressure, on both backends:

```zig
const Body = struct {
    // ...your producer state...
    fn next(self: *Body, buf: []u8) zax.PullResult {
        const n = self.read(buf);                 // fill buf with the next chunk
        if (n == 0) return .done;                 // end of stream
        return .{ .chunk = n };
    }
};

fn download(body: *Body) zax.Response {
    // streamPull(comptime Ctx, *Ctx, nextFn, content_type)
    return zax.Response.streamPull(Body, body, Body.next, "application/octet-stream");
}
```

`nextFn` should return `.chunk = n` (n>0) when data is ready, `.chunk = 0` when no data is
ready yet (sparse/long-idle streams, e.g. SSE waiting on external events), or `.done` at end.
On persistent HTTP/1.1 connections the body is chunked and the connection is kept alive
afterwards; otherwise the connection closes after the body (see
[below](#keep-alive-after-a-stream-chunked-transfer-encoding)).

On both backends, a `.chunk = 0` parks the connection and re-polls after `Options.stream_repoll_ms`
(default 5 ms; `0` = legacy busy behavior) — it does **not** busy-spin (since v0.3.0 on evented,
now also on threaded). Note the `sse()` helper and the push `stream` streamer are Writer-based
and **not streamed here**: the evented backend renders their whole output into the connection's
write buffer, sends it close-delimited, and sends a 500 and closes if the producer fails or the
output does not fit. For true streaming, drive `streamPull` directly or use `ssePull` (below).
Both backends achieve full parity on pull-stream backoff and idle-cap.

`Options.stream_idle_timeout_ms` (default `0` = disabled) hard-closes a pull stream
(`streamPull` / `ssePull`) that produces no data for that many milliseconds. When triggered,
the connection is truncated (no `0\r\n\r\n` chunked terminator) so the client detects an
incomplete stream. This composes with `stream_repoll_ms` — the re-poll cadence is the check
granularity. Both backends support these knobs (on threaded via base `Options`, on evented
via `EventedOptions`).

### Bodies of known length and files

A pull streamer with `length` set is sent with a `content-length` in pieces of up to
64 KiB. `Files` uses this for files over 64 KiB (text: over 1 MiB). A worker sends at
most 256 KiB of such a body before it turns to its other connections. Disk reads do
block the worker: they take microseconds from the page cache, but can take much longer
from a slow or network disk. Serve large files that are rarely in memory with the
threaded backend or a proxy.

### Server-Sent Events on the evented backend

The push `sse()` helper only streams on the threaded backend (it writes to a blocking writer;
see above for what happens here). For SSE on the evented backend, use the pull-model
`ssePull` — `nextFn` returns one `SsePull` step at a time and zax frames it:

```zig
const Feed = struct {
    fn next(self: *Feed) zax.SsePull {
        if (self.poll()) |ev| return .{ .event = .{ .data = ev } };
        if (self.ended) return .done;
        return .not_ready;   // nothing yet — parks on the timer wheel (no busy-spin)
    }
};

fn events(feed: *Feed) zax.Response {
    return zax.Response.ssePull(Feed, feed, Feed.next);
}
```

`not_ready` emits a 0-byte chunk: on both backends it parks the connection and re-polls after
`stream_repoll_ms`, so sparse streams are efficiently handled on both backends. A single event
larger than the write buffer yields an error and closes the connection.

### Keep-alive after a stream (chunked transfer-encoding)

Pull-streamed responses are sent with **`Transfer-Encoding: chunked`** and keep the connection alive
when the client is HTTP/1.1 and persistent (the default unless it sent `Connection: close`). The
connection is then reused for the next request. HTTP/1.0 clients, `Connection: close`, exceeding
`max_keep_alive_requests`, or a server with keep-alive disabled fall back to connection-close
framing. This applies to `streamPull` and `ssePull` on both backends, and to `stream` and `sse` on
the threaded backend only (here they are always close-delimited, see above). A not-ready
(`chunk(0)`) producer never emits a zero-length chunk (only end-of-stream does).

### Inbound chunked request bodies

Inbound `Transfer-Encoding: chunked` request bodies are now **decoded on both backends** and
delivered to handlers as the normal `ctx.req.body` slice. This replaces the previous 411 rejection.
The decoded body is bounded by `max_body_size` (decoded length) and the read buffer (encoded length);
chunk extensions and trailer headers are tolerated but not surfaced to handlers. Malformed framing
yields a 400 response; exceeding size limits yields 413.

**Request framing validation (RFC 7230 §3.3.3).** Both backends reject ambiguous request framing
to prevent HTTP request smuggling: a request with both `Content-Length` and `Transfer-Encoding`
headers, or with duplicate `Content-Length` / multiple `Transfer-Encoding` headers, receives a
`400 Bad Request` response and the connection is closed. This applies to all inbound requests.

## Responses

**Buffered responses of any size.** A buffered (non-streamed) response larger than the write
buffer is sent by writing the head from the write buffer and then streaming the body in place
across writable events — no fixed cap and no copy. (Previously such responses returned 500 on
the evented backend.)

## Limitations

See "Evented backend status" in `docs/superpowers/specs/2026-06-17-evented-reactor-design.md`.
The key one: **handlers must not block** under `serveEvented` (a blocking handler stalls its
worker's whole event loop) — use sync/compute-only extractors.
