# HTTP/1.1 response semantics and connection handling

How zax frames responses and manages connections (RFC 9110 / RFC 9112). Both
backends (`App.serve` / `App.serveTls` and `App.serveEvented`) follow every
rule below and send the same status line, the same framing headers
(`content-length`, `transfer-encoding`, `connection`) and the same body
bytes, except for push streams (`stream`/`sse`), which the evented backend
buffers and sends close-delimited (see below). No setting turns a rule off;
[http-parsing.md](http-parsing.md) covers how requests are parsed.

## Response framing (R1)

`zax.response.plan(resp, method, version_minor, persistent)` returns a
`Plan` (`mode: BodyMode`, `content_length`, `write_body`, `run_producer`,
`content_type`, `keep_alive`). It is the only place either backend decides
framing; the first matching rule wins:

| Rule | Applies to | On the wire |
|---|---|---|
| 1 | Status 1xx, 204 or 304 (any method) | No `content-length`, no `transfer-encoding`, no `content-type`, no body; every other header (`etag`, `vary`, `cache-control`, `location`, ...) is kept. The producer of a stream never runs. |
| 2 | `HEAD`, buffered response or stream of known length | `content-length: <body length>` and `content-type`, no body. |
| 2 | `HEAD`, other streamed response | `content-type`, no `content-length`, no `transfer-encoding`, no body; the producer never runs. |
| 3 | Streamed, length unknown (`stream`, `sse`, `streamPull`, `ssePull`), persistent HTTP/1.1 request (not push streams on the evented backend, which use rule 4) | `transfer-encoding: chunked`, `connection: keep-alive`. |
| 4 | Streamed, length unknown, otherwise (HTTP/1.0, even with `Connection: keep-alive`; or a non-persistent request) | Close-delimited: `connection: close`, no `transfer-encoding`, the body ends when the server closes. |
| 5 | Buffered, or a stream of known length (`pull_streamer.length`, used by `Files`) | `content-length: <body length>` and the body. If the producer ends early, the connection closes. |

The server owns the framing headers: a `content-length` or `transfer-encoding`
(any case) that a handler puts in `headers` is never sent, also not on a HEAD of a
stream. At most one `content-type` line is sent: the first `content-type` in
`headers`, if any, replaces `Response.content_type`, and rule 1 drops both.

Rules 1 and 2 keep the request's persistence, so a HEAD request can be
followed by another request on the same connection.
`zax.response.writesBody(status, method)` is false exactly for rules 1-2.

On the evented backend a push stream (`stream`/`sse`) is not streamed: its
output is rendered into the write buffer after the head (rule 4,
close-delimited) and the connection closes; a 500 with `connection: close` is
sent instead when the producer fails or the output does not fit. Use
`streamPull`/`ssePull` there for true streaming.

## HEAD (R2)

A `HEAD` request to a path with no HEAD route but a GET route runs the GET
handler, with the same middleware; the response is then framed by rule 2. An
explicit HEAD route takes priority. A 405 `allow` header lists `HEAD`
whenever it lists `GET`, and always `OPTIONS` (`allow: GET, HEAD, OPTIONS`). GET
handlers must therefore be safe to run for HEAD (RFC 9110 §9.2.1).

## OPTIONS

When the app has no OPTIONS route for the request, the server answers it:

| Request | Answer |
|---|---|
| `OPTIONS` on a path that has routes for other methods | 204 with the path's methods, e.g. `allow: GET, HEAD, OPTIONS` |
| `OPTIONS *` (also `OPTIONS http://host`) | 204 without `allow`; routes and the fallback are never consulted |
| `OPTIONS` on an unknown path | The fallback, or 404 |

The first two run as the end of the global middleware chain, and what the chain
returns is sent as is: `cors` still answers preflights, and a response a
middleware makes itself gets no `allow`. An error from the chain is rendered like
any other; `on_error` is not called for the automatic answer. An OPTIONS route
registered on the same pattern takes priority. A catch-all OPTIONS route
(`/*path`) does not: a path that matches a more specific route without OPTIONS
still gets the automatic answer.

## WebSocket upgrades

A WebSocket upgrade requires `GET`: a handshake with any other method (such as a
HEAD that fell back to the GET route) gets 426 instead of 101, like any request
to a WebSocket route that is not a valid handshake. The 426 carries
`upgrade: websocket` and a `connection: Upgrade` line beside the server's own
`connection` line (RFC 9110 §15.5.22), unless an `on_error` response already has an
`upgrade` header or uses another status.

A client may send frames right behind the handshake without waiting for the 101:
both backends process them directly after `on_open`. On the evented backend there
are two limits. If the client's FIN arrived with the handshake, the server answers
the frames it has and those that one more read returns, then closes: later frames,
and any reply the socket does not take at once, are dropped. If more input is still
unread at that point, the close may reset the connection, and replies already written
can be lost too. And when `on_open` itself closes the connection, what it sent goes
out only as far as the socket takes it at once. Frames that came with the handshake
are not delivered after such a close.

On the evented backend messages go out as `on_open` sends them. What a blocked socket
does not take waits in the write buffer (`write_buffer_size`); a message that does not
fit in the rest of that buffer closes the connection.

`conn.close()` sends a Close frame with code 1000, unless the handler already sent a
Close frame, and then closes without waiting for the client's answer. This also works
in `on_close`, if the client is still there. The frame is sent on a best-effort basis: the evented backend drops what the socket does not take
at once, and unread input can make the close a reset. Nothing is sent after a Close
frame: `conn.send` fails with `error.WriteFailed`.

## Files: conditional requests and ranges

`Files.file` and `Files.dir` follow RFC 9110 §13 and §14 for GET and HEAD. Other
methods get the whole file without the headers below.

The `etag` is strong: the modification time in nanoseconds and the size, in hex.
`last-modified` is the modification time, or the current time if that is in the
future. The conditions are evaluated in this order:

| Step | Header | Result |
|---|---|---|
| 1 | `If-Match`: no strong match | `error.PreconditionFailed` (412) |
| 2 | Without `If-Match`, `If-Unmodified-Since`: modified later | `error.PreconditionFailed` (412) |
| 3 | `If-None-Match`: weak match | 304 with `etag` and `last-modified` |
| 4 | Without `If-None-Match`, `If-Modified-Since`: not modified later | 304 with `etag` and `last-modified` |
| 5 | GET with `Range`, and `If-Range` absent or matching | 206, 416 or 200, see below |

A date that does not parse is ignored; the two obsolete date formats are accepted.
`If-Range` matches an equal strong entity-tag or exactly the `last-modified` date. A
date cannot tell two versions written within one second apart. RFC 9110 §13.1.5
accepts a date only when it can; like other servers, zax accepts any exact match.
The `etag` does not look at the content: two versions with the same time and size
have the same tag.

| `Range` | Answer |
|---|---|
| One range that starts inside the file (`bytes=0-99`, `bytes=100-`, `bytes=-5`) | 206 with `content-range`, cut at the end of the file |
| One range that starts at or after the end, or `bytes=-0` | 416 with `content-range: bytes */<size>` |
| Several ranges, another unit, a malformed value, or an empty file | 200, the whole file |

`compress` never gzips a 206. When it gzips a response that has a strong `etag`, it
sends the tag as a weak one (`W/"..."`), because the bytes differ, and drops
`accept-ranges`; such a tag still gives 304 but never resumes a download. A 304
with an `etag`, or a 206, of a compressible type always gets `vary: accept-encoding`,
even if the 200 was too small to gzip and has none; the 304 has the weak tag if that is
the one the client sent.

## Date (R3)

Every response either backend writes (buffered, streamed, routed errors and
terminal errors) carries exactly one `date` header in IMF-fixdate form
(RFC 9110 §5.6.7), e.g. `date: Sat, 12 Dec 2026 06:54:20 GMT`. When the
response's own headers already contain `date` (any case), only that one is
sent. The value is formatted at most once per second (`zax.response.DateCache`,
one per evented worker, one per threaded connection). The interim
`100 Continue` and the WebSocket `101` carry no `date`.

## Expect (R4, R5)

`zax.request.expectAction(req, framing, body_complete)` returns:

| Request | Action | On the wire |
|---|---|---|
| HTTP/1.0, or no `Expect` | `.none` | Normal handling. |
| `Expect: 100-continue` (case-insensitive, OWS trimmed), body expected and not yet fully received | `.send_continue` | `HTTP/1.1 100 Continue\r\n\r\n` exactly once, before the server waits for body bytes; then the body is read and the request answered normally. |
| `Expect: 100-continue`, no body or the body is already buffered | `.none` | Normal handling (no 100). |
| Any other `Expect` value, or more than one `Expect` field (HTTP/1.1) | `.reject_417` | `417 Expectation Failed` with `connection: close`; the body is not read and the handler does not run. |

The size check comes first: a `Content-Length` over the body limit gets 413
with no `100 Continue` before it. A client that sends the body without
waiting still works. On the evented backend a client that has already shut down
its sending side gets no `100 Continue`: if the whole body has arrived the request
is answered, otherwise the connection closes silently.

## Lingering close (R6)

When the server closes a connection after writing a response while client
input may still be unread, it does not close at once (closing with unread
input sends a TCP reset, which can destroy the response before the client
reads it). It:

1. shuts down only its sending side (over TLS, `close_notify` first);
2. reads and discards input until EOF, 2000 ms after the shutdown, or 65536
   discarded bytes, whichever comes first;
3. closes.

This happens always after a terminal error response
(400/408/413/414/417/431/501/505) or a `close_connection` response (the
header-injection 500), and after any other server-initiated close (HTTP/1.0 or
`Connection: close` requests, `max_keep_alive_requests`, the end of a
close-delimited stream) only when bytes past the answered request are already
buffered. Every other close (nothing buffered, the idle timeout) is immediate.
A client that has already shut down its sending side gets the same treatment:
the server discards what is still unread up to the EOF, then closes, with no
wait once the EOF has arrived. The limits are fixed. The evented backend
never blocks a worker to linger. Clients should close (or half-close) once they
have read a `connection: close` response; a client that keeps the connection
open sees EOF right after the response, and the server fully closes the
connection at most 2 s later.

## Half-close (R7)

When a client shuts down its sending side right after sending requests
(`shutdown(SHUT_WR)`), the evented backend still reads everything the kernel
holds and answers each complete request in order, including requests that
arrive while a response is being written and requests that straddle the end of
the read buffer. The last one gets `connection: close`, and the connection
closes once the responses are written. With no complete request left it closes
silently. The last response may still say `keep-alive` when the server could
not tell that it was the last: the read buffer was full, or the FIN was only
seen after that response was prepared. WebSocket connections and parked pull
streams close at once when the peer goes away, except that a FIN that came with a
WebSocket handshake is handled as described under
[WebSocket upgrades](#websocket-upgrades); a pull stream that has nothing ready
after the client's FIN closes instead of parking. (The threaded
backend reads blocking: it answers the buffered requests and closes when its
next read sees the EOF, so there the last response may still say
`keep-alive`.)

## Idle timeout (R8)

On both backends a connection on which no byte of a new request has arrived,
including a brand-new connection, closes silently (nothing is written) when
`idle_timeout_ms` expires. Once a request's first byte arrives,
`read_timeout_ms` applies as one absolute deadline and expiry gets 408.

`idle_timeout_ms = 0` therefore means a silent connection has no deadline
(under `serveTls` the TLS handshake still has its own limit). On the evented
backend this includes a new connection, which `read_timeout_ms` used to bound:
it now starts at the first byte.

## Vary from compress (R9)

The `compress` middleware adds `accept-encoding` to `Vary` for every
buffered response it could compress (compressible content type, body at least
`min_length`, no `content-encoding`), whether or not this request accepted
gzip, so a cache never serves one form to a client that needs the other. An
existing `vary` is extended (`vary: origin, accept-encoding`) unless it
already lists `accept-encoding` (any case) or is `*`; with several `vary`
fields the first is edited.

## Observers

Observers see the status actually written; `AccessRecord.bytes` is 0 when no
body bytes were written (rules 1-2) and for streams of unknown length, else the
`content-length`. A completed WebSocket upgrade is recorded
as 101 on both backends, whatever status middleware left on the response. On the evented backend observers and
`Conn.on_response` run after the response is prepared and before it is sent, so
a response that had to be replaced (e.g. a push stream that does not fit) is
reported as the 500 the client gets.
