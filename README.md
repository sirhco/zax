<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/zax-icon-velocity-dark.svg">
    <img src="assets/zax-icon-velocity-light.svg" height="96" alt="zax">
  </picture>
</p>
<p align="center">
  <img src="assets/zax-wordmark.svg" height="40" alt="zax">
</p>

[![CI](https://github.com/sirhco/zax/actions/workflows/ci.yml/badge.svg)](https://github.com/sirhco/zax/actions/workflows/ci.yml)

An [Axum](https://github.com/tokio-rs/axum)-style HTTP web framework for **Zig 0.17**.
Typed handlers, comptime extractors, a radix router, read-only shared state, and
graceful shutdown — built from scratch on the new `std.Io` interface.

> Requires Zig 0.17.x. v0.19.0 is the last release supporting Zig 0.16.

**New here?** Read [`docs/getting-started.md`](docs/getting-started.md) and run the
standalone consumer in [`examples/hello-service/`](examples/hello-service).

## Examples

Runnable, self-contained apps under [`examples/`](examples) — each is its own package
that depends on this repo, so `cd examples/<name> && zig build run` just works. See the
[examples cookbook](docs/examples.md) for walkthroughs.

| Example | Demonstrates |
| --- | --- |
| [`hello-service`](examples/hello-service) | Minimal app: `State`, `Path`, `Query`, `Json`, middleware |
| [`todo-api`](examples/todo-api) | REST/CRUD JSON API, mutable `State` + atomic spinlock, metrics + access log |
| [`auth-sessions`](examples/auth-sessions) | Cookie sessions + a guard middleware (401 on missing/invalid) |
| [`file-upload`](examples/file-upload) | `multipart/form-data` uploads + static file serving |
| [`websocket-live`](examples/websocket-live) | WebSocket echo on both `serve` and `serveEvented` |
| [`cloud-run`](examples/cloud-run) | Ready for Cloud Run: `PORT`, HTTP/2, stops on SIGTERM, Dockerfile ([guide](docs/cloud-run.md)) |

```zig
const zax = @import("zax");

fn index() zax.Response {
    return zax.Response.text("Hello from Zax\n");
}

fn getUser(p: zax.Path(struct { id: u64 }), a: zax.Alloc) !zax.Response {
    const body = try std.fmt.allocPrint(a.value, "user {d}\n", .{p.value.id});
    return zax.Response.text(body);
}

pub fn main(init: std.process.Init) !void {
    var app = try zax.App(*const Db).init(init.gpa, &db, .{});
    defer app.deinit();
    try app.get("/", index);
    try app.get("/users/:id", getUser);
    try app.serve(init.io, .{ .ip4 = .loopback(8080) });
}
```

## Why Zig 0.17 / std.Io

Zax is built on the `std.Io` interface and other capabilities verified against
Zig 0.17.1:

- **`std.Io` as an interface.** The server takes a `std.Io` value the same way
  other code takes an `Allocator`. It names no concrete backend, so the same
  framework code runs on `Io.Threaded` (thread pool) and on zax's own evented
  reactor (`App.serveEvented`, epoll/kqueue) unchanged — your middleware and
  handlers are portable across the concurrency model.
- **"Juicy Main."** `pub fn main(init: std.process.Init)` hands you a ready
  allocator (`init.gpa`) and Io (`init.io`) — no manual GPA/event-loop setup.
- **Comptime signature reflection.** Handlers are plain functions; Zax inspects
  their parameter types at compile time (`@typeInfo(...).@"fn".param_types` +
  `std.meta.ArgsTuple`) and wires each to an extractor. Zero runtime dispatch.

## Extractors

A handler is any function whose parameters are extractor types. They are filled
in declaration order; the order maps to nothing magic except that a **body
extractor must come last** (enforced at compile time).

| Extractor | Binds |
|---|---|
| `Path(T)` | path params (`/users/:id`) → struct fields or a scalar (percent-decoded) |
| `Query(T)` | query string → struct fields (`?T` = optional, percent-decoded) |
| `Json(T)` | request body parsed as JSON (arena-allocated) — must be last |
| `State(T)` | the app's read-only shared state (no locks, no refcount) |
| `Alloc` | the per-request arena allocator, for building response bodies |
| `Forwarded` | proxied connection info (`scheme`/`host`/`client_ip`) from `X-Forwarded-*` |
| `Form(T)` | urlencoded request body → struct fields (must be last) |
| `Cookies` | request cookies via `.get(name)` |
| `Bytes` | the raw request body (`[]const u8`, must be last) |
| `Multipart` | parse `multipart/form-data` request bodies (file uploads) → a zero-copy parts list; `mp.field(name)` (text), `mp.file(name)` (file), `mp.part(name)` (either); must be last |
| `Headers` | access all request headers — `.get(name)` (first match, case-insensitive), `.has(name)`, `.getAll(arena, name)` (all matches), `.getCombined(arena, name)` (all matches joined with `", "`), `.all()`, `.count()` |
| `Files` | serve files: `files.file(path)` / `files.dir(root, requested)` (traversal-safe), with `ETag`, conditions and ranges |
| `RequestId` | the request's correlation id (validated incoming `X-Request-Id` or generated) — opt-in via `Options.request_id`; see [Request IDs](#request-ids) |
| `WebSocket` | upgrade a connection to WebSocket via `.onUpgrade(handler)`; see [WebSocket](#websocket) |

Handlers return anything that satisfies `IntoResponse`: a `Response`, a `Status`,
a byte-string, or a custom type with `pub fn intoResponse(self) Response`. A
returned error becomes a `500`.

### Multipart form data (file uploads)

The `Multipart` extractor parses `multipart/form-data` request bodies into a
zero-copy parts list, reading directly from the request buffer:

```zig
fn upload(mp: zax.Multipart, a: zax.Alloc) !zax.Response {
    const desc = mp.field("desc") orelse "untitled";
    if (mp.file("upload")) |file| {
        // file is a zax.MultipartPart{ name, filename, content_type, data }
        // where data is a []const u8 slice into the request body
        const body = try std.fmt.allocPrint(a.value, "uploaded {s} ({d} bytes): {s}\n",
            .{ file.filename, file.data.len, desc });
        return zax.Response.text(body);
    }
    return .{ .status = .bad_request };
}
// curl -F "desc=my file" -F "[email protected]" localhost:8080/upload
```

Errors: malformed multipart framing → `400`, exceeding 1024 parts or `max_body_size` → `413`.
Each `Part` is valid for the request's lifetime (borrowed slices into the request body).

### Request headers

The `Headers` extractor gives zero-copy, case-insensitive access to every request header:

```zig
fn echo(h: zax.Headers, a: zax.Alloc) !zax.Response {
    const accept = h.get("accept") orelse "*/*";
    // all values for a repeated header (allocates only the result slice)
    const fwds = try h.getAll(a.value, "x-forwarded-for");
    _ = fwds; // []const []const u8, in order
    return zax.Response.text(accept);
}
```

`.get(name)` returns the first match; `.has(name)` tests existence; `.getAll(arena, name)`
collects every value into an arena-allocated slice; `.getCombined(arena, name)` joins them
with `", "` (null when absent, no allocation for a single line), which is how to read a list
header such as `Accept` that a client may repeat; `.all()` / `.count()` expose the full list.

### Cookies

The `Cookies` extractor reads cookies from the `Cookie` request header —
`.get(name)` returns the first matching value (raw; not percent-decoded):

```zig
fn handler(c: zax.Cookies) zax.Response {
    const sid = c.get("sid") orelse return zax.Response.fromStatus(.unauthorized);
    _ = sid;
    return zax.Response.text("ok\n");
}
```

To **set** cookies on the response, use `zax.SetCookie` with
`Response.withCookie(arena, cookie)` or `Response.expireCookie(arena, name, path)`.

`zax.SetCookie` fields:

| Field | Type | Default | Description |
|---|---|---|---|
| `name` | `[]const u8` | — | Cookie name (RFC 6265 token) |
| `value` | `[]const u8` | — | Cookie value (raw, validated cookie-octet) |
| `max_age` | `?i64` | `null` | `Max-Age` in seconds; `0` expires immediately |
| `domain` | `?[]const u8` | `null` | `Domain` attribute |
| `path` | `?[]const u8` | `null` | `Path` attribute |
| `secure` | `bool` | `false` | Adds `; Secure` |
| `http_only` | `bool` | `false` | Adds `; HttpOnly` |
| `same_site` | `?zax.SameSite` | `null` | `.strict` → `Strict`, `.lax` → `Lax`, `.none` → `None` |

`withCookie` appends a `set-cookie` header; multiple calls emit multiple lines.
`serialize` validates the name (RFC 6265 token) and value (cookie-octet: rejects
CTL, space, `"`, `,`, `;`, `\`); empty value is allowed. The value is emitted
**raw** (symmetric with the `Cookies` read extractor, which does not percent-decode).
`domain` and `path` are emitted as-is — only CR/LF are rejected (to prevent
header injection); do not interpolate untrusted data into these attributes.

> **Note:** Browsers require `Secure` when `SameSite=None` — set `.secure = true`
> explicitly; it is not auto-enforced.

```zig
fn login(a: zax.Alloc) !zax.Response {
    return (try zax.Response.text("welcome").withCookie(a.value, .{
        .name = "sid",
        .value = "abc123",
        .max_age = 3600,
        .path = "/",
        .http_only = true,
        .same_site = .lax,
    }));
}

fn logout(a: zax.Alloc) !zax.Response {
    // clear the cookie: empty value, Max-Age=0
    return zax.Response.text("bye").expireCookie(a.value, "sid", "/");
}
```

`expireCookie(arena, name, path)` is shorthand for `.withCookie` with an empty
value, `Max-Age=0`, and the given path (pass `null` to omit `Path`).

## Middleware

Register an ordered chain wrapping matched route handlers. A middleware gets the
context and a `*Next` cursor; calling `next.run()` continues the chain. This
covers pass-through, **short-circuit** (return without `next` — e.g. auth), and
**post-processing** (call `next`, then mutate the response).

```zig
const Api = zax.App(*const Db);

fn requestId(ctx: *const Api.Context, next: *Api.Next) anyerror!zax.Response {
    const r = try next.run();
    return r.withHeader(ctx.arena, "x-request-id", "…");
}

try app.use(&requestId);
```

Middleware run after routing, so `404`/`405` short-circuit before the chain. The
exceptions are a [fallback](#fallback) and the server's automatic `OPTIONS` answer
(`204`): both run through the global chain.

### Per-route middleware

`getWith` / `postWith` / `putWith` / `deleteWith` (and the generic `routeWith`)
attach middleware to a single route. They run after the global chain and before
the handler, in tuple order:

```zig
fn requireAuth(ctx: *const Api.Context, next: *Api.Next) anyerror!zax.Response {
    if (ctx.req.header("authorization") == null) return zax.Response.fromStatus(.unauthorized);
    return next.run();
}

try app.getWith("/admin", .{&requireAuth}, adminHandler);
try app.get("/", homeHandler); // unchanged, no per-route middleware
```

### Route groups

`app.group(prefix, .{ ...middleware })` returns a group that shares a path prefix
and middleware across its routes. Groups nest and reuse the same verbs
(`get`/`post`/… and `getWith`/…). Order is global → group → route → handler:

```zig
const api = app.group("/api", .{&requireAuth});
try api.get("/users", listUsers);      // GET /api/users (global -> requireAuth -> handler)

const v1 = api.group("/v1", .{&requestId});
try v1.post("/items", createItem);     // POST /api/v1/items
```

### Protecting routes

Put access checks in route or group middleware. It is attached to the route, so it
runs however the client spelled the path:

```zig
const admin = app.group("/admin", .{&requireAuth});
try admin.get("", dashboard);           // GET /admin
try admin.get("/users", listAdmins);    // GET /admin/users

try app.getWith("/reports", .{&requireAuth}, reports); // a single route
```

A group protects the routes registered through it, not every path under its prefix.

Do not protect routes by comparing `Request.target` or `Request.path` in global
middleware. `target` may be a full URL (`http://host/admin`), and one trailing slash
is ignored when matching: `/admin/` runs the `/admin` route, so a check for exactly
`/admin` misses it. Only a [catch-all route](#wildcard-routes) keeps that slash, in
its tail: with `/assets/*path`, `/assets/a/` captures `a/`.

Paths with doubled slashes (`//admin`, `/admin//`, `/a//b`) match no static or
`:param` route; they get the fallback or a 404, unless a catch-all matches. A path
that starts with `//` matches no route at all, not even a catch-all; a doubled slash
later in the path can still match one. Before 0.25.0 the router skipped empty
segments, so `//admin` ran the `/admin` route and evaded a check for the prefix
`/admin`, in global middleware or in a proxy in front of zax.

### Built-in: CORS

`zax.cors(comptime Ctx: type, comptime config: zax.Cors)` returns a global
middleware that attaches `Access-Control-*` headers and answers `OPTIONS`
preflight requests with `204 No Content`.  Register it with `app.use`:

```zig
const Api = zax.App(*const Db);

var app = try Api.init(init.gpa, &db, .{});
try app.use(zax.cors(Api.Context, .{
    .origins = .{ .list = &.{ "https://example.com", "https://app.example.com" } },
    .credentials = true,
    .max_age = 86400,
}));
```

**`zax.Cors` config fields** (all comptime, all have defaults):

| Field | Type | Default | Description |
|---|---|---|---|
| `origins` | `Origins` | `.any` | `.any` → wildcard; `.list` → exact-match allowlist |
| `methods` | `[]const u8` | `"GET, POST, PUT, DELETE, OPTIONS"` | `Access-Control-Allow-Methods` |
| `allow_headers` | `[]const u8` | `"Content-Type"` | `Access-Control-Allow-Headers` |
| `expose_headers` | `?[]const u8` | `null` | `Access-Control-Expose-Headers` (omitted when null) |
| `credentials` | `bool` | `false` | emit `Access-Control-Allow-Credentials: true` |
| `max_age` | `?u32` | `null` | `Access-Control-Max-Age` in seconds (omitted when null) |

**Origin policies:**

- `.any` — emits `Access-Control-Allow-Origin: *`.  When `credentials = true`,
  the concrete request `Origin` is reflected instead (browsers require a specific
  origin with credentialed requests), and `Vary: Origin` is added.
- `.list = &.{ "https://a.com", … }` — exact-matches the request `Origin`
  against the list.  On match, the origin is reflected and `Vary: Origin` is
  added.  On miss (or no `Origin` header), no CORS headers are emitted.

**Preflight:** `OPTIONS` requests that carry `Access-Control-Request-Method` are
answered with `204` and the appropriate `Allow-*` headers; the handler is not
called.  Because zax runs the global middleware chain even when no `OPTIONS`
route is registered, preflight **just works** — no need to add `OPTIONS` routes.
Any other `OPTIONS` request to a path that only has routes for other methods is
answered by the server: `204` with an `allow` header listing the path's methods (see
[docs/http-semantics.md](docs/http-semantics.md#options)).

### Built-in: gzip compression

`zax.compress(comptime Ctx: type, comptime config: zax.Compress)` returns a
global middleware that gzip-compresses eligible buffered responses.  Register it
with `app.use`:

```zig
const App = zax.App(*const Db);

var app = try App.init(init.gpa, &db, .{});
try app.use(zax.compress(App.Context, .{}));
```

**`zax.Compress` config fields** (all comptime, all have defaults):

| Field | Type | Default | Description |
|---|---|---|---|
| `level` | `Level` | `.default` | Compression level: `.fastest`, `.default`, `.best` |
| `min_length` | `usize` | `1024` | Skip bodies smaller than this many bytes |

**A response is compressed only when all of the following hold:**

- The response is buffered (not a streamed/SSE response).
- The body is at least `min_length` bytes.
- The client `Accept-Encoding` header includes `gzip` and does not disable it (`gzip;q=0`).
- No `Content-Encoding` header is already present on the response.
- The `Content-Type` that is sent (one set in `headers` replaces `content_type`) is text-like: `text/*`, `application/json`,
  `application/javascript`, `application/xml`, `image/svg+xml`, or any type
  ending in `+xml`.
- Compression actually reduces the body size (no-gain responses are passed through unmodified).

On success, `Content-Encoding: gzip` is added to the response.  gzip is the only
supported encoding.

`Vary: Accept-Encoding` is added to every response that could be compressed (all
of the above except the `Accept-Encoding` and no-gain conditions), even when this
request did not get it gzipped.  An existing `Vary` is extended, not duplicated.

### Built-in: rate limiting

`zax.rateLimit(comptime Ctx: type, comptime config: zax.RateLimit)` returns a
global middleware that enforces a token-bucket rate limit per client.  Register
it with `app.use`:

```zig
const App = zax.App(*const Db);

var app = try App.init(init.gpa, &db, .{});
try app.use(zax.rateLimit(App.Context, .{ .capacity = 60, .refill_per_sec = 1.0 }));
```

**`zax.RateLimit` config fields** (all comptime, all have defaults):

| Field | Type | Default | Description |
|---|---|---|---|
| `capacity` | `u32` | `60` | Bucket ceiling and burst limit; reported as `x-ratelimit-limit` |
| `refill_per_sec` | `f64` | `1.0` | Sustained refill rate in tokens per second |
| `max_keys` | `usize` | `1024` | Static slot-table size; when full, the lowest-tokens key is evicted |
| `key_max_len` | `usize` | `64` | Keys longer than this are truncated (64 covers IPv6) |
| `header` | `[]const u8` | `"x-forwarded-for"` | Primary header for client IP; first comma-separated hop is used |
| `fallback_header` | `[]const u8` | `"x-real-ip"` | Fallback header when `header` is absent |
| `on_missing` | `enum { shared, bypass }` | `.shared` | When no key is derivable: `.shared` = one coarse shared bucket; `.bypass` = no limiting |

**Behavior:**

- **Token bucket:** each client starts with `capacity` tokens (the burst ceiling).  One token is consumed per request.  Tokens refill at `refill_per_sec` per second up to `capacity`.
- **Response headers on every allowed request:** `x-ratelimit-limit` (capacity), `x-ratelimit-remaining` (tokens left after this request), `x-ratelimit-reset` (seconds until the bucket refills to capacity).
- **Throttled requests** return `429 Too Many Requests` with those three headers plus `retry-after` (seconds to wait).
- **Key derivation** uses `header` (first hop before the first comma, whitespace-trimmed) then `fallback_header`, but **only when `ctx.trust_forwarded` is `true`**.  When forwarded headers are not trusted, or when neither header yields a usable value, `on_missing` governs: `.shared` applies a single shared bucket to all such requests; `.bypass` passes them through without limiting.
- **Static storage:** the slot table (`max_keys` entries) is baked into the comptime type — zero heap allocation.  Access is guarded by an atomic spinlock.  When the table is full the slot with the fewest tokens is evicted to make room.
- **Key truncation:** keys longer than `key_max_len` are silently truncated before lookup.  The default of 64 bytes is sufficient for any IPv6 address.
- **Comptime memoization caveat:** two `rateLimit` calls with identical `(Ctx, config)` arguments may share one static store.  To guarantee independent buckets per mount point (e.g., different limits for `/api` vs `/admin`), use distinct `config` values.

### Built-in: ETag / conditional requests

`zax.etag(comptime Ctx: type, comptime config: zax.Etag)` returns a global
middleware that adds an `ETag` to buffered `200` GET/HEAD responses and answers
matching `If-None-Match` requests with `304 Not Modified`.  Register it with
`app.use`:

```zig
const App = zax.App(*const Db);

var app = try App.init(init.gpa, &db, .{});
try app.use(zax.etag(App.Context, .{}));
```

**`zax.Etag` config fields** (all comptime, all have defaults):

| Field | Type | Default | Description |
|---|---|---|---|
| `weak` | `bool` | `false` | Emit a weak validator `W/"…"` instead of a strong `"…"` |

**Behavior:**

- **Tagged responses:** only buffered `200 OK` replies to `GET` or `HEAD`
  requests receive an `ETag` header.  Streaming responses
  (`streamer`/`pull_streamer`), WebSocket upgrades, non-`200` status codes, and
  unsafe methods (e.g. `POST`, `PUT`, `DELETE`) pass through untouched — no
  `ETag` is added and `If-None-Match` is never consulted.
- **Content hash:** the ETag value is a 16-hex-digit Wyhash of the response body
  (e.g. `"a3f2c8e1b047d95e"`).  Set `weak = true` to prefix it with `W/` for a
  weak validator.
- **If-None-Match → 304:** the header is evaluated using RFC 7232 weak
  comparison — the `W/` prefix is stripped before comparing opaque tags — so a
  strong `"abc"` matches a weak `W/"abc"` and vice versa.  The wildcard `*`
  matches any tag.  Comma-separated lists are supported.  On a match the
  middleware returns `304 Not Modified` with an empty body; the `etag`,
  `cache-control`, `content-location`, `expires`, `vary` and CORS
  (`access-control-*`) headers from the original response are preserved on the 304.
- **Handler-set ETag respected:** if the handler already set an `etag` response
  header, that value is used for both the `ETag` response header and the
  `If-None-Match` comparison — the body is not re-hashed.
- **Files need no middleware:** the `Files` extractor sets its own `ETag` and
  answers conditional requests itself (see [Static files](#static-files)).
- **Registration order:** register `etag` **before** `compress` so the hash
  covers the compressed bytes.  (`compress` sets `Vary: Accept-Encoding`,
  ensuring each encoding gets its own cache entry.)
- **Zero heap:** all allocations use the per-request arena — no additional heap
  usage.

## Observability

`app.observe(obs)` registers an `zax.Observer` that fires after every routed
request — matched routes, 404, 405, and handler errors — including after streamed
responses. (Parse/transport-level failures that close the connection before
routing — malformed head, read timeout, oversized or chunked body — have no
parsed request and are not observed.)
Multiple observers may be registered; they run in registration order. Zero
overhead when none are registered.

Each observer receives a `zax.AccessRecord`:

| Field | Type | Description |
|---|---|---|
| `method` | `zax.Method` | HTTP method |
| `path` | `[]const u8` | request path (slice into the read buffer) |
| `status` | `u16` | response status code |
| `duration_ns` | `u64` | dispatch + write time in nanoseconds |
| `bytes` | `usize` | response body length as announced (0 for streams of unknown length and when no body is written: HEAD, 1xx/204/304) |

On the evented backend observers run once the response is prepared, before it is
sent: `status` is what the client is sent (e.g. the 500 that replaces a push
stream too large for the write buffer) and `duration_ns` covers dispatch only.

The built-in `zax.AccessLogger` is thread-safe and writes one line per request.
Default format is `.text` (`GET /users/42 200 0.412ms 18b`); set `.json` for
newline-delimited JSON (`{"method":"GET","path":"/users/42","status":200,"dur_us":412,"bytes":18}`).
Call `logger.observer()` to get the `Observer` to pass to `app.observe`.

```zig
pub fn main(init: std.process.Init) !void {
    var app = try zax.App(*const Db).init(init.gpa, &db, .{});
    defer app.deinit();

    var stderr_writer = init.io.stderr(); // std.Io.Writer
    var logger = zax.AccessLogger{ .writer = &stderr_writer, .format = .text };
    try app.observe(logger.observer());

    try app.get("/users/:id", getUser);
    try app.serve(init.io, .{ .ip4 = .loopback(8080) });
}
```

> **Streamed-bytes caveat:** `bytes` is the length the response announces, not a
> count of what was sent: it is `0` for streams of unknown length
> (`Response.stream` / `Response.sse` / `streamPull`), and the full length for a
> file, which on the evented backend is recorded before it is sent.

### Request IDs

Enable per-request correlation IDs with `.{ .request_id = true }`:

```zig
var app = try zax.App(*const Db).init(init.gpa, &db, .{ .request_id = true });
```

When enabled, each request is assigned an ID: a validated incoming `x-request-id`
header is accepted if it is 1–128 characters with charset `[A-Za-z0-9._-]`; an
absent or unsafe header causes a 16-hex-digit ID to be generated instead (per-app
atomic counter). The ID is:

- accessible in handlers via the `zax.RequestId` extractor (`rid.value`) or
  directly as `ctx.request_id`;
- echoed on the response as the `x-request-id` header;
- included in access-log records (`id=…` text / `"request_id":"…"` JSON) when an
  `AccessLogger` is registered.

Incoming IDs are validated against a safe charset before being echoed or logged,
preventing CRLF response-header injection and log-injection attacks.

```zig
fn echoId(rid: zax.RequestId, a: zax.Alloc) !zax.Response {
    const body = try std.fmt.allocPrint(a.value, "request id: {s}\n", .{rid.value});
    return zax.Response.text(body);
}
```

Off by default — zero overhead and identical behavior when disabled.

### Metrics

`zax.Metrics` is a built-in observer that aggregates request outcomes into
lock-free atomic counters. Wire it the same way as `AccessLogger`:

```zig
var metrics = zax.Metrics{};
try app.observe(metrics.observer());
```

It tracks (thread-safely, from the post-response hook):

- **Total requests** and **per-status-class counters** (`1xx`–`5xx`)
- **Total response bytes** (`content-length`; `0` for streams of unknown length)
- **Request-latency histogram** using the Prometheus default buckets
  (0.005 s, 0.01 s, 0.025 s … 10 s)

> In-flight request count is **not** tracked — the hook fires after the
> response is written.

**Point-in-time snapshot** (plain `u64`s, no atomics):

```zig
const snap: zax.MetricsSnapshot = metrics.snapshot();
// snap.total, snap.class[2], snap.bytes_total, snap.duration_sum_ns, snap.buckets[…]
```

**Prometheus text exposition** — call `metrics.writePrometheus(writer)` where
`writer` is a `*std.Io.Writer`. It emits:

- `zax_requests_total{class="Nxx"} N` (one line per class)
- `zax_response_bytes_total N`
- `zax_request_duration_seconds` histogram (`_bucket{le="…"}` cumulative,
  `_sum`, `_count`)

There is **no built-in `/metrics` route** — serve it yourself with a small
handler. Access `metrics` via app state or a module-level variable:

```zig
var METRICS = zax.Metrics{};

fn metricsHandler(a: zax.Alloc) !zax.Response {
    var w = std.Io.Writer.Allocating.init(a.value);
    try METRICS.writePrometheus(&w.writer);
    return .{ .status = .ok, .content_type = "text/plain; version=0.0.4", .body = w.written() };
}

// in main, after creating app:
try app.observe(METRICS.observer());
try app.get("/metrics", metricsHandler);
```

## Fallback

Register a handler for requests that match no route — a custom 404 or an SPA
index fallback. It runs through the global middleware chain (not-found only: a
path that has routes only for other methods still returns 405, or the automatic
204 for `OPTIONS`):

```zig
fn notFound() zax.Response { return zax.Response.fromStatus(.not_found); }
try app.fallback(notFound);

// SPA: serve index.html for any unknown path
fn spa(files: zax.Files) !zax.Response { return files.file("static/index.html"); }
try app.fallback(spa);
```

## Wildcard routes

A `*name` segment is a catch-all: it matches one or more remaining path
segments and captures the tail (slashes included) into `name`. It must be the
last segment, and does not match the bare prefix (`/assets/*path` matches
`/assets/a/b` but not `/assets`). Static and `:param` routes take priority.

```zig
fn serveAsset(p: zax.Path(struct { path: []const u8 }), files: zax.Files) !zax.Response {
    return files.dir("static", p.value.path);
}
try app.get("/assets/*path", serveAsset);
// GET /assets/css/app.css -> path = "css/app.css"
```

The tail never starts with a slash in the request (`/assets//x` does not match), but
zax does not normalize it: with `/proxy/*url`, `/proxy/https://example.com` captures
`https://example.com`. `zax.Path` percent-decodes it, so the handler can also see a
leading `/` that was sent as `%2F`. Check the tail before you use it as a file path
(`files.dir` does) or forward it. A path with a doubled slash can reach the
catch-all instead of a more specific route: with `/files/admin/x` and `/files/*path`,
`/files/admin//x` runs the catch-all with `admin//x`, without the middleware of the
first route, and a server that merges slashes resolves that to `admin/x`.

## Design notes

- **Zero-copy.** The HTTP/1.1 parser and router return `[]const u8` slices
  pointing into the connection read buffer — no heap copies for methods,
  headers, path params, or query values. `Json` is the only allocating
  extractor. Borrowed slices are valid for the request's lifetime only.
- **Per-request arena.** Each connection gets its own `ArenaAllocator` over a
  backing allocator, freed wholesale at end of request. Because each request
  owns its arena, there is no cross-thread arena sharing.
- **Per-connection keep-alive.** Persistent HTTP/1.1 connections (Content-Length
  framing); the arena is reset between requests and the read buffer reused via
  `toss`/`rebase`. Honors `Connection`. Inbound `Transfer-Encoding: chunked`
  request bodies are decoded (bounded by `max_body_size`); streamed responses use
  chunked framing to keep the connection alive on HTTP/1.1 persistent clients
  (except push streams on the evented backend, which close it).
- **`TCP_NODELAY` on every connection.** Nagle's algorithm is disabled so small
  responses are sent immediately instead of being held for the peer's delayed
  ACK (~40 ms) — standard for low-latency HTTP servers.
- **Graceful drain.** `app.requestShutdown(io)` tells the accept loop to stop. The
  loop closes the listening socket, closes connections that wait for a request
  (not on Windows), and awaits the connections whose requests run or are still
  arriving; the last answer of each says `connection: close`, after any complete
  pipelined requests. HTTP/2 connections get a GOAWAY. On the threaded backend,
  WebSocket sessions and open streams are awaited until they end; the evented
  backend closes WebSocket sessions and streams of unknown length (such as SSE)
  at once, and finishes the others.

## HTTPS

Zax can terminate TLS itself: `app.serveTls` serves HTTP/1.1 (and `wss://`)
over TLS 1.3 on the threaded backend, using the pinned pure-Zig
[ianic/tls.zig](https://github.com/ianic/tls.zig) package. With `.http2 = true` it
also serves HTTP/2 (see [below](#http2)).
Certificate and key are PEM, from a file path (relative to the process cwd) or
from bytes:

```zig
try app.serveTls(io, .{ .ip4 = .unspecified(8443) }, .{
    .cert = .{ .path = "/etc/zax/fullchain.pem" }, // leaf first
    .key = .{ .path = "/etc/zax/privkey.pem" },    // PKCS#8 or SEC1 EC
});
// or embedded: .{ .cert = .{ .pem = @embedFile("cert.pem") }, .key = .{ .pem = key_bytes } }
```

`bindTls` is the HTTPS counterpart of `bind`, for binding first and calling
`acceptLoop` yourself. An app that doesn't need TLS can leave it out of the build
with `.tls = false` ([details](docs/deploy-https.md#leaving-tls-out)).

`serveTls` fails before binding if the files can't be read/parsed or the key
doesn't match the certificate. Handlers see `ctx.secure == true` and
`zax.Forwarded` reports `https`. Limits: TLS 1.3 only, one certificate (no SNI), no mTLS, no hot
reload, no 0-RTT/session resumption; ~33 KiB of extra buffers per TLS
connection. `serveEventedTls(io, addr, tls, .{})` does the same on the evented
backend, where idle connections need no such buffers; use an EC key there
([why](docs/deploy-https.md#on-the-evented-backend)). **A reverse proxy (nginx/Caddy/Cloudflare) terminating TLS in front
of plaintext `serve` is still the recommended production setup** — enable
`.trust_forwarded = true` and read `zax.Forwarded` for the real
scheme/host/IP. Both, plus an HTTP→HTTPS redirect recipe, are in
[`docs/deploy-https.md`](docs/deploy-https.md).

## HTTP/2

Off by default; `.http2 = true` turns it on, for both backends:

```zig
var app = try zax.App(*const Db).init(init.gpa, &db, .{ .http2 = true });
```

`serveTls` and `serveEventedTls` then offer HTTP/2 to clients that ask for it, and
`serve` and `serveEvented` accept it from clients that start with it (`curl --http2-prior-knowledge`). HTTP/1.1 keeps working on
the same port. Handlers need no changes. On the threaded backend, requests of one
connection run at the same time, each in its own thread, at most
`http2_max_concurrent_requests` (32); on the evented backend
[one after the other](docs/http2.md#on-the-evented-backend), without a thread for any. Not
included: WebSocket over HTTP/2, trailers and so gRPC, server push.
Limits, threads and speed: [docs/http2.md](docs/http2.md).

## Run

```sh
zig build test     # full unit + integration suite
zig build run      # demo server on :8080
zig build bench    # micro + loopback load benchmarks (ReleaseFast); warmup + multi-sample
```

```sh
curl localhost:8080/                              # Hello from Zax
curl localhost:8080/users/42                      # user 42
curl -X POST localhost:8080/users -d '{"name":"ada"}'   # zax-demo: created user ada
```

## Error handling

Extractor failures and handler errors map to real HTTP statuses (not a blanket
500). Handlers raise typed statuses with the canonical `zax.Error` set:

```zig
fn getUser(s: zax.State(*const Db), p: zax.Path(struct { id: u64 })) !zax.Response {
    const user = s.value.lookup(p.value.id) orelse return error.NotFound; // -> 404
    return zax.Response.text(user.name);
}
```

A non-numeric `:id` becomes `400`, a malformed `Json` body `422`, `error.Conflict`
`409`, and any unrecognized error `500`. Customize rendering (e.g. JSON bodies)
with one hook:

```zig
fn renderError(e: anyerror, info: zax.ErrorInfo, ctx: *const Api.Context) zax.Response {
    _ = e;
    const body = std.fmt.allocPrint(ctx.arena, "{{\"error\":\"{s}\"}}", .{info.reason}) catch
        return zax.Response.fromStatus(info.status);
    var r = zax.Response.jsonRaw(body);
    r.status = info.status;
    return r;
}

app.onError(&renderError); // applies to extractor, handler, 404, and 405 responses
```

Note: classification keys off the error value, so handlers should use the
canonical `zax.Error` set; an unrecognized error is treated as `500`, and
`on_error` can re-classify by inspecting the raw error. The full standard HTTP
status set is supported as `Status` variants (`.gone`, `.unsupported_media_type`,
`.not_acceptable`, `.precondition_failed`, `.bad_gateway`, `.gateway_timeout`,
and more). For arbitrary or non-standard codes, use `Response.fromCode(u16)`.
The expanded `zax.Error` set covers all common handler-facing statuses; each
variant maps to a canonical status via `classify`.

## Responses

Build responses with the `Response` constructors:

| Constructor | Result |
|---|---|
| `Response.text(s)` | `text/plain` body |
| `Response.html(s)` | `text/html` body |
| `Response.json(arena, value)` | JSON-serialized body (`application/json`) |
| `Response.jsonRaw(s)` | pre-serialized JSON string |
| `Response.stream(Ctx, ctx, fn, ct)` | push-streamed body written by `fn` |
| `Response.sse(Ctx, ctx, fn)` | push-streamed Server-Sent Events |
| `Response.streamPull(Ctx, ctx, nextFn)` | pull-streamed body (backpressure-aware; both backends) |
| `Response.ssePull(Ctx, ctx, nextFn)` | pull-streamed Server-Sent Events (both backends) |
| `Response.redirect(status, loc)` | redirect with a `Location` header |
| `Response.seeOther/temporaryRedirect/permanentRedirect(loc)` | 303 / 307 / 308 redirects |
| `Response.fromStatus(s)` | bare status |
| `r.withHeader(arena, name, value)` | add a response header |
| `r.withCookie(arena, SetCookie)` | append a `set-cookie` header (see [Cookies](#cookies)) |
| `r.expireCookie(arena, name, path)` | clear a cookie (empty value, `Max-Age=0`) |

A streamed response writes its body incrementally to the connection; the `ctx`
must be arena-allocated. Useful for large or generated bodies. On HTTP/1.1
persistent clients the body is framed with **`Transfer-Encoding: chunked`** and
the connection is kept alive; HTTP/1.0, `Connection: close`, or a keep-alive-
disabled server fall back to connection-close framing. Exception: on the evented
backend `stream` and `sse` are buffered whole and close the connection (500
if the output does not fit the write buffer); use `streamPull`/`ssePull` there.

```zig
const Lines = struct { n: usize };
fn writeLines(c: *const Lines, w: *zax.Writer) anyerror!void {
    var i: usize = 0;
    while (i < c.n) : (i += 1) try w.print("line {d}\n", .{i});
}
fn handler(a: zax.Alloc) !zax.Response {
    const c = try a.value.create(Lines);
    c.* = .{ .n = 100 };
    return zax.Response.stream(Lines, c, writeLines, "text/plain");
}
```

For Server-Sent Events, `Response.sse(Ctx, ctx, fn)` sets `text/event-stream` and
hands the handler an `Sse` writer (each `send` is flushed):

```zig
const Feed = struct { n: usize };
fn feed(f: *const Feed, s: *zax.Sse) anyerror!void {
    var i: usize = 0;
    while (i < f.n) : (i += 1) try s.send(.{ .event = "tick", .data = "hi" });
}
fn handler(a: zax.Alloc) !zax.Response {
    const f = try a.value.create(Feed);
    f.* = .{ .n = 10 };
    return zax.Response.sse(Feed, f, feed);
}
```

`stream` and `sse` are **push** streamers — the handler drives a `Writer` and
blocks the worker while producing. For non-blocking, backpressure-aware streaming
that runs on **both backends** (threaded and the evented reactor), use the
**pull** model: `Response.streamPull(Ctx, ctx, nextFn)` and
`Response.ssePull(Ctx, ctx, nextFn)`. `nextFn` is called whenever the connection
can accept more bytes and returns the next chunk, `not_ready` (no data yet), or
`done`:

```zig
const Feed = struct { i: usize, n: usize };
fn next(f: *Feed, buf: []u8) zax.PullResult {
    if (f.i >= f.n) return .done;
    if (!ready()) return .{ .chunk = 0 }; // not ready yet — no busy-spin
    const w = std.fmt.bufPrint(buf, "row {d}\n", .{f.i}) catch return .err;
    f.i += 1;
    return .{ .chunk = w.len };
}
fn handler(a: zax.Alloc) !zax.Response {
    const f = try a.value.create(Feed);
    f.* = .{ .i = 0, .n = 100 };
    return zax.Response.streamPull(Feed, f, next);
}
```

A `chunk = 0` (`not_ready`) producer does **not** busy-spin: the evented backend
parks the connection on its timer wheel and the threaded backend sleeps, both
re-polling every `stream_repoll_ms` (default 5 ms; `0` = legacy busy behavior).
Set `stream_idle_timeout_ms` (default `0` = off) to hard-close a stream that
produces no data for that long (truncated — no chunked terminator). These knobs
live on `Options` (threaded) and `EventedOptions` (evented).

When the size is known up front, set `length` on the pull streamer: the response
gets a `content-length` instead of chunked framing, HEAD reports it, and the
connection can stay open on HTTP/1.0 too. A producer that ends early closes the
connection, which tells the client that the body is incomplete:

```zig
var r = zax.Response.streamPull(Feed, f, next, "application/octet-stream");
r.pull_streamer.?.length = total_bytes;
return r;
```

### Static files

Serve files with the `Files` extractor: `files.file("static/index.html")` for an
explicit path, or `files.dir("static", requested)` to safely serve a
request-derived path under a root (rejects `..`/absolute → 404; symlinks are
followed). The content type is inferred from the extension.

- **Any size:** files over 64 KiB (text: over 1 MiB) are sent from disk, at most
  64 KiB in memory at a time. Smaller ones are read whole, so `compress` can gzip
  them; larger ones are sent as they are. For a file sent from disk
  `response.body` is empty and `response.pull_streamer` is set, which matters to
  middleware that reads bodies.
- **Conditional requests:** GET and HEAD responses have an `etag` (from the
  modification time and size) and `last-modified`. `If-None-Match` and
  `If-Modified-Since` are answered with 304. If `If-Match` or
  `If-Unmodified-Since` fails, `file` returns `error.PreconditionFailed` (412).
- **Ranges:** a GET with a single `Range` gets 206, or 416 when it lies outside
  the file. Several ranges or a malformed value get the whole file. `If-Range` is
  supported, so an interrupted download resumes only if the file is unchanged.
- **Responses you change:** use `files.whole(path)` when you set the status, replace
  the body (a template) or add an `etag` of your own. It always returns the whole
  file, without those headers. With `file`, a conditional request could turn your
  404 page into an empty response:

```zig
fn notFound(files: zax.Files) !zax.Response {
    var r = try files.whole("static/404.html");
    r.status = .not_found;
    return r;
}
```

Replace files by renaming a new one into place. Overwriting a file that is being
downloaded mixes old and new bytes; if it gets shorter, the download is cut off. A
new version must differ in modification time or size, or clients keep the old one:
mind tools that preserve or fix timestamps (`cp -p`, `rsync -t`, some build systems).

## Limits & timeouts

Configurable via `ServerOptions`:

| Option | Default | Effect |
|---|---|---|
| `max_body_size` | `0` (buffer-bound) | Content-Length over the limit → `413` |
| `write_buffer_size` | `8192` | response buffer per connection; at least 512 bytes are used, smaller values are raised to that |
| `read_timeout_ms` | `30000` | full head+body must arrive within this once started → `408`; also how long a response, stream or WebSocket message may be stuck because the client stopped reading → connection closed |
| `idle_timeout_ms` | `60000` | max wait for a request's first byte, on a new or keep-alive connection → connection closed silently |
| `max_in_flight` | `0` (unbounded) | threaded backend: open connections served at once; further ones wait in the accept backlog |

`serve` and `serveTls` use one thread per open connection, idle ones included (with
[HTTP/2](docs/http2.md#limits) two, and one more per running request), and set no
limit of their own. On a server that untrusted clients can reach, set
`max_in_flight` to bound the open connections and their buffers. Idle connections
count towards it, so choose a value well above the number of connections you expect;
with a cap near the core count, a few idle clients hold up everyone else until
`idle_timeout_ms`.

`std.Io.Threaded` keeps its threads for reuse, so their number does not fall again
when connections close. When connections open and close quickly it can reach a few
times `max_in_flight`, because a permit is free slightly before its thread is. An
`Io.Threaded` of your own limits threads strictly if you set both `async_limit` and
`concurrent_limit`, but past both limits, or when the system has no thread left, a
connection is served on the accept loop, which accepts no others meanwhile.
`async_limit` alone does not limit connections.

When accepting fails because the process is out of file descriptors or memory, both
backends log a warning (at most one every 10 s, per worker on the evented backend)
and retry every 100 ms until it works again.

Request bodies are buffered in the read buffer, so they are bounded by
`read_buffer_size`; oversized header blocks return `431`. Set a timeout to `0` to
disable it; with `idle_timeout_ms = 0` a silent connection, new ones included, is
never timed out on either backend (`read_timeout_ms` starts at the first byte),
except that under `serveTls` the TLS handshake is still bounded by `read_timeout_ms`.

## Performance

Zax aims for low per-request overhead, but treat that as a design goal backed by
specific measurements — not a benchmarked claim of being "fast" relative to
anything else. What is actually validated:

- **Zero-copy parsing** — unit tests assert parsed method/path/header/param
  slices alias the read buffer (pointer-range checks in `parser.zig`,
  `radix.zig`).
- **Zero heap allocation on the hot path** — a deterministic test runs
  parse → route → extract → handler → serialize with the request arena backed by
  a counting `FailingAllocator` and asserts **zero** backing allocations for a
  handler that uses no allocating extractor (`server.zig`). `Json` is the only
  extractor that allocates, and a contrast test confirms it does.
- **Reproducible micro + load benchmarks** — `zig build bench` (ReleaseFast)
  runs a discarded warmup pass then N timed samples, reporting
  `median ns/op +/- stddev` for micro-benchmarks and median throughput with
  latency percentiles for the end-to-end loopback run.
  Micro-benchmarks cover: HTTP head parse, radix match (static+param), response
  serialize, middleware chain (3 pass-throughs), wildcard and nested routing,
  and the `Path`/`Query`/`Json` extractors.
  The e2e section runs three named scenarios — static `GET /bench`, param
  `GET /users/:id`, and JSON `POST /echo` — each with throughput and latency
  percentiles.
  Configurable via flags forwarded after `--`:

  | Flag | Default | Meaning |
  |------|---------|---------|
  | `--iters N` | 2 000 000 | micro-benchmark loop size |
  | `--samples N` | 5 | timed passes (median is taken across these) |
  | `--warmup N` | 1 | discarded warmup passes (0 = skip) |
  | `--conns N` | 8 | keep-alive connections for e2e load |
  | `--reqs N` | 5 000 | requests per connection |

  Example: `zig build bench -- --conns 64 --reqs 2000 --samples 5 --warmup 1`

  `iters`, `conns`, `reqs`, and `samples` must be ≥ 1; a bad or zero value
  prints a usage line and exits nonzero.

- **Memory section** — after the throughput/latency output, a `-- memory
  (loopback, N conns x M reqs) --` section reports two figures:
  - `bytes/req` — cumulative bytes the server's allocator requested per
    request, reported per scenario (static GET / param GET / JSON POST).
    Includes amortized per-connection buffers; measured by wrapping the app
    allocator in a counting allocator; the loopback client is not counted.
    **Interpretability caveat:** at small request counts the per-connection
    buffer amortization dominates, so the three scenarios read nearly
    identical — cross-scenario differences only become meaningful at higher
    request counts.
  - `peak RSS` — process lifetime high-water mark (whole process, across all
    bench sections) in MB, via `getrusage`.

  These numbers are self-relative — not comparative against other frameworks
  or servers.

- **Regression check** — capture a baseline with `zig build bench -- --json > src/bench/baseline.json`
  (then recommit), then gate future runs with `zig build bench -- --check` (optionally
  `--tolerance 0.2` to widen the default 15% band). The check gates the stable metrics only —
  micro `ns/op` and per-scenario `bytes/req` — and exits nonzero on any regression. Throughput
  and latency are emitted in `--json` but not gated (loopback noise makes them environment-sensitive).
  The baseline encodes the numbers from the machine that generated it; use a stable CI runner or
  a local before/after on the same machine for meaningful results. Because the numbers are
  self-relative, a generous default tolerance (15%) is intentional.

**Read the benchmark caveats.** The e2e numbers are **loopback, in-process,
single-machine, and not comparative** — the client shares the process and Io
with the server, so throughput is inflated and sub-microsecond latency is below
the monotonic clock's resolution (p50 may print `0.0 us`). The micro ns/op
figures (amortized over millions of iterations) are the trustworthy ones. No
comparison against `std.http.Server`, http.zig, or non-Zig servers exists yet.

## WebSocket

WebSocket runs on **both** server backends — threaded (`app.serve`) and evented
(`app.serveEvented`). Declare an endpoint with the `WebSocket` extractor and supply
a handler: `on_message` is required; `on_open` and `on_close` are optional.

```zig
fn echo(conn: *zax.WsConn, frame: zax.WsFrame) void {
    conn.send(frame.opcode, frame.payload) catch {};
}

fn handler(ws: zax.WebSocket) zax.Response {
    return ws.onUpgrade(.{ .on_message = echo }); // zax.WsHandler{}: on_message required, on_open/on_close optional
}
// app.get("/echo", handler);  -> identical under app.serve and app.serveEvented
```

The server performs the RFC 6455 handshake, then calls your `on_message` once per
**whole message** — continuation frames are reassembled for you, so `msg.payload` is
the complete message (`msg.opcode` is `.text` or `.binary`). The framework handles
control frames itself: it replies to pings with pongs and performs the close
handshake; those never reach `on_message`. Reassembled messages are bounded by
`ws_max_message_size` (default 1 MiB); a larger message is rejected with a `1009`
close. `conn.send(opcode, payload)` writes a message back; `conn.state(T)` reaches
app state; `conn.close()` sends a Close frame (code 1000) and ends the connection
without waiting for the client's reply; frames received but not yet handled are
dropped. To close with another code, first
`conn.send(.close, "\x0f\xa0")` (the code as two big-endian bytes, here 4000, then an
optional reason); nothing can be sent after a Close frame. WebSocket is feature-complete for the
core protocol; cross-connection broadcast is a future addition.

## Status & limitations

A focused HTTP/1.1 framework. **Shipped:** routing, comptime extractors,
keep-alive, middleware, graceful drain, HTTPS via native TLS 1.3 (`serveTls`,
`serveEventedTls`) or reverse-proxy termination (forwarded-header trust), request size limits, read/idle timeouts, and full
standard HTTP status support (the `Status` enum covers all IANA-registered codes;
`Response.fromCode(u16)` handles non-standard codes; the `zax.Error` set covers
all common handler-facing statuses).

CI runs `zig build test` on Linux (epoll) and macOS (kqueue) plus a bench compile-check on every push and PR.

**Fuzzing.** `zig build test --fuzz` fuzzes the request-head parser (`parseHead`) and the inbound chunked-body decoder (`decodeInPlace`) with Zig's native fuzzer (no external deps). The same fuzz tests run as a seed-corpus smoke under plain `zig build test`, so CI exercises the harness on every push.

Streaming is full-featured: push (`stream`/`sse`) and pull
(`streamPull`/`ssePull`) bodies, `Transfer-Encoding: chunked` with keep-alive,
inbound chunked request-body decoding, and a not-ready backoff + idle cap — on
both the threaded and evented backends, except that the evented backend buffers
push streams and closes the connection after them.

The evented reactor (`App.serveEvented`, epoll/kqueue) is
shipped and opt-in; the default backend remains `Io.Threaded`. (Zax's reactor is
its own epoll/kqueue loop.)

**Strict HTTP/1.1 parsing.** Request lines, headers, Host, Content-Length,
Transfer-Encoding and chunked bodies are parsed strictly on both backends; any
ambiguity is rejected (400/414/431/501/505) and the connection closed. The full
rule list is in [docs/http-parsing.md](docs/http-parsing.md). Absolute-form
targets (`GET http://host/path`) are routed by the URL's path, and its authority
replaces the `Host` value.

**HTTP/1.1 response semantics.** HEAD (answered by GET routes), 204/304 and
HTTP/1.0 streams are framed per RFC 9110/9112, `OPTIONS` is answered
automatically (204 + `allow`), every response carries a
`date`, `Expect: 100-continue` is honoured (other expectations get 417),
closes linger so a client's unread upload cannot reset the response, and the
evented backend answers requests sent just before a client's FIN. See
[docs/http-semantics.md](docs/http-semantics.md).

A `SIGINT`/`SIGTERM` handler is not auto-installed (`Io.Threaded` uses signals
for cancellation) — wire one to call `app.requestShutdown(io)`, as
[`examples/cloud-run`](examples/cloud-run) does ([docs/cloud-run.md](docs/cloud-run.md)).
