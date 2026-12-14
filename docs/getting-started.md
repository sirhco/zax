# Getting started with Zax

This walks through creating a new Zax service from scratch, validating it, and
running it. A complete, working version of everything here lives in
[`examples/hello-service/`](../examples/hello-service) — build and run that if you
just want something to poke at:

```sh
cd examples/hello-service
zig build test     # unit-tests the handlers
zig build run      # serves on http://127.0.0.1:8081
```

## 1. Create a project

```sh
mkdir my-service && cd my-service
zig init
```

## 2. Add Zax as a dependency

Fetch Zax into your `build.zig.zon` (this writes a `.url` + `.hash` entry):

```sh
zig fetch --save git+https://github.com/<you>/zax
```

Or, for a local checkout (what the example does), edit `build.zig.zon` by hand:

```zig
.dependencies = .{
    .zax = .{ .path = "../path/to/zax" },
},
```

## 3. Wire the module in `build.zig`

```zig
const zax = b.dependency("zax", .{
    .target = target,
    .optimize = optimize,
}).module("zax");

const exe = b.addExecutable(.{
    .name = "my-service",
    .root_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{ .{ .name = "zax", .module = zax } },
    }),
});
```

## 4. Write the service

Zax uses Zig's "Juicy Main" — the runtime hands you an allocator and an Io.

```zig
const std = @import("std");
const zax = @import("zax");

const Store = struct { greeting: []const u8 };
const Api = zax.App(*const Store);

fn health() zax.Response {
    return zax.Response.text("ok\n");
}

// Handlers are plain functions whose parameters are extractors.
fn greet(
    s: zax.State(*const Store),
    p: zax.Path(struct { name: []const u8 }),
    a: zax.Alloc, // request arena, for building the response body
) !zax.Response {
    const body = try std.fmt.allocPrint(a.value, "Hi {s}, {s}\n", .{ p.value.name, s.value.greeting });
    return zax.Response.text(body);
}

pub fn main(init: std.process.Init) !void {
    var store = Store{ .greeting = "welcome" };
    var app = try Api.init(init.gpa, &store, .{});
    defer app.deinit();

    try app.get("/health", health);
    try app.get("/greet/:name", greet);

    try app.serve(init.io, .{ .ip4 = .loopback(8080) });
}
```

### Extractors

Each handler parameter is filled from the request. A **body** extractor (`Json`)
must be the **last** parameter (enforced at compile time).

| Extractor | Binds |
|---|---|
| `Path(T)` | path params (`/users/:id`) → struct fields or a scalar |
| `Query(T)` | query string → struct fields (`?T` = optional) |
| `Json(T)` | JSON body (arena-parsed) — must be last |
| `State(T)` | read-only app state |
| `Alloc` | the per-request arena allocator |
| `Forwarded` | proxied scheme/host/client-ip (see HTTPS) |
| `Form(T)` | urlencoded body → struct (must be last) |
| `Cookies` | request cookies via `.get(name)` |
| `Bytes` | raw request body |
| `Multipart` | parse `multipart/form-data` bodies (file uploads) into a zero-copy parts list — must be last |
| `Headers` | access all request headers — `.get(name)` (first match, case-insensitive), `.has(name)`, `.getAll(arena, name)` (all matches), `.getCombined(arena, name)` (all matches joined with `", "`) |
| `Files` | serve files: `files.file(path)` / `files.dir(root, requested)` (traversal-safe), with `ETag`, conditions and ranges |
| `RequestId` | the request's correlation id (validated `X-Request-Id` or generated) — opt-in via `Options.request_id` |
| `WebSocket` | upgrade to WebSocket via `.onUpgrade(handler)` |

Handlers return anything `IntoResponse`: a `Response`, a `Status`, a byte-string,
or a type with `pub fn intoResponse(self) Response`. A returned error → `500`.

### Middleware

```zig
fn poweredBy(ctx: *const Api.Context, next: *Api.Next) anyerror!zax.Response {
    const r = try next.run();                       // continue the chain
    return r.withHeader(ctx.arena, "x-powered-by", "zax");
}

try app.use(&poweredBy);
```

Return a response *without* calling `next` to short-circuit (e.g. auth → 401).

### Per-route middleware

`app.getWith(pattern, .{ &mwA, &mwB }, handler)` (also `postWith`/`putWith`/
`deleteWith`/`routeWith`) runs middleware for that route only — after the global
chain, before the handler, in tuple order.

### Route groups

`app.group(prefix, .{ &mw })` groups routes under a shared prefix and middleware;
groups nest. `const api = app.group("/api", .{&auth}); try api.get("/users", h);`
registers `GET /api/users`, running global → group → handler.

### Built-in middleware

zax ships four comptime-configured middleware (each `zax.x(Ctx, config)`, registered with `app.use`):

| Middleware | Purpose |
|---|---|
| `zax.cors` | `Access-Control-*` headers + auto-preflight (other `OPTIONS` requests to a path that only has routes for other methods get 204 + `allow` from the server) |
| `zax.compress` | gzip eligible buffered responses |
| `zax.rateLimit` | token-bucket throttle → `429` + `X-RateLimit-*` |
| `zax.etag` | `ETag` on buffered `200` GET/HEAD + `If-None-Match` → `304` |

See the [Middleware section of the README](../README.md#middleware) for config fields and behavior. Register `etag` before `compress` so the ETag covers the compressed bytes.

### Errors

Return a canonical error to produce a status, or let an extractor failure map
itself:

```zig
fn getUser(s: zax.State(*const Store), p: zax.Path(struct { id: u64 })) !zax.Response {
    if (p.value.id == 0) return error.NotFound; // -> 404
    return zax.Response.text("found\n");
}
```

A bad `:id` (non-numeric) is a `400`, a malformed `Json` body a `422`. Customize
error bodies with `app.onError(&renderFn)`.

### Fallback

`app.fallback(handler)` handles unmatched requests (custom 404 or SPA index); it
runs through the global middleware chain.

### Observability

`app.observe(obs)` fires after every request (matched/404/405/error/streamed)
with an `zax.AccessRecord{ method, path, status, duration_ns, bytes }`. Register
multiple observers; they run in order.

The built-in `zax.AccessLogger` writes one line per request (thread-safe). Use
`.format = .text` (default) or `.format = .json`; call `logger.observer()` to
get the `Observer`:

```zig
var stderr_writer = init.io.stderr();
var logger = zax.AccessLogger{ .writer = &stderr_writer };
try app.observe(logger.observer());
// -> GET /health 200 0.121ms 3b
```

`bytes` is 0 for streams of unknown length and for responses without a body (HEAD, 1xx/204/304).

Enable per-request correlation IDs with `.{ .request_id = true }` in `init`. Each
request then gets a validated incoming `x-request-id` header or a generated
16-hex-digit ID; it is echoed on the response and included in access-log records.
Read it in a handler via the `zax.RequestId` extractor (`rid.value`) or
`ctx.request_id`.

`zax.Metrics` is a second built-in observer — wire it with
`try app.observe(metrics.observer())`. It tracks total requests,
per-status-class counters (1xx–5xx), total response bytes, and a
request-latency histogram. Expose the data with
`metrics.writePrometheus(&writer)` (Prometheus text format) or read a
plain-value copy via `metrics.snapshot()`. Serve the endpoint yourself:

```zig
var METRICS = zax.Metrics{};
fn metricsHandler(a: zax.Alloc) !zax.Response {
    var w = std.Io.Writer.Allocating.init(a.value);
    try METRICS.writePrometheus(&w.writer);
    return .{ .status = .ok, .content_type = "text/plain; version=0.0.4", .body = w.written() };
}
// in main:
try app.observe(METRICS.observer());
try app.get("/metrics", metricsHandler);
```

### Wildcard / catch-all routes

`*name` captures the rest of the path (with slashes) into one param — useful for
serving a static directory: `app.get("/assets/*path", handler)` with
`Path(struct { path: []const u8 })`. Catch-all must be last and does not match
the bare prefix.

One trailing slash is ignored when matching (`/users/` runs `/users`), but a
catch-all keeps it in its tail (`/assets/a/` captures `a/`). Other empty segments
match no static or `:param` route: `/users//` gets the fallback or a 404, unless a
catch-all matches. A path that starts with `//` matches no route at all, not even a
catch-all. A catch-all keeps doubled slashes inside its tail, so check the tail
before you forward it (see [Wildcard routes](../README.md#wildcard-routes)).

### Responses

`Response.text` / `.html` / `.json(arena, value)` / `.redirect(.found, "/path")` /
`.fromStatus(.created)` cover the common cases; `r.withHeader(arena, n, v)` adds
headers. Set response cookies with `r.withCookie(arena, zax.SetCookie{ ... })` or
clear them with `r.expireCookie(arena, name, path)` — see the
[Cookies section](../README.md#cookies) in the README for the full attribute list.
For large or generated bodies, `Response.stream(Ctx, ctx, fn, "text/plain")`
writes the body incrementally (no Content-Length; chunked + keep-alive for persistent HTTP/1.1
clients, else connection-close). The evented backend buffers it instead and closes the
connection; use `Response.streamPull` there. `Response.sse(Ctx, ctx, fn)`
streams Server-Sent Events: `fn` gets an `Sse` writer and calls
`s.send(.{ .event = "...", .data = "..." })` per event.

Serve files with the `Files` extractor: `files.file("static/app.css")` or the
traversal-safe `files.dir("static", requested)`. Large files are sent from disk, and
conditional requests (304) and ranges (206) work without middleware; see
[Static files](../README.md#static-files).

### Limits & timeouts

Harden the server via options: `max_body_size` (413 over-limit), `read_timeout_ms`
(408 on slow requests), `idle_timeout_ms` (close connections, new or keep-alive, that send no
request; `0` = never, though under `serveTls` the TLS handshake is still bounded by
`read_timeout_ms`):

```zig
var app = try Api.init(init.gpa, &store, .{
    .max_body_size = 1 << 20,
    .read_timeout_ms = 15_000,
    .idle_timeout_ms = 30_000,
});
```

## 5. Validate

**Unit-test handlers without a server.** Each extractor is a struct with a public
`value` field, so construct them directly and call the handler:

```zig
test "greet handler" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const store = Store{ .greeting = "hi" };
    const r = try greet(
        .{ .value = &store },              // State(*const Store)
        .{ .value = .{ .name = "ada" } },  // Path(struct{ name })
        .{ .value = arena.allocator() },   // Alloc
    );
    try std.testing.expectEqualStrings("Hi ada, hi\n", r.body);
}
```

```sh
zig build test
```

**Run it and hit the routes:**

```sh
zig build run
# in another shell:
curl localhost:8080/health
curl localhost:8080/greet/ada
```

## 6. Production HTTPS

Two options. The recommended production setup is a reverse proxy that
terminates TLS in front of plaintext `app.serve` on localhost; enable
`.trust_forwarded = true` and read `zax.Forwarded`. Or let Zax terminate TLS 1.3
itself with
`app.serveTls(io, addr, .{ .cert = .{ .path = "cert.pem" }, .key = .{ .path = "key.pem" } })`
(or `.pem = bytes` for either), or `serveEventedTls` on the evented backend. See [`deploy-https.md`](deploy-https.md) for
both, the limits of `serveTls`, and an HTTP→HTTPS redirect recipe.

## Next

- API reference and design notes: [`../README.md`](../README.md)
- Historical Zig 0.16.0 API notes (zax now targets 0.17): [`zig016-api-notes.md`](zig016-api-notes.md)
- Performance: `zig build bench` runs warmup + multi-sample benchmarks (median ns/op ± stddev) plus a
  memory section reporting `bytes/req` (allocator pressure per request, incl. amortized per-connection
  buffers) and process `peak RSS` in MB. Micros cover parse, routing (static/param/wildcard/nested),
  middleware chain, and Path/Query/Json extractors; e2e runs three named scenarios (static GET, param GET,
  JSON POST) with per-scenario throughput.
  Flags via `--`: `--samples`, `--warmup`, `--iters`, `--conns`, `--reqs`. Read the caveats in `README.md`.
  To capture a regression baseline: `zig build bench -- --json > src/bench/baseline.json` (then recommit);
  to gate future runs: `zig build bench -- --check` (exits nonzero on regression; default tolerance 15%).

## WebSocket echo (threaded or evented)

```zig
fn echo(conn: *zax.WsConn, frame: zax.WsFrame) void {
    conn.send(frame.opcode, frame.payload) catch {};
}

fn handler(ws: zax.WebSocket) zax.Response {
    return ws.onUpgrade(.{ .on_message = echo });
}

// try app.get("/echo", handler);  -> works under app.serve and app.serveEvented
```

`on_message` receives complete messages — fragmentation is reassembled for you, and
pings/pongs and the close handshake are handled automatically.

The server handshakes, then calls `echo` once per client frame. A close frame or
disconnect ends the connection.
