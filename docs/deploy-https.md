# HTTPS in production

Zax offers two ways to serve HTTPS:

- **Reverse proxy (recommended for production).** Terminate TLS at
  nginx/Caddy/Cloudflare and serve plaintext HTTP/1.1 on localhost. This is the
  standard, audited pattern, gives you automatic certificates, HTTP/2 to
  clients, and works with both backends.
- **Native TLS (`App.serveTls`, `App.serveEventedTls`).** Zax terminates
  TLS 1.3 itself on either backend, using the pure-Zig [ianic/tls.zig](https://github.com/ianic/tls.zig)
  package pinned in `build.zig.zon` (Zig 0.17's std has a TLS client but no
  TLS server). Good for internal services, development, and single-binary
  deployments.

## Native TLS: `serveTls`

```zig
var app = try zax.App(*const Db).init(init.gpa, &db, .{});
defer app.deinit(); // frees the loaded certificate/key
// ...routes...
try app.serveTls(init.io, .{ .ip4 = .unspecified(8443) }, .{
    .cert = .{ .path = "/etc/zax/fullchain.pem" }, // PEM chain, leaf first
    .key = .{ .path = "/etc/zax/privkey.pem" },    // PEM PKCS#8 or SEC1 "EC PRIVATE KEY"
});
```

Each of `cert`/`key` is a `zax.TlsSource`: `.{ .path = "..." }` (resolved
against the process cwd) or `.{ .pem = bytes }` (e.g. `@embedFile`, or a secret
read from your secret store). Both kinds go through the same parser.

**Startup checks.** `serveTls` loads the pair *before* binding. It returns an
error (and the port stays free) if a file can't be read, the PEM can't be
parsed, the certificate PEM contains no usable certificate
(`error.NoCertificate` — note std silently drops **expired** certificates, so
an expired leaf fails here), the private key does not belong to the leaf
certificate (`error.KeyCertMismatch`), or the key type can't sign
(`error.UnsupportedKey`, e.g. P-521). Supported keys: EC P-256, EC P-384,
RSA (2048–4096 bits recommended; nothing rejects smaller keys, and keys up to
4 KiB once decoded are supported), Ed25519.

**Behavior.** Everything the threaded backend does works over TLS: keep-alive,
request/response bodies of any size, streaming (`stream`/`streamPull`/SSE),
WebSocket (`wss://`), timeouts and 408/400/413/431. The server offers ALPN
`http/1.1`, and `h2` with the option `http2` ([http2.md](http2.md)). Handlers see `ctx.secure == true`, and `zax.Forwarded` reports
`scheme = "https"` (with `trust_forwarded`, an `X-Forwarded-Proto` header still
wins; a missing one falls back to `https`). Connections end with a
close_notify.

**Handshake deadline.** The whole TLS handshake must finish within
`read_timeout_ms` (or `idle_timeout_ms` if that is 0; unbounded only if both
are 0), measured once from accept — a client trickling bytes cannot extend it.
A failed or timed-out handshake closes the connection silently: no HTTP bytes,
no access-log/observer record. Plaintext HTTP sent to a TLS port gets no
response and is closed by that deadline.

**Limits.** TLS 1.3 only; one certificate (no SNI / multiple certificates); no client certificates
(mTLS); no hot certificate reload (restart to rotate); no session resumption or
0-RTT. Each TLS connection allocates about 33 KiB of extra buffers
(`max_in_flight` bounds the total). Key-file permissions are not checked.
Private keys larger than 4096 bytes once decoded (e.g. RSA-8192) are not
supported (a tls.zig limit).

**Binding first.** `bindTls(io, addr, tls)` loads the pair and opens the port with
the same errors as `serveTls`; `acceptLoop(io)` then serves. Use it to drop
privileges or report readiness in between.

**Building.** `zig build` needs the tls.zig package in Zig's cache: on a
networked machine this is automatic; for offline builds run
`zig build --fetch=all` once while online (plain `--fetch` skips it, because the
package is optional).

### On the evented backend

```zig
try app.serveEventedTls(init.io, .{ .ip4 = .unspecified(8443) }, .{
    .cert = .{ .path = "/etc/zax/fullchain.pem" },
    .key = .{ .path = "/etc/zax/privkey.pem" },
}, .{}); // EventedOptions, as for serveEvented
```

Everything above applies, with these differences:

- **Prefer an EC (P-256) key.** A worker computes the signature of a handshake itself,
  and none of its other connections are served meanwhile: about 0.1 ms with EC P-256,
  over 2 ms with RSA-2048 and more with larger RSA keys (measured on an Apple M-series
  core). With RSA-2048, one worker manages some 400 new connections per second.
- **Memory.** A connection borrows its 16 KiB buffers only while a record or a response
  is under way, so an idle one costs little more than without TLS.
- **What is not TLS,** such as plaintext HTTP sent to the port, is closed at once. A
  client without TLS 1.3 gets a `protocol_version` alert.
- **close_notify** is sent as far as the socket takes it at once. The worker does not
  wait for a client that does not read.
- **HTTP/2** works there too with the option `http2`; handlers then run one at a time per
  worker ([details](http2.md#on-the-evented-backend)).
- There is no counterpart of `bindTls`.

### Leaving TLS out

An app that never calls `serveTls`, `bindTls` or `serveEventedTls` can build zax
without TLS. The tls.zig package is then neither fetched nor compiled, and calling one
of these functions is a compile error:

```zig
// build.zig
const zax = b.dependency("zax", .{ .target = target, .optimize = optimize, .tls = false });
```

### Redirect HTTP → HTTPS

Run a second, plain app on port 80 whose only job is a 301 to the HTTPS origin
(a middleware short-circuits every request; the fallback makes it run for
unmatched paths too). The redirect uses a fixed canonical host, never the
client's `Host` header, with the request's path and query:

```zig
const Redirect = zax.App(void);
/// Your HTTPS origin's host (add ":8443" if HTTPS is on a non-default port).
const canonical_host = "example.com";

fn toHttps(ctx: *const Redirect.Context, _: *Redirect.Next) anyerror!zax.Response {
    // Not `target`: for an absolute-form request that is the whole "http://..." URL.
    // A path that does not start with '/' ("*", or CONNECT's host:port) becomes "/".
    const path = if (std.mem.startsWith(u8, ctx.req.path, "/")) ctx.req.path else "/";
    const sep = if (ctx.req.query.len > 0) "?" else "";
    const loc = try std.fmt.allocPrint(ctx.arena, "https://" ++ canonical_host ++ "{s}{s}{s}", .{ path, sep, ctx.req.query });
    return zax.Response.fromStatus(.moved_permanently).withHeader(ctx.arena, "location", loc);
}
fn unreachableHandler() zax.Response {
    return zax.Response.fromStatus(.not_found);
}

// in main, next to app.serveTls(io, :443, ...):
var redirect = try Redirect.init(init.gpa, {}, .{});
defer redirect.deinit();
try redirect.use(&toHttps);
try redirect.fallback(unreachableHandler);
var redirect_fut = io.async(Redirect.serve, .{ &redirect, io, .{ .ip4 = .unspecified(80) } });
defer redirect_fut.cancel(io) catch {};
```

## Reverse proxy (recommended)

```
client ──HTTPS──▶  nginx / Caddy / Cloudflare  ──HTTP──▶  Zax (127.0.0.1:8080)
                   (terminates TLS,
                    sets X-Forwarded-*)
```

### 1. Bind Zax to localhost only

The proxy is the only thing that should reach Zax. Bind to `127.0.0.1` and enable
forwarded-header trust **only because** a proxy you control sits in front:

```zig
var app = try zax.App(*const Db).init(init.gpa, &db, .{ .trust_forwarded = true });
// ...
try app.serve(init.io, .{ .ip4 = .loopback(8080) });
```

> ⚠️ Set `trust_forwarded = true` only when Zax is actually behind a proxy you
> control. If Zax is directly reachable, a client can spoof `X-Forwarded-Proto:
> https` and the `Forwarded` extractor would believe it.

Read the proxied connection info in a handler:

```zig
fn whoami(f: zax.Forwarded) zax.Response {
    // f.scheme ("https"/"http"), f.host, f.client_ip (real client, not the proxy)
    return if (f.isHttps()) zax.Response.text("secure\n") else zax.Response.fromStatus(.forbidden);
}
```

### 2a. Caddy (automatic TLS)

Caddy obtains and renews Let's Encrypt certs automatically.

```caddy
api.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

Caddy sets `X-Forwarded-Proto`, `X-Forwarded-Host`, and `X-Forwarded-For` by
default — nothing else to configure.

### 2b. nginx

```nginx
server {
    listen 443 ssl;
    server_name api.example.com;

    ssl_certificate     /etc/letsencrypt/live/api.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/api.example.com/privkey.pem;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Host              $host;
        proxy_set_header Connection        "";          # enable keep-alive upstream
        proxy_set_header X-Forwarded-Proto $scheme;     # http/https
        proxy_set_header X-Forwarded-Host  $host;
        proxy_set_header X-Forwarded-For   $proxy_add_x_forwarded_for;
    }
}

# Redirect plain HTTP to HTTPS.
server {
    listen 80;
    server_name api.example.com;
    return 301 https://$host$request_uri;
}
```

`proxy_http_version 1.1` + `Connection ""` lets nginx reuse Zax's keep-alive
connections upstream.

### Notes

- Zax's `X-Forwarded-For` parsing takes the **first hop** as the originating
  client. Ensure your proxy appends (not overwrites) so spoofed values from
  beyond the proxy don't surface; nginx's `$proxy_add_x_forwarded_for` does this.
- Behind the proxy you still terminate caching/compression in Zax: add
  `zax.etag(Ctx, .{})` then `zax.compress(Ctx, .{})` (etag before compress) so
  conditional requests return `304` and responses are gzipped at the origin.
  Rate limiting (`zax.rateLimit`) keys on the proxied client IP — it relies on
  `trust_forwarded = true` and the `X-Forwarded-For` first hop above.
- Native TLS (`serveTls`, above) and a proxy are independent: behind a proxy
  use plain `serve` and `trust_forwarded`.
