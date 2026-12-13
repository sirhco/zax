# HTTP/1.1 request parsing rules

zax parses HTTP/1.1 strictly. Two HTTP implementations that frame the same
bytes differently can be made to disagree about where a request ends (request
smuggling, desync), so zax rejects anything ambiguous instead of guessing.
There is no setting that loosens these rules.

Both backends (`App.serve` / `App.serveTls` and `App.serveEvented`) share
the same parser (`src/http/parser.zig`), grammar predicates
(`src/http/syntax.zig`), framing decision (`request.framingFrom`) and status
mapping (`parser.statusFor`), so they answer every rule below with the same
status.

**Every error below is terminal:** the response carries `connection: close`
and the connection is closed after it. Nothing after the rejected head is
ever parsed as another request.

## Rules

| Rule | What is checked | Result |
|---|---|---|
| R1 Request line | Exactly `method SP target SP version`; an empty part or an extra space | 400 |
| | Method is not a token (`tchar` characters) | 400 |
| | Method is a valid token but not one of GET, HEAD, POST, PUT, DELETE, CONNECT, OPTIONS, TRACE, PATCH (methods are case-sensitive, so `get` is unknown) | 501 |
| | Check order: syntax errors (400) first, then an unsupported version (505), then an unknown method (501). `PURGE \x01 HTTP/2.0` is 400; `PURGE / HTTP/2.0` is 505 | |
| R2 Version | `HTTP/1.0` and `HTTP/1.1` accepted; `HTTP/1.2`-`HTTP/1.9` served as HTTP/1.1 | accepted |
| | Any other well-formed `HTTP/DIGIT.DIGIT` (e.g. `HTTP/2.0`) | 505 |
| | Malformed version (`http/1.1`, `HTTP/1.10`, `HTTP/1`) | 400 |
| R3 Target | A byte in 0x00-0x20 or 0x7F (0x80-0xFF, i.e. raw UTF-8, is allowed) | 400 |
| | CONNECT: authority-form `host:port` only (port of 1-5 digits required) | 400 otherwise |
| | OPTIONS: origin-form (`/...`), absolute-form or `*` | 400 otherwise |
| | Every other method: origin-form or absolute-form | 400 otherwise |
| | Absolute-form: the scheme is `http` or `https` (any case, on plaintext and TLS connections alike) and the authority is non-empty and a valid Host value, so no userinfo (`ftp://h/`, `http:///x`, `http://u@h/`, `http://h#f`) | 400 otherwise |
| | Absolute-form is split once, here: `path` and `query` come from the URL and the request is routed by that path; `target` keeps the raw text. An empty path is `/`; for `OPTIONS http://h` (no path, no `?`) it is `*` | accepted |
| R4 URI too long | The read buffer (`read_buffer_size`) fills before the request line ends | 414 |
| | The buffer fills later, in the header section (or more than 64 header fields) | 431 |
| R5 Leading empty lines | CRLFs before the request line are skipped; they count as the request's first byte for `read_timeout_ms` | accepted |
| R6 Header names | A name must be one or more `tchar` immediately followed by `:`. Whitespace before the colon (`Content-Length : 5`), an empty name, separators in the name | 400 |
| R7 Header values | After trimming SP/HTAB, a value may contain only HTAB, SP, 0x21-0x7E and 0x80-0xFF (no NUL, CR, LF, other control bytes or DEL) | 400 |
| | obs-fold: a line starting with SP or HTAB | 400 |
| R8 Line endings | A LF without a preceding CR, or a CR without a following LF, anywhere in the head. Rejected as soon as the bytes arrive, not at the read timeout. Bytes after the head are never scanned | 400 |
| R9 Host | HTTP/1.1: exactly one `Host` field (none or two or more is an error) | 400 |
| | HTTP/1.0: Host optional, two or more is an error | 400 |
| | Value must be empty or `uri-host [ ":" port ]` with a port of 0-5 digits; uri-host is a reg-name/IPv4 (unreserved, sub-delims, `%HH`) or `[ ... ]` (IPv6/IPvFuture). `Host: a b` is invalid | 400 |
| | Absolute-form target: after the checks above, the value of the `Host` entry in `Request.headers` is replaced by the URL's authority, byte for byte (RFC 9112 §3.2.2) | accepted |
| | The same on HTTP/1.0 without `Host`: a `Host` entry is appended; with 64 header fields already there is no room | 431 |
| R10 Content-Length | Must be 1*DIGIT and fit in `usize`: `+5`, `1_0`, `-1`, empty, `5, 5` and overflow are errors | 400 |
| | Two or more Content-Length fields | 400 |
| | A valid length over the body limit (`max_body_size` or the read buffer) | 413 |
| R11 Transfer-Encoding | Parsed as a comma list, case-insensitive; empty elements (`chunked,`) are ignored; no codings at all | 400 |
| | TE in an HTTP/1.0 request | 400 |
| | TE together with Content-Length, or two or more TE fields | 400 |
| | The last coding is not `chunked`, or `chunked` appears twice (`gzip`, `chunked, gzip`) | 400 |
| | A coding whose name (before any `;`) is not a token (`g@zip, chunked`); checked before the 501 rule | 400 |
| | Another coding before the final `chunked` (`gzip, chunked`): zax decodes only chunked | 501 |
| R12 One framing decision | The parser decides the body framing once (`Parsed.framing`: none, length or chunked); both backends read the body only from it. No CL and no TE means an empty body for every method | - |
| R13 Chunked body | chunk-size is 1*HEXDIG (`+5`, `0_5`, `0x5` and a leading space are errors); after it only a valid chunk extension list (`;name[=token or "quoted"]`, with optional whitespace around `;` and `=` but none at the end of the line); every line ends in CRLF; trailer lines follow R6/R7; overflow; missing CRLF after the data | 400 |
| | Decoded size over the body limit | 413 |
| R14 Status mapping | `parser.statusFor` is the only mapping from parse errors to statuses (400, 414, 431, 501, 505) | - |
| R15 Response headers | Before a response is written, every extra header name must be a token and every header value, `content_type` and `location` must satisfy R7. Otherwise the response is replaced by 500 with an empty body (its streaming producer is never run), observers record 500, and the connection closes. This stops CR/LF from user input (e.g. a redirect target) from splitting the response | 500 |
| R16 Read deadline | `read_timeout_ms` is one absolute deadline for a request's head and body, measured from its first byte; later bytes do not extend it, so a slow trickle cannot hold a connection. Waiting for the first byte uses `idle_timeout_ms` (expiry closes silently). `read_timeout_ms = 0` disables it | 408 |

## Notes

- Protect routes with route or group middleware, which runs on the matched route (see
  [Protecting routes](../README.md#protecting-routes)). Do not rely on comparing
  `Request.target` or `Request.path` in global middleware: `target` may be a full URL
  (`http://host/admin`), and `path` is as received, while `/admin/` also matches the
  route `/admin`.
- The router matches `Request.path` segment by segment. One trailing slash is ignored;
  any other empty segment (`//admin`, `/admin//`, `/a//b`) matches no static or
  `:param` route. A catch-all keeps the slashes inside its tail, doubled ones and a
  trailing one too (`/assets/a/` captures `a/`), but its tail never starts with one.
  So a path that starts with `//` matches no route at all, not even a catch-all (see
  [Wildcard routes](../README.md#wildcard-routes)).
- `Connection`, `Upgrade`, `Accept-Encoding` and `If-None-Match` are lists that may be
  repeated over several lines (RFC 9110 §5.3); zax reads all of them. For
  `Connection`, `close` on any line wins, then `keep-alive` on any line, then the
  version's default. `Request.header` and `Headers.get` return the first line only;
  use `Request.headerValues`, `headerHasToken` or `headerCombined`, or
  `Headers.getCombined`, for list headers.
- A WebSocket handshake with more than one `Sec-WebSocket-Key` or
  `Sec-WebSocket-Version` line is refused with 426.
- Response side: `Options.write_buffer_size` is raised to 512 bytes when it is
  smaller, on both backends, so that the smallest responses always fit.
- Unknown methods are refused with 501; zax has no extension-method routing.
- The evented backend has always applied `read_timeout_ms` as one deadline
  per request; R16 brings the threaded backend (plain and TLS) in line.
- The rules follow RFC 9110 and RFC 9112 and, where those allow a choice,
  nginx's strict defaults.
