//! Response model + the `IntoResponse` contract. A `Response` borrows its body
//! slice (caller/request-scoped memory); it owns nothing. Serialization targets
//! any `std.Io.Writer`, so the same code path serves a socket writer in the
//! server and a fixed buffer in tests.

const std = @import("std");
const Writer = std.Io.Writer;
const Header = @import("request.zig").Header;
const Method = @import("request.zig").Method;
const syntax = @import("syntax.zig");
const SetCookie = @import("set_cookie.zig").SetCookie;
const sse_mod = @import("sse.zig");
const ws = @import("../ws.zig");

pub const Status = enum(u16) {
    @"continue" = 100,
    switching_protocols = 101,
    ok = 200,
    created = 201,
    accepted = 202,
    non_authoritative_information = 203,
    no_content = 204,
    reset_content = 205,
    partial_content = 206,
    multiple_choices = 300,
    moved_permanently = 301,
    found = 302,
    see_other = 303,
    not_modified = 304,
    use_proxy = 305,
    temporary_redirect = 307,
    permanent_redirect = 308,
    bad_request = 400,
    unauthorized = 401,
    payment_required = 402,
    forbidden = 403,
    not_found = 404,
    method_not_allowed = 405,
    not_acceptable = 406,
    proxy_authentication_required = 407,
    request_timeout = 408,
    conflict = 409,
    gone = 410,
    length_required = 411,
    precondition_failed = 412,
    payload_too_large = 413,
    uri_too_long = 414,
    unsupported_media_type = 415,
    range_not_satisfiable = 416,
    expectation_failed = 417,
    im_a_teapot = 418,
    misdirected_request = 421,
    unprocessable_entity = 422,
    locked = 423,
    failed_dependency = 424,
    too_early = 425,
    upgrade_required = 426,
    precondition_required = 428,
    too_many_requests = 429,
    request_header_fields_too_large = 431,
    unavailable_for_legal_reasons = 451,
    internal_server_error = 500,
    not_implemented = 501,
    bad_gateway = 502,
    service_unavailable = 503,
    gateway_timeout = 504,
    http_version_not_supported = 505,
    variant_also_negotiates = 506,
    insufficient_storage = 507,
    loop_detected = 508,
    not_extended = 510,
    network_authentication_required = 511,
    _,

    pub fn code(s: Status) u16 {
        return @backingInt(s);
    }

    pub fn reason(s: Status) []const u8 {
        return switch (s) {
            .@"continue" => "Continue",
            .switching_protocols => "Switching Protocols",
            .ok => "OK",
            .created => "Created",
            .accepted => "Accepted",
            .non_authoritative_information => "Non-Authoritative Information",
            .no_content => "No Content",
            .reset_content => "Reset Content",
            .partial_content => "Partial Content",
            .multiple_choices => "Multiple Choices",
            .moved_permanently => "Moved Permanently",
            .found => "Found",
            .see_other => "See Other",
            .not_modified => "Not Modified",
            .use_proxy => "Use Proxy",
            .temporary_redirect => "Temporary Redirect",
            .permanent_redirect => "Permanent Redirect",
            .bad_request => "Bad Request",
            .unauthorized => "Unauthorized",
            .payment_required => "Payment Required",
            .forbidden => "Forbidden",
            .not_found => "Not Found",
            .method_not_allowed => "Method Not Allowed",
            .not_acceptable => "Not Acceptable",
            .proxy_authentication_required => "Proxy Authentication Required",
            .request_timeout => "Request Timeout",
            .conflict => "Conflict",
            .gone => "Gone",
            .length_required => "Length Required",
            .precondition_failed => "Precondition Failed",
            .payload_too_large => "Payload Too Large",
            .uri_too_long => "URI Too Long",
            .unsupported_media_type => "Unsupported Media Type",
            .range_not_satisfiable => "Range Not Satisfiable",
            .expectation_failed => "Expectation Failed",
            .im_a_teapot => "I'm a teapot",
            .misdirected_request => "Misdirected Request",
            .unprocessable_entity => "Unprocessable Entity",
            .locked => "Locked",
            .failed_dependency => "Failed Dependency",
            .too_early => "Too Early",
            .upgrade_required => "Upgrade Required",
            .precondition_required => "Precondition Required",
            .too_many_requests => "Too Many Requests",
            .request_header_fields_too_large => "Request Header Fields Too Large",
            .unavailable_for_legal_reasons => "Unavailable For Legal Reasons",
            .internal_server_error => "Internal Server Error",
            .not_implemented => "Not Implemented",
            .bad_gateway => "Bad Gateway",
            .service_unavailable => "Service Unavailable",
            .gateway_timeout => "Gateway Timeout",
            .http_version_not_supported => "HTTP Version Not Supported",
            .variant_also_negotiates => "Variant Also Negotiates",
            .insufficient_storage => "Insufficient Storage",
            .loop_detected => "Loop Detected",
            .not_extended => "Not Extended",
            .network_authentication_required => "Network Authentication Required",
            else => "",
        };
    }
};

/// A type-erased streamed-body producer: `func` writes the body bytes directly
/// to the connection writer, using `context` (which must outlive the request —
/// allocate it in the request arena).
pub const Streamer = struct {
    context: *const anyopaque,
    func: *const fn (context: *const anyopaque, w: *Writer) anyerror!void,
};

/// Result of a single `PullStreamer.next` call.
pub const PullResult = union(enum) {
    /// `n` bytes were written into the caller-supplied buffer; `n` may be 0
    /// (the caller should call `next` again immediately).
    chunk: usize,
    /// The stream is finished; no more bytes will be produced.
    done,
    /// An unrecoverable error occurred; the connection should be closed.
    err,
};

/// A type-erased PULL streamer: the caller supplies a buffer; `nextFn` fills it
/// and returns how many bytes were written, or signals done/error.
/// `context` must outlive the request (allocate in the request arena).
pub const PullStreamer = struct {
    context: *anyopaque,
    nextFn: *const fn (context: *anyopaque, buf: []u8) PullResult,
    /// Total number of body bytes, when known: the response then has a
    /// `content-length` and the connection can persist. `next` is called until
    /// that many bytes were produced, never with room for more; `.done` before
    /// that closes the connection, like `.err`.
    length: ?u64 = null,

    /// Buffer size for a streamer of known length.
    pub const sized_chunk: usize = 64 * 1024;

    pub fn next(self: PullStreamer, buf: []u8) PullResult {
        return self.nextFn(self.context, buf);
    }
};

/// One step of a pull-model SSE producer (see `Response.ssePull`).
pub const SsePull = union(enum) {
    /// A full SSE event (event/data/id/retry) — framed via `sse.formatEvent`.
    event: sse_mod.Event,
    /// An SSE comment line (`: text`) — keepalive heartbeat, via `sse.formatComment`.
    comment: []const u8,
    /// No event ready yet — emits a 0-byte chunk (parks on the evented backend).
    not_ready,
    /// End of stream.
    done,
};

pub const Response = struct {
    status: Status = .ok,
    content_type: []const u8 = "text/plain; charset=utf-8",
    /// Borrowed body bytes. Valid for the request lifetime.
    body: []const u8 = "",
    /// Extra response headers (beyond content-length/type/connection). Borrowed;
    /// typically arena-allocated via `withHeader`. Empty by default (zero-alloc).
    /// The server never sends a `content-length` or `transfer-encoding` set here
    /// (it frames the body itself), and a `content-type` here replaces the
    /// `content_type` field.
    headers: []const Header = &.{},
    /// When set, emitted as a `Location:` response header (used by redirects).
    location: ?[]const u8 = null,
    /// Whether to advertise a persistent connection. The server sets this from
    /// the request; default `false` keeps `connection: close` behavior.
    keep_alive: bool = false,
    /// When set, the body is produced by `streamer.func` (connection-close
    /// framing); `body`/`content-length` are not used.
    streamer: ?Streamer = null,
    /// When set, the body is produced by calling `pull_streamer.next(buf)` repeatedly
    /// (connection-close framing unless `pull_streamer.length` is set). The evented
    /// reactor uses this for true non-blocking streaming; the threaded backend loops
    /// next()+write(). `body` is not used. Mutually exclusive with `streamer` (set one or the other).
    pull_streamer: ?PullStreamer = null,
    /// Set by the `WebSocket` extractor's `onUpgrade` to signal a protocol
    /// takeover. When present, the threaded server writes the 101 handshake and
    /// hands the socket to `upgrade.cb` instead of writing this as a normal
    /// response. Ignored by the generic serializer.
    upgrade: ?ws.Upgrade = null,
    /// When true, the server closes the connection after this response even
    /// if the request was persistent. (`keep_alive` cannot carry this: both
    /// backends overwrite it from the request.) Set on `invalidHeaders()`.
    close_connection: bool = false,

    pub fn text(body: []const u8) Response {
        return .{ .body = body };
    }

    pub fn jsonRaw(body: []const u8) Response {
        return .{ .content_type = "application/json", .body = body };
    }

    pub fn fromStatus(s: Status) Response {
        return .{ .status = s, .body = "" };
    }

    /// R15: true only when every extra header name is a token and every
    /// header value, `content_type` and `location` satisfies the field-value
    /// rule (no CR, LF, NUL or other CTLs). These are written verbatim, so a
    /// CR/LF from user input (e.g. a redirect target) would otherwise split
    /// the response. Both backends check the final response before writing.
    pub fn headersValid(self: Response) bool {
        if (!syntax.isFieldValue(self.content_type)) return false;
        if (self.location) |loc| {
            if (!syntax.isFieldValue(loc)) return false;
        }
        for (self.headers) |h| {
            if (!syntax.isToken(h.name) or !syntax.isFieldValue(h.value)) return false;
        }
        return true;
    }

    /// The replacement for a response that fails `headersValid`: 500 with an
    /// empty body and no producer, after which the connection closes.
    pub fn invalidHeaders() Response {
        return .{ .status = .internal_server_error, .body = "", .close_connection = true };
    }

    /// Build a bare response with an arbitrary numeric status (for codes outside the
    /// named set — proxies, custom). Named codes should prefer `fromStatus`.
    pub fn fromCode(code: u16) Response {
        return .{ .status = @fromBackingInt(@intCast(code)) };
    }

    /// A redirect to `location` with the given 3xx status.
    pub fn redirect(status: Status, location: []const u8) Response {
        return .{ .status = status, .location = location };
    }
    pub fn seeOther(location: []const u8) Response {
        return redirect(.see_other, location);
    }
    pub fn temporaryRedirect(location: []const u8) Response {
        return redirect(.temporary_redirect, location);
    }
    pub fn permanentRedirect(location: []const u8) Response {
        return redirect(.permanent_redirect, location);
    }

    /// HTML body with a text/html content type.
    pub fn html(body: []const u8) Response {
        return .{ .content_type = "text/html; charset=utf-8", .body = body };
    }

    /// Serialize `value` to a JSON body in `arena` (typed counterpart to jsonRaw).
    pub fn json(arena: std.mem.Allocator, value: anytype) std.mem.Allocator.Error!Response {
        const body = try std.json.Stringify.valueAlloc(arena, value, .{});
        return .{ .content_type = "application/json", .body = body };
    }

    /// Build a streamed (connection-close) response. `func` receives the
    /// arena-allocated `context` and the connection writer, and writes the body
    /// bytes directly. `context` must outlive the request (use the request arena).
    pub fn stream(
        comptime Ctx: type,
        context: *const Ctx,
        comptime func: fn (*const Ctx, *Writer) anyerror!void,
        content_type: []const u8,
    ) Response {
        const Erased = struct {
            fn call(c: *const anyopaque, w: *Writer) anyerror!void {
                return func(@ptrCast(@alignCast(c)), w);
            }
        };
        return .{
            .content_type = content_type,
            .streamer = .{ .context = context, .func = &Erased.call },
            .keep_alive = false,
        };
    }

    /// Build a pull-streamed (connection-close) response. `nextFn` is called
    /// repeatedly with a caller-owned buffer; it fills the buffer and returns
    /// `.chunk(n)` (n bytes written), `.done` when finished, or `.err` on failure.
    /// `context` must outlive the request (use the request arena).
    ///
    /// True non-blocking streaming on the evented backend; blocking loop on threaded.
    pub fn streamPull(
        comptime Ctx: type,
        context: *Ctx,
        comptime nextFn: fn (*Ctx, []u8) PullResult,
        content_type: []const u8,
    ) Response {
        const Erased = struct {
            fn call(c: *anyopaque, buf: []u8) PullResult {
                return nextFn(@ptrCast(@alignCast(c)), buf);
            }
        };
        return .{
            .content_type = content_type,
            .pull_streamer = .{ .context = context, .nextFn = &Erased.call },
            .keep_alive = false,
        };
    }

    /// Build a pull-model SSE (`text/event-stream`) response. `nextFn` is called
    /// repeatedly; zax frames each returned event/comment into the driver's write
    /// buffer via the SSE wire formatter. Connection-close framing. Works on both
    /// backends — on the evented backend `not_ready` parks the connection on the
    /// timer wheel (no busy-spin); on threaded it loops, so for sparse streams on
    /// the threaded backend prefer the push `sse()` helper. A single event larger
    /// than the driver buffer yields `.err` (the connection closes).
    /// `context` must outlive the request (use the request arena).
    pub fn ssePull(
        comptime Ctx: type,
        context: *Ctx,
        comptime nextFn: fn (*Ctx) SsePull,
    ) Response {
        const Erased = struct {
            fn call(c: *anyopaque, buf: []u8) PullResult {
                const ctx: *Ctx = @ptrCast(@alignCast(c));
                switch (nextFn(ctx)) {
                    .event => |e| {
                        var w = Writer.fixed(buf);
                        sse_mod.formatEvent(&w, e) catch return .err;
                        return .{ .chunk = w.buffered().len };
                    },
                    .comment => |txt| {
                        var w = Writer.fixed(buf);
                        sse_mod.formatComment(&w, txt) catch return .err;
                        return .{ .chunk = w.buffered().len };
                    },
                    .not_ready => return .{ .chunk = 0 },
                    .done => return .done,
                }
            }
        };
        return .{
            .content_type = "text/event-stream",
            .pull_streamer = .{ .context = context, .nextFn = &Erased.call },
            .keep_alive = false,
        };
    }

    /// Build an SSE (`text/event-stream`) streamed response. `func` receives the
    /// arena-allocated `context` and an `Sse` event writer. Connection-close
    /// framing (like `stream`); each event is flushed as it is sent.
    pub fn sse(
        comptime Ctx: type,
        context: *const Ctx,
        comptime func: fn (*const Ctx, *sse_mod.Sse) anyerror!void,
    ) Response {
        const Wrap = struct {
            fn run(c: *const Ctx, w: *Writer) anyerror!void {
                var s = sse_mod.Sse{ .w = w };
                return func(c, &s);
            }
        };
        return Response.stream(Ctx, context, Wrap.run, "text/event-stream");
    }

    /// The content type that is sent: the first `content-type` in `headers`,
    /// else the `content_type` field.
    pub fn contentType(self: Response) []const u8 {
        for (self.headers) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "content-type")) return h.value;
        }
        return self.content_type;
    }

    /// Body size in bytes if it is known before sending: 0 for a stream of
    /// unknown length.
    pub fn bodyLen(self: Response) u64 {
        if (self.pull_streamer) |ps| return ps.length orelse 0;
        return self.body.len;
    }

    /// Return a copy of `self` with `(name, value)` appended to its headers,
    /// using `arena` for the (re)allocated header slice. Borrowed name/value
    /// must outlive the response (request-scoped).
    pub fn withHeader(self: Response, arena: std.mem.Allocator, name: []const u8, value: []const u8) std.mem.Allocator.Error!Response {
        const list = try arena.alloc(Header, self.headers.len + 1);
        @memcpy(list[0..self.headers.len], self.headers);
        list[self.headers.len] = .{ .name = name, .value = value };
        var r = self;
        r.headers = list;
        return r;
    }

    /// Append a `Set-Cookie` header for `cookie` (serialized into `arena`).
    /// Multiple calls emit multiple `set-cookie` lines (order preserved).
    pub fn withCookie(self: Response, arena: std.mem.Allocator, cookie: SetCookie) SetCookie.Error!Response {
        const v = try cookie.serialize(arena);
        return self.withHeader(arena, "set-cookie", v);
    }

    /// Append a `Set-Cookie` that clears `name` (empty value, Max-Age=0). `path`
    /// should match the path the cookie was set with (null omits Path).
    pub fn expireCookie(self: Response, arena: std.mem.Allocator, name: []const u8, path: ?[]const u8) SetCookie.Error!Response {
        return self.withCookie(arena, .{ .name = name, .value = "", .max_age = 0, .path = path });
    }

    /// Shared head serializer. `content_length` is emitted only when given.
    /// When `chunked` is true (streamed + keep-alive), emits
    /// `transfer-encoding: chunked` and `connection: keep-alive`;
    /// otherwise honors `self.keep_alive`.
    fn writeHeadersFramed(self: Response, w: *Writer, content_length: ?usize, chunked: bool) Writer.Error!void {
        try w.print("HTTP/1.1 {d} {s}\r\n", .{ self.status.code(), self.status.reason() });
        if (content_length) |n| try w.print("content-length: {d}\r\n", .{n});
        if (chunked) try w.writeAll("transfer-encoding: chunked\r\n");
        try w.print("content-type: {s}\r\n", .{self.content_type});
        for (self.headers) |h| {
            try w.print("{s}: {s}\r\n", .{ h.name, h.value });
        }
        if (self.location) |loc| try w.print("location: {s}\r\n", .{loc});
        const ka = chunked or self.keep_alive;
        try w.writeAll(if (ka) "connection: keep-alive\r\n" else "connection: close\r\n");
        try w.writeAll("\r\n");
    }

    /// Emit the response head. `content_length` is emitted only when given
    /// (a streamed response omits it). Buffered path: chunked=false.
    pub fn writeHeaders(self: Response, w: *Writer, content_length: ?usize) Writer.Error!void {
        try self.writeHeadersFramed(w, content_length, false);
    }

    /// Serialize a complete HTTP/1.1 response (head + buffered body) to `w`.
    pub fn write(self: Response, w: *Writer) Writer.Error!void {
        try self.writeHeaders(w, self.body.len);
        try w.writeAll(self.body);
    }

    /// Write the head for a streamed response. When `chunked` is true, emits
    /// `transfer-encoding: chunked` and `connection: keep-alive`; when false,
    /// uses connection-close framing (existing behavior).
    pub fn writeHead(self: Response, w: *Writer, chunked: bool) Writer.Error!void {
        try self.writeHeadersFramed(w, null, chunked);
    }

    /// Write the head as `p` (from `plan`) dictates: status line,
    /// `content-length` / `transfer-encoding` from the plan only (either one in
    /// `headers` is dropped), one `content-type` when `p.content_type` (the first
    /// in `headers`, else the field), extra headers, `location`, `date: <date>`
    /// (skipped when `date` is empty or the response already has a `date`
    /// header) and `connection` from `p.keep_alive`. No body bytes.
    pub fn writeHeadPlanned(self: Response, w: *Writer, p: Plan, date: []const u8) Writer.Error!void {
        try w.print("HTTP/1.1 {d} {s}\r\n", .{ self.status.code(), self.status.reason() });
        if (p.content_length) |n| try w.print("content-length: {d}\r\n", .{n});
        if (p.mode == .chunked) try w.writeAll("transfer-encoding: chunked\r\n");
        if (p.content_type) {
            try w.print("content-type: {s}\r\n", .{self.contentType()});
        }
        var has_date = false;
        for (self.headers) |h| {
            switch (h.name.len) {
                4 => if (std.ascii.eqlIgnoreCase(h.name, "date")) {
                    has_date = true;
                },
                12 => if (std.ascii.eqlIgnoreCase(h.name, "content-type")) continue,
                14 => if (std.ascii.eqlIgnoreCase(h.name, "content-length")) continue,
                17 => if (std.ascii.eqlIgnoreCase(h.name, "transfer-encoding")) continue,
                else => {},
            }
            try w.print("{s}: {s}\r\n", .{ h.name, h.value });
        }
        if (self.location) |loc| try w.print("location: {s}\r\n", .{loc});
        if (!has_date and date.len != 0) try w.print("date: {s}\r\n", .{date});
        try w.writeAll(if (p.keep_alive) "connection: keep-alive\r\n" else "connection: close\r\n");
        try w.writeAll("\r\n");
    }
};

/// How the body of a response is delimited on the wire (R1).
pub const BodyMode = enum {
    /// No body bytes follow the head (1xx/204/304, or any HEAD response).
    none,
    /// `content-length` framing.
    length,
    /// `transfer-encoding: chunked` (streamed, persistent HTTP/1.1).
    chunked,
    /// The body ends when the server closes the connection (streamed,
    /// non-persistent or HTTP/1.0).
    close_delimited,
};

/// The single framing decision for one response (R1), computed by `plan`
/// and followed by both backends.
pub const Plan = struct {
    mode: BodyMode,
    /// Non-null: a `content-length: <n>` header is written.
    content_length: ?u64,
    /// Buffered body bytes are written after the head.
    write_body: bool,
    /// The streamer / pull_streamer is run.
    run_producer: bool,
    /// A `content-type` header is written.
    content_type: bool,
    /// `connection: keep-alive` (else `close`); the connection stays open.
    keep_alive: bool,
};

/// False when a response to `method` with `status` carries no body bytes on
/// the wire: 1xx, 204, 304 (RFC 9110 §6.4.1) and every HEAD response.
pub fn writesBody(status: Status, method: Method) bool {
    if (noContentStatus(status)) return false;
    return method != .HEAD;
}

fn noContentStatus(status: Status) bool {
    const c = status.code();
    return (c >= 100 and c < 200) or c == 204 or c == 304;
}

/// R1: the only place either backend decides response framing. First match
/// wins: 1xx/204/304 → no body, no length/type; HEAD → no body (buffered keeps
/// `content-length`); streamed + persistent HTTP/1.1 → chunked; streamed
/// otherwise → close-delimited; buffered, or streamed with a known length →
/// content-length.
pub fn plan(resp: Response, method: Method, version_minor: u8, persistent: bool) Plan {
    if (noContentStatus(resp.status)) return .{
        .mode = .none,
        .content_length = null,
        .write_body = false,
        .run_producer = false,
        .content_type = false,
        .keep_alive = persistent,
    };
    const sized = if (resp.pull_streamer) |ps| ps.length != null else false;
    const streamed = !sized and (resp.streamer != null or resp.pull_streamer != null);
    if (method == .HEAD) return .{
        .mode = .none,
        .content_length = if (streamed) null else resp.bodyLen(),
        .write_body = false,
        .run_producer = false,
        .content_type = true,
        .keep_alive = persistent,
    };
    if (streamed) {
        if (persistent and version_minor == 1) return .{
            .mode = .chunked,
            .content_length = null,
            .write_body = true,
            .run_producer = true,
            .content_type = true,
            .keep_alive = true,
        };
        return .{
            .mode = .close_delimited,
            .content_length = null,
            .write_body = true,
            .run_producer = true,
            .content_type = true,
            .keep_alive = false,
        };
    }
    return .{
        .mode = .length,
        .content_length = resp.bodyLen(),
        .write_body = !sized,
        .run_producer = sized and resp.bodyLen() != 0,
        .content_type = true,
        .keep_alive = persistent,
    };
}

/// R3: caches the IMF-fixdate (RFC 9110 §5.6.7) for the current second, so a
/// `date` value is formatted at most once per second per owner.
pub const DateCache = struct {
    sec: i64 = -1,
    buf: [29]u8 = undefined,

    const day_names = [7][]const u8{ "Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed" };
    const month_names = [12][]const u8{ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };

    /// 9999-12-31T23:59:59Z, the last second with a four-digit year.
    const max_sec: i64 = 253402300799;

    /// The IMF-fixdate for `unix_sec` (seconds since the Unix epoch, clamped to
    /// the years 1970 to 9999), e.g. `Sat, 12 Dec 2026 06:54:20 GMT`.
    pub fn get(self: *DateCache, unix_sec: i64) []const u8 {
        const s: i64 = std.math.clamp(unix_sec, 0, max_sec);
        if (s != self.sec) {
            const es = std.time.epoch.EpochSeconds{ .secs = @intCast(s) };
            const eday = es.getEpochDay();
            const yd = eday.calculateYearDay();
            const md = yd.calculateMonthDay();
            const ds = es.getDaySeconds();
            _ = std.fmt.bufPrint(&self.buf, "{s}, {d:0>2} {s} {d:0>4} {d:0>2}:{d:0>2}:{d:0>2} GMT", .{
                day_names[@intCast(eday.day % 7)],
                md.day_index + 1,
                month_names[md.month.numeric() - 1],
                yd.year,
                ds.getHoursIntoDay(),
                ds.getMinutesIntoHour(),
                ds.getSecondsIntoMinute(),
            }) catch unreachable; // always exactly 29 bytes for years 1970..9999
            self.sec = s;
        }
        return &self.buf;
    }
};

/// Whether `T` is a byte-string-like type we can treat as a text body.
fn isStringLike(comptime T: type) bool {
    if (T == []const u8 or T == []u8) return true;
    const info = @typeInfo(T);
    // String literals: *const [N:0]u8
    if (info == .pointer and info.pointer.size == .one) {
        const child = @typeInfo(info.pointer.child);
        if (child == .array and child.array.child == u8) return true;
    }
    if (info == .pointer and info.pointer.size == .slice and info.pointer.child == u8) return true;
    return false;
}

/// The `IntoResponse` contract: convert a handler return value into a Response.
/// Built-in conversions: `Response` (identity), `Status`, byte-strings (text).
/// Any other type may opt in by defining `pub fn intoResponse(self) Response`.
pub fn intoResponse(value: anytype) Response {
    const T = @TypeOf(value);
    if (T == Response) return value;
    if (T == Status) return Response.fromStatus(value);
    if (comptime isStringLike(T)) return Response.text(value);
    if (comptime std.meta.hasMethod(T, "intoResponse")) return value.intoResponse();
    @compileError("type '" ++ @typeName(T) ++ "' does not satisfy IntoResponse");
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------
const testing = std.testing;
const repeat = @import("../test_util.zig").repeat;

fn serialize(buf: []u8, r: Response) []const u8 {
    var w = Writer.fixed(buf);
    r.write(&w) catch unreachable;
    return w.buffered();
}

test "serializes a 200 text response" {
    var buf: [256]u8 = undefined;
    const out = serialize(&buf, Response.text("hello"));
    const expected =
        "HTTP/1.1 200 OK\r\n" ++
        "content-length: 5\r\n" ++
        "content-type: text/plain; charset=utf-8\r\n" ++
        "connection: close\r\n\r\n" ++
        "hello";
    try testing.expectEqualStrings(expected, out);
}

test "headersValid: R15 table (names are tokens; values have no CR/LF/CTL)" {
    const ok = [_]Response{
        .{},
        Response.text("hi"),
        Response.redirect(.found, "/a?b=c%0D%0A"), // percent-encoded is fine
        .{ .headers = &.{ .{ .name = "x-a", .value = "v 1\tv2" }, .{ .name = "set-cookie", .value = "a=b; Path=/" } } },
        .{ .headers = &.{.{ .name = "x-utf8", .value = "caf\xc3\xa9" }} },
        .{ .headers = &.{.{ .name = "x-empty", .value = "" }} },
    };
    for (ok) |r| try testing.expect(r.headersValid());
    const bad = [_]Response{
        .{ .headers = &.{.{ .name = "x-a", .value = "v\r\nX-Injected: 1" }} },
        .{ .headers = &.{.{ .name = "x-a", .value = "v\nX-Injected: 1" }} },
        .{ .headers = &.{.{ .name = "x-a", .value = "v\rX" }} },
        .{ .headers = &.{.{ .name = "x-a", .value = "v\x00" }} },
        .{ .headers = &.{.{ .name = "x-a", .value = "v\x7f" }} },
        .{ .headers = &.{.{ .name = "x a", .value = "v" }} },
        .{ .headers = &.{.{ .name = "", .value = "v" }} },
        .{ .headers = &.{.{ .name = "x-a\r\nX-Injected", .value = "1" }} },
        Response.redirect(.found, "/a\r\nSet-Cookie: evil=1"),
        .{ .content_type = "text/html\r\nX-Injected: 1" },
    };
    for (bad) |r| try testing.expect(!r.headersValid());
    const r500 = Response.invalidHeaders();
    try testing.expect(r500.status == .internal_server_error and r500.close_connection and r500.body.len == 0);
    try testing.expect(r500.headersValid());
}

test "status-only response has empty body and right reason" {
    var buf: [256]u8 = undefined;
    const out = serialize(&buf, Response.fromStatus(.not_found));
    try testing.expect(std.mem.startsWith(u8, out, "HTTP/1.1 404 Not Found\r\n"));
    try testing.expect(std.mem.endsWith(u8, out, "\r\n\r\n"));
    try testing.expect(std.mem.indexOf(u8, out, "content-length: 0\r\n") != null);
}

test "too_many_requests status code and reason" {
    try testing.expectEqual(@as(u16, 429), Status.too_many_requests.code());
    try testing.expectEqualStrings("Too Many Requests", Status.too_many_requests.reason());
}

test "keep_alive toggles the Connection header" {
    var buf: [256]u8 = undefined;
    var r = Response.text("x");
    r.keep_alive = true;
    const out = serialize(&buf, r);
    try testing.expect(std.mem.indexOf(u8, out, "connection: keep-alive\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, out, "connection: close") == null);
}

test "withHeader appends extra headers in order before connection" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var buf: [256]u8 = undefined;

    const r = try (try Response.text("hi").withHeader(a, "x-request-id", "abc"))
        .withHeader(a, "x-cache", "MISS");
    const out = serialize(&buf, r);

    const id_at = std.mem.indexOf(u8, out, "x-request-id: abc\r\n").?;
    const cache_at = std.mem.indexOf(u8, out, "x-cache: MISS\r\n").?;
    const conn_at = std.mem.indexOf(u8, out, "connection: close\r\n").?;
    const ct_at = std.mem.indexOf(u8, out, "content-type:").?;
    // Order: content-type < x-request-id < x-cache < connection.
    try testing.expect(ct_at < id_at);
    try testing.expect(id_at < cache_at);
    try testing.expect(cache_at < conn_at);
    try testing.expect(std.mem.endsWith(u8, out, "hi"));
}

test "json response sets content-type" {
    var buf: [256]u8 = undefined;
    const out = serialize(&buf, Response.jsonRaw("{\"x\":1}"));
    try testing.expect(std.mem.indexOf(u8, out, "content-type: application/json\r\n") != null);
    try testing.expect(std.mem.endsWith(u8, out, "{\"x\":1}"));
}

test "IntoResponse: string literal, slice, Status, and identity" {
    const r1 = intoResponse("hi"); // *const [2:0]u8
    try testing.expectEqualStrings("hi", r1.body);

    const s: []const u8 = "world";
    const r2 = intoResponse(s);
    try testing.expectEqualStrings("world", r2.body);

    const r3 = intoResponse(Status.created);
    try testing.expectEqual(Status.created, r3.status);
    try testing.expectEqualStrings("", r3.body);

    const r4 = intoResponse(Response.jsonRaw("{}"));
    try testing.expectEqualStrings("application/json", r4.content_type);
}

test "IntoResponse: custom type via intoResponse method" {
    const Custom = struct {
        n: u8,
        pub fn intoResponse(self: @This()) Response {
            return if (self.n == 0) Response.fromStatus(.no_content) else Response.text("nonzero");
        }
    };
    try testing.expectEqual(Status.no_content, intoResponse(Custom{ .n = 0 }).status);
    try testing.expectEqualStrings("nonzero", intoResponse(Custom{ .n = 1 }).body);
}

test "hardening statuses: 408/413/431 codes and reasons" {
    try testing.expectEqual(@as(u16, 408), Status.request_timeout.code());
    try testing.expectEqualStrings("Request Timeout", Status.request_timeout.reason());
    try testing.expectEqual(@as(u16, 413), Status.payload_too_large.code());
    try testing.expectEqualStrings("Payload Too Large", Status.payload_too_large.reason());
    try testing.expectEqual(@as(u16, 431), Status.request_header_fields_too_large.code());
    try testing.expectEqualStrings("Request Header Fields Too Large", Status.request_header_fields_too_large.reason());
}

test "redirect statuses: 303/307/308 codes and reasons" {
    try testing.expectEqual(@as(u16, 303), Status.see_other.code());
    try testing.expectEqualStrings("See Other", Status.see_other.reason());
    try testing.expectEqual(@as(u16, 307), Status.temporary_redirect.code());
    try testing.expectEqualStrings("Temporary Redirect", Status.temporary_redirect.reason());
    try testing.expectEqual(@as(u16, 308), Status.permanent_redirect.code());
    try testing.expectEqualStrings("Permanent Redirect", Status.permanent_redirect.reason());
}

test "redirect sets status and Location, omits Location when unset" {
    var buf: [256]u8 = undefined;
    const out = serialize(&buf, Response.redirect(.found, "/dashboard"));
    try testing.expect(std.mem.indexOf(u8, out, "HTTP/1.1 302 Found\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, out, "location: /dashboard\r\n") != null);

    var buf2: [256]u8 = undefined;
    const plain = serialize(&buf2, Response.text("hi"));
    try testing.expect(std.mem.indexOf(u8, plain, "location:") == null);
}

test "redirect convenience wrappers use the right status" {
    try testing.expectEqual(Status.see_other, Response.seeOther("/a").status);
    try testing.expectEqual(Status.temporary_redirect, Response.temporaryRedirect("/b").status);
    try testing.expectEqual(Status.permanent_redirect, Response.permanentRedirect("/c").status);
    try testing.expectEqualStrings("/a", Response.seeOther("/a").location.?);
}

test "html sets text/html content type" {
    var buf: [256]u8 = undefined;
    const out = serialize(&buf, Response.html("<h1>Hi</h1>"));
    try testing.expect(std.mem.indexOf(u8, out, "content-type: text/html; charset=utf-8\r\n") != null);
    try testing.expect(std.mem.endsWith(u8, out, "<h1>Hi</h1>"));
}

test "json serializes a value into the arena" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const r = try Response.json(arena.allocator(), .{ .a = @as(u32, 1), .b = "x" });
    try testing.expectEqualStrings("application/json", r.content_type);
    try testing.expectEqualStrings("{\"a\":1,\"b\":\"x\"}", r.body);
}

test "writeHead omits content-length and sets connection close" {
    var buf: [256]u8 = undefined;
    var w = Writer.fixed(&buf);
    const r = Response{ .content_type = "text/plain; charset=utf-8" };
    r.writeHead(&w, false) catch unreachable;
    const out = w.buffered();
    try testing.expect(std.mem.indexOf(u8, out, "content-length:") == null);
    try testing.expect(std.mem.indexOf(u8, out, "connection: close\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, out, "content-type: text/plain; charset=utf-8\r\n") != null);
    try testing.expect(std.mem.endsWith(u8, out, "\r\n\r\n")); // head ends at the blank line; no body
}

test "stream builder round-trips the typed context" {
    const Ctx = struct { msg: []const u8 };
    const Impl = struct {
        fn run(c: *const Ctx, w: *Writer) anyerror!void {
            try w.writeAll(c.msg);
        }
    };
    var ctx = Ctx{ .msg = "hello" };
    const r = Response.stream(Ctx, &ctx, Impl.run, "text/plain");
    try testing.expect(r.streamer != null);
    try testing.expectEqualStrings("text/plain", r.content_type);
    try testing.expect(r.keep_alive == false);

    var buf: [64]u8 = undefined;
    var w = Writer.fixed(&buf);
    try r.streamer.?.func(r.streamer.?.context, &w);
    try testing.expectEqualStrings("hello", w.buffered());
}

test "PullStreamer: next() calls nextFn with the buffer" {
    const Ctx = struct { calls: usize = 0 };
    const Impl = struct {
        fn next(c: *Ctx, buf: []u8) PullResult {
            if (c.calls == 0) {
                c.calls += 1;
                buf[0] = 'h';
                buf[1] = 'i';
                return .{ .chunk = 2 };
            }
            return .done;
        }
    };
    var ctx = Ctx{};
    const ps = PullStreamer{
        .context = &ctx,
        .nextFn = @ptrCast(&Impl.next),
    };
    var buf: [8]u8 = undefined;
    const r1 = ps.next(&buf);
    try testing.expectEqual(PullResult{ .chunk = 2 }, r1);
    try testing.expectEqualStrings("hi", buf[0..2]);
    try testing.expectEqual(PullResult.done, ps.next(&buf));
}

test "streamPull: builds a Response with pull_streamer set, keep_alive false, no body" {
    const Ctx = struct { done: bool = false };
    const Impl = struct {
        fn next(c: *Ctx, buf: []u8) PullResult {
            _ = buf;
            if (!c.done) {
                c.done = true;
                return .{ .chunk = 0 };
            }
            return .done;
        }
    };
    var ctx = Ctx{};
    const r = Response.streamPull(Ctx, &ctx, Impl.next, "text/plain");
    try testing.expect(r.pull_streamer != null);
    try testing.expectEqualStrings("text/plain", r.content_type);
    try testing.expect(r.keep_alive == false);
    try testing.expectEqualStrings("", r.body);
    try testing.expect(r.streamer == null); // does NOT set push streamer
}

test "ssePull: builds text/event-stream Response, connection-close, pull_streamer set, no body" {
    const Ctx = struct {
        fn next(_: *@This()) SsePull {
            return .done;
        }
    };
    var ctx = Ctx{};
    const r = Response.ssePull(Ctx, &ctx, Ctx.next);
    try testing.expectEqualStrings("text/event-stream", r.content_type);
    try testing.expect(r.pull_streamer != null);
    try testing.expect(!r.keep_alive);
    try testing.expectEqual(@as(usize, 0), r.body.len);
}

test "ssePull: event is framed via formatEvent into the buffer, then done" {
    const Ctx = struct {
        sent: bool = false,
        fn next(c: *@This()) SsePull {
            if (c.sent) return .done;
            c.sent = true;
            return .{ .event = .{ .event = "tick", .data = "hi" } };
        }
    };
    var ctx = Ctx{};
    const r = Response.ssePull(Ctx, &ctx, Ctx.next);
    const ps = r.pull_streamer.?;

    var buf: [256]u8 = undefined;
    const res = ps.next(&buf);

    // Reference: what formatEvent would write for the same event.
    var rbuf: [256]u8 = undefined;
    var rw = Writer.fixed(&rbuf);
    try sse_mod.formatEvent(&rw, .{ .event = "tick", .data = "hi" });
    const expected = rw.buffered();

    switch (res) {
        .chunk => |n| try testing.expectEqualStrings(expected, buf[0..n]),
        else => return error.TestUnexpectedResult,
    }
    try testing.expectEqual(PullResult.done, ps.next(&buf));
}

test "status: expanded named codes" {
    try testing.expectEqual(@as(u16, 410), Status.gone.code());
    try testing.expectEqualStrings("Gone", Status.gone.reason());
    try testing.expectEqual(@as(u16, 502), Status.bad_gateway.code());
    try testing.expectEqualStrings("Bad Gateway", Status.bad_gateway.reason());
    try testing.expectEqual(@as(u16, 418), Status.im_a_teapot.code());
    try testing.expectEqualStrings("I'm a teapot", Status.im_a_teapot.reason());
    try testing.expectEqual(@as(u16, 206), Status.partial_content.code());
    try testing.expectEqual(@as(u16, 100), Status.@"continue".code());
}

test "status: arbitrary code via non-exhaustive enum" {
    const s: Status = @fromBackingInt(@intCast(@as(u16, 499)));
    try testing.expectEqual(@as(u16, 499), s.code());
    try testing.expectEqualStrings("", s.reason());
}

test "response: fromCode arbitrary status serializes with empty reason" {
    var buf: [128]u8 = undefined;
    const out = serialize(&buf, Response.fromCode(599));
    try testing.expect(std.mem.startsWith(u8, out, "HTTP/1.1 599 \r\n"));
}

test "ssePull: comment framed; not_ready → chunk 0; done" {
    const Ctx = struct {
        step: usize = 0,
        fn next(c: *@This()) SsePull {
            defer c.step += 1;
            return switch (c.step) {
                0 => .{ .comment = "ping" },
                1 => .not_ready,
                else => .done,
            };
        }
    };
    var ctx = Ctx{};
    const r = Response.ssePull(Ctx, &ctx, Ctx.next);
    const ps = r.pull_streamer.?;
    var buf: [64]u8 = undefined;

    switch (ps.next(&buf)) {
        .chunk => |n| try testing.expectEqualStrings(": ping\n", buf[0..n]),
        else => return error.TestUnexpectedResult,
    }
    try testing.expectEqual(PullResult{ .chunk = 0 }, ps.next(&buf));
    try testing.expectEqual(PullResult.done, ps.next(&buf));
}

test "ssePull: event larger than the buffer → err" {
    const Ctx = struct {
        fn next(_: *@This()) SsePull {
            return .{ .event = .{ .data = repeat("x", 200) } };
        }
    };
    var ctx = Ctx{};
    const r = Response.ssePull(Ctx, &ctx, Ctx.next);
    const ps = r.pull_streamer.?;
    var buf: [16]u8 = undefined; // far smaller than the 200-byte payload
    try testing.expectEqual(PullResult.err, ps.next(&buf));
}

test "writeHead chunked=true emits transfer-encoding chunked + keep-alive, no content-length" {
    var buf: [256]u8 = undefined;
    var w = Writer.fixed(&buf);
    const r = Response{ .content_type = "text/plain" };
    try r.writeHead(&w, true);
    const out = w.buffered();
    try testing.expect(std.mem.indexOf(u8, out, "transfer-encoding: chunked\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, out, "connection: keep-alive\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, out, "content-length") == null);
}

test "writeHead chunked=false emits connection close" {
    var buf: [256]u8 = undefined;
    var w = Writer.fixed(&buf);
    const r = Response{ .content_type = "text/plain" };
    try r.writeHead(&w, false);
    const out = w.buffered();
    try testing.expect(std.mem.indexOf(u8, out, "connection: close\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, out, "transfer-encoding") == null);
}

test "withCookie appends a set-cookie header before connection" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var buf: [256]u8 = undefined;
    const r = try Response.text("hi").withCookie(arena.allocator(), .{
        .name = "sid",
        .value = "abc",
        .path = "/",
        .http_only = true,
    });
    const out = serialize(&buf, r);
    const sc_at = std.mem.indexOf(u8, out, "set-cookie: sid=abc; Path=/; HttpOnly\r\n").?;
    const conn_at = std.mem.indexOf(u8, out, "connection: close\r\n").?;
    try testing.expect(sc_at < conn_at);
    try testing.expect(std.mem.endsWith(u8, out, "hi"));
}

test "two withCookie calls emit two set-cookie lines in order" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var buf: [256]u8 = undefined;
    const r = try (try Response.text("x").withCookie(a, .{ .name = "a", .value = "1" }))
        .withCookie(a, .{ .name = "b", .value = "2" });
    const out = serialize(&buf, r);
    const a_at = std.mem.indexOf(u8, out, "set-cookie: a=1\r\n").?;
    const b_at = std.mem.indexOf(u8, out, "set-cookie: b=2\r\n").?;
    try testing.expect(a_at < b_at);
}

test "expireCookie emits empty value with Max-Age=0" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var buf: [256]u8 = undefined;
    const r = try Response.text("bye").expireCookie(arena.allocator(), "sid", "/");
    const out = serialize(&buf, r);
    try testing.expect(std.mem.indexOf(u8, out, "set-cookie: sid=; Max-Age=0; Path=/\r\n") != null);
}

test "plan: R1 table" {
    const Ctx = struct {
        fn next(_: *@This(), _: []u8) PullResult {
            return .done;
        }
        fn push(_: *const @This(), _: *Writer) anyerror!void {}
    };
    var ctx = Ctx{};
    const pulled = Response.streamPull(Ctx, &ctx, Ctx.next, "text/plain");
    const pushed = Response.stream(Ctx, &ctx, Ctx.push, "text/plain");
    const body5 = Response.text("hello");
    var r204 = Response.fromStatus(.no_content);
    r204.body = "ignored";
    var r304 = try Response.fromStatus(.not_modified).withHeader(testing.allocator, "etag", "\"x\"");
    defer testing.allocator.free(r304.headers);
    r304.body = "";
    const Row = struct { resp: Response, method: Method, minor: u8, persistent: bool, want: Plan };
    const rows = [_]Row{
        // rule 1: 1xx / 204 / 304, regardless of method, stream or persistence
        .{ .resp = r204, .method = .GET, .minor = 1, .persistent = true, .want = .{ .mode = .none, .content_length = null, .write_body = false, .run_producer = false, .content_type = false, .keep_alive = true } },
        .{ .resp = r304, .method = .GET, .minor = 1, .persistent = false, .want = .{ .mode = .none, .content_length = null, .write_body = false, .run_producer = false, .content_type = false, .keep_alive = false } },
        .{ .resp = Response.fromStatus(.@"continue"), .method = .POST, .minor = 1, .persistent = true, .want = .{ .mode = .none, .content_length = null, .write_body = false, .run_producer = false, .content_type = false, .keep_alive = true } },
        .{ .resp = blk: {
            var p = pulled;
            p.status = .no_content;
            break :blk p;
        }, .method = .GET, .minor = 1, .persistent = true, .want = .{ .mode = .none, .content_length = null, .write_body = false, .run_producer = false, .content_type = false, .keep_alive = true } },
        .{ .resp = r204, .method = .HEAD, .minor = 1, .persistent = true, .want = .{ .mode = .none, .content_length = null, .write_body = false, .run_producer = false, .content_type = false, .keep_alive = true } },
        // rule 2: HEAD buffered keeps content-length; HEAD streamed has none
        .{ .resp = body5, .method = .HEAD, .minor = 1, .persistent = true, .want = .{ .mode = .none, .content_length = 5, .write_body = false, .run_producer = false, .content_type = true, .keep_alive = true } },
        .{ .resp = pulled, .method = .HEAD, .minor = 1, .persistent = true, .want = .{ .mode = .none, .content_length = null, .write_body = false, .run_producer = false, .content_type = true, .keep_alive = true } },
        .{ .resp = pushed, .method = .HEAD, .minor = 0, .persistent = false, .want = .{ .mode = .none, .content_length = null, .write_body = false, .run_producer = false, .content_type = true, .keep_alive = false } },
        // rule 3: streamed + persistent + HTTP/1.1 → chunked
        .{ .resp = pulled, .method = .GET, .minor = 1, .persistent = true, .want = .{ .mode = .chunked, .content_length = null, .write_body = true, .run_producer = true, .content_type = true, .keep_alive = true } },
        .{ .resp = pushed, .method = .GET, .minor = 1, .persistent = true, .want = .{ .mode = .chunked, .content_length = null, .write_body = true, .run_producer = true, .content_type = true, .keep_alive = true } },
        // rule 4: streamed otherwise → close-delimited (incl. HTTP/1.0 keep-alive)
        .{ .resp = pulled, .method = .GET, .minor = 0, .persistent = true, .want = .{ .mode = .close_delimited, .content_length = null, .write_body = true, .run_producer = true, .content_type = true, .keep_alive = false } },
        .{ .resp = pushed, .method = .GET, .minor = 1, .persistent = false, .want = .{ .mode = .close_delimited, .content_length = null, .write_body = true, .run_producer = true, .content_type = true, .keep_alive = false } },
        // rule 5: buffered → content-length
        .{ .resp = body5, .method = .GET, .minor = 1, .persistent = true, .want = .{ .mode = .length, .content_length = 5, .write_body = true, .run_producer = false, .content_type = true, .keep_alive = true } },
        .{ .resp = body5, .method = .POST, .minor = 0, .persistent = false, .want = .{ .mode = .length, .content_length = 5, .write_body = true, .run_producer = false, .content_type = true, .keep_alive = false } },
        .{ .resp = Response.fromStatus(.not_found), .method = .GET, .minor = 1, .persistent = true, .want = .{ .mode = .length, .content_length = 0, .write_body = true, .run_producer = false, .content_type = true, .keep_alive = true } },
    };
    for (rows) |row| {
        try testing.expectEqual(row.want, plan(row.resp, row.method, row.minor, row.persistent));
    }
}

test "writesBody: false for 1xx/204/304 and HEAD" {
    try testing.expect(writesBody(.ok, .GET));
    try testing.expect(writesBody(.not_found, .POST));
    try testing.expect(!writesBody(.ok, .HEAD));
    try testing.expect(!writesBody(.no_content, .GET));
    try testing.expect(!writesBody(.not_modified, .GET));
    try testing.expect(!writesBody(.@"continue", .GET));
    try testing.expect(!writesBody(.switching_protocols, .GET));
}

test "DateCache: IMF-fixdate table" {
    var dc = DateCache{};
    try testing.expectEqualStrings("Thu, 01 Jan 1970 00:00:00 GMT", dc.get(0));
    try testing.expectEqualStrings("Fri, 11 Dec 2026 06:44:20 GMT", dc.get(1796971460));
    try testing.expectEqualStrings("Tue, 29 Feb 2028 12:00:00 GMT", dc.get(1835438400));
    // Cached: the same second returns the same bytes without reformatting.
    const a = dc.get(1835438400);
    try testing.expectEqual(@as(i64, 1835438400), dc.sec);
    try testing.expectEqualStrings("Tue, 29 Feb 2028 12:00:00 GMT", a);
    try testing.expectEqualStrings("Thu, 01 Jan 1970 00:00:00 GMT", dc.get(-5)); // clamps
    try testing.expectEqualStrings("Fri, 31 Dec 9999 23:59:59 GMT", dc.get(253402300799));
    try testing.expectEqualStrings("Fri, 31 Dec 9999 23:59:59 GMT", dc.get(std.math.maxInt(i64)));
    try testing.expectEqualStrings("Thu, 01 Jan 1970 00:00:00 GMT", dc.get(std.math.minInt(i64)));
}

fn planned(buf: []u8, r: Response, p: Plan, date: []const u8) []const u8 {
    var w = Writer.fixed(buf);
    r.writeHeadPlanned(&w, p, date) catch unreachable;
    return w.buffered();
}

test "writeHeadPlanned: 304 keeps etag/vary, drops length/type, adds date" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const r = try (try Response.fromStatus(.not_modified).withHeader(a, "etag", "\"v1\"")).withHeader(a, "vary", "origin");
    var buf: [512]u8 = undefined;
    const out = planned(&buf, r, plan(r, .GET, 1, true), "Thu, 01 Jan 1970 00:00:00 GMT");
    try testing.expectEqualStrings("HTTP/1.1 304 Not Modified\r\n" ++
        "etag: \"v1\"\r\n" ++
        "vary: origin\r\n" ++
        "date: Thu, 01 Jan 1970 00:00:00 GMT\r\n" ++
        "connection: keep-alive\r\n\r\n", out);
}

test "writeHeadPlanned: HEAD buffered, chunked stream, close-delimited, handler date" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var buf: [512]u8 = undefined;
    const body = Response.text("hello");
    try testing.expectEqualStrings("HTTP/1.1 200 OK\r\n" ++
        "content-length: 5\r\n" ++
        "content-type: text/plain; charset=utf-8\r\n" ++
        "date: D\r\n" ++
        "connection: close\r\n\r\n", planned(&buf, body, plan(body, .HEAD, 1, false), "D"));
    const chunked_plan = Plan{ .mode = .chunked, .content_length = null, .write_body = true, .run_producer = true, .content_type = true, .keep_alive = true };
    const out = planned(&buf, Response{ .content_type = "text/plain" }, chunked_plan, "D");
    try testing.expectEqualStrings("HTTP/1.1 200 OK\r\n" ++
        "transfer-encoding: chunked\r\n" ++
        "content-type: text/plain\r\n" ++
        "date: D\r\n" ++
        "connection: keep-alive\r\n\r\n", out);
    const cd_plan = Plan{ .mode = .close_delimited, .content_length = null, .write_body = true, .run_producer = true, .content_type = true, .keep_alive = false };
    const out2 = planned(&buf, Response{ .content_type = "text/plain" }, cd_plan, "");
    try testing.expect(std.mem.indexOf(u8, out2, "transfer-encoding") == null);
    try testing.expect(std.mem.indexOf(u8, out2, "content-length") == null);
    try testing.expect(std.mem.indexOf(u8, out2, "date:") == null); // empty date → none
    try testing.expect(std.mem.endsWith(u8, out2, "connection: close\r\n\r\n"));
    // A handler-set Date (any case) is the only one sent.
    const own = try body.withHeader(a, "Date", "Mon, 01 Jan 2024 00:00:00 GMT");
    const out3 = planned(&buf, own, plan(own, .GET, 1, true), "Thu, 01 Jan 1970 00:00:00 GMT");
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, out3, "ate: "));
    try testing.expect(std.mem.indexOf(u8, out3, "Date: Mon, 01 Jan 2024 00:00:00 GMT\r\n") != null);
}

test "writeHeadPlanned: handler-set framing headers are dropped, content-type is sent once" {
    const Ctx = struct {
        fn next(_: *@This(), _: []u8) PullResult {
            return .done;
        }
    };
    var ctx = Ctx{};
    const set = [_]Header{
        .{ .name = "Content-Length", .value = "99" },
        .{ .name = "X-A", .value = "1" },
        .{ .name = "Content-Type", .value = "text/csv" },
        .{ .name = "Transfer-Encoding", .value = "gzip" },
        .{ .name = "content-type", .value = "text/second" },
        .{ .name = "content-length", .value = "98" },
    };
    const Row = struct { status: Status = .ok, stream: bool = false, method: Method = .GET, want: []const u8 };
    const rows = [_]Row{
        .{ .want = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\ncontent-type: text/csv\r\nX-A: 1\r\nconnection: keep-alive\r\n\r\n" },
        .{ .method = .HEAD, .want = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\ncontent-type: text/csv\r\nX-A: 1\r\nconnection: keep-alive\r\n\r\n" },
        .{ .status = .no_content, .want = "HTTP/1.1 204 No Content\r\nX-A: 1\r\nconnection: keep-alive\r\n\r\n" },
        .{ .status = .not_modified, .want = "HTTP/1.1 304 Not Modified\r\nX-A: 1\r\nconnection: keep-alive\r\n\r\n" },
        .{ .stream = true, .want = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ncontent-type: text/csv\r\nX-A: 1\r\nconnection: keep-alive\r\n\r\n" },
        .{ .stream = true, .method = .HEAD, .want = "HTTP/1.1 200 OK\r\ncontent-type: text/csv\r\nX-A: 1\r\nconnection: keep-alive\r\n\r\n" },
    };
    for (rows) |row| {
        var r = if (row.stream) Response.streamPull(Ctx, &ctx, Ctx.next, "text/plain") else Response.text("hello");
        r.status = row.status;
        r.headers = &set;
        var buf: [512]u8 = undefined;
        try testing.expectEqualStrings(row.want, planned(&buf, r, plan(r, row.method, 1, true), ""));
    }
}
