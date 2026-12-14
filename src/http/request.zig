//! Request: a parsed HTTP/1.1 request head plus body, expressed entirely as
//! `[]const u8` views into a caller-owned read buffer. Nothing here owns memory;
//! every slice aliases the buffer the bytes were read into (zero-copy). Slices
//! are valid only for the lifetime of that buffer (i.e. the request).

const std = @import("std");
const syntax = @import("syntax.zig");
const Cleanup = @import("cleanup.zig").Cleanup;

pub const Method = enum {
    GET,
    HEAD,
    POST,
    PUT,
    DELETE,
    CONNECT,
    OPTIONS,
    TRACE,
    PATCH,

    pub fn parse(token: []const u8) ?Method {
        return std.meta.stringToEnum(Method, token);
    }
};

pub const Header = struct {
    name: []const u8,
    value: []const u8,
};

/// How a request body is delimited (RFC 9112 §6.3). Decided once, by
/// `framingFrom` during `parser.parseHead`; both server backends read the
/// body only according to this value.
pub const Framing = union(enum) {
    /// No Content-Length and no Transfer-Encoding: the body is empty, for every
    /// method.
    none,
    /// A single, valid Content-Length.
    length: usize,
    /// Transfer-Encoding whose only (and final) coding is `chunked`.
    chunked,
};

/// Framing failures. Both are request-caused and terminal for the connection.
pub const FramingError = error{
    /// Ambiguous or invalid framing → 400: a bad or repeated Content-Length,
    /// CL together with TE, repeated TE, TE in HTTP/1.0, a coding name that is
    /// not a token, or a TE list whose final coding is not `chunked`
    /// (RFC 9112 §6.3 rules 3-5).
    InvalidFraming,
    /// TE ends in `chunked` but lists another coding before it → 501
    /// (RFC 9112 §6.1: zax decodes no transfer-coding other than chunked).
    UnknownTransferCoding,
};

/// Every field line of one framing header (Content-Length or
/// Transfer-Encoding): how many there were, and the first one's value.
pub const FieldSummary = struct {
    count: usize = 0,
    first: []const u8 = "",

    pub fn add(self: *FieldSummary, value: []const u8) void {
        if (self.count == 0) self.first = value;
        self.count += 1;
    }
};

/// The single body-framing decision (R10-R12). `cl`/`te` summarize every
/// Content-Length / Transfer-Encoding field line. Any doubt is an error, never
/// "no body": ignoring a framing header is what lets a smuggled request
/// through.
pub fn framingFrom(cl: FieldSummary, te: FieldSummary, version_minor: u8) FramingError!Framing {
    if (te.count > 0) {
        // RFC 9112 §6.1: TE in an HTTP/1.0 request is faulty framing.
        if (version_minor == 0) return error.InvalidFraming;
        // RFC 9112 §6.3 rule 3: CL with TE is a smuggling vector; so is a
        // repeated TE field (two parsers may read different lines).
        if (cl.count > 0 or te.count > 1) return error.InvalidFraming;
        try checkTransferCodings(te.first);
        return .chunked;
    }
    if (cl.count > 1) return error.InvalidFraming;
    if (cl.count == 1) {
        // 1*DIGIT only: no sign, no "_", no list ("5, 5"), no overflow.
        const n = syntax.parseDecimal(std.mem.trim(u8, cl.first, " \t")) orelse
            return error.InvalidFraming;
        return .{ .length = n };
    }
    return .none;
}

/// `framingFrom` over a header list (scans every field line). Public so
/// callers and tests can recompute the decision `parseHead` made.
pub fn framingOf(headers: []const Header, version_minor: u8) FramingError!Framing {
    var cl: FieldSummary = .{};
    var te: FieldSummary = .{};
    for (headers) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, "content-length")) {
            cl.add(h.value);
        } else if (std.ascii.eqlIgnoreCase(h.name, "transfer-encoding")) {
            te.add(h.value);
        }
    }
    return framingFrom(cl, te, version_minor);
}

/// Transfer-Encoding list rules (R11): codings are compared
/// case-insensitively, empty list elements are ignored (RFC 9110 §5.6.1), at
/// least one coding is required, every coding name (the part before any ';')
/// must be a token, the final coding must be `chunked` and `chunked` may
/// appear only once (RFC 9112 §6.3 rule 4). Any other coding before it is
/// unsupported (501).
fn checkTransferCodings(value: []const u8) FramingError!void {
    var n: usize = 0;
    var n_chunked: usize = 0;
    var last: []const u8 = "";
    var it = std.mem.splitScalar(u8, value, ',');
    while (it.next()) |raw| {
        const coding = std.mem.trim(u8, raw, " \t");
        if (coding.len == 0) continue;
        const name_end = std.mem.indexOfScalar(u8, coding, ';') orelse coding.len;
        if (!syntax.isToken(std.mem.trim(u8, coding[0..name_end], " \t"))) return error.InvalidFraming;
        n += 1;
        if (std.ascii.eqlIgnoreCase(coding, "chunked")) n_chunked += 1;
        last = coding;
    }
    if (n == 0) return error.InvalidFraming;
    if (!std.ascii.eqlIgnoreCase(last, "chunked") or n_chunked != 1) return error.InvalidFraming;
    if (n > 1) return error.UnknownTransferCoding;
}

/// The last non-empty coding in a Transfer-Encoding value, or "".
fn lastCoding(value: []const u8) []const u8 {
    var last: []const u8 = "";
    var it = std.mem.splitScalar(u8, value, ',');
    while (it.next()) |raw| {
        const coding = std.mem.trim(u8, raw, " \t");
        if (coding.len != 0) last = coding;
    }
    return last;
}

/// Maximum header fields captured per request. Excess headers are a parse error
/// rather than a silent truncation.
pub const max_headers = 64;

/// Iterator over the values of every field line named `name` (ASCII
/// case-insensitive), in order.
pub const HeaderValues = struct {
    headers: []const Header,
    name: []const u8,
    index: usize = 0,

    pub fn next(self: *HeaderValues) ?[]const u8 {
        while (self.index < self.headers.len) {
            const h = self.headers[self.index];
            self.index += 1;
            if (std.ascii.eqlIgnoreCase(h.name, self.name)) return h.value;
        }
        return null;
    }
};

/// Every value of `name` in `headers`, joined with ", " (RFC 9110 §5.3). Null
/// when absent; a single line is returned as stored, without allocating.
pub fn combineValues(arena: std.mem.Allocator, headers: []const Header, name: []const u8) error{OutOfMemory}!?[]const u8 {
    var it = HeaderValues{ .headers = headers, .name = name };
    const first = it.next() orelse return null;
    const second = it.next() orelse return first;
    var out: std.ArrayListUnmanaged(u8) = .empty;
    try out.appendSlice(arena, first);
    var value: ?[]const u8 = second;
    while (value) |v| : (value = it.next()) {
        try out.appendSlice(arena, ", ");
        try out.appendSlice(arena, v);
    }
    return out.items;
}

pub const Request = struct {
    method: Method,
    /// Raw request target as received, e.g. "/users/42?active=true", or a full
    /// URL ("http://host/users/42"). Protect routes with route or group
    /// middleware, which runs on the matched route; do not rely on comparing
    /// `target` or `path` in global middleware. `path` is as received, and the
    /// router ignores one trailing slash ("/admin/" matches "/admin"); other empty
    /// segments ("//admin") match no static or param route.
    target: []const u8,
    /// Path portion of `target` (before '?'). Slice into the buffer, or a static
    /// "/" or "*" for an absolute-form target with an empty path.
    path: []const u8,
    /// Query portion of `target` (after '?'), empty if none. Slice into buffer.
    query: []const u8,
    /// HTTP major version: 1, or 2 (then the minor version is 0).
    version_major: u8 = 1,
    /// HTTP minor version (1 for HTTP/1.1, 0 for HTTP/1.0).
    version_minor: u8,
    /// Header fields in order. For an absolute-form target, the `Host` entry
    /// holds the target's authority (RFC 9112 §3.2.2).
    headers: []const Header,
    /// Request body. May be empty. Slice into the buffer; only valid once the
    /// full body has been read into it.
    body: []const u8,
    /// Work the server does when this request is over (e.g. close a file that was
    /// being sent). Null when the request does not come from a server.
    cleanup: ?*Cleanup = null,

    /// Case-insensitive header lookup. Returns the first matching value.
    pub fn header(self: *const Request, name: []const u8) ?[]const u8 {
        for (self.headers) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
        }
        return null;
    }

    /// Iterator over every value of `name` (case-insensitive), in order.
    pub fn headerValues(self: *const Request, name: []const u8) HeaderValues {
        return .{ .headers = self.headers, .name = name };
    }

    /// Whether the comma-separated list in any `name` line holds `token`
    /// (case-insensitive, OWS trimmed).
    pub fn headerHasToken(self: *const Request, name: []const u8, token: []const u8) bool {
        var it = self.headerValues(name);
        while (it.next()) |v| if (hasToken(v, token)) return true;
        return false;
    }

    /// All `name` lines joined with ", "; null when absent. A single line is
    /// returned as stored, without allocating.
    pub fn headerCombined(self: *const Request, arena: std.mem.Allocator, name: []const u8) error{OutOfMemory}!?[]const u8 {
        return combineValues(arena, self.headers, name);
    }

    /// The Content-Length value when there is exactly one Content-Length
    /// field and it is 1*DIGIT (no sign, separators or list); null otherwise.
    /// The server does not use this: it reads the body by `Parsed.framing`.
    pub fn contentLength(self: *const Request) ?usize {
        var cl: FieldSummary = .{};
        for (self.headers) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "content-length")) cl.add(h.value);
        }
        if (cl.count != 1) return null;
        return syntax.parseDecimal(std.mem.trim(u8, cl.first, " \t"));
    }

    /// Whether the connection should be kept alive after this request.
    /// `close` on any Connection line wins, then `keep-alive` on any line; with
    /// neither, HTTP/1.1 defaults to keep-alive and HTTP/1.0 to close.
    pub fn isPersistent(self: *const Request) bool {
        var keep_alive = self.version_minor >= 1;
        var it = self.headerValues("connection");
        while (it.next()) |v| {
            if (hasToken(v, "close")) return false;
            if (hasToken(v, "keep-alive")) keep_alive = true;
        }
        return keep_alive;
    }

    /// True when the request's framing headers are ambiguous (RFC 7230 §3.3.3) —
    /// an HTTP request-smuggling vector — and the request must be rejected (400):
    ///   - both Transfer-Encoding and Content-Length present, or
    ///   - more than one Content-Length header, or
    ///   - more than one Transfer-Encoding header.
    /// Scans all headers because `header()` only returns the first of a duplicate.
    pub fn hasFramingConflict(self: *const Request) bool {
        var n_cl: usize = 0;
        var n_te: usize = 0;
        for (self.headers) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "content-length")) {
                n_cl += 1;
            } else if (std.ascii.eqlIgnoreCase(h.name, "transfer-encoding")) {
                n_te += 1;
            }
        }
        if (n_cl > 1) return true;
        if (n_te > 1) return true;
        return n_cl >= 1 and n_te >= 1;
    }

    /// Whether the last non-empty coding of the first Transfer-Encoding field
    /// is `chunked`. The server does not use this: it reads the body by
    /// `Parsed.framing`, which also rejects the cases this tolerates
    /// (repeated TE, other codings before chunked).
    pub fn isChunked(self: *const Request) bool {
        const te = self.header("transfer-encoding") orelse return false;
        return std.ascii.eqlIgnoreCase(lastCoding(te), "chunked");
    }
};

/// What the server must do about a request's `Expect` field (R4).
pub const ExpectAction = enum {
    /// Nothing: no Expect, HTTP/1.0, or 100-continue with no body to wait for.
    none,
    /// Write `HTTP/1.1 100 Continue` once before waiting for body bytes.
    send_continue,
    /// Answer 417 Expectation Failed and close, without reading the body.
    reject_417,
};

/// R4 (RFC 9110 §10.1.1). `body_complete` is the caller's knowledge that the
/// whole body is already buffered (`buffered >= n` for `.length = n`; the
/// first chunked decode returning `.done` for `.chunked`). HTTP/1.0 requests
/// and requests without `Expect` get `.none`; `100-continue` (ASCII
/// case-insensitive, OWS trimmed) gets `.send_continue` only while a body is
/// expected and not yet buffered; any other value, or more than one Expect
/// field, gets `.reject_417`.
pub fn expectAction(req: *const Request, framing: Framing, body_complete: bool) ExpectAction {
    if (req.version_major == 1 and req.version_minor == 0) return .none;
    var count: usize = 0;
    var value: []const u8 = "";
    for (req.headers) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, "expect")) {
            if (count == 0) value = h.value;
            count += 1;
        }
    }
    if (count == 0) return .none;
    if (count > 1) return .reject_417;
    if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, value, " \t"), "100-continue")) return .reject_417;
    if (framing == .none or body_complete) return .none;
    return .send_continue;
}

/// Case-insensitive membership test over a comma-separated header value.
fn hasToken(value: []const u8, token: []const u8) bool {
    var it = std.mem.splitScalar(u8, value, ',');
    while (it.next()) |t| {
        if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, t, " \t"), token)) return true;
    }
    return false;
}

const testing = std.testing;

fn reqWith(version_minor: u8, headers: []const Header) Request {
    return .{
        .method = .GET,
        .target = "/",
        .path = "/",
        .query = "",
        .version_minor = version_minor,
        .headers = headers,
        .body = "",
    };
}

test "isPersistent honors version defaults and Connection header" {
    // HTTP/1.1 default keep-alive; HTTP/1.0 default close.
    try testing.expect(reqWith(1, &.{}).isPersistent());
    try testing.expect(!reqWith(0, &.{}).isPersistent());
    // Explicit override either way, case-insensitive, token in a list.
    try testing.expect(!reqWith(1, &.{.{ .name = "Connection", .value = "close" }}).isPersistent());
    try testing.expect(reqWith(0, &.{.{ .name = "connection", .value = "keep-alive" }}).isPersistent());
    try testing.expect(!reqWith(1, &.{.{ .name = "Connection", .value = "Keep-Alive, Close" }}).isPersistent());
}

test "isPersistent reads every Connection line; close wins in any order" {
    const ka = Header{ .name = "Connection", .value = "keep-alive" };
    const cl = Header{ .name = "connection", .value = "close" };
    const other = Header{ .name = "Connection", .value = "x-hop" };
    for ([_]u8{ 0, 1 }) |minor| {
        try testing.expect(!reqWith(minor, &.{ ka, cl }).isPersistent());
        try testing.expect(!reqWith(minor, &.{ cl, ka }).isPersistent());
        try testing.expect(!reqWith(minor, &.{ other, cl }).isPersistent());
        try testing.expect(reqWith(minor, &.{ other, ka }).isPersistent());
        try testing.expectEqual(minor == 1, reqWith(minor, &.{ other, other }).isPersistent());
    }
}

test "headerValues / headerHasToken / headerCombined: 0, 1 and 3 lines" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const r = reqWith(1, &.{
        .{ .name = "X-L", .value = "a, B" },
        .{ .name = "Host", .value = "h" },
        .{ .name = "x-l", .value = "" },
        .{ .name = "X-l", .value = "\tc d , e" },
    });
    // Absent.
    var none = r.headerValues("x-missing");
    try testing.expectEqual(@as(?[]const u8, null), none.next());
    try testing.expect(!r.headerHasToken("x-missing", "a"));
    try testing.expectEqual(@as(?[]const u8, null), try r.headerCombined(testing.failing_allocator, "x-missing"));
    // One line: borrowed, no allocation.
    const host = (try r.headerCombined(testing.failing_allocator, "HOST")).?;
    try testing.expectEqual(r.headers[1].value.ptr, host.ptr);
    try testing.expectEqual(r.headers[1].value.len, host.len);
    // Three lines, in order.
    var it = r.headerValues("x-l");
    try testing.expectEqualStrings("a, B", it.next().?);
    try testing.expectEqualStrings("", it.next().?);
    try testing.expectEqualStrings("\tc d , e", it.next().?);
    try testing.expectEqual(@as(?[]const u8, null), it.next());
    try testing.expectEqualStrings("a, B, , \tc d , e", (try r.headerCombined(arena.allocator(), "X-L")).?);
    try testing.expectError(error.OutOfMemory, r.headerCombined(testing.failing_allocator, "x-l"));
    for ([_][]const u8{ "a", "b", "C D", "E" }) |t| try testing.expect(r.headerHasToken("X-L", t));
    for ([_][]const u8{ "c", "a, B", "ab" }) |t| try testing.expect(!r.headerHasToken("X-L", t));
    // The first line still wins for header().
    try testing.expectEqualStrings("a, B", r.header("x-l").?);
}

test "isChunked detects chunked transfer-encoding" {
    try testing.expect(reqWith(1, &.{.{ .name = "Transfer-Encoding", .value = "chunked" }}).isChunked());
    try testing.expect(reqWith(1, &.{.{ .name = "transfer-encoding", .value = "gzip, chunked" }}).isChunked());
    try testing.expect(!reqWith(1, &.{.{ .name = "Transfer-Encoding", .value = "gzip" }}).isChunked());
    try testing.expect(!reqWith(1, &.{}).isChunked());
    // Strict: chunked must be the LAST coding.
    try testing.expect(!reqWith(1, &.{.{ .name = "Transfer-Encoding", .value = "chunked, gzip" }}).isChunked());
    try testing.expect(!reqWith(1, &.{.{ .name = "Transfer-Encoding", .value = "xchunked" }}).isChunked());
    try testing.expect(reqWith(1, &.{.{ .name = "Transfer-Encoding", .value = "Chunked ," }}).isChunked());
}

test "contentLength: exactly one 1*DIGIT field, else null" {
    try testing.expectEqual(@as(?usize, 5), reqWith(1, &.{.{ .name = "Content-Length", .value = "5" }}).contentLength());
    try testing.expectEqual(@as(?usize, 0), reqWith(1, &.{.{ .name = "content-length", .value = " 0 " }}).contentLength());
    try testing.expectEqual(@as(?usize, null), reqWith(1, &.{}).contentLength());
    for ([_][]const u8{ "+5", "1_0", "-1", "", "abc", "5, 5", "99999999999999999999999" }) |v| {
        try testing.expectEqual(@as(?usize, null), reqWith(1, &.{.{ .name = "Content-Length", .value = v }}).contentLength());
    }
    try testing.expectEqual(@as(?usize, null), reqWith(1, &.{
        .{ .name = "Content-Length", .value = "5" },
        .{ .name = "Content-Length", .value = "5" },
    }).contentLength());
}

test "framingOf: R10-R12 truth table" {
    const H = Header;
    const E = FramingError;
    const Row = struct { vm: u8, hs: []const H, want: E!Framing };
    const rows = [_]Row{
        // No framing headers → no body, for every method.
        .{ .vm = 1, .hs = &.{}, .want = .none },
        .{ .vm = 0, .hs = &.{.{ .name = "Host", .value = "x" }}, .want = .none },
        // Content-Length (R10).
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "5" }}, .want = .{ .length = 5 } },
        .{ .vm = 0, .hs = &.{.{ .name = "content-length", .value = "0" }}, .want = .{ .length = 0 } },
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "abc" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "+5" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "1_0" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "-1" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "5, 5" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Content-Length", .value = "99999999999999999999999" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{ .{ .name = "Content-Length", .value = "5" }, .{ .name = "content-length", .value = "5" } }, .want = error.InvalidFraming },
        // Transfer-Encoding (R11), in check order.
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "chunked" }}, .want = .chunked },
        .{ .vm = 1, .hs = &.{.{ .name = "transfer-encoding", .value = "CHUNKED" }}, .want = .chunked },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "chunked," }}, .want = .chunked },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = " , chunked" }}, .want = .chunked },
        .{ .vm = 0, .hs = &.{.{ .name = "Transfer-Encoding", .value = "chunked" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{ .{ .name = "Content-Length", .value = "5" }, .{ .name = "Transfer-Encoding", .value = "chunked" } }, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{ .{ .name = "Transfer-Encoding", .value = "chunked" }, .{ .name = "Transfer-Encoding", .value = "chunked" } }, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = " , " }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "gzip" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "xchunked" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "chunked, gzip" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "chunked, chunked" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "gzip, chunked" }}, .want = error.UnknownTransferCoding },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "identity, chunked" }}, .want = error.UnknownTransferCoding },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "gzip ;q=1, chunked" }}, .want = error.UnknownTransferCoding },
        // A coding name that is not a token is malformed, not unsupported.
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "g@zip, chunked" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = "gz ip, chunked" }}, .want = error.InvalidFraming },
        .{ .vm = 1, .hs = &.{.{ .name = "Transfer-Encoding", .value = ";q=1, chunked" }}, .want = error.InvalidFraming },
    };
    for (rows) |row| {
        const got = framingOf(row.hs, row.vm);
        if (row.want) |want| {
            try testing.expectEqual(want, try got);
        } else |want_err| {
            try testing.expectError(want_err, got);
        }
    }
}

test "hasFramingConflict detects smuggling framing" {
    const mk = struct {
        fn req(hs: []const Header) Request {
            return .{ .method = .POST, .target = "/", .path = "/", .query = "", .version_minor = 1, .headers = hs, .body = "" };
        }
    };
    // CL + TE → conflict
    try std.testing.expect(mk.req(&.{
        .{ .name = "Content-Length", .value = "5" },
        .{ .name = "Transfer-Encoding", .value = "chunked" },
    }).hasFramingConflict());
    // duplicate Content-Length → conflict
    try std.testing.expect(mk.req(&.{
        .{ .name = "content-length", .value = "5" },
        .{ .name = "Content-Length", .value = "5" },
    }).hasFramingConflict());
    // multiple Transfer-Encoding → conflict
    try std.testing.expect(mk.req(&.{
        .{ .name = "transfer-encoding", .value = "gzip" },
        .{ .name = "transfer-encoding", .value = "chunked" },
    }).hasFramingConflict());
    // CL only → ok
    try std.testing.expect(!mk.req(&.{.{ .name = "Content-Length", .value = "5" }}).hasFramingConflict());
    // TE chunked only → ok
    try std.testing.expect(!mk.req(&.{.{ .name = "Transfer-Encoding", .value = "chunked" }}).hasFramingConflict());
    // single TE with coding list, no CL → ok
    try std.testing.expect(!mk.req(&.{.{ .name = "Transfer-Encoding", .value = "gzip, chunked" }}).hasFramingConflict());
    // no framing headers → ok
    try std.testing.expect(!mk.req(&.{.{ .name = "Host", .value = "x" }}).hasFramingConflict());
}

test "expectAction: R4 table" {
    const Row = struct { minor: u8, headers: []const Header, framing: Framing, complete: bool, want: ExpectAction };
    const e100: []const Header = &.{.{ .name = "Expect", .value = "100-continue" }};
    const rows = [_]Row{
        .{ .minor = 1, .headers = &.{}, .framing = .{ .length = 5 }, .complete = false, .want = .none },
        .{ .minor = 1, .headers = e100, .framing = .{ .length = 5 }, .complete = false, .want = .send_continue },
        .{ .minor = 1, .headers = e100, .framing = .chunked, .complete = false, .want = .send_continue },
        .{ .minor = 1, .headers = e100, .framing = .{ .length = 5 }, .complete = true, .want = .none },
        .{ .minor = 1, .headers = e100, .framing = .chunked, .complete = true, .want = .none },
        .{ .minor = 1, .headers = e100, .framing = .none, .complete = false, .want = .none },
        .{ .minor = 1, .headers = &.{.{ .name = "expect", .value = " 100-CONTINUE\t" }}, .framing = .{ .length = 1 }, .complete = false, .want = .send_continue },
        .{ .minor = 1, .headers = &.{.{ .name = "Expect", .value = "foo" }}, .framing = .{ .length = 1 }, .complete = false, .want = .reject_417 },
        .{ .minor = 1, .headers = &.{.{ .name = "Expect", .value = "foo" }}, .framing = .none, .complete = true, .want = .reject_417 },
        .{ .minor = 1, .headers = &.{.{ .name = "Expect", .value = "100-continue, foo" }}, .framing = .{ .length = 1 }, .complete = false, .want = .reject_417 },
        .{ .minor = 1, .headers = &.{ .{ .name = "Expect", .value = "100-continue" }, .{ .name = "expect", .value = "100-continue" } }, .framing = .{ .length = 1 }, .complete = false, .want = .reject_417 },
        .{ .minor = 0, .headers = e100, .framing = .{ .length = 5 }, .complete = false, .want = .none },
        .{ .minor = 0, .headers = &.{.{ .name = "Expect", .value = "foo" }}, .framing = .none, .complete = false, .want = .none },
    };
    for (rows) |row| {
        const r = reqWith(row.minor, row.headers);
        try testing.expectEqual(row.want, expectAction(&r, row.framing, row.complete));
    }
}
