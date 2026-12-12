//! Zero-copy, strict HTTP/1.1 request-head parser (RFC 9112 §2-§6, RFC 9110
//! §5). Operates on a single contiguous byte buffer and returns a `Request` whose
//! every field is a slice into that buffer (or a static literal, for the empty
//! path of an absolute-form target). No allocation, no copies.
//!
//! Strictness is a security property: two HTTP implementations that frame
//! the same bytes differently can be made to disagree about where a request
//! ends (request smuggling / desync). So every ambiguity is an error, mapped
//! to one status by `statusFor`, and the body framing is decided once, here
//! (`Parsed.framing`), for both server backends. The rules and their statuses
//! are listed in docs/http-parsing.md.

const std = @import("std");
const request = @import("request.zig");
const syntax = @import("syntax.zig");
const Status = @import("response.zig").Status;
const Request = request.Request;
const Header = request.Header;

pub const ParseError = error{
    /// Buffer does not yet contain a full header block (no CRLF CRLF). The
    /// caller should read more bytes and retry. Never a response.
    Incomplete,
    /// Request line is malformed: not exactly `method SP target SP version`,
    /// a method that is not a token, or a version that is not
    /// `HTTP/DIGIT.DIGIT`. → 400
    InvalidRequestLine,
    /// The method is a valid token but not one of the known methods. → 501
    UnknownMethod,
    /// A header line is malformed: no colon, a name that is not a token
    /// (including whitespace before the colon, and obs-fold continuation
    /// lines), or a value with bytes outside the field-value rule. → 400
    InvalidHeader,
    /// More than `request.max_headers` header fields, counting the Host added for
    /// an HTTP/1.0 absolute-form request without one. → 431
    TooManyHeaders,
    /// A well-formed version whose major is not 1 (e.g. HTTP/2.0). → 505
    UnsupportedVersion,
    /// Transfer-Encoding lists a coding other than the final `chunked`. → 501
    UnknownTransferCoding,
    /// The request line does not fit in the read buffer. Returned only by
    /// `headOverflowError`; the parser itself never knows the capacity. → 414
    UriTooLong,
    /// The request target has a CTL/SP/DEL byte, the wrong form for its
    /// method, or is an absolute-form URL that is not http(s) or has an
    /// invalid authority. → 400
    InvalidTarget,
    /// Missing (HTTP/1.1), repeated, or syntactically invalid Host. → 400
    InvalidHost,
    /// Invalid or ambiguous Content-Length / Transfer-Encoding framing. → 400
    InvalidFraming,
    /// A LF not preceded by CR, or a CR not followed by LF, in the head. → 400
    BareLineFeed,
};

/// The single place parse errors become statuses (both backends use it).
pub fn statusFor(e: ParseError) Status {
    return switch (e) {
        error.TooManyHeaders => .request_header_fields_too_large, // 431
        error.UriTooLong => .uri_too_long, // 414
        error.UnknownMethod, error.UnknownTransferCoding => .not_implemented, // 501
        error.UnsupportedVersion => .http_version_not_supported, // 505
        // Incomplete is never a response; listed so the switch stays exhaustive.
        error.Incomplete,
        error.InvalidRequestLine,
        error.InvalidHeader,
        error.InvalidTarget,
        error.InvalidHost,
        error.InvalidFraming,
        error.BareLineFeed,
        => .bad_request, // 400
    };
}

/// The error for a read buffer that filled before the head was complete:
/// `UriTooLong` (414) when the request line itself has not ended (no CRLF
/// after any skipped leading empty lines), else `TooManyHeaders` (431).
pub fn headOverflowError(buffered: []const u8) ParseError {
    const start = leadingEmptyLines(buffered);
    if (std.mem.indexOfPos(u8, buffered, start, "\r\n") == null) return error.UriTooLong;
    return error.TooManyHeaders;
}

pub const Parsed = struct {
    request: Request,
    /// Number of bytes consumed by the head (any skipped leading empty lines +
    /// request line + headers + final CRLF). Body bytes, if any, begin at
    /// `buffer[head_len..]`.
    head_len: usize,
    /// Encoded body bytes after the head: the Content-Length value, or the full
    /// encoded length of a chunked body. The stream advances by
    /// `head_len + body_consumed`. parseHead leaves 0; readBody sets it.
    body_consumed: usize = 0,
    /// How the body is delimited. The only input backends use to read it.
    framing: request.Framing = .none,
};

/// Parse the request head from `buffer`. Header storage is written into
/// `headers_storage` (caller-owned, request-scoped) and referenced by the
/// returned Request; nothing is heap-allocated here. Rescans the whole head on
/// every call; a read loop should use `parseHeadFrom`.
pub fn parseHead(
    buffer: []const u8,
    headers_storage: *[request.max_headers]Header,
) ParseError!Parsed {
    var scan_from: usize = 0;
    return parseHeadFrom(buffer, headers_storage, &scan_from);
}

/// `parseHead` with an incremental line-ending scan. `scan_from` is
/// caller-owned per request: start it at 0 and reset it to 0 at every request
/// boundary (whenever the buffer's start moves). While the head is
/// `Incomplete`, bytes already checked are not rescanned, so a head that
/// trickles in costs O(n) overall, and a bare CR/LF is reported as soon as it
/// is buffered rather than at the read timeout.
pub fn parseHeadFrom(
    buffer: []const u8,
    headers_storage: *[request.max_headers]Header,
    scan_from: *usize,
) ParseError!Parsed {
    // 1. RFC 9112 §2.2: ignore empty lines before the request line.
    const start = leadingEmptyLines(buffer);
    // 2-3. Find the end of the head, rejecting bare CR/LF on the way.
    const head_len = (try scanHeadEnd(buffer, start, scan_from)) orelse
        return error.Incomplete;
    // Request line + header lines, CRLF-separated. Holds no other CR or LF.
    const head = buffer[start .. head_len - 4];

    // 4. Request line (R1-R3).
    const rl_end = std.mem.indexOfScalar(u8, head, '\r') orelse head.len;
    const rl = try parseRequestLine(head[0..rl_end]);

    // 5. Header lines (R6, R7), collecting Host / CL / TE in the same pass.
    var host: request.FieldSummary = .{};
    var host_index: usize = 0;
    var cl: request.FieldSummary = .{};
    var te: request.FieldSummary = .{};
    var n: usize = 0;
    var pos = rl_end; // at a "\r\n" separator, or head.len
    while (pos < head.len) {
        const line_start = pos + 2;
        const line_end = std.mem.indexOfScalarPos(u8, head, line_start, '\r') orelse head.len;
        pos = line_end;
        const line = head[line_start..line_end];
        // name ":" OWS value OWS. A name must be a token immediately followed
        // by ':', which also rejects "Name : v" and obs-fold lines (leading
        // SP/HTAB): RFC 9112 §5.1-5.2.
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.InvalidHeader;
        const name = line[0..colon];
        if (!syntax.isToken(name)) return error.InvalidHeader;
        const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
        if (!syntax.isFieldValue(value)) return error.InvalidHeader;
        if (n == request.max_headers) return error.TooManyHeaders;
        headers_storage[n] = .{ .name = name, .value = value };
        n += 1;
        switch (name.len) {
            4 => if (std.ascii.eqlIgnoreCase(name, "host")) {
                host.add(value);
                host_index = n - 1;
            },
            14 => if (std.ascii.eqlIgnoreCase(name, "content-length")) cl.add(value),
            17 => if (std.ascii.eqlIgnoreCase(name, "transfer-encoding")) te.add(value),
            else => {},
        }
    }

    // 6. Host (R9): exactly one on HTTP/1.1, at most one on HTTP/1.0.
    if (rl.version_minor >= 1) {
        if (host.count != 1) return error.InvalidHost;
    } else if (host.count > 1) return error.InvalidHost;
    if (host.count == 1 and !syntax.isHostValue(host.first)) return error.InvalidHost;

    // RFC 9112 §3.2.2: the authority of an absolute-form target replaces the
    // Host field (which had to be valid on its own).
    if (rl.absolute) |abs| {
        if (host.count == 1) {
            headers_storage[host_index].value = abs.authority;
        } else {
            if (n == request.max_headers) return error.TooManyHeaders;
            headers_storage[n] = .{ .name = "Host", .value = abs.authority };
            n += 1;
        }
    }

    // 7. One framing decision (R10-R12).
    const framing = try request.framingFrom(cl, te, rl.version_minor);

    // Split target into path and query (zero-copy slices).
    const target = rl.target;
    var path = target;
    var query: []const u8 = target[target.len..target.len];
    if (rl.absolute) |abs| {
        // OPTIONS for a URL with no path and no query asks about the server
        // as a whole, like `*` (RFC 9112 §3.2.4).
        const whole_server = rl.method == .OPTIONS and !abs.has_query;
        path = if (abs.path.len != 0) abs.path else if (whole_server) "*" else "/";
        query = abs.query;
    } else if (std.mem.indexOfScalar(u8, target, '?')) |q| {
        path = target[0..q];
        query = target[q + 1 ..];
    }

    return .{
        .request = .{
            .method = rl.method,
            .target = target,
            .path = path,
            .query = query,
            .version_minor = rl.version_minor,
            .headers = headers_storage[0..n],
            .body = buffer[head_len..head_len], // empty until caller attaches
        },
        .head_len = head_len,
        .framing = framing,
    };
}

/// Length of the CRLF pairs before the request line (RFC 9112 §2.2).
fn leadingEmptyLines(buffer: []const u8) usize {
    var i: usize = 0;
    while (i + 1 < buffer.len and buffer[i] == '\r' and buffer[i + 1] == '\n') i += 2;
    return i;
}

/// Scan `buffer[start..]` (resuming at `scan_from`) for the end of the head.
/// Returns the head length (one past the first CRLF CRLF), or null when it is
/// not buffered yet. Never looks past that terminator, so body and pipelined
/// bytes are never scanned. Every LF must be preceded by CR and every CR
/// followed by LF (R8); a CR that is the last buffered byte may still get its
/// LF, so it stays Incomplete.
fn scanHeadEnd(buffer: []const u8, start: usize, scan_from: *usize) ParseError!?usize {
    var i = @max(scan_from.*, start);
    while (std.mem.indexOfScalarPos(u8, buffer, i, '\n')) |lf| {
        if (lf == start or buffer[lf - 1] != '\r') return error.BareLineFeed;
        // The only CR allowed in [i, lf) is the one right before the LF.
        if (std.mem.indexOfScalarPos(u8, buffer[0 .. lf - 1], i, '\r') != null) return error.BareLineFeed;
        if (lf >= start + 3 and buffer[lf - 2] == '\n' and buffer[lf - 3] == '\r') return lf + 1;
        i = lf + 1;
    }
    const tail_end = if (buffer.len > i and buffer[buffer.len - 1] == '\r') buffer.len - 1 else buffer.len;
    if (std.mem.indexOfScalarPos(u8, buffer[0..tail_end], i, '\r') != null) return error.BareLineFeed;
    // Resume a few bytes back: never past the last 3 buffered bytes, so a
    // terminator split across reads is still found.
    scan_from.* = @max(start, buffer.len -| 3);
    return null;
}

const RequestLine = struct {
    method: request.Method,
    target: []const u8,
    /// Set when `target` is in absolute-form.
    absolute: ?syntax.AbsoluteTarget,
    version_minor: u8,
};

/// R1-R3, in the order that gives every input exactly one status: syntax
/// (structure, method token, version, target bytes and form) → 400, then an
/// unsupported major version → 505, then an unknown method → 501.
fn parseRequestLine(line: []const u8) ParseError!RequestLine {
    // Exactly method SP target SP version: an empty part or an extra SP fails
    // below (an extra SP lands in the target or version, which reject it).
    const sp1 = std.mem.indexOfScalar(u8, line, ' ') orelse return error.InvalidRequestLine;
    const sp2 = std.mem.indexOfScalarPos(u8, line, sp1 + 1, ' ') orelse return error.InvalidRequestLine;
    const method_tok = line[0..sp1];
    const target = line[sp1 + 1 .. sp2];
    const version = line[sp2 + 1 ..];
    if (!syntax.isToken(method_tok)) return error.InvalidRequestLine;
    if (target.len == 0) return error.InvalidRequestLine;
    // HTTP-version = "HTTP/" DIGIT "." DIGIT (case-sensitive).
    if (version.len != 8 or !std.mem.startsWith(u8, version, "HTTP/") or
        !std.ascii.isDigit(version[5]) or version[6] != '.' or !std.ascii.isDigit(version[7]))
        return error.InvalidRequestLine;

    // R3: no CTL, SP or DEL in the target; 0x80-0xFF (raw UTF-8) is allowed.
    for (target) |c| if (c <= 0x20 or c == 0x7f) return error.InvalidTarget;
    const method = request.Method.parse(method_tok);
    const is_connect = method != null and method.? == .CONNECT;
    const is_options = method != null and method.? == .OPTIONS;
    var absolute: ?syntax.AbsoluteTarget = null;
    const form_ok = if (is_connect)
        syntax.isAuthorityForm(target) // RFC 9112 §3.2.3: CONNECT is authority-form only
    else if (target[0] == '/')
        true // origin-form
    else if (is_options and std.mem.eql(u8, target, "*"))
        true // asterisk-form
    else blk: {
        absolute = syntax.splitAbsoluteForm(target);
        break :blk absolute != null;
    };
    if (!form_ok) return error.InvalidTarget;

    // R2: HTTP/1.0 and 1.1; 1.2-1.9 are served as 1.1; other majors → 505.
    if (version[5] != '1') return error.UnsupportedVersion;
    const version_minor: u8 = if (version[7] == '0') 0 else 1;

    return .{
        .method = method orelse return error.UnknownMethod,
        .target = target,
        .absolute = absolute,
        .version_minor = version_minor,
    };
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------
const testing = std.testing;
const repeat = @import("../test_util.zig").repeat;

fn parseFixture(buf: []const u8, hs: *[request.max_headers]Header) ParseError!Parsed {
    return parseHead(buf, hs);
}

test "parses a simple GET request line" {
    var hs: [request.max_headers]Header = undefined;
    const raw = "GET /hello HTTP/1.1\r\nHost: example.com\r\n\r\n";
    const p = try parseFixture(raw, &hs);
    try testing.expectEqual(request.Method.GET, p.request.method);
    try testing.expectEqualStrings("/hello", p.request.path);
    try testing.expectEqualStrings("", p.request.query);
    try testing.expectEqual(@as(u8, 1), p.request.version_minor);
    try testing.expectEqual(@as(usize, raw.len), p.head_len);
}

test "splits path and query zero-copy" {
    var hs: [request.max_headers]Header = undefined;
    const raw = "GET /users/42?active=true&x=1 HTTP/1.1\r\nHost: h\r\n\r\n";
    const p = try parseFixture(raw, &hs);
    try testing.expectEqualStrings("/users/42", p.request.path);
    try testing.expectEqualStrings("active=true&x=1", p.request.query);
    // Zero-copy: path/query point inside the original buffer.
    const base = @intFromPtr(raw.ptr);
    const end = base + raw.len;
    const pp = @intFromPtr(p.request.path.ptr);
    const qp = @intFromPtr(p.request.query.ptr);
    try testing.expect(pp >= base and pp < end);
    try testing.expect(qp >= base and qp < end);
}

test "parses headers and case-insensitive lookup with OWS trimming" {
    var hs: [request.max_headers]Header = undefined;
    const raw =
        "POST /submit HTTP/1.1\r\n" ++
        "Host: example.com\r\n" ++
        "Content-Type:  application/json \r\n" ++
        "Content-Length: 7\r\n\r\n";
    const p = try parseFixture(raw, &hs);
    try testing.expectEqual(request.Method.POST, p.request.method);
    try testing.expectEqual(@as(usize, 3), p.request.headers.len);
    try testing.expectEqualStrings("application/json", p.request.header("content-type").?);
    try testing.expectEqualStrings("example.com", p.request.header("HOST").?);
    try testing.expectEqual(@as(?usize, 7), p.request.contentLength());
}

test "body slice is attachable from the same buffer" {
    var hs: [request.max_headers]Header = undefined;
    const raw = "POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello";
    var p = try parseFixture(raw, &hs);
    const len = p.request.contentLength().?;
    p.request.body = raw[p.head_len .. p.head_len + len];
    try testing.expectEqualStrings("hello", p.request.body);
}

test "incomplete head reports Incomplete" {
    var hs: [request.max_headers]Header = undefined;
    try testing.expectError(error.Incomplete, parseFixture("GET / HTTP/1.1\r\nHost: x", &hs));
}

test "malformed request line and unknown method" {
    var hs: [request.max_headers]Header = undefined;
    try testing.expectError(error.UnknownMethod, parseFixture("FROBNICATE / HTTP/1.1\r\n\r\n", &hs));
    try testing.expectError(error.InvalidRequestLine, parseFixture("GET /only-two HTTP/1.1 extra\r\n\r\n", &hs));
    try testing.expectError(error.UnsupportedVersion, parseFixture("GET / HTTP/2.0\r\n\r\n", &hs));
    try testing.expectError(error.InvalidHeader, parseFixture("GET / HTTP/1.1\r\nBadHeaderNoColon\r\n\r\n", &hs));
}

const Row = struct { raw: []const u8, want: ?ParseError };

/// Shared by the unit table and the fuzz corpus: one row per R1-R11 rule.
const strict_rows = [_]Row{
    // R1 request line: structure, token method, check order 400 → 505 → 501.
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\n\r\n", .want = null },
    .{ .raw = "GET  / HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    .{ .raw = "GET / HTTP/1.1 \r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    .{ .raw = " GET / HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    .{ .raw = "GET /\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine }, // HTTP/0.9 shape
    .{ .raw = "G@T / HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    .{ .raw = "PURGE / HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.UnknownMethod },
    .{ .raw = "get / HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.UnknownMethod }, // methods are case-sensitive
    .{ .raw = "PURGE \x01 HTTP/2.0\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "PURGE / HTTP/2.0\r\nHost: x\r\n\r\n", .want = error.UnsupportedVersion },
    // R2 version.
    .{ .raw = "GET / HTTP/1.0\r\n\r\n", .want = null },
    .{ .raw = "GET / HTTP/1.2\r\nHost: x\r\n\r\n", .want = null },
    .{ .raw = "GET / HTTP/2.0\r\nHost: x\r\n\r\n", .want = error.UnsupportedVersion },
    .{ .raw = "GET / HTTP/0.9\r\nHost: x\r\n\r\n", .want = error.UnsupportedVersion },
    .{ .raw = "GET / HTTP/1.10\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    .{ .raw = "GET / http/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    .{ .raw = "GET / HTTP/1\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    .{ .raw = "GET / HTTP/a.1\r\nHost: x\r\n\r\n", .want = error.InvalidRequestLine },
    // R3 target bytes and forms.
    .{ .raw = "GET /du\x01mp HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET /a\x7f HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET /a\tb HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET dump HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET * HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET 1http://x/ HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET /caf\xc3\xa9?q=\xff HTTP/1.1\r\nHost: x\r\n\r\n", .want = null },
    .{ .raw = "GET http://example.com/x?y HTTP/1.1\r\nHost: example.com\r\n\r\n", .want = null },
    .{ .raw = "OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n", .want = null },
    .{ .raw = "OPTIONS /x HTTP/1.1\r\nHost: x\r\n\r\n", .want = null },
    .{ .raw = "OPTIONS http://h/ HTTP/1.1\r\nHost: h\r\n\r\n", .want = null },
    .{ .raw = "GET HTTPS://h HTTP/1.1\r\nHost: h\r\n\r\n", .want = null },
    .{ .raw = "GET ftp://h/ HTTP/1.1\r\nHost: h\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET http:///x HTTP/1.1\r\nHost: h\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET http://u@h/ HTTP/1.1\r\nHost: h\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET http://h:99999999/ HTTP/1.1\r\nHost: h\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "GET http://h#f HTTP/1.1\r\nHost: h\r\n\r\n", .want = error.InvalidTarget },
    // A bad URL keeps its place: 400 before 505 and 501.
    .{ .raw = "GET ftp://h/ HTTP/2.0\r\nHost: h\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "PURGE ftp://h/ HTTP/1.1\r\nHost: h\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "PURGE http://h/ HTTP/1.1\r\nHost: h\r\n\r\n", .want = error.UnknownMethod },
    // The Host field rules hold for absolute-form too.
    .{ .raw = "GET http://h/ HTTP/1.1\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET http://h/ HTTP/1.1\r\nHost: h\r\nHost: h\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET http://h/ HTTP/1.1\r\nHost: a b\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET http://h/ HTTP/1.0\r\nHost: a\r\nHost: b\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET http://h/ HTTP/1.0\r\n\r\n", .want = null },
    .{ .raw = "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n", .want = null },
    .{ .raw = "CONNECT example.com HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    .{ .raw = "CONNECT /x HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.InvalidTarget },
    // R5 leading empty lines are skipped.
    .{ .raw = "\r\n\r\nGET / HTTP/1.1\r\nHost: x\r\n\r\n", .want = null },
    // R6 header names.
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A : v\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length : 5\r\n\r\nhello", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\n: v\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX(A)@: v\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nNoColon\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: one\r\n two\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: one\r\n Transfer-Encoding: chunked\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\n\tX: v\r\n\r\n", .want = error.InvalidHeader },
    // R7 header values.
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: a\x00b\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: a\x7fb\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: a\x01\r\n\r\n", .want = error.InvalidHeader },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: caf\xc3\xa9 \t v\r\n\r\n", .want = null },
    // R8 line endings (bare CR / bare LF), reported before the head completes.
    .{ .raw = "GET / HTTP/1.1\nHost: x\n\n", .want = error.BareLineFeed },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: a\nTransfer-Encoding: chunked\r\n\r\n", .want = error.BareLineFeed },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\nX-A: a\rb\r\n\r\n", .want = error.BareLineFeed },
    .{ .raw = "GET / HTTP/1.1\nHost", .want = error.BareLineFeed },
    .{ .raw = "GET / HTTP/1.1\r\nHo\rst", .want = error.BareLineFeed },
    .{ .raw = "\nGET / HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.BareLineFeed },
    .{ .raw = "\r\n\nGET / HTTP/1.1\r\nHost: x\r\n\r\n", .want = error.BareLineFeed },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r", .want = error.Incomplete },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x\r\n\r", .want = error.Incomplete },
    .{ .raw = "\r\n", .want = error.Incomplete },
    // R9 Host.
    .{ .raw = "GET / HTTP/1.1\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET / HTTP/1.1\r\nHost: a\r\nhost: a\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET / HTTP/1.1\r\nHost: a b\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET / HTTP/1.1\r\nHost: a b/c\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET / HTTP/1.1\r\nHost: x:123456\r\n\r\n", .want = error.InvalidHost },
    .{ .raw = "GET / HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n", .want = null },
    .{ .raw = "GET / HTTP/1.1\r\nHost:\r\n\r\n", .want = null },
    .{ .raw = "GET / HTTP/1.0\r\nHost: a\r\nHost: b\r\n\r\n", .want = error.InvalidHost },
    // R10 Content-Length.
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: abc\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: +5\r\n\r\nhello", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 1_0\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: -1\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length:\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5, 5\r\n\r\nhello", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 99999999999999999999999\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\nhello", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello", .want = null },
    // R11 Transfer-Encoding.
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n", .want = null },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: xchunked\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, gzip\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip, chunked\r\n\r\n", .want = error.UnknownTransferCoding },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: g@zip, chunked\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: ,\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked,\r\n\r\n", .want = null },
    .{ .raw = "POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n", .want = error.InvalidFraming },
    .{ .raw = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n\r\n", .want = error.InvalidFraming },
};

test "strict parsing: R1-R11 table (accept or the exact error)" {
    var hs: [request.max_headers]Header = undefined;
    for (strict_rows) |row| {
        const got = parseHead(row.raw, &hs);
        if (row.want) |want| {
            if (got) |_| {
                std.debug.print("accepted, want {s}: {f}\n", .{ @errorName(want), std.ascii.hexEscape(row.raw, .lower) });
                return error.TestUnexpectedResult;
            } else |e| if (e != want) {
                std.debug.print("got {s}, want {s}: {f}\n", .{ @errorName(e), @errorName(want), std.ascii.hexEscape(row.raw, .lower) });
                return error.TestUnexpectedResult;
            }
        } else {
            _ = got catch |e| {
                std.debug.print("rejected with {s}: {f}\n", .{ @errorName(e), std.ascii.hexEscape(row.raw, .lower) });
                return error.TestUnexpectedResult;
            };
        }
    }
}

test "strict parsing: accepted heads expose version, framing and skipped empty lines" {
    var hs: [request.max_headers]Header = undefined;
    const v12 = try parseHead("GET / HTTP/1.2\r\nHost: x\r\n\r\n", &hs);
    try testing.expectEqual(@as(u8, 1), v12.request.version_minor);
    const lead = "\r\n\r\nGET /a HTTP/1.1\r\nHost: x\r\n\r\n";
    const p = try parseHead(lead, &hs);
    try testing.expectEqual(lead.len, p.head_len);
    try testing.expectEqualStrings("/a", p.request.path);
    try testing.expectEqual(request.Framing.none, (try parseHead("POST / HTTP/1.1\r\nHost: x\r\n\r\n", &hs)).framing);
    try testing.expectEqual(request.Framing{ .length = 5 }, (try parseHead("POST / HTTP/1.1\r\nHost: x\r\nContent-Length:  5 \r\n\r\nhello", &hs)).framing);
    try testing.expectEqual(request.Framing.chunked, (try parseHead("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: Chunked\r\n\r\n", &hs)).framing);
    // Pipelined bytes after the head are never scanned (a bare LF there is fine).
    const pipe = "GET / HTTP/1.1\r\nHost: x\r\n\r\nGARBAGE\n\r";
    try testing.expectEqual(pipe.len - 9, (try parseHead(pipe, &hs)).head_len);
}

test "absolute-form: path, query and target table" {
    var hs: [request.max_headers]Header = undefined;
    const T = struct { method: []const u8 = "GET", target: []const u8, path: []const u8, query: []const u8 = "" };
    const rows = [_]T{
        .{ .target = "http://h/a?b=1", .path = "/a", .query = "b=1" },
        .{ .target = "HTTPS://h", .path = "/" },
        .{ .target = "http://h?x", .path = "/", .query = "x" },
        .{ .target = "http://h/", .path = "/" },
        .{ .target = "http://h/r?u=http://o/", .path = "/r", .query = "u=http://o/" },
        .{ .method = "OPTIONS", .target = "http://h", .path = "*" },
        .{ .method = "OPTIONS", .target = "http://h/", .path = "/" },
        .{ .method = "OPTIONS", .target = "http://h?x", .path = "/", .query = "x" },
        .{ .method = "OPTIONS", .target = "http://h?", .path = "/" },
        // Origin-form targets that merely contain a URL are not absolute-form.
        .{ .target = "/r?u=http://o/", .path = "/r", .query = "u=http://o/" },
    };
    for (rows) |row| {
        var buf: [256]u8 = undefined;
        const raw = try std.fmt.bufPrint(&buf, "{s} {s} HTTP/1.1\r\nHost: h\r\n\r\n", .{ row.method, row.target });
        const p = try parseHead(raw, &hs);
        try testing.expectEqualStrings(row.target, p.request.target);
        try testing.expectEqualStrings(row.path, p.request.path);
        try testing.expectEqualStrings(row.query, p.request.query);
    }
}

test "absolute-form: the URL's authority becomes the Host value" {
    var hs: [request.max_headers]Header = undefined;
    const p = try parseHead("GET http://Real.example:81/x HTTP/1.1\r\nX-A: 1\r\nhOst: other\r\nX-B: 2\r\n\r\n", &hs);
    try testing.expectEqual(@as(usize, 3), p.request.headers.len);
    try testing.expectEqualStrings("hOst", p.request.headers[1].name);
    try testing.expectEqualStrings("Real.example:81", p.request.header("host").?);
    try testing.expectEqualStrings("2", p.request.headers[2].value);
    // HTTP/1.0: replaced when present, appended when absent.
    const r10 = try parseHead("GET http://h/ HTTP/1.0\r\nHost: other\r\n\r\n", &hs);
    try testing.expectEqual(@as(usize, 1), r10.request.headers.len);
    try testing.expectEqualStrings("h", r10.request.header("host").?);
    const a10 = try parseHead("GET http://h/ HTTP/1.0\r\nX-A: 1\r\n\r\n", &hs);
    try testing.expectEqual(@as(usize, 2), a10.request.headers.len);
    try testing.expectEqualStrings("Host", a10.request.headers[1].name);
    try testing.expectEqualStrings("h", a10.request.headers[1].value);
    // The appended field counts towards max_headers.
    const full = "GET http://h/ HTTP/1.0\r\n" ++ repeat("X: y\r\n", request.max_headers) ++ "\r\n";
    try testing.expectError(error.TooManyHeaders, parseHead(full, &hs));
    const room = "GET http://h/ HTTP/1.0\r\n" ++ repeat("X: y\r\n", request.max_headers - 1) ++ "\r\n";
    try testing.expectEqual(@as(usize, request.max_headers), (try parseHead(room, &hs)).request.headers.len);
    // Origin-form leaves Host alone.
    try testing.expectEqualStrings("other", (try parseHead("GET /x HTTP/1.1\r\nHost: other\r\n\r\n", &hs)).request.header("host").?);
}

test "parseHeadFrom: incremental scan finds a terminator split across reads" {
    var hs: [request.max_headers]Header = undefined;
    const full = "GET /x HTTP/1.1\r\nHost: x\r\nX-A: 1\r\n\r\nNEXT";
    var cursor: usize = 0;
    // Feed one byte at a time; the result must equal a one-shot parse.
    var n: usize = 1;
    while (n < full.len - 4) : (n += 1) {
        try testing.expectError(error.Incomplete, parseHeadFrom(full[0..n], &hs, &cursor));
        try testing.expect(cursor <= n);
    }
    const p = try parseHeadFrom(full, &hs, &cursor);
    try testing.expectEqual(full.len - 4, p.head_len);
    try testing.expectEqualStrings("1", p.request.header("x-a").?);
    // A bare LF arriving in a later read is still caught.
    var c2: usize = 0;
    const bad = "GET / HTTP/1.1\r\nHost: x\r\nX: a\nb";
    try testing.expectError(error.Incomplete, parseHeadFrom(bad[0..28], &hs, &c2));
    try testing.expectError(error.BareLineFeed, parseHeadFrom(bad, &hs, &c2));
}

test "statusFor maps every ParseError to its status" {
    try testing.expectEqual(Status.bad_request, statusFor(error.InvalidRequestLine));
    try testing.expectEqual(Status.bad_request, statusFor(error.InvalidHeader));
    try testing.expectEqual(Status.bad_request, statusFor(error.InvalidTarget));
    try testing.expectEqual(Status.bad_request, statusFor(error.InvalidHost));
    try testing.expectEqual(Status.bad_request, statusFor(error.InvalidFraming));
    try testing.expectEqual(Status.bad_request, statusFor(error.BareLineFeed));
    try testing.expectEqual(Status.not_implemented, statusFor(error.UnknownMethod));
    try testing.expectEqual(Status.not_implemented, statusFor(error.UnknownTransferCoding));
    try testing.expectEqual(Status.http_version_not_supported, statusFor(error.UnsupportedVersion));
    try testing.expectEqual(Status.request_header_fields_too_large, statusFor(error.TooManyHeaders));
    try testing.expectEqual(Status.uri_too_long, statusFor(error.UriTooLong));
}

test "headOverflowError: 414 while the request line is unfinished, else 431" {
    try testing.expectEqual(error.UriTooLong, headOverflowError("GET /" ++ repeat("a", 100)));
    try testing.expectEqual(error.UriTooLong, headOverflowError("\r\n\r\nGET /" ++ repeat("a", 100)));
    try testing.expectEqual(error.UriTooLong, headOverflowError(repeat("\r\n", 50)));
    try testing.expectEqual(error.TooManyHeaders, headOverflowError("GET / HTTP/1.1\r\nX-Big: " ++ repeat("a", 100)));
}

test "fuzz: parseHead never panics; accepted heads satisfy the strict invariants" {
    try std.testing.fuzz({}, struct {
        fn one(_: void, smith: *std.testing.Smith) anyerror!void {
            var buf: [8192]u8 = undefined;
            const n = smith.sliceWithHash(&buf, 0x9001);
            var hs: [request.max_headers]Header = undefined;
            const p = parseHead(buf[0..n], &hs) catch return; // any ParseError ok
            // Accept invariant: everything the server sees passed the grammar,
            // and the framing agrees with a fresh decision over the headers.
            for (p.request.headers) |h| {
                try testing.expect(syntax.isToken(h.name));
                try testing.expect(syntax.isFieldValue(h.value));
            }
            try testing.expect(p.request.path[0] == '/' or p.request.method == .CONNECT or
                (p.request.method == .OPTIONS and std.mem.eql(u8, p.request.path, "*")));
            try testing.expectEqual(try request.framingOf(p.request.headers, p.request.version_minor), p.framing);
        }
    }.one, .{
        .corpus = &.{
            "GET / HTTP/1.1\r\nHost: x\r\n\r\n",
            "POST /e HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello",
            "POST /e HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n",
            "BADLINE",
            "GET / HTTP/1.1\r\n" ++ repeat("X: y\r\n", 80) ++ "\r\n",
            "",
            // Audit probe inputs (h11audit/probe.py).
            "PURGE /ping HTTP/1.1\r\nHost: x\r\n\r\n",
            "GET /ping HTTP/2.0\r\nHost: x\r\n\r\n",
            "GET /ping HTTP/1.2\r\nHost: x\r\n\r\n",
            "GET /ping http/1.1\r\nHost: x\r\n\r\n",
            "GET /ping\r\n\r\n",
            "GET http://example.com/dump?a=1 HTTP/1.1\r\nHost: other\r\n\r\n",
            "GET http://h?x HTTP/1.0\r\n\r\n",
            "OPTIONS https://h HTTP/1.1\r\nHost: h\r\n\r\n",
            "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n",
            "OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n",
            "GET  /ping HTTP/1.1\r\nHost: x\r\n\r\n",
            "GET /du\x01mp HTTP/1.1\r\nHost: x\r\n\r\n",
            "GET dump HTTP/1.1\r\nHost: x\r\n\r\n",
            "GET /dump HTTP/1.1\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: a b/c\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: x\r\nX-A: one\r\n two\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nContent-Length : 5\r\n\r\nhelloGET /ping HTTP/1.1\r\nHost: x\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: x\r\n: v\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: x\r\nX(A)@: v\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: x\r\nX-A: a\x00b\x7fc\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: x\r\nX-A: a\nTransfer-Encoding: chunked\r\n\r\n",
            "GET /dump HTTP/1.1\r\nHost: x\r\nX-A: a\rb\r\n\r\n",
            "GET /ping HTTP/1.1\nHost: x\n\n",
            "GET /dump HTTP/1.1\r\nHost: x\r\nX-A: one\r\n Transfer-Encoding: chunked\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nContent-Length: 5, 5\r\n\r\nhelloGET /ping HTTP/1.1\r\nHost: x\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nContent-Length: abc\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nContent-Length: +5\r\n\r\nhello",
            "POST /dump HTTP/1.1\r\nHost: x\r\nContent-Length: 1_0\r\n\r\n0123456789",
            "POST /dump HTTP/1.1\r\nHost: x\r\nContent-Length: -1\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nContent-Length: 99999999999999999999999\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, gzip\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
            "POST /dump HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: xchunked\r\n\r\n",
            "POST /dump HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
            "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "\r\nGET /ping HTTP/1.1\r\nHost: x\r\n\r\n",
            "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
        },
    });
}
