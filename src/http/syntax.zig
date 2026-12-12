//! RFC 9110 / RFC 9112 character-class and small-grammar predicates for
//! HTTP/1.1 message syntax. Pure and allocation-free: every function inspects
//! the bytes it is given and returns a bool or an optional integer.
//!
//! Shared by the request parser (request line, header fields, Host,
//! Content-Length), the chunked decoder (chunk-size, chunk extensions,
//! trailers) and the response-header check, so every component applies the
//! same grammar. The hot predicates (`isTchar`, `isFieldValue`) are 256-entry
//! comptime lookup tables.

const std = @import("std");

/// tchar = "!" / "#" / "$" / "%" / "&" / "'" / "*" / "+" / "-" / "." /
///         "^" / "_" / "`" / "|" / "~" / DIGIT / ALPHA   (RFC 9110 §5.6.2)
const tchar_table: [256]bool = blk: {
    var t: [256]bool = @splat(false);
    for ("!#$%&'*+-.^_`|~") |c| t[c] = true;
    for ('0'..'9' + 1) |c| t[c] = true;
    for ('a'..'z' + 1) |c| t[c] = true;
    for ('A'..'Z' + 1) |c| t[c] = true;
    break :blk t;
};

/// Bytes allowed inside a field value (RFC 9110 §5.5): field-vchar (VCHAR /
/// obs-text) plus SP and HTAB between them. Everything else (CR, LF, NUL and
/// the other CTLs, DEL) is rejected.
const field_value_table: [256]bool = blk: {
    var t: [256]bool = @splat(false);
    t['\t'] = true;
    for (0x20..0x7f) |c| t[c] = true; // SP + VCHAR (0x21-0x7E)
    for (0x80..0x100) |c| t[c] = true; // obs-text
    break :blk t;
};

/// unreserved / sub-delims (RFC 3986 §2.2-2.3): the characters a reg-name may
/// contain besides pct-encoded triplets.
const host_char_table: [256]bool = blk: {
    var t: [256]bool = @splat(false);
    for ("-._~!$&'()*+,;=") |c| t[c] = true;
    for ('0'..'9' + 1) |c| t[c] = true;
    for ('a'..'z' + 1) |c| t[c] = true;
    for ('A'..'Z' + 1) |c| t[c] = true;
    break :blk t;
};

pub fn isTchar(c: u8) bool {
    return tchar_table[c];
}

/// token = 1*tchar
pub fn isToken(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| if (!tchar_table[c]) return false;
    return true;
}

/// The field-value rule applied to an already-trimmed value: only HTAB, SP,
/// VCHAR and obs-text. An empty value is valid.
pub fn isFieldValue(s: []const u8) bool {
    for (s) |c| if (!field_value_table[c]) return false;
    return true;
}

fn isDigit(c: u8) bool {
    return c >= '0' and c <= '9';
}

fn isHexDigit(c: u8) bool {
    return std.ascii.isHex(c);
}

/// 1*DIGIT as a usize. Null on an empty string, any non-digit (no sign, no
/// "_" separators, no whitespace) or overflow.
pub fn parseDecimal(s: []const u8) ?usize {
    if (s.len == 0) return null;
    var v: usize = 0;
    for (s) |c| {
        if (!isDigit(c)) return null;
        v = std.math.mul(usize, v, 10) catch return null;
        v = std.math.add(usize, v, c - '0') catch return null;
    }
    return v;
}

/// 1*HEXDIG as a usize. Null on an empty string, any non-hex byte (no sign,
/// no "0x" prefix, no "_" separators) or overflow.
pub fn parseHex(s: []const u8) ?usize {
    if (s.len == 0) return null;
    var v: usize = 0;
    for (s) |c| {
        const d: usize = std.fmt.charToDigit(c, 16) catch return null;
        v = std.math.mul(usize, v, 16) catch return null;
        v = std.math.add(usize, v, d) catch return null;
    }
    return v;
}

/// reg-name / IPv4address: *( unreserved / sub-delims / pct-encoded ), where
/// pct-encoded is "%" HEXDIG HEXDIG. Must be non-empty here (see isUriHost).
fn isRegName(s: []const u8) bool {
    if (s.len == 0) return false;
    var i: usize = 0;
    while (i < s.len) : (i += 1) {
        const c = s[i];
        if (c == '%') {
            if (i + 2 >= s.len or !isHexDigit(s[i + 1]) or !isHexDigit(s[i + 2])) return false;
            i += 2;
        } else if (!host_char_table[c]) return false;
    }
    return true;
}

/// IP-literal body between "[" and "]": 1 or more of HEXDIG / ":" / "." /
/// unreserved / sub-delims (covers IPv6address and IPvFuture).
fn isIpLiteralBody(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| if (c != ':' and !host_char_table[c]) return false;
    return true;
}

/// Split a "uri-host [ ':' port ]" string. Returns the host and the port
/// digits (null when there is no ':'), or null when the host part is not a
/// valid, non-empty uri-host.
fn splitHostPort(s: []const u8) ?struct { host: []const u8, port: ?[]const u8 } {
    if (s.len > 0 and s[0] == '[') {
        const close = std.mem.indexOfScalar(u8, s, ']') orelse return null;
        if (!isIpLiteralBody(s[1..close])) return null;
        const rest = s[close + 1 ..];
        if (rest.len == 0) return .{ .host = s[0 .. close + 1], .port = null };
        if (rest[0] != ':') return null;
        return .{ .host = s[0 .. close + 1], .port = rest[1..] };
    }
    // A reg-name cannot contain ':', so the first ':' starts the port.
    const colon = std.mem.indexOfScalar(u8, s, ':');
    const host = if (colon) |c| s[0..c] else s;
    if (!isRegName(host)) return null;
    return .{ .host = host, .port = if (colon) |c| s[c + 1 ..] else null };
}

fn allDigits(s: []const u8) bool {
    for (s) |c| if (!isDigit(c)) return false;
    return true;
}

/// A Host field value (RFC 9112 §3.2, RFC 9110 §7.2): empty, or
/// uri-host [ ":" port ] with port = 0-5 DIGIT. uri-host is a reg-name /
/// IPv4address (unreserved, sub-delims, pct-encoded) or "[" IP-literal "]".
/// A non-empty value must name a non-empty host (":80" is rejected).
pub fn isHostValue(s: []const u8) bool {
    if (s.len == 0) return true;
    const hp = splitHostPort(s) orelse return false;
    if (hp.port) |p| return p.len <= 5 and allDigits(p);
    return true;
}

/// authority-form for CONNECT (RFC 9112 §3.2.3): uri-host ":" port, where
/// the port is required and 1-5 DIGIT.
pub fn isAuthorityForm(s: []const u8) bool {
    const hp = splitHostPort(s) orelse return false;
    const p = hp.port orelse return false;
    return p.len >= 1 and p.len <= 5 and allDigits(p);
}

/// absolute-form (RFC 9112 §3.2.2): scheme "://" ..., with
/// scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ). Only the scheme
/// prefix is checked; the target's bytes are validated separately. The parser
/// does not use this: it accepts only what the stricter `splitAbsoluteForm` does.
pub fn isAbsoluteForm(s: []const u8) bool {
    const sep = std.mem.indexOf(u8, s, "://") orelse return false;
    if (sep == 0 or !std.ascii.isAlphabetic(s[0])) return false;
    for (s[1..sep]) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '+' and c != '-' and c != '.') return false;
    }
    return true;
}

/// The parts of an absolute-form request target (RFC 9112 §3.2.2), as received.
pub const AbsoluteTarget = struct {
    /// Non-empty, a valid Host field value (no userinfo).
    authority: []const u8,
    /// From the first '/' after the authority up to '?'; "" when the URL has none.
    path: []const u8,
    /// After the '?'; "" when there is none.
    query: []const u8,
    has_query: bool,
};

/// Split `scheme "://" authority [path] ["?" query]`. Null unless the scheme
/// is http or https (ASCII case-insensitive) and the authority, which ends at
/// the first '/', '?' or the end, is non-empty and passes `isHostValue`.
/// The target's bytes are validated separately.
pub fn splitAbsoluteForm(target: []const u8) ?AbsoluteTarget {
    const sep = std.mem.indexOf(u8, target, "://") orelse return null;
    const scheme = target[0..sep];
    if (!std.ascii.eqlIgnoreCase(scheme, "http") and !std.ascii.eqlIgnoreCase(scheme, "https")) return null;
    const rest = target[sep + 3 ..];
    const auth_end = std.mem.indexOfAny(u8, rest, "/?") orelse rest.len;
    const authority = rest[0..auth_end];
    if (authority.len == 0 or !isHostValue(authority)) return null;
    const tail = rest[auth_end..];
    const q = std.mem.indexOfScalar(u8, tail, '?');
    return .{
        .authority = authority,
        .path = tail[0 .. q orelse tail.len],
        .query = if (q) |i| tail[i + 1 ..] else tail[tail.len..],
        .has_query = q != null,
    };
}

fn skipBws(s: []const u8, i: usize) usize {
    var j = i;
    while (j < s.len and (s[j] == ' ' or s[j] == '\t')) j += 1;
    return j;
}

fn tokenEnd(s: []const u8, i: usize) usize {
    var j = i;
    while (j < s.len and tchar_table[s[j]]) j += 1;
    return j;
}

/// End index (one past the closing DQUOTE) of the quoted-string starting at
/// s[i] == '"', or null if it is malformed or unterminated.
///   quoted-string = DQUOTE *( qdtext / quoted-pair ) DQUOTE
///   qdtext        = HTAB / SP / %x21 / %x23-5B / %x5D-7E / obs-text
///   quoted-pair   = "\" ( HTAB / SP / VCHAR / obs-text )
fn quotedStringEnd(s: []const u8, i: usize) ?usize {
    var j = i + 1;
    while (j < s.len) : (j += 1) {
        const c = s[j];
        if (c == '"') return j + 1;
        if (c == '\\') {
            j += 1;
            if (j >= s.len or !field_value_table[s[j]]) return null;
        } else if (!field_value_table[c]) return null;
    }
    return null;
}

/// The bytes after a chunk-size on its line (the CRLF excluded) must be empty
/// or a valid chunk-ext list (RFC 9112 §7.1.1):
///   chunk-ext = *( BWS ";" BWS token [ BWS "=" BWS ( token / quoted-string ) ] )
/// Anything else (stray text, whitespace at the end of the line, CTLs, a bare
/// CR or LF) is invalid.
pub fn chunkExtValid(s: []const u8) bool {
    var i: usize = 0;
    while (i < s.len) {
        i = skipBws(s, i);
        if (i >= s.len or s[i] != ';') return false;
        i = skipBws(s, i + 1);
        const name_end = tokenEnd(s, i);
        if (name_end == i) return false;
        i = skipBws(s, name_end);
        if (i == s.len and i != name_end) return false; // BWS must precede ';' or '='
        if (i < s.len and s[i] == '=') {
            i = skipBws(s, i + 1);
            if (i < s.len and s[i] == '"') {
                i = quotedStringEnd(s, i) orelse return false;
            } else {
                const v_end = tokenEnd(s, i);
                if (v_end == i) return false;
                i = v_end;
            }
        }
    }
    return true;
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------
const testing = std.testing;

test "isTchar / isToken" {
    for ("!#$%&'*+-.^_`|~09azAZ") |c| try testing.expect(isTchar(c));
    for (" \t\r\n\x00\x7f\x80\xff\"(),/:;<=>?@[\\]{}") |c| try testing.expect(!isTchar(c));
    try testing.expect(isToken("GET"));
    try testing.expect(isToken("Content-Length"));
    try testing.expect(isToken("X-Custom_1.v2~"));
    try testing.expect(!isToken(""));
    try testing.expect(!isToken("Content-Length "));
    try testing.expect(!isToken(" Host"));
    try testing.expect(!isToken("X(A)@"));
    try testing.expect(!isToken("a:b"));
}

test "isFieldValue: VCHAR, obs-text, inner SP/HTAB ok; CTLs, DEL, CR, LF rejected" {
    try testing.expect(isFieldValue(""));
    try testing.expect(isFieldValue("text/html; charset=utf-8"));
    try testing.expect(isFieldValue("a\tb c"));
    try testing.expect(isFieldValue("caf\xc3\xa9")); // obs-text (raw UTF-8)
    try testing.expect(!isFieldValue("a\r\nX-Injected: 1"));
    try testing.expect(!isFieldValue("a\nb"));
    try testing.expect(!isFieldValue("a\rb"));
    try testing.expect(!isFieldValue("a\x00b"));
    try testing.expect(!isFieldValue("a\x7fb"));
    try testing.expect(!isFieldValue("\x01"));
}

test "parseDecimal: digits only, overflow is null" {
    try testing.expectEqual(@as(?usize, 0), parseDecimal("0"));
    try testing.expectEqual(@as(?usize, 5), parseDecimal("5"));
    try testing.expectEqual(@as(?usize, 1234567), parseDecimal("1234567"));
    try testing.expectEqual(@as(?usize, 7), parseDecimal("007"));
    try testing.expectEqual(@as(?usize, std.math.maxInt(usize)), parseDecimal(std.fmt.comptimePrint("{d}", .{std.math.maxInt(usize)})));
    for ([_][]const u8{ "", "+5", "-1", "1_0", " 5", "5 ", "5, 5", "abc", "0x5", "99999999999999999999999" }) |s| {
        try testing.expectEqual(@as(?usize, null), parseDecimal(s));
    }
}

test "parseHex: HEXDIG only, overflow is null" {
    try testing.expectEqual(@as(?usize, 0), parseHex("0"));
    try testing.expectEqual(@as(?usize, 0x1a), parseHex("1a"));
    try testing.expectEqual(@as(?usize, 0xFF), parseHex("Ff"));
    try testing.expectEqual(@as(?usize, std.math.maxInt(usize)), parseHex(std.fmt.comptimePrint("{x}", .{std.math.maxInt(usize)})));
    for ([_][]const u8{ "", "+5", "0_5", "0x5", " 5", "5 ", "zz", "-1", std.fmt.comptimePrint("{x}f", .{std.math.maxInt(usize)}) }) |s| {
        try testing.expectEqual(@as(?usize, null), parseHex(s));
    }
}

test "isHostValue: reg-name, IPv4, IP-literal, optional 0-5 digit port" {
    const ok = [_][]const u8{
        "",                "example.com", "example.com:8080", "x",       "127.0.0.1",
        "127.0.0.1:80",    "[::1]",       "[::1]:8080",       "[v1.fe]", "a%20b",
        "sub-d.e_l~i!m$s", "h:",          "h:65535",          "h:99999",
    };
    for (ok) |s| try testing.expect(isHostValue(s));
    const bad = [_][]const u8{
        "a b",     "a b/c",  "a/b",         "h:123456", "h:8a", "h:-1", ":80",  "[::1",
        "[]",      "[::1]x", "[::1]:a",     "a%2",      "a%zz", "a@b",  "a\tb", "x\x00",
        "h:80:90", "[::1]]", "caf\xc3\xa9",
    };
    for (bad) |s| try testing.expect(!isHostValue(s));
}

test "isAuthorityForm: host:port with a required 1-5 digit port" {
    try testing.expect(isAuthorityForm("example.com:443"));
    try testing.expect(isAuthorityForm("[::1]:8080"));
    try testing.expect(isAuthorityForm("10.0.0.1:1"));
    try testing.expect(!isAuthorityForm("example.com"));
    try testing.expect(!isAuthorityForm("example.com:"));
    try testing.expect(!isAuthorityForm("example.com:123456"));
    try testing.expect(!isAuthorityForm("/path"));
    try testing.expect(!isAuthorityForm(":443"));
}

test "isAbsoluteForm: scheme :// prefix" {
    try testing.expect(isAbsoluteForm("http://example.com/x"));
    try testing.expect(isAbsoluteForm("coap+tcp://h/"));
    try testing.expect(isAbsoluteForm("a1.-+://h"));
    try testing.expect(!isAbsoluteForm("/x"));
    try testing.expect(!isAbsoluteForm("1http://h"));
    try testing.expect(!isAbsoluteForm("://h"));
    try testing.expect(!isAbsoluteForm("ht_tp://h"));
    try testing.expect(!isAbsoluteForm("dump"));
}

test "splitAbsoluteForm: http(s) only, valid non-empty authority" {
    const Row = struct { target: []const u8, authority: []const u8, path: []const u8, query: []const u8, has_query: bool };
    const ok = [_]Row{
        .{ .target = "http://h/a?b=1", .authority = "h", .path = "/a", .query = "b=1", .has_query = true },
        .{ .target = "HTTPS://h", .authority = "h", .path = "", .query = "", .has_query = false },
        .{ .target = "http://h?x", .authority = "h", .path = "", .query = "x", .has_query = true },
        .{ .target = "http://h?", .authority = "h", .path = "", .query = "", .has_query = true },
        .{ .target = "http://h?a/b?c", .authority = "h", .path = "", .query = "a/b?c", .has_query = true },
        .{ .target = "http://h/", .authority = "h", .path = "/", .query = "", .has_query = false },
        .{ .target = "http://[::1]:80/x", .authority = "[::1]:80", .path = "/x", .query = "", .has_query = false },
        .{ .target = "http://Ex.COM:8080//a", .authority = "Ex.COM:8080", .path = "//a", .query = "", .has_query = false },
    };
    for (ok) |row| {
        const got = splitAbsoluteForm(row.target) orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings(row.authority, got.authority);
        try testing.expectEqualStrings(row.path, got.path);
        try testing.expectEqualStrings(row.query, got.query);
        try testing.expectEqual(row.has_query, got.has_query);
    }
    const bad = [_][]const u8{
        "",              "/x",              "h",         "http:/h",     "http:h",     "://h",               "ftp://h/",   "xhttp://h/",
        "http://",       "http:///x",       "http://?x", "http://u@h/", "http://:80", "http://h:99999999/", "http://h#f", "http://a b/",
        "http://u:p@h/", "/r?u=http://h/x",
    };
    for (bad) |t| try testing.expect(splitAbsoluteForm(t) == null);
}

test "chunkExtValid: R13 extension grammar" {
    const ok = [_][]const u8{
        "",       ";a",       ";a=b",           " ;a=b",        "\t; a = b",
        ";a;b=c", ";a=\"q\"", ";a=\"x y\\\"\"", ";foo=bar;baz", ";a=\"caf\xc3\xa9\"",
        ";a ;b",  ";a=b ;c",  ";a\t=\tb",
    };
    for (ok) |s| try testing.expect(chunkExtValid(s));
    const bad = [_][]const u8{
        " ",     "x",         " x",        ";",           ";=b",  ";a=",
        ";a\nb", ";a=b\rc",   ";a=\"open", ";a=\"\x00\"", ";a b", ";a=b c",
        "; ",    ";a=\"\\",   ";a=b;",     ";a=b ",       ";a ",  ";a\t",
        ";a;b ", ";a=\"q\" ",
    };
    for (bad) |s| try testing.expect(!chunkExtValid(s));
}
