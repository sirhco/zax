//! Conditional requests and byte ranges (RFC 9110 §13 and §14) as pure functions:
//! no I/O, no allocation. `Files` uses all of it, the `etag` middleware the
//! entity-tag comparison.

const std = @import("std");

/// What a representation is compared by.
pub const Validators = struct {
    /// Quoted entity-tag as sent in `etag`, with `W/` when weak.
    etag: []const u8,
    /// Modification time in whole seconds since the Unix epoch.
    modified: i64,
};

/// The precondition headers of one request; null when absent. The two lists are
/// the combined value of all their lines.
pub const Conditions = struct {
    if_match: ?[]const u8 = null,
    if_none_match: ?[]const u8 = null,
    if_modified_since: ?[]const u8 = null,
    if_unmodified_since: ?[]const u8 = null,
};

pub const Outcome = enum { proceed, not_modified, precondition_failed };

/// Evaluate the preconditions of a GET or HEAD in the order of RFC 9110 §13.2.2.
/// A date that does not parse is ignored, as are the date conditions when the
/// entity-tag condition they back up is present.
pub fn evaluate(c: Conditions, v: Validators) Outcome {
    if (c.if_match) |list| {
        if (!etagListMatches(list, v.etag, .strong)) return .precondition_failed;
    } else if (c.if_unmodified_since) |s| {
        if (parseDate(s)) |t| if (v.modified > t) return .precondition_failed;
    }
    if (c.if_none_match) |list| {
        if (etagListMatches(list, v.etag, .weak)) return .not_modified;
    } else if (c.if_modified_since) |s| {
        if (parseDate(s)) |t| if (v.modified <= t) return .not_modified;
    }
    return .proceed;
}

pub const Comparison = enum {
    /// Both tags are strong and identical.
    strong,
    /// The opaque parts are identical.
    weak,
};

/// Whether `tag` is in an `If-Match` / `If-None-Match` list, or the list is `*`.
/// A malformed element ends the list.
pub fn etagListMatches(list: []const u8, tag: []const u8, cmp: Comparison) bool {
    if (std.mem.eql(u8, std.mem.trim(u8, list, " \t"), "*")) return true;
    var rest = list;
    while (true) {
        rest = std.mem.trimStart(u8, rest, " \t,");
        const n = etagLen(rest) orelse return false;
        if (etagEqual(rest[0..n], tag, cmp)) return true;
        rest = rest[n..];
    }
}

/// Length of the entity-tag at the start of `s`. An opaque tag may hold commas.
fn etagLen(s: []const u8) ?usize {
    const open: usize = if (std.mem.startsWith(u8, s, "W/")) 2 else 0;
    if (s.len <= open or s[open] != '"') return null;
    const close = std.mem.indexOfScalarPos(u8, s, open + 1, '"') orelse return null;
    return close + 1;
}

fn etagEqual(a: []const u8, b: []const u8, cmp: Comparison) bool {
    const wa = std.mem.startsWith(u8, a, "W/");
    const wb = std.mem.startsWith(u8, b, "W/");
    if (cmp == .strong and (wa or wb)) return false;
    return std.mem.eql(u8, if (wa) a[2..] else a, if (wb) b[2..] else b);
}

/// Whether an `If-Range` value still names the current representation: an equal
/// strong entity-tag, or exactly the `last-modified` time.
pub fn ifRangeMatches(value: []const u8, v: Validators) bool {
    const s = std.mem.trim(u8, value, " \t");
    if (etagLen(s)) |n| return n == s.len and etagEqual(s, v.etag, .strong);
    const t = parseDate(s) orelse return false;
    return t == v.modified;
}

/// `end` is exclusive; `start < end <= size`.
pub const Range = struct { start: u64, end: u64 };

pub const RangeResult = union(enum) {
    /// Send the whole representation: not `bytes`, malformed, more than one
    /// range, or the representation is empty.
    whole,
    /// 416.
    unsatisfiable,
    partial: Range,
};

/// Parse a `Range` value for a representation of `size` bytes.
pub fn parseRange(value: []const u8, size: u64) RangeResult {
    const v = std.mem.trim(u8, value, " \t");
    const eq = std.mem.indexOfScalar(u8, v, '=') orelse return .whole;
    if (!std.ascii.eqlIgnoreCase(v[0..eq], "bytes")) return .whole;
    const spec = std.mem.trim(u8, v[eq + 1 ..], " \t");
    const dash = std.mem.indexOfScalar(u8, spec, '-') orelse return .whole;
    const first = spec[0..dash];
    const last = spec[dash + 1 ..];
    // Some clients send `bytes=0-` with every request.
    if (size == 0) return .whole;
    if (first.len == 0) {
        const n = parseDigits(last) orelse return .whole;
        if (n == 0) return .unsatisfiable;
        return .{ .partial = .{ .start = size -| n, .end = size } };
    }
    const start = parseDigits(first) orelse return .whole;
    const end = if (last.len == 0) std.math.maxInt(u64) else parseDigits(last) orelse return .whole;
    if (end < start) return .whole;
    if (start >= size) return .unsatisfiable;
    return .{ .partial = .{ .start = start, .end = @min(end +| 1, size) } };
}

/// One or more digits; a value too large for u64 becomes its maximum. A comma
/// is no digit, so several ranges do not parse.
fn parseDigits(s: []const u8) ?u64 {
    if (s.len == 0) return null;
    var n: u64 = 0;
    for (s) |c| {
        if (!std.ascii.isDigit(c)) return null;
        n = n *| 10 +| (c - '0');
    }
    return n;
}

const months = [12][]const u8{ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };

/// Parse an HTTP date (RFC 9110 §5.6.7) to seconds since the Unix epoch: the
/// current form `Sun, 06 Nov 1994 08:49:37 GMT` and the two obsolete ones,
/// `Sunday, 06-Nov-94 08:49:37 GMT` and `Sun Nov  6 08:49:37 1994`. The weekday is
/// not checked. Null if malformed.
pub fn parseDate(raw: []const u8) ?i64 {
    const s = std.mem.trim(u8, raw, " \t");
    if (std.mem.indexOfScalar(u8, s, ',')) |comma| {
        const r = s[comma + 1 ..];
        if (r.len == 25 and r[0] == ' ' and r[3] == ' ' and r[7] == ' ' and r[12] == ' ' and std.mem.eql(u8, r[21..], " GMT"))
            return fromParts(number(r[8..12]), r[4..7], number(r[1..3]), r[13..21]);
        if (r.len == 23 and r[0] == ' ' and r[3] == '-' and r[7] == '-' and r[10] == ' ' and std.mem.eql(u8, r[19..], " GMT")) {
            // Two digits: the years 1970 to 2069 (a fixed window needs no clock).
            const yy = number(r[8..10]) orelse return null;
            return fromParts(if (yy < 70) 2000 + yy else 1900 + yy, r[4..7], number(r[1..3]), r[11..19]);
        }
        return null;
    }
    if (s.len == 24 and s[3] == ' ' and s[7] == ' ' and s[10] == ' ' and s[19] == ' ')
        return fromParts(number(s[20..24]), s[4..7], number(if (s[8] == ' ') s[9..10] else s[8..10]), s[11..19]);
    return null;
}

fn number(s: []const u8) ?u32 {
    return @intCast(@min(parseDigits(s) orelse return null, std.math.maxInt(u32)));
}

/// `time` is `hh:mm:ss`; 60 is allowed for a leap second.
fn fromParts(year_: ?u32, month_name: []const u8, day_: ?u32, time: []const u8) ?i64 {
    const year = year_ orelse return null;
    const day = day_ orelse return null;
    const month: u32 = for (months, 1..) |m, i| {
        if (std.mem.eql(u8, m, month_name)) break @intCast(i);
    } else return null;
    if (time[2] != ':' or time[5] != ':') return null;
    const h = number(time[0..2]) orelse return null;
    const m = number(time[3..5]) orelse return null;
    const sec = number(time[6..8]) orelse return null;
    const leap = (year % 4 == 0 and year % 100 != 0) or year % 400 == 0;
    const month_days = [12]u32{ 31, if (leap) 29 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
    if (day == 0 or day > month_days[month - 1] or h > 23 or m > 59 or sec > 60) return null;
    // Days from the civil date, with the year starting in March.
    const y: i64 = @as(i64, year) - @intFromBool(month <= 2);
    const doy: i64 = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    const days = y * 365 + @divFloor(y, 4) - @divFloor(y, 100) + @divFloor(y, 400) + doy - 719468;
    return days * 86400 + @as(i64, h) * 3600 + @as(i64, m) * 60 + sec;
}

const testing = std.testing;

test "parseDate: the three forms, limits and malformed values" {
    const Row = struct { s: []const u8, t: ?i64 };
    for ([_]Row{
        .{ .s = "Sun, 06 Nov 1994 08:49:37 GMT", .t = 784111777 },
        .{ .s = "Sunday, 06-Nov-94 08:49:37 GMT", .t = 784111777 },
        .{ .s = "Sun Nov  6 08:49:37 1994", .t = 784111777 },
        .{ .s = "Sun Nov 16 08:49:37 1994", .t = 784975777 },
        .{ .s = " Thu, 01 Jan 1970 00:00:00 GMT ", .t = 0 },
        .{ .s = "Tue, 29 Feb 2028 12:00:00 GMT", .t = 1835438400 },
        .{ .s = "Fri, 31 Dec 9999 23:59:59 GMT", .t = 253402300799 },
        .{ .s = "Monday, 01-Jan-69 00:00:00 GMT", .t = 3124224000 },
        .{ .s = "Sat, 31 Dec 2016 23:59:60 GMT", .t = 1483228800 },
        .{ .s = "Wed, 29 Feb 2023 12:00:00 GMT", .t = null },
        .{ .s = "Sun, 00 Nov 1994 08:49:37 GMT", .t = null },
        .{ .s = "Sun, 06 nov 1994 08:49:37 GMT", .t = null },
        .{ .s = "Sun, 06 Nov 1994 24:00:00 GMT", .t = null },
        .{ .s = "Sun, 06 Nov 1994 08:49:37 UTC", .t = null },
        .{ .s = "Sun, 06 Nov 1994 08:49:37", .t = null },
        .{ .s = "Sun, +6 Nov 1994 08:49:37 GMT", .t = null },
        .{ .s = "784111777", .t = null },
        .{ .s = ",", .t = null },
        .{ .s = "", .t = null },
    }) |row| {
        errdefer std.debug.print("row: {s}\n", .{row.s});
        try testing.expectEqual(row.t, parseDate(row.s));
    }
}

test "parseDate reads back what DateCache writes" {
    var dc = @import("response.zig").DateCache{};
    var t: i64 = 0;
    while (t < 253402300799) : (t += 86399 * 1009) try testing.expectEqual(t, parseDate(dc.get(t)).?);
}

test "etagListMatches: lists, weak and strong comparison" {
    const Row = struct { list: []const u8, tag: []const u8 = "\"a\"", weak: bool, strong: bool };
    for ([_]Row{
        .{ .list = "\"a\"", .weak = true, .strong = true },
        .{ .list = "W/\"a\"", .weak = true, .strong = false },
        .{ .list = "\"a\"", .tag = "W/\"a\"", .weak = true, .strong = false },
        .{ .list = "W/\"a\"", .tag = "W/\"a\"", .weak = true, .strong = false },
        .{ .list = " \"x\" , \"a\",", .weak = true, .strong = true },
        .{ .list = "\"x\",,\"a\"", .weak = true, .strong = true },
        .{ .list = "\"x,\"a\"", .weak = false, .strong = false },
        .{ .list = "\"x,y\", \"a\"", .weak = true, .strong = true },
        .{ .list = "\"a,b\"", .tag = "\"a,b\"", .weak = true, .strong = true },
        .{ .list = " * ", .weak = true, .strong = true },
        .{ .list = "\"A\"", .weak = false, .strong = false },
        .{ .list = "w/\"a\"", .weak = false, .strong = false },
        .{ .list = "a", .weak = false, .strong = false },
        .{ .list = "\"", .weak = false, .strong = false },
        .{ .list = "W/", .weak = false, .strong = false },
        .{ .list = "", .weak = false, .strong = false },
    }) |row| {
        errdefer std.debug.print("row: {s}\n", .{row.list});
        try testing.expectEqual(row.weak, etagListMatches(row.list, row.tag, .weak));
        try testing.expectEqual(row.strong, etagListMatches(row.list, row.tag, .strong));
    }
}

test "evaluate: order and precedence" {
    const at = "Sun, 06 Nov 1994 08:49:37 GMT"; // 784111777
    const before = "Sun, 06 Nov 1994 08:49:36 GMT";
    const v = Validators{ .etag = "\"a\"", .modified = 784111777 };
    const Row = struct { c: Conditions, want: Outcome };
    for ([_]Row{
        .{ .c = .{}, .want = .proceed },
        .{ .c = .{ .if_none_match = "\"a\"" }, .want = .not_modified },
        .{ .c = .{ .if_none_match = "\"b\"" }, .want = .proceed },
        .{ .c = .{ .if_modified_since = at }, .want = .not_modified },
        .{ .c = .{ .if_modified_since = before }, .want = .proceed },
        .{ .c = .{ .if_modified_since = "soon" }, .want = .proceed },
        // If-None-Match decides alone.
        .{ .c = .{ .if_none_match = "\"b\"", .if_modified_since = at }, .want = .proceed },
        .{ .c = .{ .if_none_match = "\"a\"", .if_modified_since = before }, .want = .not_modified },
        .{ .c = .{ .if_match = "\"a\"" }, .want = .proceed },
        .{ .c = .{ .if_match = "*" }, .want = .proceed },
        .{ .c = .{ .if_match = "\"b\"" }, .want = .precondition_failed },
        .{ .c = .{ .if_match = "W/\"a\"" }, .want = .precondition_failed },
        .{ .c = .{ .if_unmodified_since = at }, .want = .proceed },
        .{ .c = .{ .if_unmodified_since = before }, .want = .precondition_failed },
        .{ .c = .{ .if_unmodified_since = "soon" }, .want = .proceed },
        // If-Match decides alone, and before If-None-Match.
        .{ .c = .{ .if_match = "\"a\"", .if_unmodified_since = before }, .want = .proceed },
        .{ .c = .{ .if_match = "\"b\"", .if_none_match = "\"a\"" }, .want = .precondition_failed },
        .{ .c = .{ .if_match = "\"a\"", .if_none_match = "\"a\"" }, .want = .not_modified },
    }, 0..) |row, i| {
        errdefer std.debug.print("row {d}\n", .{i});
        try testing.expectEqual(row.want, evaluate(row.c, v));
    }
}

test "ifRangeMatches: strong tags and exact dates only" {
    const strong = Validators{ .etag = "\"a\"", .modified = 784111777 };
    const weak = Validators{ .etag = "W/\"a\"", .modified = 784111777 };
    try testing.expect(ifRangeMatches("\"a\"", strong));
    try testing.expect(!ifRangeMatches("\"b\"", strong));
    try testing.expect(!ifRangeMatches("W/\"a\"", strong));
    try testing.expect(!ifRangeMatches("W/\"a\"", weak));
    try testing.expect(!ifRangeMatches("\"a\", \"b\"", strong));
    try testing.expect(!ifRangeMatches("*", strong));
    try testing.expect(ifRangeMatches("Sun, 06 Nov 1994 08:49:37 GMT", strong));
    try testing.expect(!ifRangeMatches("Sun, 06 Nov 1994 08:49:38 GMT", strong));
    try testing.expect(!ifRangeMatches("", strong));
}

test "parseRange" {
    const partial = struct {
        fn f(start: u64, end: u64) RangeResult {
            return .{ .partial = .{ .start = start, .end = end } };
        }
    }.f;
    const Row = struct { v: []const u8, size: u64 = 100, want: RangeResult };
    for ([_]Row{
        .{ .v = "bytes=0-0", .want = partial(0, 1) },
        .{ .v = "bytes=0-99", .want = partial(0, 100) },
        .{ .v = "bytes=10-19", .want = partial(10, 20) },
        .{ .v = "bytes=90-", .want = partial(90, 100) },
        .{ .v = "bytes=90-1000", .want = partial(90, 100) },
        .{ .v = "bytes=-5", .want = partial(95, 100) },
        .{ .v = "bytes=-1000", .want = partial(0, 100) },
        .{ .v = "BYTES= 1-2 ", .want = partial(1, 3) },
        .{ .v = "bytes=5-99999999999999999999999", .want = partial(5, 100) },
        .{ .v = "bytes=-99999999999999999999999", .want = partial(0, 100) },
        .{ .v = "bytes=100-", .want = .unsatisfiable },
        .{ .v = "bytes=100-200", .want = .unsatisfiable },
        .{ .v = "bytes=99999999999999999999999-", .want = .unsatisfiable },
        .{ .v = "bytes=-0", .want = .unsatisfiable },
        .{ .v = "bytes=0-18446744073709551615", .size = std.math.maxInt(u64), .want = partial(0, std.math.maxInt(u64)) },
        .{ .v = "bytes=5-4", .want = .whole },
        .{ .v = "bytes=0-1,5-6", .want = .whole },
        .{ .v = "bytes=0-1,", .want = .whole },
        .{ .v = "bytes=-", .want = .whole },
        .{ .v = "bytes=", .want = .whole },
        .{ .v = "bytes=a-b", .want = .whole },
        .{ .v = "bytes=+1-2", .want = .whole },
        .{ .v = "bytes=--1", .want = .whole },
        .{ .v = "bytes 0-1", .want = .whole },
        .{ .v = "items=0-1", .want = .whole },
        .{ .v = "", .want = .whole },
        .{ .v = "bytes=0-", .size = 0, .want = .whole },
        .{ .v = "bytes=-5", .size = 0, .want = .whole },
    }) |row| {
        errdefer std.debug.print("row: {s}\n", .{row.v});
        try testing.expectEqual(row.want, parseRange(row.v, row.size));
    }
}
