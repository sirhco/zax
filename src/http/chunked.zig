//! HTTP/1.1 chunked transfer-encoding wire framing.

const std = @import("std");
const syntax = @import("syntax.zig");
const Writer = std.Io.Writer;

/// Write one chunk: `<hexlen>\r\n<data>\r\n`. Empty `data` writes nothing — a
/// zero-length chunk is the end-of-stream marker (`writeTerminator`) and must
/// never be emitted for "no data this round".
pub fn writeChunk(w: *Writer, data: []const u8) Writer.Error!void {
    if (data.len == 0) return;
    try w.print("{x}\r\n", .{data.len});
    try w.writeAll(data);
    try w.writeAll("\r\n");
}

/// Write the end-of-stream marker `0\r\n\r\n`.
pub fn writeTerminator(w: *Writer) Writer.Error!void {
    try w.writeAll("0\r\n\r\n");
}

/// A `std.Io.Writer` that frames everything written through it as chunked
/// transfer-encoding onto an underlying writer. For the push streaming path
/// (`stream`/`sse`), whose handler writes bytes directly. Each drain/flush
/// emits one chunk; `finish()` flushes then writes the terminator. A drain
/// with nothing pending emits no chunk (a 0-length chunk would be the
/// end-of-stream marker).
pub const ChunkedWriter = struct {
    under: *Writer,
    interface: Writer,

    pub fn init(under: *Writer, buf: []u8) ChunkedWriter {
        return .{
            .under = under,
            .interface = .{
                .vtable = &.{ .drain = drain, .sendFile = std.Io.Writer.unimplementedSendFile },
                .buffer = buf,
            },
        };
    }

    pub fn writer(self: *ChunkedWriter) *Writer {
        return &self.interface;
    }

    /// Flush any buffered bytes as a final chunk, then write the terminator.
    pub fn finish(self: *ChunkedWriter) Writer.Error!void {
        try self.interface.flush();
        try writeTerminator(self.under);
    }

    fn drain(w: *Writer, data: []const []const u8, splat: usize) Writer.Error!usize {
        const self: *ChunkedWriter = @alignCast(@fieldParentPtr("interface", w));
        const slice = data[0 .. data.len - 1];
        const pattern = data[slice.len];
        var data_len: usize = pattern.len * splat;
        for (slice) |b| data_len += b.len;
        const total = w.end + data_len;
        if (total == 0) return 0; // nothing pending — never emit a 0-length chunk
        try self.under.print("{x}\r\n", .{total});
        if (w.end > 0) try self.under.writeAll(w.buffer[0..w.end]);
        for (slice) |b| try self.under.writeAll(b);
        var i: usize = 0;
        while (i < splat) : (i += 1) try self.under.writeAll(pattern);
        try self.under.writeAll("\r\n");
        w.end = 0;
        return data_len;
    }
};

pub const DecodeResult = union(enum) {
    /// Fully decoded. body_len = decoded bytes at buf[0..body_len];
    /// consumed = encoded bytes eaten (chunk sizes + data + CRLFs + terminator + trailers).
    done: struct { body_len: usize, consumed: usize },
    /// Buffer lacks a complete chunked body — read more and retry.
    incomplete,
    /// Malformed chunk framing → 400.
    malformed,
    /// Decoded length would exceed `max` → 413.
    too_large,
};

/// Decode a chunked request body IN PLACE. `buf` starts at the first chunk-size
/// line. On `.done`, the decoded body is buf[0..body_len]; bytes at
/// buf[consumed..] (a pipelined next request) are untouched. `max` caps decoded
/// length (0 = unbounded).
///
/// STRICT framing (RFC 9112 §7.1, R13): chunk-size is 1*HEXDIG (no sign, "_",
/// "0x" or leading space), what follows it on the line must be a valid
/// chunk-ext list (validated, then skipped), every line ends in CRLF (a bare LF
/// is malformed as soon as it is buffered), and each trailer line must be a
/// valid header field (validated, then discarded). A lenient decoder here would
/// disagree with a strict front-end about where the body ends.
///
/// TWO-PASS and REPEAT-SAFE: pass 1 validates framing + measures WITHOUT writing,
/// so calling this repeatedly on a growing buffer (incremental reads) never
/// corrupts the input — `.incomplete`/`.malformed`/`.too_large` leave `buf`
/// untouched. Only a complete body triggers pass 2 (the in-place compaction).
pub fn decodeInPlace(buf: []u8, max: usize) DecodeResult {
    // --- Pass 1: validate + measure, NO mutation ---
    var i: usize = 0;
    var total: usize = 0;
    const consumed = blk: {
        while (true) {
            // chunk-size [ chunk-ext ] CRLF
            const lf = std.mem.indexOfScalarPos(u8, buf, i, '\n') orelse return .incomplete;
            if (lf == i or buf[lf - 1] != '\r') return .malformed; // bare LF
            const line_end = lf - 1;
            const size_end = hexEnd(buf, i, line_end);
            const size = syntax.parseHex(buf[i..size_end]) orelse return .malformed; // empty or overflow
            if (!syntax.chunkExtValid(buf[size_end..line_end])) return .malformed;
            const data_start = lf + 1;
            if (size == 0) {
                // last chunk: trailer field lines up to the final empty line.
                var j = data_start;
                while (true) {
                    const tlf = std.mem.indexOfScalarPos(u8, buf, j, '\n') orelse return .incomplete;
                    if (tlf == j or buf[tlf - 1] != '\r') return .malformed; // bare LF
                    if (tlf - 1 == j) break :blk tlf + 1; // empty line → end of body
                    if (!trailerLineValid(buf[j .. tlf - 1])) return .malformed;
                    j = tlf + 1;
                }
            }
            // Use subtraction to avoid usize overflow on attacker-supplied size.
            // data_start <= buf.len always holds (line_end was found within buf).
            if (size > buf.len - data_start) return .incomplete;
            if (buf.len - data_start - size < 2) return .incomplete;
            if (buf[data_start + size] != '\r' or buf[data_start + size + 1] != '\n') return .malformed;
            // total <= max invariant: total starts 0; each iteration adds size only
            // after this guard, so total <= max always when the guard runs.
            if (max != 0 and size > max - total) return .too_large;
            total += size;
            i = data_start + size + 2;
        }
    };

    // --- Pass 2: compact in place (forward copy, dest <= src) ---
    var ri: usize = 0;
    var w: usize = 0;
    while (true) {
        const line_end = std.mem.indexOfPos(u8, buf, ri, "\r\n").?;
        const size = syntax.parseHex(buf[ri..hexEnd(buf, ri, line_end)]).?; // validated in pass 1
        const data_start = line_end + 2;
        if (size == 0) break;
        std.mem.copyForwards(u8, buf[w .. w + size], buf[data_start .. data_start + size]);
        w += size;
        ri = data_start + size + 2;
    }
    return .{ .done = .{ .body_len = w, .consumed = consumed } };
}

/// One past the run of HEXDIG starting at buf[start], bounded by `end`.
fn hexEnd(buf: []const u8, start: usize, end: usize) usize {
    var k = start;
    while (k < end and std.ascii.isHex(buf[k])) k += 1;
    return k;
}

/// A trailer line follows the request-header rules (R6/R7): token name
/// immediately followed by ':', then a field value.
fn trailerLineValid(line: []const u8) bool {
    const colon = std.mem.indexOfScalar(u8, line, ':') orelse return false;
    return syntax.isToken(line[0..colon]) and
        syntax.isFieldValue(std.mem.trim(u8, line[colon + 1 ..], " \t"));
}

const testing = std.testing;
const repeat = @import("../test_util.zig").repeat;

test "ChunkedWriter frames each flush as a chunk + finish emits terminator" {
    var under_buf: [128]u8 = undefined;
    var under = Writer.fixed(&under_buf);

    var cw_buf: [64]u8 = undefined;
    var cw = ChunkedWriter.init(&under, &cw_buf);
    const w = cw.writer();

    try w.writeAll("ab");
    try w.flush(); // → "2\r\nab\r\n"
    try w.writeAll("cde");
    try cw.finish(); // flush "cde" → "3\r\ncde\r\n", then terminator "0\r\n\r\n"

    try testing.expectEqualStrings("2\r\nab\r\n3\r\ncde\r\n0\r\n\r\n", under.buffered());
}

test "ChunkedWriter: empty flush emits no chunk" {
    var under_buf: [64]u8 = undefined;
    var under = Writer.fixed(&under_buf);
    var cw_buf: [32]u8 = undefined;
    var cw = ChunkedWriter.init(&under, &cw_buf);
    try cw.writer().flush(); // nothing buffered → no chunk
    try cw.finish(); // just the terminator
    try testing.expectEqualStrings("0\r\n\r\n", under.buffered());
}

test "writeChunk frames hex length + CRLFs" {
    var buf: [64]u8 = undefined;
    var w = Writer.fixed(&buf);
    try writeChunk(&w, "hi");
    try testing.expectEqualStrings("2\r\nhi\r\n", w.buffered());
}

test "writeChunk uses lowercase hex for larger lengths" {
    var buf: [64]u8 = undefined;
    var w = Writer.fixed(&buf);
    const data = repeat("x", 26); // 26 = 0x1a
    try writeChunk(&w, data);
    try testing.expect(std.mem.startsWith(u8, w.buffered(), "1a\r\n"));
    try testing.expect(std.mem.endsWith(u8, w.buffered(), "\r\n"));
}

test "writeChunk with empty data writes nothing" {
    var buf: [64]u8 = undefined;
    var w = Writer.fixed(&buf);
    try writeChunk(&w, "");
    try testing.expectEqual(@as(usize, 0), w.buffered().len);
}

test "writeTerminator is 0 CRLF CRLF" {
    var buf: [16]u8 = undefined;
    var w = Writer.fixed(&buf);
    try writeTerminator(&w);
    try testing.expectEqualStrings("0\r\n\r\n", w.buffered());
}

test "decodeInPlace: single chunk" {
    var buf = "5\r\nhello\r\n0\r\n\r\n".*;
    const r = decodeInPlace(&buf, 0);
    try std.testing.expect(r == .done);
    try std.testing.expectEqual(@as(usize, 5), r.done.body_len);
    try std.testing.expectEqual(buf.len, r.done.consumed);
    try std.testing.expectEqualStrings("hello", buf[0..r.done.body_len]);
}

test "decodeInPlace: multi-chunk concatenates" {
    var buf = "5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n".*;
    const r = decodeInPlace(&buf, 0);
    try std.testing.expectEqualStrings("hello world", buf[0..r.done.body_len]);
    try std.testing.expectEqual(buf.len, r.done.consumed);
}

test "decodeInPlace: chunk extension skipped" {
    var buf = "5;foo=bar\r\nhello\r\n0\r\n\r\n".*;
    const r = decodeInPlace(&buf, 0);
    try std.testing.expectEqualStrings("hello", buf[0..r.done.body_len]);
}

test "decodeInPlace: trailers skipped, counted in consumed" {
    var buf = "5\r\nhello\r\n0\r\nX-Trace: 1\r\n\r\n".*;
    const r = decodeInPlace(&buf, 0);
    try std.testing.expectEqualStrings("hello", buf[0..r.done.body_len]);
    try std.testing.expectEqual(buf.len, r.done.consumed);
}

test "decodeInPlace: empty body" {
    var buf = "0\r\n\r\n".*;
    const r = decodeInPlace(&buf, 0);
    try std.testing.expectEqual(@as(usize, 0), r.done.body_len);
    try std.testing.expectEqual(buf.len, r.done.consumed);
}

test "decodeInPlace: incomplete (no terminator)" {
    var buf = "5\r\nhel".*;
    try std.testing.expect(decodeInPlace(&buf, 0) == .incomplete);
}

test "decodeInPlace: incomplete (data shorter than size)" {
    var buf = "5\r\nhi\r\n".*;
    try std.testing.expect(decodeInPlace(&buf, 0) == .incomplete);
}

test "decodeInPlace: malformed hex size" {
    var buf = "zz\r\nhello\r\n0\r\n\r\n".*;
    try std.testing.expect(decodeInPlace(&buf, 0) == .malformed);
}

test "decodeInPlace: malformed missing data CRLF" {
    var buf = "5\r\nhelloXX0\r\n\r\n".*;
    try std.testing.expect(decodeInPlace(&buf, 0) == .malformed);
}

test "decodeInPlace: too_large" {
    var buf = "5\r\nhello\r\n0\r\n\r\n".*;
    try std.testing.expect(decodeInPlace(&buf, 4) == .too_large);
}

test "decodeInPlace: oversized chunk size does not overflow" {
    var buf = std.fmt.comptimePrint("{x}\r\nhi\r\n0\r\n\r\n", .{std.math.maxInt(usize) - 1}).*;
    // Must NOT panic; size far exceeds buffer → incomplete, never a crash.
    const r = decodeInPlace(&buf, 0);
    try std.testing.expect(r == .incomplete);
}

test "decodeInPlace: R13 strict framing table" {
    const Row = struct { raw: []const u8, want: std.meta.Tag(DecodeResult) };
    const rows = [_]Row{
        .{ .raw = "5\r\nhello\r\n0\r\n\r\n", .want = .done },
        .{ .raw = "5 ;a=b\r\nhello\r\n0\r\n\r\n", .want = .done },
        .{ .raw = "5;a=\"q s\";b\r\nhello\r\n0;z\r\n\r\n", .want = .done },
        .{ .raw = "5\r\nhello\r\n0\r\nX-T: 1\r\nY:\r\n\r\n", .want = .done },
        .{ .raw = "A\r\n0123456789\r\n0\r\n\r\n", .want = .done },
        // chunk-size: 1*HEXDIG only.
        .{ .raw = "+5\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "0_5\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "0x5\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = " 5\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "FFFFFFFFFFFFFFFFF1\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        // chunk-ext grammar.
        .{ .raw = "5 x\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "5;\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "5;a\nb\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "5;a=\"open\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        .{ .raw = "5;a\x00\r\nhello\r\n0\r\n\r\n", .want = .malformed },
        // line endings.
        .{ .raw = "5\nhello\n0\n\n", .want = .malformed },
        .{ .raw = "5\r\nhello\r\n0\n\n", .want = .malformed },
        .{ .raw = "5\r\nhello\r\n0\r\n\n", .want = .malformed },
        .{ .raw = "5\r\nhello\n\n", .want = .malformed }, // missing CRLF after data
        // trailers follow the header-field rules.
        .{ .raw = "0\r\nX T: 1\r\n\r\n", .want = .malformed },
        .{ .raw = "0\r\n: v\r\n\r\n", .want = .malformed },
        .{ .raw = "0\r\nNoColon\r\n\r\n", .want = .malformed },
        .{ .raw = "0\r\n folded: v\r\n\r\n", .want = .malformed },
        .{ .raw = "0\r\nX: a\x01\r\n\r\n", .want = .malformed },
        .{ .raw = "0\r\nX: a\rb\r\n\r\n", .want = .malformed },
        // still incomplete (not yet decidable).
        .{ .raw = "5", .want = .incomplete },
        .{ .raw = "5\r", .want = .incomplete },
        .{ .raw = "5\r\nhel", .want = .incomplete },
        .{ .raw = "0\r\nX-T: 1\r\n", .want = .incomplete },
    };
    for (rows) |row| {
        var buf: [128]u8 = undefined;
        @memcpy(buf[0..row.raw.len], row.raw);
        const got = decodeInPlace(buf[0..row.raw.len], 0);
        if (got != row.want) {
            std.debug.print("got {s}, want {s}: {f}\n", .{ @tagName(got), @tagName(row.want), std.ascii.hexEscape(row.raw, .lower) });
            return error.TestUnexpectedResult;
        }
    }
}

test "decodeInPlace: a bare LF is malformed before the chunk line completes" {
    var buf = "5\nhel".*;
    try testing.expect(decodeInPlace(&buf, 0) == .malformed);
}

test "fuzz: decodeInPlace never panics on arbitrary input" {
    try std.testing.fuzz({}, struct {
        fn one(_: void, smith: *std.testing.Smith) anyerror!void {
            var buf: [8192]u8 = undefined;
            const n = smith.sliceWithHash(&buf, 0x9002);
            _ = decodeInPlace(buf[0..n], 4096); // bounded max
            const n2 = smith.sliceWithHash(&buf, 0x9003);
            _ = decodeInPlace(buf[0..n2], 0); // unbounded max
        }
    }.one, .{
        .corpus = &.{
            "5\r\nhello\r\n0\r\n\r\n",
            "5;ext=1\r\nhello\r\n0\r\nX-T: 1\r\n\r\n",
            "0\r\n\r\n",
            "zz\r\nbad\r\n",
            "fffffffffffffffe\r\nhi\r\n0\r\n\r\n",
            "",
            // Audit probe bodies (h11audit/probe.py).
            "5;foo=bar\r\nhello\r\n0\r\n\r\n",
            "5\r\nhello\r\n0\r\nX-T: 1\r\n\r\n",
            "FFFFFFFFFFFFFFFFF1\r\nhello\r\n0\r\n\r\n",
            "0_5\r\nhello\r\n0\r\n\r\n",
            "+5\r\nhello\r\n0\r\n\r\n",
            "0x5\r\nhello\r\n0\r\n\r\n",
            "5\nhello\n0\n\n",
            "5\r\nhelloXX0\r\n\r\n",
            "5;a\nb\r\nhello\r\n0\r\n\r\n",
        },
    });
}
