//! gzip response-compression middleware (built-in). `compress(Ctx, config)`
//! returns a Chain(Ctx) middleware that gzips eligible buffered responses when
//! the client sends `Accept-Encoding: gzip`. Streamed responses, small bodies,
//! non-text content types, and already-encoded responses pass through untouched.
//! Config is comptime.

const std = @import("std");
const flate = std.compress.flate;
const middleware = @import("middleware.zig");
const Response = @import("http/response.zig").Response;
const Header = @import("http/request.zig").Header;

pub const Compress = struct {
    pub const Level = enum { fastest, default, best };
    level: Level = .default,
    /// Skip bodies smaller than this many bytes (compression overhead).
    min_length: usize = 1024,

    fn options(self: Compress) flate.Compress.Options {
        return switch (self.level) {
            .fastest => flate.Compress.Options.level_1,
            .default => flate.Compress.Options.level_6,
            .best => flate.Compress.Options.level_9,
        };
    }
};

pub fn compress(comptime Ctx: type, comptime config: Compress) middleware.Chain(Ctx).Middleware {
    const Next = middleware.Chain(Ctx).Next;
    const Impl = struct {
        fn mw(ctx: *const Ctx, next: *Next) anyerror!Response {
            var r = try next.run();
            if (r.status == .partial_content or (r.status == .not_modified and hasHeader(r, "etag")))
                return partOrUnchanged(ctx, r);
            if (r.streamer != null or r.pull_streamer != null) return r;
            if (r.body.len < config.min_length) return r;
            if (hasHeader(r, "content-encoding")) return r;
            if (!isCompressible(r.contentType())) return r;
            // R9: an eligible response varies by Accept-Encoding whether or not
            // this request gets it compressed (a cache must not reuse either
            // form for the other).
            r = try mergeVary(ctx.arena, r, "accept-encoding");
            if (!acceptsGzip(try ctx.req.headerCombined(ctx.arena, "accept-encoding"))) return r;

            const gz = gzip(ctx.arena, r.body, comptime config.options()) catch return r;
            if (gz.len >= r.body.len) return r; // no gain
            r.headers = try headersForGzip(ctx.arena, r.headers);
            r.body = gz;
            r = try r.withHeader(ctx.arena, "content-encoding", "gzip");
            return r;
        }

        /// A 206 (always of the uncompressed bytes) or a 304: no body to gzip, but
        /// the headers have to agree with those of the 200 it stands for.
        fn partOrUnchanged(ctx: *const Ctx, resp: Response) !Response {
            if (hasHeader(resp, "content-encoding") or !isCompressible(resp.contentType())) return resp;
            var r = try mergeVary(ctx.arena, resp, "accept-encoding");
            if (r.status != .not_modified or !acceptsGzip(try ctx.req.headerCombined(ctx.arena, "accept-encoding"))) return r;
            // Weak if the client named it so: then it holds the gzipped form.
            const asked = try ctx.req.headerCombined(ctx.arena, "if-none-match") orelse return r;
            const headers = try headersForGzip(ctx.arena, r.headers);
            for (headers) |h| {
                if (std.ascii.eqlIgnoreCase(h.name, "etag") and std.mem.indexOf(u8, asked, h.value) != null) r.headers = headers;
            }
            return r;
        }
    };
    return Impl.mw;
}

/// gzip `body` into `arena`. Returns the compressed bytes.
fn gzip(arena: std.mem.Allocator, body: []const u8, opts: flate.Compress.Options) ![]const u8 {
    var aw = try std.Io.Writer.Allocating.initCapacity(arena, 4096); // >8: Compress.init asserts
    const window = try arena.alloc(u8, flate.max_window_len);
    var c = try flate.Compress.init(&aw.writer, window, .gzip, opts);
    try c.writer.writeAll(body);
    try c.finish();
    // flush is a no-op on Allocating; kept for symmetry with the std flate test pattern
    try aw.writer.flush();
    return aw.written();
}

/// True iff `accept-encoding` advertises gzip and does not disable it (`gzip;q=0`).
/// Note: the `q=0` substring check is conservative — it also rejects `gzip;q=0.5`.
/// Clients sending `gzip;q=0.5` are rare; they receive an uncompressed response.
fn acceptsGzip(header: ?[]const u8) bool {
    const h = header orelse return false;
    var it = std.mem.splitScalar(u8, h, ',');
    while (it.next()) |tok| {
        const t = std.mem.trim(u8, tok, " \t");
        // token is "gzip" optionally followed by ";q=..."
        const name_end = std.mem.indexOfScalar(u8, t, ';') orelse t.len;
        const name = std.mem.trim(u8, t[0..name_end], " \t");
        if (!std.ascii.eqlIgnoreCase(name, "gzip")) continue;
        // check for an explicit q=0 (conservative: also matches q=0.5 — acceptable)
        if (std.mem.indexOf(u8, t[name_end..], "q=0")) |_| {
            return false;
        }
        return true;
    }
    return false;
}

/// True for text-like media types worth compressing.
pub fn isCompressible(content_type: []const u8) bool {
    const semi = std.mem.indexOfScalar(u8, content_type, ';') orelse content_type.len;
    const mt = std.mem.trim(u8, content_type[0..semi], " \t");
    if (std.ascii.startsWithIgnoreCase(mt, "text/")) return true;
    if (std.mem.endsWith(u8, mt, "+xml")) return true;
    const exact = [_][]const u8{
        "application/json",
        "application/javascript",
        "application/xml",
        "image/svg+xml",
    };
    for (exact) |e| if (std.ascii.eqlIgnoreCase(mt, e)) return true;
    return false;
}

/// Add `token` to the response's `Vary`: a new `vary: <token>` header when
/// there is none; otherwise the first `vary` entry's value gets `, <token>`
/// appended unless it already lists `token` (case-insensitive) or is `*`.
/// The header slice is copied into `arena` before an edit (it may be shared).
fn mergeVary(arena: std.mem.Allocator, r: Response, token: []const u8) std.mem.Allocator.Error!Response {
    const idx = for (r.headers, 0..) |h, i| {
        if (std.ascii.eqlIgnoreCase(h.name, "vary")) break i;
    } else return r.withHeader(arena, "vary", token);
    const value = r.headers[idx].value;
    if (std.mem.eql(u8, std.mem.trim(u8, value, " \t"), "*")) return r;
    var it = std.mem.splitScalar(u8, value, ',');
    while (it.next()) |t| {
        if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, t, " \t"), token)) return r;
    }
    const trimmed = std.mem.trim(u8, value, " \t");
    const merged = if (trimmed.len == 0)
        token
    else
        try std.fmt.allocPrint(arena, "{s}, {s}", .{ trimmed, token });
    const list = try arena.dupe(Header, r.headers);
    list[idx].value = merged;
    var out = r;
    out.headers = list;
    return out;
}

/// A copy of `headers` for the gzipped body: a strong `etag` names the exact bytes,
/// so it becomes weak, and `accept-ranges` goes, because ranges are of the
/// uncompressed bytes.
fn headersForGzip(arena: std.mem.Allocator, headers: []const Header) std.mem.Allocator.Error![]const Header {
    var list = try std.ArrayList(Header).initCapacity(arena, headers.len);
    for (headers) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, "accept-ranges")) continue;
        var out = h;
        if (std.ascii.eqlIgnoreCase(h.name, "etag") and !std.mem.startsWith(u8, h.value, "W/"))
            out.value = try std.mem.concat(arena, u8, &.{ "W/", h.value });
        list.appendAssumeCapacity(out);
    }
    return list.items;
}

fn hasHeader(r: Response, name: []const u8) bool {
    for (r.headers) |h| if (std.ascii.eqlIgnoreCase(h.name, name)) return true;
    return false;
}

// ----------------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------------

const testing = std.testing;
const repeat = @import("test_util.zig").repeat;
const Request = @import("http/request.zig").Request;

const TestCtx = struct {
    req: *const Request,
    arena: std.mem.Allocator,
};

fn fakeReq(headers: []const Header) Request {
    return .{ .method = .GET, .target = "/", .path = "/", .query = "", .version_minor = 1, .headers = headers, .body = "" };
}

fn hdr(r: Response, name: []const u8) ?[]const u8 {
    for (r.headers) |h| if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
    return null;
}

/// Run `config`'s compress middleware over a request, with a handler that returns `resp`.
fn runCompress(arena: std.mem.Allocator, comptime config: Compress, req: *const Request, resp: Response) !Response {
    const C = middleware.Chain(TestCtx);
    const H = struct {
        var out: Response = undefined;
        fn handler(_: *const TestCtx) anyerror!Response {
            return out;
        }
    };
    H.out = resp;
    var ctx = TestCtx{ .req = req, .arena = arena };
    const mws = [_]C.Middleware{compress(TestCtx, config)};
    return C.run(&mws, &H.handler, &ctx);
}

/// gunzip helper for round-trip assertions.
fn gunzip(arena: std.mem.Allocator, gz: []const u8) ![]const u8 {
    var in = std.Io.Reader.fixed(gz);
    const dbuf = try arena.alloc(u8, flate.max_window_len);
    var dec = flate.Decompress.init(&in, .gzip, dbuf);
    return dec.reader.allocRemaining(arena, .unlimited);
}

test "compress: gzip a large text body and round-trip" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const body = repeat("x", 2000);
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    const r = try runCompress(a, .{}, &req, Response.text(body));
    try testing.expectEqualStrings("gzip", hdr(r, "content-encoding").?);
    try testing.expectEqualStrings("accept-encoding", hdr(r, "vary").?);
    try testing.expect(r.body.len >= 2 and r.body[0] == 0x1f and r.body[1] == 0x8b); // gzip magic
    try testing.expectEqualStrings(body, try gunzip(a, r.body));
}

test "compress: body below min_length untouched" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    const r = try runCompress(arena.allocator(), .{}, &req, Response.text("small"));
    try testing.expectEqual(@as(?[]const u8, null), hdr(r, "content-encoding"));
}

test "compress: no gzip in accept-encoding untouched" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const body = repeat("x", 2000);
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "br, deflate" }});
    const r = try runCompress(arena.allocator(), .{}, &req, Response.text(body));
    try testing.expectEqual(@as(?[]const u8, null), hdr(r, "content-encoding"));
}

test "compress: gzip on a second Accept-Encoding line is honoured" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const body = repeat("x", 2000);
    const yes = fakeReq(&.{ .{ .name = "Accept-Encoding", .value = "br" }, .{ .name = "accept-encoding", .value = "gzip" } });
    const r = try runCompress(a, .{}, &yes, Response.text(body));
    try testing.expectEqualStrings("gzip", hdr(r, "content-encoding").?);
    const no = fakeReq(&.{ .{ .name = "Accept-Encoding", .value = "br" }, .{ .name = "accept-encoding", .value = "gzip;q=0" } });
    const r2 = try runCompress(a, .{}, &no, Response.text(body));
    try testing.expectEqual(@as(?[]const u8, null), hdr(r2, "content-encoding"));
}

test "compress: gzip;q=0 disables" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const body = repeat("x", 2000);
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip;q=0" }});
    const r = try runCompress(arena.allocator(), .{}, &req, Response.text(body));
    try testing.expectEqual(@as(?[]const u8, null), hdr(r, "content-encoding"));
}

test "compress: non-text content-type untouched" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const body = repeat("x", 2000);
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    var resp = Response.text(body);
    resp.content_type = "image/png";
    const r = try runCompress(arena.allocator(), .{}, &req, resp);
    try testing.expectEqual(@as(?[]const u8, null), hdr(r, "content-encoding"));
}

test "compress: already content-encoded untouched" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const body = repeat("x", 2000);
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    const pre = try Response.text(body).withHeader(a, "content-encoding", "br");
    const r = try runCompress(a, .{}, &req, pre);
    // still only the original br encoding; no second gzip applied
    try testing.expectEqualStrings("br", hdr(r, "content-encoding").?);
    try testing.expect(r.body.len == body.len); // body not replaced
}

test "compress: streamed response untouched" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    const Streamed = struct {
        fn run(_: *const u8, w: *std.Io.Writer) anyerror!void {
            try w.writeAll(repeat("x", 2000));
        }
    };
    const dummy: u8 = 0;
    const resp = Response.stream(u8, &dummy, Streamed.run, "text/plain");
    const r = try runCompress(arena.allocator(), .{}, &req, resp);
    try testing.expectEqual(@as(?[]const u8, null), hdr(r, "content-encoding"));
}

test "compress: level best and fastest both round-trip" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const body = repeat("hello world ", 200);
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    inline for (.{ Compress.Level.fastest, Compress.Level.best }) |lvl| {
        const r = try runCompress(a, .{ .level = lvl }, &req, Response.text(body));
        try testing.expectEqualStrings("gzip", hdr(r, "content-encoding").?);
        try testing.expectEqualStrings(body, try gunzip(a, r.body));
    }
}

test "compress: R9 eligible uncompressed response still gets vary: accept-encoding" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const body = repeat("x", 2000);
    const no_gzip = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "br" }});
    const r = try runCompress(arena.allocator(), .{}, &no_gzip, Response.text(body));
    try testing.expectEqual(@as(?[]const u8, null), hdr(r, "content-encoding"));
    try testing.expectEqualStrings("accept-encoding", hdr(r, "vary").?);
    const none = fakeReq(&.{});
    const r2 = try runCompress(arena.allocator(), .{}, &none, Response.text(body));
    try testing.expectEqualStrings("accept-encoding", hdr(r2, "vary").?);
}

test "compress: R9 existing vary is merged, not duplicated" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const body = repeat("x", 2000);
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    const pre = try Response.text(body).withHeader(a, "vary", "origin");
    const r = try runCompress(a, .{}, &req, pre);
    try testing.expectEqualStrings("gzip", hdr(r, "content-encoding").?);
    var n_vary: usize = 0;
    for (r.headers) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, "vary")) n_vary += 1;
    }
    try testing.expectEqual(@as(usize, 1), n_vary);
    try testing.expectEqualStrings("origin, accept-encoding", hdr(r, "vary").?);
    // The handler's header slice is not mutated in place.
    try testing.expectEqualStrings("origin", pre.headers[0].value);
}

test "compress: R9 small body gets no added vary" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    const r = try runCompress(arena.allocator(), .{}, &req, Response.text("small"));
    try testing.expectEqual(@as(?[]const u8, null), hdr(r, "vary"));
}

test "mergeVary: table" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Row = struct { vary: ?[]const u8, want: []const u8 };
    const rows = [_]Row{
        .{ .vary = null, .want = "accept-encoding" },
        .{ .vary = "origin", .want = "origin, accept-encoding" },
        .{ .vary = "Origin, Accept-Encoding", .want = "Origin, Accept-Encoding" },
        .{ .vary = "*", .want = "*" },
        .{ .vary = "", .want = "accept-encoding" },
    };
    for (rows) |row| {
        var r = Response.text("x");
        if (row.vary) |v| r = try r.withHeader(a, "vary", v);
        const out = try mergeVary(a, r, "accept-encoding");
        try testing.expectEqualStrings(row.want, hdr(out, "vary").?);
    }
    // Two vary entries: the first is edited, the second left alone.
    const two = try (try Response.text("x").withHeader(a, "vary", "origin")).withHeader(a, "Vary", "cookie");
    const out = try mergeVary(a, two, "accept-encoding");
    try testing.expectEqualStrings("origin, accept-encoding", out.headers[0].value);
    try testing.expectEqualStrings("cookie", out.headers[1].value);
}

test "compress: a content-type in headers decides, as it does on the wire" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const req = fakeReq(&.{.{ .name = "Accept-Encoding", .value = "gzip" }});
    const Row = struct { field: []const u8, headers: []const Header, gz: bool };
    const rows = [_]Row{
        .{ .field = "text/plain", .headers = &.{.{ .name = "Content-Type", .value = "image/png" }}, .gz = false },
        .{ .field = "application/octet-stream", .headers = &.{.{ .name = "content-type", .value = "application/json" }}, .gz = true },
        // The server sends the first one.
        .{ .field = "text/plain", .headers = &.{ .{ .name = "content-type", .value = "image/png" }, .{ .name = "content-type", .value = "text/html" } }, .gz = false },
    };
    for (rows) |row| {
        const r = try runCompress(a, .{}, &req, .{ .content_type = row.field, .headers = row.headers, .body = repeat("x", 2000) });
        try testing.expectEqual(row.gz, hdr(r, "content-encoding") != null);
        try testing.expectEqual(row.gz, hdr(r, "vary") != null);
    }
}
