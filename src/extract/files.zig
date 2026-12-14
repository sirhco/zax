//! Static file serving. `Files` is an extractor that answers with a file: small
//! ones are read into the request arena, large ones are sent from disk. It
//! handles conditional requests and byte ranges. `contentType` and `safeJoin`
//! are pure helpers.

const std = @import("std");
const response = @import("../http/response.zig");
const Response = response.Response;
const request = @import("../http/request.zig");
const Request = request.Request;
const Header = request.Header;
const Cleanup = @import("../http/cleanup.zig").Cleanup;
const conditional = @import("../http/conditional.zig");
const compress = @import("../compress.zig");

/// Largest file a `Files` without `cleanup` (one you build yourself) reads.
pub const default_max_file_size: usize = 16 * 1024 * 1024;

/// Content type by file extension; defaults to application/octet-stream.
pub fn contentType(path: []const u8) []const u8 {
    const dot = std.mem.lastIndexOfScalar(u8, path, '.') orelse return "application/octet-stream";
    const ext = path[dot + 1 ..];
    const map = .{
        .{ "html", "text/html; charset=utf-8" }, .{ "css", "text/css" },
        .{ "js", "text/javascript" },            .{ "json", "application/json" },
        .{ "svg", "image/svg+xml" },             .{ "png", "image/png" },
        .{ "jpg", "image/jpeg" },                .{ "jpeg", "image/jpeg" },
        .{ "gif", "image/gif" },                 .{ "txt", "text/plain; charset=utf-8" },
        .{ "ico", "image/x-icon" },              .{ "wasm", "application/wasm" },
    };
    inline for (map) |kv| if (std.mem.eql(u8, ext, kv[0])) return kv[1];
    return "application/octet-stream";
}

/// Join `requested` under `root`, rejecting traversal. Returns null if
/// `requested` is empty or has a `.`, `..`, empty, or backslash-containing
/// segment (blocking absolute paths, `..`, `./`, `//`). Arena-allocated result.
pub fn safeJoin(arena: std.mem.Allocator, root: []const u8, requested: []const u8) ?[]const u8 {
    if (requested.len == 0) return null;
    var it = std.mem.splitScalar(u8, requested, '/');
    while (it.next()) |seg| {
        if (seg.len == 0 or std.mem.eql(u8, seg, ".") or std.mem.eql(u8, seg, "..")) return null;
        if (std.mem.indexOfScalar(u8, seg, '\\') != null) return null;
        for (seg) |c| if (c < 0x20) return null; // reject NUL and other control bytes
    }
    return std.fmt.allocPrint(arena, "{s}/{s}", .{ root, requested }) catch null;
}

/// Pieces of a file in memory at a time while it is sent; a file no larger than
/// this is read at once.
const read_whole: u64 = 64 * 1024;
/// The same limit for text, which `compress` can only gzip in memory.
const read_whole_text: u64 = 1024 * 1024;

pub const Files = struct {
    io: std.Io,
    arena: std.mem.Allocator,
    /// The request whose conditions and range apply. Null: always the whole file,
    /// without `etag`, `last-modified` and `accept-ranges`.
    req: ?*const Request = null,
    /// Closes the file after it was sent. Null: every file is read into memory,
    /// up to `default_max_file_size`.
    cleanup: ?*Cleanup = null,

    pub const zax_is_extractor = true;
    pub const zax_is_body = false;

    pub fn fromContext(ctx: anytype) error{}!Files {
        return .{ .io = ctx.io, .arena = ctx.arena, .req = ctx.req, .cleanup = ctx.req.cleanup };
    }

    /// Serve an explicit (handler-controlled) file path, relative to the cwd.
    ///
    /// For GET and HEAD the response has `etag`, `last-modified` and
    /// `accept-ranges`, and the request's conditions and `Range` are honored: the
    /// result may also be a 304, 206 or 416, and a failed `If-Match` or
    /// `If-Unmodified-Since` is `error.PreconditionFailed` (412). Use `whole` for
    /// a response whose status or body you change, or that gets an `etag` of yours.
    ///
    /// A large file is sent from disk piece by piece (`pull_streamer` is set and
    /// `body` is empty).
    pub fn file(self: Files, path: []const u8) !Response {
        const io = self.io;
        const cwd = std.Io.Dir.cwd();
        // Before opening: opening a FIFO waits for a writer.
        const named = cwd.statFile(io, path, .{}) catch |e| return openError(e);
        if (named.kind != .file) return error.NotFound;
        const f = cwd.openFile(io, path, .{}) catch |e| return openError(e);
        var keep_open = false;
        defer if (!keep_open) f.close(io);
        const st = f.stat(io) catch return error.Internal;
        if (st.kind != .file) return error.NotFound;

        var resp: Response = .{ .content_type = contentType(path) };
        if (self.req == null and self.cleanup == null) {
            resp.body = try self.readToEnd(f);
            return resp;
        }
        var range: conditional.Range = .{ .start = 0, .end = st.size };
        if (self.req) |req| if (req.method == .GET or req.method == .HEAD) {
            // Never a time in the future (RFC 9110 §8.8.2.1).
            const now = @max(0, std.Io.Timestamp.now(io, .real).toSeconds());
            const v = conditional.Validators{
                .etag = try std.fmt.allocPrint(self.arena, "\"{x}-{x}\"", .{ @as(u96, @bitCast(st.mtime.nanoseconds)), st.size }),
                .modified = std.math.clamp(st.mtime.toSeconds(), 0, now),
            };
            var date: response.DateCache = .{};
            const headers = try self.arena.alloc(Header, 4);
            headers[0] = .{ .name = "etag", .value = v.etag };
            headers[1] = .{ .name = "last-modified", .value = try self.arena.dupe(u8, date.get(v.modified)) };
            headers[2] = .{ .name = "accept-ranges", .value = "bytes" };

            switch (conditional.evaluate(.{
                .if_match = try req.headerCombined(self.arena, "if-match"),
                .if_none_match = try req.headerCombined(self.arena, "if-none-match"),
                // Over several lines these are not valid dates, so they are ignored.
                .if_modified_since = try req.headerCombined(self.arena, "if-modified-since"),
                .if_unmodified_since = try req.headerCombined(self.arena, "if-unmodified-since"),
            }, v)) {
                .proceed => {},
                // The content type is not sent; `compress` looks at it.
                .not_modified => return .{ .status = .not_modified, .content_type = resp.content_type, .headers = headers[0..2] },
                .precondition_failed => return error.PreconditionFailed,
            }

            resp.headers = headers[0..3];
            if (try self.requestedRange(req, v, st.size)) |r| switch (r) {
                .whole => {},
                .unsatisfiable => {
                    headers[0] = .{ .name = "content-range", .value = try std.fmt.allocPrint(self.arena, "bytes */{d}", .{st.size}) };
                    return .{ .status = .range_not_satisfiable, .headers = headers[0..1] };
                },
                .partial => |p| {
                    range = p;
                    headers[3] = .{ .name = "content-range", .value = try std.fmt.allocPrint(self.arena, "bytes {d}-{d}/{d}", .{ p.start, p.end - 1, st.size }) };
                    resp.headers = headers;
                    resp.status = .partial_content;
                },
            };
        };

        const len = range.end - range.start;
        const text = resp.status == .ok and compress.isCompressible(resp.content_type);
        const limit: u64 = if (self.cleanup == null) default_max_file_size else if (text) read_whole_text else read_whole;
        if (len <= limit) {
            resp.body = try self.read(f, range);
            if (resp.body.len != len) {
                // It shrank since `stat`, or never had that size (files in /sys say
                // 4096): the headers do not describe what was read.
                if (resp.status != .ok) return error.Internal;
                resp.headers = &.{};
            }
            return resp;
        }
        const cleanup = self.cleanup orelse return error.PayloadTooLarge;
        const body = try self.arena.create(FileBody);
        body.* = .{ .io = io, .file = f, .offset = range.start };
        cleanup.add(&body.node);
        keep_open = true;
        resp.pull_streamer = .{ .context = body, .nextFn = &FileBody.next, .length = len };
        return resp;
    }

    /// Like `file`, but always the whole file, whatever the request's conditions
    /// and range say, and without the headers that invite them. For an error page, a
    /// template, or any other response whose status, body or `etag` you set.
    pub fn whole(self: Files, path: []const u8) !Response {
        var f = self;
        f.req = null;
        return f.file(path);
    }

    /// Safely serve `requested` under `root`, guarding TEXTUAL traversal
    /// (`..`/absolute/control bytes → 404). Note: symlinks inside `root` are
    /// followed (not resolved against `root`). Answers like `file`.
    pub fn dir(self: Files, root: []const u8, requested: []const u8) !Response {
        const joined = safeJoin(self.arena, root, requested) orelse return error.NotFound;
        return self.file(joined);
    }

    /// The range to send; null without a `Range` that applies.
    fn requestedRange(self: Files, req: *const Request, v: conditional.Validators, size: u64) !?conditional.RangeResult {
        if (req.method != .GET) return null;
        const value = try req.headerCombined(self.arena, "range") orelse return null;
        if (try req.headerCombined(self.arena, "if-range")) |cond| if (!conditional.ifRangeMatches(cond, v)) return null;
        return conditional.parseRange(value, size);
    }

    fn readToEnd(self: Files, f: std.Io.File) ![]const u8 {
        var buf: [4096]u8 = undefined;
        var r = f.reader(self.io, &buf);
        return r.interface.allocRemaining(self.arena, .limited(default_max_file_size)) catch |e| switch (e) {
            error.StreamTooLong => error.PayloadTooLarge,
            error.OutOfMemory => error.OutOfMemory,
            error.ReadFailed => error.Internal,
        };
    }

    /// The bytes of `range`, fewer if the file ends earlier.
    fn read(self: Files, f: std.Io.File, range: conditional.Range) ![]const u8 {
        const buf = try self.arena.alloc(u8, @intCast(range.end - range.start));
        const n = f.readPositionalAll(self.io, buf, range.start) catch return error.Internal;
        return buf[0..n];
    }
};

fn openError(e: anyerror) error{ NotFound, Forbidden, Internal } {
    return switch (e) {
        error.FileNotFound, error.NotDir, error.IsDir => error.NotFound,
        error.AccessDenied, error.PermissionDenied => error.Forbidden,
        else => error.Internal,
    };
}

/// An open file being sent. Lives in the request arena; `node` closes it.
const FileBody = struct {
    io: std.Io,
    file: std.Io.File,
    offset: u64,
    node: Cleanup.Node = .{ .func = close },

    fn next(context: *anyopaque, buf: []u8) response.PullResult {
        const self: *FileBody = @ptrCast(@alignCast(context));
        const n = self.file.readPositional(self.io, &.{buf}, self.offset) catch return .err;
        if (n == 0) return .err; // it shrank since `stat`
        self.offset += n;
        return .{ .chunk = n };
    }

    fn close(node: *Cleanup.Node) void {
        const self: *FileBody = @alignCast(@fieldParentPtr("node", node));
        self.file.close(self.io);
    }
};

const testing = std.testing;
const Io = std.Io;

test "Files.file reads an existing file and sets content type" {
    var threaded = Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const f = Files{ .io = io, .arena = arena.allocator() };
    const r = try f.file("build.zig"); // present at the repo root (test cwd)
    try testing.expect(std.mem.indexOf(u8, r.body, "pub fn build") != null);
    try testing.expectEqualStrings("application/octet-stream", r.content_type); // .zig unmapped
}

test "Files.file missing path -> NotFound" {
    var threaded = Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const f = Files{ .io = io, .arena = arena.allocator() };
    try testing.expectError(error.NotFound, f.file("this-does-not-exist.txt"));
}

test "Files.dir rejects traversal -> NotFound" {
    var threaded = Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const f = Files{ .io = io, .arena = arena.allocator() };
    try testing.expectError(error.NotFound, f.dir(".", "../secret"));
}

test "Files.dir serves a safe path under root" {
    var threaded = Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const f = Files{ .io = io, .arena = arena.allocator() };
    const r = try f.dir(".", "build.zig");
    try testing.expect(std.mem.indexOf(u8, r.body, "pub fn build") != null);
}

test "contentType maps known extensions, defaults otherwise" {
    try testing.expectEqualStrings("text/html; charset=utf-8", contentType("index.html"));
    try testing.expectEqualStrings("text/css", contentType("a/b/style.css"));
    try testing.expectEqualStrings("text/javascript", contentType("app.js"));
    try testing.expectEqualStrings("application/json", contentType("data.json"));
    try testing.expectEqualStrings("image/png", contentType("logo.png"));
    try testing.expectEqualStrings("application/octet-stream", contentType("noext"));
    try testing.expectEqualStrings("application/octet-stream", contentType("archive.tar.gz"));
}

test "safeJoin joins safe paths and rejects traversal" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try testing.expectEqualStrings("static/a/b.txt", safeJoin(a, "static", "a/b.txt").?);
    try testing.expect(safeJoin(a, "static", "") == null);
    try testing.expect(safeJoin(a, "static", "..") == null);
    try testing.expect(safeJoin(a, "static", "a/../x") == null);
    try testing.expect(safeJoin(a, "static", "/etc/passwd") == null);
    try testing.expect(safeJoin(a, "static", "./x") == null);
    try testing.expect(safeJoin(a, "static", "a//b") == null);
}

test "safeJoin rejects control bytes" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    try testing.expect(safeJoin(arena.allocator(), "static", "a\x00b") == null);
}

test "Files: a file that shrinks while it is sent ends in an error" {
    const io = testing.io;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const size = 200 * 1024;
    try tmp.dir.writeFile(io, .{ .sub_path = "f.bin", .data = try arena.allocator().alloc(u8, size) });
    const path = try std.fmt.allocPrint(arena.allocator(), ".zig-cache/tmp/{s}/f.bin", .{tmp.sub_path});

    var cleanup: Cleanup = .{};
    defer cleanup.run();
    const r = try (Files{ .io = io, .arena = arena.allocator(), .cleanup = &cleanup }).file(path);
    const ps = r.pull_streamer.?;
    try testing.expectEqual(@as(?u64, size), ps.length);
    const buf = try arena.allocator().alloc(u8, 150 * 1024);
    try testing.expectEqual(response.PullResult{ .chunk = buf.len }, ps.next(buf));
    var f = try tmp.dir.openFile(io, "f.bin", .{ .mode = .read_write });
    defer f.close(io);
    try f.setLength(io, 1000);
    try testing.expectEqual(response.PullResult.err, ps.next(buf[0 .. size - buf.len]));

    // Without `cleanup` nothing could close the file: it is read at once.
    try testing.expectEqual(@as(usize, 1000), (try (Files{ .io = io, .arena = arena.allocator() }).file(path)).body.len);
}

test "Files: a modification time in the future is sent as now" {
    const io = testing.io;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        var f = try tmp.dir.createFile(io, "f", .{});
        defer f.close(io);
        try f.setTimestamps(io, .{ .modify_timestamp = .{ .new = .{ .nanoseconds = 2145916800 * std.time.ns_per_s } } });
    }
    const path = try std.fmt.allocPrint(arena.allocator(), ".zig-cache/tmp/{s}/f", .{tmp.sub_path});
    const req = Request{ .method = .GET, .target = "/", .path = "/", .query = "", .version_minor = 1, .headers = &.{}, .body = "" };
    const before = std.Io.Timestamp.now(io, .real).toSeconds();
    const r = try (Files{ .io = io, .arena = arena.allocator(), .req = &req }).file(path);
    const sent = conditional.parseDate(r.headers[1].value).?;
    try testing.expect(sent >= before and sent <= before + 60);
}

test "Files: a file in /sys, which says it has 4096 bytes, is sent without validators" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const req = Request{ .method = .GET, .target = "/", .path = "/", .query = "", .version_minor = 1, .headers = &.{.{ .name = "if-none-match", .value = "\"x\"" }}, .body = "" };
    const r = (Files{ .io = testing.io, .arena = arena.allocator(), .req = &req }).file("/sys/kernel/mm/transparent_hugepage/enabled") catch |e| switch (e) {
        error.NotFound => return error.SkipZigTest, // not every kernel has it
        else => return e,
    };
    try testing.expectEqual(response.Status.ok, r.status);
    try testing.expect(r.body.len != 0 and r.body.len < 4096);
    try testing.expectEqual(@as(usize, 0), r.headers.len);
}
