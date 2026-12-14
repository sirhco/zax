//! HTTP/2 end to end: a real server on loopback and a small client. Ports 18500-18505,
//! 18507 and 18508; with the evented backend 18530-18535 and 18537.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const net = Io.net;
const testing = std.testing;
const frame = @import("frame.zig");
const hpack = @import("hpack.zig");
const server = @import("../server.zig");
const observe = @import("../observe.zig");
const Response = @import("../http/response.zig").Response;
const PullResult = @import("../http/response.zig").PullResult;
const Cleanup = @import("../http/cleanup.zig").Cleanup;
const Request = @import("../http/request.zig").Request;
const State = @import("../extract/state.zig").State;
const Alloc = @import("../extract/alloc.zig").Alloc;
const Bytes = @import("../extract/bytes.zig").Bytes;
const Files = @import("../extract/files.zig").Files;
const compress = @import("../compress.zig").compress;
const Flags = frame.Flags;
const FrameHeader = frame.FrameHeader;

/// The client. Streams 1 to 63; every failure is a test failure.
pub const Client = struct {
    r: *Io.Reader,
    w: *Io.Writer,
    decoder: hpack.Decoder = .{},
    /// By stream number / 2.
    got: [32]Got = @splat(.{}),
    goaway: ?frame.ErrorCode = null,
    /// Give the server new window for what arrives.
    top_up: bool = true,

    pub const Got = struct {
        status: u16 = 0,
        /// "name: value" lines.
        head: std.ArrayList(u8) = .empty,
        body: std.ArrayList(u8) = .empty,
        data_frames: usize = 0,
        ended: bool = false,
        reset: ?frame.ErrorCode = null,

        pub fn has(self: *const Got, line: []const u8) bool {
            var it = std.mem.tokenizeScalar(u8, self.head.items, '\n');
            while (it.next()) |l| if (std.mem.startsWith(u8, l, line)) return true;
            return false;
        }

        pub fn field(self: *Got, name: []const u8, value: []const u8) void {
            if (std.mem.eql(u8, name, ":status")) self.status = std.fmt.parseInt(u16, value, 10) catch 0;
            self.head.print(testing.allocator, "{s}: {s}\n", .{ name, value }) catch {};
        }
    };

    pub fn deinit(c: *Client) void {
        for (&c.got) |*g| {
            g.head.deinit(testing.allocator);
            g.body.deinit(testing.allocator);
        }
    }

    /// `initial`: what each stream may send us at first.
    pub fn start(c: *Client, initial: u31) !void {
        try c.w.writeAll(frame.preface);
        try c.settings(initial);
    }

    fn settings(c: *Client, initial: u31) !void {
        var s: [6]u8 = .{ 0, 4, 0, 0, 0, 0 };
        std.mem.writeInt(u32, s[2..6], initial, .big);
        try c.put(.settings, 0, 0, &s);
        try c.w.flush();
    }

    pub fn put(c: *Client, kind: frame.Type, flags: u8, id: u31, payload: []const u8) !void {
        try c.w.writeAll(&(FrameHeader{ .len = @intCast(payload.len), .type = kind, .flags = flags, .stream = id }).bytes());
        try c.w.writeAll(payload);
    }

    pub fn window(c: *Client, id: u31, n: u32) !void {
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, n, .big);
        try c.put(.window_update, 0, id, &b);
        try c.w.flush();
    }

    pub fn request(c: *Client, id: u31, method: []const u8, path: []const u8, extra: []const [2][]const u8, body: []const u8) !void {
        try c.add(id, method, path, extra, body);
        try c.w.flush();
    }

    /// Like `request`, but leaves together with what follows.
    fn add(c: *Client, id: u31, method: []const u8, path: []const u8, extra: []const [2][]const u8, body: []const u8) !void {
        const gpa = testing.allocator;
        var block: std.ArrayList(u8) = .empty;
        defer block.deinit(gpa);
        for ([_][2][]const u8{ .{ ":method", method }, .{ ":scheme", "http" }, .{ ":authority", "x" }, .{ ":path", path } }) |f| try hpack.encode(gpa, &block, f[0], f[1]);
        for (extra) |f| try hpack.encode(gpa, &block, f[0], f[1]);
        try c.put(.headers, Flags.end_headers | @as(u8, if (body.len == 0) Flags.end_stream else 0), id, block.items);
        if (body.len != 0) try c.put(.data, Flags.end_stream, id, body);
    }

    pub fn get(c: *Client, id: u31, path: []const u8) !void {
        try c.request(id, "GET", path, &.{}, "");
    }

    /// Read one frame. `error.EndOfStream` when the server closed.
    pub fn pump(c: *Client) !void {
        const gpa = testing.allocator;
        const h = FrameHeader.parse(try c.r.takeArray(frame.header_len));
        const payload = try c.r.take(h.len);
        const g = &c.got[@min(h.stream / 2, c.got.len - 1)];
        switch (h.type) {
            .settings => if (h.flags & Flags.ack == 0) {
                try c.put(.settings, Flags.ack, 0, "");
                try c.w.flush();
            },
            .headers => {
                try testing.expect(h.flags & Flags.end_headers != 0);
                const scratch = try gpa.alloc(u8, hpack.Decoder.scratchLen(payload.len));
                defer gpa.free(scratch);
                try c.decoder.decode(payload, scratch, g);
            },
            .data => {
                try g.body.appendSlice(gpa, payload);
                g.data_frames += 1;
                if (c.top_up and payload.len != 0) {
                    try c.window(0, h.len);
                    if (h.flags & Flags.end_stream == 0) try c.window(h.stream, h.len);
                }
            },
            .rst_stream => g.reset = @fromBackingInt(std.mem.readInt(u32, payload[0..4], .big)),
            .goaway => c.goaway = @fromBackingInt(std.mem.readInt(u32, payload[4..8], .big)),
            .window_update, .ping => {},
            else => return error.TestUnexpectedResult,
        }
        if ((h.type == .headers or h.type == .data) and h.flags & Flags.end_stream != 0) g.ended = true;
    }

    pub fn wait(c: *Client, id: u31) !*Got {
        const g = &c.got[id / 2];
        while (!g.ended and g.reset == null) try c.pump();
        return g;
    }

    /// The whole exchange.
    pub fn fetch(c: *Client, id: u31, path: []const u8) !*Got {
        try c.get(id, path);
        return c.wait(id);
    }

    fn waitClose(c: *Client) !void {
        while (true) c.pump() catch |e| switch (e) {
            error.EndOfStream, error.ReadFailed, error.WriteFailed => return,
            else => return e,
        };
    }
};

/// A `Client` on a plain connection.
const Plain = struct {
    io: Io,
    stream: net.Stream,
    sr: net.Stream.Reader,
    sw: net.Stream.Writer,
    rb: [frame.header_len + frame.max_payload]u8 = undefined,
    wb: [4096]u8 = undefined,
    c: Client,

    fn open(io: Io, port: u16) !*Plain {
        const p = try testing.allocator.create(Plain);
        errdefer testing.allocator.destroy(p);
        var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
        p.* = .{ .io = io, .stream = try addr.connect(io, .{ .mode = .stream }), .sr = undefined, .sw = undefined, .c = undefined };
        // A server that does not answer fails the test instead of hanging it.
        @import("../sock_writer.zig").setTimeout(p.stream.socket.handle, .receive, 20_000);
        // Otherwise small frames wait for the server's delayed ACKs, 40 ms each on Linux.
        const one: c_int = 1;
        if (builtin.os.tag == .linux) {
            _ = std.os.linux.setsockopt(p.stream.socket.handle, std.posix.IPPROTO.TCP, @intCast(std.posix.TCP.NODELAY), @ptrCast(&one), @sizeOf(c_int));
        } else {
            _ = std.c.setsockopt(p.stream.socket.handle, std.posix.IPPROTO.TCP, std.posix.TCP.NODELAY, &one, @sizeOf(c_int));
        }
        p.sr = p.stream.reader(io, &p.rb);
        p.sw = p.stream.writer(io, &p.wb);
        p.c = .{ .r = &p.sr.interface, .w = &p.sw.interface };
        return p;
    }

    fn close(p: *Plain) void {
        p.c.deinit();
        p.stream.close(p.io);
        testing.allocator.destroy(p);
    }
};

// The server -------------------------------------------------------------------

const Shared = struct {
    io: Io,
    gate: std.atomic.Value(bool) = .init(false),
    started: std.atomic.Value(usize) = .init(0),
    cleaned: std.atomic.Value(usize) = .init(0),
    records: std.atomic.Value(usize) = .init(0),
    bytes: std.atomic.Value(usize) = .init(0),

    fn waitFor(self: *const Shared, v: *const std.atomic.Value(usize), n: usize) !void {
        for (0..1000) |_| {
            if (v.load(.acquire) >= n) return;
            try Io.sleep(self.io, .fromMilliseconds(10), .awake);
        }
        return error.TestTimeout;
    }
};
const App = server.App(*Shared);

fn text() Response {
    return Response.text("hello");
}
fn echo(b: Bytes) Response {
    return Response.text(b.value);
}
fn nothing() Response {
    return Response.fromStatus(.no_content);
}
fn failing() !Response {
    return error.Conflict;
}
fn splitting(a: Alloc) !Response {
    return Response.text("x").withHeader(a.value, "x-a", "1\r\nx-b: 2");
}
fn moved() Response {
    return Response.redirect(.found, "/next");
}
fn headers(a: Alloc) !Response {
    var r = Response.text("x");
    for ([_][2][]const u8{ .{ "X-Upper", " v " }, .{ "Connection", "close" }, .{ "Transfer-Encoding", "chunked" }, .{ "Content-Length", "7" }, .{ "Set-Cookie", "a=1" }, .{ "set-cookie", "b=2" } }) |h|
        r = try r.withHeader(a.value, h[0], h[1]);
    return r;
}
const long_text: [5000]u8 = @splat('t');
fn longText() Response {
    return Response.text(&long_text);
}
const long_value: [40_000]u8 = @splat('v');
fn longHeader(a: Alloc) !Response {
    return Response.text("x").withHeader(a.value, "x-long", &long_value);
}
fn fields(ctx: *const App.Context, next: *App.Next) anyerror!Response {
    _ = next;
    const r = ctx.req;
    return Response.text(try std.fmt.allocPrint(ctx.arena, "{d}.{d} {s} {s}", .{ r.version_major, r.version_minor, r.header("Host") orelse "-", r.header("cookie") orelse "-" }));
}

fn write(_: *const u8, w: *Io.Writer) anyerror!void {
    for (0..3) |i| {
        try w.print("part{d} ", .{i});
        try w.flush();
    }
    try w.splatByteAll('s', 10_000);
}
fn pushed() Response {
    return Response.stream(u8, &0, write, "text/plain");
}
fn writeSome(_: *const u8, w: *Io.Writer) anyerror!void {
    try w.writeAll("some");
    try w.flush();
    return error.Broken;
}
fn broken() Response {
    return Response.stream(u8, &0, writeSome, "text/plain");
}

/// A body from a pull stream: `left` bytes, or nothing at all for ever.
const Source = struct {
    shared: *Shared,
    node: Cleanup.Node = .{ .func = over },
    left: usize,
    calls: usize = 0,
    ready: bool = true,

    fn next(s: *Source, buf: []u8) PullResult {
        s.calls += 1;
        if (!s.ready) return .{ .chunk = 0 };
        if (s.left == 0) return .done;
        if (s.calls % 8 == 0) return .{ .chunk = 0 };
        const n = @min(buf.len, s.left);
        for (buf[0..n], 0..) |*b, i| b.* = @truncate((s.left - i) / 7);
        s.left -= n;
        return .{ .chunk = n };
    }
    fn over(node: *Cleanup.Node) void {
        const s: *Source = @alignCast(@fieldParentPtr("node", node));
        _ = s.shared.cleaned.fetchAdd(1, .acq_rel);
    }
    fn response(ctx: *const App.Context, left: usize, sized: bool, ready: bool) !Response {
        const s = try ctx.arena.create(Source);
        s.* = .{ .shared = ctx.state, .left = left, .ready = ready };
        ctx.req.cleanup.?.add(&s.node);
        _ = ctx.state.started.fetchAdd(1, .acq_rel);
        var r = Response.streamPull(Source, s, next, "application/octet-stream");
        if (sized) r.pull_streamer.?.length = left;
        return r;
    }
};
const big_len = 300_000;
const huge_len = 64 << 20;

fn pulling(ctx: *const App.Context, next: *App.Next) anyerror!Response {
    _ = next;
    const p = ctx.req.path;
    if (std.mem.eql(u8, p, "/pull")) return Source.response(ctx, big_len, false, true);
    if (std.mem.eql(u8, p, "/sized")) return Source.response(ctx, big_len, true, true);
    if (std.mem.eql(u8, p, "/huge")) return Source.response(ctx, huge_len, true, true);
    return Source.response(ctx, 1, false, false); // /never
}
fn serveFile(files: Files) !Response {
    return files.file("build.zig");
}
/// The second part comes when the gate is open.
const Live = struct {
    shared: *Shared,
    sent: usize = 0,

    fn next(l: *Live, buf: []u8) PullResult {
        if (l.sent == 2) return .done;
        if (l.sent == 1 and !l.shared.gate.load(.acquire)) return .{ .chunk = 0 };
        const part = ([_][]const u8{ "first", "second" })[l.sent];
        l.sent += 1;
        @memcpy(buf[0..part.len], part);
        return .{ .chunk = part.len };
    }
};
fn live(a: Alloc, s: State(*Shared)) !Response {
    const l = try a.value.create(Live);
    l.* = .{ .shared = s.value };
    return Response.streamPull(Live, l, Live.next, "text/plain");
}
/// Its cleanup waits for the gate.
const Lingering = struct {
    shared: *Shared,
    node: Cleanup.Node = .{ .func = over },

    fn over(node: *Cleanup.Node) void {
        const l: *Lingering = @alignCast(@fieldParentPtr("node", node));
        _ = l.shared.started.fetchAdd(1, .acq_rel);
        for (0..1000) |_| {
            if (l.shared.gate.load(.acquire)) return;
            Io.sleep(l.shared.io, .fromMilliseconds(10), .awake) catch return;
        }
    }
};
fn lingering(ctx: *const App.Context, next: *App.Next) anyerror!Response {
    _ = next;
    const l = try ctx.arena.create(Lingering);
    l.* = .{ .shared = ctx.state };
    ctx.req.cleanup.?.add(&l.node);
    return Response.text("done");
}
fn gated(s: State(*Shared)) !Response {
    _ = s.value.started.fetchAdd(1, .acq_rel);
    for (0..1000) |_| {
        if (s.value.gate.load(.acquire)) return Response.text("through");
        try Io.sleep(s.value.io, .fromMilliseconds(10), .awake);
    }
    return error.Internal;
}
fn openGate(s: State(*Shared)) Response {
    s.value.gate.store(true, .release);
    return Response.text("open");
}
fn record(ctx: *anyopaque, r: observe.AccessRecord) void {
    const s: *Shared = @ptrCast(@alignCast(ctx));
    _ = s.bytes.fetchAdd(r.bytes, .acq_rel);
    _ = s.records.fetchAdd(1, .acq_rel);
}

const TestClient = *const fn (io: Io, port: u16, shared: *Shared, app: *App) anyerror!void;

/// Run `client(io, port, shared)` against a server with `opts` and HTTP/2 on.
fn served(port: u16, opts: server.Options, client: TestClient) !void {
    return servedOn(.threaded, port, opts, client);
}

fn runEvented(app: *App, io: Io, port: u16) void {
    app.serveEvented(io, .{ .ip4 = .loopback(port) }, .{ .workers = 1 }) catch |e| std.debug.panic("serveEvented: {t}", .{e});
}

fn servedOn(backend: enum { threaded, evented }, port: u16, opts_in: server.Options, client: TestClient) !void {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var shared = Shared{ .io = io };
    var opts = opts_in;
    opts.http2 = true;
    var app = try App.init(testing.allocator, &shared, opts);
    defer app.deinit();
    try app.observe(.{ .context = &shared, .func = &record });
    try app.get("/text", text);
    try app.post("/echo", echo);
    try app.get("/nothing", nothing);
    try app.get("/failing", failing);
    try app.get("/splitting", splitting);
    try app.get("/moved", moved);
    try app.get("/headers", headers);
    try app.getWith("/gzip", .{compress(App.Context, .{})}, longText);
    try app.get("/long-header", longHeader);
    try app.getWith("/fields", .{fields}, text);
    try app.get("/pushed", pushed);
    try app.get("/broken", broken);
    inline for (.{ "/pull", "/sized", "/huge", "/never" }) |p| try app.getWith(p, .{pulling}, text);
    try app.get("/file", serveFile);
    try app.get("/live", live);
    try app.getWith("/lingering", .{lingering}, text);
    try app.get("/gate", gated);
    try app.get("/open", openGate);

    if (backend == .threaded) try app.bind(io, .{ .ip4 = .loopback(port) });
    var loop = if (backend == .threaded) io.async(App.acceptLoop, .{ &app, io }) else io.async(runEvented, .{ &app, io, port });
    if (backend == .evented) try Io.sleep(io, .fromMilliseconds(100), .awake);
    defer {
        shared.gate.store(true, .release);
        if (!app.shutting_down.load(.acquire)) app.requestShutdown(io);
        loop.await(io);
    }
    try client(io, port, &shared, &app);
}

fn bigOk(body: []const u8) bool {
    if (body.len != big_len) return false;
    for (body, 0..) |b, i| if (b != @as(u8, @truncate((big_len - i) / 7))) return false;
    return true;
}

const EveryKind = struct {
    fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
        const p = try Plain.open(io, port);
        defer p.close();
        const c = &p.c;
        try c.start(frame.default_window);

        var r = try c.fetch(1, "/text");
        try testing.expectEqual(@as(u16, 200), r.status);
        try testing.expectEqualStrings("hello", r.body.items);
        for ([_][]const u8{ "content-length: 5", "content-type: text/plain", "date: ", "x-request-id: " }) |h| try testing.expect(r.has(h));
        try testing.expect(!r.has("connection"));

        try c.request(3, "POST", "/echo", &.{.{ "content-length", "4" }}, "data");
        try testing.expectEqualStrings("data", (try c.wait(3)).body.items);

        // No body, and an end all the same.
        try c.request(5, "HEAD", "/text", &.{}, "");
        r = try c.wait(5);
        try testing.expect(r.status == 200 and r.body.items.len == 0 and r.has("content-length: 5"));
        r = try c.fetch(7, "/nothing");
        try testing.expect(r.status == 204 and !r.has("content-length") and !r.has("content-type"));

        try testing.expectEqual(@as(u16, 409), (try c.fetch(9, "/failing")).status);
        try testing.expectEqual(@as(u16, 404), (try c.fetch(11, "/missing")).status);
        r = try c.fetch(13, "/splitting");
        try testing.expect(r.status == 500 and !r.has("x-b"));
        r = try c.fetch(15, "/moved");
        try testing.expect(r.status == 302 and r.has("location: /next"));

        r = try c.fetch(17, "/headers");
        for ([_][]const u8{ "x-upper: v", "set-cookie: a=1", "set-cookie: b=2", "content-length: 1" }) |h| try testing.expect(r.has(h));
        for ([_][]const u8{ "connection", "transfer-encoding", "content-length: 7" }) |h| try testing.expect(!r.has(h));

        try c.request(19, "GET", "/gzip", &.{.{ "accept-encoding", "gzip" }}, "");
        r = try c.wait(19);
        try testing.expect(r.has("content-encoding: gzip") and r.body.items.len < 200);

        try c.request(21, "GET", "/fields", &.{ .{ "cookie", "a=1" }, .{ "cookie", "b=2" } }, "");
        try testing.expectEqualStrings("2.0 x a=1; b=2", (try c.wait(21)).body.items);

        r = try c.fetch(23, "/pushed");
        try testing.expect(std.mem.startsWith(u8, r.body.items, "part0 part1 part2 sss") and r.body.items.len == 10_018);
        // Not one for each 's'.
        try testing.expect(r.data_frames < 10);
        try testing.expect(!r.has("content-length") and !r.has("transfer-encoding"));
        // Cut off: what there was, then a reset instead of an end. The evented backend
        // sends nothing before all of it is there.
        r = try c.fetch(25, "/broken");
        if (port == 18530) try testing.expectEqual(@as(u16, 500), r.status) else {
            try testing.expectEqualStrings("some", r.body.items);
            try testing.expect(!r.ended and r.reset.? == .internal_error);
        }

        // More than one flow-control window.
        r = try c.fetch(27, "/pull");
        try testing.expect(bigOk(r.body.items) and !r.has("content-length"));
        r = try c.fetch(29, "/sized");
        try testing.expect(bigOk(r.body.items) and r.has("content-length: 300000"));

        r = try c.fetch(31, "/file");
        try testing.expect(r.status == 200 and std.mem.indexOf(u8, r.body.items, "pub fn build") != null);
        const at = std.mem.indexOf(u8, r.head.items, "etag: ").? + "etag: ".len;
        const tag = std.mem.sliceTo(r.head.items[at..], '\n');
        try c.request(33, "GET", "/file", &.{.{ "if-none-match", tag }}, "");
        r = try c.wait(33);
        try testing.expect(r.status == 304 and r.body.items.len == 0 and r.has("etag: ") and !r.has("content-length"));
        try c.request(35, "GET", "/file", &.{.{ "range", "bytes=0-9" }}, "");
        r = try c.wait(35);
        try testing.expect(r.status == 206 and r.body.items.len == 10);

        // The first part arrives although nothing follows.
        try c.get(37, "/live");
        while (c.got[37 / 2].body.items.len == 0) try c.pump();
        try testing.expectEqualStrings("first", c.got[37 / 2].body.items);
        shared.gate.store(true, .release);
        try testing.expectEqualStrings("firstsecond", (try c.wait(37)).body.items);

        // `/broken` has no record, as on HTTP/1.1.
        const records: usize = if (port == 18530) 19 else 18;
        try shared.waitFor(&shared.records, records);
        try testing.expectEqual(records, shared.records.load(.acquire));
        try shared.waitFor(&shared.cleaned, 2);

        // The same port still speaks HTTP/1.1.
        var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
        const s = try addr.connect(io, .{ .mode = .stream });
        defer s.close(io);
        var wb: [64]u8 = undefined;
        var sw = s.writer(io, &wb);
        // "P" could still have been the start of the preface.
        for ([_][]const u8{ "P", "OST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 2\r\n\r\nhi" }) |part| {
            try sw.interface.writeAll(part);
            try sw.interface.flush();
            try Io.sleep(io, .fromMilliseconds(20), .awake);
        }
        var rb: [1024]u8 = undefined;
        var sr = s.reader(io, &rb);
        while (true) sr.interface.fillMore() catch break;
        try testing.expect(std.mem.startsWith(u8, sr.interface.buffered(), "HTTP/1.1 200 OK\r\n"));
        try testing.expect(std.mem.endsWith(u8, sr.interface.buffered(), "\r\n\r\nhi"));
    }
};

test "h2: every kind of response" {
    try served(18500, .{ .request_id = true }, EveryKind.client);
}
test "h2: every kind of response (evented)" {
    try servedOn(.evented, 18530, .{ .request_id = true, .write_buffer_size = 16 * 1024 }, EveryKind.client);
}

test "h2: requests of one connection do not wait for each other" {
    try served(18501, .{}, struct {
        fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
            const p = try Plain.open(io, port);
            defer p.close();
            const c = &p.c;
            c.top_up = false;
            // In pieces, also the preface.
            for ([_][]const u8{ frame.preface[0..1], frame.preface[1..20], frame.preface[20..] }) |part| {
                try c.w.writeAll(part);
                try c.w.flush();
                try Io.sleep(io, .fromMilliseconds(20), .awake);
            }
            try c.settings(1000);
            try c.window(0, 1 << 20);
            // One handler that blocks, one stream that may not send, one that never has data.
            try c.get(1, "/gate");
            try c.get(3, "/sized");
            try c.get(5, "/never");
            // And one that is answered but not cleaned up.
            try testing.expectEqualStrings("done", (try c.fetch(11, "/lingering")).body.items);
            try shared.waitFor(&shared.started, 4);
            try testing.expectEqualStrings("hello", (try c.fetch(13, "/text")).body.items);
            try testing.expect(!c.got[0].ended);
            // As much as its window allows, and no more.
            while (c.got[1].body.items.len < 1000) try c.pump();
            try testing.expectEqualStrings("open", (try c.fetch(15, "/open")).body.items);
            try testing.expectEqualStrings("through", (try c.wait(1)).body.items);
            try testing.expectEqual(@as(usize, 1000), c.got[1].body.items.len);
            try c.window(3, big_len);
            try testing.expect(bigOk((try c.wait(3)).body.items));
        }
    }.client);
}

test "h2: requests that arrive together start together" {
    try served(18508, .{}, struct {
        fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
            const p = try Plain.open(io, port);
            defer p.close();
            const c = &p.c;
            try c.start(frame.default_window);
            var best: i96 = std.math.maxInt(i96);
            for (0..4) |round| {
                // Leaves two tasks without a request.
                const id: u31 = @intCast(1 + 8 * round);
                for ([_]u31{ id, id + 2 }) |i| try c.add(i, "GET", "/never", &.{}, "");
                try c.w.flush();
                try shared.waitFor(&shared.started, 3 * round + 2);
                for ([_]u31{ id, id + 2 }) |i| try c.put(.rst_stream, 0, i, "\x00\x00\x00\x08");
                try c.w.flush();
                try shared.waitFor(&shared.cleaned, 3 * round + 2);
                // One of them gets stuck; that must not delay the other.
                const t0 = Io.Timestamp.now(io, .awake).toNanoseconds();
                try c.add(id + 4, "GET", "/never", &.{}, "");
                try c.add(id + 6, "GET", "/text", &.{}, "");
                try c.w.flush();
                _ = try c.wait(id + 6);
                best = @min(best, Io.Timestamp.now(io, .awake).toNanoseconds() - t0);
                try shared.waitFor(&shared.started, 3 * round + 3);
                try c.put(.rst_stream, 0, id + 4, "\x00\x00\x00\x08");
                try c.w.flush();
                try shared.waitFor(&shared.cleaned, 3 * round + 3);
            }
            // One quick round is enough: the machine may be busy.
            try testing.expect(best < 500 * std.time.ns_per_ms);
        }
    }.client);
}

const Canceled = struct {
    fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
        const p = try Plain.open(io, port);
        const c = &p.c;
        {
            errdefer p.close();
            c.top_up = false;
            try c.start(1000);
            // Blocked by flow control; without data; with a full window.
            for ([_][]const u8{ "/huge", "/never", "/sized" }, 0..) |path, i| try c.get(@intCast(2 * i + 1), path);
            try shared.waitFor(&shared.started, 3);
            for ([_]u31{ 1, 3 }) |id| try c.put(.rst_stream, 0, id, "\x00\x00\x00\x08");
            try c.w.flush();
            try shared.waitFor(&shared.cleaned, 2);
            try testing.expectEqualStrings("hello", (try c.fetch(7, "/text")).body.items);
            try c.get(9, "/never");
            try shared.waitFor(&shared.started, 4);
        }
        p.close();
        try shared.waitFor(&shared.cleaned, 4);
    }
};

test "h2: a canceled request ends its handler; so does a lost connection" {
    try served(18502, .{}, Canceled.client);
}
test "h2: a canceled request ends its handler; so does a lost connection (evented)" {
    try servedOn(.evented, 18531, .{}, Canceled.client);
}

test "h2: shutdown says goodbye and finishes what runs" {
    try served(18503, .{}, struct {
        fn client(io: Io, port: u16, shared: *Shared, app: *App) !void {
            const p = try Plain.open(io, port);
            defer p.close();
            const c = &p.c;
            try c.start(frame.default_window);
            try c.get(1, "/gate");
            try shared.waitFor(&shared.started, 1);
            app.requestShutdown(io);
            while (c.goaway == null) try c.pump();
            try testing.expectEqual(frame.ErrorCode.no_error, c.goaway.?);
            try testing.expect(!c.got[0].ended);
            shared.gate.store(true, .release);
            try testing.expectEqualStrings("through", (try c.wait(1)).body.items);
            try c.waitClose();
        }
    }.client);
}

const Slow = struct {
    fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
        // Nothing to do: goodbye after the idle timeout.
        const idle = try Plain.open(io, port);
        defer idle.close();
        try idle.c.start(frame.default_window);
        const t0 = Io.Timestamp.now(io, .awake).toNanoseconds();
        try idle.c.waitClose();
        try testing.expectEqual(frame.ErrorCode.no_error, idle.c.goaway.?);
        const ms = @divTrunc(Io.Timestamp.now(io, .awake).toNanoseconds() - t0, std.time.ns_per_ms);
        try testing.expect(ms >= 650 and ms < 5000);

        // A frame that never ends, and a preface that never ends.
        const slow = try Plain.open(io, port);
        defer slow.close();
        try slow.c.start(frame.default_window);
        try slow.c.w.writeAll("\x00\x00\x08");
        try slow.c.w.flush();
        try slow.c.waitClose();
        const half = try Plain.open(io, port);
        defer half.close();
        try half.c.w.writeAll(frame.preface[0..10]);
        try half.c.w.flush();
        // So far it could be an HTTP/1.1 request as well.
        while (true) half.c.r.fillMore() catch break;
        try testing.expect(std.mem.startsWith(u8, half.c.r.buffered(), "HTTP/1.1 408 "));

        // A header block that comes bit by bit.
        const bits = try Plain.open(io, port);
        defer bits.close();
        try bits.c.start(frame.default_window);
        try bits.c.put(.headers, 0, 1, "");
        const t1 = Io.Timestamp.now(io, .awake).toNanoseconds();
        var closed = false;
        for (0..40) |_| {
            bits.c.put(.continuation, 0, 1, "") catch {};
            bits.c.w.flush() catch {
                closed = true;
                break;
            };
            try Io.sleep(io, .fromMilliseconds(100), .awake);
        }
        try testing.expect(closed);
        try testing.expect(Io.Timestamp.now(io, .awake).toNanoseconds() - t1 < 3500 * std.time.ns_per_ms);

        // A body that does not come costs its request, not the connection; a stream
        // whose window stays closed likewise.
        const part = try Plain.open(io, port);
        defer part.close();
        part.c.top_up = false;
        try part.c.start(1000);
        try part.c.get(1, "/sized");
        try part.c.put(.headers, 0, 3, "");
        try part.c.put(.continuation, Flags.end_headers, 3, "\x83\x86\x84\x41\x01x"); // POST http / x
        try part.c.w.flush();
        try testing.expectEqual(@as(u16, 408), (try part.c.wait(3)).status);
        try testing.expectEqual(frame.ErrorCode.cancel, (try part.c.wait(1)).reset.?);
        try testing.expectEqualStrings("hello", (try part.c.fetch(5, "/text")).body.items);
        try shared.waitFor(&shared.cleaned, 1);

        // All the window there is, but nobody reads.
        const deaf = try Plain.open(io, port);
        defer deaf.close();
        try deaf.c.start(frame.max_window);
        try deaf.c.window(0, frame.max_window - frame.default_window);
        try deaf.c.get(1, "/huge");
        try shared.waitFor(&shared.started, 2);
        try shared.waitFor(&shared.cleaned, 2);
    }
};

test "h2: silent, slow and deaf clients" {
    try served(18504, .{ .read_timeout_ms = 400, .idle_timeout_ms = 700 }, Slow.client);
}
test "h2: silent, slow and deaf clients (evented)" {
    try servedOn(.evented, 18532, .{ .read_timeout_ms = 400, .idle_timeout_ms = 700 }, Slow.client);
}

test "h2: more requests than run at once are refused, not queued" {
    try served(18505, .{ .http2_max_concurrent_requests = 2 }, struct {
        fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
            {
                // Answered, but their cleanup goes on: twice as many at most.
                const p = try Plain.open(io, port);
                defer p.close();
                const c = &p.c;
                try c.start(frame.default_window);
                for ([_]u31{ 1, 3, 5, 7 }) |id| try testing.expectEqualStrings("done", (try c.fetch(id, "/lingering")).body.items);
                try testing.expectEqual(frame.ErrorCode.refused_stream, (try c.fetch(9, "/lingering")).reset.?);
                try shared.waitFor(&shared.started, 4);
                shared.gate.store(true, .release);
                var id: u31 = 11;
                while ((try c.fetch(id, "/text")).reset != null) : (id += 2) try Io.sleep(io, .fromMilliseconds(20), .awake);
                shared.gate.store(false, .release);
            }
            const p = try Plain.open(io, port);
            defer p.close();
            const c = &p.c;
            try c.start(frame.default_window);
            for ([_]u31{ 1, 3, 5 }) |id| try c.get(id, "/gate");
            try testing.expectEqual(frame.ErrorCode.refused_stream, (try c.wait(5)).reset.?);
            try c.put(.rst_stream, 0, 1, "\x00\x00\x00\x08");
            try c.get(7, "/open");
            try testing.expectEqual(frame.ErrorCode.refused_stream, (try c.wait(7)).reset.?);
        }
    }.client);
}

const Random = struct {
    fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
        var tasks: [8]Io.Future(anyerror!void) = undefined;
        for (&tasks, 0..) |*t, i| t.* = io.async(one, .{ io, port, i });
        var result: anyerror!void = {};
        for (&tasks) |*t| t.await(io) catch |e| {
            result = e;
        };
        try result;
        // Nobody is left behind.
        const n = shared.started.load(.acquire);
        try testing.expect(n != 0);
        try shared.waitFor(&shared.cleaned, n);
        const p = try Plain.open(io, port);
        defer p.close();
        try p.c.start(frame.default_window);
        try testing.expectEqualStrings("hello", (try p.c.fetch(1, "/text")).body.items);
    }

    fn one(io: Io, port: u16, seed: usize) anyerror!void {
        var prng = std.Random.DefaultPrng.init(seed);
        const rand = prng.random();
        for (0..3) |_| {
            const p = try Plain.open(io, port);
            defer p.close();
            const c = &p.c;
            try c.start(if (rand.boolean()) frame.default_window else 3000);
            var id: u31 = 1;
            while (id < 60) : (id += 2) {
                const paths = [_][]const u8{ "/text", "/text", "/text", "/pull", "/pushed", "/never", "/sized", "/gzip" };
                const path = paths[rand.uintLessThan(usize, paths.len)];
                try c.get(id, path);
                if (std.mem.eql(u8, path, "/never") or rand.uintLessThan(u8, 4) == 0) {
                    try c.put(.rst_stream, 0, id, "\x00\x00\x00\x08");
                    try c.w.flush();
                } else if (rand.uintLessThan(u8, 3) != 0) {
                    const g = try c.wait(id);
                    if (g.reset) |code| try testing.expectEqual(frame.ErrorCode.refused_stream, code) else {
                        try testing.expectEqual(@as(u16, 200), g.status);
                        if (std.mem.eql(u8, path, "/pull")) try testing.expect(bigOk(g.body.items));
                    }
                }
            }
            // Hangs up with whatever is still on its way.
        }
    }
};

test "h2: many clients that cancel and hang up at random" {
    try served(18507, .{ .http2_max_concurrent_requests = 8 }, Random.client);
}
test "h2: many clients that cancel and hang up at random (evented)" {
    try servedOn(.evented, 18533, .{ .http2_max_concurrent_requests = 8, .write_buffer_size = 16 * 1024 }, Random.client);
}

test "h2: streams that wait do not hold up others (evented)" {
    try servedOn(.evented, 18534, .{ .http2_max_concurrent_requests = 3 }, struct {
        fn client(io: Io, port: u16, shared: *Shared, _: *App) !void {
            const p = try Plain.open(io, port);
            defer p.close();
            const c = &p.c;
            c.top_up = false;
            for ([_][]const u8{ frame.preface[0..1], frame.preface[1..20], frame.preface[20..] }) |part| {
                try c.w.writeAll(part);
                try c.w.flush();
                try Io.sleep(io, .fromMilliseconds(20), .awake);
            }
            try c.settings(1000);
            try c.window(0, 1 << 20);
            // One that may not send, one that never has data, and then a third place.
            try c.get(3, "/sized");
            try c.get(5, "/never");
            try testing.expectEqualStrings("hello", (try c.fetch(7, "/text")).body.items);
            while (c.got[1].body.items.len < 1000) try c.pump();
            try c.get(9, "/never");
            try testing.expectEqual(frame.ErrorCode.refused_stream, (try c.fetch(11, "/text")).reset.?);
            try c.put(.rst_stream, 0, 9, "\x00\x00\x00\x08");
            try testing.expectEqualStrings("hello", (try c.fetch(13, "/text")).body.items);
            try testing.expectEqual(@as(usize, 1000), c.got[1].body.items.len);
            try c.window(3, big_len);
            try testing.expect(bigOk((try c.wait(3)).body.items));
            // The same for another connection of the only worker.
            const q = try Plain.open(io, port);
            defer q.close();
            try q.c.start(frame.default_window);
            try testing.expect(bigOk((try q.c.fetch(1, "/pull")).body.items));

            // A mistake ends the connection, with a word about why.
            try c.put(.ping, 0, 0, "short");
            try c.w.flush();
            try c.waitClose();
            try testing.expectEqual(frame.ErrorCode.frame_size_error, c.goaway.?);
            try shared.waitFor(&shared.cleaned, 4);
        }
    }.client);
}

test "h2: shutdown says goodbye (evented)" {
    try servedOn(.evented, 18535, .{}, struct {
        fn client(io: Io, port: u16, shared: *Shared, app: *App) !void {
            const p = try Plain.open(io, port);
            defer p.close();
            const c = &p.c;
            try c.start(frame.default_window);
            try c.get(1, "/never");
            try testing.expectEqualStrings("hello", (try c.fetch(3, "/text")).body.items);
            app.requestShutdown(io);
            try c.waitClose();
            try testing.expectEqual(frame.ErrorCode.no_error, c.goaway.?);
            try shared.waitFor(&shared.cleaned, 1);
        }
    }.client);
}

test "h2: without read timeout, the first HTTP/1.1 request is not under the idle one (evented)" {
    try servedOn(.evented, 18537, .{ .read_timeout_ms = 0, .idle_timeout_ms = 300 }, struct {
        fn client(io: Io, port: u16, _: *Shared, _: *App) !void {
            const p = try Plain.open(io, port);
            defer p.close();
            for ([_][]const u8{ "POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 4\r\n\r\nhi", "gh" }) |part| {
                try p.c.w.writeAll(part);
                try p.c.w.flush();
                try Io.sleep(io, .fromMilliseconds(800), .awake);
            }
            try testing.expect(std.mem.startsWith(u8, try p.c.r.peekGreedy(1), "HTTP/1.1 200 "));
        }
    }.client);
}
