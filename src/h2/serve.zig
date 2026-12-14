//! Drives one HTTP/2 connection on the threaded backend. The caller's task reads,
//! and never writes; every request runs in a task of its own and writes its output
//! if nobody else is writing; a writer task does the rest, one writer at a time. The
//! session's state is behind one mutex that nobody holds during I/O, so a client
//! that does not read never keeps us from reading, and the other way round.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const frame = @import("frame.zig");
const hpack = @import("hpack.zig");
const session = @import("session.zig");
const response = @import("../http/response.zig");
const Stream = session.Stream;
const Flags = frame.Flags;
const FrameHeader = frame.FrameHeader;

pub const read_buffer_len = frame.header_len + frame.max_payload;

/// How often an otherwise quiet connection looks at its timeouts and at shutdown.
const tick_ms = 1000;
/// How often to look whether the last output has left.
const leaving_ms = 10;
/// How long a task without a request stays, as taking on the next one is much cheaper
/// than starting a task.
const spare_ms = 1000;

pub const Options = struct {
    session: session.Config,
    /// Without any request for this long, the connection is closed. 0 = never.
    idle_ns: i96,
    /// Set from outside to stop taking requests and end when the last is answered.
    stop: *const std.atomic.Value(bool),
};

pub const Conn = struct {
    /// How long the last frames may take to leave when the connection ends.
    pub const drain_ms = 2000;

    io: Io,
    opts: Options,
    stream: Io.net.Stream,
    w: *Io.Writer,
    /// Runs the request; its output goes through `send` or a `BodyWriter`. It must
    /// not keep `Stream` or anything in its arena.
    handler: *const fn (ctx: *anyopaque, conn: *Conn, st: *Stream) void,
    ctx: *anyopaque,

    mutex: Io.Mutex = .init,
    session: session.Session,
    tasks: Io.Group = .init,
    /// Requests no task has taken yet, oldest first.
    ready: std.ArrayList(*Stream) = .empty,
    /// Tasks without a request. Never fewer than `ready` holds, so no request waits for
    /// the handler of another.
    spare: usize = 0,
    /// `ready` got longer, or the connection ended.
    more: Io.Condition = .init,
    /// There may be something to write, or `ending` was set.
    work: Io.Condition = .init,
    /// The writer is done.
    written: Io.Condition = .init,
    writer_done: bool = false,
    /// Somebody is in `write`.
    writing: bool = false,
    /// A write failed; the connection is over.
    failed: bool = false,
    /// `w` holds bytes.
    unflushed: bool = false,
    /// Write what control frames there are, then stop.
    ending: bool = false,
    /// Since when one write has been going on.
    writing_since: ?i96 = null,
    date: response.DateCache = .{},

    pub const End = enum {
        /// Everything was written. Input may be unread: closing at once could destroy
        /// our last frames.
        linger,
        /// The socket was shut down.
        dead,
    };

    /// Serve until the connection ends. `source.recvInto(buf, timeout)` receives;
    /// `buf` (`read_buffer_len`) starts with `buffered` bytes that came after the
    /// preface. Nothing is written after this returns, but request tasks may still
    /// run: call `finish`.
    pub fn run(self: *Conn, source: anytype, buf: []u8, buffered: usize) End {
        self.tasks.concurrent(self.io, writeLoop, .{self}) catch return .dead;
        const end = self.readLoop(source, buf, buffered);
        return self.stopWriter(end);
    }

    /// Wait for the requests that still run, and free everything.
    pub fn finish(self: *Conn) void {
        self.tasks.await(self.io) catch {};
        self.ready.deinit(self.session.gpa);
        self.session.deinit();
    }

    fn now(self: *const Conn) i96 {
        return Io.Timestamp.now(self.io, .awake).toNanoseconds();
    }

    fn readLoop(self: *Conn, source: anytype, buf: []u8, buffered: usize) End {
        var len = buffered;
        var idle_since = self.now();
        // Since when part of a frame or of a header block has been there.
        var partial_since: ?i96 = null;
        // Since when only output is left.
        var leaving_since: ?i96 = null;
        // The last sign that the client takes what one write wants to send.
        var taken: struct { since: i96 = 0, unsent: c_int = 0, at: i96 = 0 } = .{};
        while (true) {
            const timeout: Io.Timeout = blk: {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                if (self.failed) return .dead;
                const t = self.now();
                const date = self.date.get(Io.Timestamp.now(self.io, .real).toSeconds());
                const s = &self.session;

                var used: usize = 0;
                while (true) {
                    const step = s.next(buf[used..len], t, date) catch return .linger;
                    if (step.used == 0) break;
                    used += step.used;
                    // A header block counts as a whole.
                    if (s.block == null) partial_since = null;
                    // No memory or no thread: the client may send it again.
                    if (step.ready) |st| self.queue(st) catch s.refuse(st);
                }
                std.mem.copyForwards(u8, buf[0 .. len - used], buf[used..len]);
                len -= used;

                const limit = self.opts.session.timeout_ns;
                var wake = t + tick_ms * std.time.ns_per_ms;
                if (len == 0 and s.block == null and s.settings_seen) {
                    partial_since = null;
                } else {
                    const since = partial_since orelse t;
                    partial_since = since;
                    if (limit != 0) {
                        if (t - since >= limit) return .linger;
                        wake = @min(wake, since + limit);
                    }
                }
                if (s.tick(t, date)) |at| wake = @min(wake, at);
                if (limit != 0) if (self.writing_since) |since| {
                    // The kernel may take nothing for long while the client reads what is
                    // on its way.
                    const unsent = unsentBytes(self.stream.socket.handle);
                    if (taken.since != since or unsent < taken.unsent) taken = .{ .since = since, .unsent = unsent, .at = t };
                    if (t - taken.at >= limit) return .dead;
                    wake = @min(wake, taken.at + limit);
                };

                if (s.broken) return .linger;
                if (self.opts.stop.load(.acquire)) s.goAway();
                if (s.streams.items.len != 0) {
                    idle_since = t;
                } else {
                    if (self.opts.idle_ns != 0 and !s.going_away) {
                        if (t - idle_since >= self.opts.idle_ns) s.goAway() else wake = @min(wake, idle_since + self.opts.idle_ns);
                    }
                    if (s.going_away or s.peer_going_away) {
                        // Copied responses may still be on their way out. A client that keeps
                        // us busy does not extend this.
                        const since = leaving_since orelse t;
                        leaving_since = since;
                        if (!self.writing and !self.unflushed and !s.pending()) return .linger;
                        if (limit != 0 and t - since >= limit) return .linger;
                        wake = @min(wake, t + leaving_ms * std.time.ns_per_ms);
                    }
                }

                self.wakeAborted();
                // Control frames, or output that got the window it waited for. Whoever is
                // writing passes it on.
                if (!self.writing and s.pending()) self.work.signal(self.io);
                break :blk .{ .deadline = .{ .raw = .fromNanoseconds(wake), .clock = .awake } };
            };
            len += source.recvInto(buf[len..], timeout) catch |e| switch (e) {
                error.Timeout => 0,
                else => return .dead,
            };
        }
    }

    fn wakeAborted(self: *Conn) void {
        if (!self.session.aborted_some) return;
        self.session.aborted_some = false;
        for (self.session.streams.items) |st| if (st.aborted) st.changed.signal(self.io);
    }

    /// Let the writer finish the control frames, within a limit, and wait for it.
    fn stopWriter(self: *Conn, end: End) End {
        var result = end;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.session.abortAll();
        self.wakeAborted();
        self.ending = true;
        self.work.signal(self.io);
        self.more.broadcast(self.io);
        if (end != .dead) {
            const deadline: Io.Timeout = .{ .deadline = .{ .raw = .fromNanoseconds(self.now() + drain_ms * std.time.ns_per_ms), .clock = .awake } };
            while (!self.writer_done) self.written.waitTimeout(self.io, &self.mutex, deadline) catch break;
        }
        if (!self.writer_done or end == .dead) {
            result = .dead;
            self.stream.shutdown(self.io, .both) catch {};
            while (!self.writer_done) self.written.waitUncancelable(self.io, &self.mutex);
        }
        return result;
    }

    // The writer ------------------------------------------------------------------

    /// Writes what no request writes itself: control frames, and output that had to
    /// wait for its turn or for window.
    fn writeLoop(self: *Conn) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (true) {
            if (!self.writing) {
                if (self.failed) break;
                if (self.unflushed or self.session.pending()) {
                    self.write(null);
                    continue;
                }
                if (self.ending) break;
            }
            self.work.waitUncancelable(self.io, &self.mutex);
        }
        self.writer_done = true;
        self.written.signal(self.io);
    }

    /// Write what is ready; with `only`, no longer than that stream has output, or a
    /// few pieces: what others left behind meanwhile needs no other task then. The
    /// mutex is held before and after, not meanwhile. One caller at a time: `writing`.
    fn write(self: *Conn, only: ?*Stream) void {
        self.writing = true;
        var pieces: usize = 0;
        while (true) : (pieces += 1) {
            const done = if (only) |st| pieces >= 4 and (st.out.isEmpty() or st.aborted) else false;
            // Flushed when nothing else is ready, so that small responses share a packet.
            const piece = if (done and self.session.pending()) break else self.session.take(self.now());
            if (piece == null and !self.unflushed) break;
            self.writing_since = self.now();
            self.mutex.unlock(self.io);
            const result = if (piece) |p| self.writePiece(p) else self.w.flush();
            self.mutex.lockUncancelable(self.io);
            self.writing_since = null;
            self.unflushed = piece != null;
            if (piece) |p| {
                self.session.wrote(p);
                if (p == .stream and p.stream.stream != only) p.stream.stream.changed.signal(self.io);
            }
            result catch {
                self.failed = true;
                self.session.abortAll();
                self.wakeAborted();
                // Ends the reader's receive.
                self.stream.shutdown(self.io, .both) catch {};
                break;
            };
        }
        self.writing = false;
        // The writer task takes over what is left.
        if (only != null and (self.unflushed or self.failed or self.ending or self.session.pending())) self.work.signal(self.io);
    }

    fn writePiece(self: *Conn, piece: session.Piece) Io.Writer.Error!void {
        const p = switch (piece) {
            .control => |bytes| return self.w.writeAll(bytes),
            .stream => |p| p,
        };
        if (p.head.len != 0) {
            const prefix: []const u8 = if (p.first_block) &hpack.empty_table_update else "";
            const total = prefix.len + p.head.len;
            var sent: usize = 0;
            var kind: frame.Type = .headers;
            while (sent != total) : (kind = .continuation) {
                const n = @min(total - sent, frame.max_payload);
                var flags: u8 = if (sent + n == total) Flags.end_headers else 0;
                if (kind == .headers and p.end and p.data.len == 0) flags |= Flags.end_stream;
                try self.w.writeAll(&(FrameHeader{ .len = @intCast(n), .type = kind, .flags = flags, .stream = p.stream.id }).bytes());
                if (sent == 0) try self.w.writeAll(prefix);
                const from = sent -| prefix.len;
                try self.w.writeAll(p.head[from .. sent + n - prefix.len]);
                sent += n;
            }
            if (p.data.len == 0) return;
        }
        const flags: u8 = if (p.end) Flags.end_stream else 0;
        try self.w.writeAll(&(FrameHeader{ .len = @intCast(p.data.len), .type = .data, .flags = flags, .stream = p.stream.id }).bytes());
        try self.w.writeAll(p.data);
    }

    // Requests --------------------------------------------------------------------

    fn queue(self: *Conn, st: *Stream) error{ OutOfMemory, ConcurrencyUnavailable }!void {
        try self.ready.ensureUnusedCapacity(self.session.gpa, 1);
        if (self.spare <= self.ready.items.len) {
            try self.tasks.concurrent(self.io, runRequests, .{self});
            self.spare += 1;
        } else if (self.ready.items.len == 0) self.more.signal(self.io);
        self.ready.appendAssumeCapacity(st);
    }

    fn runRequests(self: *Conn) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (true) {
            if (self.ready.items.len == 0) {
                if (self.ending) break;
                const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(spare_ms), .clock = .awake } };
                self.more.waitTimeout(self.io, &self.mutex, timeout) catch if (self.ready.items.len == 0) break;
                continue;
            }
            const st = self.ready.orderedRemove(0);
            self.spare -= 1;
            // One wakes the next, so that quick handlers need few tasks.
            if (self.ready.items.len != 0) self.more.signal(self.io);
            self.mutex.unlock(self.io);
            self.handler(self.ctx, self, st);
            self.mutex.lockUncancelable(self.io);
            self.session.finish(st);
            if (!self.writing and self.session.pending()) self.work.signal(self.io);
            if (st.cleanup.first != null) {
                // May take a while.
                self.mutex.unlock(self.io);
                st.cleanup.run();
                self.mutex.lockUncancelable(self.io);
            }
            self.session.remove(st);
            self.spare += 1;
            self.mutex.unlock(self.io);
            session.Session.destroyDetached(self.session.gpa, st);
            self.mutex.lockUncancelable(self.io);
        }
        self.spare -= 1;
    }

    /// Send `out` and wait until the slices are no longer used. Fails when the client
    /// canceled the request or the connection is gone.
    pub fn send(self: *Conn, st: *Stream, out: Stream.Output) error{Aborted}!void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.session.sendCopy(st, out)) {
            if (!self.writing) self.write(st);
            return;
        }
        if (!self.session.send(st, out, self.now())) return error.Aborted;
        // Usually nobody is writing, and waking another task would cost more than this.
        if (!self.writing) self.write(st);
        while (st.writing or (!st.aborted and !st.out.isEmpty())) st.changed.waitUncancelable(self.io, &self.mutex);
        if (st.aborted and !st.ended) return error.Aborted;
    }

    fn isAborted(self: *Conn, st: *Stream) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return st.aborted;
    }
};

/// What the socket was given and the client has not received; 0 where that is unknown.
fn unsentBytes(fd: Io.net.Socket.Handle) c_int {
    var n: c_int = 0;
    switch (builtin.os.tag) {
        .linux => _ = std.os.linux.ioctl(fd, std.os.linux.SIOCOUTQ, @intFromPtr(&n)),
        .macos, .ios, .tvos, .watchos, .visionos => {
            var len: std.c.socklen_t = @sizeOf(c_int);
            _ = std.c.getsockopt(fd, std.c.SOL.SOCKET, std.c.SO.NWRITE, &n, &len);
        },
        else => {},
    }
    return n;
}

/// The header block of `resp` (arena-allocated) as `p` dictates: what
/// `Response.writeHeadPlanned` writes, without the fields that HTTP/2 forbids.
pub fn encodeHead(arena: std.mem.Allocator, resp: response.Response, p: response.Plan, date: []const u8) error{OutOfMemory}![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var num: [20]u8 = undefined;
    try hpack.encode(arena, &out, ":status", std.fmt.bufPrint(&num, "{d}", .{resp.status.code()}) catch unreachable);
    if (p.content_length) |n| try hpack.encode(arena, &out, "content-length", std.fmt.bufPrint(&num, "{d}", .{n}) catch unreachable);
    if (p.content_type) try hpack.encode(arena, &out, "content-type", resp.contentType());
    const skipped = [_][]const u8{ "content-length", "content-type", "transfer-encoding", "connection", "keep-alive", "proxy-connection", "upgrade" };
    var has_date = false;
    outer: for (resp.headers) |h| {
        for (skipped) |s| if (std.ascii.eqlIgnoreCase(h.name, s)) continue :outer;
        if (std.ascii.eqlIgnoreCase(h.name, "date")) has_date = true;
        try hpack.encode(arena, &out, h.name, std.mem.trim(u8, h.value, " \t"));
    }
    if (resp.location) |l| try hpack.encode(arena, &out, "location", std.mem.trim(u8, l, " \t"));
    if (!has_date) try hpack.encode(arena, &out, "date", date);
    return out.items;
}

/// Turns what is written to `interface` into DATA frames.
pub const BodyWriter = struct {
    conn: *Conn,
    st: *Stream,
    interface: Io.Writer,

    pub fn init(conn: *Conn, st: *Stream, buffer: []u8) BodyWriter {
        return .{ .conn = conn, .st = st, .interface = .{ .vtable = &.{ .drain = drain, .flush = flush }, .buffer = buffer } };
    }

    fn put(self: *BodyWriter, data: []const u8) Io.Writer.Error!void {
        if (data.len != 0) self.conn.send(self.st, .{ .data = data }) catch return error.WriteFailed;
    }

    fn drain(w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
        const self: *BodyWriter = @alignCast(@fieldParentPtr("interface", w));
        try self.put(w.buffered());
        w.end = 0;
        var n: usize = 0;
        for (data[0 .. data.len - 1]) |d| {
            try self.put(d);
            n += d.len;
        }
        const last = data[data.len - 1];
        n += last.len * splat;
        // Repetitions go out together, as far as they fit into the buffer, which is empty.
        const per_piece = if (last.len == 0) 0 else @min(splat, w.buffer.len / last.len);
        if (per_piece > 1) {
            for (0..per_piece) |i| @memcpy(w.buffer[i * last.len ..][0..last.len], last);
            var left = splat;
            while (left != 0) {
                const k = @min(left, per_piece);
                try self.put(w.buffer[0 .. k * last.len]);
                left -= k;
            }
        } else for (0..splat) |_| try self.put(last);
        return n;
    }

    /// Also fails when there is nothing to write but nobody to read it any more.
    fn flush(w: *Io.Writer) Io.Writer.Error!void {
        const self: *BodyWriter = @alignCast(@fieldParentPtr("interface", w));
        try self.put(w.buffered());
        w.end = 0;
        if (self.conn.isAborted(self.st)) return error.WriteFailed;
    }
};

test "h2: finished responses leave before the connection ends, however slowly" {
    const testing = std.testing;
    const gpa = testing.allocator;
    var threaded = Io.Threaded.init(gpa, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    const n = 8;

    // Takes nothing until `open`.
    const Out = struct {
        io: Io,
        entered: std.atomic.Value(bool) = .init(false),
        open: std.atomic.Value(bool) = .init(false),
        bytes: std.ArrayList(u8) = .empty,
        interface: Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },

        fn drain(w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("interface", w));
            self.entered.store(true, .release);
            while (!self.open.load(.acquire)) Io.sleep(self.io, .fromMilliseconds(5), .awake) catch return error.WriteFailed;
            std.debug.assert(splat == 1);
            for (data) |d| self.bytes.appendSlice(gpa, d) catch return error.WriteFailed;
            return Io.Writer.countSplat(data, splat);
        }
    };
    // Delivers `bytes` once the writer is stuck, then nothing more.
    const Source = struct {
        io: Io,
        out: *const Out,
        bytes: []const u8,

        fn recvInto(self: *@This(), buf: []u8, _: Io.Timeout) error{ Timeout, Closed }!usize {
            if (self.bytes.len == 0 or !self.out.entered.load(.acquire)) {
                Io.sleep(self.io, .fromMilliseconds(5), .awake) catch {};
                return error.Timeout;
            }
            const len = @min(buf.len, self.bytes.len);
            @memcpy(buf[0..len], self.bytes[0..len]);
            self.bytes = self.bytes[len..];
            return len;
        }
    };
    const App = struct {
        answered: std.atomic.Value(usize) = .init(0),
        stop: std.atomic.Value(bool) = .init(false),
        out: *Out,

        fn handle(ctx: *anyopaque, conn: *Conn, st: *Stream) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            conn.send(st, .{ .head = "\x88", .data = "response", .end = true }) catch return;
            _ = self.answered.fetchAdd(1, .acq_rel);
        }
        /// Shut down when all are answered; let the output go later than `drain_ms`.
        fn control(self: *@This()) void {
            while (self.answered.load(.acquire) != n) Io.sleep(self.out.io, .fromMilliseconds(5), .awake) catch return;
            self.stop.store(true, .release);
            Io.sleep(self.out.io, .fromMilliseconds(Conn.drain_ms + 500), .awake) catch {};
            self.out.open.store(true, .release);
        }
    };

    var in: std.ArrayList(u8) = .empty;
    defer in.deinit(gpa);
    try in.appendSlice(gpa, &(FrameHeader{ .len = 0, .type = .settings }).bytes());
    for (0..n) |i| {
        const block = "\x82\x86\x84\x41\x01x"; // GET http / x
        try in.appendSlice(gpa, &(FrameHeader{ .len = block.len, .type = .headers, .flags = Flags.end_headers | Flags.end_stream, .stream = @intCast(2 * i + 1) }).bytes());
        try in.appendSlice(gpa, block);
    }
    var out = Out{ .io = io };
    defer out.bytes.deinit(gpa);
    var app = App{ .out = &out };
    var source = Source{ .io = io, .out = &out, .bytes = in.items };
    // Only there to be shut down.
    var addr: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var listener = try addr.listen(io, .{});
    defer listener.deinit(io);

    var conn = Conn{
        .io = io,
        .opts = .{ .session = .{}, .idle_ns = 0, .stop = &app.stop },
        .stream = .{ .socket = listener.socket },
        .w = &out.interface,
        .handler = &App.handle,
        .ctx = &app,
        .session = try session.Session.init(gpa, .{}),
    };
    var control = io.async(App.control, .{&app});
    const buf = try gpa.alloc(u8, read_buffer_len);
    defer gpa.free(buf);
    const end = conn.run(&source, buf, 0);
    control.await(io);
    conn.finish();
    try testing.expectEqual(Conn.End.linger, end);
    try testing.expectEqual(@as(usize, n), std.mem.count(u8, out.bytes.items, "response"));
}
