//! One HTTP/2 connection on the evented backend: `h2.Session`, a `Transport`, and the
//! handlers, which run one after the other in the worker's thread. Nothing here waits.
//!
//! Output is copied into a buffer that the worker's connections share, and which a
//! connection has only while bytes wait in it. A pull producer writes into that
//! buffer directly, when it is its stream's turn and the client takes more.

const std = @import("std");
const frame = @import("../h2/frame.zig");
const hpack = @import("../h2/hpack.zig");
const session = @import("../h2/session.zig");
const encodeHead = @import("../h2/serve.zig").encodeHead;
const response = @import("../http/response.zig");
const conn_mod = @import("conn.zig");
const Pool = @import("buffers.zig").Pool;
const Transport = @import("transport.zig").Transport;

const Response = response.Response;
const Stream = session.Stream;
const Session = session.Session;
const Flags = frame.Flags;
const FrameHeader = frame.FrameHeader;
const monotonicNow = conn_mod.monotonicNow;
const ms = std.time.ns_per_ms;

/// Holds the largest frame, and so do the output buffers.
pub const read_buffer_len = frame.header_len + frame.max_payload;
const out_len = 64 * 1024;
pub const Buffers = Pool(out_len);

/// What a connection does at most in one turn; then others have theirs.
pub const Turn = struct {
    requests: usize = 0,
    writes: usize = 0,
    reads: usize = 0,
};
const max_requests = 32;
const max_writes = 4;
const max_reads = 16;
/// How long the last frames may take to leave.
const drain_ms = 2000;

pub const Options = struct {
    session: session.Config,
    /// Without any request for this long, the connection is closed. 0 = never.
    idle_ns: i96,
    /// `write_buffer_size`: space for what a push `streamer` writes (more is a 500),
    /// and for what a pull `streamer` of unknown length writes at a time.
    write_len: usize,
    repoll_ns: i96,
    stream_idle_ns: i96,
};

/// A response body from a `PullStreamer`.
const Pull = struct {
    producer: response.PullStreamer,
    left: u64,
    /// Parked until then.
    until: i96 = 0,
    /// Since when there has been nothing.
    empty_since: ?i96 = null,
    /// For what does not go straight into the output buffer.
    buf: []u8 = &.{},
};

pub const Conn = struct {
    gpa: std.mem.Allocator,
    opts: Options,
    dispatcher: conn_mod.Dispatcher,
    buffers: *Buffers,
    date: *response.DateCache,
    session: Session,

    /// Not used yet: `in[0..in_len]`.
    in: []u8,
    in_len: usize,

    /// Not sent yet: `out[o_start..o_end]`. Borrowed while any is there.
    out: []u8 = &.{},
    o_start: usize = 0,
    o_end: usize = 0,
    /// Is being copied to `out`; `copied` bytes of its control frames or head are there.
    piece: ?session.Piece = null,
    copied: usize = 0,

    idle_since: i96,
    /// A request was handled since the last look at `idle_since`.
    busy: bool = false,
    /// When we last looked for input. What comes too late is judged by this time: the
    /// handlers that ran since may have taken long.
    read_at: i96,
    /// Since when part of a frame or of a header block has been there.
    partial_since: ?i96 = null,
    /// Since when the socket has taken nothing.
    stuck_since: ?i96 = null,
    /// Since when only output is left.
    leaving_since: ?i96 = null,
    /// No more input is processed; what there is of output is sent until then.
    ending: ?i96 = null,

    pub const Result = union(enum) {
        /// Call `step` again when there is input if `read`, or room for output if
        /// `write`, and at the latest at `deadline`.
        wait: struct { read: bool = true, write: bool, deadline: i96 },
        /// Everything was sent. Input may be unread: closing at once could destroy our
        /// last frames.
        linger,
        close,
    };

    /// `in` (`read_buffer_len`) starts with `in_len` bytes that came after the preface.
    pub fn init(gpa: std.mem.Allocator, opts: Options, dispatcher: conn_mod.Dispatcher, buffers: *Buffers, date: *response.DateCache, in: []u8, in_len: usize) error{OutOfMemory}!Conn {
        std.debug.assert(in.len >= read_buffer_len);
        return .{
            .gpa = gpa,
            .opts = opts,
            .dispatcher = dispatcher,
            .buffers = buffers,
            .date = date,
            .session = try .init(gpa, opts.session),
            .in = in,
            .in_len = in_len,
            .idle_since = monotonicNow(),
            .read_at = monotonicNow(),
        };
    }

    pub fn deinit(self: *Conn) void {
        self.session.deinit();
        self.buffers.put(&self.out);
        self.* = undefined;
    }

    /// Go on as far as possible in this `turn`. `partial`: the layer below holds part of something.
    /// `eof`: the peer sends nothing more than what is there.
    pub fn step(self: *Conn, t: Transport, turn: *Turn, partial: bool, eof: bool) Result {
        var drained = false;
        self.wakePulls(monotonicNow());
        while (true) {
            var more = false;
            if (self.ending == null) more = self.parse(turn) catch blk: {
                self.end();
                break :blk false;
            };
            const blocked = switch (self.write(t, turn)) {
                .closed => return .close,
                .blocked => true,
                .done => false,
            };
            const now = monotonicNow();
            if (self.ending) |until| {
                if (!blocked and !self.hasOutput()) return .linger;
                if (now >= until) return .close;
                return .{ .wait = .{ .read = false, .write = true, .deadline = until } };
            }
            if (!more and !drained and turn.reads < max_reads) {
                turn.reads += 1;
                self.read_at = now;
                const room = self.in[self.in_len..];
                switch (t.read(room)) {
                    .ok => |n| {
                        if (n == 0) return .close;
                        self.in_len += n;
                        drained = n < room.len and !eof;
                        continue;
                    },
                    .would_block => {},
                    .closed => return .close,
                }
            }
            more = more or (!drained and turn.reads >= max_reads);
            const deadline = self.checkTime(self.read_at, partial) orelse {
                if (self.stuck_since != null and self.ending == null) return .close;
                self.end();
                continue;
            };
            // Time made output.
            if (!blocked and !more and self.hasOutput()) continue;
            return .{ .wait = .{ .write = blocked or more, .deadline = deadline } };
        }
    }

    /// Say goodbye and send what is finished, as far as the socket takes it at once.
    pub fn goodbye(self: *Conn, t: Transport) void {
        self.session.goAway();
        var turn = Turn{};
        _ = self.write(t, &turn);
    }

    /// The server shuts down: GOAWAY, and a stream of unknown length, which may never
    /// end, is reset. The others are answered; then the connection ends. Called at each
    /// step while the shutdown lasts.
    pub fn stop(self: *Conn) void {
        self.session.goAway();
        var some = false;
        for (self.session.streams.items) |st| {
            if (!st.eager or st.aborted) continue;
            self.session.cancel(st);
            some = true;
        }
        if (some) self.reap();
    }

    /// Only what must still be said goes out.
    fn end(self: *Conn) void {
        self.ending = monotonicNow() + drain_ms * ms;
        self.session.abortAll();
        self.reap();
    }

    fn hasOutput(self: *const Conn) bool {
        return self.o_start != self.o_end or self.piece != null or self.session.pending();
    }

    // Input -------------------------------------------------------------------------

    /// Process the frames that are there. Returns whether it stopped before the last.
    fn parse(self: *Conn, turn: *Turn) Session.Error!bool {
        const s = &self.session;
        const now = monotonicNow();
        const date = self.date.get(conn_mod.realtimeSec());
        var used: usize = 0;
        defer {
            std.mem.copyForwards(u8, self.in[0 .. self.in_len - used], self.in[used..self.in_len]);
            self.in_len -= used;
        }
        while (true) {
            if (turn.requests >= max_requests) return true;
            const r = try s.next(self.in[used..self.in_len], now, date);
            if (s.aborted_some) self.reap();
            if (r.used == 0) return false;
            used += r.used;
            // A header block counts as a whole.
            if (s.block == null) self.partial_since = null;
            if (r.ready) |st| {
                turn.requests += 1;
                self.busy = true;
                self.handle(st, now, date);
            }
        }
    }

    fn handle(self: *Conn, st: *Stream, now: i96, date: []const u8) void {
        const arena = st.arena.allocator();
        const req = &st.request;
        var resp = self.dispatcher.dispatch(req, &st.arena);
        // An upgrade cannot come from the extractor: HTTP/2 has no `Upgrade`.
        if (resp.upgrade != null) resp = Response.invalidHeaders();
        var p = response.plan(resp, req.method, 1, true);
        var body: []const u8 = if (p.write_body) resp.body else "";
        if (p.run_producer and resp.pull_streamer == null) {
            body = self.render(arena, resp.streamer.?) orelse blk: {
                resp = .fromStatus(.internal_server_error);
                p = response.plan(resp, req.method, 1, true);
                break :blk "";
            };
            p.run_producer = false;
        }
        self.dispatcher.finish(resp.status, if (response.writesBody(resp.status, req.method)) std.math.lossyCast(usize, resp.bodyLen()) else 0);
        const head = encodeHead(arena, resp, p, date) catch return self.drop(st); // a reset
        if (p.run_producer) {
            const pull = arena.create(Pull) catch return self.drop(st);
            pull.* = .{ .producer = resp.pull_streamer.?, .left = resp.pull_streamer.?.length orelse std.math.maxInt(u64) };
            st.context = pull;
            st.pull = .ready;
            st.eager = pull.producer.length == null;
            _ = self.session.send(st, .{ .head = head }, now);
            return;
        }
        const out = Stream.Output{ .head = head, .data = body, .end = true };
        if (self.session.sendCopy(st, out)) return self.drop(st);
        _ = self.session.send(st, out, now);
    }

    /// What a push streamer writes. Null when it fails or that is too much.
    fn render(self: *Conn, arena: std.mem.Allocator, s: response.Streamer) ?[]const u8 {
        var w = std.Io.Writer.fixed(arena.alloc(u8, self.opts.write_len) catch return null);
        s.func(s.context, &w) catch return null;
        return w.buffered();
    }

    /// The request is over. Without the end of a response, that is a reset.
    fn drop(self: *Conn, st: *Stream) void {
        self.session.remove(st);
        Session.destroyDetached(self.gpa, st);
    }

    /// Drop the requests that the client or a limit has canceled.
    fn reap(self: *Conn) void {
        const s = &self.session;
        s.aborted_some = false;
        var i = s.streams.items.len;
        while (i != 0) {
            i -= 1;
            const st = s.streams.items[i];
            // One that is being copied is dropped after that.
            if (st.aborted and !st.writing) self.drop(st);
        }
    }

    // Output ------------------------------------------------------------------------

    /// Send what there is. With `blocked`, more is left: the socket takes no more now,
    /// or others should have their turn.
    fn write(self: *Conn, t: Transport, turn: *Turn) enum { done, blocked, closed } {
        while (true) {
            const now = monotonicNow();
            if (self.o_start == self.o_end) {
                self.o_start = 0;
                self.o_end = 0;
                if (!self.fill(now)) return .closed;
            }
            if (self.o_start == self.o_end) {
                self.stuck_since = null;
                self.buffers.put(&self.out);
                return .done;
            }
            if (turn.writes >= max_writes) return .blocked;
            turn.writes += 1;
            switch (t.write(self.out[self.o_start..self.o_end])) {
                .ok => |n| {
                    self.o_start += n;
                    self.stuck_since = null;
                },
                .would_block => {
                    if (self.stuck_since == null) self.stuck_since = now;
                    return .blocked;
                },
                .closed => return .closed,
            }
        }
    }

    /// Copy output to `out` until it is full or there is none. False without memory.
    fn fill(self: *Conn, now: i96) bool {
        if (self.piece == null and !self.session.pending()) return true;
        if (self.out.len == 0) self.out = self.buffers.get() orelse return false;
        while (true) {
            if (self.piece) |p| {
                if (!self.copy(p)) return true;
                self.session.wrote(p);
                self.piece = null;
                if (p == .stream and (p.stream.end or p.stream.stream.aborted)) self.drop(p.stream.stream);
                continue;
            }
            if (self.out.len - self.o_end < read_buffer_len) return true;
            const piece = self.session.take(now) orelse return true;
            if (piece == .pull) {
                self.produce(piece.pull.stream, piece.pull.max, now);
            } else {
                self.piece = piece;
                self.copied = 0;
            }
        }
    }

    /// Returns whether all of `piece` is in `out` now.
    fn copy(self: *Conn, piece: session.Piece) bool {
        const p = switch (piece) {
            .control => |bytes| {
                const n = @min(bytes.len - self.copied, self.out.len - self.o_end);
                self.put(bytes[self.copied..][0..n]);
                self.copied += n;
                return self.copied == bytes.len;
            },
            .stream => |p| p,
            .pull => unreachable,
        };
        const prefix: []const u8 = if (p.first_block) &hpack.empty_table_update else "";
        const total = if (p.head.len != 0) prefix.len + p.head.len else 0;
        while (self.copied < total) {
            const n = @min(total - self.copied, frame.max_payload);
            if (self.out.len - self.o_end < frame.header_len + n) return false;
            const kind: frame.Type = if (self.copied == 0) .headers else .continuation;
            var flags: u8 = if (self.copied + n == total) Flags.end_headers else 0;
            if (kind == .headers and p.end and p.data.len == 0) flags |= Flags.end_stream;
            self.put(&(FrameHeader{ .len = @intCast(n), .type = kind, .flags = flags, .stream = p.stream.id }).bytes());
            if (self.copied == 0) self.put(prefix);
            self.put(p.head[self.copied -| prefix.len .. self.copied + n - prefix.len]);
            self.copied += n;
        }
        if (total != 0 and p.data.len == 0) return true;
        if (self.out.len - self.o_end < frame.header_len + p.data.len) return false;
        self.put(&(FrameHeader{ .len = @intCast(p.data.len), .type = .data, .flags = if (p.end) Flags.end_stream else 0, .stream = p.stream.id }).bytes());
        self.put(p.data);
        return true;
    }

    fn put(self: *Conn, bytes: []const u8) void {
        @memcpy(self.out[self.o_end..][0..bytes.len], bytes);
        self.o_end += bytes.len;
    }

    /// Let the producer of `st` write a DATA frame into `out`, which has room for one.
    /// One of unknown length may need all of the space that it gets over HTTP/1.1, for
    /// an SSE event: when the client takes less, it writes into a buffer of its own.
    fn produce(self: *Conn, st: *Stream, max: usize, now: i96) void {
        const pull: *Pull = @ptrCast(@alignCast(st.context.?));
        const at = self.o_end + frame.header_len;
        const sized = pull.producer.length != null;
        const direct = sized or max >= self.opts.write_len;
        if (!direct and pull.buf.len == 0) pull.buf = st.arena.allocator().alloc(u8, self.opts.write_len) catch return self.drop(st);
        var n: usize = 0;
        var last = false;
        switch (pull.producer.next(if (direct) self.out[at..][0..@intCast(@min(max, pull.left))] else pull.buf)) {
            .chunk => |len| if (len == 0) {
                // Nothing yet.
                const since = pull.empty_since orelse now;
                pull.empty_since = since;
                if (self.opts.stream_idle_ns != 0 and now - since > self.opts.stream_idle_ns) return self.drop(st);
                st.pull = .parked;
                pull.until = now + self.opts.repoll_ns;
                return;
            } else {
                n = len;
                pull.empty_since = null;
                pull.left -= if (sized) len else 0;
                last = pull.left == 0;
            },
            .done => {
                // Fewer bytes than announced: the client has to know.
                if (sized) return self.drop(st);
                last = true;
            },
            .err => return self.drop(st),
        }
        if (!direct and !last) {
            _ = self.session.send(st, .{ .data = pull.buf[0..n] }, now);
            return;
        }
        self.out[self.o_end..][0..frame.header_len].* = (FrameHeader{ .len = @intCast(n), .type = .data, .flags = if (last) Flags.end_stream else 0, .stream = st.id }).bytes();
        self.o_end = at + n;
        self.session.pulled(st, n, last, now);
        if (last) self.drop(st);
    }

    // Time --------------------------------------------------------------------------

    fn wakePulls(self: *Conn, now: i96) void {
        for (self.session.streams.items) |st| {
            if (st.pull != .parked) continue;
            const pull: *const Pull = @ptrCast(@alignCast(st.context.?));
            if (pull.until <= now) st.pull = .ready;
        }
    }

    /// When to look again at the latest; null when the connection is over.
    fn checkTime(self: *Conn, now: i96, partial: bool) ?i96 {
        const s = &self.session;
        const limit = self.opts.session.timeout_ns;
        var wake: i96 = std.math.maxInt(i96);
        if (self.in_len == 0 and !partial and s.block == null and s.settings_seen) {
            self.partial_since = null;
        } else {
            const since = self.partial_since orelse now;
            self.partial_since = since;
            if (limit != 0) {
                if (now - since >= limit) return null;
                wake = @min(wake, since + limit);
            }
        }
        if (limit != 0) if (self.stuck_since) |since| {
            if (now - since >= limit) return null;
            wake = @min(wake, since + limit);
        };
        if (s.tick(now, self.date.get(conn_mod.realtimeSec()))) |at| wake = @min(wake, at);
        if (s.aborted_some) self.reap();
        if (s.broken) return null;
        for (s.streams.items) |st| {
            if (st.pull != .parked) continue;
            const pull: *const Pull = @ptrCast(@alignCast(st.context.?));
            wake = @min(wake, pull.until);
        }
        if (self.busy or s.streams.items.len != 0) self.idle_since = monotonicNow();
        self.busy = false;
        if (s.streams.items.len != 0) return wake;
        if (self.opts.idle_ns != 0 and !s.going_away) {
            if (now - self.idle_since >= self.opts.idle_ns) s.goAway() else wake = @min(wake, self.idle_since + self.opts.idle_ns);
        }
        if (s.going_away or s.peer_going_away) {
            const since = self.leaving_since orelse now;
            self.leaving_since = since;
            if (!self.hasOutput()) return null;
            if (limit != 0) {
                if (now - since >= limit) return null;
                wake = @min(wake, since + limit);
            }
        }
        return wake;
    }
};

// -----------------------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------------------

const testing = std.testing;

/// A connection in memory, with a small client.
const Bench = struct {
    conn: Conn,
    buffers: Buffers = .{ .gpa = testing.allocator },
    date: response.DateCache = .{},
    in: [read_buffer_len]u8 = undefined,

    /// From the client, and to it.
    up: std.ArrayList(u8) = .empty,
    up_pos: usize = 0,
    eof: bool = false,
    down: std.ArrayList(u8) = .empty,
    /// What one call takes at most, and what the socket takes until somebody reads.
    read_max: usize = std.math.maxInt(usize),
    write_max: usize = std.math.maxInt(usize),
    write_room: usize = std.math.maxInt(usize),
    writes: usize = 0,

    handled: usize = 0,
    finished: usize = 0,
    cleaned: usize = 0,
    decoder: hpack.Decoder = .{},
    parsed: usize = 0,
    /// Of an unfinished header block.
    block: std.ArrayList(u8) = .empty,
    block_end: bool = false,
    block_id: ?u31 = null,
    /// By stream number / 2.
    got: [200]Got = @splat(.{}),
    goaway: ?frame.ErrorCode = null,
    settings_acks: usize = 0,

    const Got = struct {
        status: u16 = 0,
        long: usize = 0,
        body: std.ArrayList(u8) = .empty,
        ended: bool = false,
        reset: ?frame.ErrorCode = null,

        pub fn field(g: *Got, name: []const u8, value: []const u8) void {
            if (std.mem.eql(u8, name, ":status")) g.status = std.fmt.parseInt(u16, value, 10) catch 0;
            if (std.mem.eql(u8, name, "x-long")) g.long = value.len;
        }
    };

    const gpa = testing.allocator;
    const defaults = Options{ .session = .{ .max_streams = 64 }, .idle_ns = 0, .write_len = 8192, .repoll_ns = 0, .stream_idle_ns = 0 };

    fn create(opts: Options) !*Bench {
        const b = try gpa.create(Bench);
        errdefer gpa.destroy(b);
        b.* = .{ .conn = undefined };
        b.conn = try .init(gpa, opts, .{ .ctx = b, .dispatchFn = dispatch, .finishFn = finish }, &b.buffers, &b.date, &b.in, 0);
        errdefer b.destroy();
        // All the window there is.
        try b.put(.settings, 0, 0, "\x00\x04\x7f\xff\xff\xff");
        try b.put(.window_update, 0, 0, "\x7f\xff\x00\x00");
        return b;
    }

    fn destroy(b: *Bench) void {
        b.conn.deinit();
        b.buffers.deinit();
        b.up.deinit(gpa);
        b.down.deinit(gpa);
        b.block.deinit(gpa);
        for (&b.got) |*g| g.body.deinit(gpa);
        gpa.destroy(b);
    }

    fn transport(b: *Bench) Transport {
        return .{ .context = b, .readFn = read, .writeFn = write, .shutdownSendFn = undefined };
    }
    fn read(ctx: *anyopaque, buf: []u8) @import("transport.zig").IoResult {
        const b: *Bench = @ptrCast(@alignCast(ctx));
        const left = b.up.items[b.up_pos..];
        if (left.len == 0) return if (b.eof) .closed else .would_block;
        const n = @min(left.len, buf.len, b.read_max);
        @memcpy(buf[0..n], left[0..n]);
        b.up_pos += n;
        return .{ .ok = n };
    }
    fn write(ctx: *anyopaque, buf: []const u8) @import("transport.zig").IoResult {
        const b: *Bench = @ptrCast(@alignCast(ctx));
        b.writes += 1;
        const n = @min(buf.len, b.write_max, b.write_room);
        if (n == 0) return .would_block;
        b.write_room -= n;
        b.down.appendSlice(gpa, buf[0..n]) catch return .closed;
        return .{ .ok = n };
    }

    fn step(b: *Bench) Conn.Result {
        var turn = Turn{};
        return b.conn.step(b.transport(), &turn, false, b.eof);
    }

    fn put(b: *Bench, kind: frame.Type, flags: u8, id: u31, payload: []const u8) !void {
        try b.up.appendSlice(gpa, &(FrameHeader{ .len = @intCast(payload.len), .type = kind, .flags = flags, .stream = id }).bytes());
        try b.up.appendSlice(gpa, payload);
    }

    fn get(b: *Bench, id: u31, path: []const u8) !void {
        var block: std.ArrayList(u8) = .empty;
        defer block.deinit(gpa);
        for ([_][2][]const u8{ .{ ":method", "GET" }, .{ ":scheme", "http" }, .{ ":authority", "x" }, .{ ":path", path } }) |f| try hpack.encode(gpa, &block, f[0], f[1]);
        try b.put(.headers, Flags.end_headers | Flags.end_stream, id, block.items);
    }

    /// Check and collect the frames that arrived whole.
    fn collect(b: *Bench) !void {
        while (true) {
            const rest = b.down.items[b.parsed..];
            if (rest.len < frame.header_len) return;
            const h = FrameHeader.parse(rest[0..frame.header_len]);
            try testing.expect(h.len <= frame.max_payload);
            if (rest.len < frame.header_len + h.len) return;
            const payload = rest[frame.header_len..][0..h.len];
            b.parsed += frame.header_len + h.len;
            // Nothing comes between the parts of a header block.
            if (b.block_id) |id| try testing.expect(h.type == .continuation and h.stream == id) else try testing.expect(h.type != .continuation);
            const g = &b.got[h.stream / 2];
            if (h.stream != 0) try testing.expect(!g.ended and g.reset == null);
            switch (h.type) {
                .headers, .continuation => {
                    if (h.type == .headers) b.block_end = h.flags & Flags.end_stream != 0;
                    b.block_id = h.stream;
                    try b.block.appendSlice(gpa, payload);
                    if (h.flags & Flags.end_headers == 0) continue;
                    const scratch = try gpa.alloc(u8, hpack.Decoder.scratchLen(b.block.items.len));
                    defer gpa.free(scratch);
                    try b.decoder.decode(b.block.items, scratch, g);
                    b.block.clearRetainingCapacity();
                    b.block_id = null;
                    g.ended = b.block_end;
                },
                .data => {
                    try testing.expect(g.status != 0);
                    try g.body.appendSlice(gpa, payload);
                    g.ended = h.flags & Flags.end_stream != 0;
                },
                .rst_stream => g.reset = @fromBackingInt(std.mem.readInt(u32, payload[0..4], .big)),
                .goaway => b.goaway = @fromBackingInt(std.mem.readInt(u32, payload[4..8], .big)),
                .settings => b.settings_acks += h.flags & Flags.ack,
                else => {},
            }
        }
    }

    // The application -----------------------------------------------------------------

    const Source = struct {
        b: *Bench,
        node: @import("../http/cleanup.zig").Cleanup.Node = .{ .func = over },
        left: usize,
        calls: usize = 0,

        fn next(s: *Source, buf: []u8) response.PullResult {
            s.calls += 1;
            if (s.calls % 3 == 0) return .{ .chunk = 0 };
            if (s.left == 0) return .done;
            const n = @min(buf.len, s.left, 1 + s.calls * 5000);
            for (buf[0..n], 0..) |*c, i| c.* = byte(s.left - i);
            s.left -= n;
            return .{ .chunk = n };
        }
        fn nothing(s: *Source, _: []u8) response.PullResult {
            s.calls += 1;
            return .{ .chunk = 0 };
        }
        /// Events that need nearly all of the space there is.
        fn events(s: *Source, buf: []u8) response.PullResult {
            s.calls += 1;
            if (s.calls == 4) return .done;
            if (buf.len < 8000) return .err;
            @memset(buf[0..8000], 'e');
            return .{ .chunk = 8000 };
        }
        fn fail(_: *Source, _: []u8) response.PullResult {
            return .err;
        }
        fn over(node: *@import("../http/cleanup.zig").Cleanup.Node) void {
            const s: *Source = @alignCast(@fieldParentPtr("node", node));
            s.b.cleaned += 1;
        }
    };

    const body_len = 150_000;
    const long_value: [40_000]u8 = @splat('v');
    fn byte(left: usize) u8 {
        return @truncate(left / 7);
    }

    fn pushed(_: *const u8, w: *std.Io.Writer) anyerror!void {
        try w.splatByteAll('s', 5000);
    }
    fn pushedTooMuch(_: *const u8, w: *std.Io.Writer) anyerror!void {
        try w.splatByteAll('s', 9000);
    }

    fn dispatch(ctx: *anyopaque, req: *const @import("../http/request.zig").Request, arena: *std.heap.ArenaAllocator) Response {
        const b: *Bench = @ptrCast(@alignCast(ctx));
        b.handled += 1;
        return b.respond(req.path, arena.allocator(), req) catch Response.fromStatus(.internal_server_error);
    }
    fn finish(ctx: *anyopaque, _: response.Status, _: usize) void {
        const b: *Bench = @ptrCast(@alignCast(ctx));
        b.finished += 1;
    }
    fn respond(b: *Bench, path: []const u8, a: std.mem.Allocator, req: *const @import("../http/request.zig").Request) !Response {
        if (std.mem.eql(u8, path, "/text")) return Response.text("hello");
        if (std.mem.eql(u8, path, "/slow")) {
            // Meanwhile, the body of request 1 arrives.
            const until = monotonicNow() + 30 * ms;
            while (monotonicNow() < until) {}
            try b.put(.data, Flags.end_stream, 1, "body");
            return Response.text("slow");
        }
        if (std.mem.eql(u8, path, "/echo")) return Response.text(req.body);
        if (std.mem.eql(u8, path, "/long")) return Response.text("x").withHeader(a, "x-long", &long_value);
        if (std.mem.eql(u8, path, "/pushed")) return Response.stream(u8, &0, pushed, "text/plain");
        if (std.mem.eql(u8, path, "/toomuch")) return Response.stream(u8, &0, pushedTooMuch, "text/plain");
        if (std.mem.eql(u8, path, "/big")) {
            const body = try a.alloc(u8, body_len);
            for (body, 0..) |*c, i| c.* = byte(body_len - i);
            return Response.text(body);
        }
        const s = try a.create(Source);
        s.* = .{ .b = b, .left = body_len };
        req.cleanup.?.add(&s.node);
        if (std.mem.eql(u8, path, "/never")) return Response.streamPull(Source, s, Source.nothing, "text/plain");
        if (std.mem.eql(u8, path, "/events")) return Response.streamPull(Source, s, Source.events, "text/plain");
        if (std.mem.eql(u8, path, "/longpull")) return Response.streamPull(Source, s, Source.next, "text/plain").withHeader(a, "x-long", &long_value);
        if (std.mem.eql(u8, path, "/fails")) return Response.streamPull(Source, s, Source.fail, "text/plain");
        var r = Response.streamPull(Source, s, Source.next, "text/plain");
        if (std.mem.eql(u8, path, "/sized")) r.pull_streamer.?.length = body_len;
        if (std.mem.eql(u8, path, "/short")) r.pull_streamer.?.length = body_len + 1;
        return r;
    }
};

test "h2 conn: every response arrives whole, however the socket takes it" {
    const paths = [_][]const u8{ "/text", "/long", "/pushed", "/big", "/sized", "/pull", "/toomuch", "/fails", "/short" };
    for (0..40) |seed| {
        var prng = std.Random.DefaultPrng.init(seed);
        const rand = prng.random();
        const b = try Bench.create(Bench.defaults);
        defer b.destroy();
        const n = 24;
        var which: [n]usize = undefined;
        var sent: usize = 0;
        for (0..200_000) |_| {
            if (sent < n and rand.uintLessThan(u8, 3) == 0) {
                which[sent] = rand.uintLessThan(usize, paths.len);
                try b.get(@intCast(2 * sent + 1), paths[which[sent]]);
                sent += 1;
            }
            b.read_max = 1 + rand.uintLessThan(usize, 60);
            b.write_max = 1 + rand.uintLessThan(usize, if (seed % 2 == 0) 90_000 else 3000);
            b.write_room = rand.uintLessThan(usize, 200_000);
            try testing.expect(b.step() == .wait);
            try b.collect();
            const over = for (b.got[0..n]) |g| {
                if (!g.ended and g.reset == null) break false;
            } else true;
            if (over) break;
        } else return error.TestUnexpectedResult;

        var pulls: usize = 0;
        for (which, b.got[0..n]) |w, g| {
            const p = paths[w];
            errdefer std.debug.print("seed {d}: {s}\n", .{ seed, p });
            if (std.mem.eql(u8, p, "/fails") or std.mem.eql(u8, p, "/short")) {
                pulls += 1;
                try testing.expectEqual(frame.ErrorCode.internal_error, g.reset.?);
                continue;
            }
            try testing.expectEqual(@as(u16, if (std.mem.eql(u8, p, "/toomuch")) 500 else 200), g.status);
            if (std.mem.eql(u8, p, "/text")) try testing.expectEqualStrings("hello", g.body.items);
            if (std.mem.eql(u8, p, "/long")) try testing.expect(g.long == Bench.long_value.len and g.body.items.len == 1);
            if (std.mem.eql(u8, p, "/pushed")) try testing.expectEqual(@as(usize, 5000), g.body.items.len);
            if (std.mem.eql(u8, p, "/big") or std.mem.eql(u8, p, "/sized") or std.mem.eql(u8, p, "/pull")) {
                pulls += @intFromBool(!std.mem.eql(u8, p, "/big"));
                try testing.expectEqual(@as(usize, Bench.body_len), g.body.items.len);
                for (g.body.items, 0..) |c, i| try testing.expectEqual(Bench.byte(Bench.body_len - i), c);
            }
        }
        // Nothing is left, and the buffer is back in the pool.
        b.write_room = std.math.maxInt(usize);
        _ = b.step();
        try testing.expectEqual(@as(usize, 0), b.conn.session.streams.items.len);
        try testing.expectEqual(@as(usize, 0), b.conn.out.len);
        try testing.expectEqual(@as(usize, 1), b.buffers.free_len);
        try testing.expectEqual(n, b.handled);
        try testing.expectEqual(n, b.finished);
        try testing.expectEqual(pulls, b.cleaned);
    }
}

test "h2 conn: one step does a bounded part of the work" {
    const b = try Bench.create(Bench.defaults);
    defer b.destroy();
    for (0..100) |i| try b.get(@intCast(2 * i + 1), "/text");
    var steps: usize = 0;
    while (b.handled < 100) : (steps += 1) {
        const before = b.handled;
        const r = b.step();
        try testing.expect(b.handled - before <= max_requests);
        // What is left does not wait for input.
        if (b.handled < 100) try testing.expect(r.wait.write);
    }
    try testing.expectEqual(@as(usize, 4), steps);
    try testing.expect(!b.step().wait.write);

    // A body for which the socket has endless room.
    for (100..110) |i| try b.get(@intCast(2 * i + 1), "/big");
    steps = 0;
    while (true) : (steps += 1) {
        b.writes = 0;
        const r = b.step();
        try testing.expect(b.writes <= max_writes);
        if (!r.wait.write) break;
    }
    try testing.expect(steps >= 10 * Bench.body_len / (max_writes * out_len) - 1);
    try b.collect();
    for (b.got[100..110]) |g| try testing.expect(g.ended and g.body.items.len == Bench.body_len);
}

test "h2 conn: a turn can have several steps, and input is read although output goes on" {
    const b = try Bench.create(Bench.defaults);
    defer b.destroy();
    for (0..3) |i| try b.get(@intCast(2 * i + 1), "/big");
    _ = b.step();
    var turn = Turn{ .requests = max_requests - 1, .writes = max_writes };
    for (3..6) |i| try b.get(@intCast(2 * i + 1), "/text");
    for (0..2) |_| try testing.expect(b.conn.step(b.transport(), &turn, false, false).wait.write);
    try testing.expectEqual(@as(usize, 4), b.handled);
    try testing.expectEqual(b.up.items.len, b.up_pos);
    while (b.step().wait.write) {}
    try b.collect();
    for (b.got[0..6]) |g| try testing.expect(g.ended);
}

test "h2 conn: requests that are answered at once keep the connection from being idle" {
    var opts = Bench.defaults;
    opts.idle_ns = std.time.ns_per_s;
    const b = try Bench.create(opts);
    defer b.destroy();
    b.conn.idle_since -= 2 * std.time.ns_per_s;
    try b.get(1, "/text");
    const w = b.step().wait;
    try testing.expect(w.deadline > monotonicNow() + std.time.ns_per_s / 2);
    try b.collect();
    try testing.expect(b.goaway == null and b.got[0].ended);
    b.conn.idle_since -= 2 * std.time.ns_per_s;
    try testing.expect(b.step() == .linger);
    try b.collect();
    try testing.expectEqual(frame.ErrorCode.no_error, b.goaway.?);
}

test "h2 conn: a slow handler does not make another request late" {
    var opts = Bench.defaults;
    opts.session.timeout_ns = 15 * ms;
    const b = try Bench.create(opts);
    defer b.destroy();
    var block: std.ArrayList(u8) = .empty;
    defer block.deinit(Bench.gpa);
    for ([_][2][]const u8{ .{ ":method", "POST" }, .{ ":scheme", "http" }, .{ ":authority", "x" }, .{ ":path", "/echo" } }) |f| try hpack.encode(Bench.gpa, &block, f[0], f[1]);
    try b.put(.headers, Flags.end_headers, 1, block.items);
    try b.get(3, "/slow");
    // Late already, so the worker comes back at once.
    try testing.expect(b.step().wait.deadline <= monotonicNow());
    _ = b.step();
    try b.collect();
    try testing.expectEqualStrings("slow", b.got[1].body.items);
    try testing.expectEqualStrings("body", b.got[0].body.items);
}

test "h2 conn: the last frames leave before the end, and nothing is read meanwhile" {
    const b = try Bench.create(Bench.defaults);
    defer b.destroy();
    try b.get(1, "/big");
    b.write_room = 20_000;
    const blocked = b.step().wait;
    try testing.expect(blocked.read and blocked.write);
    try b.put(.ping, 0, 0, "short"); // FRAME_SIZE_ERROR
    try b.get(3, "/text");
    const ending = b.step().wait;
    try testing.expect(!ending.read and ending.write);
    try testing.expectEqual(@as(usize, 1), b.handled);
    b.write_room = std.math.maxInt(usize);
    try testing.expect(b.step() == .linger);
    try b.collect();
    try testing.expectEqual(b.down.items.len, b.parsed);
    try testing.expectEqual(frame.ErrorCode.frame_size_error, b.goaway.?);
    try testing.expect(!b.got[0].ended);

    // A client that takes nothing does not get for ever.
    const d = try Bench.create(Bench.defaults);
    defer d.destroy();
    d.write_room = 0;
    try d.put(.ping, 0, 0, "short");
    try testing.expect(!d.step().wait.read);
    d.conn.ending = monotonicNow();
    try testing.expect(d.step() == .close);
}

test "h2 conn: requests before the end of the input are answered" {
    const b = try Bench.create(Bench.defaults);
    defer b.destroy();
    try b.get(1, "/text");
    try b.get(3, "/never");
    b.eof = true;
    try testing.expect(b.step() == .close);
    try b.collect();
    try testing.expectEqualStrings("hello", b.got[0].body.items);
}

test "h2 conn: a stream without data is asked again later, and not for ever" {
    var opts = Bench.defaults;
    opts.repoll_ns = 20 * ms;
    opts.stream_idle_ns = 60 * ms;
    const b = try Bench.create(opts);
    defer b.destroy();
    try b.get(1, "/never");
    const t0 = monotonicNow();
    const first = b.step().wait;
    try testing.expect(!first.write and first.deadline >= t0 + 20 * ms and first.deadline <= monotonicNow() + 20 * ms);
    // Without a buffer meanwhile, and not asked just because something else happens.
    try testing.expectEqual(@as(usize, 0), b.conn.out.len);
    const pull: *Pull = @ptrCast(@alignCast(b.conn.session.streams.items[0].context.?));
    const source: *Bench.Source = @ptrCast(@alignCast(pull.producer.context));
    const calls = source.calls;
    pull.until = monotonicNow() + std.time.ns_per_hour;
    try b.put(.ping, 0, 0, "12345678");
    _ = b.step();
    try testing.expectEqual(calls, source.calls);
    pull.until = 0;
    _ = b.step();
    try testing.expectEqual(calls + 1, source.calls);
    pull.until = 0;
    pull.empty_since = monotonicNow() - 61 * ms;
    _ = b.step();
    try b.collect();
    try testing.expectEqual(frame.ErrorCode.internal_error, b.got[0].reset.?);
    try testing.expectEqual(@as(usize, 1), b.cleaned);
}

test "h2 conn: a producer of unknown length has room for a whole event, whatever the window" {
    const b = try Bench.create(Bench.defaults);
    defer b.destroy();
    try b.put(.settings, 0, 0, "\x00\x04\x00\x00\x03\xe8"); // initial window 1000
    try b.get(1, "/events");
    for (0..24) |i| {
        _ = b.step();
        try b.collect();
        try testing.expectEqual(1000 * (i + 1), b.got[0].body.items.len);
        // The end needs no window.
        try testing.expectEqual(i == 23, b.got[0].ended);
        if (i != 23) try b.put(.window_update, 0, 1, "\x00\x00\x03\xe8");
    }
    try testing.expectEqual(@as(usize, 1), b.cleaned);
}

test "h2 conn: a request that is canceled while its head is being sent" {
    const b = try Bench.create(Bench.defaults);
    defer b.destroy();
    _ = b.step();
    b.write_room = 0;
    // The second head does not fit into the buffer.
    try b.get(1, "/long");
    try b.get(3, "/longpull");
    _ = b.step();
    try testing.expect(b.conn.piece != null and b.conn.copied != 0);
    try b.put(.rst_stream, 0, 3, "\x00\x00\x00\x08");
    _ = b.step();
    b.write_room = std.math.maxInt(usize);
    try testing.expect(!b.step().wait.write);
    try b.collect();
    try testing.expectEqual(b.down.items.len, b.parsed);
    try testing.expect(b.got[0].ended and b.got[1].long == Bench.long_value.len);
    try testing.expectEqual(@as(usize, 0), b.conn.session.streams.items.len);
    try testing.expectEqual(@as(usize, 1), b.cleaned);
}

test "h2 conn: goodbye sends what is finished" {
    const b = try Bench.create(Bench.defaults);
    defer b.destroy();
    b.write_room = 0;
    try b.get(1, "/text");
    try b.get(3, "/big");
    _ = b.step();
    b.write_room = 100_000;
    b.conn.goodbye(b.transport());
    try b.collect();
    try testing.expectEqual(frame.ErrorCode.no_error, b.goaway.?);
    try testing.expectEqualStrings("hello", b.got[0].body.items);
}

test "fuzz: h2 conn" {
    try testing.fuzz({}, fuzzConn, .{});
}

fn fuzzConn(_: void, smith: *testing.Smith) anyerror!void {
    var opts = Bench.defaults;
    opts.session = .{ .max_streams = 4, .max_body = 100, .max_header_list = 400 };
    const b = try Bench.create(opts);
    defer b.destroy();
    const paths = [_][]const u8{ "/text", "/long", "/pushed", "/big", "/sized", "/pull", "/never", "/fails", "/short" };
    var id: u31 = 1;
    for (0..48) |_| {
        switch (smith.valueRangeAtMost(u8, 0, 4)) {
            0, 1 => if (id < 300) {
                try b.get(id, paths[smith.valueRangeAtMost(u8, 0, paths.len - 1)]);
                id += 2;
            },
            2 => try b.put(.rst_stream, 0, smith.valueRangeAtMost(u31, 0, id), "\x00\x00\x00\x08"),
            3 => {
                var buf: [64]u8 = undefined;
                const n = smith.slice(&buf);
                try b.put(@fromBackingInt(smith.valueRangeAtMost(u8, 0, 10)), smith.value(u8), smith.valueRangeAtMost(u31, 0, id), buf[0..n]);
            },
            else => {},
        }
        b.write_room = smith.value(u16);
        b.write_max = 1 + @as(usize, smith.value(u16));
        b.read_max = 1 + @as(usize, smith.value(u8));
        const r = b.step();
        try testing.expectEqual(b.handled, b.finished);
        try testing.expect(b.conn.session.streams.items.len <= 8);
        // Borrowed only while something waits.
        try testing.expect((b.conn.out.len == 0) == (b.conn.o_start == b.conn.o_end));
        if (r != .wait) break;
    }
}
