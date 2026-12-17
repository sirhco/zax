//! The server side of one HTTP/2 connection (RFC 9113) without I/O, locks or
//! clocks: frames go in through `next`, requests come out of it, and `take` says
//! what to write. The caller serializes all calls and passes the time in.
//!
//! Bodies are read whole before a request is handed out. Their memory is bounded
//! by `max_body` per request and `body_budget` per connection, not by flow
//! control, so one slow upload never blocks another.

const std = @import("std");
const hpack = @import("hpack.zig");
const frame = @import("frame.zig");
const request = @import("../http/request.zig");
const syntax = @import("../http/syntax.zig");
const Status = @import("../http/response.zig").Status;
const Cleanup = @import("../http/cleanup.zig").Cleanup;
const Header = request.Header;
const ErrorCode = frame.ErrorCode;
const FrameHeader = frame.FrameHeader;
const Flags = frame.Flags;
const Allocator = std.mem.Allocator;

pub const Config = struct {
    /// Requests in progress at once; a canceled one counts until its handler is done.
    max_streams: u32 = 32,
    /// Size of a header list as RFC 9113 §6.5.2 counts it; more is a 431.
    max_header_list: usize = 16 * 1024,
    /// Largest request body; more is a 413.
    max_body: usize = 16 * 1024,
    /// For a whole request, and for a client that takes no more data. 0 = no limit.
    timeout_ns: i96 = 0,

    /// Body bytes held by all requests of the connection together.
    fn bodyBudget(self: Config) usize {
        return @max(8 * 1024 * 1024, self.max_body *| 4);
    }
};

/// What the connection may have in flight towards us; request bodies are bounded
/// otherwise, so this only has to be large enough not to slow an upload down.
const conn_window = 1024 * 1024;

/// Answers to pings, settings and bad requests that the client has not taken yet.
const max_control = 64 * 1024;
/// Output up to this size is copied behind them, up to this much in all.
const max_copy = 4 * 1024;
const max_copied = max_control / 2;

/// Frames that cost us work and the client nothing (resets, pings, settings,
/// empty DATA...): a burst of 1000, then 200 per second.
const nuisance_ns = 5 * std.time.ns_per_ms;
const nuisance_burst = 1000;

/// HEADERS and CONTINUATION frames one header block may be cut into.
const max_block_frames = 64;

pub const Stream = struct {
    id: u31,
    /// Owns everything the request and its response allocate.
    arena: std.heap.ArenaAllocator,
    cleanup: Cleanup = .{},
    request: request.Request = undefined,
    state: enum { body, handed_out } = .body,
    /// Gone for the client (or the connection is): nothing more is sent.
    aborted: bool = false,
    /// Our END_STREAM was taken, or the handler is done without one.
    ended: bool = false,
    /// The handler is done.
    over: bool = false,
    /// What the peer allows us to send; can be negative (§6.9.2).
    window: i64,
    out: Output = .{},
    /// After `out`, the body comes from a producer of the caller, see `Piece.pull`.
    pull: enum { none, ready, parked } = .none,
    /// Ask it without window too: what it makes may wait, or be the end.
    eager: bool = false,
    /// For the caller.
    context: ?*anyopaque = null,
    /// The taken part of `out` is being written.
    writing: bool = false,
    /// Order of service: the lowest goes first.
    turn: u64 = 0,
    /// When `out` last got shorter, or was set.
    progress: i96 = 0,
    /// For the caller: signaled when `out` was sent or the stream aborted.
    changed: std.Io.Condition = .init,

    deadline: ?i96,
    body: std.ArrayList(u8) = .empty,
    /// The request's content-length.
    declared: ?usize = null,
    /// Counted against the body budget.
    held: usize = 0,

    /// Whether what it has to send next is data.
    fn needsWindow(st: *const Stream) bool {
        if (st.out.head.len != 0) return false;
        if (st.out.isEmpty()) return st.pull == .ready and !st.eager;
        return st.out.data.len != 0;
    }

    pub const Output = struct {
        /// An encoded header block.
        head: []const u8 = "",
        data: []const u8 = "",
        /// END_STREAM after `data`.
        end: bool = false,

        pub fn isEmpty(self: Output) bool {
            return self.head.len == 0 and self.data.len == 0 and !self.end;
        }
    };
};

/// One thing to write, valid until it is passed to `wrote`.
pub const Piece = union(enum) {
    /// Whole frames.
    control: []const u8,
    stream: struct { stream: *Stream, head: []const u8, data: []const u8, end: bool, first_block: bool },
    /// It is the turn of a stream with `pull` set to `ready`: up to `max` bytes may go.
    /// Goes to `pulled`, not to `wrote`.
    pull: struct { stream: *Stream, max: usize },
};

pub const Session = struct {
    gpa: Allocator,
    config: Config,
    decoder: hpack.Decoder = .{},
    streams: std.ArrayList(*Stream) = .empty,
    /// Streams without our END_STREAM; what the client sees as concurrent.
    active: usize = 0,
    held: usize = 0,
    /// The highest stream the client opened.
    last_id: u31 = 0,
    /// Recently closed streams, for frames that crossed ours on the way.
    closed: [128]Closed = @splat(.{}),
    closed_n: usize = 0,

    /// A header block that is not complete yet.
    block: ?struct { id: u31, end_stream: bool, bad: bool, frames: usize } = null,
    /// When the last header block began.
    block_since: i96 = 0,
    block_buf: std.ArrayList(u8) = .empty,
    scratch: std.ArrayList(u8) = .empty,

    settings_seen: bool = false,
    peer_window: i64 = frame.default_window,
    /// When DATA was last taken.
    progress: i96 = std.math.minInt(i96),
    /// Window of new streams.
    peer_initial: i64 = frame.default_window,
    recv_window: i64 = conn_window,
    recv_unannounced: u32 = 0,

    control: std.ArrayList(u8) = .empty,
    control_taken: std.ArrayList(u8) = .empty,
    table_update_sent: bool = false,
    turns: u64 = 0,

    nuisance_until: i96 = std.math.minInt(i96),
    /// A GOAWAY was queued: no new requests.
    going_away: bool = false,
    /// The last stream it named; a later one must not name a higher one (§6.8).
    goaway_id: ?u31 = null,
    peer_going_away: bool = false,
    /// An answer could not be queued outside `next`: the client would wait for it, so
    /// the caller must end the connection.
    broken: bool = false,
    /// Set when streams were aborted whose handlers may be waiting.
    aborted_some: bool = false,

    const Closed = struct { id: u31 = 0, by_us: bool = false };

    /// The connection is over. A GOAWAY is queued if it can be.
    pub const Error = error{ConnectionError};

    pub fn init(gpa: Allocator, config: Config) Allocator.Error!Session {
        var self = Session{ .gpa = gpa, .config = config };
        errdefer self.control.deinit(gpa);
        var payload: [18]u8 = undefined;
        putSetting(payload[0..6], .max_concurrent_streams, config.max_streams);
        putSetting(payload[6..12], .initial_window_size, self.streamWindow());
        putSetting(payload[12..18], .max_header_list_size, std.math.lossyCast(u32, config.max_header_list));
        try self.control.appendSlice(gpa, &(FrameHeader{ .len = payload.len, .type = .settings }).bytes());
        try self.control.appendSlice(gpa, &payload);
        try self.control.appendSlice(gpa, &windowUpdate(0, conn_window - frame.default_window));
        return self;
    }

    /// All handed-out streams must have been removed.
    pub fn deinit(self: *Session) void {
        while (self.streams.items.len != 0) self.destroy(self.streams.items[0]);
        self.streams.deinit(self.gpa);
        self.block_buf.deinit(self.gpa);
        self.scratch.deinit(self.gpa);
        self.control.deinit(self.gpa);
        self.control_taken.deinit(self.gpa);
    }

    /// Enough for a body of the largest size plus the byte that proves it too
    /// large, and never less than what a client assumes before it reads our settings.
    fn streamWindow(self: *const Session) u32 {
        return @intCast(std.math.clamp(self.config.max_body +| 1, frame.default_window, frame.max_window));
    }

    // Input ---------------------------------------------------------------------

    pub const Step = struct {
        /// Bytes used; 0 means a whole frame is not there yet.
        used: usize,
        /// A complete request. It stays in the session until `remove`.
        ready: ?*Stream = null,
    };

    /// Process at most one frame from the start of `buf`. `date` is for answers the
    /// session gives itself.
    pub fn next(self: *Session, buf: []const u8, now: i96, date: []const u8) Error!Step {
        return self.nextInner(buf, now, date) catch |e| switch (e) {
            error.ConnectionError => error.ConnectionError,
            error.OutOfMemory => self.fail(.internal_error),
        };
    }

    const Inner = Error || Allocator.Error;

    fn nextInner(self: *Session, buf: []const u8, now: i96, date: []const u8) Inner!Step {
        if (buf.len < frame.header_len) return .{ .used = 0 };
        const h = FrameHeader.parse(buf[0..frame.header_len]);
        if (!self.settings_seen and (h.type != .settings or h.flags & Flags.ack != 0)) return self.fail(.protocol_error);
        if (h.len > frame.max_payload) return self.fail(.frame_size_error);
        // Nothing may come between the parts of a header block (§6.10).
        if (self.block) |b| {
            if (h.type != .continuation or h.stream != b.id) return self.fail(.protocol_error);
        } else if (h.type == .continuation) return self.fail(.protocol_error);
        const used = frame.header_len + @as(usize, h.len);
        if (buf.len < used) return .{ .used = 0 };
        const payload = buf[frame.header_len..used];

        const ready: ?*Stream = switch (h.type) {
            .data => try self.onData(h, payload, now, date),
            .headers => try self.onHeaders(h, payload, now, date),
            .continuation => try self.onContinuation(h, payload, now, date),
            else => blk: {
                try self.onOther(h, payload, now);
                break :blk null;
            },
        };
        return .{ .used = used, .ready = ready };
    }

    fn onData(self: *Session, h: FrameHeader, payload: []const u8, now: i96, date: []const u8) Inner!?*Stream {
        if (h.stream == 0 or self.isIdle(h.stream)) return self.fail(.protocol_error);
        // Padding counts for flow control (§6.9.1).
        self.recv_window -= h.len;
        if (self.recv_window < 0) return self.fail(.flow_control_error);
        self.recv_unannounced += h.len;
        if (self.recv_unannounced >= conn_window / 2) {
            try self.queue(&windowUpdate(0, @intCast(self.recv_unannounced)));
            self.recv_window += self.recv_unannounced;
            self.recv_unannounced = 0;
        }
        const data = try self.unpad(h, payload);
        const end = h.flags & Flags.end_stream != 0;
        if (data.len == 0 and !end) try self.nuisance(now);

        const st = self.find(h.stream) orelse {
            if (self.closedByUs(h.stream)) return null;
            try self.nuisance(now);
            try self.queueReset(h.stream, .stream_closed);
            return null;
        };
        if (st.state != .body) {
            if (!st.aborted) try self.reset(st, .stream_closed);
            return null;
        }
        const total = st.body.items.len + data.len;
        if (st.declared) |n| if (total > n or (end and total != n)) return self.drop(st, .protocol_error);
        if (total > self.config.max_body) return self.answer(st, .payload_too_large, date, end);
        if (total > st.held) {
            if (!self.hold(st, total)) return self.drop(st, .refused_stream);
        }
        try st.body.appendSlice(self.gpa, data);
        // The window covers the largest body without padding.
        if (h.len != data.len and !end) try self.queue(&windowUpdate(st.id, @intCast(h.len - data.len)));
        if (!end) return null;
        return self.handOut(st);
    }

    fn onHeaders(self: *Session, h: FrameHeader, payload: []const u8, now: i96, date: []const u8) Inner!?*Stream {
        if (h.stream % 2 == 0) return self.fail(.protocol_error);
        var block = try self.unpad(h, payload);
        var bad = false;
        if (h.flags & Flags.priority != 0) {
            if (block.len < 5) return self.fail(.frame_size_error);
            // A stream cannot depend on itself (RFC 7540 §5.3.1).
            bad = dependency(block) == h.stream;
            block = block[5..];
        }
        const end_stream = h.flags & Flags.end_stream != 0;
        self.block_since = now;
        if (h.flags & Flags.end_headers != 0) return self.onBlock(h.stream, end_stream, bad, block, now, date);
        self.block = .{ .id = h.stream, .end_stream = end_stream, .bad = bad, .frames = 1 };
        self.block_buf.clearRetainingCapacity();
        try self.block_buf.appendSlice(self.gpa, block);
        return null;
    }

    fn onContinuation(self: *Session, h: FrameHeader, payload: []const u8, now: i96, date: []const u8) Inner!?*Stream {
        const b = &self.block.?;
        b.frames += 1;
        // Twice the limit, so that a list that is merely too large gets its 431.
        if (b.frames > max_block_frames or self.block_buf.items.len + payload.len > self.config.max_header_list *| 2)
            return self.fail(.enhance_your_calm);
        try self.block_buf.appendSlice(self.gpa, payload);
        if (h.flags & Flags.end_headers == 0) return null;
        const done = b.*;
        self.block = null;
        return self.onBlock(done.id, done.end_stream, done.bad, self.block_buf.items, now, date);
    }

    /// Every block must be decoded, whatever becomes of it: the next one builds on it.
    fn onBlock(self: *Session, id: u31, end_stream: bool, bad: bool, block: []const u8, now: i96, date: []const u8) Inner!?*Stream {
        try self.scratch.ensureTotalCapacity(self.gpa, hpack.Decoder.scratchLen(block.len));
        const scratch = self.scratch.allocatedSlice();
        if (id <= self.last_id) {
            var t = Trailers{ .max = self.config.max_header_list };
            self.decoder.decode(block, scratch, &t) catch return self.fail(.compression_error);
            const st = self.find(id) orelse {
                try self.nuisance(now);
                if (self.closedByUs(id)) return null;
                return self.fail(if (self.wasClosed(id)) .stream_closed else .protocol_error);
            };
            if (st.state != .body) {
                if (st.aborted) try self.nuisance(now) else try self.reset(st, .stream_closed);
                return null;
            }
            // Trailers end the request (§8.1); they are checked and dropped.
            if (!end_stream or t.bad or bad) return self.drop(st, .protocol_error);
            if (st.declared) |n| if (st.body.items.len != n) return self.drop(st, .protocol_error);
            return self.handOut(st);
        }
        self.last_id = id;
        if (self.going_away or self.active >= self.config.max_streams or self.streams.items.len >= self.config.max_streams * 2) {
            var t = Trailers{ .max = self.config.max_header_list };
            self.decoder.decode(block, scratch, &t) catch return self.fail(.compression_error);
            try self.nuisance(now);
            // What else comes on it is ignored.
            self.remember(id, true);
            // After a GOAWAY the client knows that this one was not processed.
            if (self.going_away) return null;
            try self.queueReset(id, .refused_stream);
            return null;
        }

        const st = try self.create(id);
        var sink = RequestHead{ .arena = st.arena.allocator(), .max = self.config.max_header_list };
        self.decoder.decode(block, scratch, &sink) catch {
            self.destroy(st);
            return self.fail(.compression_error);
        };
        if (sink.oom) return error.OutOfMemory;
        if (bad or sink.malformed) return self.drop(st, .protocol_error);
        if (sink.too_large) return self.answer(st, .request_header_fields_too_large, date, end_stream);
        const refusal = sink.finish(st) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            error.Malformed => return self.drop(st, .protocol_error),
        };
        if (refusal) |status| return self.answer(st, status, date, end_stream);
        if (st.declared) |n| {
            if (end_stream and n != 0) return self.drop(st, .protocol_error);
            if (n > self.config.max_body) return self.answer(st, .payload_too_large, date, end_stream);
            if (!self.hold(st, n)) return self.drop(st, .refused_stream);
            try st.body.ensureTotalCapacityPrecise(self.gpa, n);
        }
        const framing: request.Framing = if (end_stream) .none else .chunked;
        switch (request.expectAction(&st.request, framing, false)) {
            .none => {},
            .reject_417 => return self.answer(st, .expectation_failed, date, end_stream),
            .send_continue => try self.queueHead(id, .@"continue", null, false),
        }
        if (end_stream) return self.handOut(st);
        return null;
    }

    fn onOther(self: *Session, h: FrameHeader, payload: []const u8, now: i96) Inner!void {
        switch (h.type) {
            .settings => {
                if (h.stream != 0) return self.fail(.protocol_error);
                if (h.flags & Flags.ack != 0) {
                    if (h.len != 0) return self.fail(.frame_size_error);
                    return;
                }
                if (h.len % 6 != 0) return self.fail(.frame_size_error);
                try self.nuisance(now);
                self.settings_seen = true;
                var i: usize = 0;
                while (i < payload.len) : (i += 6) try self.applySetting(payload[i..][0..6]);
                try self.queue(&(FrameHeader{ .len = 0, .type = .settings, .flags = Flags.ack }).bytes());
            },
            .ping => {
                if (h.stream != 0) return self.fail(.protocol_error);
                if (h.len != 8) return self.fail(.frame_size_error);
                if (h.flags & Flags.ack != 0) return;
                try self.nuisance(now);
                try self.queue(&(FrameHeader{ .len = 8, .type = .ping, .flags = Flags.ack }).bytes());
                try self.queue(payload);
            },
            .window_update => {
                if (h.len != 4) return self.fail(.frame_size_error);
                const n = std.mem.readInt(u32, payload[0..4], .big) & frame.max_window;
                if (h.stream == 0) {
                    if (n == 0) return self.fail(.protocol_error);
                    self.peer_window += n;
                    if (self.peer_window > frame.max_window) return self.fail(.flow_control_error);
                    return;
                }
                if (self.isIdle(h.stream)) return self.fail(.protocol_error);
                const st = self.find(h.stream) orelse return;
                if (st.aborted) return;
                if (n == 0) return self.resetAny(st, .protocol_error);
                st.window += n;
                if (st.window > frame.max_window) return self.resetAny(st, .flow_control_error);
            },
            .rst_stream => {
                if (h.stream == 0 or self.isIdle(h.stream)) return self.fail(.protocol_error);
                if (h.len != 4) return self.fail(.frame_size_error);
                const st = self.find(h.stream) orelse return;
                try self.nuisance(now);
                self.remember(st.id, false);
                self.abort(st);
            },
            .priority => {
                if (h.stream == 0) return self.fail(.protocol_error);
                try self.nuisance(now);
                const code: ErrorCode = if (h.len != 5)
                    .frame_size_error
                else if (dependency(payload) == h.stream)
                    .protocol_error
                else
                    return;
                // A stream that is not open cannot be reset.
                const st = self.find(h.stream) orelse return self.fail(code);
                if (!st.aborted) try self.resetAny(st, code);
            },
            .goaway => {
                if (h.stream != 0) return self.fail(.protocol_error);
                if (h.len < 8) return self.fail(.frame_size_error);
                self.peer_going_away = true;
            },
            .push_promise => return self.fail(.protocol_error),
            .data, .headers, .continuation => unreachable,
            _ => {}, // §4.1: ignored
        }
    }

    fn applySetting(self: *Session, s: *const [6]u8) Inner!void {
        const v = std.mem.readInt(u32, s[2..6], .big);
        switch (@as(frame.Setting, @fromBackingInt(std.mem.readInt(u16, s[0..2], .big)))) {
            .enable_push => if (v > 1) return self.fail(.protocol_error),
            .max_frame_size => if (v < frame.max_payload or v > std.math.maxInt(u24)) return self.fail(.protocol_error),
            .initial_window_size => {
                if (v > frame.max_window) return self.fail(.flow_control_error);
                const delta = @as(i64, v) - self.peer_initial;
                self.peer_initial = v;
                for (self.streams.items) |st| {
                    if (st.aborted or st.ended) continue;
                    st.window += delta;
                    if (st.window > frame.max_window) return self.fail(.flow_control_error);
                }
            },
            // Our encoder uses no table, we open no streams, and a too long response
            // head is the client's to reject.
            .header_table_size, .max_concurrent_streams, .max_header_list_size, _ => {},
        }
    }

    fn unpad(self: *Session, h: FrameHeader, payload: []const u8) Error![]const u8 {
        if (h.flags & Flags.padded == 0) return payload;
        if (payload.len == 0) return self.fail(.frame_size_error);
        const n = payload[0];
        if (n >= payload.len) return self.fail(.protocol_error);
        return payload[1 .. payload.len - n];
    }

    fn dependency(payload: []const u8) u31 {
        return @truncate(std.mem.readInt(u32, payload[0..4], .big));
    }

    /// Not opened yet by the client, or not the client's to open (§5.1.1).
    fn isIdle(self: *const Session, id: u31) bool {
        return id % 2 == 0 or id > self.last_id;
    }

    // Output --------------------------------------------------------------------

    /// What to write next, or null. Control frames first, then 16 KiB at most from
    /// the stream that waited longest and may send.
    pub fn take(self: *Session, now: i96) ?Piece {
        if (self.control.items.len != 0) {
            std.debug.assert(self.control_taken.items.len == 0);
            std.mem.swap(std.ArrayList(u8), &self.control, &self.control_taken);
            return .{ .control = self.control_taken.items };
        }
        const st = self.nextStream() orelse return null;
        const room: u64 = @intCast(@max(0, @min(st.window, self.peer_window, frame.max_payload)));
        if (st.out.isEmpty()) return .{ .pull = .{ .stream = st, .max = @intCast(room) } };
        const n: usize = @intCast(@min(room, st.out.data.len));
        const end = st.out.end and n == st.out.data.len;
        const piece = Piece{ .stream = .{ .stream = st, .head = st.out.head, .data = st.out.data[0..n], .end = end, .first_block = self.firstBlock(st.out.head) } };
        st.out = .{ .data = st.out.data[n..], .end = st.out.end and !end };
        st.window -= @intCast(n);
        self.peer_window -= @intCast(n);
        st.writing = true;
        st.progress = now;
        if (n != 0) self.progress = now;
        self.turns += 1;
        st.turn = self.turns;
        if (end) {
            st.ended = true;
            self.active -= 1;
        }
        return piece;
    }

    /// Whether `take` would return something.
    pub fn pending(self: *const Session) bool {
        return self.control.items.len != 0 or self.nextStream() != null;
    }

    /// The stream that may send and has waited longest for its turn.
    fn nextStream(self: *const Session) ?*Stream {
        var best: ?*Stream = null;
        for (self.streams.items) |st| {
            if (st.aborted or st.writing or (st.out.isEmpty() and st.pull != .ready)) continue;
            if (st.needsWindow() and (st.window <= 0 or self.peer_window <= 0)) continue;
            if (best == null or st.turn < best.?.turn) best = st;
        }
        return best;
    }

    fn firstBlock(self: *Session, head: []const u8) bool {
        if (head.len == 0 or self.table_update_sent) return false;
        self.table_update_sent = true;
        return true;
    }

    pub fn wrote(self: *Session, piece: Piece) void {
        switch (piece) {
            .control => if (self.control_taken.capacity > max_copy) self.control_taken.clearAndFree(self.gpa) else self.control_taken.clearRetainingCapacity(),
            .stream => |p| p.stream.writing = false,
            .pull => unreachable,
        }
    }

    /// The producer of `st` made `n` bytes, which the caller writes as one DATA frame.
    pub fn pulled(self: *Session, st: *Stream, n: usize, end: bool, now: i96) void {
        st.window -= @intCast(n);
        self.peer_window -= @intCast(n);
        self.turns += 1;
        st.turn = self.turns;
        if (n != 0) {
            st.progress = now;
            self.progress = now;
        }
        if (end) {
            st.pull = .none;
            st.ended = true;
            self.active -= 1;
        }
    }

    /// Queue output of a handed-out stream. False when nobody will get it.
    pub fn send(self: *Session, st: *Stream, out: Stream.Output, now: i96) bool {
        if (st.aborted) return false;
        std.debug.assert(st.out.isEmpty() and !st.writing and !st.ended);
        st.out = out;
        st.progress = now;
        // Behind those that already wait.
        self.turns += 1;
        st.turn = self.turns;
        return true;
    }

    /// Like `send` for output that is small and may go at once: copied, so that the
    /// handler need not wait for whoever is writing. False when it is not.
    pub fn sendCopy(self: *Session, st: *Stream, out: Stream.Output) bool {
        const n = out.head.len + out.data.len;
        if (n > max_copy or self.control.items.len + n > max_copied) return false;
        if (st.aborted or out.data.len > @max(0, @min(st.window, self.peer_window))) return false;
        // Others that wait for their turn come first.
        if (self.nextStream() != null) return false;
        std.debug.assert(st.out.isEmpty() and !st.writing and !st.ended);
        const q = &self.control;
        q.ensureUnusedCapacity(self.gpa, n + 2 * frame.header_len + hpack.empty_table_update.len) catch return false;
        const data_frame = out.data.len != 0 or (out.head.len == 0 and out.end);
        const end: u8 = if (out.end) Flags.end_stream else 0;
        if (out.head.len != 0) {
            const prefix: []const u8 = if (self.firstBlock(out.head)) &hpack.empty_table_update else "";
            const flags = Flags.end_headers | if (data_frame) 0 else end;
            q.appendSliceAssumeCapacity(&(FrameHeader{ .len = @intCast(prefix.len + out.head.len), .type = .headers, .flags = flags, .stream = st.id }).bytes());
            q.appendSliceAssumeCapacity(prefix);
            q.appendSliceAssumeCapacity(out.head);
        }
        if (data_frame) {
            q.appendSliceAssumeCapacity(&(FrameHeader{ .len = @intCast(out.data.len), .type = .data, .flags = end, .stream = st.id }).bytes());
            q.appendSliceAssumeCapacity(out.data);
            st.window -= @intCast(out.data.len);
            self.peer_window -= @intCast(out.data.len);
        }
        if (out.end) {
            st.ended = true;
            self.active -= 1;
        }
        return true;
    }

    /// The handler is done with `st`. A response that did not get its end is cut off with
    /// a reset. `st` still counts towards twice `max_streams` until `remove`, so that slow
    /// cleanups cannot pile up.
    pub fn finish(self: *Session, st: *Stream) void {
        if (st.over) return;
        if (!st.aborted and !st.ended) self.queueReset(st.id, .internal_error) catch {
            self.broken = true;
        };
        if (!st.aborted) self.remember(st.id, !st.ended);
        if (!st.ended) self.active -= 1;
        st.ended = true;
        st.aborted = true;
        st.over = true;
    }

    /// Take `st` out of the session. The caller then destroys it with `destroyDetached`.
    pub fn remove(self: *Session, st: *Stream) void {
        self.finish(st);
        self.detach(st);
    }

    /// Reset a handed-out stream from our side, such as one that may never end when the
    /// server shuts down. Its handler finds out when it next sends.
    pub fn cancel(self: *Session, st: *Stream) void {
        self.reset(st, .cancel) catch {
            self.broken = true;
        };
    }

    /// A handed-out stream for which there is nobody to run the handler.
    pub fn refuse(self: *Session, st: *Stream) void {
        self.queueReset(st.id, .refused_stream) catch {
            self.broken = true;
        };
        self.remember(st.id, true);
        self.destroy(st);
    }

    // Time ----------------------------------------------------------------------

    /// Give up on requests that do not arrive and on clients that do not read.
    /// Returns when to call this again at the latest.
    pub fn tick(self: *Session, now: i96, date: []const u8) ?i96 {
        const limit = self.config.timeout_ns;
        if (limit == 0) return null;
        var wake: ?i96 = null;
        var i = self.streams.items.len;
        while (i != 0) {
            i -= 1;
            const st = self.streams.items[i];
            if (st.aborted) continue;
            const until = if (st.state == .body)
                st.deadline orelse continue
            else if (!st.needsWindow() or st.writing)
                continue
            else if (st.window <= 0)
                st.progress + limit
            else if (self.peer_window <= 0)
                // Others may be using up what the client grants.
                @max(st.progress, self.progress) + limit
            else
                // Waits for its turn.
                continue;
            if (until > now) {
                wake = @min(wake orelse until, until);
            } else if (st.state == .body) {
                _ = self.answer(st, .request_timeout, date, false) catch {
                    self.broken = true;
                };
            } else {
                self.reset(st, .cancel) catch {
                    self.broken = true;
                };
            }
        }
        return wake;
    }

    /// Stop taking requests; those that came in are still answered.
    pub fn goAway(self: *Session) void {
        if (self.going_away) return;
        self.queueGoaway(.no_error);
    }

    /// The connection is gone: nothing can be sent any more.
    pub fn abortAll(self: *Session) void {
        var i = self.streams.items.len;
        while (i != 0) {
            i -= 1;
            self.abort(self.streams.items[i]);
        }
    }

    // Helpers -------------------------------------------------------------------

    fn fail(self: *Session, code: ErrorCode) Error {
        self.queueGoaway(code);
        return error.ConnectionError;
    }

    fn queueGoaway(self: *Session, code: ErrorCode) void {
        self.going_away = true;
        if (self.goaway_id == null) self.goaway_id = self.last_id;
        var b: [frame.header_len + 8]u8 = undefined;
        b[0..frame.header_len].* = (FrameHeader{ .len = 8, .type = .goaway }).bytes();
        std.mem.writeInt(u32, b[9..13], self.goaway_id.?, .big);
        std.mem.writeInt(u32, b[13..17], @backingInt(code), .big);
        self.queue(&b) catch {};
    }

    fn queue(self: *Session, bytes: []const u8) Inner!void {
        // The client does not read what it asked for.
        if (self.control.items.len + bytes.len > max_control) return error.ConnectionError;
        try self.control.appendSlice(self.gpa, bytes);
    }

    fn queueReset(self: *Session, id: u31, code: ErrorCode) Inner!void {
        var b: [frame.header_len + 4]u8 = undefined;
        b[0..frame.header_len].* = (FrameHeader{ .len = 4, .type = .rst_stream, .stream = id }).bytes();
        std.mem.writeInt(u32, b[9..13], @backingInt(code), .big);
        try self.queue(&b);
    }

    /// A response without a body, made here.
    fn queueHead(self: *Session, id: u31, status: Status, date: ?[]const u8, end: bool) Inner!void {
        var block: std.ArrayList(u8) = .empty;
        defer block.deinit(self.gpa);
        try block.appendNTimes(self.gpa, 0, frame.header_len);
        var code: [3]u8 = undefined;
        _ = std.fmt.bufPrint(&code, "{d}", .{status.code()}) catch unreachable;
        if (!self.table_update_sent) {
            try block.appendSlice(self.gpa, &hpack.empty_table_update);
            self.table_update_sent = true;
        }
        try hpack.encode(self.gpa, &block, ":status", &code);
        if (date) |d| {
            try hpack.encode(self.gpa, &block, "content-length", "0");
            try hpack.encode(self.gpa, &block, "date", d);
        }
        const flags: u8 = Flags.end_headers | @as(u8, if (end) Flags.end_stream else 0);
        block.items[0..frame.header_len].* = (FrameHeader{ .len = @intCast(block.items.len - frame.header_len), .type = .headers, .flags = flags, .stream = id }).bytes();
        try self.queue(block.items);
    }

    fn nuisance(self: *Session, now: i96) Error!void {
        self.nuisance_until = @max(self.nuisance_until, now) + nuisance_ns;
        if (self.nuisance_until - now > nuisance_burst * nuisance_ns) return self.fail(.enhance_your_calm);
    }

    /// Answer a request that is not handed out, and forget it.
    fn answer(self: *Session, st: *Stream, status: Status, date: []const u8, got_end: bool) Inner!?*Stream {
        const id = st.id;
        self.remember(id, true);
        self.destroy(st);
        try self.queueHead(id, status, date, true);
        // Tells the client to stop sending the body (§8.1).
        if (!got_end) try self.queueReset(id, .no_error);
        return null;
    }

    /// Reset a request that is not handed out, and forget it.
    fn drop(self: *Session, st: *Stream, code: ErrorCode) Inner!?*Stream {
        const id = st.id;
        self.remember(id, true);
        self.destroy(st);
        try self.queueReset(id, code);
        return null;
    }

    /// Reset a handed-out stream; its handler finds out when it next sends.
    fn reset(self: *Session, st: *Stream, code: ErrorCode) Inner!void {
        self.remember(st.id, true);
        self.abort(st);
        try self.queueReset(st.id, code);
    }

    fn resetAny(self: *Session, st: *Stream, code: ErrorCode) Inner!void {
        if (st.state == .body) {
            _ = try self.drop(st, code);
        } else try self.reset(st, code);
    }

    fn abort(self: *Session, st: *Stream) void {
        if (st.state == .body) return self.destroy(st);
        st.aborted = true;
        self.aborted_some = true;
    }

    fn create(self: *Session, id: u31) Allocator.Error!*Stream {
        try self.streams.ensureUnusedCapacity(self.gpa, 1);
        const st = try self.gpa.create(Stream);
        st.* = .{
            .id = id,
            .arena = .init(self.gpa),
            .window = self.peer_initial,
            .deadline = if (self.config.timeout_ns != 0) self.block_since + self.config.timeout_ns else null,
        };
        self.streams.appendAssumeCapacity(st);
        self.active += 1;
        return st;
    }

    fn handOut(_: *Session, st: *Stream) *Stream {
        st.request.body = st.body.items;
        st.request.cleanup = &st.cleanup;
        st.state = .handed_out;
        return st;
    }

    fn hold(self: *Session, st: *Stream, n: usize) bool {
        const total = self.held - st.held + n;
        if (total > self.config.bodyBudget()) return false;
        self.held = total;
        st.held = n;
        return true;
    }

    fn detach(self: *Session, st: *Stream) void {
        const i = std.mem.indexOfScalar(*Stream, self.streams.items, st).?;
        _ = self.streams.swapRemove(i);
        self.held -= st.held;
        if (!st.ended) self.active -= 1;
    }

    fn destroy(self: *Session, st: *Stream) void {
        self.detach(st);
        destroyDetached(self.gpa, st);
    }

    pub fn destroyDetached(gpa: Allocator, st: *Stream) void {
        st.cleanup.run();
        st.body.deinit(gpa);
        st.arena.deinit();
        gpa.destroy(st);
    }

    fn find(self: *const Session, id: u31) ?*Stream {
        for (self.streams.items) |st| if (st.id == id) return st;
        return null;
    }

    fn remember(self: *Session, id: u31, by_us: bool) void {
        self.closed[self.closed_n % self.closed.len] = .{ .id = id, .by_us = by_us };
        self.closed_n += 1;
    }

    fn wasClosed(self: *const Session, id: u31) bool {
        for (self.closed) |c| if (c.id == id) return true;
        return false;
    }

    fn closedByUs(self: *const Session, id: u31) bool {
        for (self.closed) |c| if (c.id == id and c.by_us) return true;
        return false;
    }
};

fn windowUpdate(id: u31, n: u31) [frame.header_len + 4]u8 {
    var b: [frame.header_len + 4]u8 = undefined;
    b[0..frame.header_len].* = (FrameHeader{ .len = 4, .type = .window_update, .stream = id }).bytes();
    std.mem.writeInt(u32, b[9..13], n, .big);
    return b;
}

fn putSetting(b: *[6]u8, id: frame.Setting, value: u32) void {
    std.mem.writeInt(u16, b[0..2], @backingInt(id), .big);
    std.mem.writeInt(u32, b[2..6], value, .big);
}

/// Field rules of §8.2: lower-case token names, no surrounding whitespace in
/// values, and nothing that is about the connection.
fn fieldOk(name: []const u8, value: []const u8) bool {
    if (!syntax.isToken(name) or !syntax.isFieldValue(value)) return false;
    for (name) |c| if (std.ascii.isUpper(c)) return false;
    if (value.len != 0 and (isBlank(value[0]) or isBlank(value[value.len - 1]))) return false;
    const banned = [_][]const u8{ "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade" };
    for (banned) |b| if (std.mem.eql(u8, name, b)) return false;
    if (std.mem.eql(u8, name, "te") and !std.ascii.eqlIgnoreCase(value, "trailers")) return false;
    return true;
}

fn isBlank(c: u8) bool {
    return c == ' ' or c == '\t';
}

/// Checks trailers, or a block that only has to be decoded.
const Trailers = struct {
    max: usize,
    size: usize = 0,
    bad: bool = false,

    pub fn field(self: *Trailers, name: []const u8, value: []const u8) void {
        // One byte can stand for a field of 4 KiB, so stop looking early.
        self.size += name.len + value.len + hpack.entry_overhead;
        if (self.bad or self.size > self.max or !fieldOk(name, value)) self.bad = true; // a ':' is no token character
    }
};

/// Collects a request's header list and turns it into a `Request`.
const RequestHead = struct {
    arena: Allocator,
    max: usize,
    size: usize = 0,
    method: ?[]const u8 = null,
    scheme: ?[]const u8 = null,
    authority: ?[]const u8 = null,
    path: ?[]const u8 = null,
    headers: std.ArrayList(Header) = .empty,
    cookies: std.ArrayList(u8) = .empty,
    cookie_at: ?usize = null,
    malformed: bool = false,
    too_large: bool = false,
    oom: bool = false,

    pub fn field(self: *RequestHead, name: []const u8, value: []const u8) void {
        self.size += name.len + value.len + hpack.entry_overhead;
        if (self.size > self.max) self.too_large = true;
        if (self.malformed or self.too_large or self.oom) return;
        self.add(name, value) catch |e| switch (e) {
            error.OutOfMemory => self.oom = true,
            error.Malformed => self.malformed = true,
        };
    }

    const Bad = error{ OutOfMemory, Malformed };

    fn add(self: *RequestHead, name: []const u8, value: []const u8) Bad!void {
        if (name.len != 0 and name[0] == ':') {
            // Pseudo-header fields come first, once each (§8.3).
            if (self.headers.items.len != 0 or !syntax.isFieldValue(value)) return error.Malformed;
            const names = [_][]const u8{ ":method", ":scheme", ":authority", ":path" };
            const slots = [_]*?[]const u8{ &self.method, &self.scheme, &self.authority, &self.path };
            for (names, slots) |n, slot| if (std.mem.eql(u8, name, n)) {
                if (slot.* != null) return error.Malformed;
                slot.* = try self.arena.dupe(u8, value);
                return;
            };
            return error.Malformed;
        }
        if (!fieldOk(name, value)) return error.Malformed;
        // One more than allowed is kept, so that `finish` sees that there were too many.
        if (self.headers.items.len > request.max_headers) return;
        if (std.mem.eql(u8, name, "cookie")) {
            // Clients may split it (§8.2.3); handlers expect one line.
            if (self.cookie_at != null) {
                try self.cookies.appendSlice(self.arena, "; ");
                return self.cookies.appendSlice(self.arena, value);
            }
            self.cookie_at = self.headers.items.len;
            try self.cookies.appendSlice(self.arena, value);
        }
        try self.headers.append(self.arena, .{ .name = try self.arena.dupe(u8, name), .value = try self.arena.dupe(u8, value) });
    }

    /// Fill in `st.request`. Returns the status to refuse the request with, if any;
    /// the rules are those of the HTTP/1.1 parser.
    fn finish(self: *RequestHead, st: *Stream) Bad!?Status {
        const method_name = self.method orelse return error.Malformed;
        if (!syntax.isToken(method_name)) return error.Malformed;
        const method = request.Method.parse(method_name);
        const target = if (method == .CONNECT) blk: {
            // §8.5
            if (self.scheme != null or self.path != null) return error.Malformed;
            const a = self.authority orelse return error.Malformed;
            if (!syntax.isAuthorityForm(a)) return error.Malformed;
            break :blk a;
        } else blk: {
            if ((self.scheme orelse return error.Malformed).len == 0) return error.Malformed;
            const p = self.path orelse return error.Malformed;
            if (p.len == 0) return error.Malformed;
            for (p) |c| if (c <= 0x20 or c == 0x7f) return error.Malformed;
            if (p[0] != '/' and !(method == .OPTIONS and std.mem.eql(u8, p, "*"))) return error.Malformed;
            break :blk p;
        };

        if (self.cookie_at) |i| self.headers.items[i].value = self.cookies.items;
        var host: ?[]const u8 = self.authority;
        var host_at: ?usize = null;
        for (self.headers.items, 0..) |h, i| {
            if (std.mem.eql(u8, h.name, "content-length")) {
                if (st.declared != null) return error.Malformed;
                st.declared = syntax.parseDecimal(h.value) orelse return error.Malformed;
            } else if (std.mem.eql(u8, h.name, "host")) {
                if (host_at != null) return error.Malformed;
                host_at = i;
                // §8.3.1: they must not disagree.
                if (self.authority) |a| if (!std.ascii.eqlIgnoreCase(a, h.value)) return error.Malformed;
                host = h.value;
            }
        }
        if (host_at == null) if (self.authority) |a| {
            try self.headers.insert(self.arena, 0, .{ .name = "host", .value = a });
        };
        if (self.headers.items.len > request.max_headers) return .request_header_fields_too_large;

        const q = std.mem.indexOfScalar(u8, target, '?');
        st.request = .{
            .method = method orelse return .not_implemented,
            .target = target,
            .path = target[0 .. q orelse target.len],
            .query = if (q) |i| target[i + 1 ..] else "",
            .version_major = 2,
            .version_minor = 0,
            .headers = self.headers.items,
            .body = "",
        };
        const h = host orelse return .bad_request;
        if (h.len == 0 or !syntax.isHostValue(h)) return .bad_request;
        return null;
    }
};

// Tests -------------------------------------------------------------------------
const testing = std.testing;

/// Plays the client: queues frames, feeds them in, and renders what comes back as
/// one line per frame.
const Peer = struct {
    s: Session,
    in: std.ArrayList(u8) = .empty,
    out: std.ArrayList(u8) = .empty,
    decoder: hpack.Decoder = .{},
    now: i96 = 0,
    ready: [8]*Stream = undefined,
    ready_n: usize = 0,
    failed: bool = false,

    const gpa = testing.allocator;

    fn init(config: Config) !Peer {
        var p = Peer{ .s = try Session.init(gpa, config) };
        try p.put(.settings, 0, 0, "");
        try p.feed();
        try p.expect("SETTINGS\nWINDOW_UPDATE 0\nSETTINGS ack\n");
        return p;
    }

    fn deinit(p: *Peer) void {
        for (p.ready[0..p.ready_n]) |st| {
            p.s.remove(st);
            Session.destroyDetached(gpa, st);
        }
        p.s.deinit();
        p.in.deinit(gpa);
        p.out.deinit(gpa);
    }

    fn put(p: *Peer, kind: frame.Type, flags: u8, id: u31, payload: []const u8) !void {
        try p.in.appendSlice(gpa, &(FrameHeader{ .len = @intCast(payload.len), .type = kind, .flags = flags, .stream = id }).bytes());
        try p.in.appendSlice(gpa, payload);
    }

    /// HEADERS with `fields` ("name value" each).
    fn headers(p: *Peer, id: u31, flags: u8, fields: []const []const u8) !void {
        var block: std.ArrayList(u8) = .empty;
        defer block.deinit(gpa);
        for (fields) |f| try putField(&block, f);
        try p.put(.headers, flags | Flags.end_headers, id, block.items);
    }

    /// Not through `hpack.encode`, which would write names in lower case.
    fn putField(block: *std.ArrayList(u8), f: []const u8) !void {
        const sp = std.mem.indexOfScalar(u8, f, ' ').?;
        try block.appendSlice(gpa, &.{ 0, @intCast(sp) });
        try block.appendSlice(gpa, f[0..sp]);
        const value = f[sp + 1 ..];
        if (value.len < 127) try block.append(gpa, @intCast(value.len)) else {
            try block.append(gpa, 127);
            var v = value.len - 127;
            while (v >= 128) : (v >>= 7) try block.append(gpa, @as(u8, @truncate(v)) | 0x80);
            try block.append(gpa, @intCast(v));
        }
        try block.appendSlice(gpa, value);
    }

    fn get(p: *Peer, id: u31, path: []const u8) !void {
        var buf: [64]u8 = undefined;
        try p.headers(id, Flags.end_stream, &.{ ":method GET", ":scheme http", ":authority h", try std.fmt.bufPrint(&buf, ":path {s}", .{path}) });
    }

    fn post(p: *Peer, id: u31, extra: []const []const u8) !void {
        var f: [16][]const u8 = undefined;
        f[0..4].* = .{ ":method POST", ":scheme http", ":authority h", ":path /" };
        @memcpy(f[4..][0..extra.len], extra);
        try p.headers(id, 0, f[0 .. 4 + extra.len]);
    }

    fn feed(p: *Peer) !void {
        defer p.in.clearRetainingCapacity();
        var pos: usize = 0;
        while (true) {
            const step = p.s.next(p.in.items[pos..], p.now, "now") catch {
                p.failed = true;
                return;
            };
            if (step.ready) |st| {
                p.ready[p.ready_n] = st;
                p.ready_n += 1;
            }
            if (step.used == 0) return testing.expectEqual(p.in.items.len, pos);
            pos += step.used;
        }
    }

    fn done(p: *Peer, st: *Stream) void {
        const i = std.mem.indexOfScalar(*Stream, p.ready[0..p.ready_n], st).?;
        p.ready[i] = p.ready[p.ready_n - 1];
        p.ready_n -= 1;
        p.s.remove(st);
        Session.destroyDetached(gpa, st);
    }

    fn line(p: *Peer, comptime fmt: []const u8, args: anytype) !void {
        var b: [256]u8 = undefined;
        try p.out.appendSlice(gpa, try std.fmt.bufPrint(&b, fmt ++ "\n", args));
    }

    pub fn field(p: *Peer, name: []const u8, value: []const u8) void {
        if (std.mem.eql(u8, name, ":status")) p.line("  {s}", .{value}) catch {};
    }

    fn take(p: *Peer) !bool {
        const piece = p.s.take(p.now) orelse return false;
        defer p.s.wrote(piece);
        switch (piece) {
            .pull => return error.TestUnexpectedResult,
            .stream => |x| try p.line("{d}{s} {d}{s}", .{ x.stream.id, if (x.head.len != 0) " head" else "", x.data.len, if (x.end) " end" else "" }),
            .control => |bytes| {
                var i: usize = 0;
                while (i < bytes.len) {
                    const h = FrameHeader.parse(bytes[i..][0..9]);
                    const body = bytes[i + 9 ..][0..h.len];
                    i += 9 + @as(usize, h.len);
                    switch (h.type) {
                        .settings => try p.line("SETTINGS{s}", .{if (h.flags & Flags.ack != 0) " ack" else ""}),
                        .ping => try p.line("PING {s}", .{body}),
                        .window_update => try p.line("WINDOW_UPDATE {d}", .{h.stream}),
                        .rst_stream => try p.line("RST_STREAM {d} {t}", .{ h.stream, @as(ErrorCode, @fromBackingInt(std.mem.readInt(u32, body[0..4], .big))) }),
                        .goaway => try p.line("GOAWAY {d} {t}", .{ std.mem.readInt(u32, body[0..4], .big), @as(ErrorCode, @fromBackingInt(std.mem.readInt(u32, body[4..8], .big))) }),
                        .headers => {
                            try p.line("HEADERS {d}{s}", .{ h.stream, if (h.flags & Flags.end_stream != 0) " end" else "" });
                            var scratch: [hpack.Decoder.scratchLen(256)]u8 = undefined;
                            try p.decoder.decode(body, &scratch, p);
                        },
                        .data => try p.line("DATA {d} {d}{s}", .{ h.stream, h.len, if (h.flags & Flags.end_stream != 0) " end" else "" }),
                        else => return error.TestUnexpectedResult,
                    }
                }
            },
        }
        return true;
    }

    fn expectOne(p: *Peer, want: []const u8) !void {
        _ = try p.take();
        defer p.out.clearRetainingCapacity();
        try testing.expectEqualStrings(want, p.out.items);
    }

    /// Everything the session wants to write now.
    fn expect(p: *Peer, want: []const u8) !void {
        while (try p.take()) {}
        defer p.out.clearRetainingCapacity();
        try testing.expectEqualStrings(want, p.out.items);
    }
};

test "session: a request is handed out with its fields" {
    var p = try Peer.init(.{});
    defer p.deinit();
    try p.headers(1, 0, &.{ ":method POST", ":scheme https", ":path /a/b?x=1&y", ":authority example.com:8", "cookie a=1", "x-a 1", "cookie b=2", "content-length 5" });
    try p.put(.data, 0, 1, "he");
    try p.put(.data, Flags.end_stream | Flags.padded, 1, "\x02llo\x00\x00");
    try p.feed();
    try testing.expectEqual(@as(usize, 1), p.ready_n);
    const r = p.ready[0].request;
    try testing.expectEqual(request.Method.POST, r.method);
    try testing.expectEqualStrings("/a/b?x=1&y", r.target);
    try testing.expectEqualStrings("/a/b", r.path);
    try testing.expectEqualStrings("x=1&y", r.query);
    try testing.expectEqualStrings("hello", r.body);
    try testing.expectEqual([2]u8{ 2, 0 }, [2]u8{ r.version_major, r.version_minor });
    try testing.expectEqual(@as(usize, 4), r.headers.len);
    try testing.expectEqualStrings("example.com:8", r.header("Host").?);
    try testing.expectEqualStrings("a=1; b=2", r.header("cookie").?);
    try p.expect("");
}

test "session: requests that are refused, and how" {
    const reset = "RST_STREAM 1 protocol_error\n";
    const m = ":method GET";
    const s = ":scheme http";
    const a = ":authority h";
    const path = ":path /";
    const Row = struct { f: []const []const u8, want: []const u8 };
    const rows = [_]Row{
        .{ .f = &.{ m, s, path, a }, .want = "" },
        .{ .f = &.{ m, s, path, "host h" }, .want = "" },
        .{ .f = &.{ m, s, path, a, "host H" }, .want = "" },
        .{ .f = &.{ m, s, path, a, "te trailers" }, .want = "" },
        .{ .f = &.{ ":method OPTIONS", s, ":path *", a }, .want = "" },
        .{ .f = &.{ ":method CONNECT", ":authority h:1" }, .want = "" },
        .{ .f = &.{ s, path, a }, .want = reset },
        .{ .f = &.{ m, path, a }, .want = reset },
        .{ .f = &.{ m, s, a }, .want = reset },
        .{ .f = &.{ m, m, s, path, a }, .want = reset },
        .{ .f = &.{ m, s, path, a, ":x y" }, .want = reset },
        .{ .f = &.{ m, s, path, "x y", a }, .want = reset },
        .{ .f = &.{ m, s, ":path ", a }, .want = reset },
        .{ .f = &.{ m, s, ":path x", a }, .want = reset },
        .{ .f = &.{ m, s, ":path *", a }, .want = reset },
        .{ .f = &.{ m, s, ":path /a b", a }, .want = reset },
        .{ .f = &.{ m, s, ":path http://h/", a }, .want = reset },
        .{ .f = &.{ ":method G T", s, path, a }, .want = reset },
        .{ .f = &.{ ":method CONNECT", ":authority h" }, .want = reset },
        .{ .f = &.{ ":method CONNECT", s, path, ":authority h:1" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "X y" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "x(y z" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "x a\r\nb: c" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "x  a" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "x a\t" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "connection close" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "transfer-encoding chunked" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "upgrade h2c" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "keep-alive 1" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "proxy-connection x" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "te gzip" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "host other" }, .want = reset },
        .{ .f = &.{ m, s, path, "host h", "host h" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "content-length 1" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "content-length +0" }, .want = reset },
        .{ .f = &.{ m, s, path, a, "content-length 0", "content-length 0" }, .want = reset },
        .{ .f = &.{ m, s, path }, .want = "HEADERS 1 end\n  400\n" },
        .{ .f = &.{ m, s, path, ":authority " }, .want = "HEADERS 1 end\n  400\n" },
        .{ .f = &.{ m, s, path, ":authority u@h" }, .want = "HEADERS 1 end\n  400\n" },
        .{ .f = &.{ ":method PURGE", s, path, a }, .want = "HEADERS 1 end\n  501\n" },
        .{ .f = &.{ m, s, path, a, "expect x" }, .want = "HEADERS 1 end\n  417\n" },
    };
    for (rows, 0..) |row, i| {
        errdefer std.debug.print("row {d}: {s}\n", .{ i, row.f[row.f.len - 1] });
        var p = try Peer.init(.{});
        defer p.deinit();
        try p.headers(1, Flags.end_stream, row.f);
        try p.feed();
        try testing.expectEqual(@intFromBool(row.want.len == 0), p.ready_n);
        try p.expect(row.want);
        // Never the end of the connection.
        try p.get(3, "/");
        try p.feed();
        try testing.expectEqual(@as(u31, 3), p.ready[p.ready_n - 1].id);
    }
}

test "session: bodies" {
    const Row = struct { extra: []const []const u8 = &.{}, data: []const []const u8, trailers: ?[]const u8 = null, want: []const u8, ok: bool = false };
    const stop = "RST_STREAM 1 no_error\n";
    const rows = [_]Row{
        .{ .data = &.{ "12345", "678" }, .want = "", .ok = true },
        .{ .data = &.{ "12345", "6789" }, .want = "HEADERS 1 end\n  413\n" },
        .{ .extra = &.{"content-length 9"}, .data = &.{}, .want = "HEADERS 1 end\n  413\n" ++ stop },
        .{ .extra = &.{"content-length 4"}, .data = &.{"123"}, .want = "RST_STREAM 1 protocol_error\n" },
        .{ .extra = &.{"content-length 2"}, .data = &.{"123"}, .want = "RST_STREAM 1 protocol_error\n" },
        .{ .extra = &.{"expect 100-continue"}, .data = &.{"1"}, .want = "HEADERS 1\n  100\n", .ok = true },
        .{ .data = &.{"1"}, .trailers = "x y", .want = "", .ok = true },
        .{ .data = &.{"1"}, .trailers = ":path /", .want = "RST_STREAM 1 protocol_error\n" },
        .{ .extra = &.{"content-length 2"}, .data = &.{"1"}, .trailers = "x y", .want = "RST_STREAM 1 protocol_error\n" },
    };
    for (rows, 0..) |row, i| {
        errdefer std.debug.print("row {d}\n", .{i});
        var p = try Peer.init(.{ .max_body = 8 });
        defer p.deinit();
        try p.post(1, row.extra);
        for (row.data, 1..) |d, n| try p.put(.data, if (n == row.data.len and row.trailers == null) Flags.end_stream else 0, 1, d);
        if (row.trailers) |t| try p.headers(1, Flags.end_stream, &.{t});
        try p.feed();
        try testing.expectEqual(@intFromBool(row.ok), p.ready_n);
        try p.expect(row.want);
        try testing.expect(!p.failed);
        if (!row.ok) try testing.expectEqual(@as(usize, 0), p.s.held + p.s.active);
    }
}

test "session: frames that end the connection" {
    const Row = struct { t: frame.Type, f: u8 = 0, id: u31 = 0, p: []const u8 = "", code: []const u8 };
    const rows = [_]Row{
        .{ .t = .data, .id = 0, .code = "protocol_error" },
        .{ .t = .data, .id = 3, .code = "protocol_error" },
        .{ .t = .data, .id = 1, .f = Flags.padded, .p = "\x02a", .code = "protocol_error" },
        .{ .t = .headers, .id = 0, .f = Flags.end_headers, .code = "protocol_error" },
        .{ .t = .headers, .id = 2, .f = Flags.end_headers, .code = "protocol_error" },
        .{ .t = .headers, .id = 3, .f = Flags.end_headers, .p = "\x80", .code = "compression_error" },
        .{ .t = .headers, .id = 3, .f = Flags.end_headers | Flags.priority, .p = "\x00", .code = "frame_size_error" },
        .{ .t = .continuation, .id = 1, .code = "protocol_error" },
        .{ .t = .push_promise, .id = 1, .code = "protocol_error" },
        .{ .t = .settings, .id = 1, .code = "protocol_error" },
        .{ .t = .settings, .p = "12345", .code = "frame_size_error" },
        .{ .t = .settings, .f = Flags.ack, .p = "123456", .code = "frame_size_error" },
        .{ .t = .settings, .p = "\x00\x02\x00\x00\x00\x02", .code = "protocol_error" },
        .{ .t = .settings, .p = "\x00\x04\x80\x00\x00\x00", .code = "flow_control_error" },
        .{ .t = .settings, .p = "\x00\x05\x00\x00\x3f\xff", .code = "protocol_error" },
        .{ .t = .ping, .p = "1234567", .code = "frame_size_error" },
        .{ .t = .ping, .id = 1, .p = "12345678", .code = "protocol_error" },
        .{ .t = .window_update, .p = "\x00\x00\x00\x00", .code = "protocol_error" },
        .{ .t = .window_update, .p = "\x7f\xff\xff\xff", .code = "flow_control_error" },
        .{ .t = .window_update, .id = 3, .p = "\x00\x00\x00\x01", .code = "protocol_error" },
        .{ .t = .window_update, .p = "\x00", .code = "frame_size_error" },
        .{ .t = .rst_stream, .id = 3, .p = "\x00\x00\x00\x00", .code = "protocol_error" },
        .{ .t = .rst_stream, .id = 1, .p = "\x00", .code = "frame_size_error" },
        .{ .t = .goaway, .p = "1234567", .code = "frame_size_error" },
        .{ .t = .priority, .id = 0, .p = "12345", .code = "protocol_error" },
    };
    for (rows, 0..) |row, i| {
        errdefer std.debug.print("row {d}\n", .{i});
        var p = try Peer.init(.{});
        defer p.deinit();
        try p.post(1, &.{});
        try p.feed();
        try p.put(row.t, row.f, row.id, row.p);
        try p.feed();
        try testing.expect(p.failed);
        var want: [64]u8 = undefined;
        try p.expect(try std.fmt.bufPrint(&want, "GOAWAY {d} {s}\n", .{ p.s.last_id, row.code }));
    }
}

test "session: the first frame must be SETTINGS; frames over 16 KiB are refused" {
    for ([_]FrameHeader{ .{ .len = 8, .type = .ping }, .{ .len = 0, .type = .settings, .flags = Flags.ack } }) |h| {
        var s = try Session.init(testing.allocator, .{});
        defer s.deinit();
        try testing.expectError(error.ConnectionError, s.next(&h.bytes(), 0, ""));
    }
    var s = try Session.init(testing.allocator, .{});
    defer s.deinit();
    try testing.expectError(error.ConnectionError, s.next(&(FrameHeader{ .len = frame.max_payload + 1, .type = .settings }).bytes(), 0, ""));
}

test "session: frames on closed streams" {
    var p = try Peer.init(.{});
    defer p.deinit();
    // Reset by us: what was on its way is ignored, also its trailers.
    try p.post(1, &.{"content-length 1"});
    try p.put(.data, 0, 1, "12");
    try p.put(.data, 0, 1, "3");
    try p.headers(1, Flags.end_stream, &.{"x y"});
    try p.feed();
    try p.expect("RST_STREAM 1 protocol_error\n");
    // Ended by the client.
    try p.get(3, "/");
    try p.put(.data, 0, 3, "x");
    try p.feed();
    try p.expect("RST_STREAM 3 stream_closed\n");
    try testing.expect(p.ready[0].aborted);
    // Answered and gone.
    try p.get(5, "/");
    try p.feed();
    try testing.expect(p.s.send(p.ready[1], .{ .head = "x", .end = true }, 0));
    try p.expect("5 head 0 end\n");
    p.done(p.ready[1]);
    try p.put(.window_update, 0, 5, "\x00\x00\x00\x01");
    try p.put(.rst_stream, 0, 5, "\x00\x00\x00\x08");
    try p.feed();
    try p.expect("");
    // HEADERS on it cannot be what the client meant.
    try p.get(5, "/");
    try p.feed();
    try p.expect("GOAWAY 5 stream_closed\n");
}

test "session: header blocks in several frames" {
    var p = try Peer.init(.{});
    defer p.deinit();
    var block: std.ArrayList(u8) = .empty;
    defer block.deinit(testing.allocator);
    for ([_][]const u8{ ":method GET", ":scheme http", ":authority h", ":path /parts" }) |f| try Peer.putField(&block, f);
    try p.put(.headers, Flags.end_stream | Flags.priority, 1, block.items[0..0] ++ "\x00\x00\x00\x00\x10");
    for (block.items, 1..) |c, n| if (n <= 40) try p.put(.continuation, 0, 1, &.{c});
    try p.put(.continuation, Flags.end_headers, 1, block.items[40..]);
    try p.feed();
    try testing.expectEqualStrings("/parts", p.ready[0].request.path);
    // Nothing in between.
    try p.put(.headers, 0, 3, "");
    try p.put(.ping, 0, 0, "12345678");
    try p.feed();
    try p.expect("GOAWAY 1 protocol_error\n");
}

test "session: endless header blocks" {
    for ([_]usize{ 0, 8000 }) |len| {
        var p = try Peer.init(.{});
        defer p.deinit();
        const part: [8000]u8 = @splat(0);
        try p.put(.headers, 0, 1, "");
        for (0..max_block_frames) |_| try p.put(.continuation, 0, 1, part[0..len]);
        try p.feed();
        try p.expect("GOAWAY 0 enhance_your_calm\n");
    }
}

test "session: a header list that is too large is a 431, and the next block still decodes" {
    var p = try Peer.init(.{ .max_header_list = 500 });
    defer p.deinit();
    const long: [400]u8 = @splat('x');
    // "x-add: 1" goes into the table after the limit was passed.
    var block: std.ArrayList(u8) = .empty;
    defer block.deinit(testing.allocator);
    for ([_][]const u8{ ":method GET", ":scheme http", ":authority h", ":path /", "x-long " ++ long }) |f| try Peer.putField(&block, f);
    try block.appendSlice(testing.allocator, "\x40\x05x-add\x011");
    try p.put(.headers, Flags.end_stream | Flags.end_headers, 1, block.items);
    block.clearRetainingCapacity();
    for ([_][]const u8{ ":method GET", ":scheme http", ":authority h", ":path /" }) |f| try Peer.putField(&block, f);
    try block.append(testing.allocator, 0x80 | 62);
    try p.put(.headers, Flags.end_stream | Flags.end_headers, 3, block.items);
    try p.feed();
    try p.expect("HEADERS 1 end\n  431\n");
    try testing.expectEqualStrings("1", p.ready[0].request.header("x-add").?);

    var many = try Peer.init(.{});
    defer many.deinit();
    var f: [request.max_headers + 4][]const u8 = @splat("a b");
    f[0..4].* = .{ ":method GET", ":scheme http", ":authority h", ":path /" };
    try many.headers(1, Flags.end_stream, &f); // plus the host
    try many.headers(3, Flags.end_stream, f[0 .. f.len - 1]);
    try many.feed();
    try many.expect("HEADERS 1 end\n  431\n");
    try testing.expectEqual(@as(usize, 1), many.ready_n);
}

test "session: too many fields, wherever the cookie is" {
    var f: [request.max_headers + 10][]const u8 = @splat("a b");
    f[0..4].* = .{ ":method GET", ":scheme http", ":authority h", ":path /" };
    for (4..f.len) |at| {
        var p = try Peer.init(.{});
        defer p.deinit();
        f[at] = "cookie c";
        defer f[at] = "a b";
        try p.headers(1, Flags.end_stream, &f);
        try p.feed();
        try p.expect("HEADERS 1 end\n  431\n");
    }
}

test "session: canceled requests count until their handler is done" {
    var p = try Peer.init(.{ .max_streams = 2 });
    defer p.deinit();
    try p.get(1, "/");
    try p.get(3, "/");
    try p.put(.rst_stream, 0, 1, "\x00\x00\x00\x08");
    try p.get(5, "/");
    try p.feed();
    try testing.expectEqual(@as(usize, 2), p.ready_n);
    try p.expect("RST_STREAM 5 refused_stream\n");
    try testing.expect(!p.s.send(p.ready[0], .{ .head = "x" }, 0));
    p.done(p.ready[0]);
    try p.get(7, "/");
    try p.feed();
    try testing.expectEqual(@as(usize, 2), p.ready_n);
    // An answered one makes room at once, though its handler still runs.
    try testing.expect(p.s.send(p.ready[0], .{ .head = "x", .end = true }, 0));
    try p.expect("3 head 0 end\n");
    try p.get(9, "/");
    try p.feed();
    try testing.expectEqual(@as(usize, 3), p.ready_n);
}

test "session: header blocks for closed streams are cheap and not for free" {
    var p = try Peer.init(.{});
    defer p.deinit();
    try p.post(1, &.{"content-length 1"});
    try p.put(.data, 0, 1, "12"); // closed by us
    try p.feed();
    for (0..nuisance_burst + 1) |_| try p.headers(1, Flags.end_stream, &.{"x y"});
    try p.feed();
    try testing.expect(p.failed);
    // Nothing is looked at beyond the limit.
    var t = Trailers{ .max = 100 };
    for (0..4) |_| t.field("a", "b");
    try testing.expect(t.bad);
}

test "session: a large response gets its turn among small ones" {
    var p = try Peer.init(.{});
    defer p.deinit();
    const data: [50_000]u8 = @splat('d');
    try p.get(1, "/");
    try p.feed();
    try testing.expect(p.s.send(p.ready[0], .{ .head = "x", .data = &data, .end = true }, 0));
    var id: u31 = 3;
    while (!p.ready[0].ended) : (id += 2) {
        // Another one is always waiting.
        try testing.expect(id < 20);
        try p.get(id, "/");
        try p.feed();
        const small = p.ready[p.ready_n - 1];
        try testing.expect(!p.s.sendCopy(small, .{ .head = "x", .end = true }));
        try testing.expect(p.s.send(small, .{ .head = "x", .data = "small", .end = true }, 0));
        _ = try p.take();
        while (!small.ended) _ = try p.take();
        p.done(small);
    }
}

test "session: an answer that does not fit ends the connection, whole or not at all" {
    var p = try Peer.init(.{ .timeout_ns = 10 });
    defer p.deinit();
    try p.post(1, &.{});
    try p.feed();
    const fill: [max_control - 20]u8 = @splat(0);
    try p.s.queue(&fill);
    _ = p.s.tick(10, "now");
    try testing.expect(p.s.broken);
    try testing.expectEqual(fill.len, p.s.control.items.len);
}

test "session: settings do not touch streams that are over" {
    var p = try Peer.init(.{});
    defer p.deinit();
    try p.get(1, "/");
    try p.put(.window_update, 0, 1, "\x7f\xff\xff\xff");
    try p.put(.settings, 0, 0, "\x00\x04\x00\x00\xff\xff");
    try p.feed();
    try testing.expect(!p.failed and p.ready[0].aborted);
}

test "session: a burst of resets or pings ends the connection, a steady trickle does not" {
    for ([_]i96{ 0, nuisance_ns }) |gap| {
        var p = try Peer.init(.{});
        defer p.deinit();
        for (0..3 * nuisance_burst) |_| {
            p.now += gap;
            try p.put(.ping, 0, 0, "12345678");
            try p.feed();
            while (try p.take()) {}
            p.out.clearRetainingCapacity();
            if (p.failed) break;
        }
        try testing.expectEqual(gap == 0, p.failed);
    }
    var p = try Peer.init(.{});
    defer p.deinit();
    var id: u31 = 1;
    while (!p.failed) : (id += 2) {
        try p.get(id, "/");
        try p.put(.rst_stream, 0, id, "\x00\x00\x00\x08");
        try p.feed();
        while (p.ready_n != 0) p.done(p.ready[0]);
    }
    try testing.expect(id < 2 * nuisance_burst + 10);
}

test "session: answers that are not read do not pile up" {
    var p = try Peer.init(.{});
    defer p.deinit();
    var n: usize = 0;
    while (!p.failed) : (n += 1) {
        p.now += std.time.ns_per_s;
        try p.put(.ping, 0, 0, "12345678");
        try p.feed();
    }
    try testing.expectEqual(max_control / 17 + 1, n);
}

test "session: flow control and turns" {
    var p = try Peer.init(.{});
    defer p.deinit();
    const data: [40_000]u8 = @splat('d');
    try p.get(1, "/");
    try p.get(3, "/");
    try p.feed();
    const a = p.ready[0];
    const b = p.ready[1];
    try testing.expect(p.s.send(a, .{ .head = "x", .data = &data, .end = true }, 0));
    try testing.expect(p.s.send(b, .{ .head = "x", .data = &data, .end = true }, 0));
    // In turns, until the connection's 65535 bytes are used up.
    try p.expect("1 head 16384\n3 head 16384\n1 16384\n3 16383\n");
    // More for the connection; stream 3 may send no more than its own window.
    try p.put(.settings, 0, 0, "\x00\x04\x00\x00\x80\x00"); // initial window 32768
    try p.put(.window_update, 0, 0, "\x00\x01\x00\x00");
    try p.feed();
    try p.expect("SETTINGS ack\n3 1\n");
    try testing.expectEqual(@as(i64, 0), b.window);
    try p.put(.window_update, 0, 1, "\x00\x00\xff\xff");
    try p.put(.settings, 0, 0, "\x00\x04\x00\x00\x00\x00"); // now 0: both go negative
    try p.feed();
    try testing.expectEqual(@as(i64, -32768), b.window);
    try p.expect("SETTINGS ack\n1 7232 end\n");
    try p.put(.window_update, 0, 3, "\x7f\xff\xff\xff");
    try p.put(.window_update, 0, 3, "\x00\x00\x80\x00");
    try p.feed();
    try p.expect("3 7232 end\n");
    try p.put(.window_update, 0, 3, "\x7f\xff\xff\xff");
    try p.feed();
    try p.expect("RST_STREAM 3 flow_control_error\n");
    try testing.expect(!p.failed);
}

test "session: small output is copied when it may go at once" {
    var p = try Peer.init(.{});
    defer p.deinit();
    for ([_]u31{ 1, 3, 5, 7 }) |id| try p.get(id, "/");
    try p.feed();
    const r = p.ready;
    const status_200 = "\x88";
    try testing.expect(p.s.sendCopy(r[0], .{ .head = status_200, .data = "abc", .end = true }));
    try testing.expect(p.s.sendCopy(r[1], .{ .head = status_200, .end = true }));
    try testing.expect(p.s.sendCopy(r[2], .{ .head = status_200 }));
    try testing.expect(p.s.sendCopy(r[2], .{ .end = true }));
    try testing.expectEqual(@as(usize, 1), p.s.active);
    try testing.expectEqual(@as(i64, 65535 - 3), p.s.peer_window);
    try p.expect("HEADERS 1\n  200\nDATA 1 3 end\nHEADERS 3 end\n  200\nHEADERS 5\n  200\nDATA 5 0 end\n");
    // Too large; more than the window; while others wait.
    const large: [max_copy + 1]u8 = @splat('x');
    try testing.expect(!p.s.sendCopy(r[3], .{ .data = &large }));
    r[3].window = 2;
    try testing.expect(!p.s.sendCopy(r[3], .{ .data = "abc" }));
    r[3].window = 65535;
    var n: usize = 0;
    while (p.s.sendCopy(r[3], .{ .data = large[0..1000] })) n += 1;
    try testing.expectEqual((max_copied - 1000) / 1009 + 1, n);
    while (try p.take()) {}
    p.out.clearRetainingCapacity();
    try p.get(9, "/");
    try p.feed();
    try testing.expect(p.s.send(p.ready[4], .{ .head = "x", .data = &large }, 0));
    try testing.expect(!p.s.sendCopy(r[3], .{ .data = "abc" }));
    // Canceled.
    try p.put(.rst_stream, 0, 7, "\x00\x00\x00\x08");
    try p.feed();
    try testing.expect(!p.s.sendCopy(r[3], .{ .data = "abc" }));
}

test "session: our window is topped up while bodies come in" {
    var p = try Peer.init(.{ .max_body = 4 << 20 });
    defer p.deinit();
    const data: [frame.max_payload]u8 = @splat('d');
    try p.post(1, &.{});
    for (0..128) |_| try p.put(.data, 0, 1, &data);
    try p.put(.data, Flags.end_stream, 1, "");
    try p.feed();
    try testing.expectEqual(@as(usize, 2 << 20), p.ready[0].request.body.len);
    try p.expect("WINDOW_UPDATE 0\nWINDOW_UPDATE 0\nWINDOW_UPDATE 0\nWINDOW_UPDATE 0\n");
}

test "session: the first header block announces an empty table, whoever sends it" {
    for ([_]bool{ true, false }) |by_session| {
        var p = try Peer.init(.{});
        defer p.deinit();
        try p.get(1, "/");
        if (by_session) try p.headers(3, Flags.end_stream, &.{ ":method GET", ":scheme http", ":path /" });
        try p.feed();
        try testing.expect(p.s.send(p.ready[0], .{ .head = "x", .end = true }, 0));
        const first = p.s.take(0).?;
        if (by_session) {
            try testing.expectEqual(hpack.empty_table_update[0], first.control[frame.header_len]);
            p.s.wrote(first);
        }
        const piece = if (by_session) p.s.take(0).? else first;
        try testing.expectEqual(!by_session, piece.stream.first_block);
        p.s.wrote(piece);
    }
}

test "session: the bodies of one connection have a common limit" {
    var p = try Peer.init(.{ .max_body = 3 << 20 });
    defer p.deinit();
    const n = "content-length 3145728";
    for ([_]u31{ 1, 3, 5, 7, 9 }) |id| try p.post(id, &.{n});
    try p.feed();
    try p.expect("RST_STREAM 9 refused_stream\n");
    try p.put(.rst_stream, 0, 1, "\x00\x00\x00\x08");
    try p.post(11, &.{n});
    try p.feed();
    try p.expect("");
}

test "session: timeouts" {
    const s = std.time.ns_per_s;
    var p = try Peer.init(.{ .timeout_ns = 10 * s });
    defer p.deinit();
    try p.post(1, &.{});
    try p.get(3, "/");
    try p.feed();
    try testing.expectEqual(@as(?i96, 10 * s), p.s.tick(0, "now"));
    // Bytes of the body do not extend the limit.
    p.now = 9 * s;
    try p.put(.data, 0, 1, "x");
    try p.feed();
    // Stream 3 may not send its body.
    try p.put(.settings, 0, 0, "\x00\x04\x00\x00\x00\x00");
    try p.feed();
    try testing.expect(p.s.send(p.ready[0], .{ .head = "x", .data = "data" }, p.now));
    try p.expect("SETTINGS ack\n3 head 0\n");
    p.now = 10 * s;
    try testing.expectEqual(@as(?i96, 19 * s), p.s.tick(p.now, "now"));
    try p.expect("HEADERS 1 end\n  408\nRST_STREAM 1 no_error\n");
    p.now = 19 * s;
    try testing.expectEqual(@as(?i96, null), p.s.tick(p.now, "now"));
    try p.expect("RST_STREAM 3 cancel\n");
    try testing.expect(p.ready[0].aborted and p.s.aborted_some);
}

test "session: a slow client that keeps reading is not cut off" {
    const s = std.time.ns_per_s;
    const data: [frame.max_payload]u8 = @splat('d');
    for ([_]bool{ true, false }) |open| {
        var p = try Peer.init(.{ .timeout_ns = 10 * s });
        defer p.deinit();
        if (open) try p.put(.window_update, 0, 0, "\x00\x10\x00\x00");
        for (0..8) |i| try p.get(@intCast(2 * i + 1), "/");
        try p.feed();
        for (p.ready) |st| try testing.expect(p.s.send(st, .{ .head = "x", .data = &data, .end = true }, 0));
        // One piece in four seconds: the last one waits for 28.
        while (try p.take()) {
            p.now += 4 * s;
            _ = p.s.tick(p.now, "now");
            if (!open) try p.put(.window_update, 0, 0, "\x00\x00\x40\x00");
            try p.feed();
        }
        for (p.ready) |st| try testing.expect(st.ended and !st.aborted);
    }
}

test "session: going away" {
    var p = try Peer.init(.{});
    defer p.deinit();
    try p.post(1, &.{});
    try p.feed();
    p.s.goAway();
    p.s.goAway();
    try p.get(3, "/");
    try p.put(.data, Flags.end_stream, 1, "x");
    try p.feed();
    try p.expect("GOAWAY 1 no_error\n");
    try testing.expectEqual(@as(usize, 1), p.ready_n);
    try testing.expectEqual(@as(u31, 1), p.ready[0].id);
    // A request that crossed ours on the way does no harm, whatever it has.
    try p.post(5, &.{});
    try p.put(.data, 0, 5, "x");
    try p.headers(5, Flags.end_stream, &.{"x y"});
    try p.feed();
    try p.expect("");
    try testing.expect(!p.failed);
    // A later error names no higher stream.
    try p.put(.push_promise, 0, 1, "");
    try p.feed();
    try p.expect("GOAWAY 1 protocol_error\n");
}

test "session: a response without an end is reset, so it does not look complete" {
    var p = try Peer.init(.{});
    defer p.deinit();
    try p.get(1, "/");
    try p.feed();
    try testing.expect(p.s.send(p.ready[0], .{ .head = "x", .data = "abc" }, 0));
    try p.expect("1 head 3\n");
    p.done(p.ready[0]);
    try p.expect("RST_STREAM 1 internal_error\n");
}

test "session: a producer is asked when it is its stream's turn and the client takes more" {
    var p = try Peer.init(.{ .timeout_ns = 100 });
    defer p.deinit();
    const data: [40_000]u8 = @splat('d');
    try p.put(.settings, 0, 0, "\x00\x04\x00\x00\x4e\x20"); // initial window 20000
    try p.get(1, "/");
    try p.get(3, "/");
    try p.feed();
    const a = p.ready[0];
    const b = p.ready[1];
    a.pull = .ready;
    try testing.expect(p.s.send(a, .{ .head = "x" }, 0));
    try testing.expect(p.s.send(b, .{ .head = "x", .data = &data, .end = true }, 0));
    // The head first, and both in turns.
    while (p.s.control.items.len != 0) _ = try p.take();
    p.out.clearRetainingCapacity();
    for ([_][]const u8{ "1 head 0\n", "3 head 16384\n" }) |want| {
        _ = try p.take();
        try testing.expectEqualStrings(want, p.out.items);
        p.out.clearRetainingCapacity();
    }
    try testing.expectEqual(@as(usize, 16384), p.s.take(0).?.pull.max);
    p.s.pulled(a, 15_000, false, 0);
    try p.expectOne("3 3616\n");
    try testing.expectEqual(@as(usize, 5000), p.s.take(0).?.pull.max);
    // Nothing yet: others are not held up, and that is no timeout.
    a.pull = .parked;
    try testing.expect(!p.s.pending());
    _ = p.s.tick(1000, "now");
    try testing.expect(!a.aborted and b.aborted);
    // Nor is it asked without window, which is one.
    a.pull = .ready;
    p.s.pulled(a, 5000, false, 1000);
    while (p.s.control.items.len != 0) _ = try p.take();
    try testing.expect(p.s.take(1000) == null);
    try testing.expectEqual(@as(?i96, 1100), p.s.tick(1050, "now"));
    // The end needs no more window than there is.
    try p.put(.window_update, 0, 1, "\x00\x00\x00\x01");
    try p.feed();
    try testing.expectEqual(@as(usize, 1), p.s.take(1050).?.pull.max);
    const active = p.s.active;
    p.s.pulled(a, 0, true, 1050);
    try testing.expect(a.ended and a.pull == .none and p.s.active == active - 1 and !p.s.pending());
}

test "fuzz: session" {
    try testing.fuzz({}, fuzzSession, .{});
}

fn fuzzSession(_: void, smith: *testing.Smith) anyerror!void {
    const gpa = testing.allocator;
    var s = try Session.init(gpa, .{ .max_streams = 4, .max_body = 100, .max_header_list = 400, .timeout_ns = 1000 });
    defer {
        while (s.streams.items.len != 0) {
            const st = s.streams.items[0];
            s.remove(st);
            Session.destroyDetached(gpa, st);
        }
        s.deinit();
    }
    _ = try s.next(&(FrameHeader{ .len = 0, .type = .settings }).bytes(), 0, "");
    var now: i96 = 0;
    var ids: u31 = 0;
    for (0..64) |_| {
        var buf: [frame.header_len + 128]u8 = undefined;
        const n = smith.slice(buf[frame.header_len..]);
        const kind = smith.valueRangeAtMost(u8, 0, 10);
        // Mostly plausible stream numbers.
        ids = @min(ids + smith.valueRangeAtMost(u31, 0, 2), 100);
        const id = if (kind == 4 or kind == 6 or kind == 7) 0 else ids;
        buf[0..frame.header_len].* = (FrameHeader{ .len = @intCast(n), .type = @fromBackingInt(kind), .flags = smith.value(u8), .stream = id }).bytes();
        now += smith.valueRangeAtMost(u16, 0, 400);
        const step = s.next(buf[0 .. frame.header_len + n], now, "now") catch break;
        try testing.expectEqual(frame.header_len + @as(usize, n), step.used);
        if (step.ready) |st| {
            const out: Stream.Output = .{ .head = "x", .data = "0123456789", .end = true };
            if (smith.value(bool) or !s.sendCopy(st, out)) _ = s.send(st, out, now);
        }
        _ = s.tick(now, "now");
        if (smith.value(bool)) while (s.take(now)) |piece| s.wrote(piece);

        var held: usize = 0;
        var active: usize = 0;
        for (s.streams.items) |st| {
            held += st.held;
            active += @intFromBool(!st.ended);
            try testing.expect(st.body.items.len <= s.config.max_body);
        }
        try testing.expectEqual(held, s.held);
        try testing.expectEqual(active, s.active);
        try testing.expect(s.active <= s.config.max_streams);
        // Handlers finish at some point.
        if (smith.value(bool)) for (s.streams.items) |st| if (st.state == .handed_out) {
            s.remove(st);
            Session.destroyDetached(gpa, st);
            break;
        };
    }
}
