//! TLS for one evented connection: a `Transport` on top of the socket's `Transport`.
//! It does no I/O of its own, so the tests run it in memory.
//!
//! `write` reports bytes once the socket took all of the record they went into. So
//! `would_block` means "call again with the same bytes", as for a socket, and nobody
//! above has to know about ciphertext that still waits.
//!
//! `read` takes a whole record from the socket and may hand out less. No event
//! announces the rest: see `readable`.

const std = @import("std");
const tls = @import("tls");
const tls_mod = @import("../tls.zig");
const transport_mod = @import("transport.zig");

const Io = std.Io;
const Transport = transport_mod.Transport;
const IoResult = transport_mod.IoResult;

const header_len = 5;
const max_clear_len = 16384;
/// Holds any record, in either direction.
const buffer_len = @max(tls.input_buffer_len, tls.output_buffer_len);
/// Records that one `write` sends, so that others get their turn.
const max_records_per_write = 16;
/// Records without data (empty ones, key updates) that one `read` skips.
const max_empty_per_read = 16;

/// The buffers of one worker's connections. A connection has one only while bytes wait
/// in it, so idle connections have none.
pub const Buffers = struct {
    gpa: std.mem.Allocator,
    free: [max_free][]u8 = undefined,
    free_len: usize = 0,

    const max_free = 32;

    pub fn deinit(self: *Buffers) void {
        for (self.free[0..self.free_len]) |b| self.gpa.free(b);
        self.* = undefined;
    }

    fn get(self: *Buffers) ?[]u8 {
        if (self.free_len == 0) return self.gpa.alloc(u8, buffer_len) catch null;
        self.free_len -= 1;
        return self.free[self.free_len];
    }

    fn put(self: *Buffers, b: *[]u8) void {
        if (b.len == 0) return;
        if (self.free_len == max_free) {
            self.gpa.free(b.*);
        } else {
            self.free[self.free_len] = b.*;
            self.free_len += 1;
        }
        b.* = &.{};
    }
};

/// What every connection of a server has in common.
pub const Config = struct {
    pair: *tls_mod.CertKeyPair,
    rng: std.Random.IoSource,

    pub fn init(pair: *tls_mod.CertKeyPair, io: Io) Config {
        return .{ .pair = pair, .rng = .{ .io = io } };
    }
};

pub const TlsSession = struct {
    buffers: *Buffers,
    sock: Transport,
    /// Until the handshake is done.
    hs: ?*tls.nonblock.Server,
    conn: tls.nonblock.Connection = undefined,

    /// `in[plain..plain_end]`: decrypted, not read yet. `in[start..end]`, behind it:
    /// ciphertext. Borrowed while any is there.
    in: []u8 = &.{},
    plain: usize = 0,
    plain_end: usize = 0,
    start: usize = 0,
    end: usize = 0,

    /// `out[o_start..o_end]`: ciphertext the socket has not taken. Borrowed while any
    /// is there.
    out: []u8 = &.{},
    o_start: usize = 0,
    o_end: usize = 0,
    /// The plaintext bytes in `out` that `write` has not reported.
    out_clear: usize = 0,

    /// Nothing more is sent: close_notify or an alert went out, or sending failed.
    ended: bool = false,
    /// Nothing more is read: the client's close_notify, its EOF, or a bad record.
    read_ended: bool = false,

    pub fn init(buffers: *Buffers, sock: Transport, config: *const Config) error{OutOfMemory}!TlsSession {
        const hs = try buffers.gpa.create(tls.nonblock.Server);
        hs.* = .init(.{
            .auth = config.pair,
            .rng = config.rng.interface(),
            .now = Io.Clock.real.now(config.rng.io),
            .alpn_protocols = &.{"http/1.1"},
        });
        return .{ .buffers = buffers, .sock = sock, .hs = hs };
    }

    pub fn deinit(self: *TlsSession) void {
        if (self.hs) |hs| self.buffers.gpa.destroy(hs);
        self.buffers.put(&self.in);
        self.buffers.put(&self.out);
        self.* = undefined;
    }

    pub fn transport(self: *TlsSession) Transport {
        return .{ .context = self, .readFn = readFn, .writeFn = writeFn, .shutdownSendFn = shutdownSendFn };
    }

    /// Whether `read` would return without asking the socket.
    pub fn readable(self: *const TlsSession) bool {
        return self.plain < self.plain_end or self.record() != null;
    }

    /// Whether a record has begun to arrive and its end is missing.
    pub fn partial(self: *const TlsSession) bool {
        return self.end > self.start and self.record() == null;
    }

    // The handshake -----------------------------------------------------------------

    pub const Progress = enum { done, want_read, want_write, closed };

    /// Go on with the handshake. Data may be `readable` when it is done.
    pub fn handshake(self: *TlsSession) Progress {
        const hs = self.hs orelse return .done;
        while (true) {
            switch (self.flush()) {
                .ok => {},
                .would_block => return .want_write,
                .closed => return .closed,
            }
            if (self.end > self.start) {
                // Not TLS: waiting for the rest of such a record makes no sense.
                if (self.in[self.start] < 20 or self.in[self.start] > 23) return .closed;
                if (!self.borrowOut()) return .closed;
                const r = hs.run(self.in[self.start..self.end], self.out) catch |err| {
                    self.alert(hs, err);
                    return .closed;
                };
                self.start += r.recv_pos;
                self.o_end = r.send.len;
                if (hs.done()) {
                    self.conn = .init(hs.cipher().?);
                    self.buffers.gpa.destroy(hs);
                    self.hs = null;
                    self.giveBack();
                    return .done;
                }
                if (r.recv_pos != 0) continue;
            }
            switch (self.fill()) {
                .ok => {},
                .would_block => return .want_read,
                .closed => return .closed,
            }
        }
    }

    /// Tell a client why its hello was refused, most often because it has no TLS 1.3.
    /// Later failures are not reported: the client made a mistake or an attempt.
    fn alert(self: *TlsSession, hs: *const tls.nonblock.Server, err: anyerror) void {
        if (hs.state != .init) return;
        const code: u8 = switch (err) {
            // Every TLS 1.3 client knows one of our ciphers, so without any it is older.
            error.TlsProtocolVersion, error.TlsBadVersion, error.TlsNoSupportedCiphers => 70, // protocol_version
            error.TlsNoApplicationProtocol => 120,
            error.TlsDecodeError => 50,
            error.TlsUnexpectedMessage => 10,
            else => 40, // handshake_failure
        };
        _ = self.sock.write(&.{ 21, 3, 3, 0, 2, 2, code });
    }

    // Reading -----------------------------------------------------------------------

    fn readFn(ctx: *anyopaque, buf: []u8) IoResult {
        const self: *TlsSession = @ptrCast(@alignCast(ctx));
        if (buf.len == 0) return .{ .ok = 0 };
        switch (self.advance()) {
            .data => {},
            .nothing => return .would_block,
            .closed => return .closed,
        }
        const n = @min(buf.len, self.plain_end - self.plain);
        @memcpy(buf[0..n], self.in[self.plain..][0..n]);
        self.plain += n;
        self.giveBack();
        return .{ .ok = n };
    }

    /// What the next `read` will find. With `nothing`, more may be `readable`.
    pub fn advance(self: *TlsSession) enum { data, nothing, closed } {
        defer self.giveBack();
        if (self.read_ended) return .closed;
        var empty: usize = 0;
        while (self.plain == self.plain_end) {
            if (self.record()) |rec| {
                if (empty == max_empty_per_read) return .nothing;
                empty += 1;
                // In place. With a smaller buffer, the library would keep a pointer
                // into `in` for the next call.
                const r = self.conn.decrypt(rec, rec) catch {
                    self.endRead();
                    self.sendClose(); // the alert
                    return .closed;
                };
                self.plain = self.start;
                self.plain_end = self.start + r.cleartext.len;
                self.start += rec.len;
                if (r.closed) {
                    self.endRead();
                    return .closed;
                }
                continue;
            }
            switch (self.fill()) {
                .ok => {},
                .would_block => return .nothing,
                .closed => {
                    self.endRead();
                    return .closed;
                },
            }
        }
        return .data;
    }

    /// Drop what is left, so that nothing is `readable`.
    fn endRead(self: *TlsSession) void {
        self.read_ended = true;
        self.plain = 0;
        self.plain_end = 0;
        self.start = 0;
        self.end = 0;
    }

    /// The first record, if all of it is there, or enough to see that it is too long.
    fn record(self: *const TlsSession) ?[]u8 {
        const c = self.in[self.start..self.end];
        if (c.len < header_len) return null;
        const len = header_len + @as(usize, std.mem.readInt(u16, c[3..5], .big));
        if (len > tls.max_ciphertext_record_len) return c; // decrypting it fails
        return if (c.len >= len) c[0..len] else null;
    }

    /// Receive more ciphertext. Nothing decrypted is there.
    fn fill(self: *TlsSession) IoResult {
        if (self.in.len == 0) self.in = self.buffers.get() orelse return .closed;
        std.mem.copyForwards(u8, self.in, self.in[self.start..self.end]);
        self.end -= self.start;
        self.start = 0;
        self.plain = 0;
        self.plain_end = 0;
        if (self.end == self.in.len) return .closed; // no record is that long
        const r = self.sock.read(self.in[self.end..]);
        if (r == .ok) self.end += r.ok;
        return r;
    }

    // Writing -----------------------------------------------------------------------

    fn writeFn(ctx: *anyopaque, buf: []const u8) IoResult {
        const self: *TlsSession = @ptrCast(@alignCast(ctx));
        defer self.giveBack();
        var sent: usize = 0;
        var records: usize = 0;
        while (true) : (records += 1) {
            switch (self.flush()) {
                .ok => {},
                .would_block => return if (sent != 0) .{ .ok = sent } else .would_block,
                .closed => return .closed,
            }
            sent += self.out_clear;
            self.out_clear = 0;
            if (sent > buf.len) { // not the same bytes again
                self.ended = true;
                return .closed;
            }
            if (sent == buf.len or records == max_records_per_write) return .{ .ok = sent };
            if (self.ended or !self.borrowOut()) return .closed;
            const r = self.conn.encrypt(buf[sent..][0..@min(buf.len - sent, max_clear_len)], self.out) catch return .closed;
            self.o_end = r.ciphertext.len;
            self.out_clear = r.cleartext_pos;
        }
    }

    /// Best effort: say goodbye as far as the socket takes it at once.
    pub fn close(self: *TlsSession) void {
        if (self.hs == null) self.sendClose();
    }

    fn shutdownSendFn(ctx: *anyopaque) void {
        const self: *TlsSession = @ptrCast(@alignCast(ctx));
        self.close();
        self.sock.shutdownSend();
    }

    /// Send close_notify, or the alert that a failed `read` left.
    fn sendClose(self: *TlsSession) void {
        defer self.giveBack();
        if (self.ended or self.flush() != .ok) return;
        self.ended = true;
        if (!self.borrowOut()) return;
        const rec = self.conn.close(self.out) catch return;
        self.o_end = rec.len;
        _ = self.flush();
    }

    fn borrowOut(self: *TlsSession) bool {
        if (self.out.len == 0) self.out = self.buffers.get() orelse return false;
        return true;
    }

    fn flush(self: *TlsSession) IoResult {
        while (self.o_start < self.o_end) switch (self.sock.write(self.out[self.o_start..self.o_end])) {
            .ok => |n| self.o_start += n,
            .would_block => return .would_block,
            .closed => {
                self.ended = true;
                return .closed;
            },
        };
        self.o_start = 0;
        self.o_end = 0;
        return .{ .ok = 0 };
    }

    fn giveBack(self: *TlsSession) void {
        if (self.plain == self.plain_end and self.start == self.end) {
            self.buffers.put(&self.in);
            self.plain = 0;
            self.plain_end = 0;
            self.start = 0;
            self.end = 0;
        }
        if (self.o_start == self.o_end) self.buffers.put(&self.out);
    }
};

// -----------------------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------------------

const testing = std.testing;
const ec_cert = @embedFile("../testdata/tls/ec_cert.pem");
const ec_key = @embedFile("../testdata/tls/ec_key.pem");

/// Both ends in memory: our session, and the library's client.
const Pair = struct {
    key: tls_mod.CertKeyPair,
    config: Config,
    buffers: Buffers,
    session: TlsSession,
    client: tls.nonblock.Client,
    cc: tls.nonblock.Connection = undefined,
    /// To the server, and from it.
    up: std.ArrayList(u8) = .empty,
    down: std.ArrayList(u8) = .empty,
    /// What one socket call takes at most. 0: it blocks.
    read_max: usize = std.math.maxInt(usize),
    write_max: usize = std.math.maxInt(usize),
    /// Bytes that the socket takes before it blocks.
    write_room: usize = std.math.maxInt(usize),
    eof: bool = false,
    shutdowns: usize = 0,

    fn create() !*Pair {
        const gpa = testing.allocator;
        const p = try gpa.create(Pair);
        errdefer gpa.destroy(p);
        p.* = .{
            .key = try tls_mod.loadCertKeyPair(gpa, testing.io, .{ .cert = .{ .pem = ec_cert }, .key = .{ .pem = ec_key } }),
            .config = undefined,
            .buffers = .{ .gpa = gpa },
            .session = undefined,
            .client = undefined,
        };
        errdefer p.key.deinit(gpa);
        p.config = .init(&p.key, testing.io);
        p.session = try .init(&p.buffers, .{ .context = p, .readFn = sockRead, .writeFn = sockWrite, .shutdownSendFn = sockShutdown }, &p.config);
        p.client = .init(.{ .rng = p.config.rng.interface(), .root_ca = .empty, .host = "localhost", .insecure_skip_verify = true, .now = .zero, .alpn_protocols = &.{"http/1.1"} });
        return p;
    }

    fn destroy(p: *Pair) void {
        const gpa = testing.allocator;
        p.session.deinit();
        p.buffers.deinit();
        p.key.deinit(gpa);
        p.up.deinit(gpa);
        p.down.deinit(gpa);
        gpa.destroy(p);
    }

    fn sockRead(ctx: *anyopaque, buf: []u8) IoResult {
        const p: *Pair = @ptrCast(@alignCast(ctx));
        const n = @min(buf.len, p.read_max, p.up.items.len);
        if (n == 0) return if (p.eof and p.up.items.len == 0) .closed else .would_block;
        @memcpy(buf[0..n], p.up.items[0..n]);
        p.up.replaceRange(testing.allocator, 0, n, &.{}) catch unreachable;
        return .{ .ok = n };
    }

    fn sockWrite(ctx: *anyopaque, buf: []const u8) IoResult {
        const p: *Pair = @ptrCast(@alignCast(ctx));
        const n = @min(buf.len, p.write_max, p.write_room);
        if (n == 0) return .would_block;
        p.write_room -= n;
        p.down.appendSlice(testing.allocator, buf[0..n]) catch return .closed;
        return .{ .ok = n };
    }

    fn sockShutdown(ctx: *anyopaque) void {
        const p: *Pair = @ptrCast(@alignCast(ctx));
        p.shutdowns += 1;
    }

    /// One step of the client. Returns whether it is done.
    fn clientStep(p: *Pair) !bool {
        var buf: [buffer_len]u8 = undefined;
        const r = try p.client.run(p.down.items, &buf);
        try p.up.appendSlice(testing.allocator, r.send);
        p.down.replaceRange(testing.allocator, 0, r.recv_pos, &.{}) catch unreachable;
        if (p.client.done()) p.cc = .init(p.client.cipher().?);
        return p.client.done();
    }

    fn connect(p: *Pair) !void {
        try testing.expect(!try p.clientStep());
        try testing.expectEqual(TlsSession.Progress.want_read, p.session.handshake());
        try testing.expect(try p.clientStep());
        try testing.expectEqual(TlsSession.Progress.done, p.session.handshake());
    }

    fn clientSend(p: *Pair, bytes: []const u8) !void {
        var rest = bytes;
        var buf: [buffer_len]u8 = undefined;
        while (rest.len != 0) {
            const r = try p.cc.encrypt(rest[0..@min(rest.len, max_clear_len)], &buf);
            try p.up.appendSlice(testing.allocator, r.ciphertext);
            rest = rest[r.cleartext_pos..];
        }
    }

    /// Everything the client has received, decrypted into `out`. Null: it ended.
    fn clientRead(p: *Pair, out: *std.ArrayList(u8)) !?void {
        var buf: [buffer_len]u8 = undefined;
        while (p.down.items.len >= header_len) {
            const len = header_len + @as(usize, std.mem.readInt(u16, p.down.items[3..5], .big));
            if (p.down.items.len < len) return;
            const r = try p.cc.decrypt(p.down.items[0..len], &buf);
            try out.appendSlice(testing.allocator, r.cleartext);
            p.down.replaceRange(testing.allocator, 0, len, &.{}) catch unreachable;
            if (r.closed) return null;
        }
    }
};

test "TlsSession: handshake, one request and response, close_notify; idle without buffers" {
    const p = try Pair.create();
    defer p.destroy();
    try testing.expectEqual(TlsSession.Progress.want_read, p.session.handshake());
    try p.connect();
    try testing.expectEqual(@as(usize, 0), p.session.in.len + p.session.out.len);

    const t = p.session.transport();
    var buf: [64]u8 = undefined;
    try testing.expectEqual(IoResult.would_block, t.read(&buf));
    try p.clientSend("ping");
    try testing.expectEqualStrings("ping", buf[0..t.read(&buf).ok]);
    try testing.expectEqual(@as(usize, 4), t.write("pong").ok);
    try testing.expectEqual(@as(usize, 0), p.session.in.len + p.session.out.len);

    t.shutdownSend();
    p.session.close(); // once is enough
    var got: std.ArrayList(u8) = .empty;
    defer got.deinit(testing.allocator);
    try testing.expectEqual(null, try p.clientRead(&got));
    try testing.expectEqualStrings("pong", got.items);
    try testing.expectEqual(@as(usize, 0), p.down.items.len);
    try testing.expectEqual(@as(usize, 1), p.shutdowns);
    try testing.expect(t.write("more") == .closed);
}

test "TlsSession: every byte on its own, in both directions" {
    const p = try Pair.create();
    defer p.destroy();
    p.read_max = 1;
    p.write_max = 1;
    try p.connect();
    const t = p.session.transport();
    try p.clientSend("a request");
    var buf: [4]u8 = undefined;
    try testing.expectEqualStrings("a re", buf[0..t.read(&buf).ok]);
    try testing.expect(p.session.readable());
    try testing.expectEqualStrings("ques", buf[0..t.read(&buf).ok]);
    try testing.expectEqualStrings("t", buf[0..t.read(&buf).ok]);
    try testing.expect(!p.session.readable());
    try testing.expectEqual(@as(usize, 10), t.write("a response").ok);
    var got: std.ArrayList(u8) = .empty;
    defer got.deinit(testing.allocator);
    try p.clientRead(&got) orelse return error.Ended;
    try testing.expectEqualStrings("a response", got.items);
}

test "TlsSession: the handshake waits for a socket that takes nothing" {
    const p = try Pair.create();
    defer p.destroy();
    p.write_room = 10;
    _ = try p.clientStep();
    try testing.expectEqual(TlsSession.Progress.want_write, p.session.handshake());
    try testing.expectEqual(TlsSession.Progress.want_write, p.session.handshake());
    p.write_room = std.math.maxInt(usize);
    try testing.expectEqual(TlsSession.Progress.want_read, p.session.handshake());
    try testing.expect(try p.clientStep());
    // Data right behind the client's Finished.
    try p.clientSend("early bird");
    try testing.expectEqual(TlsSession.Progress.done, p.session.handshake());
    var buf: [64]u8 = undefined;
    try testing.expectEqualStrings("early bird", buf[0..p.session.transport().read(&buf).ok]);
}

test "TlsSession: bytes count as written once the socket has their whole record" {
    const p = try Pair.create();
    defer p.destroy();
    try p.connect();
    const t = p.session.transport();
    const body = try testing.allocator.alloc(u8, 3 * max_clear_len);
    defer testing.allocator.free(body);
    for (body, 0..) |*b, i| b.* = @truncate(i *% 31 +% (i >> 8));

    p.write_room = max_clear_len + 100; // one record and part of the next
    try testing.expectEqual(@as(usize, max_clear_len), t.write(body).ok);
    try testing.expectEqual(IoResult.would_block, t.write(body[max_clear_len..]));
    // Closing now cannot say goodbye, and must not break the record.
    const before = p.down.items.len;
    p.session.close();
    try testing.expectEqual(before, p.down.items.len);
    p.write_room = std.math.maxInt(usize);
    try testing.expectEqual(@as(usize, 2 * max_clear_len), t.write(body[max_clear_len..]).ok);

    var got: std.ArrayList(u8) = .empty;
    defer got.deinit(testing.allocator);
    try p.clientRead(&got) orelse return error.Ended;
    try testing.expectEqualSlices(u8, body, got.items);
}

test "TlsSession: one write sends a bounded part of a large body" {
    const p = try Pair.create();
    defer p.destroy();
    try p.connect();
    const body = try testing.allocator.alloc(u8, 40 * max_clear_len);
    defer testing.allocator.free(body);
    @memset(body, 'x');
    try testing.expectEqual(@as(usize, max_records_per_write * max_clear_len), p.session.transport().write(body).ok);
    try testing.expectEqual(@as(usize, 0), p.session.out_clear);
}

test "TlsSession: records without data do not keep read busy" {
    const p = try Pair.create();
    defer p.destroy();
    try p.connect();
    // Empty application data, as the cipher makes it.
    var rec: [64]u8 = undefined;
    for (0..40) |_| try p.up.appendSlice(testing.allocator, try p.cc.inner.cipher.encrypt(&rec, .application_data, ""));
    try p.clientSend("at last");
    const t = p.session.transport();
    var buf: [64]u8 = undefined;
    try testing.expectEqual(IoResult.would_block, t.read(&buf));
    try testing.expect(p.session.readable());
    try testing.expectEqual(IoResult.would_block, t.read(&buf));
    try testing.expectEqualStrings("at last", buf[0..t.read(&buf).ok]);
}

test "TlsSession: a changed record ends the connection with an alert" {
    const p = try Pair.create();
    defer p.destroy();
    try p.connect();
    try p.clientSend("data");
    p.up.items[p.up.items.len - 1] ^= 1;
    const t = p.session.transport();
    var buf: [64]u8 = undefined;
    try testing.expect(t.read(&buf) == .closed);
    try testing.expect(t.read(&buf) == .closed);
    try testing.expect(t.write("x") == .closed);
    var got: std.ArrayList(u8) = .empty;
    defer got.deinit(testing.allocator);
    try testing.expectError(error.TlsAlertBadRecordMac, p.clientRead(&got));
}

test "TlsSession: a record that is too long is refused at its header" {
    for ([_][]const u8{ "\x17\x03\x03\xff\xff", "\x17\x03\x03\x41\x01" ++ "x" }) |bytes| {
        const p = try Pair.create();
        defer p.destroy();
        try p.connect();
        try p.up.appendSlice(testing.allocator, bytes);
        var buf: [64]u8 = undefined;
        try testing.expect(p.session.transport().read(&buf) == .closed);
        var got: std.ArrayList(u8) = .empty;
        defer got.deinit(testing.allocator);
        try testing.expectError(error.TlsAlertRecordOverflow, p.clientRead(&got));
    }
}

test "TlsSession: the client's close_notify and its EOF end reading, not writing" {
    for ([_]bool{ true, false }) |notify| {
        const p = try Pair.create();
        defer p.destroy();
        try p.connect();
        try p.clientSend("last");
        if (notify) {
            var rec: [64]u8 = undefined;
            try p.up.appendSlice(testing.allocator, try p.cc.close(&rec));
        }
        p.eof = true;
        const t = p.session.transport();
        var buf: [64]u8 = undefined;
        try testing.expectEqualStrings("last", buf[0..t.read(&buf).ok]);
        try testing.expect(t.read(&buf) == .closed);
        try testing.expectEqual(@as(usize, 6), t.write("answer").ok);
    }
}

test "TlsSession: what is not a TLS 1.3 hello is refused at once" {
    const tls12_hello = "\x16\x03\x01\x00\x2f\x01\x00\x00\x2b\x03\x03" ++ @as([32]u8, @splat('r')) ++ "\x00\x00\x04\xc0\x2f\x00\xff\x01\x00";
    for ([_]struct { []const u8, []const u8 }{
        .{ "GET / HTTP/1.1\r\nHost: x\r\n\r\n", "" },
        .{ tls12_hello, "\x15\x03\x03\x00\x02\x02\x46" },
    }) |case| {
        const p = try Pair.create();
        defer p.destroy();
        try p.up.appendSlice(testing.allocator, case[0]);
        try testing.expectEqual(TlsSession.Progress.closed, p.session.handshake());
        try testing.expect(std.mem.startsWith(u8, p.down.items, case[1]));
        try testing.expectEqual(case[1].len != 0, p.down.items.len != 0);
    }
}

test "fuzz: TlsSession, any bytes before and after the handshake, in any pieces" {
    try testing.fuzz({}, struct {
        fn one(_: void, s: *testing.Smith) anyerror!void {
            const p = try Pair.create();
            defer p.destroy();
            if (s.value(bool)) try p.connect();
            p.read_max = s.valueRangeAtMost(u16, 1, 5000);
            p.write_room = s.value(u16);
            var junk: [300]u8 = undefined;
            const t = p.session.transport();
            for (0..8) |_| {
                const n = s.slice(&junk);
                if (p.session.hs == null and s.value(bool)) {
                    try p.clientSend(junk[0..n]);
                } else {
                    try p.up.appendSlice(testing.allocator, junk[0..n]);
                }
                if (p.session.handshake() != .done) continue;
                var buf: [100]u8 = undefined;
                for (0..10) |_| if (t.read(&buf) != .ok) break;
                _ = t.write(&@as([1000]u8, @splat('x')));
            }
            p.session.close();
        }
    }.one, .{});
}
