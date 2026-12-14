//! The threaded backend's socket writer: `net.Stream.Writer` with a limit on how long
//! a client may take nothing.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const net = Io.net;
const posix = std.posix;

pub const SockWriter = struct {
    io: Io,
    stream: net.Stream,
    /// A blocked write fails once the client took nothing for this long; 0: never.
    /// Windows has no limit.
    limit_ms: u32,
    /// Sticky: what comes after a lost piece makes no sense, and waiting for the same
    /// client again would only take longer.
    failed: bool = false,
    interface: Io.Writer,

    /// A blocked write looks this often at what the client took.
    const tick_ms = 250;

    pub fn init(io: Io, stream: net.Stream, buffer: []u8, limit_ms: u32) SockWriter {
        if (limit_ms != 0) setTimeout(stream.socket.handle, .send, @min(limit_ms, tick_ms));
        return .{
            .io = io,
            .stream = stream,
            .limit_ms = limit_ms,
            .interface = .{ .vtable = &.{ .drain = drain }, .buffer = buffer },
        };
    }

    fn drain(io_w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
        const self: *SockWriter = @alignCast(@fieldParentPtr("interface", io_w));
        if (self.failed) return error.WriteFailed;
        errdefer self.failed = true;
        const n = if (builtin.os.tag == .windows or self.limit_ms == 0)
            try self.sendBlocking(io_w.buffered(), data, splat)
        else
            try self.sendLimited(io_w.buffered(), data, splat);
        return io_w.consume(n);
    }

    fn sendBlocking(self: *SockWriter, header: []const u8, data: []const []const u8, splat: usize) error{WriteFailed}!usize {
        const result = self.io.operate(.{ .net_write = .{
            .socket_handle = self.stream.socket.handle,
            .header = header,
            .data = data,
            .splat = splat,
            .control = &.{},
        } }) catch return error.WriteFailed;
        return result.net_write catch error.WriteFailed;
    }

    fn sendLimited(self: *SockWriter, header: []const u8, data: []const []const u8, splat: usize) error{WriteFailed}!usize {
        var iovecs: [8]posix.iovec_const = undefined;
        var count: usize = 0;
        add(&iovecs, &count, header);
        for (data[0 .. data.len - 1]) |bytes| add(&iovecs, &count, bytes);
        // Sending less than asked is fine: the caller comes back with the rest.
        const pattern = data[data.len - 1];
        var repeated: [64]u8 = undefined;
        if (pattern.len == 1 and splat > 1) {
            const n = @min(repeated.len, splat);
            @memset(repeated[0..n], pattern[0]);
            add(&iovecs, &count, repeated[0..n]);
        } else for (0..@min(splat, iovecs.len)) |_| add(&iovecs, &count, pattern);
        if (count == 0) return 0;

        const msg: posix.msghdr_const = .{
            .name = null,
            .namelen = 0,
            .iov = &iovecs,
            .iovlen = @intCast(count),
            .control = null,
            .controllen = 0,
            .flags = 0,
        };
        const fd = self.stream.socket.handle;
        var stall: Stall = .{};
        while (true) {
            self.io.checkCancel() catch return error.WriteFailed;
            // Waits for at most a tick, and then returns what it sent, if anything.
            const rc = posix.system.sendmsg(fd, &msg, posix.MSG.NOSIGNAL);
            switch (posix.errno(rc)) {
                .SUCCESS => return @intCast(rc),
                .INTR => continue,
                .AGAIN => {},
                else => return error.WriteFailed,
            }
            // The kernel may have no room for long although the client reads.
            const now = Io.Timestamp.now(self.io, .awake).toNanoseconds();
            if (stall.ns(now, unsentBytes(fd)) >= @as(i96, self.limit_ms) * std.time.ns_per_ms) return error.WriteFailed;
        }
    }

    fn add(iovecs: []posix.iovec_const, count: *usize, bytes: []const u8) void {
        if (bytes.len == 0 or count.* == iovecs.len) return;
        iovecs[count.*] = .{ .base = bytes.ptr, .len = bytes.len };
        count.* += 1;
    }
};

/// How long one send or receive call may block.
pub fn setTimeout(fd: net.Socket.Handle, comptime which: enum { send, receive }, ms: u32) void {
    if (builtin.os.tag == .windows) return;
    // The layout that these options take on Linux; std's has a 64-bit usec.
    const Timeval = if (builtin.os.tag == .linux) extern struct { sec: isize, usec: isize } else posix.timeval;
    const tv: Timeval = .{ .sec = @intCast(ms / 1000), .usec = @intCast(ms % 1000 * 1000) };
    const name = if (which == .send) posix.SO.SNDTIMEO else posix.SO.RCVTIMEO;
    // Not posix.setsockopt: it does not expect the EINVAL of a connection that is
    // already gone.
    _ = posix.system.setsockopt(fd, posix.SOL.SOCKET, name, @ptrCast(&tv), @sizeOf(Timeval));
}

/// For how long a client has taken nothing of one blocked write.
const Stall = struct {
    since: ?i96 = null,
    unsent: c_int = 0,

    fn ns(self: *Stall, now: i96, unsent: c_int) i96 {
        if (self.since == null or unsent < self.unsent) self.* = .{ .since = now, .unsent = unsent };
        return now - self.since.?;
    }
};

test "Stall: only a shrinking unsent count is progress" {
    var s: Stall = .{};
    try std.testing.expectEqual(@as(i96, 0), s.ns(100, 5000));
    try std.testing.expectEqual(@as(i96, 50), s.ns(150, 5000));
    try std.testing.expectEqual(@as(i96, 0), s.ns(200, 4999));
    try std.testing.expectEqual(@as(i96, 30), s.ns(230, 4999));
    // What others sent meanwhile is none.
    try std.testing.expectEqual(@as(i96, 40), s.ns(240, 6000));
    // Unknown on this system: only what the socket takes counts.
    var u: Stall = .{};
    try std.testing.expectEqual(@as(i96, 0), u.ns(0, 0));
    try std.testing.expectEqual(@as(i96, 900), u.ns(900, 0));
}

/// What the socket was given and the client has not received; 0 where that is unknown.
pub fn unsentBytes(fd: net.Socket.Handle) c_int {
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
