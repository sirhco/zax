//! HTTP/2 frames (RFC 9113 §4, §6): the 9-byte frame header and its constants.

const std = @import("std");

/// What a client sends first (§3.4).
pub const preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

pub const header_len = 9;
/// The largest payload either side sends: the protocol's default. Every peer
/// accepts it, and zax never offers more.
pub const max_payload = 16384;
/// The flow-control window every connection starts with (§6.9.2).
pub const default_window = 65535;
pub const max_window = std.math.maxInt(u31);

pub const Type = enum(u8) {
    data = 0,
    headers = 1,
    priority = 2,
    rst_stream = 3,
    settings = 4,
    push_promise = 5,
    ping = 6,
    goaway = 7,
    window_update = 8,
    continuation = 9,
    _,
};

pub const Flags = struct {
    /// DATA, HEADERS.
    pub const end_stream = 0x1;
    /// SETTINGS, PING.
    pub const ack = 0x1;
    /// HEADERS, CONTINUATION.
    pub const end_headers = 0x4;
    /// DATA, HEADERS.
    pub const padded = 0x8;
    /// HEADERS.
    pub const priority = 0x20;
};

pub const Setting = enum(u16) {
    header_table_size = 1,
    enable_push = 2,
    max_concurrent_streams = 3,
    initial_window_size = 4,
    max_frame_size = 5,
    max_header_list_size = 6,
    _,
};

/// §7.
pub const ErrorCode = enum(u32) {
    no_error = 0,
    protocol_error = 1,
    internal_error = 2,
    flow_control_error = 3,
    stream_closed = 5,
    frame_size_error = 6,
    refused_stream = 7,
    cancel = 8,
    compression_error = 9,
    enhance_your_calm = 11,
    _,
};

pub const FrameHeader = struct {
    len: u24,
    type: Type,
    flags: u8 = 0,
    stream: u31 = 0,

    pub fn parse(b: *const [header_len]u8) FrameHeader {
        return .{
            .len = std.mem.readInt(u24, b[0..3], .big),
            .type = @fromBackingInt(b[3]),
            .flags = b[4],
            // The reserved bit is ignored (§4.1).
            .stream = @truncate(std.mem.readInt(u32, b[5..9], .big)),
        };
    }

    pub fn bytes(h: FrameHeader) [header_len]u8 {
        var b: [header_len]u8 = undefined;
        std.mem.writeInt(u24, b[0..3], h.len, .big);
        b[3] = @backingInt(h.type);
        b[4] = h.flags;
        std.mem.writeInt(u32, b[5..9], h.stream, .big);
        return b;
    }
};

test "FrameHeader: bytes and parse are inverse, the reserved bit is ignored" {
    const h = FrameHeader{ .len = 0x010203, .type = .ping, .flags = Flags.ack, .stream = 0x7fffffff };
    var b = h.bytes();
    try std.testing.expectEqualSlices(u8, &.{ 1, 2, 3, 6, 1, 0x7f, 0xff, 0xff, 0xff }, &b);
    b[5] |= 0x80;
    try std.testing.expectEqual(h, FrameHeader.parse(&b));
}
