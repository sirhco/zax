//! Stands in for tls.zig when zax is built with `-Dtls=false`: the same names, so
//! that server.zig needs no branches. `serveTls`, `bindTls` and `serveEventedTls` do not compile
//! then, so no connection is ever a TLS one and nothing here runs.

const std = @import("std");
const Io = std.Io;

pub const TlsSource = union(enum) { path: []const u8, pem: []const u8 };
pub const Tls = struct { cert: TlsSource, key: TlsSource };

pub const CertKeyPair = struct {
    pub fn deinit(_: *CertKeyPair, _: std.mem.Allocator) void {
        unreachable;
    }
};

pub const input_buffer_len = 0;
pub const output_buffer_len = 0;

pub fn handshakeTimeout(_: u32, _: u32) Io.Timeout {
    unreachable;
}

pub const TlsConn = struct {
    pub fn init(_: Io, _: Io.net.Stream, _: []u8, _: []u8, _: []u8, _: u32) TlsConn {
        unreachable;
    }
    pub fn handshake(_: *TlsConn, _: Io, _: *CertKeyPair, _: Io.Timeout, _: bool) !void {
        unreachable;
    }
    pub fn recvFirst(_: *TlsConn, _: []u8, _: Io.Timeout, _: Io.Timeout) error{ Timeout, Closed }!usize {
        unreachable;
    }
    pub fn recv(_: *TlsConn, _: []u8, _: Io.Timeout) error{ Timeout, Closed }!usize {
        unreachable;
    }
    pub fn writer(_: *TlsConn) *Io.Writer {
        unreachable;
    }
    pub fn close(_: *TlsConn) void {
        unreachable;
    }
    pub fn canClose(_: *const TlsConn, _: i32) bool {
        unreachable;
    }
    pub fn watchIdle(_: *TlsConn, _: *std.atomic.Value(bool)) void {
        unreachable;
    }
    pub fn hasBuffered(_: *const TlsConn) bool {
        unreachable;
    }
    pub fn alpn(_: *const TlsConn) ?[]const u8 {
        unreachable;
    }
};
