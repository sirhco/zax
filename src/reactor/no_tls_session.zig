//! Stands in for tls_session.zig when zax is built with `-Dtls=false`: the same names,
//! so that worker.zig needs no branches. `serveEventedTls` does not compile then, so no
//! connection ever gets a session and nothing here runs.

const std = @import("std");
const Transport = @import("transport.zig").Transport;

pub const Buffers = struct {
    gpa: std.mem.Allocator,

    pub fn deinit(_: *Buffers) void {}
};

pub const Config = struct {};

pub const TlsSession = struct {
    hs: ?*anyopaque,
    http2: bool,

    pub const Progress = enum { done, want_read, want_write, closed };

    pub fn init(_: *Buffers, _: Transport, _: *const Config) error{OutOfMemory}!TlsSession {
        unreachable;
    }
    pub fn deinit(_: *TlsSession) void {
        unreachable;
    }
    pub fn transport(_: *TlsSession) Transport {
        unreachable;
    }
    pub fn partial(_: *const TlsSession) bool {
        unreachable;
    }
    pub fn readable(_: *const TlsSession) bool {
        unreachable;
    }
    pub fn advance(_: *TlsSession) enum { data, nothing, closed } {
        unreachable;
    }
    pub fn handshake(_: *TlsSession) Progress {
        unreachable;
    }
    pub fn close(_: *TlsSession) void {
        unreachable;
    }
};
