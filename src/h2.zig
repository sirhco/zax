//! HTTP/2 (RFC 9113) for the threaded backend. `session` is the protocol without
//! I/O.

const frame = @import("h2/frame.zig");
const session = @import("h2/session.zig");

pub const preface = frame.preface;
pub const Config = session.Config;
pub const Session = session.Session;
pub const Stream = session.Stream;

test {
    _ = @import("h2/hpack.zig");
    _ = frame;
    _ = session;
}
