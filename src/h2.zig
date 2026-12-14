//! HTTP/2 (RFC 9113) for the threaded backend. `session` is the protocol without
//! I/O, `serve` the tasks around it.

const frame = @import("h2/frame.zig");
const session = @import("h2/session.zig");
const serve = @import("h2/serve.zig");

pub const preface = frame.preface;
pub const read_buffer_len = serve.read_buffer_len;
pub const Config = session.Config;
pub const Session = session.Session;
pub const Stream = session.Stream;
pub const Conn = serve.Conn;
pub const BodyWriter = serve.BodyWriter;
pub const encodeHead = serve.encodeHead;

test {
    _ = @import("h2/hpack.zig");
    _ = frame;
    _ = session;
    _ = serve;
    _ = @import("h2/e2e_test.zig");
}
