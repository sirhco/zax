//! Never run: CI builds this for Windows, 32-bit and BSD targets so that a call
//! that needs libc (which zax does not link) fails there at once. It touches
//! the public API that has platform-specific code: both backends with and
//! without TLS, HTTP/2, the middleware, files, WebSocket.

const std = @import("std");
const zax = @import("zax");
const Store = struct { n: u32 = 0 };
const Api = zax.App(*Store);

fn hello() zax.Response {
    return zax.Response.text("hi");
}
fn spa(files: zax.Files) !zax.Response {
    return files.file("static/index.html");
}
fn echoWs(conn: *zax.WsConn, frame: zax.WsFrame) void {
    conn.send(frame.opcode, frame.payload) catch {};
}
fn wsh(ws: zax.WebSocket) zax.Response {
    return ws.onUpgrade(.{ .on_message = echoWs });
}

pub fn main(init: std.process.Init) !void {
    var store = Store{};
    var app = try Api.init(init.gpa, &store, .{ .http2 = true });
    defer app.deinit();
    try app.use(zax.cors(Api.Context, .{}));
    try app.use(zax.rateLimit(Api.Context, .{ .capacity = 60, .refill_per_sec = 1.0 }));
    try app.use(zax.etag(Api.Context, .{}));
    try app.use(zax.compress(Api.Context, .{}));
    try app.get("/", hello);
    try app.get("/spa", spa);
    try app.get("/ws", wsh);
    var it = try init.minimal.args.iterateAllocator(init.gpa);
    defer it.deinit();
    _ = it.skip();
    const which: usize = if (it.next()) |a| a.len else 0;
    if (which == 2) try app.serveTls(init.io, .{ .ip4 = .unspecified(8443) }, .{ .cert = .{ .path = "c.pem" }, .key = .{ .path = "k.pem" } });
    if (which == 3) app.serveEvented(init.io, .{ .ip4 = .unspecified(8080) }, .{}) catch {};
    try app.serve(init.io, .{ .ip4 = .unspecified(8080) });
}
