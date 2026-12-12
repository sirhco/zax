//! `WebSocket` extractor (RFC 6455 handshake). Used in a normal handler; its
//! `onUpgrade(cb)` returns a Response that the threaded server turns into a 101 +
//! socket takeover (see `server.zig` handleConn). Validation only here — framing
//! lives in `ws.zig`, takeover in the server.

const std = @import("std");
const ws = @import("../ws.zig");
const Response = @import("../http/response.zig").Response;
const classify = @import("../error.zig").classify;
const request = @import("../http/request.zig");
const Request = request.Request;
const Header = request.Header;

/// The value of a header that must appear on exactly one line; null when it is
/// absent or repeated.
fn singleValue(req: *const Request, name: []const u8) ?[]const u8 {
    var it = req.headerValues(name);
    const value = it.next() orelse return null;
    return if (it.next() == null) value else null;
}

/// RFC 6455 upgrade handshake extractor. `fromContext` validates the request;
/// `onUpgrade` attaches the takeover callback to a 101 Response.
pub const WebSocket = struct {
    /// Sec-WebSocket-Key (borrows request memory; consumed only in `onUpgrade`).
    key: []const u8,
    /// App-state pointer captured from `ctx.state`; forwarded into `ws.Upgrade`.
    state_ptr: *anyopaque,

    pub const zax_is_extractor = true;
    pub const zax_is_body = false;

    /// Requires GET (RFC 6455 §4.2.1): HEAD requests fall back to GET routes, so the router alone does not ensure it.
    /// `Upgrade` and `Connection` are lists and may span several lines; the key and
    /// version must each appear once (§11.3.1, §11.3.5).
    pub fn fromContext(ctx: anytype) error{NotWebSocketUpgrade}!@This() {
        if (ctx.req.method != .GET) return error.NotWebSocketUpgrade;

        if (!ctx.req.headerHasToken("upgrade", "websocket")) return error.NotWebSocketUpgrade;
        if (!ctx.req.headerHasToken("connection", "upgrade")) return error.NotWebSocketUpgrade;

        const ver = singleValue(ctx.req, "sec-websocket-version") orelse return error.NotWebSocketUpgrade;
        if (!std.mem.eql(u8, ver, "13")) return error.NotWebSocketUpgrade;

        const key = singleValue(ctx.req, "sec-websocket-key") orelse return error.NotWebSocketUpgrade;
        return .{ .key = key, .state_ptr = @ptrCast(@constCast(ctx.state)) };
    }

    pub fn onUpgrade(self: @This(), handler: ws.Handler) Response {
        var accept: [28]u8 = undefined;
        _ = ws.acceptKey(self.key, &accept);
        var r = Response.fromStatus(.switching_protocols);
        r.upgrade = .{ .accept = accept, .handler = handler, .state_ptr = self.state_ptr };
        return r;
    }
};

const testing = std.testing;

fn reqWith(method: request.Method, headers: []const Header) Request {
    return .{ .method = method, .target = "/ws", .path = "/ws", .query = "", .version_minor = 1, .headers = headers, .body = "" };
}

fn ctxWith(req: *const Request) struct { req: *const Request, state: *u8 } {
    return .{ .req = req, .state = &dummy_state };
}
var dummy_state: u8 = 0;

const valid_headers = [_]Header{
    .{ .name = "Upgrade", .value = "websocket" },
    .{ .name = "Connection", .value = "Upgrade" },
    .{ .name = "Sec-WebSocket-Version", .value = "13" },
    .{ .name = "Sec-WebSocket-Key", .value = "dGhlIHNhbXBsZSBub25jZQ==" },
};

test "WebSocket.fromContext accepts a valid handshake" {
    const req = reqWith(.GET, &valid_headers);
    const w = try WebSocket.fromContext(ctxWith(&req));
    try testing.expectEqualStrings("dGhlIHNhbXBsZSBub25jZQ==", w.key);
}

test "WebSocket.fromContext requires GET: HEAD with a valid handshake is rejected" {
    const head = reqWith(.HEAD, &valid_headers);
    try testing.expectError(error.NotWebSocketUpgrade, WebSocket.fromContext(ctxWith(&head)));
    const get = reqWith(.GET, &valid_headers);
    _ = try WebSocket.fromContext(ctxWith(&get));
}

test "WebSocket.fromContext rejects each missing handshake header" {
    // Drop one header at a time; each omission must reject.
    inline for (.{ "Upgrade", "Connection", "Sec-WebSocket-Version", "Sec-WebSocket-Key" }) |drop| {
        var headers: [3]Header = undefined;
        var i: usize = 0;
        inline for (valid_headers) |h| {
            if (!std.mem.eql(u8, h.name, drop)) {
                headers[i] = h;
                i += 1;
            }
        }
        const req = reqWith(.GET, &headers);
        try testing.expectError(error.NotWebSocketUpgrade, WebSocket.fromContext(ctxWith(&req)));
    }
}

test "WebSocket.fromContext rejects a non-13 version" {
    const headers = [_]Header{
        .{ .name = "Upgrade", .value = "websocket" },       .{ .name = "Connection", .value = "Upgrade" },
        .{ .name = "Sec-WebSocket-Version", .value = "8" }, .{ .name = "Sec-WebSocket-Key", .value = "x" },
    };
    const req = reqWith(.GET, &headers);
    try testing.expectError(error.NotWebSocketUpgrade, WebSocket.fromContext(ctxWith(&req)));
}

test "WebSocket.onUpgrade builds a 101 with the RFC accept value" {
    const req = reqWith(.GET, &valid_headers);
    const w = try WebSocket.fromContext(ctxWith(&req));
    const H = struct {
        fn onMsg(conn: *ws.WsConn, f: ws.Frame) void {
            _ = conn;
            _ = f;
        }
    };
    const resp = w.onUpgrade(.{ .on_message = H.onMsg });
    try testing.expectEqual(@import("../http/response.zig").Status.switching_protocols, resp.status);
    try testing.expect(resp.upgrade != null);
    try testing.expectEqualStrings("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", &resp.upgrade.?.accept);
}

test "classify maps NotWebSocketUpgrade to 426" {
    try testing.expectEqual(
        @import("../http/response.zig").Status.upgrade_required,
        classify(error.NotWebSocketUpgrade).status,
    );
}

test "WebSocket.fromContext rejects an Upgrade header without the websocket token" {
    const headers = [_]Header{
        .{ .name = "Upgrade", .value = "not-websocket" },    .{ .name = "Connection", .value = "Upgrade" },
        .{ .name = "Sec-WebSocket-Version", .value = "13" }, .{ .name = "Sec-WebSocket-Key", .value = "x" },
    };
    const req = reqWith(.GET, &headers);
    try testing.expectError(error.NotWebSocketUpgrade, WebSocket.fromContext(ctxWith(&req)));
}

test "WebSocket.fromContext accepts a Connection list and rejects a non-token substring" {
    // Real browsers send e.g. "Connection: keep-alive, Upgrade" -> accepted.
    const ok_headers = [_]Header{
        .{ .name = "Upgrade", .value = "websocket" },        .{ .name = "Connection", .value = "keep-alive, Upgrade" },
        .{ .name = "Sec-WebSocket-Version", .value = "13" }, .{ .name = "Sec-WebSocket-Key", .value = "x" },
    };
    const ok_req = reqWith(.GET, &ok_headers);
    _ = try WebSocket.fromContext(ctxWith(&ok_req));

    // "upgrade-insecure-requests" contains "upgrade" as a substring but is not the token -> rejected.
    const bad_headers = [_]Header{
        .{ .name = "Upgrade", .value = "websocket" },        .{ .name = "Connection", .value = "upgrade-insecure-requests" },
        .{ .name = "Sec-WebSocket-Version", .value = "13" }, .{ .name = "Sec-WebSocket-Key", .value = "x" },
    };
    const bad_req = reqWith(.GET, &bad_headers);
    try testing.expectError(error.NotWebSocketUpgrade, WebSocket.fromContext(ctxWith(&bad_req)));
}

test "WebSocket.fromContext reads Upgrade and Connection across lines" {
    const headers = [_]Header{
        .{ .name = "Upgrade", .value = "h2c" },
        .{ .name = "upgrade", .value = "websocket" },
        .{ .name = "Connection", .value = "keep-alive" },
        .{ .name = "connection", .value = "Upgrade" },
        .{ .name = "Sec-WebSocket-Version", .value = "13" },
        .{ .name = "Sec-WebSocket-Key", .value = "x" },
    };
    const req = reqWith(.GET, &headers);
    const ws_req = try WebSocket.fromContext(ctxWith(&req));
    try testing.expectEqualStrings("x", ws_req.key);
}

test "WebSocket.fromContext rejects a repeated key or version" {
    for ([_]Header{
        .{ .name = "sec-websocket-key", .value = "dGhlIHNhbXBsZSBub25jZQ==" },
        .{ .name = "sec-websocket-version", .value = "13" },
    }) |extra| {
        const headers = valid_headers ++ [_]Header{extra};
        const req = reqWith(.GET, &headers);
        try testing.expectError(error.NotWebSocketUpgrade, WebSocket.fromContext(ctxWith(&req)));
    }
}
