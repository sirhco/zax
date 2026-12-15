//! cloud-run — a zax service ready for Google Cloud Run (or any container
//! platform that works the same way). See docs/cloud-run.md.
//!
//! - Listens on all addresses, on the port in `PORT` (8080 if unset).
//! - Speaks HTTP/1.1, and HTTP/2 to clients that start with it (Cloud Run's
//!   "end-to-end HTTP/2" option, `--use-http2`).
//! - Stops cleanly on SIGTERM, which Cloud Run sends 10 seconds before it kills
//!   an instance: no new connections, running requests are answered.
//! - `ZAX_EVENTED=1` uses the evented backend instead of the threaded one, with
//!   `ZAX_WORKERS` workers: set it to the CPUs you deploy with (`--cpu`), as zax
//!   would otherwise start one per CPU of the host.
//!
//!   zig build run   # http://127.0.0.1:8080
//!   docker build -f examples/cloud-run/Dockerfile -t zax-cloud-run .   # from the repo root

const std = @import("std");
const builtin = @import("builtin");
const zax = @import("zax");

const Api = zax.App(void);

// --- Handlers ---
fn hello(fwd: zax.Forwarded, a: zax.Alloc) !zax.Response {
    // Behind Cloud Run's front end the client address and scheme come from
    // X-Forwarded-For/-Proto, which `trust_forwarded` lets Forwarded read.
    const body = try std.fmt.allocPrint(a.value, "Hello from zax! You came from {s} over {s}.\n", .{ if (fwd.client_ip.len == 0) "?" else fwd.client_ip, fwd.scheme });
    return zax.Response.text(body);
}

fn health() zax.Response {
    return zax.Response.text("ok\n");
}

// --- Middleware: say which protocol and thread served the request ---
fn servedBy(ctx: *const Api.Context, next: *Api.Next) anyerror!zax.Response {
    const r = try next.run();
    const v = try std.fmt.allocPrint(ctx.arena, "HTTP/{d}, thread {d}", .{ ctx.req.version_major, std.Thread.getCurrentId() });
    return r.withHeader(ctx.arena, "x-served-by", v);
}

// --- Shutdown on SIGTERM/SIGINT ---
var app_ptr: ?*Api = null;
var app_io: std.Io = undefined;

fn onSignal(_: std.posix.SIG) callconv(.c) void {
    // Safe in a signal handler; the serve function returns once running
    // requests are answered.
    if (app_ptr) |a| a.requestShutdown(app_io);
}

fn stopOnSignals(app: *Api, io: std.Io) void {
    if (std.posix.Sigaction == void) return; // Windows: no signals
    app_ptr = app;
    app_io = io;
    const act: std.posix.Sigaction = .{ .handler = .{ .handler = onSignal }, .mask = std.posix.sigemptyset(), .flags = 0 };
    std.posix.sigaction(.TERM, &act, null);
    std.posix.sigaction(.INT, &act, null);
}

pub fn main(init: std.process.Init) !void {
    const env = init.environ_map;
    const port = std.fmt.parseInt(u16, env.get("PORT") orelse "8080", 10) catch {
        std.log.err("PORT must be a port number", .{});
        return error.BadPort;
    };

    const workers = std.fmt.parseInt(usize, env.get("ZAX_WORKERS") orelse "0", 10) catch {
        std.log.err("ZAX_WORKERS must be a number", .{});
        return error.BadWorkers;
    };

    var app = try Api.init(init.gpa, {}, .{
        .http2 = true,
        // Only Cloud Run's front end reaches the container, and it sets these.
        .trust_forwarded = true,
    });
    defer app.deinit();
    try app.use(&servedBy);
    try app.get("/", hello);
    // Not /healthz: Cloud Run keeps paths that end in "z" for itself.
    try app.get("/health", health);

    stopOnSignals(&app, init.io);
    // Before `app.deinit`: a later signal must not reach a freed App.
    defer app_ptr = null;
    const addr: std.Io.net.IpAddress = .{ .ip4 = .unspecified(port) };
    const evented = env.get("ZAX_EVENTED") != null;
    std.log.info("listening on port {d} ({s} backend)", .{ port, if (evented) "evented" else "threaded" });
    if (evented) try app.serveEvented(init.io, addr, .{ .workers = workers }) else try app.serve(init.io, addr);
    std.log.info("stopped", .{});
}

test "health handler" {
    try std.testing.expectEqualStrings("ok\n", health().body);
}
