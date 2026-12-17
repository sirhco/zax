//! The Zax server: an Io-agnostic accept loop that binds the router, app state,
//! and the comptime extractor dispatcher to real `std.Io.net` sockets.
//!
//! It names no concrete Io backend — `bind`/`acceptLoop` take a `std.Io`, so the
//! same code runs on `Io.Threaded` today and a future `Io.Evented` unchanged.
//! Each accepted connection is handled in a concurrent `Io.Group` task; under
//! `Io.Threaded` that means a pooled thread per open connection, under an evented
//! Io it would be single-thread concurrency — identical framework code either way.
//!
//! Memory: one `ArenaAllocator` per connection, freed wholesale at end of
//! request. The read buffer is stack-local; parsed request slices point into it
//! (zero-copy) and stay valid for the request's lifetime.
//!
//! Shutdown: `requestShutdown` only signals. `acceptLoop` cancels the task that
//! accepts, closes the listening socket once nobody uses it, and then
//! `group.await` drains in-flight connections before it returns.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const net = std.Io.net;

const build_options = @import("build_options");

// Reactor imports — used only by serveEvented (Linux only).
const worker_mod = @import("reactor/worker.zig");
const conn_mod = @import("reactor/conn.zig");

const request = @import("http/request.zig");
const Header = request.Header;
const Cleanup = @import("http/cleanup.zig").Cleanup;
const response = @import("http/response.zig");
const Response = response.Response;
const chunked_mod = @import("http/chunked.zig");
const parser = @import("http/parser.zig");
const router = @import("router/router.zig");
const radix = @import("router/radix.zig");
const Param = radix.Param;
const extract = @import("extract/extract.zig");
const middleware = @import("middleware.zig");
const err_mod = @import("error.zig");
const observe_mod = @import("observe.zig");
const ws_mod = @import("ws.zig");
const tls_mod = if (build_options.tls) @import("tls.zig") else @import("no_tls.zig");
const tls_session = if (build_options.tls) @import("reactor/tls_session.zig") else @import("reactor/no_tls_session.zig");
const h2 = @import("h2.zig");
const Counter = @import("counter.zig").Counter;
const sock_writer = @import("sock_writer.zig");

// ---------------------------------------------------------------------------
// Compile-time-gated latency tracer.
// When build_options.trace_latency is false this entire block is a no-op
// set of zero-size types; the optimizer (and comptime branches in handleConn)
// ensure zero code is emitted for the production path.
// ---------------------------------------------------------------------------

/// Per-segment stats: atomic running-max (ns) + count of requests that
/// exceeded a 5 ms threshold.  All fields are i64 so we can CAS without
/// the awkward i96 precision (truncation is fine for max-tracking).
const TraceSegment = struct {
    max_ns: std.atomic.Value(i64) = std.atomic.Value(i64).init(0),
    over_threshold: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
};

/// Which segment "dominated" a slow request (had the largest delta).
const TraceSeg = enum(u8) { head, body, dispatch, write };

/// Process-global lock-free tracer.  Only allocated/used when trace_latency
/// is true; at comptime-false, handleConn never references it so the struct
/// definition still compiles but is unreachable.
const Trace = struct {
    head: TraceSegment = .{},
    body: TraceSegment = .{},
    dispatch: TraceSegment = .{},
    write: TraceSegment = .{},
    /// Count of requests where each segment was the largest.
    dominant: [4]std.atomic.Value(u64) = .{
        std.atomic.Value(u64).init(0),
        std.atomic.Value(u64).init(0),
        std.atomic.Value(u64).init(0),
        std.atomic.Value(u64).init(0),
    },

    const threshold_ns: i64 = 5_000_000; // 5 ms

    fn record(_: *Trace, seg: *TraceSegment, delta: i64) void {
        // CAS-max loop — lock-free, no allocation.
        var cur = seg.max_ns.load(.monotonic);
        while (delta > cur) {
            cur = seg.max_ns.cmpxchgWeak(cur, delta, .monotonic, .monotonic) orelse break;
        }
        if (delta > threshold_ns) {
            _ = seg.over_threshold.fetchAdd(1, .monotonic);
        }
    }

    fn recordRequest(self: *Trace, h: i64, b2: i64, d: i64, w: i64) void {
        self.record(&self.head, h);
        self.record(&self.body, b2);
        self.record(&self.dispatch, d);
        self.record(&self.write, w);
        // Tally dominant segment for this request.
        var max_val = h;
        var dom: TraceSeg = .head;
        if (b2 > max_val) {
            max_val = b2;
            dom = .body;
        }
        if (d > max_val) {
            max_val = d;
            dom = .dispatch;
        }
        if (w > max_val) {
            dom = .write;
        }
        _ = self.dominant[@backingInt(dom)].fetchAdd(1, .monotonic);
    }

    fn dump(self: *const Trace) void {
        const names = [_][]const u8{ "head ", "body ", "disp ", "write" };
        const segs = [_]*const TraceSegment{ &self.head, &self.body, &self.dispatch, &self.write };
        std.debug.print("[latency-trace] segment  max_ms  over5ms  dominant\n", .{});
        for (names, segs, 0..) |name, seg, i| {
            const max_ms = @as(f64, @floatFromInt(seg.max_ns.load(.monotonic))) / 1_000_000.0;
            const over = seg.over_threshold.load(.monotonic);
            const dom = self.dominant[i].load(.monotonic);
            std.debug.print("[latency-trace]   {s}  {d:.2}ms  {d}  {d}\n", .{ name, max_ms, over, dom });
        }
    }
};

/// The singleton tracer — only meaningful when trace_latency is true.
/// We use a global so no allocation is needed and handleConn can reach it
/// without threading it through every call site.
var global_trace: Trace = .{};

/// Maximum path parameters captured per request (compile-time, sizes the
/// stack capture buffer).
pub const max_params = 16;

/// Smallest write buffer either backend allocates; a smaller
/// `Options.write_buffer_size` is raised to it.
pub const min_write_buffer_size: usize = 512;

/// Wait between accepts while they fail for lack of fds or memory. Both backends.
const accept_retry_ms = worker_mod.accept_retry_ms;

pub const Options = struct {
    read_buffer_size: usize = 16 * 1024,
    /// Response buffer per connection. At least 512 bytes
    /// (`min_write_buffer_size`) are used, whatever is set here.
    write_buffer_size: usize = 8 * 1024,
    /// Allow persistent (keep-alive) connections.
    keep_alive: bool = true,
    /// Cap on requests served per connection before closing (bounds resource
    /// use on long-lived connections).
    max_keep_alive_requests: usize = 100,
    /// Reject a body whose Content-Length exceeds this (413). 0 = bounded only
    /// by the read buffer. Effective limit = min(max_body_size, read_buffer_size
    /// − head length).
    max_body_size: usize = 0,
    /// Time (ms) allowed to receive a request's full head+body, as one
    /// absolute deadline measured from a request's first byte (leading empty
    /// lines and already-buffered pipelined bytes count). Later bytes do not
    /// extend it, so a slow trickle cannot hold a connection. Expiry → 408.
    /// 0 = no timeout.
    read_timeout_ms: u32 = 30_000,
    /// Max wait (ms) for the next request on a keep-alive connection. 0 = none.
    idle_timeout_ms: u32 = 60_000,
    /// Trust `X-Forwarded-Proto/Host/For` headers. Enable ONLY when Zax sits
    /// behind a reverse proxy you control (it terminates TLS and sets these);
    /// otherwise clients could spoof them. See docs/deploy-https.md.
    trust_forwarded: bool = false,
    /// Enable per-request ids: validate an incoming `X-Request-Id` (safe charset,
    /// ≤128 chars) or generate one, echo it on the response as `x-request-id`,
    /// expose it via the `RequestId` extractor, and include it in access records.
    /// Off by default (zero overhead and identical behavior when disabled).
    request_id: bool = false,
    /// Disable Nagle's algorithm (set `TCP_NODELAY`) on each accepted
    /// connection so small responses go out immediately instead of waiting to
    /// coalesce. On by default (matches axum/hyper and Go net/http). Set false
    /// only to deliberately measure the Nagle/delayed-ACK effect. Has no effect
    /// on Windows.
    tcp_nodelay: bool = true,
    /// Cap concurrent in-flight connections (backpressure). When this many
    /// connections are being served, the accept loop stops accepting until one
    /// finishes — new connections wait in the kernel accept backlog. Limits the
    /// busy threads under `Io.Threaded` to tame CPU oversubscription and the
    /// latency tail. 0 = unbounded (default): one thread per open connection,
    /// idle ones included, and more with `http2`. Idle connections count towards the cap too, so a cap
    /// near the core count lets a few idle clients hold up everyone else until
    /// `idle_timeout_ms`; prefer a cap well above the connections you expect.
    max_in_flight: usize = 0,
    /// Sleep (ms) between re-polls of a not-ready (`chunk(0)`) pull-stream
    /// producer on the threaded backend; 0 = legacy busy-loop.
    stream_repoll_ms: u32 = 5,
    /// Whole-stream idle cap (ms): close a threaded pull stream that has
    /// produced no data for this long; 0 = disabled. Hard-close (truncate,
    /// no chunked terminator).
    stream_idle_timeout_ms: u32 = 0,
    /// Maximum reassembled WebSocket message size (bytes). A message exceeding this
    /// is rejected with a 1009 close. A single frame is separately bounded by
    /// `read_buffer_size`.
    ws_max_message_size: usize = 1 << 20,
    /// Also speak HTTP/2: over TLS with clients that ask
    /// for it (ALPN `h2`), without TLS with clients that start with it ("prior
    /// knowledge"). Off by default. With `serveEvented`, handlers still run one at a
    /// time per worker. See docs/http2.md.
    http2: bool = false,
    /// Requests of one HTTP/2 connection in progress at once; on the threaded backend
    /// each has a task (thread) of its own. Clients are told and wait; a request beyond it is refused.
    http2_max_concurrent_requests: u32 = 32,
};

/// Options for the evented backend (`serveEvented`).
/// Supported on Linux (epoll) and macOS/BSD (kqueue).
/// Returns `error.EventedUnsupported` only on truly unsupported platforms (Windows, wasm).
pub const EventedOptions = struct {
    /// Number of worker threads. 0 → auto-detect via `std.Thread.getCpuCount()`.
    /// On Linux, `getCpuCount` calls `sched_getaffinity(0)` and counts set bits,
    /// so it already respects `taskset`/cgroup CPU masks (no oversubscription).
    workers: usize = 0,
    /// Per-worker connection pool size.
    max_connections: usize = 1024,
    /// Backoff (ms) before re-polling a not-ready streaming producer;
    /// 0 disables (legacy want_write busy behavior).
    stream_repoll_ms: u32 = 5,
    /// Whole-stream idle cap (ms) for pull streams: close a stream that has
    /// produced no data for this long. 0 disables (default — no cap).
    stream_idle_timeout_ms: u32 = 0,
};

/// `App(AppState)` — a server bound to one concrete, read-only app-state type.
pub fn App(comptime AppState: type) type {
    return struct {
        const Self = @This();
        /// Per-request context the extractors and middleware receive. Exposed so
        /// users can spell middleware signatures: `fn (*const App(S).Context, *App(S).Next)`.
        pub const Context = extract.Context(AppState);
        const Ctx = Context;
        const Chn = middleware.Chain(Ctx);
        /// Type-erased handler: every typed handler is wrapped into this single
        /// shape so the router can store them uniformly.
        const ErasedHandler = Chn.Handler;
        const R = router.Router(ErasedHandler);

        /// Middleware function type for this app. See `use`.
        pub const Middleware = Chn.Middleware;
        /// Cursor passed to middleware; call `.run()` to continue the chain.
        pub const Next = Chn.Next;

        /// Renders an error into a Response. Receives the raw error, a computed
        /// default classification, and the request context. Infallible.
        pub const ErrorHandler = *const fn (err: anyerror, info: err_mod.ErrorInfo, ctx: *const Ctx) Response;

        gpa: std.mem.Allocator,
        state: AppState,
        router: R,
        opts: Options,
        mws: std.ArrayListUnmanaged(Chn.Middleware) = .empty,
        observers: std.ArrayListUnmanaged(observe_mod.Observer) = .empty,
        fallback_handler: ?ErasedHandler = null,
        on_error: ?ErrorHandler = null,
        server: ?net.Server = null,
        shutting_down: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        /// The socket in `server`. It may only be closed while it is `.bound`, by whoever
        /// makes it `.closed`; `.accepting` means that an accept uses it right now.
        listener: std.atomic.Value(enum(u8) { none, bound, accepting, closed }) = .init(.none),
        /// Ends `acceptLoop`.
        stop: Io.Event = .unset,
        /// Calls of `requestShutdown` in progress. The serve functions wait for them
        /// before they return, because the App may be gone then. Not a lock, so that
        /// `requestShutdown` can run in a signal handler.
        shutdowns: std.atomic.Value(usize) = .init(0),
        /// HTTP/1.1 connections of the threaded backend, so that a shutdown can end
        /// those that wait for a request (`closeIdle`). Locked only to add and remove.
        conns: std.DoublyLinkedList = .{},
        conns_lock: Io.Mutex = .init,
        rid_counter: Counter = .{},
        /// Pointers to live evented workers — set by `serveEvented` before threads
        /// start, cleared before the frame returns. `requestShutdown` wakes them.
        evented_workers: std.atomic.Value(?*const []*worker_mod.Worker) = .init(null),
        /// Certificate/key pair for `serveTls` (loaded by `loadTls`); owned by
        /// the App, freed by `deinit`. Null for plain `serve`.
        tls_pair: ?tls_mod.CertKeyPair = null,

        pub fn init(gpa: std.mem.Allocator, state: AppState, opts: Options) std.mem.Allocator.Error!Self {
            return .{ .gpa = gpa, .state = state, .router = try R.init(gpa), .opts = opts };
        }

        pub fn deinit(self: *Self) void {
            self.mws.deinit(self.gpa);
            self.observers.deinit(self.gpa);
            self.router.deinit();
            if (self.tls_pair) |*p| p.deinit(self.gpa);
        }

        /// Append a middleware to the global chain. Middleware run in
        /// registration order, wrapping the matched route handler (after
        /// routing, so 404/405 short-circuit before the chain).
        pub fn use(self: *Self, mw: Chn.Middleware) std.mem.Allocator.Error!void {
            try self.mws.append(self.gpa, mw);
        }

        /// Register an observer run after every request (matched, 404, 405, or
        /// handler error) with method/path/status/duration/bytes. Multiple
        /// observers may be registered; they run in registration order.
        pub fn observe(self: *Self, obs: observe_mod.Observer) std.mem.Allocator.Error!void {
            try self.observers.append(self.gpa, obs);
        }

        /// Set the handler run for requests that match no route (a custom 404 or
        /// an SPA index fallback). Runs through the global middleware chain;
        /// applies to not-found only (not method-not-allowed). The handler must
        /// not use `Path` (an unmatched route has no captured params).
        pub fn fallback(self: *Self, comptime handler: anytype) std.mem.Allocator.Error!void {
            const Wrap = struct {
                fn call(ctx: *const Ctx) anyerror!Response {
                    return extract.callHandler(handler, ctx.*);
                }
            };
            self.fallback_handler = &Wrap.call;
        }

        /// Set a custom error renderer (e.g. to emit JSON error bodies).
        pub fn onError(self: *Self, h: ErrorHandler) void {
            self.on_error = h;
        }

        /// Register `handler` for `method` at `pattern`. The handler's signature
        /// is validated and its extractors wired at comptime here.
        pub fn route(self: *Self, method: request.Method, pattern: []const u8, comptime handler: anytype) std.mem.Allocator.Error!void {
            const Wrap = struct {
                fn call(ctx: *const Ctx) anyerror!Response {
                    return extract.callHandler(handler, ctx.*);
                }
            };
            try self.router.register(method, pattern, &Wrap.call);
        }

        /// Like `route`, but `mws` (a comptime tuple of `Middleware`) run only
        /// for this route — after the global chain, before the handler, in tuple
        /// order. The tuple is materialized into static storage (no allocation).
        pub fn routeWith(
            self: *Self,
            method: request.Method,
            pattern: []const u8,
            comptime mws: anytype,
            comptime handler: anytype,
        ) std.mem.Allocator.Error!void {
            const Wrap = struct {
                const list: [mws.len]Chn.Middleware = mws;
                fn real(ctx: *const Ctx) anyerror!Response {
                    return extract.callHandler(handler, ctx.*);
                }
                fn call(ctx: *const Ctx) anyerror!Response {
                    return Chn.run(&list, &real, ctx);
                }
            };
            try self.router.register(method, pattern, &Wrap.call);
        }

        pub fn get(self: *Self, pattern: []const u8, comptime h: anytype) !void {
            return self.route(.GET, pattern, h);
        }
        pub fn post(self: *Self, pattern: []const u8, comptime h: anytype) !void {
            return self.route(.POST, pattern, h);
        }
        pub fn put(self: *Self, pattern: []const u8, comptime h: anytype) !void {
            return self.route(.PUT, pattern, h);
        }
        pub fn delete(self: *Self, pattern: []const u8, comptime h: anytype) !void {
            return self.route(.DELETE, pattern, h);
        }

        pub fn getWith(self: *Self, pattern: []const u8, comptime mws: anytype, comptime h: anytype) !void {
            return self.routeWith(.GET, pattern, mws, h);
        }
        pub fn postWith(self: *Self, pattern: []const u8, comptime mws: anytype, comptime h: anytype) !void {
            return self.routeWith(.POST, pattern, mws, h);
        }
        pub fn putWith(self: *Self, pattern: []const u8, comptime mws: anytype, comptime h: anytype) !void {
            return self.routeWith(.PUT, pattern, mws, h);
        }
        pub fn deleteWith(self: *Self, pattern: []const u8, comptime mws: anytype, comptime h: anytype) !void {
            return self.routeWith(.DELETE, pattern, mws, h);
        }

        /// A route group: a shared comptime `prefix` and shared `group_mws` (a
        /// comptime middleware tuple) applied to every route registered through
        /// it. Created by `App.group`; nestable via `Group.group`.
        pub fn Group(comptime prefix: []const u8, comptime group_mws: anytype) type {
            return struct {
                const G = @This();
                app: *Self,

                /// Mirror of `App.route`, with this group's prefix and middleware applied.
                pub fn route(self: G, method: request.Method, comptime pattern: []const u8, comptime handler: anytype) !void {
                    return self.app.routeWith(method, prefix ++ pattern, group_mws, handler);
                }
                /// Mirror of `App.routeWith`; this group's middleware run before `mws`.
                pub fn routeWith(self: G, method: request.Method, comptime pattern: []const u8, comptime mws: anytype, comptime handler: anytype) !void {
                    return self.app.routeWith(method, prefix ++ pattern, group_mws ++ mws, handler);
                }

                pub fn get(self: G, comptime p: []const u8, comptime h: anytype) !void {
                    return self.route(.GET, p, h);
                }
                pub fn post(self: G, comptime p: []const u8, comptime h: anytype) !void {
                    return self.route(.POST, p, h);
                }
                pub fn put(self: G, comptime p: []const u8, comptime h: anytype) !void {
                    return self.route(.PUT, p, h);
                }
                pub fn delete(self: G, comptime p: []const u8, comptime h: anytype) !void {
                    return self.route(.DELETE, p, h);
                }

                pub fn getWith(self: G, comptime p: []const u8, comptime mws: anytype, comptime h: anytype) !void {
                    return self.routeWith(.GET, p, mws, h);
                }
                pub fn postWith(self: G, comptime p: []const u8, comptime mws: anytype, comptime h: anytype) !void {
                    return self.routeWith(.POST, p, mws, h);
                }
                pub fn putWith(self: G, comptime p: []const u8, comptime mws: anytype, comptime h: anytype) !void {
                    return self.routeWith(.PUT, p, mws, h);
                }
                pub fn deleteWith(self: G, comptime p: []const u8, comptime mws: anytype, comptime h: anytype) !void {
                    return self.routeWith(.DELETE, p, mws, h);
                }

                /// Nest a sub-group: prefixes concatenate, middleware tuples
                /// concatenate (outer group middleware run before inner).
                pub fn group(self: G, comptime sub: []const u8, comptime more_mws: anytype) Group(prefix ++ sub, group_mws ++ more_mws) {
                    return .{ .app = self.app };
                }
            };
        }

        /// Open a route group with a shared comptime `prefix` and shared
        /// middleware `mws` (a comptime tuple). Routes registered through the
        /// returned `Group` are registered at `prefix ++ pattern` with `mws`
        /// prepended to their chain. Pass `.{}` for a prefix-only group.
        pub fn group(self: *Self, comptime prefix: []const u8, comptime mws: anytype) Group(prefix, mws) {
            return .{ .app = self };
        }

        /// Bind and start listening. Separated from `acceptLoop` so callers can
        /// guarantee the socket is listening before driving traffic (e.g. tests
        /// that spawn the loop and then connect).
        pub fn bind(self: *Self, io: Io, addr: net.IpAddress) net.IpAddress.ListenError!void {
            var a = addr;
            self.server = try a.listen(io, .{ .reuse_address = true });
            self.listener.store(.bound, .release);
        }

        /// Accept connections until shutdown, handling each in a concurrent Group
        /// task, then drain in-flight connections. Returns when fully drained.
        /// A failed accept does not end the loop: it is logged and retried.
        /// Closes the listening socket in any case, also when canceled.
        /// Calling it again while it runs is unsupported.
        pub fn acceptLoop(self: *Self, io: Io) void {
            defer self.awaitShutdowns();
            if (self.server == null) return;
            // A listener that somebody put into `server` without `bind`.
            _ = self.listener.cmpxchgStrong(.none, .bound, .acq_rel, .acquire);
            var conn_group: Io.Group = .init;
            var sem: Io.Semaphore = .{ .permits = self.opts.max_in_flight };
            // Closing a socket does not reliably wake a thread that accepts on it; on macOS
            // it can even hang both. So a task accepts, we cancel it, and then close.
            if (io.concurrent(acceptConnections, .{ self, io, &conn_group, &sem, true })) |future| {
                var acceptor = future;
                self.stop.wait(io) catch {};
                // Already now if it does not accept: it may be busy with a request.
                self.closeListener(io);
                acceptor.cancel(io);
            } else |_| self.acceptConnections(io, &conn_group, &sem, false);
            self.closeListener(io);
            if (self.shutting_down.load(.seq_cst)) self.closeIdle(io);
            conn_group.await(io) catch {};

            // Ended without a shutdown: the App can serve again. A shutdown that comes
            // just now must not get lost, so look for one after the reset; both sides
            // use a read-modify-write, so one of them sees the other.
            if (!self.shutting_down.load(.acquire)) {
                self.server = null;
                self.listener.store(.none, .release);
                self.stop.reset();
                if (self.shutting_down.cmpxchgStrong(false, false, .acq_rel, .acquire) != null) self.stop.set(io);
            }
        }

        /// Before a connection waits for a request: with nothing of one here, it is
        /// idle (`closeIdle` may end it) until its first byte comes. False when a
        /// shutdown ends it now; a request that has come in already is still answered.
        fn mayWait(self: *Self, entry: *ConnEntry, cr: *const ConnReader, tc: ?*const tls_mod.TlsConn) bool {
            if (cr.buffered().len != 0) return true;
            if (tc) |t| if (t.hasBuffered()) return true;
            // seq_cst: see `closeIdle`.
            entry.idle.store(true, .seq_cst);
            return !self.shutting_down.load(.seq_cst) or hasInput(entry.stream);
        }

        /// End the connections that wait for a request, so that the drain does not wait
        /// out `idle_timeout_ms`. A client may have sent one just then; as with any
        /// keep-alive connection a server closes, it can send it again (RFC 9112, 9.6).
        fn closeIdle(self: *Self, io: Io) void {
            self.conns_lock.lockUncancelable(io);
            defer self.conns_lock.unlock(io);
            var it = self.conns.first;
            while (it) |n| : (it = n.next) {
                const e: *ConnEntry = @fieldParentPtr("node", n);
                // seq_cst, with the store of `shutting_down` before and the connection's
                // store and load in `handleConn`: one of the two sides sees the other.
                if (e.idle.load(.seq_cst) and !hasInput(e.stream)) e.stream.shutdown(io, .recv) catch {};
            }
        }

        /// Close the listening socket, unless an accept uses it or it is closed already.
        fn closeListener(self: *Self, io: Io) void {
            if (self.listener.cmpxchgStrong(.bound, .closed, .acq_rel, .acquire) == null) self.server.?.socket.close(io);
        }

        /// Accept until `stop` is set or this task is canceled.
        fn acceptConnections(self: *Self, io: Io, conn_group: *Io.Group, sem: *Io.Semaphore, own_task: bool) void {
            defer self.stop.set(io);
            const cap = self.opts.max_in_flight != 0;
            const tls_pair: ?*tls_mod.CertKeyPair = if (self.tls_pair) |*p| p else null;
            var warn_at: i96 = std.math.minInt(i96); // when the next warning may be logged
            while (!self.stop.isSet()) {
                if (cap) sem.wait(io) catch break; // backpressure: block at cap
                const stream = self.acceptOne(io, own_task) catch |err| {
                    if (cap) sem.post(io); // release on accept error
                    switch (err) {
                        // A shutdown, or this task was canceled.
                        error.SocketNotListening, error.Canceled => break,
                        // Only that one connection is lost.
                        error.ConnectionAborted, error.ProtocolFailure => continue,
                        // Out of fds or memory, usually: the connection stays in the
                        // backlog, so accepting again at once would spin.
                        else => {
                            const now = nowNs(io);
                            if (now >= warn_at) {
                                std.log.warn("accept: {t}, retrying every {d} ms", .{ err, accept_retry_ms });
                                warn_at = now + worker_mod.accept_warn_ms * std.time.ns_per_ms;
                            }
                            Io.sleep(io, .fromMilliseconds(accept_retry_ms), .awake) catch break;
                            continue;
                        },
                    }
                };
                // `concurrent`, not `async`: past the Io's async limit (one less
                // than the CPU count by default) `async` runs the task right here,
                // and a few idle connections would stop the server from accepting.
                // That is still the fallback when no thread is to be had.
                const args = .{ self, io, stream, if (cap) sem else null, tls_pair };
                conn_group.concurrent(io, handleConn, args) catch {
                    // A shutdown during the accept left the close to us, and the request
                    // may take long. (Read-modify-write, as in `requestShutdown`: if we do
                    // not see the shutdown, it sees that the accept is over.)
                    if (self.shutting_down.cmpxchgStrong(false, false, .acq_rel, .acquire) != null) self.closeListener(io);
                    // May run right here: the shutdown must not cancel a request.
                    const old = io.swapCancelProtection(.blocked);
                    defer _ = io.swapCancelProtection(old);
                    conn_group.async(io, handleConn, args);
                };
            }
        }

        /// Accept a connection. `error.SocketNotListening` after a shutdown.
        fn acceptOne(self: *Self, io: Io, own_task: bool) net.Server.AcceptError!net.Stream {
            if (self.listener.cmpxchgStrong(.bound, .accepting, .acq_rel, .acquire) != null) return error.SocketNotListening;
            defer self.listener.store(.bound, .release);
            const srv = &self.server.?;
            // In a task of our own a shutdown cancels us. Elsewhere we have to look for it
            // now and then; on Windows, which has no poll, only after a connection.
            if (!own_task and builtin.os.tag != .windows) while (true) {
                var fds = [1]std.posix.pollfd{.{ .fd = srv.socket.handle, .events = std.posix.POLL.IN, .revents = 0 }};
                const ready = (std.posix.poll(&fds, 100) catch 1) != 0;
                if (self.stop.isSet()) return error.SocketNotListening;
                try io.checkCancel();
                if (ready) break;
            };
            return srv.accept(io);
        }

        /// Convenience: bind then run the accept loop on the current task.
        pub fn serve(self: *Self, io: Io, addr: net.IpAddress) !void {
            try self.bind(io, addr);
            self.acceptLoop(io);
        }

        /// Serve HTTPS: HTTP/1.1 (and `wss://`) over TLS 1.3, and HTTP/2 with
        /// `Options.http2`, on the threaded backend. Loads the cert/key pair first, so a
        /// missing/unparsable file or a key that does not match the leaf
        /// certificate returns an error before the port is bound. Then binds
        /// and runs the same accept loop as `serve`. The pair is owned by the
        /// App and freed by `deinit`. If binding fails, the pair is freed and
        /// cleared again, so a later `serve` on the same App stays plaintext.
        /// Calling `serveTls` (or `serve`) again while this App is serving
        /// is unsupported.
        pub fn serveTls(self: *Self, io: Io, addr: net.IpAddress, cfg: tls_mod.Tls) !void {
            try self.bindTls(io, addr, cfg);
            self.acceptLoop(io);
        }

        /// The HTTPS counterpart of `bind`: load the cert/key pair, then bind and
        /// listen, with the same errors as `serveTls`. Call `acceptLoop` to serve.
        pub fn bindTls(self: *Self, io: Io, addr: net.IpAddress, cfg: tls_mod.Tls) !void {
            if (!build_options.tls) @compileError("zax was built with -Dtls=false: serveTls and bindTls are not available");
            try self.loadTls(io, cfg);
            errdefer if (self.tls_pair) |*p| {
                p.deinit(self.gpa);
                self.tls_pair = null;
            };
            try self.bind(io, addr);
        }

        /// Load (and validate) the TLS pair; subsequent `acceptLoop` connections
        /// use TLS.
        fn loadTls(self: *Self, io: Io, cfg: tls_mod.Tls) !void {
            const pair = try tls_mod.loadCertKeyPair(self.gpa, io, cfg);
            if (self.tls_pair) |*old| old.deinit(self.gpa);
            self.tls_pair = pair;
        }

        /// Serve HTTPS on the evented backend: `serveEvented` with TLS. Loads and
        /// checks the cert/key pair first, with the same errors as `serveTls`; the
        /// pair belongs to this call, not to the App.
        ///
        /// A handshake costs its worker CPU time during which nobody else is served,
        /// about 0.1 ms with an EC key but 2 ms with RSA-2048: prefer EC here.
        pub fn serveEventedTls(self: *Self, io: Io, addr: net.IpAddress, cfg: tls_mod.Tls, opts: EventedOptions) !void {
            if (!build_options.tls) @compileError("zax was built with -Dtls=false: serveEventedTls is not available");
            var pair = try tls_mod.loadCertKeyPair(self.gpa, io, cfg);
            defer pair.deinit(self.gpa);
            const config: tls_session.Config = .init(&pair, io, self.opts.http2);
            return self.runEvented(io, addr, opts, &config);
        }

        /// Start the evented backend (epoll on Linux, kqueue on macOS and the BSDs).
        ///
        /// Spawns `opts.workers` (0 → affinity-mask CPU count) worker threads. On Linux
        /// each owns a `SO_REUSEPORT` listen socket on `addr`, and the kernel spreads
        /// connections over them; macOS and the BSDs don't spread them, so there the
        /// workers share one socket, each taking one connection per wake-up and none
        /// while all its `max_connections` slots are in use. Blocks until all workers
        /// exit (triggered by `requestShutdown`).
        ///
        /// The `io` parameter is passed to each handler's context (it is stored
        /// in `Ctx.io`). A handler that blocks stalls its worker's entire event
        /// loop. `Files` blocks for each disk read, also while the file is sent
        /// (at most 64 KiB per read, up to 1 MiB for a text file read whole).
        pub fn serveEvented(self: *Self, io: Io, addr: net.IpAddress, opts: EventedOptions) EventedError!void {
            return self.runEvented(io, addr, opts, null);
        }

        const EventedError = error{
            EventedUnsupported,
            SystemResources,
            OutOfMemory,
            Unexpected,
        };

        fn runEvented(self: *Self, io: Io, addr: net.IpAddress, opts: EventedOptions, tls_config: ?*const tls_session.Config) EventedError!void {
            // Supported on Linux (epoll) and macOS/BSD (kqueue).
            // Unsupported on Windows and wasm — no epoll/kqueue there.
            const reactor_supported = comptime switch (builtin.os.tag) {
                .linux, .macos, .ios, .tvos, .watchos, .visionos, .maccatalyst, .driverkit, .freebsd, .dragonfly, .netbsd, .openbsd => true,
                else => false,
            };
            if (comptime !reactor_supported) return error.EventedUnsupported;

            // getCpuCount() on Linux calls sched_getaffinity(0) — already respects
            // taskset / cgroup cpuset masks, so this is never oversubscribed.
            const n_workers = if (opts.workers != 0) opts.workers else std.Thread.getCpuCount() catch 1;

            const WorkerOpts = worker_mod.WorkerOpts;
            const Worker = worker_mod.Worker;
            const Dispatcher = conn_mod.Dispatcher;

            // Bundle: lives on this frame (outlives all workers).
            // Each worker thread gets its own bundle so they can each hold
            // a copy of `io` without contention.  All bundles point to the
            // same `*App`.
            const AppIoBundle = struct {
                app: *Self,
                io: Io,
                secure: bool,
                /// R10: the dispatched request's record, held from `dispatch`
                /// until `finish` knows what was really written. One slot, no
                /// locking: only this bundle's worker thread touches it, and
                /// `Conn.step` dispatches, prepares the response and finishes
                /// without returning to the event loop, so requests never overlap.
                /// `path` and `request_id` alias the connection's read buffer and
                /// arena, neither of which is reused before `finish`.
                pending: ?observe_mod.AccessRecord = null,
            };

            const DispatchFn = struct {
                fn dispatch(ctx: *anyopaque, req: *const request.Request, arena: *std.heap.ArenaAllocator) Response {
                    const b: *AppIoBundle = @ptrCast(@alignCast(ctx));
                    // Compute request-id (zero overhead when disabled).
                    const rid: []const u8 = if (b.app.opts.request_id)
                        b.app.computeRid(req, arena.allocator())
                    else
                        "";
                    // Time the dispatch for observers; skip the clock read when no
                    // observers are registered (zero-overhead-when-none guard).
                    const t0: i96 = if (b.app.observers.items.len > 0)
                        conn_mod.monotonicNow()
                    else
                        0;
                    var resp = b.app.dispatch(b.io, req, arena, rid, b.secure);
                    // Echo request-id on the response header (mirrors threaded backend).
                    if (b.app.opts.request_id) {
                        resp = resp.withHeader(arena.allocator(), "x-request-id", rid) catch resp;
                    }
                    // R15: replace a response whose headers could split it with a
                    // 500 that closes (Conn.step honours close_connection).
                    if (!resp.headersValid()) resp = Response.invalidHeaders();
                    if (b.app.observers.items.len > 0) {
                        const dur: u64 = @intCast(@max(@as(i96, 0), conn_mod.monotonicNow() - t0));
                        b.pending = .{
                            .method = req.method,
                            .path = req.path,
                            .status = undefined, // set by `finish`
                            .duration_ns = dur,
                            .bytes = undefined, // set by `finish`
                            .request_id = rid,
                        };
                    }
                    return resp;
                }

                /// R10: run the observers with the status and body byte count the
                /// client is sent (a 500 when `Conn` had to replace the response).
                fn finish(ctx: *anyopaque, status: response.Status, bytes: usize) void {
                    const b: *AppIoBundle = @ptrCast(@alignCast(ctx));
                    var rec = b.pending orelse return; // no observers
                    b.pending = null;
                    rec.status = status.code();
                    rec.bytes = bytes;
                    for (b.app.observers.items) |obs| obs.func(obs.context, rec);
                }
            };

            // Allocate worker storage on this frame.
            // We use a single heap allocation for the slice of Workers (they are
            // too large for the stack) — freed before we return.
            const workers_slice = try self.gpa.alloc(Worker, n_workers);
            defer self.gpa.free(workers_slice);

            const bundles = try self.gpa.alloc(AppIoBundle, n_workers);
            defer self.gpa.free(bundles);

            const worker_ptrs = try self.gpa.alloc(*Worker, n_workers);
            defer self.gpa.free(worker_ptrs);

            const threads = try self.gpa.alloc(std.Thread, n_workers);
            defer self.gpa.free(threads);

            const worker_opts = WorkerOpts{
                .max_connections = opts.max_connections,
                .read_buffer_size = self.opts.read_buffer_size,
                .write_buffer_size = @max(self.opts.write_buffer_size, min_write_buffer_size),
                .keep_alive = self.opts.keep_alive,
                .max_keep_alive_requests = self.opts.max_keep_alive_requests,
                .max_body_size = self.opts.max_body_size,
                .read_timeout_ms = self.opts.read_timeout_ms,
                .idle_timeout_ms = self.opts.idle_timeout_ms,
                .tcp_nodelay = self.opts.tcp_nodelay,
                .stream_repoll_ms = opts.stream_repoll_ms,
                .stream_idle_timeout_ms = opts.stream_idle_timeout_ms,
                .ws_max_message_size = self.opts.ws_max_message_size,
                .tls = tls_config,
                .http2 = if (!self.opts.http2) null else .{
                    .session = self.http2Config(),
                    .idle_ns = @as(i96, self.opts.idle_timeout_ms) * std.time.ns_per_ms,
                    .write_len = @max(self.opts.write_buffer_size, min_write_buffer_size),
                    .repoll_ns = @as(i96, opts.stream_repoll_ms) * std.time.ns_per_ms,
                    .stream_idle_ns = @as(i96, opts.stream_idle_timeout_ms) * std.time.ns_per_ms,
                },
            };

            // Init workers.  Track counts separately so the single cleanup path
            // below can handle both init and spawn failures without double-deinit.
            var inited: usize = 0;
            var spawned: usize = 0;
            var spawn_err: ?anyerror = null;

            for (0..n_workers) |i| {
                bundles[i] = AppIoBundle{ .app = self, .io = io, .secure = tls_config != null };
                const disp = Dispatcher{
                    .ctx = @ptrCast(&bundles[i]),
                    .dispatchFn = DispatchFn.dispatch,
                    .finishFn = DispatchFn.finish,
                };
                // Linux spreads connections over SO_REUSEPORT sockets, one per
                // worker. Other systems give them all to one of those sockets,
                // so there the workers share the first worker's socket.
                const share = builtin.os.tag != .linux and i > 0;
                workers_slice[i] = (if (share) Worker.initShared(
                    self.gpa,
                    disp,
                    worker_opts,
                    addr,
                    &self.shutting_down,
                    workers_slice[0].listen_fd,
                ) else Worker.init(
                    self.gpa,
                    disp,
                    worker_opts,
                    addr,
                    &self.shutting_down,
                )) catch |e| {
                    spawn_err = e;
                    break;
                };
                if (share) workers_slice[0].shared_listen = true;
                worker_ptrs[i] = &workers_slice[i];
                inited += 1;
            }

            // Linux: a full worker may close its socket while others listen.
            var listeners = std.atomic.Value(u32).init(@intCast(n_workers));
            if (builtin.os.tag == .linux and n_workers > 1 and spawn_err == null)
                for (workers_slice) |*w| {
                    w.listeners = &listeners;
                };

            if (spawn_err == null) {
                // Register worker pointers BEFORE spawning threads so
                // requestShutdown can safely wake them.
                self.evented_workers.store(&worker_ptrs, .seq_cst);

                // Spawn threads.
                for (0..n_workers) |i| {
                    threads[i] = std.Thread.spawn(.{}, Worker.run, .{&workers_slice[i]}) catch |e| {
                        spawn_err = e;
                        break;
                    };
                    spawned += 1;
                }
            }

            if (spawn_err) |e| {
                // Single cleanup path for both init-failure and spawn-failure.
                // Order: signal shutdown → wake+join live threads → clear
                // evented_workers → deinit each initialised worker exactly once.
                self.shutting_down.store(true, .release);
                for (0..spawned) |j| {
                    workers_slice[j].wake();
                    threads[j].join();
                }
                self.forgetEventedWorkers();
                for (0..inited) |j| workers_slice[j].deinit();
                return switch (@as(anyerror, e)) {
                    error.OutOfMemory => error.OutOfMemory,
                    else => error.SystemResources,
                };
            }

            // Join all threads.
            for (0..n_workers) |i| threads[i].join();

            // Before the workers go: requestShutdown may be about to wake them.
            self.forgetEventedWorkers();

            // Deinit workers exactly once on the normal path.
            for (0..n_workers) |i| workers_slice[i].deinit();

            if (comptime build_options.trace_latency) global_trace.dump();
        }

        /// Returns once no `requestShutdown` uses the workers any more.
        fn forgetEventedWorkers(self: *Self) void {
            self.evented_workers.store(null, .seq_cst);
            self.awaitShutdowns();
        }

        fn awaitShutdowns(self: *Self) void {
            while (self.shutdowns.load(.seq_cst) != 0) std.Thread.yield() catch {};
        }

        /// Request a graceful shutdown: `acceptLoop` stops accepting, closes the
        /// listening socket (just after this returns) and drains. Safe to call from
        /// another task, and more than once. A SIGINT/SIGTERM handler would simply
        /// call this.
        pub fn requestShutdown(self: *Self, io: Io) void {
            _ = self.shutdowns.fetchAdd(1, .seq_cst);
            defer _ = self.shutdowns.fetchSub(1, .seq_cst);
            _ = self.shutting_down.swap(true, .acq_rel);
            // If an accept uses the socket, the close is up to `acceptLoop`: here it would
            // mean an invalid fd for the accept, or a hang of both on macOS.
            self.closeListener(io);
            // Wake all evented workers so they break out of epoll_wait.
            if (self.evented_workers.load(.seq_cst)) |ws| for (ws.*) |w| w.wake();
            if (comptime build_options.trace_latency) global_trace.dump();
            self.stop.set(io);
        }

        /// Serve a connection: a keep-alive loop of request/response cycles over
        /// one stream. Read/write buffers and the request arena persist for the
        /// whole connection; the arena is reset (capacity retained) each request.
        fn handleConn(self: *Self, io: Io, stream_in: net.Stream, sem: ?*Io.Semaphore, tls_pair: ?*tls_mod.CertKeyPair) void {
            defer if (sem) |s| s.post(io);
            var stream = stream_in;
            defer stream.close(io);
            // disable Nagle (opt-out): small responses go out immediately
            if (self.opts.tcp_nodelay) setNoDelay(stream.socket.handle);

            // Known to `closeIdle` from here on; removed before the socket closes.
            var entry: ConnEntry = .{ .stream = stream };
            self.conns_lock.lockUncancelable(io);
            self.conns.append(&entry.node);
            self.conns_lock.unlock(io);
            defer {
                self.conns_lock.lockUncancelable(io);
                self.conns.remove(&entry.node);
                self.conns_lock.unlock(io);
            }

            const read_buf = self.gpa.alloc(u8, self.opts.read_buffer_size) catch return;
            defer self.gpa.free(read_buf);
            const write_buf = self.gpa.alloc(u8, @max(self.opts.write_buffer_size, min_write_buffer_size)) catch return;
            defer self.gpa.free(write_buf);

            var arena = std.heap.ArenaAllocator.init(self.gpa);
            defer arena.deinit();
            // What the current request left to do; its nodes live in the arena.
            var cleanup: Cleanup = .{};
            defer cleanup.run();

            var cr = ConnReader{ .src = .{ .plain = stream.socket }, .io = io, .buf = read_buf, .idle = &entry.idle };
            // A client that stops reading is cut off after `read_timeout_ms`.
            var sw = sock_writer.SockWriter.init(io, stream, write_buf, self.opts.read_timeout_ms);
            var w: *Io.Writer = &sw.interface;

            // Native TLS (serveTls): handshake under one absolute deadline, then
            // every read goes through the TlsConn and every write through its
            // plaintext writer (which reuses write_buf). TLS buffers are
            // allocated only for TLS connections. `tc` is never moved after
            // the handshake (tls.Connection holds pointers into it).
            var tls_in: []u8 = &.{};
            defer if (tls_in.len != 0) self.gpa.free(tls_in);
            var tls_out: []u8 = &.{};
            defer if (tls_out.len != 0) self.gpa.free(tls_out);
            var tc: tls_mod.TlsConn = undefined;
            var secure = false;
            // Set once lingerClose has already sent close_notify.
            var tls_closed = false;
            // Runs before the buffer frees and `stream.close` above (LIFO):
            // best-effort close_notify, then the socket closes.
            defer if (secure and !tls_closed) tc.close();
            if (tls_pair) |pair| {
                tls_in = self.gpa.alloc(u8, tls_mod.input_buffer_len) catch return;
                tls_out = self.gpa.alloc(u8, tls_mod.output_buffer_len) catch return;
                tc = tls_mod.TlsConn.init(io, stream, tls_in, tls_out, write_buf, self.opts.read_timeout_ms);
                tc.watchIdle(&entry.idle);
                if (!self.mayWait(&entry, &cr, null)) return;
                const hs_deadline = tls_mod.handshakeTimeout(self.opts.read_timeout_ms, self.opts.idle_timeout_ms).toDeadline(io);
                // Failed/timed-out handshake: close silently (no HTTP bytes, no observers).
                tc.handshake(io, pair, hs_deadline, self.opts.http2) catch return;
                secure = true;
                cr.src = .{ .tls = &tc };
                w = tc.writer();
            }

            const read_to = msTimeout(self.opts.read_timeout_ms);
            const idle_to = msTimeout(self.opts.idle_timeout_ms);

            // R3: one formatted Date per second per connection.
            var date_cache: response.DateCache = .{};

            // R6: set when the loop ends with a close that may leave client
            // input unread; lingerClose then runs before the deferred closes.
            var linger = false;
            defer if (linger) {
                tls_closed = secure;
                lingerClose(io, stream, if (secure) &tc else null);
            };

            // Set when the first request began before its loop turn.
            var first_deadline: ?Io.Timeout = null;
            if (self.opts.http2) {
                const offered = if (secure) std.mem.eql(u8, tc.alpn() orelse "", "h2") else true;
                if (offered and !self.mayWait(&entry, &cr, if (secure) &tc else null)) return;
                if (offered and (readPreface(&cr, &first_deadline, read_to, idle_to) catch return)) {
                    tls_closed = self.serveHttp2(io, stream, &cr, w, if (secure) &tc else null);
                    return;
                }
                // Over TLS the client chose HTTP/2 and must speak it.
                if (offered and secure) return;
            }

            var served: usize = 0;
            while (true) {
                cleanup.run();
                _ = arena.reset(.retain_capacity);
                cr.compact(); // request boundary: move pipelined leftover to front (start=0)

                // Phase-timer stamps — comptime-elided when trace_latency is off.
                const t_loop: i96 = if (comptime build_options.trace_latency) nowNs(io) else 0;

                // R16: one absolute deadline for this request's head and body,
                // armed by readHead when the request's first byte is buffered.
                var req_deadline: ?Io.Timeout = first_deadline;
                first_deadline = null;
                var hs: [request.max_headers]Header = undefined;
                if (!self.mayWait(&entry, &cr, if (secure) &tc else null)) break;
                var parsed = readHead(&cr, &hs, &req_deadline, read_to, idle_to) catch |e| {
                    terminalResponse(io, w, e, dateNow(io, &date_cache));
                    linger = e != error.Closed; // every terminal error response
                    break;
                };

                const t_head: i96 = if (comptime build_options.trace_latency) nowNs(io) else 0;

                readBody(&cr, w, &parsed, self.opts.max_body_size, req_deadline.?) catch |e| {
                    terminalResponse(io, w, e, dateNow(io, &date_cache));
                    linger = e != error.Closed; // every terminal error response
                    break;
                };
                const consumed = parsed.head_len + parsed.body_consumed;

                const t_body: i96 = if (comptime build_options.trace_latency) nowNs(io) else 0;

                var persistent = self.opts.keep_alive and
                    parsed.request.isPersistent() and
                    (served + 1) < self.opts.max_keep_alive_requests;

                const rid: []const u8 = if (self.opts.request_id) self.computeRid(&parsed.request, arena.allocator()) else "";

                const t0: i96 = if (self.observers.items.len > 0) nowNs(io) else 0;
                parsed.request.cleanup = &cleanup;
                var resp = self.dispatch(io, &parsed.request, &arena, rid, secure);

                const t_disp: i96 = if (comptime build_options.trace_latency) nowNs(io) else 0;

                if (resp.upgrade) |up| {
                    // Write the 101 handshake by hand (the generic Response writer
                    // would emit content-length: 0 and connection: close).
                    w.writeAll("HTTP/1.1 101 Switching Protocols\r\n") catch break;
                    w.writeAll("Upgrade: websocket\r\n") catch break;
                    w.writeAll("Connection: Upgrade\r\n") catch break;
                    w.writeAll("Sec-WebSocket-Accept: ") catch break;
                    w.writeAll(&up.accept) catch break;
                    w.writeAll("\r\n\r\n") catch break;
                    w.flush() catch break;

                    // Threaded WsConn: send = blocking writeFrame+flush; close = flag.
                    const ThreadedSink = struct {
                        writer: *std.Io.Writer,
                        closed: bool = false,
                        const vt = ws_mod.WsConn.VTable{ .send = sendFn, .close = closeFn };
                        fn sendFn(ctx: *anyopaque, opcode: ws_mod.Opcode, payload: []const u8) ws_mod.SendError!void {
                            const s: *@This() = @ptrCast(@alignCast(ctx));
                            // Nothing more gets through: end the connection.
                            errdefer s.closed = true;
                            ws_mod.writeFrame(s.writer, opcode, payload) catch return error.WriteFailed;
                            s.writer.flush() catch return error.WriteFailed;
                        }
                        fn closeFn(ctx: *anyopaque) void {
                            const s: *@This() = @ptrCast(@alignCast(ctx));
                            s.closed = true;
                        }
                    };
                    var sink = ThreadedSink{ .writer = w };
                    var conn = ws_mod.WsConn{ .ctx = &sink, .vtable = &ThreadedSink.vt, .state_ptr = up.state_ptr, .arena = arena.allocator() };

                    // Record the upgrade request (status 101) now: the request completes
                    // at the handshake, so duration_ns covers handshake-to-takeover only,
                    // not the long-lived WebSocket session that follows. Before the compact below,
                    // which overwrites the request that path and request_id point into.
                    if (self.observers.items.len > 0) {
                        const dur: u64 = @intCast(@max(@as(i96, 0), nowNs(io) - t0));
                        const rec = observe_mod.AccessRecord{
                            .method = parsed.request.method,
                            .path = parsed.request.path,
                            // What was sent; middleware may have changed resp.status.
                            .status = response.Status.switching_protocols.code(),
                            .duration_ns = dur,
                            .bytes = 0,
                            .request_id = rid,
                        };
                        for (self.observers.items) |obs| obs.func(obs.context, rec);
                    }

                    // Seed the frame buffer with any pipelined post-handshake bytes.
                    cr.consume(consumed);
                    cr.compact();
                    var start: usize = 0;
                    var end: usize = cr.buffered().len;

                    var reasm = ws_mod.Reassembler{ .arena = arena.allocator(), .max_message_size = self.opts.ws_max_message_size };
                    if (up.handler.on_open) |f| f(&conn);

                    // Framework-driven read loop: read -> pump -> on_message.
                    while (!sink.closed) {
                        const pr = ws_mod.pump(read_buf, &start, &end, &conn, up.handler, &reasm);
                        if (pr == .closed) break;
                        if (sink.closed) break;
                        // ws.pump compacts leftover to the front (start := 0), so a full
                        // buffer here means a single incomplete frame exceeds read_buf -> stop.
                        if (end == read_buf.len) break; // frame larger than buffer -> stop
                        // Blocking read more bytes into read_buf[end..].
                        // Through ConnReader so wss:// reads are decrypted; error/EOF -> stop.
                        end += cr.recvInto(read_buf[end..], idle_to) catch break;
                    }
                    if (up.handler.on_close) |f| f(&conn);
                    break; // -> defer stream.close
                }

                if (self.opts.request_id) {
                    resp = resp.withHeader(arena.allocator(), "x-request-id", rid) catch resp;
                }
                // R15: never write a head that could split the response (CR/LF
                // in a header). Checked on the final response, before writing
                // and before observers; the 500 has no streamer and closes.
                if (!resp.headersValid()) resp = Response.invalidHeaders();
                persistent = persistent and !resp.close_connection;
                // A shutdown: this is the connection's last answer (`connection: close`),
                // unless another complete request is buffered behind it, which is answered too.
                if (self.shutting_down.load(.acquire))
                    persistent = persistent and conn_mod.requestComplete(cr.buffered()[consumed..], cr.buf.len, self.opts.max_body_size, arena.allocator());
                // R1: the single framing decision; it also settles persistence
                // (a close-delimited stream ends the connection).
                const p = response.plan(resp, parsed.request.method, parsed.request.version_minor, persistent);
                persistent = p.keep_alive;
                resp.keep_alive = p.keep_alive;
                if (!writeResponse(w, resp, p, dateNow(io, &date_cache), io, arena.allocator(), self.opts.stream_repoll_ms, self.opts.stream_idle_timeout_ms)) break;

                if (comptime build_options.trace_latency) {
                    const t_write = nowNs(io);
                    const seg_head: i64 = @intCast(@max(@as(i96, 0), t_head - t_loop));
                    const seg_body: i64 = @intCast(@max(@as(i96, 0), t_body - t_head));
                    const seg_disp: i64 = @intCast(@max(@as(i96, 0), t_disp - t_body));
                    const seg_write: i64 = @intCast(@max(@as(i96, 0), t_write - t_disp));
                    global_trace.recordRequest(seg_head, seg_body, seg_disp, seg_write);
                }

                if (self.observers.items.len > 0) {
                    const dur: u64 = @intCast(@max(@as(i96, 0), nowNs(io) - t0));
                    const rec = observe_mod.AccessRecord{
                        .method = parsed.request.method,
                        .path = parsed.request.path,
                        .status = resp.status.code(),
                        .duration_ns = dur,
                        // R10: 0 when no body bytes were written (1xx/204/304, HEAD).
                        .bytes = if (response.writesBody(resp.status, parsed.request.method)) std.math.lossyCast(usize, resp.bodyLen()) else 0,
                        .request_id = rid,
                    };
                    for (self.observers.items) |obs| obs.func(obs.context, rec);
                }

                cr.consume(consumed);
                served += 1;
                if (!persistent) {
                    // R6: a close_connection response always lingers; any other
                    // server-initiated close only when input is already buffered
                    // past this request.
                    linger = resp.close_connection or cr.buffered().len > 0;
                    break;
                }
            }
        }

        const Http2 = struct { app: *Self, secure: bool };

        fn http2Config(self: *const Self) h2.Config {
            const limit = self.opts.read_buffer_size;
            return .{
                .max_streams = @max(1, self.opts.http2_max_concurrent_requests),
                .max_header_list = limit,
                .max_body = if (self.opts.max_body_size == 0) limit else @min(self.opts.max_body_size, limit),
                .timeout_ns = @as(i96, self.opts.read_timeout_ms) * std.time.ns_per_ms,
            };
        }

        /// Serve a connection whose HTTP/2 preface was read. Returns whether
        /// `tc` got its close_notify.
        fn serveHttp2(self: *Self, io: Io, stream: net.Stream, cr: *ConnReader, w: *Io.Writer, tc: ?*tls_mod.TlsConn) bool {
            const buf = self.gpa.alloc(u8, @max(h2.read_buffer_len, cr.buffered().len)) catch return false;
            defer self.gpa.free(buf);
            const buffered = cr.buffered().len;
            @memcpy(buf[0..buffered], cr.buffered());

            const config = self.http2Config();
            var ctx = Http2{ .app = self, .secure = tc != null };
            var conn = h2.Conn{
                .io = io,
                .opts = .{ .session = config, .idle_ns = @as(i96, self.opts.idle_timeout_ms) * std.time.ns_per_ms, .stop = &self.shutting_down },
                .stream = stream,
                .w = w,
                .handler = &http2Request,
                .ctx = &ctx,
                .session = h2.Session.init(self.gpa, config) catch return false,
            };
            // Requests may outlive the connection; the client need not wait for them.
            defer conn.finish();
            switch (conn.run(cr, buf, buffered)) {
                .linger => if (tc == null or tc.?.canClose(h2.Conn.drain_ms)) lingerClose(io, stream, tc),
                .dead => {},
            }
            stream.shutdown(io, .both) catch {};
            return true;
        }

        /// The HTTP/2 counterpart of one turn of `handleConn`'s loop.
        fn http2Request(ctx: *anyopaque, conn: *h2.Conn, st: *h2.Stream) void {
            const c: *const Http2 = @ptrCast(@alignCast(ctx));
            const self = c.app;
            const io = conn.io;
            const req = &st.request;
            const arena = st.arena.allocator();
            const rid: []const u8 = if (self.opts.request_id) self.computeRid(req, arena) else "";
            const t0: i96 = if (self.observers.items.len > 0) nowNs(io) else 0;
            var resp = self.dispatch(io, req, &st.arena, rid, c.secure);
            if (self.opts.request_id) resp = resp.withHeader(arena, "x-request-id", rid) catch resp;
            // An upgrade cannot come from the extractor: HTTP/2 has no `Upgrade`.
            if (resp.upgrade != null or !resp.headersValid()) resp = Response.invalidHeaders();

            const p = response.plan(resp, req.method, 1, true);
            var date: response.DateCache = .{};
            // Returning early cuts the response off with a reset.
            const head = h2.encodeHead(arena, resp, p, dateNow(io, &date)) catch return;
            if (p.run_producer) {
                conn.send(st, .{ .head = head }) catch return;
                var buf: [4096]u8 = undefined;
                var body = h2.BodyWriter.init(conn, st, &buf);
                if (!writeBody(&body.interface, resp, false, io, arena, self.opts.stream_repoll_ms, self.opts.stream_idle_timeout_ms)) return;
                conn.send(st, .{ .end = true }) catch return;
            } else conn.send(st, .{ .head = head, .data = if (p.write_body) resp.body else "", .end = true }) catch return;

            if (self.observers.items.len > 0) {
                const rec = observe_mod.AccessRecord{
                    .method = req.method,
                    .path = req.path,
                    .status = resp.status.code(),
                    .duration_ns = @intCast(@max(@as(i96, 0), nowNs(io) - t0)),
                    .bytes = if (response.writesBody(resp.status, req.method)) std.math.lossyCast(usize, resp.bodyLen()) else 0,
                    .request_id = rid,
                };
                for (self.observers.items) |obs| obs.func(obs.context, rec);
            }
        }

        /// Route one already-read request and run its handler. Every failure
        /// path maps to an HTTP status rather than propagating.
        fn makeCtx(self: *Self, io: Io, req: *const request.Request, params: []const Param, arena: *std.heap.ArenaAllocator, request_id: []const u8, secure: bool) Ctx {
            return .{
                .req = req,
                .params = params,
                .state = self.state,
                .arena = arena.allocator(),
                .io = io,
                .trust_forwarded = self.opts.trust_forwarded,
                .request_id = request_id,
                .secure = secure,
            };
        }

        /// Resolve the request id: reuse a valid incoming `X-Request-Id`, else
        /// generate a monotonic 16-hex-digit id into `arena`. Falls back to "" if
        /// allocation fails (the header echo simply omits a value).
        pub fn computeRid(self: *Self, req: *const request.Request, arena: std.mem.Allocator) []const u8 {
            if (req.header("x-request-id")) |h| {
                if (validRid(h)) return h;
            }
            const n = self.rid_counter.add(1);
            return std.fmt.allocPrint(arena, "{x:0>16}", .{n}) catch "";
        }

        /// Classify an error and render it, using the app's on_error hook if set.
        fn renderError(self: *Self, e: anyerror, ctx: *const Ctx) Response {
            const info = err_mod.classify(e);
            const resp: Response = if (self.on_error) |h| h(e, info, ctx) else .{ .status = info.status, .body = info.reason };
            if (e == error.NotWebSocketUpgrade and resp.status == .upgrade_required) return offerWebSocket(resp, ctx.arena);
            return resp;
        }

        /// The answer to an OPTIONS request no route handles, as the terminal of
        /// the global middleware chain: 204 with `ctx.auto_allow`, if set.
        fn autoOptions(ctx: *const Ctx) anyerror!Response {
            const resp = Response.fromStatus(.no_content);
            const allow = ctx.auto_allow orelse return resp;
            return resp.withHeader(ctx.arena, "allow", allow) catch resp;
        }

        fn dispatch(self: *Self, io: Io, req: *const request.Request, arena: *std.heap.ArenaAllocator, request_id: []const u8, secure: bool) Response {
            // `OPTIONS *` is about the server, not a path (RFC 9110 §9.3.7).
            if (req.method == .OPTIONS and std.mem.eql(u8, req.path, "*")) {
                const ctx = self.makeCtx(io, req, &.{}, arena, request_id, secure);
                return Chn.run(self.mws.items, &autoOptions, &ctx) catch |e| self.renderError(e, &ctx);
            }

            var params_buf: [max_params]Param = undefined;
            const outcome = self.router.match(req.method, req.path, &params_buf) catch {
                const ctx = self.makeCtx(io, req, &.{}, arena, request_id, secure);
                return self.renderError(err_mod.Error.BadRequest, &ctx);
            };

            switch (outcome) {
                .not_found => {
                    const ctx = self.makeCtx(io, req, &.{}, arena, request_id, secure);
                    if (self.fallback_handler) |fb|
                        return Chn.run(self.mws.items, fb, &ctx) catch |e| self.renderError(e, &ctx);
                    return self.renderError(err_mod.Error.NotFound, &ctx);
                },
                .method_not_allowed => |allowed| {
                    var ctx = self.makeCtx(io, req, &.{}, arena, request_id, secure);
                    const allow: ?[]const u8 = allowHeader(ctx.arena, allowed) catch null;
                    if (req.method == .OPTIONS) {
                        // The global chain runs, so a CORS middleware can answer a
                        // preflight before the terminal does.
                        ctx.auto_allow = allow;
                        return Chn.run(self.mws.items, &autoOptions, &ctx) catch |e| self.renderError(e, &ctx);
                    }
                    const resp = self.renderError(err_mod.Error.MethodNotAllowed, &ctx);
                    return resp.withHeader(ctx.arena, "allow", allow orelse return resp) catch resp;
                },
                .found => |f| {
                    const ctx = self.makeCtx(io, req, f.params, arena, request_id, secure);
                    return Chn.run(self.mws.items, f.handler, &ctx) catch |e| self.renderError(e, &ctx);
                },
            }
        }
    };
}

/// Write and flush a response as `p` (from `response.plan`) dictates: the head
/// via `writeHeadPlanned` (with `date`), then the buffered body when
/// `p.write_body`, or the producer's output (chunk-framed when `p.mode ==
/// .chunked`) when `p.run_producer`. Returns false on a write error (caller
/// closes).
fn writeResponse(w: *Io.Writer, resp: Response, p: response.Plan, date: []const u8, io: Io, arena: std.mem.Allocator, repoll_ms: u32, idle_ms: u32) bool {
    resp.writeHeadPlanned(w, p, date) catch return false;
    const chunked = p.mode == .chunked;
    if (!p.run_producer) {
        if (p.write_body) w.writeAll(resp.body) catch return false;
        w.flush() catch return false;
        return true;
    }
    return writeBody(w, resp, chunked, io, arena, repoll_ms, idle_ms);
}

/// Run the producer of `resp` and write what it makes, chunk-framed if `chunked`.
/// Returns false when the body was cut off.
fn writeBody(w: *Io.Writer, resp: Response, chunked: bool, io: Io, arena: std.mem.Allocator, repoll_ms: u32, idle_ms: u32) bool {
    // Pull-streamed response: loop next(buf) writing chunks to the blocking writer.
    if (resp.pull_streamer) |ps| {
        var small_buf: [4096]u8 = undefined;
        var chunk_buf: []u8 = &small_buf;
        var left: u64 = std.math.maxInt(u64);
        if (ps.length) |n| {
            left = n;
            const size: usize = @intCast(@min(n, response.PullStreamer.sized_chunk));
            if (size > small_buf.len) chunk_buf = arena.alloc(u8, size) catch &small_buf;
        }
        var last_produce: i96 = nowNs(io); // idle window starts at stream start
        while (left != 0) {
            const pulled = ps.next(chunk_buf[0..@intCast(@min(chunk_buf.len, left))]);
            switch (pulled) {
                .chunk => |n| {
                    if (n == 0) {
                        // Whole-stream idle cap: no data for too long → hard close (truncate).
                        if (idle_ms != 0 and nowNs(io) - last_produce > @as(i96, idle_ms) * 1_000_000) {
                            w.flush() catch {}; // push head bytes to client before truncating
                            return false; // caller closes; NO terminator
                        }
                        // What was produced must not wait for more to come.
                        w.flush() catch return false;
                        if (repoll_ms != 0)
                            Io.sleep(io, Io.Duration.fromMilliseconds(repoll_ms), .awake) catch {};
                        continue;
                    }
                    last_produce = nowNs(io); // real data resets the idle window
                    if (chunked) {
                        chunked_mod.writeChunk(w, chunk_buf[0..n]) catch return false;
                    } else {
                        w.writeAll(chunk_buf[0..n]) catch return false;
                    }
                    if (ps.length != null) left -= n;
                },
                .done, .err => {
                    if (ps.length != null) {
                        // Fewer bytes than announced: the client gets what there
                        // is, and only closing tells it that the rest is missing.
                        w.flush() catch {};
                        return false;
                    }
                    if (pulled == .err) return false;
                    break;
                },
            }
        }
        if (chunked) chunked_mod.writeTerminator(w) catch return false;
        w.flush() catch return false;
        return true;
    }
    // Push-streamed response: func writes directly to the connection writer.
    if (resp.streamer) |s| {
        if (chunked) {
            var cw_buf: [4096]u8 = undefined;
            var cw = chunked_mod.ChunkedWriter.init(w, &cw_buf);
            s.func(s.context, cw.writer()) catch return false;
            cw.finish() catch return false;
        } else {
            s.func(s.context, w) catch return false;
        }
    }
    w.flush() catch return false;
    return true;
}

/// R6 lingering-close limits (fixed; no setting turns them off).
pub const linger_timeout_ms: u32 = 2000;
pub const linger_max_bytes: usize = 65536;

/// R6: half-close, then discard client input until EOF, `linger_timeout_ms`
/// after the shutdown, or `linger_max_bytes` — so unread input does not turn
/// the close into a reset that destroys the response in flight. Over TLS
/// `close_notify` goes first; the discarded bytes are read from the raw
/// socket (never decrypted). The caller's deferred close then closes.
fn lingerClose(io: Io, stream: net.Stream, tc: ?*tls_mod.TlsConn) void {
    if (tc) |t| t.close();
    stream.shutdown(io, .send) catch return;
    const deadline = msTimeout(linger_timeout_ms).toDeadline(io);
    var discard: [4096]u8 = undefined;
    var total: usize = 0;
    while (total < linger_max_bytes) {
        const msg = stream.socket.receiveTimeout(io, &discard, deadline) catch return;
        if (msg.data.len == 0) return;
        total += msg.data.len;
    }
}

/// R3: the current IMF-fixdate from the realtime clock, formatted at most
/// once per second into `dc`.
fn dateNow(io: Io, dc: *response.DateCache) []const u8 {
    return dc.get(Io.Timestamp.now(io, .real).toSeconds());
}

/// Whether `s` is a safe request-id to echo verbatim: non-empty, ≤128 chars, and
/// limited to `[A-Za-z0-9._-]` (no whitespace, CR/LF, or header-injection bytes).
fn validRid(s: []const u8) bool {
    if (s.len == 0 or s.len > 128) return false;
    for (s) |c| {
        const ok = (c >= 'A' and c <= 'Z') or
            (c >= 'a' and c <= 'z') or
            (c >= '0' and c <= '9') or
            c == '.' or c == '_' or c == '-';
        if (!ok) return false;
    }
    return true;
}

/// Add the headers a 426 must carry (RFC 9110 §15.5.22, §7.8): `upgrade`, and
/// `connection: Upgrade` beside the server's own `connection` line. Unchanged when
/// the response names its own `upgrade` or allocation fails.
fn offerWebSocket(resp: Response, arena: std.mem.Allocator) Response {
    for (resp.headers) |h| if (std.ascii.eqlIgnoreCase(h.name, "upgrade")) return resp;
    const r = resp.withHeader(arena, "upgrade", "websocket") catch return resp;
    return r.withHeader(arena, "connection", "Upgrade") catch resp;
}

/// Build a comma-separated `Allow` header value from a method set, into `arena`.
fn allowHeader(arena: std.mem.Allocator, allowed: router.MethodSet) error{OutOfMemory}![]const u8 {
    var list: std.ArrayListUnmanaged(u8) = .empty;
    var it = allowed.iterator();
    var first = true;
    while (it.next()) |m| {
        if (!first) try list.appendSlice(arena, ", ");
        try list.appendSlice(arena, @tagName(m));
        first = false;
    }
    return list.items;
}

/// Whether bytes wait on the socket; true where that cannot be told (Windows).
fn hasInput(stream: net.Stream) bool {
    if (builtin.os.tag == .windows) return true;
    var fds = [1]std.posix.pollfd{.{ .fd = stream.socket.handle, .events = std.posix.POLL.IN, .revents = 0 }};
    return (std.posix.poll(&fds, 0) catch return true) != 0;
}

/// A threaded HTTP/1.1 connection, in `App.conns`.
const ConnEntry = struct {
    node: std.DoublyLinkedList.Node = .{},
    stream: net.Stream,
    /// Waiting for a request of which nothing has come yet.
    idle: std.atomic.Value(bool) = .init(false),
};

/// Build an Io.Timeout from milliseconds; 0 means no timeout (blocking).
fn msTimeout(ms_val: u32) Io.Timeout {
    if (ms_val == 0) return .none;
    return .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(@intCast(ms_val)), .clock = .awake } };
}

/// Disable Nagle's algorithm on a connection socket so a small response is sent
/// immediately rather than held waiting for an ACK the peer may delay (~40 ms).
/// Standard for HTTP servers. Best-effort: a socket-option failure must never
/// break the connection.
///
/// The raw call, not `std.posix.setsockopt`: that one treats EINVAL as
/// `unreachable`, and macOS returns EINVAL when the peer has already reset the
/// connection, so any client could crash the process.
///
/// Not on Windows: there std's sockets are AFD handles, which Winsock's
/// `setsockopt` does not take, and std has no public call for the option.
fn setNoDelay(handle: net.Socket.Handle) void {
    const one: c_int = 1;
    if (builtin.os.tag == .windows) {
        return;
    } else if (builtin.os.tag == .linux) {
        _ = std.os.linux.setsockopt(
            handle,
            std.posix.IPPROTO.TCP,
            @intCast(std.posix.TCP.NODELAY),
            @ptrCast(&one),
            @sizeOf(c_int),
        );
    } else {
        _ = std.c.setsockopt(
            handle,
            std.posix.IPPROTO.TCP,
            std.posix.TCP.NODELAY,
            &one,
            @sizeOf(c_int),
        );
    }
}

/// Arm a generous `SO_RCVTIMEO` on a TEST client socket so a server that never
/// responds surfaces as a bounded error instead of an infinite `recv` hang.
/// The full suite finishes in seconds, so a 30 s ceiling only ever fires on a
/// genuine stall (e.g. a CI-runner-specific deadlock) — turning a 6-hour CI
/// hang into a fast, named test failure. Best-effort; test-only.
fn armRecvTimeout(handle: net.Socket.Handle) void {
    sock_writer.setTimeout(handle, .receive, 30_000);
}

fn nowNs(io: Io) i96 {
    return Io.Timestamp.now(io, .awake).toNanoseconds();
}

/// A manual, timeout-capable connection reader. Owns a fixed buffer and a
/// [start, end) window of received-but-unconsumed bytes. Compaction runs only at
/// request boundaries, so slices the parser hands out never move mid-request.
const ConnReader = struct {
    src: Source,
    io: Io,
    buf: []u8,
    start: usize = 0,
    end: usize = 0,
    /// Cleared when bytes come (`ConnEntry.idle`; the TLS reader clears it too).
    idle: ?*std.atomic.Value(bool) = null,

    const FillError = error{ Timeout, BufferFull, Closed };

    /// Where bytes come from: the raw socket, or a TLS connection (decrypted).
    const Source = union(enum) { plain: net.Socket, tls: *tls_mod.TlsConn };

    fn buffered(self: *const ConnReader) []const u8 {
        return self.buf[self.start..self.end];
    }

    fn consume(self: *ConnReader, n: usize) void {
        self.start += n;
    }

    fn compact(self: *ConnReader) void {
        if (self.start == 0) return;
        const len = self.end - self.start;
        std.mem.copyForwards(u8, self.buf[0..len], self.buf[self.start..self.end]);
        self.start = 0;
        self.end = len;
    }

    /// Receive more bytes (up to the buffer's free tail) with `timeout`. Never
    /// compacts (callers keep start==0 during a request), so returns BufferFull
    /// when the buffer is full rather than moving in-use slices.
    fn fill(self: *ConnReader, timeout: Io.Timeout) FillError!void {
        if (self.end == self.buf.len) return error.BufferFull;
        self.end += try self.recvInto(self.buf[self.end..], timeout);
    }

    /// Wait for a request's first bytes up to `idle_to`. Over TLS, a record that has
    /// begun has to be complete within `read_to`, like a request head that has begun.
    fn fillFirst(self: *ConnReader, idle_to: Io.Timeout, read_to: Io.Timeout) FillError!void {
        if (self.end == self.buf.len) return error.BufferFull;
        self.end += switch (self.src) {
            .plain => try self.recvInto(self.buf[self.end..], idle_to),
            .tls => |tc| try tc.recvFirst(self.buf[self.end..], idle_to, read_to),
        };
    }

    /// One receive into `dst` (not the window) with `timeout`; > 0 bytes or an
    /// error. Shared by `fill` and the WebSocket takeover loop.
    pub fn recvInto(self: *ConnReader, dst: []u8, timeout: Io.Timeout) FillError!usize {
        switch (self.src) {
            .plain => |sock| {
                const msg = sock.receiveTimeout(self.io, dst, timeout) catch |err| switch (err) {
                    error.Timeout => return error.Timeout,
                    // Every other receive failure ends this connection: peer reset/close,
                    // cancellation during graceful shutdown (error.Canceled), and resource
                    // exhaustion all mean "stop reading and close" — handleConn closes the
                    // socket on error.Closed regardless, so distinct handling would be unused.
                    else => return error.Closed,
                };
                if (msg.data.len == 0) return error.Closed;
                if (self.idle) |f| f.store(false, .seq_cst);
                return msg.data.len;
            },
            .tls => |tc| return tc.recv(dst, timeout),
        }
    }
};

/// Why a request ended before dispatch. A head that fails to parse keeps its
/// `parser.ParseError`, so `parser.statusFor` alone picks the status
/// (400/414/431/501/505), identically on both backends.
const RequestError = parser.ParseError || error{
    BodyTooLarge, // -> 413
    Timeout, // -> 408
    MalformedBody, // -> 400 (chunked body framing)
    ExpectationFailed, // -> 417 (R4: an Expect other than 100-continue)
    Closed, // -> close, no response
};

/// Whether the connection starts with the HTTP/2 preface, which is then consumed.
/// Waits for more only while what came is the start of one, at most until `deadline`,
/// set with the first byte; what there is then is for the HTTP/1.1 parser. Fails when
/// nothing came.
fn readPreface(cr: *ConnReader, deadline: *?Io.Timeout, read_to: Io.Timeout, idle_to: Io.Timeout) ConnReader.FillError!bool {
    while (true) {
        const got = cr.buffered();
        const n = @min(got.len, h2.preface.len);
        if (!std.mem.eql(u8, got[0..n], h2.preface[0..n])) return false;
        if (n == h2.preface.len) {
            cr.consume(n);
            return true;
        }
        if (deadline.* == null and n != 0) deadline.* = read_to.toDeadline(cr.io);
        (if (deadline.*) |d| cr.fill(d) else cr.fillFirst(idle_to, read_to)) catch |e| return if (n != 0) false else e;
    }
}

/// Fill until a full head is parsed. While no byte of this request is
/// buffered, a receive waits up to `idle_to` (expiry closes silently). Once
/// one is (including pipelined leftovers), `deadline` is set to `read_to`
/// from now as an absolute deadline, and every later receive for this request
/// (head here, body in readBody) shares it: trickling bytes cannot extend it.
fn readHead(cr: *ConnReader, hs: *[request.max_headers]Header, deadline: *?Io.Timeout, read_to: Io.Timeout, idle_to: Io.Timeout) RequestError!parser.Parsed {
    // Incremental line-ending scan cursor. readHead runs once per request,
    // after compact(), so the buffer start cannot move under it.
    var scan: usize = 0;
    while (true) {
        if (deadline.* == null and cr.buffered().len > 0) deadline.* = read_to.toDeadline(cr.io);
        if (parser.parseHeadFrom(cr.buffered(), hs, &scan)) |p| {
            return p;
        } else |err| if (err != error.Incomplete) return err;
        const waiting_for_first_byte = deadline.* == null;
        (if (deadline.*) |d| cr.fill(d) else cr.fillFirst(idle_to, read_to)) catch |e| switch (e) {
            error.Timeout => return if (waiting_for_first_byte) error.Closed else error.Timeout,
            // Head larger than the read buffer: 414 or 431 (R4).
            error.BufferFull => return parser.headOverflowError(cr.buffered()),
            error.Closed => return error.Closed,
        };
    }
}

/// Read and attach the request body, framed only by `parsed.framing` (the
/// parser's single decision). Sets `parsed.body_consumed` so the stream can
/// advance past the encoded bytes (head_len + body_consumed). After the size
/// check, `Expect` is honoured (R4/R5): `100 Continue` is written to `w`
/// once before waiting for body bytes; any other expectation fails with
/// `ExpectationFailed` (417) without reading the body.
fn readBody(cr: *ConnReader, w: *Io.Writer, parsed: *parser.Parsed, max_body: usize, deadline: Io.Timeout) RequestError!void {
    const clen = switch (parsed.framing) {
        .none => {
            // No body: only a non-100-continue expectation matters (417).
            if (request.expectAction(&parsed.request, .none, true) == .reject_417) return error.ExpectationFailed;
            return;
        },
        .length => |n| n,
        .chunked => return readChunkedBody(cr, w, parsed, max_body, deadline),
    };
    const buf_bound = cr.buf.len - parsed.head_len;
    const limit = if (max_body == 0) buf_bound else @min(max_body, buf_bound);
    if (clen > limit) return error.BodyTooLarge;
    const complete = cr.buffered().len >= parsed.head_len + clen;
    try honourExpect(w, request.expectAction(&parsed.request, parsed.framing, complete));
    while (cr.buffered().len < parsed.head_len + clen) {
        cr.fill(deadline) catch |e| switch (e) {
            error.Timeout => return error.Timeout,
            error.BufferFull => return error.BodyTooLarge,
            error.Closed => return error.Closed,
        };
    }
    parsed.request.body = cr.buffered()[parsed.head_len .. parsed.head_len + clen];
    parsed.body_consumed = clen;
}

/// R5: act on an `ExpectAction` before any body byte is awaited.
fn honourExpect(w: *Io.Writer, action: request.ExpectAction) RequestError!void {
    switch (action) {
        .none => {},
        .send_continue => {
            w.writeAll("HTTP/1.1 100 Continue\r\n\r\n") catch return error.Closed;
            w.flush() catch return error.Closed;
        },
        .reject_417 => return error.ExpectationFailed,
    }
}

/// Chunked body: decode in place as bytes arrive (`decodeInPlace` is
/// repeat-safe on a growing buffer). The first decode attempt tells
/// `expectAction` whether the body is already complete.
fn readChunkedBody(cr: *ConnReader, w: *Io.Writer, parsed: *parser.Parsed, max_body: usize, deadline: Io.Timeout) RequestError!void {
    var first = true;
    while (true) {
        const enc = cr.buffered()[parsed.head_len..];
        // max_body bounds the decoded length (0 = unbounded).
        const res = chunked_mod.decodeInPlace(@constCast(enc), max_body);
        switch (res) {
            .malformed => return error.MalformedBody,
            .too_large => return error.BodyTooLarge,
            .done, .incomplete => if (first) {
                first = false;
                try honourExpect(w, request.expectAction(&parsed.request, parsed.framing, res == .done));
            },
        }
        switch (res) {
            .done => |d| {
                parsed.request.body = cr.buffered()[parsed.head_len .. parsed.head_len + d.body_len];
                parsed.body_consumed = d.consumed;
                return;
            },
            .incomplete => cr.fill(deadline) catch |e| switch (e) {
                error.Timeout => return error.Timeout,
                error.BufferFull => return error.BodyTooLarge,
                error.Closed => return error.Closed,
            },
            .malformed, .too_large => unreachable,
        }
    }
}

/// Send the terminal response for a RequestError (or nothing for Closed).
/// Always `connection: close`; the caller then closes the connection.
fn terminalResponse(io: Io, w: *Io.Writer, e: RequestError, date: []const u8) void {
    const status: response.Status = switch (e) {
        error.Closed => return,
        error.BodyTooLarge => .payload_too_large,
        error.Timeout => .request_timeout,
        error.MalformedBody => .bad_request,
        error.ExpectationFailed => .expectation_failed,
        inline else => |pe| parser.statusFor(pe),
    };
    const resp = Response.fromStatus(status);
    // No producer, so nothing is allocated.
    _ = writeResponse(w, resp, response.plan(resp, .GET, 1, false), date, io, std.mem.Allocator.failing, 0, 0);
}

// ----------------------------------------------------------------------------
// Tests  (real Io.Threaded, loopback sockets)
// ----------------------------------------------------------------------------
const testing = std.testing;
const repeat = @import("test_util.zig").repeat;
const Path = @import("extract/path.zig").Path;
const State = @import("extract/state.zig").State;
const Forwarded = @import("extract/forwarded.zig").Forwarded;
const Form = @import("extract/form.zig").Form;
const Cookies = @import("extract/cookie.zig").Cookies;
const Alloc = @import("extract/alloc.zig").Alloc;
const Bytes = @import("extract/bytes.zig").Bytes;
const Headers = @import("extract/headers.zig").Headers;
const cors_mod = @import("cors.zig");
const compress_mod = @import("compress.zig");

const Db = struct { msg: []const u8 };
const TestApp = App(*const Db);

fn pingHandler(s: State(*const Db)) Response {
    return Response.text(s.value.msg);
}
fn echoId(p: Path(struct { id: u64 })) Response {
    // Body borrows: format into a static-ish buffer is unsafe; return fixed text
    // proving the param parsed. (id is validated by reaching here.)
    return if (p.value.id == 42) Response.text("forty-two") else Response.fromStatus(.not_found);
}
fn echoBody(b: Bytes) Response {
    return Response.text(b.value);
}

fn parseClen(head: []const u8) usize {
    const key = "content-length: ";
    const start = std.mem.indexOf(u8, head, key) orelse return 0;
    const i = start + key.len;
    const end = std.mem.indexOfScalarPos(u8, head, i, '\r') orelse return 0;
    return std.fmt.parseInt(usize, head[i..end], 10) catch 0;
}

/// Read exactly one HTTP response (head + Content-Length body) from `r`, copy it
/// into `out`, and consume it from the reader buffer. Works on both keep-alive
/// and close connections (does not rely on EOF to frame the response).
fn readResp(r: *Io.Reader, out: []u8) []const u8 {
    while (std.mem.indexOf(u8, r.buffered(), "\r\n\r\n") == null) {
        r.fillMore() catch break;
    }
    const he = (std.mem.indexOf(u8, r.buffered(), "\r\n\r\n") orelse return out[0..0]) + 4;
    const clen = parseClen(r.buffered()[0..he]);
    while (r.buffered().len < he + clen) {
        r.fillMore() catch break;
    }
    const total = @min(he + clen, r.buffered().len);
    @memcpy(out[0..total], r.buffered()[0..total]);
    r.toss(total);
    return out[0..total];
}

fn doRequest(io: Io, port: u16, raw: []const u8, resp_buf: []u8) []const u8 {
    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [64 * 1024]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);
    cw.interface.writeAll(raw) catch unreachable;
    cw.interface.flush() catch unreachable;
    return readResp(&cr.interface, resp_buf);
}

test "end-to-end: routes, extractors, and graceful drain" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.get("/users/:id", echoId);

    const port: u16 = 18090;
    try app.bind(io, .{ .ip4 = .loopback(port) });
    var loop_fut = io.async(TestApp.acceptLoop, .{ &app, io });

    // State extractor round-trip.
    var rb1: [2048]u8 = undefined;
    const r1 = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb1);
    try testing.expect(std.mem.indexOf(u8, r1, "200 OK") != null);
    try testing.expect(std.mem.endsWith(u8, r1, "pong"));

    // Path extractor round-trip.
    var rb2: [2048]u8 = undefined;
    const r2 = doRequest(io, port, "GET /users/42 HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try testing.expect(std.mem.endsWith(u8, r2, "forty-two"));

    // 404 for unknown route.
    var rb3: [2048]u8 = undefined;
    const r3 = doRequest(io, port, "GET /nope HTTP/1.1\r\nHost: x\r\n\r\n", &rb3);
    try testing.expect(std.mem.indexOf(u8, r3, "404 Not Found") != null);

    // 405 for known path, wrong method.
    var rb4: [2048]u8 = undefined;
    const r4 = doRequest(io, port, "DELETE /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb4);
    try testing.expect(std.mem.indexOf(u8, r4, "405 Method Not Allowed") != null);

    // Graceful shutdown: loop exits and drains.
    app.requestShutdown(io);
    loop_fut.await(io);
}

fn startTestApp(io: Io, app: *TestApp, port: u16) Io.Future(void) {
    app.bind(io, .{ .ip4 = .loopback(port) }) catch unreachable;
    return io.async(TestApp.acceptLoop, .{ app, io });
}

test "keep-alive: multiple requests reuse one connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);

    const port: u16 = 18091;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    // Two sequential requests on the SAME connection.
    inline for (0..2) |_| {
        cw.interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
        cw.interface.flush() catch unreachable;
        var out: [1024]u8 = undefined;
        const resp = readResp(&cr.interface, &out);
        try testing.expect(std.mem.indexOf(u8, resp, "200 OK") != null);
        try testing.expect(std.mem.indexOf(u8, resp, "connection: keep-alive") != null);
        try testing.expect(std.mem.endsWith(u8, resp, "pong"));
    }

    // Pipelined: two requests written back-to-back, two framed responses read.
    cw.interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;
    var pout1: [1024]u8 = undefined;
    var pout2: [1024]u8 = undefined;
    try testing.expect(std.mem.endsWith(u8, readResp(&cr.interface, &pout1), "pong"));
    try testing.expect(std.mem.endsWith(u8, readResp(&cr.interface, &pout2), "pong"));

    cs.close(io);
    app.requestShutdown(io);
    loop_fut.await(io);
}

test "keep-alive: Connection: close ends the connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);

    const port: u16 = 18092;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    cw.interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;
    var out: [1024]u8 = undefined;
    const resp = readResp(&cr.interface, &out);
    try testing.expect(std.mem.indexOf(u8, resp, "connection: close") != null);
    // Server closed: the next fill hits EOF (no more bytes).
    try testing.expectError(error.EndOfStream, cr.interface.fillMore());

    cs.close(io);
    app.requestShutdown(io);
    loop_fut.await(io);
}

test "keep-alive: chunked request body is decoded and connection reused" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.post("/echo", echoBody);
    try app.get("/ping", pingHandler);

    const port: u16 = 18093;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    // Chunked POST: "hello" + " world" = "hello world".
    cw.interface.writeAll("POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;
    var out1: [1024]u8 = undefined;
    const resp1 = readResp(&cr.interface, &out1);
    try testing.expect(std.mem.indexOf(u8, resp1, "200 OK") != null);
    try testing.expect(std.mem.endsWith(u8, resp1, "hello world"));
    try testing.expect(std.mem.indexOf(u8, resp1, "connection: keep-alive") != null);

    // Second request on the SAME connection proves keep-alive survived.
    cw.interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;
    var out2: [1024]u8 = undefined;
    const resp2 = readResp(&cr.interface, &out2);
    try testing.expect(std.mem.indexOf(u8, resp2, "200 OK") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "keep-alive: malformed chunked body is rejected with 400" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.post("/echo", echoBody);

    const port: u16 = 18096;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    // "zz" is not a valid hex chunk-size → malformed.
    const resp = doRequest(io, port, "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nbad\r\n0\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, resp, "400") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "security: CL+TE request smuggling attempt rejected with 400" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.post("/echo", echoBody);
    try app.get("/ping", pingHandler);

    const port: u16 = 18097;
    var loop_fut = startTestApp(io, &app, port);

    // CL + TE → 400 (framing conflict)
    var rb1: [2048]u8 = undefined;
    const resp1 = doRequest(io, port, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\nhello", &rb1);
    try testing.expect(std.mem.startsWith(u8, resp1, "HTTP/1.1 400"));

    // Duplicate Content-Length → 400
    var rb2: [2048]u8 = undefined;
    const resp2 = doRequest(io, port, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\ncontent-length: 5\r\n\r\nhello", &rb2);
    try testing.expect(std.mem.startsWith(u8, resp2, "HTTP/1.1 400"));

    // Normal CL POST → 200 (no false positive)
    var rb3: [2048]u8 = undefined;
    const resp3 = doRequest(io, port, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello", &rb3);
    try testing.expect(std.mem.indexOf(u8, resp3, "200") != null);

    // Normal chunked POST → 200 (no false positive)
    var rb4: [2048]u8 = undefined;
    const resp4 = doRequest(io, port, "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n", &rb4);
    try testing.expect(std.mem.indexOf(u8, resp4, "200") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "security: duplicate Transfer-Encoding rejected with 400" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.post("/echo", echoBody);
    try app.get("/ping", pingHandler);

    const port: u16 = 18221;
    var loop_fut = startTestApp(io, &app, port);

    // Two Transfer-Encoding headers → 400 (multi-TE smuggling vector)
    var rb: [2048]u8 = undefined;
    const resp = doRequest(io, port, "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n\r\n", &rb);
    try testing.expect(std.mem.startsWith(u8, resp, "HTTP/1.1 400"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn requireAuth(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    if (ctx.req.header("authorization") == null) return Response.fromStatus(.unauthorized);
    return next.run();
}
fn requestId(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    const r = try next.run();
    return r.withHeader(ctx.arena, "x-request-id", "abc123");
}

fn wrapG(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    const r = try next.run();
    return Response.text(try std.fmt.allocPrint(ctx.arena, "G({s})", .{r.body}));
}
fn wrapR(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    const r = try next.run();
    return Response.text(try std.fmt.allocPrint(ctx.arena, "R({s})", .{r.body}));
}
fn wrapR2(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    const r = try next.run();
    return Response.text(try std.fmt.allocPrint(ctx.arena, "R2({s})", .{r.body}));
}
fn bodyH() Response {
    return Response.text("H");
}
fn wrapGrp(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    const r = try next.run();
    return Response.text(try std.fmt.allocPrint(ctx.arena, "Grp({s})", .{r.body}));
}
fn wrapV1(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    const r = try next.run();
    return Response.text(try std.fmt.allocPrint(ctx.arena, "V1({s})", .{r.body}));
}

test "per-route middleware: scoped to its route + short-circuits" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/open", pingHandler);
    try app.getWith("/admin", .{&requireAuth}, pingHandler);

    const port: u16 = 18173;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /open HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);

    var rb2: [2048]u8 = undefined;
    const r2 = doRequest(io, port, "GET /admin HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r2, "401 Unauthorized") != null);

    var rb3: [2048]u8 = undefined;
    const r3 = doRequest(io, port, "GET /admin HTTP/1.1\r\nHost: x\r\nAuthorization: t\r\n\r\n", &rb3);
    try testing.expect(std.mem.indexOf(u8, r3, "200 OK") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "per-route middleware: order is global -> route -> handler" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.use(&wrapG);
    try app.getWith("/x", .{ &wrapR, &wrapR2 }, bodyH);

    const port: u16 = 18174;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /x HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.endsWith(u8, r, "G(R(R2(H)))"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "per-route middleware: postWith/putWith/deleteWith register the intended method" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.postWith("/p", .{}, pingHandler);
    try app.putWith("/u", .{}, pingHandler);
    try app.deleteWith("/d", .{}, pingHandler);

    const port: u16 = 18175;
    var loop_fut = startTestApp(io, &app, port);

    // POST /p -> 200 (correct method)
    var b1: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "POST /p HTTP/1.1\r\nHost: x\r\n\r\n", &b1), "200 OK") != null);
    // GET /p -> 405 (wrong method, proving it was registered as POST not GET)
    var b2: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /p HTTP/1.1\r\nHost: x\r\n\r\n", &b2), "405 Method Not Allowed") != null);
    // PUT /u -> 200
    var b3: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "PUT /u HTTP/1.1\r\nHost: x\r\n\r\n", &b3), "200 OK") != null);
    // GET /u -> 405 (wrong method)
    var b4: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /u HTTP/1.1\r\nHost: x\r\n\r\n", &b4), "405 Method Not Allowed") != null);
    // DELETE /d -> 200
    var b5: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "DELETE /d HTTP/1.1\r\nHost: x\r\n\r\n", &b5), "200 OK") != null);
    // GET /d -> 405 (wrong method)
    var b6: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /d HTTP/1.1\r\nHost: x\r\n\r\n", &b6), "405 Method Not Allowed") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "per-route middleware: empty tuple behaves like a plain route" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.getWith("/e", .{}, pingHandler);

    const port: u16 = 18176;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /e HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "200 OK") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn schemeHandler(f: Forwarded) Response {
    return Response.text(f.scheme);
}

const Json = @import("extract/json.zig").Json;
fn jsonHandler(body: Json(struct { name: []const u8 })) Response {
    return Response.text(body.value.name);
}

test "hot path: static-handler dispatch + serialize make zero heap allocations" {
    // The per-request arena is backed by a FailingAllocator that merely counts.
    // A handler that uses no allocating extractor must never touch the backing.
    var failing = std.testing.FailingAllocator.init(testing.allocator, .{});
    var arena = std.heap.ArenaAllocator.init(failing.allocator());
    defer arena.deinit();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{}); // router uses testing.allocator
    defer app.deinit();
    try app.get("/ping", pingHandler);

    var hs: [request.max_headers]Header = undefined;
    const parsed = parser.parseHead("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", &hs) catch unreachable;

    const resp = app.dispatch(undefined, &parsed.request, &arena, "", false);
    try testing.expectEqualStrings("pong", resp.body);

    var ob: [256]u8 = undefined;
    var w = Io.Writer.fixed(&ob);
    resp.write(&w) catch unreachable;

    // Parse + route + extract + handler + serialize: nothing hit the backing.
    try testing.expectEqual(@as(usize, 0), failing.allocations);
    try testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
}

test "contrast: Json handler does allocate (discriminates the alloc check)" {
    var failing = std.testing.FailingAllocator.init(testing.allocator, .{});
    var arena = std.heap.ArenaAllocator.init(failing.allocator());
    defer arena.deinit();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.post("/u", jsonHandler);

    var hs: [request.max_headers]Header = undefined;
    const raw = "POST /u HTTP/1.1\r\nHost: x\r\nContent-Length: 16\r\n\r\n{\"name\":\"grace\"}";
    var parsed = parser.parseHead(raw, &hs) catch unreachable;
    parsed.request.body = raw[parsed.head_len .. parsed.head_len + parsed.request.contentLength().?];

    const resp = app.dispatch(undefined, &parsed.request, &arena, "", false);
    try testing.expectEqualStrings("grace", resp.body);
    try testing.expect(failing.allocations > 0); // JSON parse used the arena
}

test "forwarded: trusted reads X-Forwarded-Proto, untrusted ignores it" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };

    // trust_forwarded = true: handler sees the proxied scheme.
    {
        var app = try TestApp.init(testing.allocator, &db, .{ .trust_forwarded = true });
        defer app.deinit();
        try app.get("/scheme", schemeHandler);
        const port: u16 = 18095;
        var loop_fut = startTestApp(io, &app, port);
        var rb: [1024]u8 = undefined;
        const r = doRequest(io, port, "GET /scheme HTTP/1.1\r\nHost: x\r\nX-Forwarded-Proto: https\r\n\r\n", &rb);
        try testing.expect(std.mem.endsWith(u8, r, "https"));
        app.requestShutdown(io);
        loop_fut.await(io);
    }
    // trust_forwarded = false (default): the header is ignored, scheme = http.
    {
        var app = try TestApp.init(testing.allocator, &db, .{});
        defer app.deinit();
        try app.get("/scheme", schemeHandler);
        const port: u16 = 18096;
        var loop_fut = startTestApp(io, &app, port);
        var rb: [1024]u8 = undefined;
        const r = doRequest(io, port, "GET /scheme HTTP/1.1\r\nHost: x\r\nX-Forwarded-Proto: https\r\n\r\n", &rb);
        try testing.expect(std.mem.endsWith(u8, r, "http"));
        app.requestShutdown(io);
        loop_fut.await(io);
    }
}

fn failNotFound() !Response {
    return err_mod.Error.NotFound;
}
fn failConflict() !Response {
    return err_mod.Error.Conflict;
}
fn failUnknown() !Response {
    return error.SomeAppSpecificThing;
}

fn jsonErrorRenderer(_: anyerror, info: err_mod.ErrorInfo, ctx: *const TestApp.Context) Response {
    const body = std.fmt.allocPrint(ctx.arena, "{{\"error\":\"{s}\"}}", .{info.reason}) catch
        return Response.fromStatus(info.status);
    var r = Response.jsonRaw(body);
    r.status = info.status;
    return r;
}

test "errors: extractor failures map to 4xx, handler errors to mapped status" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/users/:id", echoId);
    try app.post("/u", jsonHandler);
    try app.get("/nf", failNotFound);
    try app.get("/conflict", failConflict);
    try app.get("/boom", failUnknown);

    const port: u16 = 18100;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /users/abc HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "400 Bad Request") != null);
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "POST /u HTTP/1.1\r\nHost: x\r\nContent-Length: 9\r\n\r\n{not json", &rb), "422 Unprocessable Entity") != null);
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /nf HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "404 Not Found") != null);
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /conflict HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "409 Conflict") != null);
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /boom HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "500 Internal Server Error") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "errors: on_error hook renders custom JSON bodies" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    app.onError(&jsonErrorRenderer);
    try app.get("/nf", failNotFound);

    const port: u16 = 18101;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /nf HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "404 Not Found") != null);
    try testing.expect(std.mem.indexOf(u8, r, "content-type: application/json") != null);
    try testing.expect(std.mem.endsWith(u8, r, "{\"error\":\"not found\"}"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "errors: 404/405 go through the renderer and 405 carries Allow" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    app.onError(&jsonErrorRenderer);
    try app.get("/ping", pingHandler);
    try app.post("/ping", pingHandler);

    const port: u16 = 18102;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r404 = doRequest(io, port, "GET /nope HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r404, "404 Not Found") != null);
    try testing.expect(std.mem.endsWith(u8, r404, "{\"error\":\"not found\"}"));

    var rb2: [2048]u8 = undefined;
    const r405 = doRequest(io, port, "DELETE /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r405, "405 Method Not Allowed") != null);
    try testing.expect(std.mem.indexOf(u8, r405, "allow: ") != null);
    try testing.expect(std.mem.indexOf(u8, r405, "GET") != null);
    try testing.expect(std.mem.indexOf(u8, r405, "POST") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "middleware: auth short-circuit and post-process header injection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.use(&requireAuth);
    try app.use(&requestId);
    try app.get("/ping", pingHandler);

    const port: u16 = 18094;
    var loop_fut = startTestApp(io, &app, port);

    // No Authorization -> auth middleware short-circuits with 401; requestId
    // never runs, so no x-request-id header.
    var rb1: [2048]u8 = undefined;
    const r1 = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb1);
    try testing.expect(std.mem.indexOf(u8, r1, "401 Unauthorized") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "x-request-id") == null);

    // With Authorization -> chain runs through; handler responds and requestId
    // post-processes the response, adding the header.
    var rb2: [2048]u8 = undefined;
    const r2 = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer t\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r2, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r2, "x-request-id: abc123") != null);
    try testing.expect(std.mem.endsWith(u8, r2, "pong"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "ConnReader buffer mechanics: buffered/consume/compact" {
    var backing: [16]u8 = "ABCDEFGH________".*;
    var cr = ConnReader{ .src = .{ .plain = undefined }, .io = undefined, .buf = &backing, .start = 0, .end = 8 };
    try testing.expectEqualStrings("ABCDEFGH", cr.buffered());
    cr.consume(3); // drop "ABC"
    try testing.expectEqualStrings("DEFGH", cr.buffered());
    cr.compact(); // move "DEFGH" to front
    try testing.expectEqual(@as(usize, 0), cr.start);
    try testing.expectEqual(@as(usize, 5), cr.end);
    try testing.expectEqualStrings("DEFGH", cr.buffered());
    try testing.expectEqualStrings("DEFGH", backing[0..5]);
}

test "msTimeout: 0 disables, n builds a duration" {
    try testing.expect(msTimeout(0) == .none);
    const t = msTimeout(100);
    try testing.expect(t == .duration);
}

test "limits: oversized body returns 413" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .max_body_size = 10 });
    defer app.deinit();
    try app.post("/u", pingHandler);

    const port: u16 = 18110;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "POST /u HTTP/1.1\r\nHost: x\r\nContent-Length: 20\r\n\r\n01234567890123456789", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "413 Payload Too Large") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "limits: oversized header block returns 431" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_buffer_size = 64 });
    defer app.deinit();
    try app.get("/", pingHandler);

    const port: u16 = 18111;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const long = "GET / HTTP/1.1\r\nX-Long: " ++ repeat("a", 120) ++ "\r\n\r\n";
    const r = doRequest(io, port, long, &rb);
    try testing.expect(std.mem.indexOf(u8, r, "431 Request Header Fields Too Large") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "timeout: slow header (slowloris) returns 408 then closes" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 100 });
    defer app.deinit();
    try app.get("/ping", pingHandler);

    const port: u16 = 18112;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);

    var wb: [128]u8 = undefined;
    var cw = cs.writer(io, &wb);
    cw.interface.writeAll("GET /ping HTTP/1.1\r\n") catch unreachable; // partial, no terminator
    cw.interface.flush() catch unreachable;

    Io.sleep(io, Io.Duration.fromMilliseconds(300), .awake) catch {};

    var rb: [1024]u8 = undefined;
    var rdr = cs.reader(io, &rb);
    var out: [1024]u8 = undefined;
    const resp = readResp(&rdr.interface, &out); // reads the 408 head (content-length 0)
    try testing.expect(std.mem.indexOf(u8, resp, "408 Request Timeout") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "timeout: idle keep-alive connection is closed after idle_timeout" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .idle_timeout_ms = 100 });
    defer app.deinit();
    try app.get("/ping", pingHandler);

    const port: u16 = 18113;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);

    var wb: [128]u8 = undefined;
    var cw = cs.writer(io, &wb);
    var rb: [1024]u8 = undefined;
    var rdr = cs.reader(io, &rb);

    // One full request + response, keeping the connection open.
    cw.interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;
    var out: [1024]u8 = undefined;
    try testing.expect(std.mem.endsWith(u8, readResp(&rdr.interface, &out), "pong"));

    // Now stall past idle_timeout; the server should close the connection.
    Io.sleep(io, Io.Duration.fromMilliseconds(300), .awake) catch {};
    try testing.expectError(error.EndOfStream, rdr.interface.fillMore());

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn formCookieHandler(c: Cookies, a: @import("extract/alloc.zig").Alloc, body: Form(struct { name: []const u8 })) !Response {
    const sid = c.get("sid") orelse "none";
    const out = try std.fmt.allocPrint(a.value, "{s}|{s}", .{ body.value.name, sid });
    return Response.text(out);
}

test "input parity: Form + Cookies over a real connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.post("/submit", formCookieHandler);

    const port: u16 = 18120;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    // urlencoded body "name=ada+lovelace" (17 bytes); cookie sid=xyz.
    const raw = "POST /submit HTTP/1.1\r\nHost: x\r\nCookie: sid=xyz\r\nContent-Length: 17\r\n\r\nname=ada+lovelace";
    const r = doRequest(io, port, raw, &rb);
    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.endsWith(u8, r, "ada lovelace|xyz"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

const Multipart = @import("extract/multipart.zig").Multipart;

fn multipartHandler(a: @import("extract/alloc.zig").Alloc, mp: Multipart) Response {
    const filename = mp.file("f").?.filename.?;
    const desc = mp.field("desc").?;
    const out = std.fmt.allocPrint(a.value, "{s}|{s}", .{ filename, desc }) catch "error";
    return Response.text(out);
}

test "input parity: Multipart over a real connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.post("/upload", multipartHandler);

    const port: u16 = 18125;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const body =
        "--X\r\n" ++
        "Content-Disposition: form-data; name=\"desc\"\r\n\r\n" ++
        "hi\r\n" ++
        "--X\r\n" ++
        "Content-Disposition: form-data; name=\"f\"; filename=\"a.txt\"\r\n" ++
        "Content-Type: text/plain\r\n\r\n" ++
        "data\r\n" ++
        "--X--\r\n";
    const clen = std.fmt.comptimePrint("{d}", .{body.len});
    const raw =
        "POST /upload HTTP/1.1\r\n" ++
        "Host: x\r\n" ++
        "Content-Type: multipart/form-data; boundary=X\r\n" ++
        "Content-Length: " ++ clen ++ "\r\n\r\n" ++
        body;
    const r = doRequest(io, port, raw, &rb);
    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r, "a.txt") != null);
    try testing.expect(std.mem.indexOf(u8, r, "hi") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn redirectHandler() Response {
    return Response.redirect(.found, "/next");
}

const Lines = struct { n: usize };
fn writeLines(c: *const Lines, w: *Io.Writer) anyerror!void {
    var i: usize = 0;
    while (i < c.n) : (i += 1) try w.print("line{d}\n", .{i});
}
fn streamHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const c = try a.value.create(Lines);
    c.* = .{ .n = 3 };
    return Response.stream(Lines, c, writeLines, "text/plain");
}

test "streaming: connection-close streamed body over a real connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/stream", streamHandler);

    const port: u16 = 18140;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var wb: [128]u8 = undefined;
    var cw = cs.writer(io, &wb);
    cw.interface.writeAll("GET /stream HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;

    // Read to EOF (the server closes after a streamed, connection-close response).
    var rb: [4096]u8 = undefined;
    var rdr = cs.reader(io, &rb);
    while (true) rdr.interface.fillMore() catch break;
    const resp = rdr.interface.buffered();

    try testing.expect(std.mem.indexOf(u8, resp, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, resp, "connection: close\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, resp, "content-length:") == null);
    try testing.expect(std.mem.endsWith(u8, resp, "line0\nline1\nline2\n"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

const Sse = @import("http/sse.zig").Sse;
const Feed = struct { n: usize };
fn feed(f: *const Feed, s: *Sse) anyerror!void {
    var i: usize = 0;
    while (i < f.n) : (i += 1) try s.send(.{ .event = "tick", .data = "hi", .id = "1" });
    try s.comment("bye");
}
fn sseHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const f = try a.value.create(Feed);
    f.* = .{ .n = 2 };
    return Response.sse(Feed, f, feed);
}

test "sse: event stream over a real connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/events", sseHandler);

    const port: u16 = 18150;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var wb: [128]u8 = undefined;
    var cw = cs.writer(io, &wb);
    cw.interface.writeAll("GET /events HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;

    var rb: [4096]u8 = undefined;
    var rdr = cs.reader(io, &rb);
    while (true) rdr.interface.fillMore() catch break;
    const resp = rdr.interface.buffered();

    try testing.expect(std.mem.indexOf(u8, resp, "content-type: text/event-stream\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, resp, "connection: close\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, resp, "event: tick\nid: 1\ndata: hi\n\n") != null);
    try testing.expect(std.mem.indexOf(u8, resp, ": bye\n") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

const Files = @import("extract/files.zig").Files;
fn serveBuild(files: Files) !Response {
    return files.file("build.zig");
}
const PathRest = struct { rest: []const u8 };
fn serveAsset(p: @import("extract/path.zig").Path(PathRest), files: Files) !Response {
    return files.dir(".", p.value.rest);
}

test "files: serve a file and reject traversal over a real connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/build", serveBuild);
    try app.get("/assets/:rest", serveAsset);

    const port: u16 = 18160;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [64 * 1024]u8 = undefined;
    const r1 = doRequest(io, port, "GET /build HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r1, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "content-length:") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "pub fn build") != null);

    var rb2: [2048]u8 = undefined;
    const r2 = doRequest(io, port, "GET /assets/.. HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r2, "404 Not Found") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "responses: redirect over a real connection" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/old", redirectHandler);

    const port: u16 = 18130;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /old HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "302 Found") != null);
    try testing.expect(std.mem.indexOf(u8, r, "location: /next\r\n") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn customNotFound() Response {
    return .{ .status = .not_found, .body = "custom-404" };
}
fn spaIndex() Response {
    return Response.text("spa-index");
}
fn fallbackTagMw(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    const r = try next.run();
    return r.withHeader(ctx.arena, "x-fallback", "1");
}

test "fallback: custom 404 handler for unmatched routes" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.fallback(customNotFound);

    const port: u16 = 18170;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /nope HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "404 Not Found") != null);
    try testing.expect(std.mem.endsWith(u8, r, "custom-404"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "fallback: SPA-style 200 + middleware applies; 405 unaffected" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.use(&fallbackTagMw);
    try app.get("/ping", pingHandler);
    try app.fallback(spaIndex);

    const port: u16 = 18171;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /anything HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r, "x-fallback: 1\r\n") != null);
    try testing.expect(std.mem.endsWith(u8, r, "spa-index"));

    var rb2: [2048]u8 = undefined;
    const r2 = doRequest(io, port, "DELETE /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r2, "405 Method Not Allowed") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

const ObsCapture = struct {
    method: request.Method = .GET,
    path_buf: [64]u8 = undefined,
    path_len: usize = 0,
    status: u16 = 0,
    count: usize = 0,
};
fn obsCapture(ctx: *anyopaque, rec: observe_mod.AccessRecord) void {
    const c: *ObsCapture = @ptrCast(@alignCast(ctx));
    c.method = rec.method;
    const n = @min(rec.path.len, c.path_buf.len);
    @memcpy(c.path_buf[0..n], rec.path[0..n]);
    c.path_len = n;
    c.status = rec.status;
    @atomicStore(usize, &c.count, c.count + 1, .release);
}
/// Observers run after the response is sent, so the client can be ahead of them.
fn waitObserved(c: *const ObsCapture, io: Io, n: usize) !void {
    for (0..500) |_| {
        if (@atomicLoad(usize, &c.count, .acquire) >= n) return;
        try Io.sleep(io, .fromMilliseconds(10), .awake);
    }
    return error.TestTimeout;
}

test "observe: hook fires for matched and 404 with method/path/status" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);

    var cap = ObsCapture{};
    try app.observe(.{ .context = &cap, .func = obsCapture });

    const port: u16 = 18190;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    _ = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try waitObserved(&cap, io, 1);
    try testing.expectEqual(@as(u16, 200), cap.status);
    try testing.expectEqualStrings("/ping", cap.path_buf[0..cap.path_len]);
    try testing.expect(cap.method == .GET);

    var rb2: [2048]u8 = undefined;
    _ = doRequest(io, port, "GET /nope HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try waitObserved(&cap, io, 2);
    try testing.expectEqual(@as(u16, 404), cap.status); // observer covers non-matched

    app.requestShutdown(io);
    loop_fut.await(io);
}

var test_metrics: observe_mod.Metrics = .{};
fn metricsTestHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    var w = std.Io.Writer.Allocating.init(a.value);
    try test_metrics.writePrometheus(&w.writer);
    return .{ .status = .ok, .content_type = "text/plain; version=0.0.4", .body = w.written() };
}

test "metrics: end-to-end via observer + /metrics handler" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    test_metrics = .{}; // reset (process may be shared across tests)
    try app.get("/ping", pingHandler);
    try app.get("/metrics", metricsTestHandler);
    try app.observe(test_metrics.observer());

    const port: u16 = 18191;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    _ = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    _ = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb);

    var rb2: [4096]u8 = undefined;
    const r = doRequest(io, port, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r, "zax_requests_total{class=\"2xx\"} 2") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn echoTail(p: Path(struct { path: []const u8 })) Response {
    return Response.text(p.value.path);
}

test "wildcard: catch-all captures the path tail end-to-end" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.get("/assets/*path", echoTail);

    const port: u16 = 18172;
    var loop_fut = startTestApp(io, &app, port);

    // Multi-segment tail captured (slashes preserved).
    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /assets/css/app.css HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.endsWith(u8, r, "css/app.css"));

    // Bare prefix does NOT match the catch-all -> 404.
    var rb2: [2048]u8 = undefined;
    const r2 = doRequest(io, port, "GET /assets HTTP/1.1\r\nHost: x\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r2, "404 Not Found") != null);

    // An unrelated static route still works (wildcard didn't shadow it).
    var rb3: [2048]u8 = undefined;
    const r3 = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", &rb3);
    try testing.expect(std.mem.indexOf(u8, r3, "200 OK") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "group: prefixes routes; non-prefixed path 404s" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    const api = app.group("/api", .{});
    try api.get("/users", pingHandler);
    const port: u16 = 18177;
    var loop_fut = startTestApp(io, &app, port);
    var rb: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /api/users HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "200 OK") != null);
    var rb2: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /users HTTP/1.1\r\nHost: x\r\n\r\n", &rb2), "404 Not Found") != null);
    app.requestShutdown(io);
    loop_fut.await(io);
}

test "group: group middleware applies in order global -> group -> route -> handler" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.use(&wrapG);
    const api = app.group("/api", .{&wrapGrp});
    try api.getWith("/x", .{&wrapR}, bodyH);
    try app.get("/plain", bodyH);
    const port: u16 = 18178;
    var loop_fut = startTestApp(io, &app, port);
    var rb: [2048]u8 = undefined;
    try testing.expect(std.mem.endsWith(u8, doRequest(io, port, "GET /api/x HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "G(Grp(R(H)))"));
    var rb2: [2048]u8 = undefined;
    try testing.expect(std.mem.endsWith(u8, doRequest(io, port, "GET /plain HTTP/1.1\r\nHost: x\r\n\r\n", &rb2), "G(H)"));
    app.requestShutdown(io);
    loop_fut.await(io);
}

test "group: nested groups compose prefix and middleware" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.use(&wrapG);
    const api = app.group("/api", .{&wrapGrp});
    const v1 = api.group("/v1", .{&wrapV1});
    try v1.get("/items", bodyH);
    const port: u16 = 18179;
    var loop_fut = startTestApp(io, &app, port);
    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /api/v1/items HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.endsWith(u8, r, "G(Grp(V1(H)))"));
    app.requestShutdown(io);
    loop_fut.await(io);
}

test "group: shared middleware short-circuits group routes only" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    const api = app.group("/api", .{&requireAuth});
    try api.get("/secret", pingHandler);
    try app.get("/open", pingHandler);
    const port: u16 = 18180;
    var loop_fut = startTestApp(io, &app, port);
    var rb: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /api/secret HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "401 Unauthorized") != null);
    var rb2: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /api/secret HTTP/1.1\r\nHost: x\r\nAuthorization: t\r\n\r\n", &rb2), "200 OK") != null);
    var rb3: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /open HTTP/1.1\r\nHost: x\r\n\r\n", &rb3), "200 OK") != null);
    app.requestShutdown(io);
    loop_fut.await(io);
}

test "group: non-GET verb registers under the group prefix" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    const api = app.group("/api", .{});
    try api.post("/things", pingHandler);
    const port: u16 = 18181;
    var loop_fut = startTestApp(io, &app, port);
    var rb: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "POST /api/things HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "200 OK") != null);
    var rb2: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /api/things HTTP/1.1\r\nHost: x\r\n\r\n", &rb2), "405 Method Not Allowed") != null);
    app.requestShutdown(io);
    loop_fut.await(io);
}

test "group: empty pattern registers the group root" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    const api = app.group("/api", .{});
    try api.get("", pingHandler);
    const port: u16 = 18182;
    var loop_fut = startTestApp(io, &app, port);
    var rb: [2048]u8 = undefined;
    try testing.expect(std.mem.indexOf(u8, doRequest(io, port, "GET /api HTTP/1.1\r\nHost: x\r\n\r\n", &rb), "200 OK") != null);
    app.requestShutdown(io);
    loop_fut.await(io);
}

fn ridHandler(rid: @import("extract/request_id.zig").RequestId) Response {
    return Response.text(rid.value);
}

test "validRid accepts safe tokens, rejects unsafe" {
    try testing.expect(validRid("abc-123"));
    try testing.expect(validRid("00000000000000a1"));
    try testing.expect(!validRid(""));
    try testing.expect(!validRid("bad id")); // space
    try testing.expect(!validRid("a\r\nb")); // CRLF
    try testing.expect(!validRid("a/b")); // slash
    try testing.expect(!validRid(repeat("x", 129))); // too long
}

test "setNoDelay enables TCP_NODELAY on a socket" {
    if (builtin.os.tag == .linux) {
        // Linux: use syscalls directly — no libc needed in the test binary.
        const linux = std.os.linux;
        const sfd = linux.socket(std.posix.AF.INET, std.posix.SOCK.STREAM, 0);
        const se = linux.errno(sfd);
        if (se != .SUCCESS) return std.posix.unexpectedErrno(se);
        const fd: i32 = @intCast(sfd);
        defer _ = linux.close(@intCast(fd));
        setNoDelay(fd);
        var val: c_int = 0;
        var len: std.posix.socklen_t = @sizeOf(c_int);
        const grc = linux.getsockopt(fd, std.posix.IPPROTO.TCP, @intCast(std.posix.TCP.NODELAY), @ptrCast(&val), &len);
        const ge = linux.errno(grc);
        try testing.expect(ge == .SUCCESS);
        try testing.expect(val != 0);
    } else {
        // macOS: use libc.
        const fd = std.c.socket(std.posix.AF.INET, std.posix.SOCK.STREAM, 0);
        try testing.expect(fd >= 0);
        defer _ = std.c.close(fd);
        setNoDelay(fd);
        var val: c_int = 0;
        var len: std.posix.socklen_t = @sizeOf(c_int);
        const rc = std.c.getsockopt(fd, std.posix.IPPROTO.TCP, std.posix.TCP.NODELAY, &val, &len);
        try testing.expect(rc == 0);
        try testing.expect(val != 0);
    }
}

test "setNoDelay: a connection the peer has already reset is harmless" {
    var threaded = Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const addr: net.IpAddress = .{ .ip4 = .loopback(0) };
    var srv = try addr.listen(io, .{});
    defer srv.socket.close(io);

    const client = try sevSocket();
    var client_open = true;
    defer if (client_open) sevCloseFd(client);
    try testing.expect(sevConnect(client, srv.socket.address.getPort()));
    const conn = try srv.accept(io);
    defer conn.close(io);

    // Zero linger: close sends a RST instead of a FIN.
    const linger = std.posix.linger{ .onoff = 1, .linger = 0 };
    try std.posix.setsockopt(client, std.posix.SOL.SOCKET, std.posix.SO.LINGER, std.mem.asBytes(&linger));
    sevCloseFd(client);
    client_open = false;

    // The client sent no data, so the socket turns readable when the RST arrives.
    var pfd = [_]std.posix.pollfd{.{ .fd = conn.socket.handle, .events = std.posix.POLL.IN, .revents = 0 }};
    try testing.expectEqual(@as(usize, 1), try std.posix.poll(&pfd, 5000));

    // macOS refuses the option on such a socket; without this errno the call
    // below would prove nothing.
    if (builtin.os.tag == .macos) {
        const one: c_int = 1;
        const rc = std.c.setsockopt(conn.socket.handle, std.posix.IPPROTO.TCP, std.posix.TCP.NODELAY, &one, @sizeOf(c_int));
        try testing.expectEqual(std.posix.E.INVAL, std.posix.errno(rc));
    }
    setNoDelay(conn.socket.handle);
}

/// An `Io` whose first `fail_left` accepts fail with `err`, then behave.
const FailingAccept = struct {
    inner: Io,
    vtable: Io.VTable,
    fail_left: std.atomic.Value(usize),
    calls: std.atomic.Value(usize) = .init(0),
    sleeps: std.atomic.Value(usize) = .init(0),
    err: net.Server.AcceptError,

    fn init(inner: Io, n: usize, err: net.Server.AcceptError) FailingAccept {
        var vt = inner.vtable.*;
        vt.netAccept = accept;
        vt.sleep = sleep;
        return .{ .inner = inner, .vtable = vt, .fail_left = .init(n), .err = err };
    }
    /// `self` must stay put while the returned `Io` is in use. The userdata has to
    /// be the inner one for all other calls, so ours is found through `current`.
    fn io(self: *FailingAccept) Io {
        current = self;
        return .{ .userdata = self.inner.userdata, .vtable = &self.vtable };
    }
    var current: *FailingAccept = undefined;
    fn accept(userdata: ?*anyopaque, fd: net.Socket.Handle, options: net.Server.AcceptOptions) net.Server.AcceptError!net.Socket {
        const self = current;
        _ = self.calls.fetchAdd(1, .acq_rel);
        const left = self.fail_left.load(.acquire);
        if (left > 0) {
            self.fail_left.store(left - 1, .release);
            return self.err;
        }
        return self.inner.vtable.netAccept(userdata, fd, options);
    }
    fn sleep(userdata: ?*anyopaque, timeout: Io.Timeout) Io.Cancelable!void {
        _ = current.sleeps.fetchAdd(1, .acq_rel);
        return current.inner.vtable.sleep(userdata, timeout);
    }
};

test "acceptLoop: accept errors do not stop the server" {
    const Row = struct { err: net.Server.AcceptError, waits: bool };
    // Every member of the set except the two that end the loop (next test).
    const rows = [_]Row{
        .{ .err = error.ProcessFdQuotaExceeded, .waits = true },
        .{ .err = error.SystemFdQuotaExceeded, .waits = true },
        .{ .err = error.SystemResources, .waits = true },
        .{ .err = error.NetworkDown, .waits = true },
        .{ .err = error.WouldBlock, .waits = true },
        .{ .err = error.BlockedByFirewall, .waits = true },
        .{ .err = error.Unexpected, .waits = true },
        .{ .err = error.ConnectionAborted, .waits = false },
        .{ .err = error.ProtocolFailure, .waits = false },
    };
    for (rows) |row| for ([_]usize{ 0, 1 }) |cap| {
        var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
        defer threaded.deinit();
        var failing = FailingAccept.init(threaded.io(), 2, row.err);
        const io = failing.io();

        var db = Db{ .msg = "pong" };
        // max_in_flight = 1: a permit lost on the error path would block for good.
        var app = try TestApp.init(testing.allocator, &db, .{ .max_in_flight = cap });
        defer app.deinit();
        try app.get("/ping", pingHandler);
        const port: u16 = 18469;
        var loop_fut = startTestApp(io, &app, port);
        defer {
            app.requestShutdown(io);
            loop_fut.await(io);
        }
        var rb: [2048]u8 = undefined;
        const r = doRequest(io, port, "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &rb);
        try testing.expect(std.mem.endsWith(u8, r, "pong"));
        try testing.expect(failing.calls.load(.acquire) >= 3);
        try testing.expectEqual(@as(usize, if (row.waits) 2 else 0), failing.sleeps.load(.acquire));
    };
}

test "acceptLoop: a listening socket shut down elsewhere, or a cancelation, ends it" {
    for ([_]net.Server.AcceptError{ error.SocketNotListening, error.Canceled }) |err| {
        var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
        defer threaded.deinit();
        var failing = FailingAccept.init(threaded.io(), 1, err);
        const io = failing.io();

        var db = Db{ .msg = "pong" };
        var app = try TestApp.init(testing.allocator, &db, .{});
        defer app.deinit();
        try app.bind(io, .{ .ip4 = .loopback(18470) });
        app.acceptLoop(io); // returns
        try testing.expectEqual(@as(usize, 1), failing.calls.load(.acquire));
    }
}

/// Open `n` connections that send nothing, then time one request.
fn timeRequestBehindIdle(comptime n: usize, opts: Io.Threaded.InitOptions, port: u16) !u64 {
    var threaded = Io.Threaded.init(testing.allocator, opts);
    defer threaded.deinit();
    const io = threaded.io();
    // The client side must not share the server's task limit.
    var client_threaded = Io.Threaded.init(testing.allocator, .{});
    defer client_threaded.deinit();
    const cio = client_threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .idle_timeout_ms = 3000 });
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.bind(io, .{ .ip4 = .loopback(port) });
    const loop = try std.Thread.spawn(.{}, TestApp.acceptLoop, .{ &app, io });
    defer {
        app.requestShutdown(io);
        loop.join();
    }

    var idle: [n]net.Stream = undefined;
    for (&idle) |*s| {
        var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
        s.* = try addr.connect(cio, .{ .mode = .stream });
    }
    defer for (idle) |s| s.close(cio);

    const t0 = nowNs(cio);
    var rb: [2048]u8 = undefined;
    const r = doRequest(cio, port, "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &rb);
    const ms: u64 = @intCast(@divTrunc(nowNs(cio) - t0, std.time.ns_per_ms));
    try testing.expect(std.mem.endsWith(u8, r, "pong"));
    return ms;
}

test "acceptLoop: idle connections beyond the Io's async limit do not hold up others" {
    // .limited(1) is what a two-core machine gets by default.
    try testing.expect(try timeRequestBehindIdle(4, .{ .async_limit = .limited(1) }, 18471) < 2000);
}

test "acceptLoop: an Io without concurrency still serves" {
    _ = try timeRequestBehindIdle(0, .{ .async_limit = .nothing, .concurrent_limit = .nothing }, 18472);
}

test "Options: tcp_nodelay defaults on (opt-out)" {
    try testing.expect((Options{}).tcp_nodelay);
    try testing.expect(!(Options{ .tcp_nodelay = false }).tcp_nodelay);
}

test "request id: generated, echoed, and exposed to handler" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .request_id = true });
    defer app.deinit();
    try app.get("/rid", ridHandler);
    const port: u16 = 18192;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /rid HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "x-request-id: ") != null);

    var rb2: [2048]u8 = undefined;
    const r2 = doRequest(io, port, "GET /rid HTTP/1.1\r\nHost: x\r\nX-Request-Id: abc-123\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, r2, "x-request-id: abc-123\r\n") != null);
    try testing.expect(std.mem.endsWith(u8, r2, "abc-123"));

    var rb3: [2048]u8 = undefined;
    const r3 = doRequest(io, port, "GET /rid HTTP/1.1\r\nHost: x\r\nX-Request-Id: bad id!\r\n\r\n", &rb3);
    try testing.expect(std.mem.indexOf(u8, r3, "bad id!") == null);
    try testing.expect(std.mem.indexOf(u8, r3, "x-request-id: ") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "request id: disabled by default -> no header, empty value" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/rid", ridHandler);
    const port: u16 = 18193;
    var loop_fut = startTestApp(io, &app, port);
    var rb: [2048]u8 = undefined;
    const r = doRequest(io, port, "GET /rid HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "x-request-id:") == null);
    app.requestShutdown(io);
    loop_fut.await(io);
}

// ---------------------------------------------------------------------------
// Counters shared between the capped / uncapped in-flight tests.
// ---------------------------------------------------------------------------
const InFlightState = struct {
    in_flight: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    max_seen: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    /// Io handle so the handler can sleep without requiring OS-level sleep API.
    io: Io,
};

fn inFlightHandler(s: State(*InFlightState)) !Response {
    const c = s.value;
    const prev = c.in_flight.fetchAdd(1, .acq_rel);
    const cur = prev + 1;
    // CAS-max: update max_seen if cur is larger.
    var old = c.max_seen.load(.acquire);
    while (old < cur) {
        old = c.max_seen.cmpxchgWeak(old, cur, .acq_rel, .acquire) orelse break;
    }
    // Park briefly so multiple requests overlap in the server.
    Io.sleep(c.io, .{ .nanoseconds = 5 * std.time.ns_per_ms }, .awake) catch {};
    _ = c.in_flight.fetchSub(1, .acq_rel);
    return Response.text("ok");
}

test "max_in_flight: cap holds under concurrent load" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var state = InFlightState{ .io = io };
    const InFlightApp = App(*InFlightState);
    var app = try InFlightApp.init(testing.allocator, &state, .{ .max_in_flight = 2 });
    defer app.deinit();
    try app.get("/work", inFlightHandler);

    const port: u16 = 18194;
    app.bind(io, .{ .ip4 = .loopback(port) }) catch unreachable;
    var loop_fut = io.async(InFlightApp.acceptLoop, .{ &app, io });

    // Spawn 8 concurrent client tasks, all fire simultaneously.
    var group: Io.Group = .init;
    const N = 8;
    var bufs: [N][2048]u8 = undefined;
    var results: [N][]const u8 = undefined;
    const Ctx = struct {
        io: Io,
        port: u16,
        buf: *[2048]u8,
        result: *[]const u8,
        fn run(self: *@This()) void {
            self.result.* = doRequest(self.io, self.port, "GET /work HTTP/1.1\r\nHost: x\r\n\r\n", self.buf);
        }
    };
    var ctxs: [N]Ctx = undefined;
    for (0..N) |i| {
        ctxs[i] = .{ .io = io, .port = port, .buf = &bufs[i], .result = &results[i] };
        group.async(io, Ctx.run, .{&ctxs[i]});
    }
    group.await(io) catch unreachable;

    // All 8 must have succeeded.
    for (0..N) |i| {
        try testing.expect(std.mem.indexOf(u8, results[i], "200 OK") != null);
        try testing.expect(std.mem.endsWith(u8, results[i], "ok"));
    }
    // The cap must have held: never more than 2 simultaneous in-flight.
    const observed_max = state.max_seen.load(.acquire);
    try testing.expect(observed_max <= 2);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "max_in_flight: default (0) is unbounded — all requests succeed" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var state = InFlightState{ .io = io };
    const InFlightApp = App(*InFlightState);
    var app = try InFlightApp.init(testing.allocator, &state, .{}); // max_in_flight = 0
    defer app.deinit();
    try app.get("/work", inFlightHandler);

    const port: u16 = 18195;
    app.bind(io, .{ .ip4 = .loopback(port) }) catch unreachable;
    var loop_fut = io.async(InFlightApp.acceptLoop, .{ &app, io });

    var group: Io.Group = .init;
    const N = 8;
    var bufs: [N][2048]u8 = undefined;
    var results: [N][]const u8 = undefined;
    const Ctx = struct {
        io: Io,
        port: u16,
        buf: *[2048]u8,
        result: *[]const u8,
        fn run(self: *@This()) void {
            self.result.* = doRequest(self.io, self.port, "GET /work HTTP/1.1\r\nHost: x\r\n\r\n", self.buf);
        }
    };
    var ctxs: [N]Ctx = undefined;
    for (0..N) |i| {
        ctxs[i] = .{ .io = io, .port = port, .buf = &bufs[i], .result = &results[i] };
        group.async(io, Ctx.run, .{&ctxs[i]});
    }
    group.await(io) catch unreachable;

    // All 8 must succeed (unbounded — no drops, no hangs).
    for (0..N) |i| {
        try testing.expect(std.mem.indexOf(u8, results[i], "200 OK") != null);
        try testing.expect(std.mem.endsWith(u8, results[i], "ok"));
    }
    // Prove the harness genuinely produces concurrency: with no cap and 8
    // concurrent clients each sleeping 5 ms, at least 2 must overlap.  This
    // makes the capped test's `<= 2` assertion meaningful by contrast.
    try testing.expect(state.max_seen.load(.acquire) >= 2);

    app.requestShutdown(io);
    loop_fut.await(io);
}

// ---------------------------------------------------------------------------
// Chunked-streaming + keep-alive tests (threaded backend)
// ---------------------------------------------------------------------------

/// Read exactly one chunked HTTP response from `r`: headers + body up to and
/// including the `0\r\n\r\n` terminator. Copies into `out` and consumes from
/// the reader buffer. Returns the slice of `out` that was filled.
fn readChunkedResp(r: *Io.Reader, out: []u8) []const u8 {
    // Fill until we have the full header block.
    while (std.mem.indexOf(u8, r.buffered(), "\r\n\r\n") == null) {
        r.fillMore() catch break;
    }
    // Fill until we have the chunked terminator "0\r\n\r\n".
    while (std.mem.indexOf(u8, r.buffered(), "0\r\n\r\n") == null) {
        r.fillMore() catch break;
    }
    const term = (std.mem.indexOf(u8, r.buffered(), "0\r\n\r\n") orelse return out[0..0]) + 5;
    const total = @min(term, out.len);
    @memcpy(out[0..total], r.buffered()[0..total]);
    r.toss(total);
    return out[0..total];
}

const TwoChunks = struct { n: usize };
fn twoChunksNext(c: *TwoChunks, buf: []u8) response.PullResult {
    if (c.n == 0) return .done;
    const payload = if (c.n == 2) "one" else "two";
    c.n -= 1;
    @memcpy(buf[0..payload.len], payload);
    return .{ .chunk = payload.len };
}
fn twoChunksPullHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const c = try a.value.create(TwoChunks);
    c.* = .{ .n = 2 };
    return Response.streamPull(TwoChunks, c, twoChunksNext, "text/plain");
}

test "streaming: persistent pull-stream uses chunked framing and keeps connection alive" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/chunks", twoChunksPullHandler);
    try app.get("/ping", pingHandler);

    const port: u16 = 18200;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    // First request: persistent HTTP/1.1 to the pull-stream route.
    cw.interface.writeAll("GET /chunks HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;

    var out1: [2048]u8 = undefined;
    const r1 = readChunkedResp(&cr.interface, &out1);

    // Response head must advertise chunked + keep-alive.
    try testing.expect(std.mem.indexOf(u8, r1, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "transfer-encoding: chunked") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "connection: keep-alive") != null);

    // Body must contain the two framed chunks and the terminator.
    try testing.expect(std.mem.indexOf(u8, r1, "3\r\none\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "3\r\ntwo\r\n") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "0\r\n\r\n") != null);

    // Second request on the SAME connection — proves keep-alive worked.
    cw.interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;
    var out2: [1024]u8 = undefined;
    const r2 = readResp(&cr.interface, &out2);
    try testing.expect(std.mem.indexOf(u8, r2, "200 OK") != null);
    try testing.expect(std.mem.endsWith(u8, r2, "pong"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "streaming: persistent push-stream uses chunked framing and keeps connection alive" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/push", streamHandler);
    try app.get("/ping", pingHandler);

    const port: u16 = 18220;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    // First request: persistent HTTP/1.1 to the PUSH-stream route (Response.stream).
    cw.interface.writeAll("GET /push HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;

    var out1: [2048]u8 = undefined;
    const r1 = readChunkedResp(&cr.interface, &out1);

    // Head must advertise chunked + keep-alive (push streamer on a persistent client).
    try testing.expect(std.mem.indexOf(u8, r1, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "transfer-encoding: chunked") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "connection: keep-alive") != null);

    // Body must contain the streamed lines (chunk-framed) and the terminator.
    try testing.expect(std.mem.indexOf(u8, r1, "line0") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "line2") != null);
    try testing.expect(std.mem.indexOf(u8, r1, "0\r\n\r\n") != null);

    // Second request on the SAME connection — proves keep-alive after a push stream.
    cw.interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;
    var out2: [1024]u8 = undefined;
    const r2 = readResp(&cr.interface, &out2);
    try testing.expect(std.mem.indexOf(u8, r2, "200 OK") != null);
    try testing.expect(std.mem.endsWith(u8, r2, "pong"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

// ---------------------------------------------------------------------------
// Cross-platform socket helpers for serveEvented tests
// (std.posix lacks socket/connect/close in Zig 0.16; use linux.* or std.c.*)
// ---------------------------------------------------------------------------

/// True when the evented reactor is available on this platform.
const evented_supported = switch (builtin.os.tag) {
    .linux, .macos, .ios, .tvos, .watchos, .visionos, .maccatalyst, .driverkit, .freebsd, .dragonfly, .netbsd, .openbsd => true,
    else => false,
};

/// Create a blocking TCP socket.  Returns fd; caller must sev_closeFd.
fn sevSocket() !i32 {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        const rc = linux.socket(std.posix.AF.INET, std.posix.SOCK.STREAM | std.posix.SOCK.CLOEXEC, 0);
        if (linux.errno(rc) != .SUCCESS) return error.SocketFailed;
        return @intCast(rc);
    } else {
        const rc = std.c.socket(std.posix.AF.INET, std.posix.SOCK.STREAM, 0);
        if (rc < 0) return error.SocketFailed;
        return rc;
    }
}

/// Close a socket fd.
fn sevCloseFd(fd: i32) void {
    if (builtin.os.tag == .linux) {
        _ = std.os.linux.close(@intCast(fd));
    } else {
        _ = std.c.close(fd);
    }
}

/// Connect fd to localhost:port (blocking).  Returns false on failure.
fn sevConnect(fd: i32, port: u16) bool {
    armRecvTimeout(fd);
    var sa_in = std.posix.sockaddr.in{
        .family = std.posix.AF.INET,
        .port = std.mem.nativeToBig(u16, port),
        .addr = std.mem.nativeToBig(u32, 0x7F000001),
        .zero = @splat(0),
    };
    if (builtin.os.tag == .linux) {
        const rc = std.os.linux.connect(@intCast(fd), @ptrCast(&sa_in), @sizeOf(std.posix.sockaddr.in));
        return std.os.linux.errno(rc) == .SUCCESS;
    } else {
        const rc = std.c.connect(fd, @ptrCast(&sa_in), @sizeOf(std.posix.sockaddr.in));
        return rc == 0;
    }
}

/// Sleep for `ms` milliseconds (cross-platform).
fn sevSleep(ms: u64) void {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        const ts = linux.timespec{
            .sec = @intCast(ms / 1000),
            .nsec = @intCast((ms % 1000) * std.time.ns_per_ms),
        };
        _ = linux.nanosleep(&ts, null);
    } else {
        const ts = std.c.timespec{
            .sec = @intCast(ms / 1000),
            .nsec = @intCast((ms % 1000) * std.time.ns_per_ms),
        };
        _ = std.c.nanosleep(&ts, null);
    }
}

/// Write all bytes of `data` to `fd`.
fn sevWrite(fd: i32, data: []const u8) !void {
    var sent: usize = 0;
    while (sent < data.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.write(@intCast(fd), data[sent..].ptr, data.len - sent))
        else
            std.c.write(fd, data[sent..].ptr, data.len - sent);
        if (n <= 0) return error.SendFailed;
        sent += @intCast(n);
    }
}

/// Read bytes from a blocking `fd` into `buf` until a complete HTTP response.
fn sevRecvFull(fd: i32, buf: []u8) []u8 {
    var total: usize = 0;
    while (total < buf.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(fd), buf[total..].ptr, buf.len - total))
        else
            std.c.read(fd, buf[total..].ptr, buf.len - total);
        if (n <= 0) break;
        total += @intCast(n);
        if (std.mem.indexOf(u8, buf[0..total], "\r\n\r\n")) |sep| {
            if (std.mem.indexOf(u8, buf[0 .. sep + 4], "content-length: ")) |cl_start| {
                const after = buf[cl_start + "content-length: ".len .. sep + 4];
                const end = std.mem.indexOfAny(u8, after, "\r\n") orelse after.len;
                const clen = std.fmt.parseInt(usize, after[0..end], 10) catch 0;
                if (total - (sep + 4) >= clen) break;
            } else break;
        }
    }
    return buf[0..total];
}

/// Shut down the client's sending side (FIN), keep reading.
fn sevShutdownSend(fd: i32) void {
    if (builtin.os.tag == .linux) {
        _ = std.os.linux.shutdown(@intCast(fd), std.os.linux.SHUT.WR);
    } else {
        _ = std.c.shutdown(fd, std.c.SHUT.WR);
    }
}

/// Poll until localhost:port accepts a connection (up to max_attempts * 10ms).
fn sevWaitListening(port: u16, max_attempts: usize) void {
    var i: usize = 0;
    while (i < max_attempts) : (i += 1) {
        sevSleep(10);
        const tfd = sevSocket() catch continue;
        if (sevConnect(tfd, port)) {
            sevCloseFd(tfd);
            break;
        }
        sevCloseFd(tfd);
    }
}

// ---------------------------------------------------------------------------
// serveEvented tests
// ---------------------------------------------------------------------------

test "serveEvented: returns EventedUnsupported on non-Linux" {
    // This test only runs on platforms where the reactor is unsupported
    // (Windows, wasm). On Linux and macOS/BSD the reactor is supported and
    // serveEvented would actually start — so we skip there.
    const reactor_supported = switch (builtin.os.tag) {
        .linux, .macos, .ios, .tvos, .watchos, .visionos, .maccatalyst, .driverkit, .freebsd, .dragonfly, .netbsd, .openbsd => true,
        else => false,
    };
    if (reactor_supported) return error.SkipZigTest;

    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();

    const addr = net.IpAddress{ .ip4 = .loopback(19000) };
    try testing.expectError(error.EventedUnsupported, app.serveEvented(io, addr, .{}));
}

test "serveEvented: 2-worker integration — keep-alive requests across 3 routes" {
    // Runs on Linux (epoll) and macOS/BSD (kqueue). Skip on unsupported platforms.
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "hello" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/", pingHandler);
    try app.get("/users/:id", echoId);
    try app.post("/echo", pingHandler);

    const port: u16 = 18200;
    const addr = net.IpAddress{ .ip4 = .loopback(port) };

    const ServeCtx = struct {
        app: *TestApp,
        io: Io,
        addr: net.IpAddress,
        err: ?anyerror = null,
    };
    var serve_ctx = ServeCtx{ .app = &app, .io = undefined, .addr = addr };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    serve_ctx.io = srv_threaded.io();

    const ServeThread = struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, ctx.addr, .{ .workers = 2 }) catch |e| {
                ctx.err = e;
            };
        }
    };
    const srv_thread = try std.Thread.spawn(.{}, ServeThread.run, .{&serve_ctx});

    sevWaitListening(port, 50);

    const N_THREADS = 5;
    const N_REQS_PER_THREAD = 10;
    const Total = N_THREADS * N_REQS_PER_THREAD;

    var correct = std.atomic.Value(usize).init(0);

    const ClientCtx = struct {
        port: u16,
        correct: *std.atomic.Value(usize),
    };

    const ClientThread = struct {
        fn run(ctx: *ClientCtx) void {
            const cfd = sevSocket() catch return;
            defer sevCloseFd(cfd);
            if (!sevConnect(cfd, ctx.port)) return;

            var buf: [8192]u8 = undefined;
            var i: usize = 0;
            while (i < N_REQS_PER_THREAD) : (i += 1) {
                sevWrite(cfd, "GET / HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n") catch return;
                const resp = sevRecvFull(cfd, &buf);
                if (std.mem.indexOf(u8, resp, "200") != null and
                    std.mem.indexOf(u8, resp, "hello") != null)
                {
                    _ = ctx.correct.fetchAdd(1, .monotonic);
                }
            }
        }
    };

    var client_threads: [N_THREADS]std.Thread = undefined;
    var client_ctxs: [N_THREADS]ClientCtx = undefined;
    for (0..N_THREADS) |i| {
        client_ctxs[i] = .{ .port = port, .correct = &correct };
        client_threads[i] = try std.Thread.spawn(.{}, ClientThread.run, .{&client_ctxs[i]});
    }
    for (0..N_THREADS) |i| client_threads[i].join();

    try testing.expectEqual(Total, correct.load(.acquire));

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());

    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
}

test "serveEvented: observer fires for each request" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "hello" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);

    var cap = ObsCapture{};
    try app.observe(.{ .context = &cap, .func = obsCapture });

    const port: u16 = 18201;
    const addr = net.IpAddress{ .ip4 = .loopback(port) };

    const ServeCtx = struct {
        app: *TestApp,
        io: Io,
        addr: net.IpAddress,
        err: ?anyerror = null,
    };
    var serve_ctx = ServeCtx{ .app = &app, .io = undefined, .addr = addr };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    serve_ctx.io = srv_threaded.io();

    const ServeThread = struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, ctx.addr, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    };
    const srv_thread = try std.Thread.spawn(.{}, ServeThread.run, .{&serve_ctx});

    sevWaitListening(port, 50);

    const cfd = try sevSocket();
    try testing.expect(sevConnect(cfd, port));
    defer sevCloseFd(cfd);

    var buf1: [2048]u8 = undefined;
    try sevWrite(cfd, "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n");
    _ = sevRecvFull(cfd, &buf1);

    var buf2: [2048]u8 = undefined;
    try sevWrite(cfd, "GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    _ = sevRecvFull(cfd, &buf2);

    sevSleep(20);

    try testing.expect(cap.count >= 2);
    try testing.expectEqual(@as(u16, 404), cap.status);

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
}

test "serveEvented: request_id generated and echoed" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .request_id = true });
    defer app.deinit();
    try app.get("/rid", ridHandler);

    const port: u16 = 18202;
    const addr = net.IpAddress{ .ip4 = .loopback(port) };

    const ServeCtx = struct {
        app: *TestApp,
        io: Io,
        addr: net.IpAddress,
        err: ?anyerror = null,
    };
    var serve_ctx = ServeCtx{ .app = &app, .io = undefined, .addr = addr };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    serve_ctx.io = srv_threaded.io();

    const ServeThread = struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, ctx.addr, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    };
    const srv_thread = try std.Thread.spawn(.{}, ServeThread.run, .{&serve_ctx});

    sevWaitListening(port, 50);

    const cfd = try sevSocket();
    try testing.expect(sevConnect(cfd, port));
    defer sevCloseFd(cfd);

    // 1. No incoming x-request-id → server generates one and echoes it.
    var buf1: [2048]u8 = undefined;
    try sevWrite(cfd, "GET /rid HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n");
    const r1 = sevRecvFull(cfd, &buf1);
    try testing.expect(std.mem.indexOf(u8, r1, "x-request-id: ") != null);

    // 2. Valid incoming x-request-id → server echoes it unchanged.
    var buf2: [2048]u8 = undefined;
    try sevWrite(cfd, "GET /rid HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\nX-Request-Id: abc-123\r\n\r\n");
    const r2 = sevRecvFull(cfd, &buf2);
    try testing.expect(std.mem.indexOf(u8, r2, "x-request-id: abc-123\r\n") != null);
    try testing.expect(std.mem.endsWith(u8, r2, "abc-123"));

    // 3. Invalid incoming x-request-id → server replaces with generated id.
    var buf3: [2048]u8 = undefined;
    try sevWrite(cfd, "GET /rid HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Request-Id: bad id!\r\n\r\n");
    const r3 = sevRecvFull(cfd, &buf3);
    try testing.expect(std.mem.indexOf(u8, r3, "bad id!") == null);
    try testing.expect(std.mem.indexOf(u8, r3, "x-request-id: ") != null);

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
}

// ---------------------------------------------------------------------------
// Threaded pull-stream backoff + idle-cap tests
// ---------------------------------------------------------------------------

/// A counter-driven pull producer for the backoff tests.
/// Behaviour is controlled by two counters:
///   - `zeros_left`: how many chunk(0) calls before we return real data
///   - chunks are returned from `payloads[payload_idx]` in order, then .done
const BackoffProducer = struct {
    zeros_left: usize,
    payload_idx: usize,
    payloads: []const []const u8,

    fn next(self: *BackoffProducer, buf: []u8) response.PullResult {
        if (self.zeros_left > 0) {
            self.zeros_left -= 1;
            return .{ .chunk = 0 };
        }
        if (self.payload_idx >= self.payloads.len) return .done;
        const p = self.payloads[self.payload_idx];
        self.payload_idx += 1;
        @memcpy(buf[0..p.len], p);
        return .{ .chunk = p.len };
    }
};

fn backoffHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const c = try a.value.create(BackoffProducer);
    c.* = .{ .zeros_left = 2, .payload_idx = 0, .payloads = &[_][]const u8{ "hello", "world" } };
    return Response.streamPull(BackoffProducer, c, BackoffProducer.next, "text/plain");
}

/// A producer that returns chunk(0) forever (idle-cap test).
const InfiniteZeroProducer = struct {
    fn next(_: *InfiniteZeroProducer, _: []u8) response.PullResult {
        return .{ .chunk = 0 };
    }
};

fn idleCapHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const c = try a.value.create(InfiniteZeroProducer);
    c.* = .{};
    return Response.streamPull(InfiniteZeroProducer, c, InfiniteZeroProducer.next, "text/plain");
}

/// A producer that returns chunk(0) once then "ok" then .done.
const ZeroOnceThenOkProducer = struct {
    called: bool = false,
    done: bool = false,

    fn next(self: *ZeroOnceThenOkProducer, buf: []u8) response.PullResult {
        if (!self.called) {
            self.called = true;
            return .{ .chunk = 0 };
        }
        if (!self.done) {
            self.done = true;
            const p = "ok";
            @memcpy(buf[0..p.len], p);
            return .{ .chunk = p.len };
        }
        return .done;
    }
};

fn zeroOnceThenOkHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const c = try a.value.create(ZeroOnceThenOkProducer);
    c.* = .{};
    return Response.streamPull(ZeroOnceThenOkProducer, c, ZeroOnceThenOkProducer.next, "text/plain");
}

test "threaded pull-stream backoff: chunk(0) x2 then data completes correctly" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .stream_repoll_ms = 1, .idle_timeout_ms = 50 });
    defer app.deinit();
    try app.get("/backoff", backoffHandler);

    const port: u16 = 18210;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    cw.interface.writeAll("GET /backoff HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;

    var out: [4096]u8 = undefined;
    const r = readChunkedResp(&cr.interface, &out);

    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r, "transfer-encoding: chunked") != null);
    try testing.expect(std.mem.indexOf(u8, r, "hello") != null);
    try testing.expect(std.mem.indexOf(u8, r, "world") != null);
    // The stream must end with the chunked terminator.
    try testing.expect(std.mem.indexOf(u8, r, "0\r\n\r\n") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "threaded pull-stream idle cap: truncates without chunked terminator" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    // idle cap of 5 ms; repoll every 1 ms so the cap fires quickly.
    var app = try TestApp.init(testing.allocator, &db, .{ .stream_repoll_ms = 1, .stream_idle_timeout_ms = 5, .idle_timeout_ms = 50 });
    defer app.deinit();
    try app.get("/idle", idleCapHandler);

    const port: u16 = 18211;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    cw.interface.writeAll("GET /idle HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;

    // Read until the connection closes (idle cap triggers hard close).
    while (true) {
        cr.interface.fillMore() catch break;
    }
    const received = cr.interface.buffered();

    // Must contain 200 OK header.
    try testing.expect(std.mem.indexOf(u8, received, "200 OK") != null);
    // Must NOT contain the chunked terminator (truncated).
    try testing.expect(std.mem.indexOf(u8, received, "0\r\n\r\n") == null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "threaded pull-stream repoll_ms=0: no-sleep path still completes" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    // repoll_ms=0 → legacy busy-loop; stream still completes.
    var app = try TestApp.init(testing.allocator, &db, .{ .stream_repoll_ms = 0, .idle_timeout_ms = 50 });
    defer app.deinit();
    try app.get("/legacy", zeroOnceThenOkHandler);

    const port: u16 = 18212;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    cw.interface.writeAll("GET /legacy HTTP/1.1\r\nHost: x\r\n\r\n") catch unreachable;
    cw.interface.flush() catch unreachable;

    var out: [4096]u8 = undefined;
    const r = readChunkedResp(&cr.interface, &out);

    try testing.expect(std.mem.indexOf(u8, r, "200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, r, "ok") != null);
    try testing.expect(std.mem.indexOf(u8, r, "0\r\n\r\n") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn headersGetHandler(h: Headers) Response {
    return Response.text(h.get("x-test") orelse "");
}

fn headersGetAllHandler(a: Alloc, h: Headers) !Response {
    const vals = try h.getAll(a.value, "x-dup");
    const out = try std.fmt.allocPrint(a.value, "{d}", .{vals.len});
    return Response.text(out);
}

test "Headers extractor: get() echoes first matching header value" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/hdr", headersGetHandler);

    const port: u16 = 18213;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [1024]u8 = undefined;
    const r = doRequest(io, port, "GET /hdr HTTP/1.1\r\nHost: x\r\nX-Test: hi\r\n\r\n", &rb);
    try testing.expect(std.mem.endsWith(u8, r, "hi"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "Headers extractor: getAll() counts duplicate headers" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/hdrall", headersGetAllHandler);

    const port: u16 = 18214;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [1024]u8 = undefined;
    const r = doRequest(io, port, "GET /hdrall HTTP/1.1\r\nHost: x\r\nX-Dup: a\r\nX-Dup: b\r\n\r\n", &rb);
    try testing.expect(std.mem.endsWith(u8, r, "2"));

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn setCookieHandler(a: Alloc) anyerror!Response {
    return Response.text("ok").withCookie(a.value, .{ .name = "sid", .value = "xyz", .http_only = true });
}

test "e2e: handler sets a cookie via withCookie" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/cookie", setCookieHandler);

    const port: u16 = 18215;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [1024]u8 = undefined;
    const r = doRequest(io, port, "GET /cookie HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "set-cookie: sid=xyz; HttpOnly\r\n") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "e2e: cors preflight 204 and actual request gets allow-origin" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.use(cors_mod.cors(TestApp.Context, .{ .origins = .any }));
    try app.get("/x", pingHandler);

    const port: u16 = 18222;
    var loop_fut = startTestApp(io, &app, port);

    // Preflight: OPTIONS with Origin + Access-Control-Request-Method → 204 + allow-methods.
    var rb1: [1024]u8 = undefined;
    const pre = doRequest(io, port, "OPTIONS /x HTTP/1.1\r\nHost: x\r\nOrigin: https://a.com\r\nAccess-Control-Request-Method: GET\r\n\r\n", &rb1);
    try testing.expect(std.mem.indexOf(u8, pre, "HTTP/1.1 204") != null);
    try testing.expect(std.mem.indexOf(u8, pre, "access-control-allow-methods:") != null);

    // Actual: GET with Origin → access-control-allow-origin: *.
    var rb2: [1024]u8 = undefined;
    const act = doRequest(io, port, "GET /x HTTP/1.1\r\nHost: x\r\nOrigin: https://a.com\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, act, "access-control-allow-origin: *\r\n") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "e2e: OPTIONS on GET-only route without CORS returns 204 with allow header" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    // No CORS middleware — the server answers OPTIONS itself: 204 + allow.
    try app.get("/x", pingHandler);

    const port: u16 = 18223;
    var loop_fut = startTestApp(io, &app, port);

    var rb: [1024]u8 = undefined;
    const r = doRequest(io, port, "OPTIONS /x HTTP/1.1\r\nHost: x\r\n\r\n", &rb);
    try testing.expect(std.mem.indexOf(u8, r, "HTTP/1.1 204") != null);
    try testing.expect(std.mem.indexOf(u8, r, "allow: GET, HEAD, OPTIONS\r\n") != null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn bigHandler() Response {
    return Response.text(repeat("x", 2000));
}
fn smallHandler() Response {
    return Response.text("hi");
}

test "e2e: gzip compresses a large text response when accepted" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.use(compress_mod.compress(TestApp.Context, .{}));
    try app.get("/big", bigHandler);
    try app.get("/small", smallHandler);

    const port: u16 = 18224;
    var loop_fut = startTestApp(io, &app, port);

    // Large body + Accept-Encoding: gzip → content-encoding: gzip in response.
    var rb1: [4096]u8 = undefined;
    const big = doRequest(io, port, "GET /big HTTP/1.1\r\nHost: x\r\nAccept-Encoding: gzip\r\n\r\n", &rb1);
    try testing.expect(std.mem.indexOf(u8, big, "content-encoding: gzip\r\n") != null);

    // Small body (below min_length) → no content-encoding header.
    var rb2: [4096]u8 = undefined;
    const small = doRequest(io, port, "GET /small HTTP/1.1\r\nHost: x\r\nAccept-Encoding: gzip\r\n\r\n", &rb2);
    try testing.expect(std.mem.indexOf(u8, small, "content-encoding: gzip") == null);

    app.requestShutdown(io);
    loop_fut.await(io);
}

fn wsEchoOnMessage(conn: *ws_mod.WsConn, frame: ws_mod.Frame) void {
    conn.send(frame.opcode, frame.payload) catch {};
}
fn wsEchoHandler(sock: @import("extract/websocket.zig").WebSocket) Response {
    return sock.onUpgrade(.{ .on_message = wsEchoOnMessage });
}

test "end-to-end: websocket upgrade, handshake, and echo" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ws", wsEchoHandler);

    const port: u16 = 18097;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    // 1. Send the handshake and assert 101 + accept value.
    const upgrade_req =
        "GET /ws HTTP/1.1\r\nHost: x\r\n" ++
        "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    cw.interface.writeAll(upgrade_req) catch unreachable;
    cw.interface.flush() catch unreachable;
    var tries1: usize = 0;
    while (std.mem.indexOf(u8, cr.interface.buffered(), "\r\n\r\n") == null) : (tries1 += 1) {
        if (tries1 > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch unreachable;
    }
    const head_end = std.mem.indexOf(u8, cr.interface.buffered(), "\r\n\r\n").? + 4;
    const head = cr.interface.buffered()[0..head_end];
    try testing.expect(std.mem.indexOf(u8, head, "101 Switching Protocols") != null);
    try testing.expect(std.mem.indexOf(u8, head, "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != null);
    cr.interface.toss(head_end);

    // 2. Send a masked text frame "hi" (zero mask key -> payload bytes unchanged).
    const text_frame = [_]u8{ 0x81, 0x82, 0x00, 0x00, 0x00, 0x00, 'h', 'i' };
    cw.interface.writeAll(&text_frame) catch unreachable;
    cw.interface.flush() catch unreachable;

    // 3. Read the echoed unmasked server frame: 0x81, 0x02, 'h', 'i'.
    var tries2: usize = 0;
    while (cr.interface.buffered().len < 4) : (tries2 += 1) {
        if (tries2 > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch unreachable;
    }
    try testing.expectEqualSlices(u8, &[_]u8{ 0x81, 0x02, 'h', 'i' }, cr.interface.buffered()[0..4]);
    cr.interface.toss(4);

    // 4. Send a masked close frame; the server ends the loop and closes the socket.
    const close_frame = [_]u8{ 0x88, 0x80, 0x00, 0x00, 0x00, 0x00 };
    cw.interface.writeAll(&close_frame) catch unreachable;
    cw.interface.flush() catch unreachable;
    // The server replies with an (empty) close frame before closing.
    var triesC: usize = 0;
    while (cr.interface.buffered().len < 2) : (triesC += 1) {
        if (triesC > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch break;
    }
    try testing.expectEqualSlices(u8, &[_]u8{ 0x88, 0x00 }, cr.interface.buffered()[0..2]);
    cr.interface.toss(2);
    // Then the server closes -> EOF.
    const eof = blk: {
        cr.interface.fillMore() catch break :blk true;
        break :blk cr.interface.buffered().len == 0;
    };
    try testing.expect(eof);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "end-to-end: websocket fragmentation, ping, and close (threaded)" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ws", wsEchoHandler);

    const port: u16 = 18100;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    // 1. Send the handshake and assert 101 + accept value.
    const upgrade_req =
        "GET /ws HTTP/1.1\r\nHost: x\r\n" ++
        "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    cw.interface.writeAll(upgrade_req) catch unreachable;
    cw.interface.flush() catch unreachable;
    var tries1: usize = 0;
    while (std.mem.indexOf(u8, cr.interface.buffered(), "\r\n\r\n") == null) : (tries1 += 1) {
        if (tries1 > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch unreachable;
    }
    const head_end = std.mem.indexOf(u8, cr.interface.buffered(), "\r\n\r\n").? + 4;
    const head = cr.interface.buffered()[0..head_end];
    try testing.expect(std.mem.indexOf(u8, head, "101 Switching Protocols") != null);
    try testing.expect(std.mem.indexOf(u8, head, "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != null);
    cr.interface.toss(head_end);

    // 2. Fragmented message: text fin=0 "Hel" + continuation fin=1 "lo" -> echoed whole "Hello".
    const frag1 = [_]u8{ 0x01, 0x83, 0x00, 0x00, 0x00, 0x00, 'H', 'e', 'l' }; // opcode text(0x1), fin=0
    const frag2 = [_]u8{ 0x80, 0x82, 0x00, 0x00, 0x00, 0x00, 'l', 'o' }; // opcode continuation(0x0), fin=1
    cw.interface.writeAll(&frag1) catch unreachable;
    cw.interface.writeAll(&frag2) catch unreachable;
    cw.interface.flush() catch unreachable;
    var t1: usize = 0;
    while (cr.interface.buffered().len < 7) : (t1 += 1) {
        if (t1 > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch unreachable;
    }
    // server echoes the whole message as one text frame: 0x81, 0x05, "Hello"
    try testing.expectEqualSlices(u8, &[_]u8{ 0x81, 0x05, 'H', 'e', 'l', 'l', 'o' }, cr.interface.buffered()[0..7]);
    cr.interface.toss(7);

    // 3. Ping -> pong. masked ping (0x89) "pq" -> server sends pong (0x8A) "pq".
    const ping = [_]u8{ 0x89, 0x82, 0x00, 0x00, 0x00, 0x00, 'p', 'q' };
    cw.interface.writeAll(&ping) catch unreachable;
    cw.interface.flush() catch unreachable;
    var t2: usize = 0;
    while (cr.interface.buffered().len < 4) : (t2 += 1) {
        if (t2 > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch unreachable;
    }
    try testing.expectEqualSlices(u8, &[_]u8{ 0x8A, 0x02, 'p', 'q' }, cr.interface.buffered()[0..4]);
    cr.interface.toss(4);

    // 4. Close -> close-reply then EOF. masked close (0x88) with code 1000.
    const close = [_]u8{ 0x88, 0x82, 0x00, 0x00, 0x00, 0x00, 0x03, 0xE8 };
    cw.interface.writeAll(&close) catch unreachable;
    cw.interface.flush() catch unreachable;
    var t3: usize = 0;
    while (cr.interface.buffered().len < 4) : (t3 += 1) {
        if (t3 > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch unreachable;
    }
    // server echoes a close frame (0x88) with the same code, then closes.
    try testing.expectEqualSlices(u8, &[_]u8{ 0x88, 0x02, 0x03, 0xE8 }, cr.interface.buffered()[0..4]);
    cr.interface.toss(4);
    // After the close-reply, the server closes -> EOF.
    const eof = blk: {
        cr.interface.fillMore() catch break :blk true;
        break :blk cr.interface.buffered().len == 0;
    };
    try testing.expect(eof);

    app.requestShutdown(io);
    loop_fut.await(io);
}

test "observe: upgrade request is recorded with status 101" {
    // .async_limit = .unlimited: a real thread per concurrent task regardless of
    // host cores. The default (cpu_count-1) runs excess io.async tasks inline on
    // the caller, deadlocking high-concurrency tests on low-core CI runners.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ws", wsEchoHandler);

    var cap = ObsCapture{};
    try app.observe(.{ .context = &cap, .func = obsCapture });

    const port: u16 = 18098;
    var loop_fut = startTestApp(io, &app, port);

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = caddr.connect(io, .{ .mode = .stream }) catch unreachable;
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var rb: [4096]u8 = undefined;
    var cr = cs.reader(io, &rb);
    var wb: [512]u8 = undefined;
    var cw = cs.writer(io, &wb);

    const upgrade_req =
        "GET /ws HTTP/1.1\r\nHost: x\r\n" ++
        "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    cw.interface.writeAll(upgrade_req) catch unreachable;
    cw.interface.flush() catch unreachable;

    // Wait for 101 response head.
    var tries: usize = 0;
    while (std.mem.indexOf(u8, cr.interface.buffered(), "\r\n\r\n") == null) : (tries += 1) {
        if (tries > 1000) return error.TestTimeout;
        cr.interface.fillMore() catch unreachable;
    }

    // Send a close frame to end the WS session cleanly.
    const close_frame = [_]u8{ 0x88, 0x80, 0x00, 0x00, 0x00, 0x00 };
    cw.interface.writeAll(&close_frame) catch unreachable;
    cw.interface.flush() catch unreachable;
    // Drain until EOF so the server has finished the handler before we check.
    while (true) cr.interface.fillMore() catch break;

    app.requestShutdown(io);
    loop_fut.await(io);

    // Observer must have recorded the upgrade as status 101.
    try testing.expectEqual(@as(u16, 101), cap.status);
    try testing.expect(cap.count >= 1);
}

test "end-to-end (evented): websocket upgrade, handshake, and echo" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ws", wsEchoHandler);

    const port: u16 = 18099;
    const addr = net.IpAddress{ .ip4 = .loopback(port) };

    const ServeCtx = struct {
        app: *TestApp,
        io: Io,
        addr: net.IpAddress,
        err: ?anyerror = null,
    };
    var serve_ctx = ServeCtx{ .app = &app, .io = undefined, .addr = addr };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    serve_ctx.io = srv_threaded.io();

    const ServeThread = struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, ctx.addr, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    };
    const srv_thread = try std.Thread.spawn(.{}, ServeThread.run, .{&serve_ctx});

    sevWaitListening(port, 50);

    const cfd = try sevSocket();
    defer sevCloseFd(cfd);
    try testing.expect(sevConnect(cfd, port));

    // 1. Send the WebSocket upgrade request.
    const upgrade_req =
        "GET /ws HTTP/1.1\r\nHost: x\r\n" ++
        "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    try sevWrite(cfd, upgrade_req);

    // 2. Read the 101 response head.
    var head_buf: [1024]u8 = undefined;
    var head_total: usize = 0;
    var head_tries: usize = 0;
    while (std.mem.indexOf(u8, head_buf[0..head_total], "\r\n\r\n") == null) : (head_tries += 1) {
        if (head_tries > 1000) return error.TestTimeout;
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(cfd), head_buf[head_total..].ptr, head_buf.len - head_total))
        else
            std.c.read(cfd, head_buf[head_total..].ptr, head_buf.len - head_total);
        if (n <= 0) return error.UnexpectedEof;
        head_total += @intCast(n);
    }
    const head_end = std.mem.indexOf(u8, head_buf[0..head_total], "\r\n\r\n").? + 4;
    try testing.expect(std.mem.indexOf(u8, head_buf[0..head_end], "101 Switching Protocols") != null);
    try testing.expect(std.mem.indexOf(u8, head_buf[0..head_end], "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != null);

    // 3. Send a masked text frame "hi" (zero mask key → payload bytes unchanged).
    const text_frame = [_]u8{ 0x81, 0x82, 0x00, 0x00, 0x00, 0x00, 'h', 'i' };
    try sevWrite(cfd, &text_frame);

    // 4. Read the echoed unmasked server frame: 0x81, 0x02, 'h', 'i'.
    var echo_buf: [64]u8 = undefined;
    var echo_total: usize = 0;
    var echo_tries: usize = 0;
    while (echo_total < 4) : (echo_tries += 1) {
        if (echo_tries > 1000) return error.TestTimeout;
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(cfd), echo_buf[echo_total..].ptr, echo_buf.len - echo_total))
        else
            std.c.read(cfd, echo_buf[echo_total..].ptr, echo_buf.len - echo_total);
        if (n <= 0) return error.UnexpectedEof;
        echo_total += @intCast(n);
    }
    try testing.expectEqualSlices(u8, &[_]u8{ 0x81, 0x02, 'h', 'i' }, echo_buf[0..4]);

    // 5. Shutdown.
    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
}

test "end-to-end (evented): websocket fragmentation, ping, and close" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ws", wsEchoHandler);

    const port: u16 = 18101;
    const addr = net.IpAddress{ .ip4 = .loopback(port) };

    const ServeCtx = struct {
        app: *TestApp,
        io: Io,
        addr: net.IpAddress,
        err: ?anyerror = null,
    };
    var serve_ctx = ServeCtx{ .app = &app, .io = undefined, .addr = addr };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    serve_ctx.io = srv_threaded.io();

    const ServeThread = struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, ctx.addr, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    };
    const srv_thread = try std.Thread.spawn(.{}, ServeThread.run, .{&serve_ctx});

    sevWaitListening(port, 50);

    const cfd = try sevSocket();
    defer sevCloseFd(cfd);
    try testing.expect(sevConnect(cfd, port));

    // 1. Send the WebSocket upgrade request.
    const upgrade_req =
        "GET /ws HTTP/1.1\r\nHost: x\r\n" ++
        "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    try sevWrite(cfd, upgrade_req);

    // 2. Read the 101 response head.
    var head_buf: [1024]u8 = undefined;
    var head_total: usize = 0;
    var head_tries: usize = 0;
    while (std.mem.indexOf(u8, head_buf[0..head_total], "\r\n\r\n") == null) : (head_tries += 1) {
        if (head_tries > 1000) return error.TestTimeout;
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(cfd), head_buf[head_total..].ptr, head_buf.len - head_total))
        else
            std.c.read(cfd, head_buf[head_total..].ptr, head_buf.len - head_total);
        if (n <= 0) return error.UnexpectedEof;
        head_total += @intCast(n);
    }
    const head_end = std.mem.indexOf(u8, head_buf[0..head_total], "\r\n\r\n").? + 4;
    try testing.expect(std.mem.indexOf(u8, head_buf[0..head_end], "101 Switching Protocols") != null);
    try testing.expect(std.mem.indexOf(u8, head_buf[0..head_end], "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != null);

    // 3. Fragmented message: text fin=0 "Hel" + continuation fin=1 "lo" -> echoed whole "Hello".
    const frag1 = [_]u8{ 0x01, 0x83, 0x00, 0x00, 0x00, 0x00, 'H', 'e', 'l' }; // opcode text(0x1), fin=0
    const frag2 = [_]u8{ 0x80, 0x82, 0x00, 0x00, 0x00, 0x00, 'l', 'o' }; // opcode continuation(0x0), fin=1
    try sevWrite(cfd, &frag1);
    try sevWrite(cfd, &frag2);
    var frag_buf: [64]u8 = undefined;
    var frag_total: usize = 0;
    var t1: usize = 0;
    while (frag_total < 7) : (t1 += 1) {
        if (t1 > 1000) return error.TestTimeout;
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(cfd), frag_buf[frag_total..].ptr, frag_buf.len - frag_total))
        else
            std.c.read(cfd, frag_buf[frag_total..].ptr, frag_buf.len - frag_total);
        if (n <= 0) return error.UnexpectedEof;
        frag_total += @intCast(n);
    }
    // server echoes the whole message as one text frame: 0x81, 0x05, "Hello"
    try testing.expectEqualSlices(u8, &[_]u8{ 0x81, 0x05, 'H', 'e', 'l', 'l', 'o' }, frag_buf[0..7]);

    // 4. Ping -> pong. masked ping (0x89) "pq" -> server sends pong (0x8A) "pq".
    const ping = [_]u8{ 0x89, 0x82, 0x00, 0x00, 0x00, 0x00, 'p', 'q' };
    try sevWrite(cfd, &ping);
    var pong_buf: [64]u8 = undefined;
    var pong_total: usize = 0;
    var t2: usize = 0;
    while (pong_total < 4) : (t2 += 1) {
        if (t2 > 1000) return error.TestTimeout;
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(cfd), pong_buf[pong_total..].ptr, pong_buf.len - pong_total))
        else
            std.c.read(cfd, pong_buf[pong_total..].ptr, pong_buf.len - pong_total);
        if (n <= 0) return error.UnexpectedEof;
        pong_total += @intCast(n);
    }
    try testing.expectEqualSlices(u8, &[_]u8{ 0x8A, 0x02, 'p', 'q' }, pong_buf[0..4]);

    // 5. Close -> close-reply then EOF. masked close (0x88) with code 1000.
    const close = [_]u8{ 0x88, 0x82, 0x00, 0x00, 0x00, 0x00, 0x03, 0xE8 };
    try sevWrite(cfd, &close);
    var close_buf: [64]u8 = undefined;
    var close_total: usize = 0;
    var t3: usize = 0;
    while (close_total < 4) : (t3 += 1) {
        if (t3 > 1000) return error.TestTimeout;
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(cfd), close_buf[close_total..].ptr, close_buf.len - close_total))
        else
            std.c.read(cfd, close_buf[close_total..].ptr, close_buf.len - close_total);
        if (n <= 0) return error.UnexpectedEof;
        close_total += @intCast(n);
    }
    // server echoes a close frame (0x88) with the same code, then closes.
    try testing.expectEqualSlices(u8, &[_]u8{ 0x88, 0x02, 0x03, 0xE8 }, close_buf[0..4]);

    // After the close-reply, the server closes the connection -> EOF (read returns 0).
    // Bounded retry so a server regression (no close) fails fast instead of hanging.
    var t4: usize = 0;
    while (true) : (t4 += 1) {
        if (t4 > 1000) return error.TestTimeout;
        var eof_buf: [1]u8 = undefined;
        const eof_n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(cfd), eof_buf[0..].ptr, 1))
        else
            std.c.read(cfd, eof_buf[0..].ptr, 1);
        if (eof_n > 0) return error.TestUnexpectedResult; // server kept socket open
        break; // eof_n == 0 -> EOF, as expected
    }

    // 6. Shutdown.
    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
}

// ---------------------------------------------------------------------------
// Native TLS (serveTls) end-to-end tests. Ports 18300-18319 only.
// ---------------------------------------------------------------------------
const tls_lib = @import("tls");
const tls_fx = struct {
    const ec_cert = @embedFile("testdata/tls/ec_cert.pem");
    const ec_key = @embedFile("testdata/tls/ec_key.pem");
    const ec2_key = @embedFile("testdata/tls/ec2_key.pem");
    const rsa_cert = @embedFile("testdata/tls/rsa_cert.pem");
    const rsa_key = @embedFile("testdata/tls/rsa_key.pem");
    /// Repo-relative: the unit-test run step's cwd is pinned to the build root.
    const ec_path: tls_mod.Tls = .{
        .cert = .{ .path = "src/testdata/tls/ec_cert.pem" },
        .key = .{ .path = "src/testdata/tls/ec_key.pem" },
    };
    const ec_pem: tls_mod.Tls = .{ .cert = .{ .pem = ec_cert }, .key = .{ .pem = ec_key } };
    const rsa_pem: tls_mod.Tls = .{ .cert = .{ .pem = rsa_cert }, .key = .{ .pem = rsa_key } };
};

/// loadTls + bind + spawn the accept loop (the TLS twin of startTestApp).
fn startTlsTestApp(io: Io, app: *TestApp, port: u16, cfg: tls_mod.Tls) !Io.Future(void) {
    try app.loadTls(io, cfg);
    return startTestApp(io, app, port);
}

/// Test-only TLS client over tls.zig's client side. Heap-allocated and never
/// moved: tls.Connection keeps pointers to sock_r/sock_w, rd points at conn.
const TlsTestClient = struct {
    stream: net.Stream,
    sock_r: net.Stream.Reader,
    sock_w: net.Stream.Writer,
    conn: tls_lib.Connection,
    rd: tls_lib.Connection.Reader,
    root_ca: std.crypto.Certificate.Bundle,
    rng_src: std.Random.IoSource,
    in_buf: [tls_lib.input_buffer_len]u8,
    out_buf: [tls_lib.output_buffer_len]u8,
    plain: []u8,

    const Opts = struct {
        cert_pem: []const u8 = tls_fx.ec_cert,
        alpn: []const []const u8 = &.{"http/1.1"},
        strict_close_notify: bool = false,
        /// Plaintext reader buffer; readResp needs a whole response in it.
        plain_len: usize = 16 * 1024,
    };

    fn connect(io: Io, port: u16, o: Opts) !*TlsTestClient {
        const gpa = testing.allocator;
        const c = try gpa.create(TlsTestClient);
        errdefer gpa.destroy(c);
        c.plain = try gpa.alloc(u8, o.plain_len);
        errdefer gpa.free(c.plain);
        var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
        c.stream = try caddr.connect(io, .{ .mode = .stream });
        errdefer c.stream.close(io);
        armRecvTimeout(c.stream.socket.handle);
        c.root_ca = try tls_lib.config.cert.fromSlice(gpa, io, o.cert_pem);
        errdefer c.root_ca.deinit(gpa);
        c.rng_src = .{ .io = io };
        c.sock_r = c.stream.reader(io, &c.in_buf);
        c.sock_w = c.stream.writer(io, &c.out_buf);
        c.conn = try tls_lib.client(&c.sock_r.interface, &c.sock_w.interface, .{
            .host = "localhost",
            .root_ca = c.root_ca,
            .alpn_protocols = o.alpn,
            .rng = c.rng_src.interface(),
            .now = Io.Clock.real.now(io),
            .strict_close_notify = o.strict_close_notify,
        });
        c.rd = c.conn.reader(c.plain);
        return c;
    }

    fn send(c: *TlsTestClient, bytes: []const u8) !void {
        try c.conn.writeAll(bytes);
    }

    fn reader(c: *TlsTestClient) *Io.Reader {
        return &c.rd.interface;
    }

    fn deinit(c: *TlsTestClient, io: Io) void {
        const gpa = testing.allocator;
        c.conn.close() catch {};
        c.stream.close(io);
        c.root_ca.deinit(gpa);
        gpa.free(c.plain);
        gpa.destroy(c);
    }
};

/// One request on a fresh TLS connection; the response is copied into out.
fn tlsRequest(io: Io, port: u16, o: TlsTestClient.Opts, raw: []const u8, out: []u8) ![]const u8 {
    const c = try TlsTestClient.connect(io, port, o);
    defer c.deinit(io);
    try c.send(raw);
    return readResp(c.reader(), out);
}

const CountObs = struct {
    n: std.atomic.Value(usize) = .init(0),
    fn func(ctx: *anyopaque, _: observe_mod.AccessRecord) void {
        const s: *CountObs = @ptrCast(@alignCast(ctx));
        _ = s.n.fetchAdd(1, .monotonic);
    }
};

/// Read until the server closes (EOF/reset), bounded by 2 s. Returns the
/// elapsed ms and how many bytes arrived (copied into got).
fn waitServerClose(io: Io, sock: net.Socket, got: []u8) !struct { ms: i96, n: usize } {
    const t0 = nowNs(io);
    var n: usize = 0;
    while (true) {
        if (nowNs(io) - t0 > 2_000_000_000) return error.TestTimeout;
        const msg = sock.receiveTimeout(io, got[n..], msTimeout(100)) catch |e| switch (e) {
            error.Timeout => continue,
            else => break, // reset counts as closed
        };
        if (msg.data.len == 0) break;
        n += msg.data.len;
    }
    return .{ .ms = @divTrunc(nowNs(io) - t0, 1_000_000), .n = n };
}

test "tls: GET over TLS (EC, path) + POST" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.post("/echo", echoBody);
    const port: u16 = 18300;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_path);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    var rb1: [2048]u8 = undefined;
    const r1 = try tlsRequest(io, port, .{}, "GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n", &rb1);
    try testing.expect(std.mem.startsWith(u8, r1, "HTTP/1.1 200 OK"));
    try testing.expect(std.mem.endsWith(u8, r1, "pong"));

    var rb2: [2048]u8 = undefined;
    const r2 = try tlsRequest(io, port, .{}, "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 11\r\n\r\nhello world", &rb2);
    try testing.expect(std.mem.startsWith(u8, r2, "HTTP/1.1 200 OK"));
    try testing.expect(std.mem.endsWith(u8, r2, "hello world"));
}

test "tls: GET over TLS (RSA, pem)" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong-rsa" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    const port: u16 = 18301;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.rsa_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    var rb: [2048]u8 = undefined;
    const r = try tlsRequest(io, port, .{ .cert_pem = tls_fx.rsa_cert }, "GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n", &rb);
    try testing.expect(std.mem.startsWith(u8, r, "HTTP/1.1 200 OK"));
    try testing.expect(std.mem.endsWith(u8, r, "pong-rsa"));
}

test "tls: keep-alive — two requests on one TLS connection" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.get("/users/:id", echoId);
    const port: u16 = 18302;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    {
        // Scoped: the client must close before shutdown, or the server's
        // keep-alive read waits out idle_timeout_ms before the drain finishes.
        const c = try TlsTestClient.connect(io, port, .{});
        defer c.deinit(io);
        try c.send("GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o1: [2048]u8 = undefined;
        const r1 = readResp(c.reader(), &o1);
        try testing.expect(std.mem.startsWith(u8, r1, "HTTP/1.1 200 OK"));
        try testing.expect(std.mem.indexOf(u8, r1, "connection: keep-alive") != null);
        try testing.expect(std.mem.endsWith(u8, r1, "pong"));
        try c.send("GET /users/42 HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o2: [2048]u8 = undefined;
        const r2 = readResp(c.reader(), &o2);
        try testing.expect(std.mem.startsWith(u8, r2, "HTTP/1.1 200 OK"));
        try testing.expect(std.mem.endsWith(u8, r2, "forty-two"));
    }
}

test "tls: 64 KiB request and response bodies round-trip across many records" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_buffer_size = 96 * 1024 });
    defer app.deinit();
    try app.post("/echo", echoBody);
    const port: u16 = 18303;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    const n = 64 * 1024;
    const head = "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 65536\r\n\r\n";
    const req = try testing.allocator.alloc(u8, head.len + n);
    defer testing.allocator.free(req);
    @memcpy(req[0..head.len], head);
    for (req[head.len..], 0..) |*b, i| b.* = @intCast(i % 251);

    {
        // Scoped: the client must close before shutdown, or the server's
        // keep-alive read waits out idle_timeout_ms before the drain finishes.
        const c = try TlsTestClient.connect(io, port, .{ .plain_len = 96 * 1024 });
        defer c.deinit(io);
        try c.send(req);
        const out = try testing.allocator.alloc(u8, 96 * 1024);
        defer testing.allocator.free(out);
        const r = readResp(c.reader(), out);
        try testing.expect(std.mem.startsWith(u8, r, "HTTP/1.1 200 OK"));
        try testing.expectEqual(@as(usize, n), parseClen(r));
        try testing.expect(r.len > n);
        try testing.expectEqualSlices(u8, req[head.len..], r[r.len - n ..]);
    }
}

test "tls: push, pull, and SSE streaming use chunked framing over TLS" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/push", streamHandler);
    try app.get("/chunks", twoChunksPullHandler);
    try app.get("/events", sseHandler);
    try app.get("/ping", pingHandler);
    const port: u16 = 18304;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    {
        // Scoped: the client must close before shutdown, or the server's
        // keep-alive read waits out idle_timeout_ms before the drain finishes.
        const c = try TlsTestClient.connect(io, port, .{});
        defer c.deinit(io);

        try c.send("GET /push HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o1: [4096]u8 = undefined;
        const r1 = readChunkedResp(c.reader(), &o1);
        try testing.expect(std.mem.indexOf(u8, r1, "transfer-encoding: chunked") != null);
        try testing.expect(std.mem.endsWith(u8, r1, "12\r\nline0\nline1\nline2\n\r\n0\r\n\r\n"));

        try c.send("GET /chunks HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o2: [4096]u8 = undefined;
        const r2 = readChunkedResp(c.reader(), &o2);
        try testing.expect(std.mem.endsWith(u8, r2, "3\r\none\r\n3\r\ntwo\r\n0\r\n\r\n"));

        try c.send("GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o3: [4096]u8 = undefined;
        const r3 = readChunkedResp(c.reader(), &o3);
        try testing.expect(std.mem.indexOf(u8, r3, "content-type: text/event-stream\r\n") != null);
        try testing.expect(std.mem.indexOf(u8, r3, "event: tick\nid: 1\ndata: hi\n\n") != null);

        // Still alive after three streams.
        try c.send("GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o4: [1024]u8 = undefined;
        try testing.expect(std.mem.endsWith(u8, readResp(c.reader(), &o4), "pong"));
    }
}

test "tls: wss — WebSocket handshake and echo over TLS" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ws", wsEchoHandler);
    const port: u16 = 18305;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    {
        // Scoped: the client must close before shutdown, or the server's
        // keep-alive read waits out idle_timeout_ms before the drain finishes.
        const c = try TlsTestClient.connect(io, port, .{});
        defer c.deinit(io);
        const r = c.reader();
        try c.send("GET /ws HTTP/1.1\r\nHost: localhost\r\n" ++
            "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n");
        var tries: usize = 0;
        while (std.mem.indexOf(u8, r.buffered(), "\r\n\r\n") == null) : (tries += 1) {
            if (tries > 1000) return error.TestTimeout;
            try r.fillMore();
        }
        const head_end = std.mem.indexOf(u8, r.buffered(), "\r\n\r\n").? + 4;
        try testing.expect(std.mem.startsWith(u8, r.buffered(), "HTTP/1.1 101 Switching Protocols"));
        try testing.expect(std.mem.indexOf(u8, r.buffered()[0..head_end], "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != null);
        r.toss(head_end);

        // Two echoes: both post-upgrade reads go through the TLS path.
        inline for (.{ "hi", "yo" }) |m| {
            try c.send(&[_]u8{ 0x81, 0x82, 0, 0, 0, 0, m[0], m[1] });
            tries = 0;
            while (r.buffered().len < 4) : (tries += 1) {
                if (tries > 1000) return error.TestTimeout;
                try r.fillMore();
            }
            try testing.expectEqualSlices(u8, &[_]u8{ 0x81, 0x02, m[0], m[1] }, r.buffered()[0..4]);
            r.toss(4);
        }
        try c.send(&[_]u8{ 0x88, 0x80, 0, 0, 0, 0 });
        tries = 0;
        while (r.buffered().len < 2) : (tries += 1) {
            if (tries > 1000) return error.TestTimeout;
            r.fillMore() catch break;
        }
        try testing.expectEqualSlices(u8, &[_]u8{ 0x88, 0x00 }, r.buffered()[0..2]);
    }
}

test "tls: Context.secure + Forwarded report https (untrusted)" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/scheme", schemeHandler);
    const port: u16 = 18306;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    var rb: [1024]u8 = undefined;
    // A spoofed header is ignored when untrusted; the connection is TLS.
    const r = try tlsRequest(io, port, .{}, "GET /scheme HTTP/1.1\r\nHost: x\r\nX-Forwarded-Proto: http\r\n\r\n", &rb);
    try testing.expect(std.mem.endsWith(u8, r, "\r\n\r\nhttps"));
}

test "tls: trusted Forwarded — missing header falls back to https, header wins" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .trust_forwarded = true });
    defer app.deinit();
    try app.get("/scheme", schemeHandler);
    const port: u16 = 18307;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    var rb1: [1024]u8 = undefined;
    const r1 = try tlsRequest(io, port, .{}, "GET /scheme HTTP/1.1\r\nHost: x\r\n\r\n", &rb1);
    try testing.expect(std.mem.endsWith(u8, r1, "\r\n\r\nhttps"));
    var rb2: [1024]u8 = undefined;
    const r2 = try tlsRequest(io, port, .{}, "GET /scheme HTTP/1.1\r\nHost: x\r\nX-Forwarded-Proto: http\r\n\r\n", &rb2);
    try testing.expect(std.mem.endsWith(u8, r2, "\r\n\r\nhttp"));
}

test "tls: ALPN negotiates http/1.1; a client without ALPN still connects" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    const port: u16 = 18308;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    {
        const c = try TlsTestClient.connect(io, port, .{ .alpn = &.{ "h2", "http/1.1" } });
        defer c.deinit(io);
        try testing.expectEqualStrings("http/1.1", c.conn.alpn_protocol.?);
        try c.send("GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o: [1024]u8 = undefined;
        try testing.expect(std.mem.endsWith(u8, readResp(c.reader(), &o), "pong"));
    }
    {
        const c = try TlsTestClient.connect(io, port, .{ .alpn = &.{} });
        defer c.deinit(io);
        try testing.expect(c.conn.alpn_protocol == null);
        try c.send("GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n");
        var o: [1024]u8 = undefined;
        try testing.expect(std.mem.startsWith(u8, readResp(c.reader(), &o), "HTTP/1.1 200 OK"));
    }
}

test "tls: handshake deadline closes a silent TCP client (no observers)" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 300 });
    defer app.deinit();
    var obs: CountObs = .{};
    try app.observe(.{ .context = &obs, .func = CountObs.func });
    try app.get("/", pingHandler);
    const port: u16 = 18309;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = try caddr.connect(io, .{ .mode = .stream });
    defer cs.close(io);
    var got: [256]u8 = undefined;
    const res = try waitServerClose(io, cs.socket, &got);
    try testing.expect(res.ms < 2000);
    try testing.expect(!std.mem.startsWith(u8, got[0..res.n], "HTTP/"));
    try testing.expectEqual(@as(usize, 0), obs.n.load(.monotonic));
}

test "tls: handshake deadline is absolute — a trickled ClientHello is cut off" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 300 });
    defer app.deinit();
    var obs: CountObs = .{};
    try app.observe(.{ .context = &obs, .func = CountObs.func });
    try app.get("/", pingHandler);
    const port: u16 = 18310;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    // A real ClientHello, produced by tls.zig's non-blocking client.
    const rng_src: std.Random.IoSource = .{ .io = io };
    var hello_cli = tls_lib.nonblock.Client.init(.{
        .rng = rng_src.interface(),
        .root_ca = .empty,
        .host = "localhost",
        .insecure_skip_verify = true,
        .now = Io.Clock.real.now(io),
    });
    var hello_buf: [tls_lib.max_ciphertext_record_len]u8 = undefined;
    const hello = (try hello_cli.run(&.{}, &hello_buf)).send;
    try testing.expect(hello.len > 20); // ≥ 2 s of trickling at 100 ms/byte

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = try caddr.connect(io, .{ .mode = .stream });
    defer cs.close(io);
    var wb: [16]u8 = undefined;
    var cw = cs.writer(io, &wb);
    const t0 = nowNs(io);
    var closed = false;
    var got: [256]u8 = undefined;
    var n: usize = 0;
    for (hello) |byte| {
        if (nowNs(io) - t0 > 2_000_000_000) break; // fail fast below if never closed
        cw.interface.writeByte(byte) catch break;
        cw.interface.flush() catch break;
        // ~100 ms between bytes, watching for the server's close meanwhile.
        const msg = cs.socket.receiveTimeout(io, got[n..], msTimeout(100)) catch |e| switch (e) {
            error.Timeout => continue,
            else => {
                closed = true;
                break;
            },
        };
        if (msg.data.len == 0) {
            closed = true;
            break;
        }
        n += msg.data.len;
    }
    if (!closed) {
        const res = try waitServerClose(io, cs.socket, got[n..]);
        n += res.n;
    }
    const ms = @divTrunc(nowNs(io) - t0, 1_000_000);
    try testing.expect(ms < 2000);
    try testing.expect(!std.mem.startsWith(u8, got[0..n], "HTTP/"));
    try testing.expectEqual(@as(usize, 0), obs.n.load(.monotonic));
}

test "tls: plaintext HTTP to a TLS port gets no HTTP response, closed by the deadline" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 300 });
    defer app.deinit();
    var obs: CountObs = .{};
    try app.observe(.{ .context = &obs, .func = CountObs.func });
    try app.get("/", pingHandler);
    const port: u16 = 18311;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = try caddr.connect(io, .{ .mode = .stream });
    defer cs.close(io);
    var wb: [64]u8 = undefined;
    var cw = cs.writer(io, &wb);
    try cw.interface.writeAll("GET / HTTP/1.1\r\n\r\n");
    try cw.interface.flush();
    var got: [256]u8 = undefined;
    const res = try waitServerClose(io, cs.socket, &got);
    try testing.expect(res.ms < 2000);
    try testing.expect(!std.mem.startsWith(u8, got[0..res.n], "HTTP/"));
    try testing.expectEqual(@as(usize, 0), obs.n.load(.monotonic));
}

test "tls: oversized head -> 431 through the TLS writer, then close_notify" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_buffer_size = 64 });
    defer app.deinit();
    try app.get("/", pingHandler);
    const port: u16 = 18312;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    {
        // Scoped: the client must close before shutdown, or the server's
        // keep-alive read waits out idle_timeout_ms before the drain finishes.
        const c = try TlsTestClient.connect(io, port, .{ .strict_close_notify = true });
        defer c.deinit(io);
        try c.send("GET / HTTP/1.1\r\nX-Long: " ++ repeat("a", 120) ++ "\r\n\r\n");
        var o: [1024]u8 = undefined;
        const r = readResp(c.reader(), &o);
        try testing.expect(std.mem.indexOf(u8, r, "431 Request Header Fields Too Large") != null);
        // strict_close_notify: a bare TCP close would be TlsConnectionTruncated.
        var tail: [64]u8 = undefined;
        try testing.expectEqual(@as(usize, 0), try c.conn.read(&tail));
    }
}

test "tls: post-handshake read timeout -> 408 through the TLS writer, then close_notify" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 300 });
    defer app.deinit();
    try app.get("/", pingHandler);
    const port: u16 = 18315;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    // Deferred so a failed expectation still drains (a skipped await would
    // hang threaded.deinit).
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    {
        const c = try TlsTestClient.connect(io, port, .{ .strict_close_notify = true });
        defer c.deinit(io);
        // Handshake done; now a partial head that never completes.
        try c.send("GET / HTTP/1.1\r\n");
        const t0 = nowNs(io);
        var o: [1024]u8 = undefined;
        const r = readResp(c.reader(), &o);
        const ms = @divTrunc(nowNs(io) - t0, 1_000_000);
        try testing.expect(std.mem.startsWith(u8, r, "HTTP/1.1 408"));
        try testing.expect(ms < 2000);
        // strict_close_notify: a bare TCP close would be TlsConnectionTruncated.
        var tail: [64]u8 = undefined;
        try testing.expectEqual(@as(usize, 0), try c.conn.read(&tail));
    }
}

test "tls: serveTls fails before binding on a bad pair; no leaks" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    const port: u16 = 18313;
    const addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    {
        var app = try TestApp.init(testing.allocator, &db, .{});
        defer app.deinit();
        try testing.expectError(error.KeyCertMismatch, app.serveTls(io, addr, .{
            .cert = .{ .pem = tls_fx.ec_cert },
            .key = .{ .pem = tls_fx.ec2_key },
        }));
        try testing.expect(app.server == null);
        try testing.expectError(error.KeyCertMismatch, app.serveTls(io, addr, .{
            .cert = .{ .pem = tls_fx.ec_cert },
            .key = .{ .pem = tls_fx.rsa_key },
        }));
        try testing.expectError(error.NoCertificate, app.serveTls(io, addr, .{
            .cert = .{ .pem = "not a certificate" },
            .key = .{ .pem = tls_fx.ec_key },
        }));
        try testing.expect(std.meta.isError(app.serveTls(io, addr, .{
            .cert = .{ .pem = tls_fx.ec_cert },
            .key = .{ .pem = "garbage" },
        })));
        try testing.expectError(error.FileNotFound, app.serveTls(io, addr, .{
            .cert = .{ .path = "src/testdata/tls/missing.pem" },
            .key = .{ .path = "src/testdata/tls/ec_key.pem" },
        }));
        try testing.expect(app.server == null);
    }
    // The port was never bound: a fresh listener (no SO_REUSEADDR) gets it.
    var a = addr;
    var srv = try a.listen(io, .{});
    srv.socket.close(io);
}

test "tls: serveTls bind failure clears the loaded pair (later serve stays plaintext)" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    const port: u16 = 18314;
    var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    // Occupy the port so serveTls's bind (after a successful loadTls) fails.
    var blocker = try addr.listen(io, .{});
    defer blocker.socket.close(io);
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try testing.expectError(error.AddressInUse, app.serveTls(io, addr, tls_fx.ec_pem));
    try testing.expect(app.tls_pair == null);
    try testing.expect(app.server == null);
}

// ---------------------------------------------------------------------------
// Strict HTTP/1.1 parsing: raw-TCP e2e table, run against BOTH backends.
// Rows cover audit items 1-10, 17, 18, 22-24, 29 (h11audit/AUDIT.md) and the
// R3/R5/R6/R7 rules, plus the R2/R4/R8/R9/R11 acceptance rows. Every row must
// get exactly one response with the expected status and connection: close,
// then EOF. Smuggling rows append a second request; it must never be served.
// Ports 18400-18401.
// ---------------------------------------------------------------------------

const StrictRow = struct {
    name: []const u8,
    raw: []const u8,
    /// Expected status code, e.g. "400".
    status: []const u8,
    /// R8: the error must arrive well before any timeout (< 200 ms).
    fast: bool = false,
};

/// Appended to smuggling rows: if the server ever treats the bytes after a
/// rejected head as a new request, a second response appears.
const smuggled = "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n";
const strict_chunked_post = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n";

const strict_e2e_rows = [_]StrictRow{
    // Audit 1/2 + R10: Content-Length must be one 1*DIGIT value.
    .{ .name = "cl_nondigit", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: abc\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "cl_neg", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: -1\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "cl_huge", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 99999999999999999999999\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "cl_list", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5, 5\r\n\r\nhello" ++ smuggled, .status = "400" },
    .{ .name = "cl_plus", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: +5\r\n\r\nhello" ++ smuggled, .status = "400" },
    .{ .name = "cl_underscore", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 1_0\r\n\r\n0123456789" ++ smuggled, .status = "400" },
    // Audit 3/4/29 + R11: Transfer-Encoding list rules.
    .{ .name = "te_gzip_only", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "te_xchunked", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: xchunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "te_chunked_gzip", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked, gzip\r\n\r\n5\r\nhello\r\n0\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "te_gzip_chunked", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip, chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n" ++ smuggled, .status = "501" },
    .{ .name = "te_chunked_10", .raw = "POST /echo HTTP/1.0\r\nConnection: keep-alive\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n" ++ smuggled, .status = "400" },
    // Audit 5/6 + R6: header names.
    .{ .name = "ws_before_colon_cl", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length : 5\r\n\r\nhello" ++ smuggled, .status = "400" },
    .{ .name = "empty_name", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\n: v\r\n\r\n", .status = "400" },
    .{ .name = "bad_name_chars", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nX(A)@: v\r\n\r\n", .status = "400" },
    .{ .name = "obs_fold", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nX-A: one\r\n two\r\n\r\n", .status = "400" },
    .{ .name = "obs_fold_colon", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nX-A: one\r\n Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n" ++ smuggled, .status = "400" },
    // Audit 7 + R7/R8: field values and line endings.
    .{ .name = "ctl_in_value", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nX-A: a\x00b\x7fc\r\n\r\n", .status = "400" },
    .{ .name = "bare_lf_in_value", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nX-A: a\nTransfer-Encoding: chunked\r\n\r\n", .status = "400" },
    .{ .name = "bare_cr_in_value", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nX-A: a\rb\r\n\r\n", .status = "400" },
    // Audit 23 + R8: an LF-only request is refused at once, not at the read timeout.
    .{ .name = "lf_only_request", .raw = "GET /ping HTTP/1.1\nHost: x\n\n", .status = "400", .fast = true },
    // Audit 8 + R13: strict chunk-size / chunk-ext.
    .{ .name = "chunk_size_plus", .raw = strict_chunked_post ++ "+5\r\nhello\r\n0\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "chunk_size_underscore", .raw = strict_chunked_post ++ "0_5\r\nhello\r\n0\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "chunk_ext_bare_lf", .raw = strict_chunked_post ++ "5;a\nb\r\nhello\r\n0\r\n\r\n" ++ smuggled, .status = "400" },
    .{ .name = "chunk_ext_ok", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5 ;a=b\r\nhello\r\n0\r\n\r\n", .status = "200" },
    // Audit 9 + R9: Host.
    .{ .name = "no_host_11", .raw = "GET /ping HTTP/1.1\r\n\r\n", .status = "400" },
    .{ .name = "two_hosts", .raw = "GET /ping HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n", .status = "400" },
    .{ .name = "host_bad", .raw = "GET /ping HTTP/1.1\r\nHost: a b\r\n\r\n", .status = "400" },
    .{ .name = "host_ipv6_port", .raw = "GET /ping HTTP/1.1\r\nHost: [::1]:8080\r\nConnection: close\r\n\r\n", .status = "200" },
    .{ .name = "http10_no_host", .raw = "GET /ping HTTP/1.0\r\n\r\n", .status = "200" },
    // Audit 10 + R3: request-target bytes and forms.
    .{ .name = "target_ctl", .raw = "GET /pi\x01ng HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    .{ .name = "target_noslash", .raw = "GET ping HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    .{ .name = "target_star_get", .raw = "GET * HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    .{ .name = "target_bad_scheme", .raw = "GET 1http://x/ping HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    .{ .name = "connect_no_port", .raw = "CONNECT example.com HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    .{ .name = "connect_origin_form", .raw = "CONNECT /ping HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    // Accepted target forms: `*` is answered by the server, the others are routed.
    .{ .name = "options_star", .raw = "OPTIONS * HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", .status = "204" },
    .{ .name = "absolute_form", .raw = "GET http://x/ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", .status = "200" },
    .{ .name = "connect_authority", .raw = "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nConnection: close\r\n\r\n", .status = "404" },
    // Audit 17 + R1: methods.
    .{ .name = "custom_method", .raw = "PURGE /ping HTTP/1.1\r\nHost: x\r\n\r\n", .status = "501" },
    .{ .name = "bad_method_token", .raw = "G@T /ping HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    .{ .name = "double_space_rl", .raw = "GET  /ping HTTP/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    // Audit 18 + R2: versions.
    .{ .name = "version_2_0", .raw = "GET /ping HTTP/2.0\r\nHost: x\r\n\r\n", .status = "505" },
    .{ .name = "version_1_2", .raw = "GET /ping HTTP/1.2\r\nHost: x\r\nConnection: close\r\n\r\n", .status = "200" },
    .{ .name = "version_lower", .raw = "GET /ping http/1.1\r\nHost: x\r\n\r\n", .status = "400" },
    // Audit 22 + R4: a request line longer than the read buffer (4 KiB here).
    .{ .name = "long_uri", .raw = "GET /ping?" ++ repeat("a", 5000) ++ " HTTP/1.1\r\nHost: x\r\n\r\n", .status = "414" },
    // Audit 24 + R5: leading empty lines are skipped.
    .{ .name = "leading_crlf", .raw = "\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", .status = "200" },
};

const strict_opts: Options = .{ .read_buffer_size = 4096 };

fn strictRoutes(app: *TestApp) !void {
    try app.get("/ping", pingHandler);
    try app.post("/echo", echoBody);
}

/// Read until the peer closes (EOF, reset or the 30 s test receive timeout).
fn sevRecvAll(fd: i32, buf: []u8) []u8 {
    var total: usize = 0;
    while (total < buf.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(fd), buf[total..].ptr, buf.len - total))
        else
            std.c.read(fd, buf[total..].ptr, buf.len - total);
        if (n <= 0) break;
        total += @intCast(n);
    }
    return buf[0..total];
}

/// Send every row on its own connection to the given port; print each
/// mismatch and return how many rows failed (callers shut the server down
/// before asserting, so a failure cannot hang the suite).
fn runStrictRows(port: u16, backend: []const u8) usize {
    var failures: usize = 0;
    for (strict_e2e_rows) |row| {
        const fd = sevSocket() catch {
            failures += 1;
            continue;
        };
        defer sevCloseFd(fd);
        if (!sevConnect(fd, port)) {
            failures += 1;
            continue;
        }
        const t0 = conn_mod.monotonicNow();
        // The server may answer and close before reading everything (414).
        sevWrite(fd, row.raw) catch {};
        var buf: [16 * 1024]u8 = undefined;
        // R6: read the response, then half-close like a real client so the
        // server's lingering close ends at once; then read on to EOF.
        const first = sevRecvFull(fd, &buf);
        const ms = @divTrunc(conn_mod.monotonicNow() - t0, std.time.ns_per_ms);
        sevShutdownSend(fd);
        const got = buf[0 .. first.len + sevRecvAll(fd, buf[first.len..]).len];

        const status_ok = got.len > 13 and std.mem.startsWith(u8, got, "HTTP/1.1 ") and
            std.mem.eql(u8, got[9..12], row.status) and got[12] == ' ';
        const close_ok = std.mem.indexOf(u8, got, "\r\nconnection: close\r\n") != null;
        const single_ok = std.mem.count(u8, got, "HTTP/1.1 ") == 1;
        const fast_ok = !row.fast or ms < 200;
        if (!(status_ok and close_ok and single_ok and fast_ok)) {
            failures += 1;
            const line_end = std.mem.indexOf(u8, got, "\r\n") orelse got.len;
            std.debug.print("strict e2e [{s}] {s}: want {s}, got \"{s}\" (close={}, responses={d}, {d} ms)\n", .{
                backend, row.name, row.status, got[0..line_end], close_ok, std.mem.count(u8, got, "HTTP/1.1 "), ms,
            });
        }
    }
    return failures;
}

test "strict parsing: e2e table (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, strict_opts);
    defer app.deinit();
    try strictRoutes(&app);

    const port: u16 = 18400;
    var loop_fut = startTestApp(io, &app, port);
    const failures = runStrictRows(port, "threaded");
    app.requestShutdown(io);
    loop_fut.await(io);
    try testing.expectEqual(@as(usize, 0), failures);
}

test "strict parsing: e2e table (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, strict_opts);
    defer app.deinit();
    try strictRoutes(&app);

    const port: u16 = 18401;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 2 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    const failures = runStrictRows(port, "evented");

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
    try testing.expectEqual(@as(usize, 0), failures);
}

// ---------------------------------------------------------------------------
// R15: response-header injection. A handler that puts CR/LF into a header
// value or a redirect target must not split the response: both backends send
// 500 + connection: close instead, observers record 500, and none of the
// injected bytes reach the wire. Ports 18402-18403.
// ---------------------------------------------------------------------------

fn injectHeaderHandler() Response {
    return .{ .body = "x", .headers = &.{.{ .name = "x-a", .value = "v\r\nX-Injected: 1" }} };
}
fn injectLocationHandler() Response {
    return Response.seeOther("/a\r\nSet-Cookie: evil=1");
}

fn injectionRoutes(app: *TestApp, cap: *ObsCapture) !void {
    try app.get("/inj-header", injectHeaderHandler);
    try app.get("/inj-location", injectLocationHandler);
    try app.observe(.{ .context = cap, .func = obsCapture });
}

/// Persistent (keep-alive) requests: the 500 must still close the connection,
/// so EOF arrives at once instead of at the idle timeout. Returns failures.
fn runInjectionRows(port: u16, backend: []const u8, cap: *const ObsCapture) usize {
    var failures: usize = 0;
    for ([_][]const u8{ "/inj-header", "/inj-location" }) |path| {
        const fd = sevSocket() catch return failures + 1;
        defer sevCloseFd(fd);
        if (!sevConnect(fd, port)) return failures + 1;
        var req_buf: [128]u8 = undefined;
        const req = std.fmt.bufPrint(&req_buf, "GET {s} HTTP/1.1\r\nHost: x\r\n\r\n", .{path}) catch unreachable;
        const t0 = conn_mod.monotonicNow();
        sevWrite(fd, req) catch {};
        var buf: [4096]u8 = undefined;
        // R6: read the response, then half-close so the lingering close ends.
        const first = sevRecvFull(fd, &buf);
        const ms = @divTrunc(conn_mod.monotonicNow() - t0, std.time.ns_per_ms);
        sevShutdownSend(fd);
        const got = buf[0 .. first.len + sevRecvAll(fd, buf[first.len..]).len];
        const ok = std.mem.startsWith(u8, got, "HTTP/1.1 500 ") and
            std.mem.indexOf(u8, got, "\r\nconnection: close\r\n") != null and
            std.mem.indexOf(u8, got, "X-Injected") == null and
            std.mem.indexOf(u8, got, "evil=1") == null and
            std.mem.count(u8, got, "HTTP/1.1 ") == 1 and
            cap.status == 500 and ms < 2000;
        if (!ok) {
            failures += 1;
            std.debug.print("injection [{s}] {s}: observer status {d}, {d} ms, got: {f}\n", .{ backend, path, cap.status, ms, std.ascii.hexEscape(got, .lower) });
        }
    }
    return failures;
}

test "response header injection: 500 + close, nothing injected (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    var cap = ObsCapture{};
    try injectionRoutes(&app, &cap);

    const port: u16 = 18402;
    var loop_fut = startTestApp(io, &app, port);
    const failures = runInjectionRows(port, "threaded", &cap);
    app.requestShutdown(io);
    loop_fut.await(io);
    try testing.expectEqual(@as(usize, 0), failures);
    try testing.expectEqual(@as(usize, 2), cap.count);
}

test "response header injection: 500 + close, nothing injected (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    var cap = ObsCapture{};
    try injectionRoutes(&app, &cap);

    const port: u16 = 18403;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    const failures = runInjectionRows(port, "evented", &cap);

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
    try testing.expectEqual(@as(usize, 0), failures);
    try testing.expectEqual(@as(usize, 2), cap.count);
}

// R16: the threaded read deadline is absolute per request. One byte every
// 100 ms used to reset a per-receive timeout forever (audit item 11); now the
// 408 arrives read_timeout_ms after the first byte. Port 18404.
test "timeout: trickled head gets 408 at read_timeout_ms from its first byte (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 500 });
    defer app.deinit();
    try app.get("/ping", pingHandler);

    const port: u16 = 18404;
    var loop_fut = startTestApp(io, &app, port);
    // Deferred so a failed expectation still drains the accept loop.
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    var caddr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var cs = try caddr.connect(io, .{ .mode = .stream });
    armRecvTimeout(cs.socket.handle);
    defer cs.close(io);
    var wb: [16]u8 = undefined;
    var cw = cs.writer(io, &wb);

    const trickle = "GET /ping HTTP/1.1\r\nHost: x\r\nX-Trickle: " ++ repeat("a", 64);
    var got: [512]u8 = undefined;
    var n: usize = 0;
    var closed = false;
    const t0 = nowNs(io);
    for (trickle) |byte| {
        if (nowNs(io) - t0 > 3_000_000_000) break; // fail fast below if never answered
        cw.interface.writeByte(byte) catch break;
        cw.interface.flush() catch break;
        // ~100 ms between bytes, watching for the server's answer meanwhile.
        const msg = cs.socket.receiveTimeout(io, got[n..], msTimeout(100)) catch |e| switch (e) {
            error.Timeout => continue,
            else => {
                closed = true;
                break;
            },
        };
        if (msg.data.len == 0) {
            closed = true;
            break;
        }
        n += msg.data.len;
        if (std.mem.indexOf(u8, got[0..n], "\r\n\r\n") != null) break;
    }
    if (!closed and std.mem.indexOf(u8, got[0..n], "\r\n\r\n") == null) {
        const res = try waitServerClose(io, cs.socket, got[n..]);
        n += res.n;
    }
    const ms = @divTrunc(nowNs(io) - t0, 1_000_000);
    try testing.expect(std.mem.startsWith(u8, got[0..n], "HTTP/1.1 408 "));
    try testing.expect(std.mem.indexOf(u8, got[0..n], "connection: close\r\n") != null);
    try testing.expect(ms < 1500);
}

// ---------------------------------------------------------------------------
// Roadmap 3b: HTTP/1.1 response semantics, end to end on both backends.
// Each row runs on its own connection; failures are printed and counted, and
// the server is shut down before asserting so a failure cannot hang the
// suite. Ports 18430 (threaded) and 18431 (evented).
// ---------------------------------------------------------------------------

fn semNoContent() Response {
    // The body must never reach the wire on a 204 (R1 rule 1).
    return .{ .status = .no_content, .body = "ignored" };
}
fn semNotModified() Response {
    return .{ .status = .not_modified, .headers = &.{
        .{ .name = "etag", .value = "\"v1\"" },
        .{ .name = "vary", .value = "accept-encoding" },
    } };
}
fn semOwnDate() Response {
    return .{ .body = "d", .headers = &.{.{ .name = "Date", .value = "Mon, 01 Jan 2024 00:00:00 GMT" }} };
}

/// Calls into the /pull and /push producers, and runs of the /echo handler.
var sem_producer_calls = std.atomic.Value(usize).init(0);
var sem_echo_runs = std.atomic.Value(usize).init(0);

fn semPullNext(c: *TwoChunks, buf: []u8) response.PullResult {
    _ = sem_producer_calls.fetchAdd(1, .monotonic);
    return twoChunksNext(c, buf);
}
fn semPull(a: Alloc) !Response {
    const c = try a.value.create(TwoChunks);
    c.* = .{ .n = 2 };
    return Response.streamPull(TwoChunks, c, semPullNext, "text/plain");
}
fn semPushWrite(c: *const Lines, w: *Io.Writer) anyerror!void {
    _ = sem_producer_calls.fetchAdd(1, .monotonic);
    return writeLines(c, w);
}
fn semPush(a: Alloc) !Response {
    const c = try a.value.create(Lines);
    c.* = .{ .n = 3 };
    return Response.stream(Lines, c, semPushWrite, "text/plain");
}
fn semEcho(b: Bytes) Response {
    _ = sem_echo_runs.fetchAdd(1, .monotonic);
    return echoBody(b);
}

const sem_opts: Options = .{ .read_buffer_size = 4096, .max_body_size = 1024 };

/// Observer records for the R10 assertions (written by the server's threads,
/// read only after shutdown).
const SemObs = struct {
    const Rec = struct { method: request.Method, path: [32]u8, path_len: usize, status: u16, bytes: usize };
    recs: [64]Rec = undefined,
    n: std.atomic.Value(usize) = .init(0),

    fn func(ctx: *anyopaque, rec: observe_mod.AccessRecord) void {
        const o: *SemObs = @ptrCast(@alignCast(ctx));
        const i = o.n.fetchAdd(1, .monotonic);
        if (i >= o.recs.len) return;
        const len = @min(rec.path.len, 32);
        o.recs[i] = .{ .method = rec.method, .path = undefined, .path_len = len, .status = rec.status, .bytes = rec.bytes };
        @memcpy(o.recs[i].path[0..len], rec.path[0..len]);
    }

    fn find(o: *const SemObs, method: request.Method, path: []const u8) ?Rec {
        const n = @min(o.n.load(.acquire), o.recs.len);
        for (o.recs[0..n]) |r| {
            if (r.method == method and std.mem.eql(u8, r.path[0..r.path_len], path)) return r;
        }
        return null;
    }
};

fn semRoutes(app: *TestApp, obs: *SemObs) !void {
    try app.get("/ping", pingHandler);
    try app.post("/echo", semEcho);
    try app.get("/nocontent", semNoContent);
    try app.get("/etag", semNotModified);
    try app.get("/pull", semPull);
    try app.get("/push", semPush);
    try app.get("/date", semOwnDate);
    try app.observe(.{ .context = obs, .func = SemObs.func });
}

/// The head of the first response in `got` (through the blank line), or all
/// of `got` when it has none.
fn semHead(got: []const u8) []const u8 {
    const he = std.mem.indexOf(u8, got, "\r\n\r\n") orelse return got;
    return got[0 .. he + 4];
}

/// How many header lines in `head` are named `name` (case-insensitive).
fn semCount(head: []const u8, name: []const u8) usize {
    var n: usize = 0;
    var it = std.mem.splitSequence(u8, head, "\r\n");
    _ = it.next(); // status line
    while (it.next()) |line| {
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        if (std.ascii.eqlIgnoreCase(line[0..colon], name)) n += 1;
    }
    return n;
}

fn semHas(head: []const u8, line: []const u8) bool {
    return std.mem.indexOf(u8, head, line) != null;
}

/// R3: `^date: (Mon|...|Sun), \d{2} (Jan|...|Dec) \d{4} \d{2}:\d{2}:\d{2} GMT\r$`.
fn semImfDate(v: []const u8) bool {
    if (v.len != 29) return false;
    const days = [_][]const u8{ "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun" };
    const months = [_][]const u8{ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };
    var day_ok = false;
    for (days) |d| day_ok = day_ok or std.mem.eql(u8, v[0..3], d);
    var mon_ok = false;
    for (months) |m| mon_ok = mon_ok or std.mem.eql(u8, v[8..11], m);
    const digits = [_]usize{ 5, 6, 12, 13, 14, 15, 17, 18, 20, 21, 23, 24 };
    for (digits) |i| if (!std.ascii.isDigit(v[i])) return false;
    return day_ok and mon_ok and std.mem.eql(u8, v[3..5], ", ") and v[7] == ' ' and v[11] == ' ' and
        v[16] == ' ' and v[19] == ':' and v[22] == ':' and std.mem.eql(u8, v[25..29], " GMT");
}

/// Exactly one `date: <IMF-fixdate>` line in `head`.
fn semDateOk(head: []const u8) bool {
    if (semCount(head, "date") != 1) return false;
    const at = std.mem.indexOf(u8, head, "\r\ndate: ") orelse return false;
    const v = head[at + "\r\ndate: ".len ..];
    const end = std.mem.indexOf(u8, v, "\r\n") orelse return false;
    return semImfDate(v[0..end]);
}

/// The last exchange's bytes, for failure diagnostics (test thread only).
var sem_last: [800]u8 = undefined;
var sem_last_len: usize = 0;
/// Whether the last exchange ended in EOF, i.e. the server closed, rather than
/// in a reset or the client's receive timeout.
var sem_last_eof: bool = false;

fn semRemember(got: []const u8) void {
    sem_last_len = @min(got.len, sem_last.len);
    @memcpy(sem_last[0..sem_last_len], got[0..sem_last_len]);
}

/// Read `buf[n..]` to EOF; record and return the whole exchange.
fn semFinish(fd: i32, buf: []u8, n: usize) []u8 {
    const rest = semRecvAllErr(fd, buf[n..]);
    sem_last_eof = !rest.reset;
    const got = buf[0 .. n + rest.data.len];
    semRemember(got);
    return got;
}

/// Connect, send `raw`, read to EOF.
fn semExchange(port: u16, raw: []const u8, buf: []u8) []u8 {
    sem_last_len = 0;
    sem_last_eof = false;
    const fd = sevSocket() catch return buf[0..0];
    defer sevCloseFd(fd);
    if (!sevConnect(fd, port)) return buf[0..0];
    sevWrite(fd, raw) catch {};
    return semFinish(fd, buf, 0);
}

/// Like `semExchange` for a terminal error: read the one response, then
/// half-close like a real client (ends the server's R6 linger), then to EOF.
fn semExchangeFin(port: u16, raw: []const u8, buf: []u8) []u8 {
    sem_last_len = 0;
    sem_last_eof = false;
    const fd = sevSocket() catch return buf[0..0];
    defer sevCloseFd(fd);
    if (!sevConnect(fd, port)) return buf[0..0];
    sevWrite(fd, raw) catch {};
    const first = sevRecvFull(fd, buf);
    sevShutdownSend(fd);
    return semFinish(fd, buf, first.len);
}

fn semRecvTimeoutMs(fd: i32, ms: u32) void {
    sock_writer.setTimeout(fd, .receive, ms);
}

/// Read until `want` bytes, EOF, an error or the socket's receive timeout.
fn semRecvAtLeast(fd: i32, buf: []u8, want: usize) []u8 {
    var total: usize = 0;
    while (total < want and total < buf.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(fd), buf[total..].ptr, buf.len - total))
        else
            std.c.read(fd, buf[total..].ptr, buf.len - total);
        if (n <= 0) break;
        total += @intCast(n);
    }
    return buf[0..total];
}

const SemRow = struct {
    name: []const u8,
    run: *const fn (port: u16) bool,
};

const sem_rows = [_]SemRow{
    // R1 rule 1: 204 carries no content-length/content-type and no body.
    .{ .name = "204_no_body", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /nocontent HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            const head = semHead(got);
            return std.mem.startsWith(u8, got, "HTTP/1.1 204 ") and semCount(head, "content-length") == 0 and
                semCount(head, "content-type") == 0 and semCount(head, "transfer-encoding") == 0 and
                semDateOk(head) and got.len == head.len;
        }
    }.f },
    // R1 rule 1: 304 keeps etag/vary, drops content-length/content-type.
    .{ .name = "304_etag", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /etag HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            const head = semHead(got);
            return std.mem.startsWith(u8, got, "HTTP/1.1 304 ") and semHas(head, "\r\netag: \"v1\"\r\n") and
                semHas(head, "\r\nvary: accept-encoding\r\n") and semCount(head, "content-length") == 0 and
                semCount(head, "content-type") == 0 and semCount(head, "transfer-encoding") == 0 and
                semDateOk(head) and got.len == head.len;
        }
    }.f },
    // R1 rule 2 + R2: HEAD runs the GET route, keeps content-length, sends no
    // body, and the connection serves a second request.
    .{ .name = "head_buffered_then_get", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "HEAD /ping HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            const head = semHead(got);
            const rest = got[head.len..];
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semHas(head, "\r\ncontent-length: 4\r\n") and
                semCount(head, "content-type") == 1 and semHas(head, "\r\nconnection: keep-alive\r\n") and
                semDateOk(head) and std.mem.startsWith(u8, rest, "HTTP/1.1 200 ") and
                std.mem.endsWith(u8, rest, "\r\n\r\npong") and std.mem.count(u8, got, "HTTP/1.1 ") == 2;
        }
    }.f },
    // R1 rule 2: HEAD on a pull stream: no length, no chunking, no body; the
    // producer does not run and the connection stays usable.
    .{ .name = "head_pull_then_get", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const calls = sem_producer_calls.load(.monotonic);
            const got = semExchange(port, "HEAD /pull HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            const head = semHead(got);
            const rest = got[head.len..];
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semCount(head, "content-length") == 0 and
                semCount(head, "transfer-encoding") == 0 and semCount(head, "content-type") == 1 and
                semHas(head, "\r\nconnection: keep-alive\r\n") and semDateOk(head) and
                std.mem.startsWith(u8, rest, "HTTP/1.1 200 ") and std.mem.endsWith(u8, rest, "\r\n\r\npong") and
                std.mem.count(u8, got, "HTTP/1.1 ") == 2 and sem_producer_calls.load(.monotonic) == calls;
        }
    }.f },
    // R1 rule 2 on a push stream (the evented push path must honour it too).
    .{ .name = "head_push_then_get", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const calls = sem_producer_calls.load(.monotonic);
            const got = semExchange(port, "HEAD /push HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            const head = semHead(got);
            const rest = got[head.len..];
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semCount(head, "content-length") == 0 and
                semCount(head, "transfer-encoding") == 0 and semHas(head, "\r\nconnection: keep-alive\r\n") and
                semDateOk(head) and std.mem.startsWith(u8, rest, "HTTP/1.1 200 ") and
                std.mem.endsWith(u8, rest, "\r\n\r\npong") and std.mem.count(u8, got, "HTTP/1.1 ") == 2 and
                sem_producer_calls.load(.monotonic) == calls;
        }
    }.f },
    // The same routes do run their producers for GET (so the counter counts).
    .{ .name = "get_streams_run_producers", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            for ([_][]const u8{ "/pull", "/push" }) |path| {
                const calls = sem_producer_calls.load(.monotonic);
                var raw: [128]u8 = undefined;
                const req = std.fmt.bufPrint(&raw, "GET {s} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", .{path}) catch return false;
                if (!std.mem.startsWith(u8, semExchange(port, req, &buf), "HTTP/1.1 200 ")) return false;
                if (sem_producer_calls.load(.monotonic) == calls) return false;
            }
            return true;
        }
    }.f },
    // R1 rule 4: an HTTP/1.0 keep-alive stream is close-delimited, never chunked;
    // only the server's close ends the body.
    .{ .name = "http10_keepalive_pull_stream", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /pull HTTP/1.0\r\nConnection: keep-alive\r\n\r\n", &buf);
            const head = semHead(got);
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semCount(head, "transfer-encoding") == 0 and
                semCount(head, "content-length") == 0 and semHas(head, "\r\nconnection: close\r\n") and
                semDateOk(head) and std.mem.eql(u8, got[head.len..], "onetwo") and sem_last_eof;
        }
    }.f },
    .{ .name = "http10_keepalive_push_stream", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /push HTTP/1.0\r\nConnection: keep-alive\r\n\r\n", &buf);
            const head = semHead(got);
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semCount(head, "transfer-encoding") == 0 and
                semCount(head, "content-length") == 0 and semHas(head, "\r\nconnection: close\r\n") and
                semDateOk(head) and std.mem.eql(u8, got[head.len..], "line0\nline1\nline2\n") and sem_last_eof;
        }
    }.f },
    // R2: a 405's Allow lists HEAD whenever it lists GET, and always OPTIONS.
    .{ .name = "405_allow_head", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "DELETE /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            const head = semHead(got);
            return std.mem.startsWith(u8, got, "HTTP/1.1 405 ") and semHas(head, "\r\nallow: GET, HEAD, OPTIONS\r\n") and semDateOk(head);
        }
    }.f },
    // R3: one date on buffered, routed-error and terminal responses.
    .{ .name = "date_200", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semDateOk(semHead(got)) and std.mem.endsWith(u8, got, "pong");
        }
    }.f },
    .{ .name = "date_404", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            return std.mem.startsWith(u8, got, "HTTP/1.1 404 ") and semDateOk(semHead(got));
        }
    }.f },
    .{ .name = "date_terminal_400", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchangeFin(port, "GET /ping HTTP/1.1\r\n\r\n", &buf);
            return std.mem.startsWith(u8, got, "HTTP/1.1 400 ") and semDateOk(semHead(got));
        }
    }.f },
    .{ .name = "date_streamed", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /pull HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semDateOk(semHead(got)) and
                std.mem.endsWith(u8, got, "\r\n\r\nonetwo") and sem_last_eof;
        }
    }.f },
    // R3: a handler-set Date is the only one sent.
    .{ .name = "date_handler_set_once", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchange(port, "GET /date HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &buf);
            const head = semHead(got);
            return std.mem.startsWith(u8, got, "HTTP/1.1 200 ") and semCount(head, "date") == 1 and
                semHas(head, "\r\nDate: Mon, 01 Jan 2024 00:00:00 GMT\r\n");
        }
    }.f },
    // R5: the client waits for the 100 before sending the body.
    .{ .name = "expect_100_continue", .run = struct {
        fn f(port: u16) bool {
            const fd = sevSocket() catch return false;
            defer sevCloseFd(fd);
            if (!sevConnect(fd, port)) return false;
            semRecvTimeoutMs(fd, 1000);
            sevWrite(fd, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n") catch return false;
            const interim = "HTTP/1.1 100 Continue\r\n\r\n";
            var buf: [4096]u8 = undefined;
            const first = semRecvAtLeast(fd, &buf, interim.len);
            const n1 = first.len;
            sevWrite(fd, "hello") catch {};
            const rest = sevRecvAll(fd, buf[n1..]);
            const got = buf[0 .. n1 + rest.len];
            semRemember(got);
            const ok = std.mem.eql(u8, first, interim) and std.mem.startsWith(u8, rest, "HTTP/1.1 200 ") and
                std.mem.endsWith(u8, rest, "hello") and std.mem.count(u8, got, "100 Continue") == 1 and
                semDateOk(semHead(rest));
            if (!ok) std.debug.print("  expect_100: first={f}\n", .{std.ascii.hexEscape(first, .lower)});
            return ok;
        }
    }.f },
    // R5: one 100 for a chunked body sent in two writes (they may arrive in one read).
    .{ .name = "expect_100_chunked_two_writes", .run = struct {
        fn f(port: u16) bool {
            const runs = sem_echo_runs.load(.monotonic);
            return continueOnce(port, "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", &.{ "5\r\nhel", "lo\r\n0\r\n\r\n" }, "hello") and
                sem_echo_runs.load(.monotonic) == runs + 1;
        }
    }.f },
    // R5: an oversized Content-Length gets 413 with no 100 first.
    .{ .name = "expect_oversized_413", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const got = semExchangeFin(port, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\nExpect: 100-continue\r\n\r\n", &buf);
            return std.mem.startsWith(u8, got, "HTTP/1.1 413 ") and std.mem.indexOf(u8, got, "100 Continue") == null and
                semHas(semHead(got), "\r\nconnection: close\r\n") and std.mem.count(u8, got, "HTTP/1.1 ") == 1;
        }
    }.f },
    // R4/R5: any other expectation gets 417 + close, without running the handler.
    .{ .name = "expect_foo_417", .run = struct {
        fn f(port: u16) bool {
            var buf: [4096]u8 = undefined;
            const runs = sem_echo_runs.load(.monotonic);
            const got = semExchangeFin(port, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: foo\r\n\r\nhello", &buf);
            const head = semHead(got);
            return std.mem.startsWith(u8, got, "HTTP/1.1 417 ") and semHas(head, "\r\nconnection: close\r\n") and
                semDateOk(head) and std.mem.count(u8, got, "HTTP/1.1 ") == 1 and std.mem.indexOf(u8, got, "hello") == null and
                sem_echo_runs.load(.monotonic) == runs;
        }
    }.f },
};

fn runSemRows(port: u16, backend: []const u8) usize {
    var failures: usize = 0;
    for (sem_rows) |row| {
        sem_last_len = 0;
        if (!row.run(port)) {
            failures += 1;
            std.debug.print("http-semantics e2e [{s}] {s}: got {f}\n", .{ backend, row.name, std.ascii.hexEscape(sem_last[0..sem_last_len], .lower) });
        }
    }
    return failures;
}

/// R10: observers see the status written and 0 bytes when no body was written.
fn semObsFailures(obs: *const SemObs, backend: []const u8) usize {
    var failures: usize = 0;
    const head = obs.find(.HEAD, "/ping");
    if (head == null or head.?.status != 200 or head.?.bytes != 0) {
        failures += 1;
        std.debug.print("http-semantics e2e [{s}] observer HEAD /ping: status {d}, bytes {d}\n", .{ backend, if (head) |h| h.status else 0, if (head) |h| h.bytes else 0 });
    }
    const nc = obs.find(.GET, "/nocontent");
    if (nc == null or nc.?.status != 204 or nc.?.bytes != 0) {
        failures += 1;
        std.debug.print("http-semantics e2e [{s}] observer GET /nocontent: status {d}, bytes {d}\n", .{ backend, if (nc) |h| h.status else 0, if (nc) |h| h.bytes else 0 });
    }
    return failures;
}

test "http semantics: e2e table (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, sem_opts);
    defer app.deinit();
    var obs = SemObs{};
    try semRoutes(&app, &obs);

    const port: u16 = 18430;
    var loop_fut = startTestApp(io, &app, port);
    const failures = runSemRows(port, "threaded");
    app.requestShutdown(io);
    loop_fut.await(io);
    const obs_failures = semObsFailures(&obs, "threaded");
    try testing.expectEqual(@as(usize, 0), failures);
    try testing.expectEqual(@as(usize, 0), obs_failures);
}

test "http semantics: e2e table (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, sem_opts);
    defer app.deinit();
    var obs = SemObs{};
    try semRoutes(&app, &obs);

    const port: u16 = 18431;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 2 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    const failures = runSemRows(port, "evented");

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    const obs_failures = semObsFailures(&obs, "evented");
    try testing.expect(serve_ctx.err == null);
    try testing.expectEqual(@as(usize, 0), failures);
    try testing.expectEqual(@as(usize, 0), obs_failures);
}

// ---------------------------------------------------------------------------
// R6: lingering close, end to end. The client keeps uploading a 32 KiB body
// the server has already refused (413): it must read the whole 413 with no
// reset and see EOF within 3 s (the server's 2 s linger deadline; the client
// never closes). Ports 18432 (threaded), 18433 (evented).
// ---------------------------------------------------------------------------

/// Send without SIGPIPE (the peer may have closed); false on any error.
fn semSendNoSig(fd: i32, data: []const u8) bool {
    var sent: usize = 0;
    while (sent < data.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.sendto(@intCast(fd), data[sent..].ptr, data.len - sent, std.os.linux.MSG.NOSIGNAL, null, 0))
        else
            std.c.write(fd, data[sent..].ptr, data.len - sent);
        if (n <= 0) return false;
        sent += @intCast(n);
    }
    return true;
}

/// Read to EOF; `reset` reports a read error (e.g. ECONNRESET) instead of EOF.
fn semRecvAllErr(fd: i32, buf: []u8) struct { data: []u8, reset: bool } {
    var total: usize = 0;
    while (total < buf.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(std.os.linux.read(@intCast(fd), buf[total..].ptr, buf.len - total))
        else
            std.c.read(fd, buf[total..].ptr, buf.len - total);
        if (n == 0) return .{ .data = buf[0..total], .reset = false };
        if (n < 0) return .{ .data = buf[0..total], .reset = true };
        total += @intCast(n);
    }
    return .{ .data = buf[0..total], .reset = false };
}

/// macOS/BSD: a write to a closed peer fails instead of raising SIGPIPE
/// (Linux: `semSendNoSig` passes MSG_NOSIGNAL).
fn semNoSigpipe(fd: i32) void {
    if (builtin.os.tag == .linux) return;
    const one: c_int = 1;
    _ = std.c.setsockopt(fd, std.posix.SOL.SOCKET, std.c.SO.NOSIGPIPE, &one, @sizeOf(c_int));
}

fn runLingerCase(port: u16, backend: []const u8) bool {
    const fd = sevSocket() catch return false;
    defer sevCloseFd(fd);
    semNoSigpipe(fd);
    if (!sevConnect(fd, port)) return false;
    const t0 = conn_mod.monotonicNow();
    var upload_ok = semSendNoSig(fd, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 32768\r\n\r\n");
    const piece = repeat("u", 4096);
    for (0..8) |_| upload_ok = upload_ok and semSendNoSig(fd, piece);
    var buf: [4096]u8 = undefined;
    const res = semRecvAllErr(fd, &buf);
    const ms = @divTrunc(conn_mod.monotonicNow() - t0, std.time.ns_per_ms);
    const head = semHead(res.data);
    const ok = std.mem.startsWith(u8, res.data, "HTTP/1.1 413 ") and std.mem.endsWith(u8, head, "\r\n\r\n") and
        semHas(head, "\r\nconnection: close\r\n") and res.data.len == head.len and !res.reset and upload_ok and ms < 3000;
    if (!ok) std.debug.print("linger e2e [{s}]: reset={} upload_ok={} {d} ms, got {f}\n", .{ backend, res.reset, upload_ok, ms, std.ascii.hexEscape(res.data, .lower) });
    return ok;
}

const linger_opts: Options = .{ .max_body_size = 1024 };

test "lingering close: 413 mid-upload is read in full, then EOF (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, linger_opts);
    defer app.deinit();
    try app.post("/echo", echoBody);

    const port: u16 = 18432;
    var loop_fut = startTestApp(io, &app, port);
    const ok = runLingerCase(port, "threaded");
    app.requestShutdown(io);
    loop_fut.await(io);
    try testing.expect(ok);
}

test "lingering close: 413 mid-upload is read in full, then EOF (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, linger_opts);
    defer app.deinit();
    try app.post("/echo", echoBody);

    const port: u16 = 18433;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    const ok = runLingerCase(port, "evented");

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
    try testing.expect(ok);
}

// ---------------------------------------------------------------------------
// R7 half-close and R8 idle parity, end to end. Ports 18434/18435 (half-close,
// threaded/evented) and 18436/18437 (idle, threaded/evented).
//
// Half-close determinism: a /block request holds the (single) evented worker
// inside its handler while the test client queues its requests and FIN, so
// the worker's first event for that connection carries both the data and the
// hup. The threaded backend reads blocking and cannot see a FIN until its next
// read, so there the rows check only that every request is answered and the
// connection then ends with EOF (no reset); the `connection: close` on the
// last response is an evented-backend guarantee (R7).
// ---------------------------------------------------------------------------

var hc_entered = std.atomic.Value(bool).init(false);
var hc_release = std.atomic.Value(bool).init(false);

fn hcBlockHandler() Response {
    hc_entered.store(true, .release);
    var waited: usize = 0;
    while (!hc_release.load(.acquire) and waited < 2000) : (waited += 1) sevSleep(1);
    return Response.text("blocked");
}

fn hcRoutes(app: *TestApp) !void {
    try app.get("/ping", pingHandler);
    try app.get("/block", hcBlockHandler);
}

/// While a /block request holds the evented worker, queue `raw` and a FIN on a
/// second connection; then release the worker and read that connection's reply
/// to its end. `sent` is false when `raw` could not be sent in full.
fn hcExchange(port: u16, raw: []const u8, buf: []u8) !struct { data: []u8, reset: bool, sent: bool } {
    hc_entered.store(false, .release);
    hc_release.store(false, .release);
    const x = try sevSocket();
    defer sevCloseFd(x);
    if (!sevConnect(x, port)) return error.ConnectFailed;
    try sevWrite(x, "GET /block HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    var waited: usize = 0;
    while (!hc_entered.load(.acquire) and waited < 2000) : (waited += 1) sevSleep(1);

    const y = try sevSocket();
    defer sevCloseFd(y);
    semNoSigpipe(y);
    const connected = sevConnect(y, port);
    var sent = false;
    if (connected) {
        sent = semSendNoSig(y, raw);
        sevShutdownSend(y);
    }
    hc_release.store(true, .release);
    var xb: [1024]u8 = undefined;
    _ = sevRecvAll(x, &xb);
    if (!connected) return error.ConnectFailed;

    const res = semRecvAllErr(y, buf);
    return .{ .data = res.data, .reset = res.reset, .sent = sent };
}

fn runHalfCloseCase(port: u16, backend: []const u8, raw: []const u8, n: usize, check_close: bool) bool {
    var buf: [4096]u8 = undefined;
    const res = hcExchange(port, raw, &buf) catch return false;
    const got = res.data;
    var ok = res.sent and !res.reset and std.mem.count(u8, got, "HTTP/1.1 200 ") == n and std.mem.endsWith(u8, got, "pong");
    if (check_close) {
        const last = std.mem.lastIndexOf(u8, got, "HTTP/1.1 ") orelse 0;
        ok = ok and std.mem.count(u8, got, "connection: close\r\n") == 1 and
            std.mem.indexOf(u8, got[last..], "connection: close\r\n") != null and
            std.mem.count(u8, got[0..last], "connection: keep-alive\r\n") == n - 1;
    }
    if (!ok) std.debug.print("half-close e2e [{s}] n={d}: reset={} got {f}\n", .{ backend, n, res.reset, std.ascii.hexEscape(got, .lower) });
    return ok;
}

fn runHalfClose(port: u16, backend: []const u8, check_close: bool) usize {
    var failures: usize = 0;
    if (!runHalfCloseCase(port, backend, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n", 1, check_close)) failures += 1;
    if (!runHalfCloseCase(port, backend, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\n\r\n", 2, check_close)) failures += 1;
    return failures;
}

test "half-close: requests sent before FIN are answered, then EOF (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try hcRoutes(&app);

    const port: u16 = 18434;
    var loop_fut = startTestApp(io, &app, port);
    const failures = runHalfClose(port, "threaded", false);
    app.requestShutdown(io);
    loop_fut.await(io);
    try testing.expectEqual(@as(usize, 0), failures);
}

test "half-close: requests sent before FIN are answered, last with close (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try hcRoutes(&app);

    const port: u16 = 18435;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    const failures = runHalfClose(port, "evented", true);

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
    try testing.expectEqual(@as(usize, 0), failures);
}

// R6 after the client's FIN: about 40 KB of input the server never uses is
// still in the kernel when it closes. Closing without reading it would reset
// the connection. Ports 18439 (threaded), 18440 (evented).

const LingerFinCase = struct { name: []const u8, raw: []const u8, status_line: []const u8, body: []const u8 };

const linger_fin_cases = [_]LingerFinCase{
    .{
        .name = "oversized body",
        .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 40000\r\n\r\n" ++ repeat("u", 40000),
        .status_line = "HTTP/1.1 413 ",
        .body = "",
    },
    .{
        .name = "malformed request line",
        .raw = "GET / HTTP/9.x\r\n\r\n" ++ repeat("u", 40000),
        .status_line = "HTTP/1.1 400 ",
        .body = "",
    },
    .{
        .name = "connection: close plus extra bytes",
        .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n" ++ repeat("u", 40000),
        .status_line = "HTTP/1.1 200 ",
        .body = "pong",
    },
};

/// Each case must read its whole response and then EOF, with no reset and
/// without waiting for the 2 s linger deadline.
fn runLingerFin(port: u16, backend: []const u8) usize {
    var failures: usize = 0;
    for (linger_fin_cases) |case| {
        var buf: [4096]u8 = undefined;
        const t0 = conn_mod.monotonicNow();
        const res = hcExchange(port, case.raw, &buf) catch |e| {
            std.debug.print("linger after FIN [{s}] {s}: {}\n", .{ backend, case.name, e });
            failures += 1;
            continue;
        };
        const ms = @divTrunc(conn_mod.monotonicNow() - t0, std.time.ns_per_ms);
        const head = semHead(res.data);
        const ok = res.sent and !res.reset and ms < 1500 and
            std.mem.startsWith(u8, res.data, case.status_line) and
            std.mem.endsWith(u8, head, "\r\n\r\n") and
            semHas(head, "\r\nconnection: close\r\n") and
            std.mem.eql(u8, res.data[head.len..], case.body);
        if (!ok) {
            std.debug.print("linger after FIN [{s}] {s}: reset={} sent={} {d} ms, got {f}\n", .{ backend, case.name, res.reset, res.sent, ms, std.ascii.hexEscape(res.data, .lower) });
            failures += 1;
        }
    }
    return failures;
}

test "lingering close: unread input before a FIN does not reset the response (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, linger_opts);
    defer app.deinit();
    try hcRoutes(&app);
    try app.post("/echo", echoBody);

    const port: u16 = 18439;
    var loop_fut = startTestApp(io, &app, port);
    const failures = runLingerFin(port, "threaded");
    app.requestShutdown(io);
    loop_fut.await(io);
    try testing.expectEqual(@as(usize, 0), failures);
}

test "lingering close: unread input before a FIN does not reset the response (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, linger_opts);
    defer app.deinit();
    try hcRoutes(&app);
    try app.post("/echo", echoBody);

    const port: u16 = 18440;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    const failures = runLingerFin(port, "evented");

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
    try testing.expectEqual(@as(usize, 0), failures);
}

const idle_opts: Options = .{ .idle_timeout_ms = 300, .read_timeout_ms = 5000 };

/// R8: a connection that sends nothing reads EOF with 0 bytes once the 300 ms
/// idle timeout is over: not before 250 ms (timed from before the connect, so
/// the server's clock cannot have started earlier) and within 1 s.
fn runIdleCase(port: u16, backend: []const u8) bool {
    const fd = sevSocket() catch return false;
    defer sevCloseFd(fd);
    const t0 = conn_mod.monotonicNow();
    if (!sevConnect(fd, port)) return false;
    var buf: [1024]u8 = undefined;
    const res = semRecvAllErr(fd, &buf);
    const ms = @divTrunc(conn_mod.monotonicNow() - t0, std.time.ns_per_ms);
    const ok = res.data.len == 0 and !res.reset and ms >= 250 and ms < 1000;
    if (!ok) std.debug.print("idle e2e [{s}]: {d} ms, reset={} got {f}\n", .{ backend, ms, res.reset, std.ascii.hexEscape(res.data, .lower) });
    return ok;
}

test "idle: a silent new connection closes at idle_timeout_ms without 408 (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, idle_opts);
    defer app.deinit();
    try app.get("/ping", pingHandler);

    const port: u16 = 18436;
    var loop_fut = startTestApp(io, &app, port);
    const ok = runIdleCase(port, "threaded");
    app.requestShutdown(io);
    loop_fut.await(io);
    try testing.expect(ok);
}

test "idle: a silent new connection closes at idle_timeout_ms without 408 (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, idle_opts);
    defer app.deinit();
    try app.get("/ping", pingHandler);

    const port: u16 = 18437;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    const ok = runIdleCase(port, "evented");

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();
    try testing.expect(serve_ctx.err == null);
    try testing.expect(ok);
}

// ---------------------------------------------------------------------------
// R10: a response the evented backend has to replace with a 500 is recorded
// as that 500, not as the handler's status. Port 18438.
// ---------------------------------------------------------------------------

/// Streams 2 KiB, more than the test's write buffer.
fn oversizePushHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const Big = struct {
        fn write(_: *const @This(), w: *Io.Writer) anyerror!void {
            for (0..128) |_| try w.writeAll("0123456789abcdef");
        }
    };
    return Response.stream(Big, try a.value.create(Big), Big.write, "text/plain");
}

test "observe: R10 a push stream that overflows write_buf is recorded as the 500 sent (evented)" {
    if (!evented_supported) return error.SkipZigTest;

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .write_buffer_size = 512 });
    defer app.deinit();
    var obs = SemObs{};
    try app.get("/bigpush", oversizePushHandler);
    try app.get("/ping", pingHandler);
    try app.observe(.{ .context = &obs, .func = SemObs.func });

    const port: u16 = 18438;
    const ServeCtx = struct { app: *TestApp, io: Io, port: u16, err: ?anyerror = null };
    var srv_threaded = Io.Threaded.init(testing.allocator, .{});
    defer srv_threaded.deinit();
    var serve_ctx = ServeCtx{ .app = &app, .io = srv_threaded.io(), .port = port };
    const srv_thread = try std.Thread.spawn(.{}, struct {
        fn run(ctx: *ServeCtx) void {
            ctx.app.serveEvented(ctx.io, .{ .ip4 = .loopback(ctx.port) }, .{ .workers = 1 }) catch |e| {
                ctx.err = e;
            };
        }
    }.run, .{&serve_ctx});
    sevWaitListening(port, 50);

    var big_buf: [4096]u8 = undefined;
    const big = semExchange(port, "GET /bigpush HTTP/1.1\r\nHost: x\r\n\r\n", &big_buf);
    var ping_buf: [1024]u8 = undefined;
    const ping = semExchange(port, "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &ping_buf);

    var shutdown_threaded = Io.Threaded.init(testing.allocator, .{});
    defer shutdown_threaded.deinit();
    app.requestShutdown(shutdown_threaded.io());
    srv_thread.join();

    try testing.expect(serve_ctx.err == null);
    try testing.expect(std.mem.startsWith(u8, big, "HTTP/1.1 500 "));
    try testing.expect(semHas(semHead(big), "\r\nconnection: close\r\n"));
    try testing.expectEqual(semHead(big).len, big.len); // no body, no partial 200
    try testing.expect(std.mem.startsWith(u8, ping, "HTTP/1.1 200 "));

    try testing.expectEqual(@as(usize, 2), obs.n.load(.acquire)); // once per request
    const big_rec = obs.find(.GET, "/bigpush") orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(u16, 500), big_rec.status);
    try testing.expectEqual(@as(usize, 0), big_rec.bytes);
    const ping_rec = obs.find(.GET, "/ping") orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(u16, 200), ping_rec.status);
    try testing.expectEqual(semHead(ping).len + ping_rec.bytes, ping.len);
}

// ---------------------------------------------------------------------------
// HTTP/1.1 protocol fixes (v0.24.0), end to end on both backends: one table,
// one connection per row. Failures are printed and counted, and the server is
// shut down before asserting so a failure cannot hang the suite. Ports 18460
// (threaded) and 18461 (evented); 18462/18463 for the app with a tiny write
// buffer and neither fallback nor middleware.
// ---------------------------------------------------------------------------

/// Serve `app` on `port` with the chosen backend while `run` drives it, then shut
/// it down. Returns `run`'s failure count.
fn runServed(app: *TestApp, port: u16, comptime evented: bool, run: *const fn (u16, []const u8) usize) !usize {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    if (!evented) {
        var loop_fut = startTestApp(io, app, port);
        const failures = run(port, "threaded");
        app.requestShutdown(io);
        loop_fut.await(io);
        return failures;
    }
    const Serve = struct {
        app: *TestApp,
        io: Io,
        port: u16,
        err: ?anyerror = null,
        fn serve(s: *@This()) void {
            s.app.serveEvented(s.io, .{ .ip4 = .loopback(s.port) }, .{ .workers = 1 }) catch |e| {
                s.err = e;
            };
        }
    };
    var s = Serve{ .app = app, .io = io, .port = port };
    const thread = try std.Thread.spawn(.{}, Serve.serve, .{&s});
    sevWaitListening(port, 50);
    const failures = run(port, "evented");
    app.requestShutdown(io);
    thread.join();
    try testing.expect(s.err == null);
    return failures;
}

const ProtoReq = struct {
    req: *const request.Request,
    pub const zax_is_extractor = true;
    pub const zax_is_body = false;
    pub fn fromContext(ctx: anytype) error{}!@This() {
        return .{ .req = ctx.req };
    }
};

fn protoShow(r: ProtoReq, a: Alloc) !Response {
    return Response.text(try std.fmt.allocPrint(a.value, "{s}|{s}|{s}", .{ r.req.path, r.req.query, r.req.target }));
}
fn protoHost(f: Forwarded) Response {
    return Response.text(f.host);
}
fn protoOwnOptions() Response {
    return Response.text("own options");
}
fn protoFallback() Response {
    return .{ .status = .not_found, .body = "fallback" };
}
/// Sets every header the server owns; only the content-type may survive.
fn protoFramed() Response {
    return .{ .body = "a,b\n", .headers = &.{
        .{ .name = "Content-Length", .value = "99" },
        .{ .name = "Transfer-Encoding", .value = "chunked" },
        .{ .name = "Content-Type", .value = "text/csv" },
    } };
}

/// Steered by request headers: `x-short: 204|405` answers without the rest of
/// the chain, `x-fail` fails, `x-rewrite` changes the status on the way out.
fn protoMiddleware(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    if (ctx.req.header("x-short")) |v|
        return Response.fromStatus(if (std.mem.eql(u8, v, "405")) .method_not_allowed else .no_content);
    if (ctx.req.header("x-fail") != null) return error.Forbidden;
    var r = try next.run();
    if (ctx.req.header("x-rewrite") != null) r.status = .ok;
    return r;
}

var proto_errors = std.atomic.Value(usize).init(0);

/// Counts its calls; `/ws-own` brings its own Upgrade, `/ws-400` another status.
fn protoOnError(_: anyerror, info: err_mod.ErrorInfo, ctx: *const TestApp.Context) Response {
    _ = proto_errors.fetchAdd(1, .monotonic);
    const r = Response{ .status = info.status, .body = info.reason };
    if (std.mem.eql(u8, ctx.req.path, "/ws-own")) return r.withHeader(ctx.arena, "Upgrade", "websocket, x/1") catch r;
    if (std.mem.eql(u8, ctx.req.path, "/ws-400")) return .{ .status = .bad_request };
    return r;
}

fn protoRoutes(app: *TestApp, obs: *SemObs) !void {
    try app.use(protoMiddleware);
    try app.use(cors_mod.cors(TestApp.Context, .{ .origins = .any }));
    app.onError(&protoOnError);
    try app.fallback(protoFallback);
    try app.get("/", protoShow);
    try app.get("/show", protoShow);
    try app.get("/ping", pingHandler);
    try app.post("/echo", echoBody);
    try app.get("/host", protoHost);
    try app.get("/framed", protoFramed);
    try app.get("/own", pingHandler);
    try app.route(.OPTIONS, "/own", protoOwnOptions);
    for ([_][]const u8{ "/ws", "/ws-own", "/ws-400", "/ws-rewrite" }) |p| try app.get(p, wsEchoHandler);
    // Would match `OPTIONS *` if that reached the router.
    try app.get("/:id", pingHandler);
    try app.observe(.{ .context = obs, .func = SemObs.func });
}

const ProtoCount = struct { name: []const u8, n: usize };

const ProtoRow = struct {
    name: []const u8,
    raw: []const u8,
    status: []const u8,
    /// Header lines the first response must have, exactly.
    has: []const []const u8 = &.{},
    /// How many lines of a header the first response must have.
    count: []const ProtoCount = &.{},
    /// Everything after the first response's head.
    body: ?[]const u8 = null,
    /// Responses on the connection.
    responses: usize = 1,
    /// A terminal error: the client half-closes after reading it.
    fin: bool = false,
    /// Calls to `on_error`.
    errors: usize = 0,
};

const proto_tail = " HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
const proto_ws_headers = "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
/// A masked, empty WebSocket close frame: ends the session, so the row sees EOF.
const proto_ws_close = "\x88\x80\x00\x00\x00\x00";
const proto_allow_get = "allow: GET, HEAD, OPTIONS";
const proto_no_allow: []const ProtoCount = &.{.{ .name = "allow", .n = 0 }};
const proto_star_options: []const ProtoCount = &.{ .{ .name = "allow", .n = 0 }, .{ .name = "content-length", .n = 0 }, .{ .name = "content-type", .n = 0 } };
const proto_auto_options: []const ProtoCount = &.{ .{ .name = "allow", .n = 1 }, .{ .name = "content-length", .n = 0 }, .{ .name = "content-type", .n = 0 } };

const proto_rows = [_]ProtoRow{
    // R1: absolute-form targets are routed by the URL's path and query.
    .{ .name = "abs_get", .raw = "GET http://h/ping" ++ proto_tail, .status = "200", .body = "pong" },
    .{ .name = "abs_query", .raw = "GET http://h/show?b=1" ++ proto_tail, .status = "200", .body = "/show|b=1|http://h/show?b=1" },
    .{ .name = "abs_empty_path", .raw = "GET HTTPS://h" ++ proto_tail, .status = "200", .body = "/||HTTPS://h" },
    .{ .name = "abs_empty_path_query", .raw = "GET http://h?x" ++ proto_tail, .status = "200", .body = "/|x|http://h?x" },
    .{ .name = "abs_unknown_path", .raw = "GET http://h/no/such" ++ proto_tail, .status = "404", .body = "fallback" },
    .{ .name = "abs_options_server", .raw = "OPTIONS http://h" ++ proto_tail, .status = "204", .count = proto_no_allow },
    .{ .name = "abs_options_path", .raw = "OPTIONS http://h/" ++ proto_tail, .status = "204", .has = &.{proto_allow_get} },
    // R2: other schemes and bad authorities.
    .{ .name = "abs_ftp", .raw = "GET ftp://h/ping" ++ proto_tail, .status = "400", .has = &.{"connection: close"}, .fin = true },
    .{ .name = "abs_no_authority", .raw = "GET http:///ping" ++ proto_tail, .status = "400", .has = &.{"connection: close"}, .fin = true },
    .{ .name = "abs_userinfo", .raw = "GET http://u@h/ping" ++ proto_tail, .status = "400", .has = &.{"connection: close"}, .fin = true },
    .{ .name = "abs_bad_port", .raw = "GET http://h:99999999/ping" ++ proto_tail, .status = "400", .has = &.{"connection: close"}, .fin = true },
    .{ .name = "abs_fragment", .raw = "GET http://h#f" ++ proto_tail, .status = "400", .has = &.{"connection: close"}, .fin = true },
    // R3: the URL's authority is the host.
    .{ .name = "abs_host_replaced", .raw = "GET http://Real.example:81/host" ++ proto_tail, .status = "200", .body = "Real.example:81" },
    .{ .name = "abs_host_added_10", .raw = "GET http://h10/host HTTP/1.0\r\n\r\n", .status = "200", .body = "h10" },
    .{ .name = "abs_host_missing_11", .raw = "GET http://h/host HTTP/1.1\r\nConnection: close\r\n\r\n", .status = "400", .has = &.{"connection: close"}, .fin = true },
    .{ .name = "origin_host_kept", .raw = "GET /host" ++ proto_tail, .status = "200", .body = "x" },
    // R4: Connection, Upgrade over several lines.
    .{ .name = "conn_ka_then_close", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\nConnection: close\r\n\r\n", .status = "200", .has = &.{"connection: close"}, .body = "pong" },
    .{ .name = "conn_close_then_ka", .raw = "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\nConnection: keep-alive\r\n\r\n", .status = "200", .has = &.{"connection: close"}, .body = "pong" },
    .{ .name = "conn_10_ka_second_line", .raw = "GET /ping HTTP/1.0\r\nConnection: x-hop\r\nConnection: keep-alive\r\n\r\nGET /ping HTTP/1.0\r\n\r\n", .status = "200", .has = &.{"connection: keep-alive"}, .responses = 2 },
    .{ .name = "ws_tokens_on_second_lines", .raw = "GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: h2c\r\nConnection: keep-alive\r\n" ++ proto_ws_headers ++ "\r\n" ++ proto_ws_close, .status = "101", .has = &.{"Upgrade: websocket"} },
    // R6: the key and the version may appear only once.
    .{ .name = "ws_two_keys", .raw = "GET /ws HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nConnection: close\r\n\r\n", .status = "426", .errors = 1 },
    .{ .name = "ws_two_versions", .raw = "GET /ws HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "Sec-WebSocket-Version: 13\r\nConnection: close\r\n\r\n", .status = "426", .errors = 1 },
    // R7: automatic OPTIONS.
    .{ .name = "options_path", .raw = "OPTIONS /ping" ++ proto_tail, .status = "204", .has = &.{proto_allow_get}, .count = proto_auto_options, .body = "" },
    .{ .name = "options_post_only", .raw = "OPTIONS /echo" ++ proto_tail, .status = "204", .has = &.{"allow: POST, OPTIONS"}, .count = proto_auto_options, .body = "" },
    .{ .name = "options_star", .raw = "OPTIONS *" ++ proto_tail, .status = "204", .count = proto_star_options, .body = "" },
    .{ .name = "options_unknown_fallback", .raw = "OPTIONS /no/such" ++ proto_tail, .status = "404", .count = proto_no_allow, .body = "fallback" },
    .{ .name = "options_user_route", .raw = "OPTIONS /own" ++ proto_tail, .status = "200", .count = proto_no_allow, .body = "own options" },
    .{ .name = "options_cors_preflight", .raw = "OPTIONS /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\nOrigin: https://a.com\r\nAccess-Control-Request-Method: GET\r\n\r\n", .status = "204", .has = &.{"access-control-allow-origin: *"}, .count = &.{ .{ .name = "allow", .n = 0 }, .{ .name = "access-control-allow-methods", .n = 1 } } },
    .{ .name = "options_cors_decorated", .raw = "OPTIONS /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\nOrigin: https://a.com\r\n\r\n", .status = "204", .has = &.{ proto_allow_get, "access-control-allow-origin: *" } },
    .{ .name = "options_mw_short_204", .raw = "OPTIONS /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Short: 204\r\n\r\n", .status = "204", .count = proto_no_allow },
    .{ .name = "options_mw_short_405", .raw = "OPTIONS /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Short: 405\r\n\r\n", .status = "405", .count = proto_no_allow },
    .{ .name = "options_star_mw_short", .raw = "OPTIONS * HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Short: 405\r\n\r\n", .status = "405", .count = proto_no_allow },
    .{ .name = "options_mw_error", .raw = "OPTIONS /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Fail: 1\r\n\r\n", .status = "403", .count = proto_no_allow, .errors = 1 },
    .{ .name = "options_star_mw_error", .raw = "OPTIONS * HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX-Fail: 1\r\n\r\n", .status = "403", .count = proto_no_allow, .errors = 1 },
    .{ .name = "405_allow_lists_options", .raw = "DELETE /ping" ++ proto_tail, .status = "405", .has = &.{proto_allow_get}, .errors = 1 },
    // R8: the server owns the framing headers; one content-type.
    .{ .name = "framing_headers_once", .raw = "GET /framed" ++ proto_tail, .status = "200", .has = &.{ "content-length: 4", "content-type: text/csv" }, .count = &.{ .{ .name = "content-length", .n = 1 }, .{ .name = "transfer-encoding", .n = 0 }, .{ .name = "content-type", .n = 1 } }, .body = "a,b\n" },
    // R9: a 426 says what to upgrade to.
    .{ .name = "ws_plain_get_426", .raw = "GET /ws" ++ proto_tail, .status = "426", .has = &.{ "upgrade: websocket", "connection: Upgrade", "connection: close" }, .count = &.{ .{ .name = "upgrade", .n = 1 }, .{ .name = "connection", .n = 2 } }, .errors = 1 },
    .{ .name = "ws_426_own_upgrade", .raw = "GET /ws-own" ++ proto_tail, .status = "426", .has = &.{"Upgrade: websocket, x/1"}, .count = &.{ .{ .name = "upgrade", .n = 1 }, .{ .name = "connection", .n = 1 } }, .errors = 1 },
    .{ .name = "ws_head_with_handshake", .raw = "HEAD /ws HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "Connection: close\r\n\r\n", .status = "426", .has = &.{"upgrade: websocket"}, .body = "", .errors = 1 },
    .{ .name = "ws_rendered_as_400", .raw = "GET /ws-400" ++ proto_tail, .status = "400", .count = &.{ .{ .name = "upgrade", .n = 0 }, .{ .name = "connection", .n = 1 } }, .errors = 1 },
    .{ .name = "ws_status_rewritten", .raw = "GET /ws-rewrite HTTP/1.1\r\nHost: x\r\nX-Rewrite: 1\r\n" ++ proto_ws_headers ++ "\r\n" ++ proto_ws_close, .status = "101" },
    // R11: malformed transfer-coding names and chunk-size lines.
    .{ .name = "te_name_not_token", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: g@zip, chunked\r\n\r\n0\r\n\r\n", .status = "400", .has = &.{"connection: close"}, .fin = true },
    .{ .name = "chunk_ext_trailing_space", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5;a \r\nhello\r\n0\r\n\r\n", .status = "400", .has = &.{"connection: close"}, .fin = true },
    .{ .name = "chunk_ext_space_before_semicolon", .raw = "POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5;a ;b\r\nhello\r\n0\r\n\r\n", .status = "200", .body = "hello" },
};

/// Why `got` does not satisfy `row`, or null when it does.
fn protoMismatch(row: ProtoRow, got: []const u8, errors: usize) ?[]const u8 {
    const head = semHead(got);
    if (got.len < 13 or !std.mem.startsWith(u8, got, "HTTP/1.1 ") or !std.mem.eql(u8, got[9..12], row.status)) return "status";
    if (std.mem.count(u8, got, "HTTP/1.1 ") != row.responses) return "responses";
    for (row.has) |line| {
        var it = std.mem.splitSequence(u8, head, "\r\n");
        while (it.next()) |l| {
            if (std.mem.eql(u8, l, line)) break;
        } else return line;
    }
    for (row.count) |c| if (semCount(head, c.name) != c.n) return c.name;
    if (row.body) |b| if (!std.mem.eql(u8, got[head.len..], b)) return "body";
    if (errors != row.errors) return "on_error calls";
    if (!sem_last_eof) return "end (no EOF)";
    return null;
}

fn runProtoTable(rows: []const ProtoRow, port: u16, backend: []const u8) usize {
    var failures: usize = 0;
    for (rows) |row| {
        var buf: [4096]u8 = undefined;
        const before = proto_errors.load(.monotonic);
        const got = if (row.fin) semExchangeFin(port, row.raw, &buf) else semExchange(port, row.raw, &buf);
        if (protoMismatch(row, got, proto_errors.load(.monotonic) - before)) |why| {
            failures += 1;
            std.debug.print("http-protocol e2e [{s}] {s}: wrong {s}: got {f}\n", .{ backend, row.name, why, std.ascii.hexEscape(got, .lower) });
        }
    }
    return failures;
}

fn runProtoRows(port: u16, backend: []const u8) usize {
    return runProtoTable(&proto_rows, port, backend);
}

/// Send `head` (which expects 100-continue), wait for the interim response, send
/// `parts` one write each, and read to EOF: exactly one 100, then a 200 with
/// `want` as its body.
fn continueOnce(port: u16, head: []const u8, parts: []const []const u8, want: []const u8) bool {
    sem_last_len = 0;
    sem_last_eof = false;
    const fd = sevSocket() catch return false;
    defer sevCloseFd(fd);
    if (!sevConnect(fd, port)) return false;
    semRecvTimeoutMs(fd, 5000);
    sevWrite(fd, head) catch return false;
    const interim = "HTTP/1.1 100 Continue\r\n\r\n";
    var buf: [4096]u8 = undefined;
    const n1 = semRecvAtLeast(fd, &buf, interim.len).len;
    for (parts) |p| sevWrite(fd, p) catch {};
    const rest = semFinish(fd, &buf, n1)[n1..];
    return sem_last_eof and std.mem.eql(u8, buf[0..n1], interim) and std.mem.startsWith(u8, rest, "HTTP/1.1 200 ") and
        std.mem.count(u8, rest, "HTTP/1.1 ") == 1 and std.mem.eql(u8, rest[semHead(rest).len..], want);
}

fn runProtoSmall(port: u16, backend: []const u8) usize {
    const rows = [_]ProtoRow{
        .{ .name = "options_unknown_404", .raw = "OPTIONS /no/such" ++ proto_tail, .status = "404", .count = proto_no_allow },
        .{ .name = "options_star_plain", .raw = "OPTIONS *" ++ proto_tail, .status = "204", .count = proto_no_allow },
        .{ .name = "small_buffer_get", .raw = "GET /ping" ++ proto_tail, .status = "200", .body = "pong" },
    };
    var failures = runProtoTable(&rows, port, backend);
    if (!continueOnce(port, "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", &.{"hello"}, "hello")) {
        failures += 1;
        std.debug.print("http-protocol e2e [{s}] small_buffer_expect: got {f}\n", .{ backend, std.ascii.hexEscape(sem_last[0..sem_last_len], .lower) });
    }
    return failures;
}

fn protoTest(port: u16, comptime evented: bool) !void {
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_buffer_size = 4096 });
    defer app.deinit();
    var obs = SemObs{};
    try protoRoutes(&app, &obs);
    const failures = try runServed(&app, port, evented, runProtoRows);
    // R9: an upgrade is recorded as the 101 that was sent.
    const ws_status = if (obs.find(.GET, "/ws-rewrite")) |rec| rec.status else 0;
    if (ws_status != 101) std.debug.print("http-protocol e2e [port {d}] observer GET /ws-rewrite: status {d}\n", .{ port, ws_status });
    try testing.expectEqual(@as(usize, 0), failures);
    try testing.expectEqual(@as(u16, 101), ws_status);
}

fn protoSmallTest(port: u16, comptime evented: bool) !void {
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .write_buffer_size = 16 });
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.post("/echo", echoBody);
    try testing.expectEqual(@as(usize, 0), try runServed(&app, port, evented, runProtoSmall));
}

test "http protocol: e2e table (threaded)" {
    try protoTest(18460, false);
}

test "http protocol: e2e table (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try protoTest(18461, true);
}

test "http protocol: a tiny write_buffer_size still serves (threaded)" {
    try protoSmallTest(18462, false);
}

test "http protocol: a tiny write_buffer_size still serves (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try protoSmallTest(18463, true);
}

// ---------------------------------------------------------------------------
// Lingering close over TLS. Port 18464.
// ---------------------------------------------------------------------------

/// Upload a body the server has already refused, then read: the whole 413,
/// close_notify, and a TCP EOF rather than a reset.
fn tlsLingerCase(io: Io, port: u16) !void {
    const c = try TlsTestClient.connect(io, port, .{ .strict_close_notify = true });
    defer c.deinit(io);
    semNoSigpipe(c.stream.socket.handle);
    try c.send("POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 32768\r\n\r\n");
    const piece = repeat("u", 4096);
    for (0..8) |_| try c.send(piece);
    var out: [1024]u8 = undefined;
    const got = readResp(c.reader(), &out);
    try testing.expect(std.mem.startsWith(u8, got, "HTTP/1.1 413 "));
    try testing.expect(semHas(got, "\r\nconnection: close\r\n"));
    try testing.expectEqual(semHead(got).len, got.len);
    var tail: [64]u8 = undefined;
    try testing.expectEqual(@as(usize, 0), try c.conn.read(&tail));
    try testing.expectError(error.EndOfStream, c.sock_r.interface.takeByte());
}

test "tls: lingering close, 413 mid-upload is read in full, then a clean EOF" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, linger_opts);
    defer app.deinit();
    try app.post("/echo", echoBody);

    const port: u16 = 18464;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    const result = tlsLingerCase(io, port);
    app.requestShutdown(io);
    loop_fut.await(io);
    try result;
}

// ---------------------------------------------------------------------------
// Doubled slashes do not reach a route, so they cannot evade a path check in
// global middleware. Ports 18467 (threaded) and 18468 (evented), each used by an
// app without a fallback and then by one with it.
// ---------------------------------------------------------------------------

var slash_admin_calls = std.atomic.Value(usize).init(0);

/// The check the README advises against: by prefix, in global middleware.
fn slashGuard(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    if (std.mem.startsWith(u8, ctx.req.path, "/admin")) return Response.fromStatus(.forbidden);
    return next.run();
}
fn slashAdmin() Response {
    _ = slash_admin_calls.fetchAdd(1, .monotonic);
    return Response.text("admin");
}
fn slashProxy(p: Path(struct { url: []const u8 })) Response {
    return Response.text(p.value.url);
}

const slash_rows = [_]ProtoRow{
    .{ .name = "admin", .raw = "GET /admin" ++ proto_tail, .status = "403" },
    .{ .name = "admin_trailing", .raw = "GET /admin/" ++ proto_tail, .status = "403" },
    .{ .name = "doubled_get", .raw = "GET //admin" ++ proto_tail, .status = "404" },
    .{ .name = "doubled_options", .raw = "OPTIONS //admin" ++ proto_tail, .status = "404", .count = proto_no_allow },
    .{ .name = "doubled_post", .raw = "POST //admin" ++ proto_tail, .status = "404", .count = proto_no_allow },
    .{ .name = "doubled_absolute_form", .raw = "GET http://x//admin" ++ proto_tail, .status = "404" },
    .{ .name = "other_trailing", .raw = "GET /other/" ++ proto_tail, .status = "200", .body = "pong" },
    .{ .name = "other_trailing_twice", .raw = "GET /other//" ++ proto_tail, .status = "404" },
    .{ .name = "tail_keeps_slashes", .raw = "GET /proxy/https://example.com" ++ proto_tail, .status = "200", .body = "https://example.com" },
    .{ .name = "tail_is_decoded_by_path", .raw = "GET /proxy/%2Fa" ++ proto_tail, .status = "200", .body = "/a" },
};
const slash_fallback_rows = [_]ProtoRow{
    .{ .name = "fallback_doubled_get", .raw = "GET //admin" ++ proto_tail, .status = "404", .body = "fallback" },
    .{ .name = "fallback_doubled_options", .raw = "OPTIONS //admin" ++ proto_tail, .status = "404", .body = "fallback", .count = proto_no_allow },
};

fn runSlashRows(port: u16, backend: []const u8) usize {
    return runProtoTable(&slash_rows, port, backend);
}
fn runSlashFallbackRows(port: u16, backend: []const u8) usize {
    return runProtoTable(&slash_fallback_rows, port, backend);
}

fn slashTest(port: u16, comptime evented: bool) !void {
    slash_admin_calls.store(0, .monotonic);
    var failures: usize = 0;
    for ([_]bool{ false, true }) |with_fallback| {
        var db = Db{ .msg = "pong" };
        var app = try TestApp.init(testing.allocator, &db, .{});
        defer app.deinit();
        try app.use(slashGuard);
        try app.get("/admin", slashAdmin);
        try app.get("/other", pingHandler);
        try app.get("/proxy/*url", slashProxy);
        if (with_fallback) try app.fallback(protoFallback);
        failures += try runServed(&app, port, evented, if (with_fallback) runSlashFallbackRows else runSlashRows);
    }
    try testing.expectEqual(@as(usize, 0), failures);
    try testing.expectEqual(@as(usize, 0), slash_admin_calls.load(.monotonic));
}

test "router: doubled slashes do not evade a path check (threaded)" {
    try slashTest(18467, false);
}

test "router: doubled slashes do not evade a path check (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try slashTest(18468, true);
}

// ---------------------------------------------------------------------------
// WebSocket frames sent together with the handshake. Ports 18465 (threaded),
// 18466 (evented).
// ---------------------------------------------------------------------------

/// Records the last request's path, id and status.
const WsObs = struct {
    buf: [256]u8 = undefined,
    len: std.atomic.Value(usize) = .init(0),

    fn func(ctx: *anyopaque, rec: observe_mod.AccessRecord) void {
        const o: *WsObs = @ptrCast(@alignCast(ctx));
        const s = std.fmt.bufPrint(&o.buf, "{s}|{s}|{d}", .{ rec.path, rec.request_id, rec.status }) catch "";
        o.len.store(s.len, .release);
    }
    fn last(o: *const WsObs) []const u8 {
        return o.buf[0..o.len.load(.acquire)];
    }
};

fn wsGreetOnOpen(conn: *ws_mod.WsConn) void {
    conn.send(.text, "hello") catch {};
}
fn wsGreetHandler(sock: @import("extract/websocket.zig").WebSocket) Response {
    return sock.onUpgrade(.{ .on_open = wsGreetOnOpen, .on_message = wsEchoOnMessage });
}

/// Closes on every message, after a Close frame of its own when told "own". What
/// it sends after that must not reach the client.
fn wsByeOnMessage(conn: *ws_mod.WsConn, f: ws_mod.Frame) void {
    if (std.mem.eql(u8, f.payload, "own")) {
        conn.send(.close, "\x0f\xa0") catch {};
        conn.send(.text, "late") catch {};
    }
    conn.close();
    conn.close();
    conn.send(.text, "late") catch {};
}
fn wsByeHandler(sock: @import("extract/websocket.zig").WebSocket) Response {
    return sock.onUpgrade(.{ .on_message = wsByeOnMessage });
}
fn wsCloseNow(conn: *ws_mod.WsConn) void {
    conn.close();
}
fn wsByeLateHandler(sock: @import("extract/websocket.zig").WebSocket) Response {
    return sock.onUpgrade(.{ .on_message = wsEchoOnMessage, .on_close = wsCloseNow });
}
fn wsByeNowHandler(sock: @import("extract/websocket.zig").WebSocket) Response {
    return sock.onUpgrade(.{ .on_open = wsCloseNow, .on_message = wsByeOnMessage, .on_close = wsCloseNow });
}

/// Six messages that together exceed the default write buffer (8 KB), though
/// each one fits.
const ws_burst_digits = "123456";
const ws_burst_len = 3000;
const ws_burst_frames = blk: {
    var s: []const u8 = "";
    for (0..ws_burst_digits.len) |i| s = s ++ "\x81\x7e\x0b\xb8" ++ repeat(ws_burst_digits[i..][0..1], ws_burst_len);
    break :blk s;
};
fn wsBurstOnOpen(conn: *ws_mod.WsConn) void {
    for (ws_burst_digits) |digit| {
        const msg: [ws_burst_len]u8 = @splat(digit);
        conn.send(.text, &msg) catch {};
    }
}
fn wsBurstHandler(sock: @import("extract/websocket.zig").WebSocket) Response {
    return sock.onUpgrade(.{ .on_open = wsBurstOnOpen, .on_message = wsEchoOnMessage });
}

/// A client frame with a short payload, masked with a nonzero key.
fn wsMasked(comptime opcode: u8, comptime payload: []const u8) [6 + payload.len]u8 {
    comptime std.debug.assert(payload.len < 126);
    const key = [4]u8{ 0x37, 0xfa, 0x21, 0x3d };
    var f: [6 + payload.len]u8 = undefined;
    f[0] = 0x80 | opcode;
    f[1] = 0x80 | @as(u8, payload.len);
    f[2..6].* = key;
    for (payload, 0..) |b, i| f[6 + i] = b ^ key[i % 4];
    return f;
}

// Long enough that the frame covers the request line and the id below it once
// it has been moved to the front of the read buffer.
const ws_piped_text = repeat("m", 120);
const ws_piped_head = "GET /ws-piped HTTP/1.1\r\nX-Request-Id: client-id-1\r\nHost: x\r\n" ++ proto_ws_headers ++ "\r\n";
const ws_piped_echo = "\x81\x78" ++ ws_piped_text;

const WsPipedCase = struct {
    name: []const u8,
    /// Sent in one write.
    first: []const u8,
    /// Shut down the sending side right after `first`.
    fin: bool = false,
    /// What follows the 101 before `then` is sent.
    want: []const u8,
    /// Sent once `want` has arrived; what must follow it, up to EOF.
    then: []const u8 = "",
    rest: []const u8 = "",
};

const ws_piped_cases = [_]WsPipedCase{
    .{ .name = "server_close", .first = "GET /ws-bye HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "\r\n" ++ wsMasked(1, "bye") ++ wsMasked(1, "x"), .want = "\x88\x02\x03\xe8" },
    .{ .name = "server_close_own_frame", .first = "GET /ws-bye HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "\r\n" ++ wsMasked(1, "own"), .want = "\x88\x02\x0f\xa0" },
    .{ .name = "server_close_on_close", .first = "GET /ws-bye-late HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "\r\n", .fin = true, .want = "\x88\x02\x03\xe8" },
    .{ .name = "server_close_on_open", .first = "GET /ws-bye-now HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "\r\n", .want = "\x88\x02\x03\xe8" },
    .{ .name = "text_and_close", .first = ws_piped_head ++ wsMasked(1, ws_piped_text) ++ wsMasked(8, ""), .want = ws_piped_echo ++ "\x88\x00" },
    .{ .name = "text_then_fin", .first = ws_piped_head ++ wsMasked(1, ws_piped_text), .fin = true, .want = ws_piped_echo },
    .{ .name = "text_session_goes_on", .first = ws_piped_head ++ wsMasked(1, ws_piped_text), .want = ws_piped_echo, .then = &(wsMasked(1, "again") ++ wsMasked(8, "")), .rest = "\x81\x05again\x88\x00" },
    .{ .name = "split_frame", .first = ws_piped_head ++ wsMasked(1, "one") ++ wsMasked(1, "two")[0..7], .want = "\x81\x03one", .then = wsMasked(1, "two")[7..] ++ wsMasked(8, ""), .rest = "\x81\x03two\x88\x00" },
    .{ .name = "greeting_on_open", .first = "GET /ws-greet HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "\r\n", .want = "\x81\x05hello", .then = &wsMasked(8, ""), .rest = "\x88\x00" },
    .{ .name = "burst_on_open", .first = "GET /ws-burst HTTP/1.1\r\nHost: x\r\n" ++ proto_ws_headers ++ "\r\n", .want = ws_burst_frames, .then = &wsMasked(8, ""), .rest = "\x88\x00" },
};

/// The client's buffer: the longest case and its 101 fit.
const ws_piped_buf_len = 32 * 1024;

/// The client's receive timeout, and the time a whole case may take: a server
/// that waits for more input runs into the first, well past the second.
const ws_piped_recv_ms = 6000;
const ws_piped_max_ms = 3000;

fn runWsPipedCase(port: u16, case: WsPipedCase, buf: []u8) []u8 {
    sem_last_eof = false;
    const fd = sevSocket() catch return buf[0..0];
    defer sevCloseFd(fd);
    if (!sevConnect(fd, port)) return buf[0..0];
    semRecvTimeoutMs(fd, ws_piped_recv_ms);
    semNoSigpipe(fd);
    if (!semSendNoSig(fd, case.first)) return buf[0..0];
    if (case.fin) sevShutdownSend(fd);
    const head = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";
    const n = semRecvAtLeast(fd, buf, head.len + case.want.len).len;
    if (case.then.len != 0) _ = semSendNoSig(fd, case.then);
    const got = semFinish(fd, buf, n);
    if (!std.mem.startsWith(u8, got, head)) return buf[0..0];
    return got[head.len..];
}

fn runWsPiped(port: u16, backend: []const u8) usize {
    var failures: usize = 0;
    var buf: [ws_piped_buf_len]u8 = undefined;
    for (ws_piped_cases) |case| {
        const t0 = conn_mod.monotonicNow();
        const got = runWsPipedCase(port, case, &buf);
        const ms = @divFloor(conn_mod.monotonicNow() - t0, std.time.ns_per_ms);
        const ok = got.len == case.want.len + case.rest.len and std.mem.startsWith(u8, got, case.want) and
            std.mem.endsWith(u8, got, case.rest) and sem_last_eof and ms < ws_piped_max_ms;
        if (!ok) {
            failures += 1;
            std.debug.print("ws piped e2e [{s}] {s}: eof={} {d} ms, {d} bytes after the 101: {f}\n", .{ backend, case.name, sem_last_eof, ms, got.len, std.ascii.hexEscape(got[0..@min(got.len, 256)], .lower) });
        }
    }
    // Last, so that the observer's last record is this one's.
    for (ws_piped_cases) |case| {
        if (std.mem.eql(u8, case.name, "text_and_close")) _ = runWsPipedCase(port, case, &buf);
    }
    return failures;
}

fn wsPipedTest(port: u16, comptime evented: bool) !void {
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .request_id = true });
    defer app.deinit();
    var obs = WsObs{};
    try app.observe(.{ .context = &obs, .func = WsObs.func });
    try app.get("/ws-piped", wsEchoHandler);
    try app.get("/ws-greet", wsGreetHandler);
    try app.get("/ws-burst", wsBurstHandler);
    try app.get("/ws-bye", wsByeHandler);
    try app.get("/ws-bye-now", wsByeNowHandler);
    try app.get("/ws-bye-late", wsByeLateHandler);
    const failures = try runServed(&app, port, evented, runWsPiped);
    if (failures != 0) std.debug.print("ws piped e2e [port {d}] record: {f}\n", .{ port, std.ascii.hexEscape(obs.last(), .lower) });
    try testing.expectEqualStrings("/ws-piped|client-id-1|101", obs.last());
    try testing.expectEqual(@as(usize, 0), failures);
}

test "ws: frames sent with the handshake are answered at once (threaded)" {
    try wsPipedTest(18465, false);
}

test "ws: frames sent with the handshake are answered at once (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try wsPipedTest(18466, true);
}

// ---------------------------------------------------------------------------
// Files: conditional requests, ranges and bodies sent from disk. Ports 18480-18482.
// ---------------------------------------------------------------------------

const files_big_len = 3 * 1024 * 1024 + 77;
const files_html = repeat("<p>zax</p>\n", 200);
const files_note = repeat("0123456789", 7000); // text above 64 KiB, below 1 MiB
const files_mtime: i64 = 784111777;
const files_date = "Sun, 06 Nov 1994 08:49:37 GMT";
const files_date_before = "Sun, 06 Nov 1994 08:49:36 GMT";

fn filesByte(i: usize) u8 {
    return @truncate(i *% 31 +% (i >> 8) *% 7);
}

/// The entity-tag `Files` gives a file of `len` bytes modified at `files_mtime`.
fn filesTag(comptime len: usize) []const u8 {
    return std.fmt.comptimePrint("\"{x}-{x}\"", .{ @as(u96, files_mtime * std.time.ns_per_s), len });
}
const files_big_tag = filesTag(files_big_len);
const files_html_tag = filesTag(files_html.len);

fn filesPut(io: Io, dir: Io.Dir, name: []const u8, data: []const u8) !void {
    var f = try dir.createFile(io, name, .{});
    defer f.close(io);
    try f.writeStreamingAll(io, data);
    try f.setTimestamps(io, .{ .modify_timestamp = .{ .new = .{ .nanoseconds = files_mtime * std.time.ns_per_s } } });
}

/// The state's `msg` is the directory.
fn filesHandler(f: Files, s: State(*const Db), name: Path([]const u8)) !Response {
    return f.dir(s.value.msg, name.value);
}
/// A page whose status the handler sets.
fn filesErrorPage(f: Files, s: State(*const Db), a: Alloc) !Response {
    var r = try f.whole(try std.fmt.allocPrint(a.value, "{s}/page.html", .{s.value.msg}));
    r.status = .not_found;
    return r;
}
/// Opens a large file, then fails.
fn filesDropped(f: Files, s: State(*const Db)) !Response {
    _ = try f.dir(s.value.msg, "big.bin");
    return error.Conflict;
}

/// Says it has ten bytes: pauses once, then gives `give` of them.
const ShortBody = struct {
    give: usize,
    calls: usize = 0,
    fn next(ctx: *anyopaque, buf: []u8) response.PullResult {
        const s: *ShortBody = @ptrCast(@alignCast(ctx));
        s.calls += 1;
        if (s.calls == 1) return .{ .chunk = 0 };
        if (s.give == 0) return .done;
        // Never asked for more than is left of the ten.
        const n = @min(buf.len, 4, s.give);
        @memset(buf[0..n], 'x');
        s.give -= n;
        return .{ .chunk = n };
    }
};
fn filesSized(a: Alloc, q: ProtoReq) !Response {
    const b = try a.value.create(ShortBody);
    b.* = .{ .give = if (std.mem.eql(u8, q.req.query, "short")) 5 else 1000 };
    return .{ .pull_streamer = .{ .context = b, .nextFn = &ShortBody.next, .length = if (std.mem.eql(u8, q.req.query, "zero")) 0 else 10 } };
}

const FilesBody = union(enum) {
    text: []const u8,
    /// Bytes [start, end) of big.bin.
    big: [2]usize,
    /// gzip of this text.
    gzip: []const u8,
};

const FilesRow = struct {
    name: []const u8,
    method: []const u8 = "GET",
    path: []const u8,
    headers: []const u8 = "",
    status: []const u8 = "200",
    has: []const []const u8 = &.{},
    /// Headers the response must not have.
    not: []const []const u8 = &.{},
    body: FilesBody,
};

const files_whole: FilesBody = .{ .big = .{ 0, files_big_len } };
const files_validators = [_][]const u8{ "etag", "last-modified", "accept-ranges", "content-range" };

const files_rows = [_]FilesRow{
    .{ .name = "big", .path = "/f/big.bin", .has = &.{ "content-length: 3145805", "etag: " ++ files_big_tag, "last-modified: " ++ files_date, "accept-ranges: bytes", "content-type: application/octet-stream" }, .not = &.{ "transfer-encoding", "content-range" }, .body = files_whole },
    .{ .name = "big_head", .method = "HEAD", .path = "/f/big.bin", .has = &.{ "content-length: 3145805", "etag: " ++ files_big_tag, "accept-ranges: bytes" }, .body = .{ .text = "" } },
    .{ .name = "big_post", .method = "POST", .path = "/f/big.bin", .headers = "Content-Length: 0\r\nRange: bytes=0-1\r\nIf-None-Match: *\r\n", .has = &.{"content-length: 3145805"}, .not = &files_validators, .body = files_whole },
    .{ .name = "page", .path = "/f/page.html", .has = &.{ "content-length: 2200", "etag: " ++ files_html_tag, "content-type: text/html; charset=utf-8" }, .body = .{ .text = files_html } },
    .{ .name = "empty", .path = "/f/empty", .headers = "Range: bytes=0-\r\n", .has = &.{"content-length: 0"}, .body = .{ .text = "" } },
    .{ .name = "fifo", .path = "/f/pipe", .status = "404", .body = .{ .text = "not found" } },
    .{ .name = "directory", .path = "/f/sub", .status = "404", .not = &files_validators, .body = .{ .text = "not found" } },
    // Conditions.
    .{ .name = "inm_hit", .path = "/f/big.bin", .headers = "If-None-Match: \"x\", W/" ++ files_big_tag ++ "\r\n", .status = "304", .has = &.{ "etag: " ++ files_big_tag, "last-modified: " ++ files_date }, .not = &.{ "content-length", "content-type", "accept-ranges" }, .body = .{ .text = "" } },
    .{ .name = "inm_hit_second_line", .path = "/f/page.html", .headers = "If-None-Match: \"x\"\r\nIf-None-Match: " ++ files_html_tag ++ "\r\n", .status = "304", .body = .{ .text = "" } },
    .{ .name = "inm_hit_head", .method = "HEAD", .path = "/f/page.html", .headers = "If-None-Match: *\r\n", .status = "304", .body = .{ .text = "" } },
    .{ .name = "inm_miss_beats_ims", .path = "/f/page.html", .headers = "If-None-Match: \"x\"\r\nIf-Modified-Since: " ++ files_date ++ "\r\n", .body = .{ .text = files_html } },
    .{ .name = "ims_hit", .path = "/f/page.html", .headers = "If-Modified-Since: " ++ files_date ++ "\r\n", .status = "304", .body = .{ .text = "" } },
    .{ .name = "ims_miss", .path = "/f/page.html", .headers = "If-Modified-Since: " ++ files_date_before ++ "\r\n", .body = .{ .text = files_html } },
    .{ .name = "ims_twice", .path = "/f/page.html", .headers = "If-Modified-Since: " ++ files_date ++ "\r\nIf-Modified-Since: " ++ files_date ++ "\r\n", .body = .{ .text = files_html } },
    .{ .name = "im_miss", .path = "/f/page.html", .headers = "If-Match: \"x\"\r\nRange: bytes=0-0\r\n", .status = "412", .not = &files_validators, .body = .{ .text = "precondition failed" } },
    .{ .name = "im_hit", .path = "/f/page.html", .headers = "If-Match: " ++ files_html_tag ++ "\r\n", .body = .{ .text = files_html } },
    .{ .name = "ius_miss", .path = "/f/page.html", .headers = "If-Unmodified-Since: " ++ files_date_before ++ "\r\n", .status = "412", .body = .{ .text = "precondition failed" } },
    .{ .name = "whole_ignores_conditions", .path = "/missing-page", .headers = "If-None-Match: *\r\nRange: bytes=0-1\r\n", .status = "404", .not = &files_validators, .body = .{ .text = files_html } },
    // Ranges.
    .{ .name = "range_small", .path = "/f/big.bin", .headers = "Range: bytes=1000-1099\r\n", .status = "206", .has = &.{ "content-length: 100", "content-range: bytes 1000-1099/3145805", "etag: " ++ files_big_tag, "accept-ranges: bytes" }, .body = .{ .big = .{ 1000, 1100 } } },
    .{ .name = "range_large", .path = "/f/big.bin", .headers = "Range: bytes=500000-\r\n", .status = "206", .has = &.{ "content-length: 2645805", "content-range: bytes 500000-3145804/3145805" }, .body = .{ .big = .{ 500000, files_big_len } } },
    .{ .name = "range_suffix", .path = "/f/big.bin", .headers = "Range: bytes=-7\r\n", .status = "206", .has = &.{"content-range: bytes 3145798-3145804/3145805"}, .body = .{ .big = .{ files_big_len - 7, files_big_len } } },
    .{ .name = "range_text", .path = "/f/page.html", .headers = "Range: bytes=3-5\r\n", .status = "206", .has = &.{ "content-type: text/html; charset=utf-8", "content-range: bytes 3-5/2200" }, .body = .{ .text = "zax" } },
    .{ .name = "range_outside", .path = "/f/big.bin", .headers = "Range: bytes=3145805-\r\n", .status = "416", .has = &.{ "content-range: bytes */3145805", "content-length: 0" }, .not = &.{"etag"}, .body = .{ .text = "" } },
    .{ .name = "range_several", .path = "/f/page.html", .headers = "Range: bytes=0-1,4-5\r\n", .not = &.{"content-range"}, .body = .{ .text = files_html } },
    .{ .name = "range_two_lines", .path = "/f/page.html", .headers = "Range: bytes=0-1\r\nRange: bytes=4-5\r\n", .not = &.{"content-range"}, .body = .{ .text = files_html } },
    .{ .name = "range_head", .method = "HEAD", .path = "/f/page.html", .headers = "Range: bytes=0-1\r\n", .has = &.{"content-length: 2200"}, .not = &.{"content-range"}, .body = .{ .text = "" } },
    .{ .name = "range_not_modified", .path = "/f/page.html", .headers = "Range: bytes=0-1\r\nIf-None-Match: *\r\n", .status = "304", .body = .{ .text = "" } },
    .{ .name = "if_range_tag", .path = "/f/page.html", .headers = "Range: bytes=3-5\r\nIf-Range: " ++ files_html_tag ++ "\r\n", .status = "206", .body = .{ .text = "zax" } },
    .{ .name = "if_range_date", .path = "/f/page.html", .headers = "Range: bytes=3-5\r\nIf-Range: " ++ files_date ++ "\r\n", .status = "206", .body = .{ .text = "zax" } },
    .{ .name = "if_range_changed", .path = "/f/page.html", .headers = "Range: bytes=3-5\r\nIf-Range: \"x\"\r\n", .not = &.{"content-range"}, .body = .{ .text = files_html } },
    .{ .name = "if_range_weak", .path = "/f/page.html", .headers = "Range: bytes=9999-\r\nIf-Range: W/" ++ files_html_tag ++ "\r\n", .body = .{ .text = files_html } },
    // With compress.
    .{ .name = "gzip", .path = "/z/page.html", .headers = "Accept-Encoding: gzip\r\n", .has = &.{ "content-encoding: gzip", "etag: W/" ++ files_html_tag, "vary: accept-encoding" }, .not = &.{"accept-ranges"}, .body = .{ .gzip = files_html } },
    .{ .name = "gzip_text_over_64k", .path = "/z/note.txt", .headers = "Accept-Encoding: gzip\r\n", .has = &.{"content-encoding: gzip"}, .body = .{ .gzip = files_note } },
    .{ .name = "gzip_revalidated", .path = "/z/page.html", .headers = "Accept-Encoding: gzip\r\nIf-None-Match: W/" ++ files_html_tag ++ "\r\n", .status = "304", .has = &.{ "etag: W/" ++ files_html_tag, "vary: accept-encoding" }, .body = .{ .text = "" } },
    .{ .name = "gzip_revalidated_plain", .path = "/z/page.html", .headers = "Accept-Encoding: gzip\r\nIf-None-Match: " ++ files_html_tag ++ "\r\n", .status = "304", .has = &.{ "etag: " ++ files_html_tag, "vary: accept-encoding" }, .body = .{ .text = "" } },
    .{ .name = "gzip_binary_revalidated", .path = "/z/big.bin", .headers = "Accept-Encoding: gzip\r\nIf-None-Match: *\r\n", .status = "304", .not = &.{"vary"}, .body = .{ .text = "" } },
    .{ .name = "gzip_not_asked", .path = "/z/page.html", .has = &.{ "etag: " ++ files_html_tag, "vary: accept-encoding" }, .not = &.{"content-encoding"}, .body = .{ .text = files_html } },
    .{ .name = "gzip_not_for_ranges", .path = "/z/note.txt", .headers = "Accept-Encoding: gzip\r\nRange: bytes=0-2999\r\n", .status = "206", .has = &.{ "content-length: 3000", "content-range: bytes 0-2999/70000", "vary: accept-encoding" }, .not = &.{"content-encoding"}, .body = .{ .text = files_note[0..3000] } },
    // A body of known length from any producer.
    .{ .name = "sized", .path = "/sized", .has = &.{"content-length: 10"}, .not = &.{"transfer-encoding"}, .body = .{ .text = "xxxxxxxxxx" } },
    .{ .name = "sized_zero", .path = "/sized?zero", .has = &.{"content-length: 0"}, .body = .{ .text = "" } },
    .{ .name = "dropped_by_handler", .path = "/dropped", .status = "409", .body = .{ .text = "conflict" } },
};

fn filesBodyOk(want: FilesBody, got: []const u8) bool {
    switch (want) {
        .text => |t| return std.mem.eql(u8, t, got),
        .big => |r| {
            if (got.len != r[1] - r[0]) return false;
            for (got, r[0]..) |b, i| if (b != filesByte(i)) return false;
            return true;
        },
        .gzip => |t| {
            var in: Io.Reader = .fixed(got);
            var window: [std.compress.flate.max_window_len]u8 = undefined;
            var d: std.compress.flate.Decompress = .init(&in, .gzip, &window);
            var out = Io.Writer.Allocating.init(testing.allocator);
            defer out.deinit();
            _ = d.reader.streamRemaining(&out.writer) catch return false;
            return std.mem.eql(u8, t, out.written());
        },
    }
}

/// What is wrong with the single response `got`, or null.
fn filesMismatch(row: FilesRow, got: []const u8) ?[]const u8 {
    const head = semHead(got);
    if (got.len < 13 or !std.mem.eql(u8, got[9..12], row.status)) return "status";
    for (row.has) |line| {
        var it = std.mem.splitSequence(u8, head, "\r\n");
        while (it.next()) |l| {
            if (std.mem.eql(u8, l, line)) break;
        } else return line;
    }
    for (row.not) |name| if (semCount(head, name) != 0) return name;
    if (!filesBodyOk(row.body, got[head.len..])) return "body";
    if (!sem_last_eof) return "end (no EOF)";
    return null;
}

fn runFiles(port: u16, backend: []const u8) usize {
    const buf = testing.allocator.alloc(u8, files_big_len + 4096) catch return 1;
    defer testing.allocator.free(buf);
    var failures: usize = 0;
    for (files_rows) |row| {
        var raw: [512]u8 = undefined;
        // Two requests on one connection: the second proves that the first left
        // the connection usable.
        const req = std.fmt.bufPrint(&raw, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n{s} {s} HTTP/1.1\r\nHost: x\r\n{s}Connection: close\r\n\r\n", .{ row.method, row.path, row.headers }) catch return 1;
        const got = semExchange(port, req, buf);
        const ping = std.mem.indexOf(u8, got, "pong") orelse got.len -| 4;
        if (filesMismatch(row, got[ping + 4 ..])) |why| {
            failures += 1;
            std.debug.print("files e2e [{s}] {s}: wrong {s}: got {f}\n", .{ backend, row.name, why, std.ascii.hexEscape(semHead(got[ping + 4 ..]), .lower) });
        }
    }
    const fail = struct {
        fn f(b: []const u8, what: []const u8, got: []const u8) usize {
            std.debug.print("files e2e [{s}] {s}: got {f}\n", .{ b, what, std.ascii.hexEscape(got[0..@min(got.len, 300)], .lower) });
            return 1;
        }
    }.f;

    // A whole large file, then another request on the same connection.
    var got: []const u8 = semExchange(port, "GET /f/big.bin HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", buf);
    const head = semHead(got);
    if (got.len < head.len + files_big_len or !semHas(head, "connection: keep-alive\r\n") or
        !filesBodyOk(files_whole, got[head.len..][0..files_big_len]) or
        !std.mem.endsWith(u8, got[head.len + files_big_len ..], "\r\n\r\npong")) failures += fail(backend, "keep_alive", got);

    // HTTP/1.0: a length, not close-delimited.
    got = semExchange(port, "GET /f/big.bin HTTP/1.0\r\n\r\n", buf);
    if (!semHas(semHead(got), "content-length: 3145805\r\n") or !filesBodyOk(files_whole, got[semHead(got).len..])) failures += fail(backend, "http_10", got);

    // Fewer bytes than announced: the connection ends early, though persistent.
    got = semExchange(port, "GET /sized?short HTTP/1.1\r\nHost: x\r\n\r\n", buf);
    if (!sem_last_eof or !std.mem.eql(u8, got[semHead(got).len..], "xxxxx") or !semHas(semHead(got), "content-length: 10\r\n")) failures += fail(backend, "short", got);

    // The client goes away in the middle of a file.
    for (0..3) |_| {
        const fd = sevSocket() catch return failures + 1;
        defer sevCloseFd(fd);
        if (!sevConnect(fd, port)) return failures + 1;
        semNoSigpipe(fd);
        _ = semSendNoSig(fd, "GET /f/big.bin HTTP/1.1\r\nHost: x\r\n\r\n");
        if (semRecvAtLeast(fd, buf[0..2000], 2000).len != 2000) failures += fail(backend, "disconnect", "");
    }
    // The server stops in the middle of a file. (The threaded one would wait for
    // the client.)
    if (std.mem.eql(u8, backend, "evented")) {
        files_parked = sevSocket() catch return failures + 1;
        if (!sevConnect(files_parked.?, port)) return failures + 1;
        _ = semSendNoSig(files_parked.?, "GET /f/big.bin HTTP/1.1\r\nHost: x\r\n\r\n");
        if (semRecvAtLeast(files_parked.?, buf[0..2000], 2000).len != 2000) failures += fail(backend, "shutdown", "");
    }
    return failures;
}

fn filesMkfifo(path: [:0]const u8) !void {
    const ok = if (builtin.os.tag == .linux)
        std.os.linux.errno(std.os.linux.mknodat(std.os.linux.AT.FDCWD, path, std.os.linux.S.IFIFO | 0o600, 0)) == .SUCCESS
    else
        struct {
            extern "c" fn mkfifo(path: [*:0]const u8, mode: std.c.mode_t) c_int;
        }.mkfifo(path, 0o600) == 0;
    if (!ok) return error.MkfifoFailed;
}

/// A client that is still downloading when the server is stopped.
var files_parked: ?i32 = null;

/// How many descriptors below 1024 are open.
fn filesOpenFds() usize {
    var n: usize = 0;
    for (0..1024) |fd| {
        const open = if (builtin.os.tag == .linux)
            std.os.linux.errno(std.os.linux.fcntl(@intCast(fd), std.os.linux.F.GETFD, 0)) == .SUCCESS
        else
            std.c.fcntl(@intCast(fd), std.c.F.GETFD) != -1;
        n += @intFromBool(open);
    }
    return n;
}

fn filesTest(port: u16, comptime evented: bool) !void {
    const io = testing.io;
    const open_before = filesOpenFds();
    {
        var tmp = testing.tmpDir(.{});
        defer tmp.cleanup();
        const big = try testing.allocator.alloc(u8, files_big_len);
        defer testing.allocator.free(big);
        for (big, 0..) |*b, i| b.* = filesByte(i);
        try filesPut(io, tmp.dir, "big.bin", big);
        try filesPut(io, tmp.dir, "page.html", files_html);
        try filesPut(io, tmp.dir, "note.txt", files_note);
        try filesPut(io, tmp.dir, "empty", "");
        try tmp.dir.createDir(io, "sub", .default_dir);
        var root: [64]u8 = undefined;
        var fifo: [80]u8 = undefined;
        try filesMkfifo(try std.fmt.bufPrintSentinel(&fifo, ".zig-cache/tmp/{s}/pipe", .{tmp.sub_path}, 0));

        var db = Db{ .msg = try std.fmt.bufPrint(&root, ".zig-cache/tmp/{s}", .{tmp.sub_path}) };
        var app = try TestApp.init(testing.allocator, &db, .{});
        defer app.deinit();
        var obs = SemObs{};
        try app.observe(.{ .context = &obs, .func = SemObs.func });
        try app.get("/ping", filesPong);
        try app.get("/f/:name", filesHandler);
        try app.post("/f/:name", filesHandler);
        try app.getWith("/z/:name", .{compress_mod.compress(TestApp.Context, .{})}, filesHandler);
        try app.get("/missing-page", filesErrorPage);
        try app.get("/dropped", filesDropped);
        try app.get("/sized", filesSized);
        const failures = try runServed(&app, port, evented, runFiles);
        if (files_parked) |fd| sevCloseFd(fd);
        files_parked = null;
        try testing.expectEqual(@as(usize, 0), failures);
        try testing.expectEqual(@as(usize, files_big_len), obs.find(.GET, "/f/big.bin").?.bytes);
        try testing.expectEqual(@as(usize, 0), obs.find(.HEAD, "/f/big.bin").?.bytes);
    }
    try testing.expectEqual(open_before, filesOpenFds());
}

fn filesPong() Response {
    return Response.text("pong");
}

test "files: conditions, ranges and large bodies (threaded)" {
    try filesTest(18480, false);
}

test "files: conditions, ranges and large bodies (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try filesTest(18481, true);
}

test "tls: bindTls + acceptLoop serve a large file" {
    if (!build_options.tls) return error.SkipZigTest;
    const io = testing.io;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const big = try testing.allocator.alloc(u8, files_big_len);
    defer testing.allocator.free(big);
    for (big, 0..) |*b, i| b.* = filesByte(i);
    try filesPut(io, tmp.dir, "big.bin", big);
    var root: [64]u8 = undefined;
    var db = Db{ .msg = try std.fmt.bufPrint(&root, ".zig-cache/tmp/{s}", .{tmp.sub_path}) };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/f/:name", filesHandler);

    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const sio = threaded.io();
    try app.bindTls(sio, .{ .ip4 = .loopback(18482) }, tls_fx.ec_path);
    var loop = sio.async(TestApp.acceptLoop, .{ &app, sio });
    defer {
        app.requestShutdown(sio);
        loop.await(sio);
    }
    const out = try testing.allocator.alloc(u8, files_big_len + 4096);
    defer testing.allocator.free(out);
    const c = try TlsTestClient.connect(sio, 18482, .{});
    defer c.deinit(sio);
    try c.send("GET /f/big.bin HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    const n = try c.reader().readSliceShort(out);
    const head = semHead(out[0..n]);
    try testing.expect(semHas(head, "content-length: 3145805\r\n"));
    try testing.expect(filesBodyOk(files_whole, out[head.len..n]));
}

test "tls: HTTP/2 for clients that ask for it, HTTP/1.1 for the others" {
    try tlsHttp2(false, 18506);
}

test "evented tls: HTTP/2 for clients that ask for it, HTTP/1.1 for the others" {
    if (!evented_supported) return error.SkipZigTest;
    try tlsHttp2(true, 18536);
}

fn tlsHttp2(evented: bool, port: u16) !void {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    const body = try testing.allocator.alloc(u8, 300_000);
    defer testing.allocator.free(body);
    for (body, 0..) |*b, i| b.* = filesByte(i);
    var db = Db{ .msg = body };
    var app = try TestApp.init(testing.allocator, &db, .{ .http2 = true });
    defer app.deinit();
    try app.get("/ping", pingHandler);
    try app.get("/scheme", schemeHandler);
    const Evented = struct {
        fn run(a: *TestApp, i: Io, p: u16) void {
            a.serveEventedTls(i, .{ .ip4 = .loopback(p) }, tls_fx.ec_path, .{ .workers = 1 }) catch |e| std.debug.panic("serveEventedTls: {t}", .{e});
        }
    };
    if (!evented) try app.bindTls(io, .{ .ip4 = .loopback(port) }, tls_fx.ec_path);
    var loop = if (evented) io.async(Evented.run, .{ &app, io, port }) else io.async(TestApp.acceptLoop, .{ &app, io });
    if (evented) sevWaitListening(port, 50);
    defer {
        app.requestShutdown(io);
        loop.await(io);
    }
    {
        const t = try TlsTestClient.connect(io, port, .{ .alpn = &.{ "http/1.1", "h2" }, .plain_len = 32 * 1024 });
        defer t.deinit(io);
        try testing.expectEqualStrings("h2", t.conn.alpn_protocol.?);
        var wb: [1024]u8 = undefined;
        var w = t.conn.writer(&wb);
        var c = @import("h2/e2e_test.zig").Client{ .r = t.reader(), .w = &w.interface };
        defer c.deinit();
        try c.start(65535);
        try testing.expectEqualStrings(body, (try c.fetch(1, "/ping")).body.items);
        try testing.expectEqualStrings("https", (try c.fetch(3, "/scheme")).body.items);
    }
    for ([_][]const []const u8{ &.{"http/1.1"}, &.{} }) |alpn| {
        var out: [1024]u8 = undefined;
        const resp = try tlsRequest(io, port, .{ .alpn = alpn }, "GET /scheme HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &out);
        try testing.expect(std.mem.startsWith(u8, resp, "HTTP/1.1 200 OK\r\n"));
    }
    // Whoever chose HTTP/2 must speak it.
    const t = try TlsTestClient.connect(io, port, .{ .alpn = &.{"h2"} });
    defer t.deinit(io);
    try t.send("GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    try testing.expectError(error.EndOfStream, t.reader().takeByte());
}

/// Two parts; the second is ready once the client has the first.
const LiveParts = struct {
    var first_seen: std.atomic.Value(bool) = .init(false);
    sent: usize = 0,

    fn next(self: *LiveParts, buf: []u8) response.PullResult {
        if (self.sent == 2) return .done;
        if (self.sent == 1 and !first_seen.load(.acquire)) return .{ .chunk = 0 };
        const part = ([_][]const u8{ "first", "second" })[self.sent];
        self.sent += 1;
        @memcpy(buf[0..part.len], part);
        return .{ .chunk = part.len };
    }
};
fn livePartsHandler(a: @import("extract/alloc.zig").Alloc) !Response {
    const s = try a.value.create(LiveParts);
    s.* = .{};
    return Response.streamPull(LiveParts, s, LiveParts.next, "text/plain");
}

test "streaming: a pull stream's data does not wait for more to come (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    // The idle cap ends the stream if the client never gets the first part.
    var app = try TestApp.init(testing.allocator, &db, .{ .stream_idle_timeout_ms = 3000 });
    defer app.deinit();
    try app.get("/live", livePartsHandler);
    const port: u16 = 18509;
    var loop = startTestApp(io, &app, port);
    defer {
        app.requestShutdown(io);
        loop.await(io);
    }
    var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    const s = try addr.connect(io, .{ .mode = .stream });
    defer s.close(io);
    armRecvTimeout(s.socket.handle);
    var wb: [64]u8 = undefined;
    var w = s.writer(io, &wb);
    try w.interface.writeAll("GET /live HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    try w.interface.flush();
    var rb: [1024]u8 = undefined;
    var r = s.reader(io, &rb);
    while (true) {
        r.interface.fillMore() catch break;
        if (std.mem.indexOf(u8, r.interface.buffered(), "first") != null) LiveParts.first_seen.store(true, .release);
    }
    try testing.expect(std.mem.indexOf(u8, r.interface.buffered(), "second") != null);
}

// ---------------------------------------------------------------------------
// A client that stops reading (threaded; the evented backend has its own limit).
// ---------------------------------------------------------------------------

/// More than the socket buffers of both ends hold.
var stall_body: [32 << 20]u8 = @splat(0);

fn stallHandler() Response {
    return Response.text(&stall_body);
}

fn stallSend(s: net.Stream, io: Io, raw: []const u8) !void {
    var w = s.writer(io, &.{});
    try w.interface.writeAll(raw);
}

fn stallWsOpen(conn: *ws_mod.WsConn) void {
    conn.send(.text, &stall_body) catch {};
}
fn stallWsHandler(sock: @import("extract/websocket.zig").WebSocket) Response {
    return sock.onUpgrade(.{ .on_open = stallWsOpen, .on_message = wsEchoOnMessage });
}

const stall_get = "GET /big HTTP/1.1\r\nHost: localhost\r\n\r\n";
const stall_ws = "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
    "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";

const StallRescue = struct {
    done: std.atomic.Value(bool) = .init(false),

    /// Ends the connection after 8 s, so that a failing test does not hang.
    fn run(self: *StallRescue, io: Io, s: net.Stream) void {
        for (0..400) |_| {
            if (self.done.load(.acquire)) return;
            Io.sleep(io, .fromMilliseconds(20), .awake) catch return;
        }
        s.shutdown(io, .both) catch {};
    }
};

/// The time a shutdown takes while a client asked for a large body and reads nothing.
fn stalledShutdownMs(port: u16, comptime secure: bool, raw: []const u8) !i96 {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 1500 }); // the TLS handshake must fit, too
    defer app.deinit();
    try app.get("/big", stallHandler);
    try app.get("/ws", stallWsHandler);
    var loop = if (secure) try startTlsTestApp(io, &app, port, tls_fx.ec_pem) else startTestApp(io, &app, port);
    var tc: if (secure) ?*TlsTestClient else void = if (secure) null else {};
    const s = blk: {
        errdefer {
            app.requestShutdown(io);
            loop.await(io);
        }
        if (secure) {
            tc = try TlsTestClient.connect(io, port, .{});
            try tc.?.send(raw);
            break :blk tc.?.stream;
        }
        var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
        const plain = try addr.connect(io, .{ .mode = .stream });
        try stallSend(plain, io, raw);
        break :blk plain;
    };
    defer if (secure) tc.?.deinit(io) else s.close(io);
    Io.sleep(io, .fromMilliseconds(200), .awake) catch {};
    var rescue: StallRescue = .{};
    var rescue_fut = try io.concurrent(StallRescue.run, .{ &rescue, io, s });
    const t0 = nowNs(io);
    app.requestShutdown(io);
    loop.await(io);
    const took = @divTrunc(nowNs(io) - t0, std.time.ns_per_ms);
    rescue.done.store(true, .release);
    rescue_fut.await(io);
    return took;
}

test "a client that stops reading is cut off after read_timeout_ms (threaded)" {
    try testing.expect(try stalledShutdownMs(18510, false, stall_get) < 4000);
}

test "tls: a client that stops reading is cut off after read_timeout_ms" {
    if (!build_options.tls) return error.SkipZigTest;
    try testing.expect(try stalledShutdownMs(18511, true, stall_get) < 4000);
}

test "ws: a client that stops reading is cut off after read_timeout_ms (threaded)" {
    try testing.expect(try stalledShutdownMs(18514, false, stall_ws) < 4000);
}

test "a client that reads slowly gets everything, however long it takes (threaded)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 400 });
    defer app.deinit();
    try app.get("/big", stallHandler);
    const port: u16 = 18512;
    var loop = startTestApp(io, &app, port);
    defer {
        app.requestShutdown(io);
        loop.await(io);
    }
    var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    const s = try addr.connect(io, .{ .mode = .stream });
    defer s.close(io);
    armRecvTimeout(s.socket.handle);
    try stallSend(s, io, "GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    const rb = try testing.allocator.alloc(u8, 256 << 10);
    defer testing.allocator.free(rb);
    const t0 = nowNs(io);
    var r = s.reader(io, &.{});
    var total: usize = 0;
    while (true) {
        const n = r.interface.readSliceShort(rb) catch break;
        total += n;
        if (n < rb.len) break;
        Io.sleep(io, .fromMilliseconds(10), .awake) catch {};
    }
    try testing.expect(total > stall_body.len);
    // Longer than the limit, or this shows nothing.
    try testing.expect(nowNs(io) - t0 > 800 * std.time.ns_per_ms);
}

test "requestShutdown may be called more than once" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    var loop = startTestApp(io, &app, 18513);
    app.requestShutdown(io);
    app.requestShutdown(io);
    loop.await(io);
    app.requestShutdown(io);
}

/// An `Io` whose accept dawdles at the door until `go`, then tells whether the
/// socket it was called with is still open.
const DawdlingAccept = struct {
    vtable: Io.VTable,
    inner: Io,
    entered: std.atomic.Value(bool) = .init(false),
    go: std.atomic.Value(bool) = .init(false),
    was_open: std.atomic.Value(bool) = .init(false),

    var current: *DawdlingAccept = undefined;

    fn init(inner: Io) DawdlingAccept {
        var vt = inner.vtable.*;
        vt.netAccept = accept;
        return .{ .inner = inner, .vtable = vt };
    }
    /// `self` must stay put while the returned `Io` is in use.
    fn io(self: *DawdlingAccept) Io {
        current = self;
        return .{ .userdata = self.inner.userdata, .vtable = &self.vtable };
    }
    fn accept(_: ?*anyopaque, fd: net.Socket.Handle, _: net.Server.AcceptOptions) net.Server.AcceptError!net.Socket {
        const self = current;
        self.entered.store(true, .release);
        while (!self.go.load(.acquire)) std.Thread.yield() catch {};
        var fds = [1]std.posix.pollfd{.{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 }};
        _ = std.posix.poll(&fds, 0) catch 0;
        self.was_open.store(fds[0].revents & std.posix.POLL.NVAL == 0, .release);
        return error.Canceled;
    }
};

test "requestShutdown does not close a socket that an accept is about to use" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    var dawdling = DawdlingAccept.init(threaded.io());
    const io = dawdling.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    var loop = startTestApp(io, &app, 18540);
    while (!dawdling.entered.load(.acquire)) std.Thread.yield() catch {};
    app.requestShutdown(io);
    dawdling.go.store(true, .release);
    loop.await(io);
    try testing.expect(dawdling.was_open.load(.acquire));
    try expectPortClosed(io, 18540);
}

fn expectPortClosed(io: Io, port: u16) !void {
    var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    const s = addr.connect(io, .{ .mode = .stream }) catch return;
    s.close(io);
    return error.PortStillOpen;
}

test "requestShutdown at any moment around the first accept" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    for (0..1000) |i| {
        var app = try TestApp.init(testing.allocator, &db, .{});
        defer app.deinit();
        var loop = startTestApp(io, &app, 18541);
        for (0..i * 7) |_| std.atomic.spinLoopHint();
        app.requestShutdown(io);
        loop.await(io);
    }
    try expectPortClosed(io, 18541);
}

test "requestShutdown before acceptLoop closes the port, and acceptLoop returns" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.bind(io, .{ .ip4 = .loopback(18542) });
    app.requestShutdown(io);
    try expectPortClosed(io, 18542);
    app.acceptLoop(io);
    app.acceptLoop(io);
}

test "acceptLoop: canceled, it closes the port, and the App can serve again" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    const req = "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    var rb: [2048]u8 = undefined;
    for (0..2) |_| {
        var loop = startTestApp(io, &app, 18543);
        try testing.expect(std.mem.endsWith(u8, doRequest(io, 18543, req, &rb), "pong"));
        loop.cancel(io);
        try expectPortClosed(io, 18543);
        app.acceptLoop(io); // nothing to accept on: returns
    }
    var loop = startTestApp(io, &app, 18543);
    try testing.expect(std.mem.endsWith(u8, doRequest(io, 18543, req, &rb), "pong"));
    app.requestShutdown(io);
    loop.await(io);
}

test "acceptLoop: serves a listener that was put into `server` without `bind`" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/ping", pingHandler);
    for (0..2) |i| {
        var addr: net.IpAddress = .{ .ip4 = .loopback(18544) };
        app.server = try addr.listen(io, .{ .reuse_address = true });
        var loop = io.async(TestApp.acceptLoop, .{ &app, io });
        var rb: [2048]u8 = undefined;
        const r = doRequest(io, 18544, "GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", &rb);
        try testing.expect(std.mem.endsWith(u8, r, "pong"));
        if (i == 0) loop.cancel(io) else {
            app.requestShutdown(io);
            loop.await(io);
        }
        try expectPortClosed(io, 18544);
    }
}

test "acceptLoop without a thread to accept in can be canceled" {
    // The one concurrent task is the loop itself.
    var threaded = Io.Threaded.init(testing.allocator, .{ .concurrent_limit = .limited(1) });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.bind(io, .{ .ip4 = .loopback(18546) });
    var loop = try io.concurrent(TestApp.acceptLoop, .{ &app, io });
    Io.sleep(io, .fromMilliseconds(20), .awake) catch {};
    const t0 = nowNs(io);
    loop.cancel(io);
    try testing.expect(nowNs(io) - t0 < 3 * std.time.ns_per_s);
    try expectPortClosed(io, 18546);
}

/// Shut down during a request that only ends after the port is closed, or
/// (`in_accept`) during the accept of its connection.
fn shutdownBehindBusy(opts: Io.Threaded.InitOptions, max_in_flight: usize, in_accept: bool, port: u16) !void {
    const Busy = struct {
        var inner: Io = undefined;
        var accepted: std.atomic.Value(bool) = undefined;
        var accept_go: std.atomic.Value(bool) = undefined;
        fn accept(userdata: ?*anyopaque, fd: net.Socket.Handle, o: net.Server.AcceptOptions) net.Server.AcceptError!net.Socket {
            const s = try inner.vtable.netAccept(userdata, fd, o);
            accepted.store(true, .release);
            while (!accept_go.load(.acquire)) std.Thread.yield() catch {};
            return s;
        }
        var entered: std.atomic.Value(bool) = undefined;
        var go: std.atomic.Value(bool) = undefined;
        fn handler() Response {
            entered.store(true, .release);
            while (!go.load(.acquire)) std.Thread.yield() catch {};
            return Response.text("done");
        }
        fn request(io: Io, p: u16, buf: []u8) []const u8 {
            return doRequest(io, p, "GET /busy HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", buf);
        }
    };
    Busy.entered = .init(false);
    Busy.go = .init(false);
    Busy.accepted = .init(false);
    Busy.accept_go = .init(!in_accept);
    var threaded = Io.Threaded.init(testing.allocator, opts);
    defer threaded.deinit();
    Busy.inner = threaded.io();
    var vt = Busy.inner.vtable.*;
    vt.netAccept = Busy.accept;
    const io: Io = .{ .userdata = Busy.inner.userdata, .vtable = &vt };
    var client_threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer client_threaded.deinit();
    const cio = client_threaded.io();

    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .max_in_flight = max_in_flight });
    defer app.deinit();
    try app.get("/busy", Busy.handler);
    try app.bind(io, .{ .ip4 = .loopback(port) });
    const loop = try std.Thread.spawn(.{}, TestApp.acceptLoop, .{ &app, io });
    var rb: [2048]u8 = undefined;
    var client = cio.async(Busy.request, .{ cio, port, &rb });
    const reached = if (in_accept) &Busy.accepted else &Busy.entered;
    while (!reached.load(.acquire)) std.Thread.yield() catch {};
    Io.sleep(cio, .fromMilliseconds(20), .awake) catch {}; // the loop goes on to what it does next
    app.requestShutdown(io);
    Busy.accept_go.store(true, .release);
    const closed = for (0..200) |_| {
        expectPortClosed(cio, port) catch {
            Io.sleep(cio, .fromMilliseconds(10), .awake) catch {};
            continue;
        };
        break true;
    } else false;
    Busy.go.store(true, .release);
    const r = client.await(cio);
    loop.join();
    try testing.expect(closed);
    try testing.expect(std.mem.endsWith(u8, r, "done"));
}

test "requestShutdown closes the port while a request is in progress, which ends normally" {
    // At max_in_flight the loop waits for a slot.
    try shutdownBehindBusy(.{ .async_limit = .unlimited }, 1, false, 18545);
    // No task to accept in, but one for the request.
    try shutdownBehindBusy(.{ .async_limit = .unlimited, .concurrent_limit = .nothing }, 1, false, 18545);
    // The request runs in the accepting task, or in the loop itself.
    for ([_]bool{ false, true }) |in_accept| {
        try shutdownBehindBusy(.{ .async_limit = .nothing, .concurrent_limit = .limited(1) }, 0, in_accept, 18545);
        try shutdownBehindBusy(.{ .async_limit = .nothing, .concurrent_limit = .nothing }, 0, in_accept, 18545);
    }
}

test "acceptLoop does not return while requestShutdown still uses the App" {
    // Wakes the loop, then takes its time.
    const Slow = struct {
        var inner: Io = undefined;
        var done: std.atomic.Value(bool) = .init(false);
        fn wake(userdata: ?*anyopaque, ptr: *const u32, max: u32) void {
            inner.vtable.futexWake(userdata, ptr, max);
            Io.sleep(inner, .fromMilliseconds(100), .awake) catch {};
            done.store(true, .release);
        }
    };
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    Slow.inner = io;
    var vt = io.vtable.*;
    vt.futexWake = Slow.wake;
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.bind(io, .{ .ip4 = .loopback(18547) });
    const loop = try std.Thread.spawn(.{}, TestApp.acceptLoop, .{ &app, io });
    while (app.listener.load(.acquire) != .accepting or @atomicLoad(Io.Event, &app.stop, .acquire) != .waiting) std.Thread.yield() catch {};
    const shutdown = try std.Thread.spawn(.{}, TestApp.requestShutdown, .{ &app, Io{ .userdata = io.userdata, .vtable = &vt } });
    loop.join();
    const done = Slow.done.load(.acquire);
    shutdown.join();
    try testing.expect(done);
}

test "requestShutdown may be called more than once (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    const Serve = struct {
        fn run(a: *TestApp, i: Io, done: *std.atomic.Value(bool)) void {
            a.serveEvented(i, .{ .ip4 = .loopback(18526) }, .{ .workers = 2 }) catch {};
            done.store(true, .release);
        }
    };
    var done: std.atomic.Value(bool) = .init(false);
    const thread = try std.Thread.spawn(.{}, Serve.run, .{ &app, io, &done });
    sevWaitListening(18526, 50);
    // Also while the workers are being freed.
    while (!done.load(.acquire)) app.requestShutdown(io);
    thread.join();
    app.requestShutdown(io);
}

/// Answers `/slow` 300 ms after the request came.
fn slowMw(ctx: *const TestApp.Context, next: *TestApp.Next) anyerror!Response {
    if (std.mem.eql(u8, ctx.req.path, "/slow")) try ctx.io.sleep(.fromMilliseconds(300), .awake);
    return next.run();
}

/// A shutdown with four connections open: one answered that waits for its next
/// request, one that never sent anything, one whose request runs, and one that has
/// sent half a request head. The serve function must return soon (not
/// after `idle_timeout_ms`), the running and the half-sent request must be answered as
/// their connection's last, and the others must be closed.
fn testShutdownEndsIdle(evented: bool, http2: bool, port: u16) !void {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .idle_timeout_ms = 60_000, .http2 = http2 });
    defer app.deinit();
    try app.use(&slowMw);
    try app.get("/ping", pingHandler);
    try app.get("/slow", pingHandler);
    const Serve = struct {
        fn run(a: *TestApp, i: Io, p: u16, ev: bool) void {
            const addr: net.IpAddress = .{ .ip4 = .loopback(p) };
            if (ev) a.serveEvented(i, addr, .{ .workers = 2 }) catch |e| std.debug.panic("serveEvented: {t}", .{e}) else a.serve(i, addr) catch |e| std.debug.panic("serve: {t}", .{e});
        }
    };
    const thread = try std.Thread.spawn(.{}, Serve.run, .{ &app, io, port, evented });
    // A failed expectation must still stop the server before `app` goes.
    var joined = false;
    defer if (!joined) {
        app.requestShutdown(io);
        thread.join();
    };
    sevWaitListening(port, 50);

    var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var conns: [4]net.Stream = undefined;
    for (&conns) |*c| {
        c.* = try addr.connect(io, .{ .mode = .stream });
        armRecvTimeout(c.socket.handle);
    }
    defer for (&conns) |*c| c.close(io);
    var bufs: [4][4096]u8 = undefined;
    var readers: [4]net.Stream.Reader = undefined;
    for (&readers, &conns, &bufs) |*r, *c, *b| r.* = c.reader(io, b);
    const kept, const silent, const busy, const partial = .{ 0, 1, 2, 3 };
    _ = silent;

    var wbs: [4][256]u8 = undefined;
    var writers: [4]net.Stream.Writer = undefined;
    for (&writers, &conns, &wbs) |*w, *c, *b| w.* = c.writer(io, b);
    try writers[kept].interface.writeAll("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n");
    try writers[kept].interface.flush();
    var out: [2048]u8 = undefined;
    const first = readResp(&readers[kept].interface, &out);
    try testing.expect(std.mem.indexOf(u8, first, "connection: keep-alive") != null);

    try writers[busy].interface.writeAll("GET /slow HTTP/1.1\r\nHost: x\r\n\r\n");
    try writers[busy].interface.flush();
    try writers[partial].interface.writeAll("GET /ping HTTP/1.1\r\n");
    try writers[partial].interface.flush();
    try io.sleep(.fromMilliseconds(100), .awake);

    const t0 = nowNs(io);
    app.requestShutdown(io);
    // After /slow is answered: an evented worker must not have stopped by then.
    try io.sleep(.fromMilliseconds(400), .awake);
    try writers[partial].interface.writeAll("Host: x\r\n\r\n");
    try writers[partial].interface.flush();
    const half = readResp(&readers[partial].interface, &out);
    try testing.expect(std.mem.startsWith(u8, half, "HTTP/1.1 200 OK"));
    try testing.expect(std.mem.indexOf(u8, half, "connection: close") != null);
    const last = readResp(&readers[busy].interface, &out);
    try testing.expect(std.mem.startsWith(u8, last, "HTTP/1.1 200 OK"));
    try testing.expect(std.mem.indexOf(u8, last, "connection: close") != null);
    try testing.expect(std.mem.endsWith(u8, last, "pong"));
    thread.join();
    joined = true;
    // Far less than idle_timeout_ms; the slow request takes 200 ms of it.
    try testing.expect(nowNs(io) - t0 < 5 * std.time.ns_per_s);
    for (readers[0..2]) |*r| {
        if (r.interface.peekByte()) |_| return error.TestUnexpectedResult else |_| {}
    }
}

test "a shutdown ends connections that wait for a request, and answers running ones last (threaded)" {
    try testShutdownEndsIdle(false, false, 18620);
    // A connection that has sent nothing is first checked for the HTTP/2 preface.
    try testShutdownEndsIdle(false, true, 18622);
}

test "a shutdown ends connections that wait for a request, and answers running ones last (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try testShutdownEndsIdle(true, false, 18621);
}


/// Serves the test app on `port` in a thread of its own until `stop`.
const ShutdownBench = struct {
    threaded: Io.Threaded,
    db: Db = .{ .msg = "pong" },
    app: TestApp,
    thread: std.Thread = undefined,
    started: bool = false,
    joined: bool = false,
    port: u16,

    fn init(b: *ShutdownBench, port: u16, opts: Options) !void {
        b.* = .{ .threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited }), .app = undefined, .port = port };
        errdefer b.threaded.deinit();
        b.app = try TestApp.init(testing.allocator, &b.db, opts);
    }

    fn start(b: *ShutdownBench, evented: bool) !void {
        const Serve = struct {
            fn run(a: *TestApp, i: Io, p: u16, ev: bool) void {
                const addr: net.IpAddress = .{ .ip4 = .loopback(p) };
                if (ev) a.serveEvented(i, addr, .{ .workers = 2 }) catch |e| std.debug.panic("serveEvented: {t}", .{e}) else a.serve(i, addr) catch |e| std.debug.panic("serve: {t}", .{e});
            }
        };
        b.thread = try std.Thread.spawn(.{}, Serve.run, .{ &b.app, b.threaded.io(), b.port, evented });
        b.started = true;
        sevWaitListening(b.port, 50);
    }

    fn join(b: *ShutdownBench) void {
        if (!b.started or b.joined) return;
        b.app.requestShutdown(b.threaded.io());
        b.thread.join();
        b.joined = true;
    }

    fn deinit(b: *ShutdownBench) void {
        b.join();
        b.app.deinit();
        b.threaded.deinit();
    }
};

var big_body: [8 << 20]u8 = undefined;
fn bigBodyHandler() Response {
    return Response.text(&big_body);
}

/// A shutdown while a large response is on its way to a slow reader: the reader
/// gets all of it, and then the connection closes.
fn testShutdownFinishesWrites(evented: bool, port: u16) !void {
    @memset(&big_body, 'x');
    var b: ShutdownBench = undefined;
    try b.init(port, .{ .idle_timeout_ms = 60_000 });
    defer b.deinit();
    try b.app.get("/big", bigBodyHandler);
    try b.start(evented);
    const io = b.threaded.io();

    var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var c = try addr.connect(io, .{ .mode = .stream });
    defer c.close(io);
    armRecvTimeout(c.socket.handle);
    var wb: [256]u8 = undefined;
    var w = c.writer(io, &wb);
    try w.interface.writeAll("GET /big HTTP/1.1\r\nHost: x\r\n\r\n");
    try w.interface.flush();
    var rb: [64 * 1024]u8 = undefined;
    var r = c.reader(io, &rb);
    while (std.mem.indexOf(u8, r.interface.buffered(), "\r\n\r\n") == null) try r.interface.fillMore();
    const he = std.mem.indexOf(u8, r.interface.buffered(), "\r\n\r\n").? + 4;
    try testing.expectEqual(big_body.len, parseClen(r.interface.buffered()[0..he]));
    r.interface.toss(he);
    var got: usize = 0;
    while (got < 64 * 1024) {
        got += r.interface.buffered().len;
        r.interface.toss(r.interface.buffered().len);
        try r.interface.fillMore();
    }

    const t0 = nowNs(io);
    b.app.requestShutdown(io);
    try io.sleep(.fromMilliseconds(200), .awake);
    while (true) {
        got += r.interface.buffered().len;
        r.interface.toss(r.interface.buffered().len);
        r.interface.fillMore() catch break;
    }
    try testing.expectEqual(big_body.len, got);
    b.join();
    try testing.expect(nowNs(io) - t0 < 5 * std.time.ns_per_s);
}

test "a shutdown lets a response on its way finish (threaded)" {
    try testShutdownFinishesWrites(false, 18623);
}

test "a shutdown lets a response on its way finish (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try testShutdownFinishesWrites(true, 18624);
}

/// A shutdown while the first of two complete pipelined requests runs, with half
/// a third behind them: both complete ones are answered, the second as the last.
fn testShutdownPipelined(evented: bool, port: u16) !void {
    var b: ShutdownBench = undefined;
    try b.init(port, .{ .idle_timeout_ms = 60_000 });
    defer b.deinit();
    try b.app.use(&slowMw);
    try b.app.get("/ping", pingHandler);
    try b.app.get("/slow", pingHandler);
    try b.start(evented);
    const io = b.threaded.io();

    var addr: net.IpAddress = .{ .ip4 = .loopback(port) };
    var c = try addr.connect(io, .{ .mode = .stream });
    defer c.close(io);
    armRecvTimeout(c.socket.handle);
    var wb: [256]u8 = undefined;
    var w = c.writer(io, &wb);
    try w.interface.writeAll("GET /slow HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHost: x\r\n\r\nGET /ping HTTP/1.1\r\nHo");
    try w.interface.flush();
    try io.sleep(.fromMilliseconds(100), .awake);
    b.app.requestShutdown(io);

    var rb: [4096]u8 = undefined;
    var r = c.reader(io, &rb);
    var out: [2048]u8 = undefined;
    const first = readResp(&r.interface, &out);
    try testing.expect(std.mem.startsWith(u8, first, "HTTP/1.1 200 OK"));
    try testing.expect(std.mem.indexOf(u8, first, "connection: keep-alive") != null);
    const second = readResp(&r.interface, &out);
    try testing.expect(std.mem.startsWith(u8, second, "HTTP/1.1 200 OK"));
    try testing.expect(std.mem.indexOf(u8, second, "connection: close") != null);
    try testing.expect(std.mem.endsWith(u8, second, "pong"));
    if (r.interface.peekByte()) |_| return error.TestUnexpectedResult else |_| {}
    b.join();
}

test "a shutdown answers the complete pipelined requests (threaded)" {
    try testShutdownPipelined(false, 18625);
}

test "a shutdown answers the complete pipelined requests (evented)" {
    if (!evented_supported) return error.SkipZigTest;
    try testShutdownPipelined(true, 18626);
}

test "tls: a record begun while waiting for a request has read_timeout_ms, not idle_timeout_ms" {
    if (!build_options.tls) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{ .read_timeout_ms = 500, .idle_timeout_ms = 60_000 });
    defer app.deinit();
    try app.get("/ping", pingHandler);
    const port: u16 = 18627;
    var loop_fut = try startTlsTestApp(io, &app, port, tls_fx.ec_pem);
    defer {
        app.requestShutdown(io);
        loop_fut.await(io);
    }

    const c = try TlsTestClient.connect(io, port, .{});
    defer c.deinit(io);
    // A request first: the record then begins while the connection waits for the next.
    try c.send("GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n");
    var o: [1024]u8 = undefined;
    try testing.expect(std.mem.startsWith(u8, readResp(c.reader(), &o), "HTTP/1.1 200 OK"));
    // The header of an application data record of 256 bytes, and 10 of them.
    const begun = [_]u8{ 0x17, 0x03, 0x03, 0x01, 0x00 } ++ @as([10]u8, @splat(0));
    try c.sock_w.interface.writeAll(&begun);
    try c.sock_w.interface.flush();
    var got: [256]u8 = undefined;
    const closed = try waitServerClose(io, c.stream.socket, &got);
    try testing.expect(closed.ms < 1500);
}

/// A stream that never has anything, and counts how often it is asked.
const IdleStream = struct {
    var asked: std.atomic.Value(usize) = .init(0);
    var self: IdleStream = .{};

    fn next(_: *IdleStream, _: []u8) response.PullResult {
        _ = asked.fetchAdd(1, .monotonic);
        return .{ .chunk = 0 };
    }
    fn handler() Response {
        return Response.streamPull(IdleStream, &self, next, "text/plain");
    }
};

test "streaming: input that nobody reads does not keep a waiting stream busy (evented)" {
    const run = struct {
        fn run(port: u16, _: []const u8) usize {
            const fd = sevSocket() catch return 1;
            if (!sevConnect(fd, port)) return 1;
            // The second request waits for the end of the stream.
            sevWrite(fd, "GET /idle HTTP/1.1\r\nHost: x\r\n\r\n") catch return 1;
            sevSleep(50);
            sevWrite(fd, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n") catch return 1;
            sevSleep(50);
            const before = IdleStream.asked.load(.monotonic);
            sevSleep(300);
            const n = IdleStream.asked.load(.monotonic) - before;
            // One question every 5 ms.
            if (n < 5 or n > 100) return n + 1;
            // The worker still notices that the client is gone.
            sevCloseFd(fd);
            sevSleep(100);
            const end = IdleStream.asked.load(.monotonic);
            sevSleep(100);
            return IdleStream.asked.load(.monotonic) - end;
        }
    }.run;
    if (!evented_supported) return error.SkipZigTest;
    var db = Db{ .msg = "pong" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    try app.get("/idle", IdleStream.handler);
    try app.get("/ping", pingHandler);
    try testing.expectEqual(@as(usize, 0), try runServed(&app, 18527, true, run));
}

// ---------------------------------------------------------------------------
// serveEventedTls, end to end. Ports 18520-18525 and 18528.
// ---------------------------------------------------------------------------

/// An app served by serveEventedTls in a thread of its own, with one worker.
const EventedTls = struct {
    threaded: Io.Threaded,
    db: Db,
    app: TestApp,
    port: u16,
    thread: std.Thread,
    err: ?anyerror = null,

    fn start(port: u16, opts: Options) !*EventedTls {
        const s = try testing.allocator.create(EventedTls);
        errdefer testing.allocator.destroy(s);
        s.* = .{
            .threaded = .init(testing.allocator, .{ .async_limit = .unlimited }),
            .db = .{ .msg = "pong" },
            .app = undefined,
            .port = port,
            .thread = undefined,
        };
        errdefer s.threaded.deinit();
        s.app = try .init(testing.allocator, &s.db, opts);
        errdefer s.app.deinit();
        try s.app.get("/ping", pingHandler);
        try s.app.get("/scheme", schemeHandler);
        try s.app.get("/ws", wsEchoHandler);
        try s.app.get("/big", stallHandler);
        try s.app.post("/echo", echoBody);
        s.thread = try .spawn(.{}, serve, .{s});
        sevWaitListening(port, 50);
        return s;
    }

    fn serve(s: *EventedTls) void {
        s.app.serveEventedTls(s.threaded.io(), .{ .ip4 = .loopback(s.port) }, tls_fx.ec_pem, .{ .workers = 1 }) catch |e| {
            s.err = e;
        };
    }

    /// Returns what serving ended with.
    fn stop(s: *EventedTls) ?anyerror {
        s.app.requestShutdown(s.threaded.io());
        s.thread.join();
        const err = s.err;
        s.app.deinit();
        s.threaded.deinit();
        testing.allocator.destroy(s);
        return err;
    }
};

const evented_tls_tests = build_options.tls and evented_supported;

test "evented tls: requests, keep-alive, pipelining, close_notify, https" {
    if (!evented_tls_tests) return error.SkipZigTest;
    const s = try EventedTls.start(18520, .{ .read_buffer_size = 512 });
    defer testing.expectEqual(null, s.stop()) catch @panic("serving failed");
    const io = s.threaded.io();
    const c = try TlsTestClient.connect(io, s.port, .{ .alpn = &.{ "h2", "http/1.1" }, .strict_close_notify = true });
    defer c.deinit(io);
    try testing.expectEqualStrings("http/1.1", c.conn.alpn_protocol.?);

    var out: [4096]u8 = undefined;
    try c.send("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n");
    try testing.expect(std.mem.endsWith(u8, readResp(c.reader(), &out), "pong"));
    // A pause, so that the connection is idle and without buffers.
    Io.sleep(io, .fromMilliseconds(20), .awake) catch {};
    try c.send("GET /scheme HTTP/1.1\r\nHost: x\r\n\r\n");
    try testing.expect(std.mem.endsWith(u8, readResp(c.reader(), &out), "\r\n\r\nhttps"));
    // 60 requests in one record, more than the turns of one event take in: no other
    // event tells of the rest.
    var many: std.ArrayList(u8) = .empty;
    defer many.deinit(testing.allocator);
    for (0..60) |_| try many.appendSlice(testing.allocator, "GET /ping HTTP/1.1\r\nHost: x\r\nX-Pad: " ++ &@as([200]u8, @splat('p')) ++ "\r\n\r\n");
    try c.send(many.items);
    for (0..60) |_| try testing.expect(std.mem.endsWith(u8, readResp(c.reader(), &out), "pong"));
    try c.send("POST /echo HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 5\r\n\r\nhello");
    try testing.expect(std.mem.endsWith(u8, readResp(c.reader(), &out), "hello"));
    // strict_close_notify: without one this is an error, not the end.
    try testing.expectEqual(@as(usize, 0), try c.reader().readSliceShort(&out));
}

test "evented tls: a body of many records arrives whole, also at a client that pauses" {
    if (!evented_tls_tests) return error.SkipZigTest;
    const s = try EventedTls.start(18521, .{});
    defer testing.expectEqual(null, s.stop()) catch @panic("serving failed");
    const io = s.threaded.io();
    const c = try TlsTestClient.connect(io, s.port, .{});
    defer c.deinit(io);
    const r = c.reader();
    try c.send("GET /big HTTP/1.1\r\nHost: x\r\n\r\n");
    Io.sleep(io, .fromMilliseconds(200), .awake) catch {};
    while (std.mem.indexOf(u8, r.buffered(), "\r\n\r\n") == null) try r.fillMore();
    const head = std.mem.indexOf(u8, r.buffered(), "\r\n\r\n").? + 4;
    try testing.expectEqual(stall_body.len, parseClen(r.buffered()[0..head]));
    r.toss(head);
    try r.discardAll(stall_body.len);
    var out: [1024]u8 = undefined;
    try c.send("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n");
    try testing.expect(std.mem.endsWith(u8, readResp(r, &out), "pong"));
}

test "evented tls: wss, many frames in one record" {
    if (!evented_tls_tests) return error.SkipZigTest;
    const s = try EventedTls.start(18522, .{ .read_buffer_size = 512 });
    defer testing.expectEqual(null, s.stop()) catch @panic("serving failed");
    const io = s.threaded.io();
    const c = try TlsTestClient.connect(io, s.port, .{});
    defer c.deinit(io);
    const r = c.reader();
    // The first frame comes with the handshake.
    const hi = [_]u8{ 0x81, 0x82, 0, 0, 0, 0, 'h', 'i' };
    try c.send("GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n" ++ hi);
    while (std.mem.indexOf(u8, r.buffered(), "\r\n\r\n") == null) try r.fillMore();
    try testing.expect(std.mem.startsWith(u8, r.buffered(), "HTTP/1.1 101"));
    r.toss(std.mem.indexOf(u8, r.buffered(), "\r\n\r\n").? + 4);
    try testing.expectEqualStrings("\x81\x02hi", try r.takeArray(4));
    const frames: [1500][8]u8 = @splat(hi);
    try c.send(@ptrCast(&frames));
    for (0..frames.len) |_| try testing.expectEqualStrings("\x81\x02hi", try r.takeArray(4));
    try c.send(&.{ 0x88, 0x80, 0, 0, 0, 0 });
    try testing.expectEqualStrings("\x88\x00", try r.takeArray(2));
}

test "evented tls: limits for the handshake, a request and an idle client" {
    if (!evented_tls_tests) return error.SkipZigTest;
    const s = try EventedTls.start(18523, .{ .read_timeout_ms = 600, .idle_timeout_ms = 1200 });
    defer testing.expectEqual(null, s.stop()) catch @panic("serving failed");
    const io = s.threaded.io();
    var got: [2048]u8 = undefined;
    const addr: net.IpAddress = .{ .ip4 = .loopback(s.port) };
    {
        // A byte now and then of a record that never ends does not buy time.
        const cs = try addr.connect(io, .{ .mode = .stream });
        defer cs.close(io);
        const t0 = nowNs(io);
        stallSend(cs, io, "\x16\x03\x01\x02\x00\x01") catch {};
        for (0..4) |_| {
            Io.sleep(io, .fromMilliseconds(100), .awake) catch {};
            stallSend(cs, io, "\x00") catch {};
        }
        const res = try waitServerClose(io, cs.socket, &got);
        try testing.expectEqual(@as(usize, 0), res.n);
        try testing.expect(nowNs(io) - t0 < 1100 * std.time.ns_per_ms);
    }
    {
        // Not TLS at all: closed at once, without an HTTP answer.
        const cs = try addr.connect(io, .{ .mode = .stream });
        defer cs.close(io);
        try stallSend(cs, io, "GET /ping HTTP/1.1\r\nHost: x\r\n\r\n");
        const res = try waitServerClose(io, cs.socket, &got);
        try testing.expectEqual(@as(usize, 0), res.n);
        try testing.expect(res.ms < 400);
    }
    {
        const c = try TlsTestClient.connect(io, s.port, .{});
        defer c.deinit(io);
        try c.send("GET /ping HTT");
        try testing.expect(std.mem.startsWith(u8, readResp(c.reader(), &got), "HTTP/1.1 408"));
    }
    // Records without data are no request and no sign of life.
    for ([_]bool{ false, true }) |ws| {
        const c = try TlsTestClient.connect(io, s.port, .{ .strict_close_notify = true });
        defer c.deinit(io);
        if (ws) {
            try c.send("GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n");
            try testing.expect(std.mem.startsWith(u8, readResp(c.reader(), &got), "HTTP/1.1 101"));
        }
        const t0 = nowNs(io);
        for (0..8) |_| {
            var rec: [64]u8 = undefined;
            stallSend(c.stream, io, try c.conn.cipher.encrypt(&rec, .application_data, "")) catch break;
            Io.sleep(io, .fromMilliseconds(100), .awake) catch {};
        }
        try testing.expectEqual(@as(usize, 0), try c.reader().readSliceShort(&got));
        const ms = @divTrunc(nowNs(io) - t0, std.time.ns_per_ms);
        try testing.expect(ms > 900 and ms < 1800);
    }
    {
        // Idle after the handshake is like idle between requests: no 408.
        const c = try TlsTestClient.connect(io, s.port, .{ .strict_close_notify = true });
        defer c.deinit(io);
        const t0 = nowNs(io);
        try testing.expectEqual(@as(usize, 0), try c.reader().readSliceShort(&got));
        try testing.expect(nowNs(io) - t0 > 900 * std.time.ns_per_ms);
    }
}

test "evented tls: part of a record is subject to read_timeout_ms, also without an idle limit" {
    if (!evented_tls_tests) return error.SkipZigTest;
    const s = try EventedTls.start(18528, .{ .read_timeout_ms = 500, .idle_timeout_ms = 0 });
    defer testing.expectEqual(null, s.stop()) catch @panic("serving failed");
    const io = s.threaded.io();
    const c = try TlsTestClient.connect(io, s.port, .{ .strict_close_notify = true });
    defer c.deinit(io);
    // An empty record in two parts: no request, and the limit is off again after it.
    var rec: [64]u8 = undefined;
    const empty = try c.conn.cipher.encrypt(&rec, .application_data, "");
    try stallSend(c.stream, io, empty[0..7]);
    Io.sleep(io, .fromMilliseconds(100), .awake) catch {};
    try stallSend(c.stream, io, empty[7..]);
    Io.sleep(io, .fromMilliseconds(800), .awake) catch {};
    var out: [1024]u8 = undefined;
    try c.send("GET /ping HTTP/1.1\r\nHost: x\r\n\r\n");
    try testing.expect(std.mem.endsWith(u8, readResp(c.reader(), &out), "pong"));
    const t0 = nowNs(io);
    try stallSend(c.stream, io, "\x17\x03\x03\x00\x40half");
    try testing.expectEqual(@as(usize, 0), try c.reader().readSliceShort(&out));
    const ms = @divTrunc(nowNs(io) - t0, std.time.ns_per_ms);
    try testing.expect(ms > 350 and ms < 1500);
}

test "evented tls: a bad pair is reported before the port is bound" {
    if (!evented_tls_tests) return error.SkipZigTest;
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var db = Db{ .msg = "" };
    var app = try TestApp.init(testing.allocator, &db, .{});
    defer app.deinit();
    const addr: net.IpAddress = .{ .ip4 = .loopback(18524) };
    try testing.expectError(error.KeyCertMismatch, app.serveEventedTls(io, addr, .{
        .cert = .{ .pem = tls_fx.ec_cert },
        .key = .{ .pem = tls_fx.ec2_key },
    }, .{}));
    var srv = try addr.listen(io, .{});
    srv.socket.close(io);
}

test "evented tls: shutdown closes open connections, and the App keeps no certificate" {
    if (!evented_tls_tests) return error.SkipZigTest;
    const s = try EventedTls.start(18525, .{});
    const io = s.threaded.io();
    var idle: [3]*TlsTestClient = undefined;
    for (&idle) |*c| c.* = try TlsTestClient.connect(io, s.port, .{ .strict_close_notify = true });
    var half = try (net.IpAddress{ .ip4 = .loopback(s.port) }).connect(io, .{ .mode = .stream });
    defer half.close(io);
    try stallSend(half, io, "\x16\x03\x01");
    Io.sleep(io, .fromMilliseconds(50), .awake) catch {};
    try testing.expect(s.app.tls_pair == null);
    s.app.requestShutdown(io);
    var buf: [16]u8 = undefined;
    for (idle) |c| try testing.expectEqual(@as(usize, 0), try c.reader().readSliceShort(&buf));
    for (idle) |c| c.deinit(io);
    try testing.expectEqual(null, s.stop());
}
