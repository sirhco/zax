//! Single-worker event loop: listen(SO_REUSEPORT) → epoll/kqueue → Conn state machines.
//!
//! Linux: epoll backend.  macOS/BSD: kqueue backend.  Both are fully supported.
//! On unsupported platforms (Windows, wasm) all `Worker` fn bodies are
//! `unreachable`; tests self-skip via `return error.SkipZigTest`.
//!
//! Cross-platform shape
//! --------------------
//! OS-specific bits are isolated:
//!
//!   • Socket syscalls: `std.posix.setsockopt` where available; `std.os.linux.*`
//!     raw calls on Linux; `std.c.*` on macOS/BSD for functions that `std.posix`
//!     does not yet expose in Zig 0.16 (socket, bind, listen, accept, close,
//!     getsockname, pipe, fcntl, nanosleep, write, read, connect).
//!
//!   • Wake mechanism: a self-pipe (pipe2 on Linux, pipe+fcntl on macOS) with
//!     CLOEXEC|NONBLOCK on both ends.  `wake()` writes 1 byte; the loop drains.
//!
//!   • accept: Linux uses linux.accept4 (sets NONBLOCK+CLOEXEC atomically).
//!     macOS has no accept4 — we use std.c.accept + fcntl(O_NONBLOCK|O_CLOEXEC).
//!
//!   • SIGPIPE: Linux uses MSG_NOSIGNAL on sendto.  macOS: SO_NOSIGPIPE is set
//!     on each accepted fd at accept time to prevent SIGPIPE on writes to a
//!     closed peer.
//!
//!   • Event buffer: typed as `[MAX_EVENTS]poller_mod.Poller.NativeEvent`.
//!     epoll → linux.epoll_event; kqueue → std.posix.Kevent.
//!
//! Dispatcher ctx contract (Task 8 → Task 9)
//! ------------------------------------------
//! `App(S).dispatch` takes a `std.Io` as its first argument (it is forwarded to
//! `makeCtx` and stored in `Ctx.io`).  Rather than storing `std.Io` on the
//! Worker itself, the `std.Io` travels inside the `Dispatcher.ctx`.  Callers
//! (Worker.init test, and `serveEvented` in Task 9) must build the Dispatcher
//! with a ctx that bundles both `*App` and the `std.Io`, then have `dispatchFn`
//! cast ctx → bundle and call `app.dispatch(bundle.io, req, arena, rid)`.
//!
//! USERS: do not use `Files` or any other blocking-IO extractor inside a handler
//! served by a Worker; blocking IO stalls the entire worker event loop (no new
//! accepts, no timer sweeps, no other connections can make progress).  Use only
//! sync/compute-only extractors (Path, Query, Json, State, etc.).

const std = @import("std");
const build_options = @import("build_options");
const tls_session = if (build_options.tls) @import("tls_session.zig") else @import("no_tls_session.zig");
const TlsSession = tls_session.TlsSession;
const builtin = @import("builtin");
const linux = std.os.linux;
const net = std.Io.net;

const conn_mod = @import("conn.zig");
const poller_mod = @import("poller.zig");
const timer_mod = @import("timer.zig");
const transport_mod = @import("transport.zig");
const request = @import("../http/request.zig");
const Response = @import("../http/response.zig").Response;

const ws_session = @import("ws_session.zig");
const h2_conn = @import("h2_conn.zig");
const h2_preface = @import("../h2/frame.zig").preface;

const Conn = conn_mod.Conn;
const Dispatcher = conn_mod.Dispatcher;
const monotonicNow = conn_mod.monotonicNow;
const Poller = poller_mod.Poller;
const TimerWheel = timer_mod.TimerWheel;
const Transport = transport_mod.Transport;
const IoResult = transport_mod.IoResult;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

pub const WorkerOpts = struct {
    max_connections: usize = 1024,
    read_buffer_size: usize,
    write_buffer_size: usize,
    keep_alive: bool,
    max_keep_alive_requests: usize,
    max_body_size: usize,
    read_timeout_ms: u32,
    idle_timeout_ms: u32,
    stream_repoll_ms: u32 = 5,
    stream_idle_timeout_ms: u32 = 0,
    tcp_nodelay: bool,
    /// If nonzero, set SO_SNDBUF to this value on each accepted socket.
    /// 0 = system default (no override).  Useful in tests to force write
    /// stalls on loopback where the default send buffer is too large.
    sndbuf_override: u32 = 0,
    ws_max_message_size: usize = 1 << 20,
    /// Set: every connection speaks TLS. Must outlive the worker.
    tls: ?*const tls_session.Config = null,
    /// Set: connections may speak HTTP/2.
    http2: ?h2_conn.Options = null,
};

// Whether this platform has a functional reactor backend.
const reactor_supported = switch (builtin.os.tag) {
    .linux, .macos, .ios, .tvos, .watchos, .visionos, .maccatalyst, .driverkit, .freebsd, .dragonfly, .netbsd, .openbsd => true,
    else => false,
};

/// Steps that one event gives a connection whose TLS layer holds more input.
const max_tls_rounds = 16;

/// Wait between accepts while they fail for lack of fds or memory.
pub const accept_retry_ms = 100;
/// Least time between two warnings about failing accepts. At the fd limit, accepts
/// succeed and fail in turn, so logging each run of failures would flood the log.
pub const accept_warn_ms = 10_000;

/// A self-contained epoll/kqueue worker: one listen socket, one self-pipe (wake),
/// and a preallocated pool of connection slots each owning its own buffers + arena.
pub const Worker = struct {
    gpa: std.mem.Allocator,
    dispatcher: Dispatcher,
    opts: WorkerOpts,
    addr: net.IpAddress,
    shutdown: *std.atomic.Value(bool),

    /// Preallocated connection slots.
    slots: []Slot,
    /// Free-list: indices into `slots` that are currently unused.
    free: []usize,
    free_len: usize,

    poller: Poller,
    timer: TimerWheel,
    listen_fd: i32,
    /// Set: `listen_fd` is shared with other workers (`initShared`), and the
    /// worker that opened it, which also shares it once another worker does.
    shared_listen: bool = false,
    /// Linux with several workers (set by `serveEvented`): how many of them have
    /// their socket open. A full worker closes its socket while another one
    /// listens, so that the kernel gives new connections to the others instead of
    /// queueing them for a worker that would only close them, and opens it again
    /// when one of its connections closes (`listen_fd` is -1 meanwhile).
    listeners: ?*std.atomic.Value(u32) = null,
    /// Self-pipe wake: write 1 byte to wake_wr to break epoll_wait;
    /// the loop drains wake_rd.  Both are CLOEXEC | NONBLOCK.
    wake_rd: i32,
    wake_wr: i32,
    /// Shared by the connections' TLS sessions, which point here.
    tls_buffers: tls_session.Buffers,
    h2_buffers: h2_conn.Buffers,
    /// Set when accept fails for a reason that lasts, such as fd exhaustion.
    /// The listen fd is removed from the poller to stop busy-spinning; it is
    /// re-added in closeSlot once a slot + fd frees up, and by `run` at
    /// `accept_retry_at`: the fds may have been held by another worker or the
    /// application, so this worker may have no connection to close.
    accept_paused: bool = false,
    accept_retry_at: i96 = 0,
    /// When the next warning about a failing accept may be logged.
    accept_warn_at: i96 = std.math.minInt(i96),
    /// Shutting down: the listen socket is closed, connections that wait for a request
    /// are closed, and the others run on until they end (`startDrain`).
    draining: bool = false,
    /// R3: one formatted Date per second for every connection on this worker.
    date_cache: @import("../http/response.zig").DateCache = .{},

    // Sentinel data.u64 values for the listen and wake fds.
    // They must not collide with any valid slot index (0..max_connections-1).
    const LISTEN_TOKEN: u64 = std.math.maxInt(u64);
    const WAKE_TOKEN: u64 = std.math.maxInt(u64) - 1;

    // Timer-wheel parameters: 100 ms tick, 1024 buckets → ~102 s range.
    const TW_TICK_MS: u32 = 100;
    const TW_WHEEL: usize = 1024;

    // epoll batch size.
    const MAX_EVENTS: usize = 64;

    // TCP listen backlog.
    const BACKLOG: u32 = 128;

    pub fn init(
        gpa: std.mem.Allocator,
        dispatcher: Dispatcher,
        opts: WorkerOpts,
        addr: net.IpAddress,
        shutdown: *std.atomic.Value(bool),
    ) !Worker {
        return initWith(gpa, dispatcher, opts, addr, shutdown, null);
    }

    /// Like `init`, but the worker accepts on a duplicate of `listen_fd`, another
    /// worker's listen socket, instead of opening its own. It then takes one
    /// connection per wake-up, and none while all its slots are in use, so that
    /// the workers sharing the socket divide the connections between them.
    pub fn initShared(
        gpa: std.mem.Allocator,
        dispatcher: Dispatcher,
        opts: WorkerOpts,
        addr: net.IpAddress,
        shutdown: *std.atomic.Value(bool),
        listen_fd: i32,
    ) !Worker {
        return initWith(gpa, dispatcher, opts, addr, shutdown, listen_fd);
    }

    fn initWith(
        gpa: std.mem.Allocator,
        dispatcher: Dispatcher,
        opts: WorkerOpts,
        addr: net.IpAddress,
        shutdown: *std.atomic.Value(bool),
        listen_from: ?i32,
    ) !Worker {
        if (!reactor_supported) unreachable;

        const slots = try gpa.alloc(Slot, opts.max_connections);
        errdefer gpa.free(slots);
        for (slots, 0..) |*s, i| {
            s.* = Slot.init(gpa, opts.read_buffer_size, opts.write_buffer_size);
            if (opts.http2 != null) s.read_alloc = @max(s.read_alloc, h2_conn.read_buffer_len);
            s.free_idx = i; // not meaningful yet but keeps things tidy
        }

        const free = try gpa.alloc(usize, opts.max_connections);
        errdefer gpa.free(free);
        for (free, 0..) |*f, i| f.* = opts.max_connections - 1 - i; // push in reverse so [0] is cheapest

        var poller = try Poller.init();
        errdefer poller.deinit();

        var timer = try TimerWheel.init(gpa, TW_TICK_MS, TW_WHEEL);
        errdefer timer.deinit();

        // Linux spreads connections over SO_REUSEPORT sockets, so each worker
        // has its own. Other systems give them all to one socket: the workers
        // there share one (see `initShared`).
        const lfd = if (listen_from) |fd| try dupFd(fd) else try openListen(addr);
        errdefer closeFd(lfd);
        // The port really bound, for opening the socket again (`listeners`).
        var bound = addr;
        bound.setPort(boundPort(lfd));

        // Self-pipe for wake(): CLOEXEC | NONBLOCK on both ends.
        // Linux: pipe2 (atomic). macOS: pipe + fcntl (no pipe2 on macOS).
        var wake_rd: i32 = undefined;
        var wake_wr: i32 = undefined;
        if (builtin.os.tag == .linux) {
            var pipe_fds: [2]i32 = undefined;
            const pipe_rc = linux.pipe2(&pipe_fds, linux.O{ .CLOEXEC = true, .NONBLOCK = true });
            if (linux.errno(pipe_rc) != .SUCCESS) return std.posix.unexpectedErrno(linux.errno(pipe_rc));
            wake_rd = pipe_fds[0];
            wake_wr = pipe_fds[1];
        } else {
            var pipe_fds: [2]std.c.fd_t = undefined;
            const pipe_rc = std.c.pipe(&pipe_fds);
            if (pipe_rc != 0) return std.posix.unexpectedErrno(std.posix.errno(pipe_rc));
            wake_rd = pipe_fds[0];
            wake_wr = pipe_fds[1];
            setFdFlags(wake_rd, std.c.O{ .NONBLOCK = true, .CLOEXEC = true });
            setFdFlags(wake_wr, std.c.O{ .NONBLOCK = true, .CLOEXEC = true });
        }
        errdefer closeFd(wake_rd);
        errdefer closeFd(wake_wr);

        var p = poller;
        try p.add(lfd, LISTEN_TOKEN, true, false);
        try p.add(wake_rd, WAKE_TOKEN, true, false);

        return .{
            .gpa = gpa,
            .dispatcher = dispatcher,
            .opts = opts,
            .addr = bound,
            .shutdown = shutdown,
            .slots = slots,
            .free = free,
            .free_len = opts.max_connections,
            .poller = p,
            .timer = timer,
            .listen_fd = lfd,
            .shared_listen = listen_from != null,
            .wake_rd = wake_rd,
            .wake_wr = wake_wr,
            .tls_buffers = .{ .gpa = gpa },
            .h2_buffers = .{ .gpa = gpa },
        };
    }

    pub fn deinit(self: *Worker) void {
        if (!reactor_supported) unreachable;
        if (self.listen_fd >= 0) closeFd(self.listen_fd);
        closeFd(self.wake_rd);
        closeFd(self.wake_wr);
        self.poller.deinit();
        self.timer.deinit();
        for (self.slots) |*s| s.deinit(self.gpa);
        self.tls_buffers.deinit();
        self.h2_buffers.deinit();
        self.gpa.free(self.slots);
        self.gpa.free(self.free);
        self.* = undefined;
    }

    /// Write 1 byte to the self-pipe write end to break a blocked poll wait.
    /// Safe to call from any thread.
    pub fn wake(self: *Worker) void {
        if (!reactor_supported) unreachable;
        const byte: u8 = 1;
        if (builtin.os.tag == .linux) {
            _ = linux.write(@intCast(self.wake_wr), @ptrCast(&byte), 1);
        } else {
            _ = std.c.write(self.wake_wr, @ptrCast(&byte), 1);
        }
    }

    /// Main event loop.  Runs until `shutdown.load(.acquire)` is true and a
    /// `wake()` call (or timer expiry) breaks the poll wait.
    pub fn run(self: *Worker) void {
        if (!reactor_supported) unreachable;

        // Capture a pointer to self for use in the timer expiry callback.
        // We store it in a thread-local so the *const fn(usize) callback can
        // reach it without needing a closure.
        g_worker = self;

        // Event buffer typed via the poller's native event type — when a
        // kqueue backend defines NativeEvent = std.posix.Kevent, this line
        // is the only worker declaration that changes.
        var events: [MAX_EVENTS]poller_mod.Poller.NativeEvent = undefined;

        while (true) {
            const now = monotonicNow();
            const timeout_ms = blk: {
                const t = self.timer.nextDeadlineMs(now);
                // -1 from nextDeadlineMs means no timers; cap to a maximum
                // so shutdown checks happen periodically.
                const wait_ms = if (t < 0) 1000 else t;
                if (!self.accept_paused) break :blk wait_ms;
                // Rounded up, so that the retry is due when the wait ends.
                const left_ns = @max(0, self.accept_retry_at - now);
                const left_ms: i32 = @intCast(@min(1000, @divTrunc(left_ns + std.time.ns_per_ms - 1, std.time.ns_per_ms)));
                break :blk @min(wait_ms, left_ms);
            };

            const n = self.poller.wait(events[0..], timeout_ms);

            // Process events.
            for (events[0..n]) |raw_ev| {
                const ev = poller_mod.eventFromRaw(raw_ev);

                if (ev.data == LISTEN_TOKEN) {
                    // Accept new connections (loop until WouldBlock).
                    self.acceptLoop();
                } else if (ev.data == WAKE_TOKEN) {
                    // Drain the self-pipe read end (discard bytes; purpose is
                    // only to unblock the poll wait).
                    var drain: [64]u8 = undefined;
                    while (true) {
                        if (builtin.os.tag == .linux) {
                            const rc = linux.read(@intCast(self.wake_rd), &drain, drain.len);
                            if (linux.errno(rc) == .AGAIN) break;
                            if (linux.errno(rc) != .SUCCESS or rc == 0) break;
                        } else {
                            const rc = std.c.read(self.wake_rd, &drain, drain.len);
                            if (rc < 0) {
                                const e = std.posix.errno(rc);
                                if (e == .AGAIN) break; // EAGAIN == EWOULDBLOCK on Darwin
                                break;
                            }
                            if (rc == 0) break;
                        }
                    }
                    // Shutdown check happens after the event loop below.
                } else {
                    // Connection event.
                    const slot_idx: usize = @as(u32, @truncate(ev.data));
                    if (slot_idx >= self.opts.max_connections) continue; // stale
                    const slot = &self.slots[slot_idx];
                    // Stale event for a slot that was closed, and maybe used again.
                    if (!slot.active or ev.data != self.token(slot_idx)) continue;

                    const fd = slot.fd;

                    if (ev.hup) {
                        // Peer closed its sending side, or error. WebSocket slots
                        // and parked streams close at once.
                        if (slot.ws != null) {
                            self.closeWsSlot(slot_idx, fd);
                            continue;
                        }
                        if (slot.conn.state == .streaming) {
                            self.closeSlot(slot_idx, fd);
                            continue;
                        }
                        // R7: a request sent just before the FIN is still in the
                        // kernel buffer — read and answer it, then close
                        // (a lingering slot discards the rest up to the EOF and closes).
                        slot.conn.peer_eof = true;
                        self.stepConn(slot_idx, fd);
                        continue;
                    }

                    // Input for a parked stream: not now (kqueue tells once).
                    if (slot.parked) continue;

                    // If the slot is in WS mode, route to the session.
                    if (slot.ws != null) {
                        const t = slot.transport();
                        const sess = &slot.ws.?;
                        // With TLS, "writable" can stand for input: see awaitInput.
                        const write = ev.writable and (slot.tls == null or sess.o_end > sess.o_start);
                        if (!write and slot.noData()) {
                            // The idle deadline stands.
                            self.awaitInput(slot_idx, fd) catch self.closeWsSlot(slot_idx, fd);
                            continue;
                        }
                        const result = if (write) sess.onWritable(t) else sess.onReadable(t);
                        self.handleWsResult(slot_idx, fd, result);
                        continue;
                    }

                    self.stepConn(slot_idx, fd);
                }
            }

            // Advance timer wheel after draining all events.
            const now2 = monotonicNow();
            self.timer.advance(now2, expiredCb);
            if (self.accept_paused and now2 >= self.accept_retry_at) self.resumeAccept();

            // Check shutdown after processing events + timers.
            if (!self.draining and self.shutdown.load(.acquire)) self.startDrain();
            // Drained: no connection is left.
            if (self.draining and self.free_len == self.opts.max_connections) break;
        }

        // Whatever is left (nothing, after a drain).
        self.drainAll();
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    fn acceptLoop(self: *Worker) void {
        while (true) {
            // A connection this worker can't take is left to the others.
            if (self.free_len == 0) {
                if (self.shared_listen) {
                    self.pauseFull();
                    return;
                }
                if (self.leaveListeners()) return;
            }
            // Peer address sink — `sockaddr.storage` so an IPv6 peer fits and
            // the buffer is correctly aligned (a bare `sockaddr` is 16 B/align 2).
            var ss: std.posix.sockaddr.storage = undefined;
            var salen: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.storage);
            const conn_fd: i32 = if (builtin.os.tag == .linux) blk: {
                const rc = linux.accept4(
                    @intCast(self.listen_fd),
                    @ptrCast(&ss),
                    &salen,
                    std.posix.SOCK.NONBLOCK | std.posix.SOCK.CLOEXEC,
                );
                const e = linux.errno(rc);
                if (e != .SUCCESS) switch (acceptFailure(e)) {
                    .skip => continue,
                    .drained => break,
                    .pause => {
                        self.pauseAccept(e);
                        break;
                    },
                };
                break :blk @as(i32, @intCast(rc));
            } else blk: {
                // macOS/BSD: no accept4 — use accept + fcntl.
                const rc = std.c.accept(self.listen_fd, @ptrCast(&ss), &salen);
                if (rc < 0) {
                    const e = std.posix.errno(rc);
                    switch (acceptFailure(e)) {
                        .skip => continue,
                        .drained => break,
                        .pause => {
                            self.pauseAccept(e);
                            break;
                        },
                    }
                }
                setFdFlags(rc, std.c.O{ .NONBLOCK = true, .CLOEXEC = true });
                break :blk rc;
            };

            // macOS: set SO_NOSIGPIPE to prevent SIGPIPE when writing to a
            // closed peer (Linux uses MSG_NOSIGNAL on sendto instead).
            if (builtin.os.tag != .linux) {
                const one: c_int = 1;
                _ = std.c.setsockopt(
                    conn_fd,
                    std.posix.SOL.SOCKET,
                    std.c.SO.NOSIGPIPE,
                    &one,
                    @sizeOf(c_int),
                );
            }

            // Set TCP_NODELAY if requested.
            if (self.opts.tcp_nodelay) {
                const one: c_int = 1;
                if (builtin.os.tag == .linux) {
                    _ = linux.setsockopt(
                        conn_fd,
                        std.posix.IPPROTO.TCP,
                        @intCast(std.posix.TCP.NODELAY),
                        @ptrCast(&one),
                        @sizeOf(c_int),
                    );
                } else {
                    _ = std.c.setsockopt(
                        conn_fd,
                        std.posix.IPPROTO.TCP,
                        std.posix.TCP.NODELAY,
                        &one,
                        @sizeOf(c_int),
                    );
                }
            }

            // Override SO_SNDBUF if requested (useful in tests to force write
            // stalls on loopback where the default send buffer is very large).
            if (self.opts.sndbuf_override != 0) {
                const sndbuf: c_int = @intCast(self.opts.sndbuf_override);
                if (builtin.os.tag == .linux) {
                    _ = linux.setsockopt(
                        conn_fd,
                        std.posix.SOL.SOCKET,
                        std.posix.SO.SNDBUF,
                        @ptrCast(&sndbuf),
                        @sizeOf(c_int),
                    );
                } else {
                    _ = std.c.setsockopt(
                        conn_fd,
                        std.posix.SOL.SOCKET,
                        std.posix.SO.SNDBUF,
                        &sndbuf,
                        @sizeOf(c_int),
                    );
                }
            }

            // Grab a free slot; shed the connection if pool is exhausted.
            if (self.free_len == 0) {
                closeFd(conn_fd);
                continue;
            }
            self.free_len -= 1;
            const slot_idx = self.free[self.free_len];
            const slot = &self.slots[slot_idx];

            // Allocate this slot's buffers on first use; shed the connection on OOM.
            slot.ensureBuffers(self.gpa) catch {
                closeFd(conn_fd);
                self.freeSlot(slot_idx);
                // Another worker sharing the socket may manage the next one.
                if (self.shared_listen) return;
                continue;
            };

            // Initialise / reuse the slot.
            slot.conn = Conn.init(slot.read_buf[0..slot.read_size], slot.write_buf, &slot.arena);
            applyConnConfig(&slot.conn, self.opts);
            slot.conn.stopping = self.shutdown;
            slot.conn.date_cache = &self.date_cache;
            if (self.opts.tls) |config| {
                slot.tls = TlsSession.init(&self.tls_buffers, sockTransport(conn_fd), config) catch {
                    closeFd(conn_fd);
                    self.freeSlot(slot_idx);
                    // Another worker sharing the socket may manage the next one.
                    if (self.shared_listen) return;
                    continue;
                };
            }
            slot.fd = conn_fd;
            slot.active = true;
            slot.parked = false;
            slot.maybe_h2 = self.opts.http2 != null;
            slot.timer_ns = no_deadline;
            slot.idle_deadline_ns = null;
            slot.generation +%= 1;

            // Register with poller (start readable).
            self.poller.add(conn_fd, self.token(slot_idx), true, false) catch {
                slot.endTls();
                closeFd(conn_fd);
                self.freeSlot(slot_idx);
                // Another worker sharing the socket may manage the next one.
                if (self.shared_listen) return;
                continue;
            };

            // Arm the idle deadline at accept time — NOT deferred to the first
            // conn.step call.  A peer that completes the TCP handshake but sends
            // nothing never triggers EPOLLIN, so conn.step never runs, and the
            // fd+slot would leak until process exit (idle-conn DoS / fd
            // exhaustion).  Pre-arming here closes that window.
            //
            // R8: a new connection waits for its first byte exactly like a
            // keep-alive connection between requests: `.keep_alive_idle` under
            // idle_timeout_ms (expiry closes silently, no 408). The first byte
            // switches to read_timeout_ms (conn.step's keep_alive_idle arm).
            // idle_timeout_ms == 0 → no deadline, no timer entry.
            slot.conn.armIdle();
            // A TLS connection has its handshake to do first, like on the threaded
            // backend within read_timeout_ms if that is set.
            if (slot.tls != null and self.opts.read_timeout_ms != 0)
                slot.conn.deadline_ns = monotonicNow() + @as(i96, self.opts.read_timeout_ms) * std.time.ns_per_ms;
            if (slot.conn.deadline_ns != no_deadline) self.timer.insert(slot_idx, slot.conn.deadline_ns);
            // One at a time: the other workers woke for the rest.
            if (self.shared_listen) return;
            // Full now: before the kernel queues more for this worker.
            if (self.free_len == 0 and self.leaveListeners()) return;
        }
    }

    /// See whether the connection speaks HTTP/2: it then starts with the preface.
    /// Returns false while that is open, or when the connection was closed.
    fn chooseProtocol(self: *Worker, slot_idx: usize, fd: i32) bool {
        const slot = &self.slots[slot_idx];
        const c = &slot.conn;
        const must = if (slot.tls) |*t| t.http2 else false;
        if (slot.tls != null and !must) {
            slot.maybe_h2 = false;
            return true;
        }
        while (true) {
            const got = c.read_buf[0..c.r_end];
            const n = @min(got.len, h2_preface.len);
            if (!std.mem.eql(u8, got[0..n], h2_preface[0..n])) break;
            if (n == h2_preface.len) {
                slot.startH2(self) catch break;
                return true;
            }
            switch (slot.transport().read(c.read_buf[c.r_end..])) {
                .ok => |len| {
                    if (len == 0) break;
                    if (c.r_end == 0) {
                        c.state = .reading_head;
                        c.deadline_ns = if (c.read_timeout_ms == 0) no_deadline else monotonicNow() + @as(i96, c.read_timeout_ms) * std.time.ns_per_ms;
                    }
                    c.r_end += len;
                },
                .would_block => {
                    if (c.peer_eof and !slot.readable()) break;
                    if (slot.tls != null and c.r_end == 0) slot.limitRecord();
                    self.handleStepResult(slot_idx, fd, .want_read, c);
                    return false;
                },
                .closed => break,
            }
        }
        if (must) {
            // The client chose HTTP/2 and must speak it.
            self.closeSlot(slot_idx, fd);
            return false;
        }
        slot.maybe_h2 = false;
        return true;
    }

    fn stepH2(self: *Worker, slot_idx: usize, fd: i32) void {
        const slot = &self.slots[slot_idx];
        const h2 = slot.h2.?;
        // While draining: GOAWAY, and the connection ends once its streams have.
        if (self.draining) h2.stop();
        var result: h2_conn.Conn.Result = undefined;
        var turn = h2_conn.Turn{};
        for (0..max_tls_rounds) |_| {
            const partial = if (slot.tls) |*t| t.partial() else false;
            result = h2.step(slot.transport(), &turn, partial, slot.conn.peer_eof);
            if (result != .wait or !result.wait.read or result.wait.write or !slot.readable()) break;
        }
        switch (result) {
            .wait => |w| {
                const deaf = !w.read and slot.conn.peer_eof;
                (if (deaf) self.poller.modNoHup(fd, self.token(slot_idx), true) else self.interest(slot_idx, fd, w.read, w.write or slot.readable())) catch
                    return self.closeSlot(slot_idx, fd);
                // A timer that comes too early does no harm, and most deadlines only move on.
                if (w.deadline < slot.timer_ns) {
                    slot.timer_ns = w.deadline;
                    self.timer.insert(slot_idx, w.deadline);
                }
            },
            .linger => {
                slot.endH2();
                self.timer.remove(slot_idx);
                slot.conn.startLinger(slot.transport());
                self.stepConn(slot_idx, fd);
            },
            .close => self.closeSlot(slot_idx, fd),
        }
    }

    /// Run the connection, after its TLS handshake if it has one.
    fn stepConn(self: *Worker, slot_idx: usize, fd: i32) void {
        const slot = &self.slots[slot_idx];
        const c = &slot.conn;
        if (slot.h2 != null) return self.stepH2(slot_idx, fd);
        if (slot.handshaking()) {
            const write = switch (slot.tls.?.handshake()) {
                .want_read => false,
                .want_write => true,
                .closed => return self.closeSlot(slot_idx, fd),
                .done => {
                    // From here on like a connection just accepted.
                    c.armIdle();
                    return self.stepConn(slot_idx, fd);
                },
            };
            if (!write and c.peer_eof) return self.closeSlot(slot_idx, fd);
            // The deadline set at accept stays: it is for the whole handshake.
            (if (write) self.rearmWrite(fd, slot_idx, c) else self.interest(slot_idx, fd, true, false)) catch
                self.closeSlot(slot_idx, fd);
            return;
        }
        if (slot.maybe_h2) {
            if (!self.chooseProtocol(slot_idx, fd)) return;
            if (slot.h2 != null) {
                self.timer.remove(slot_idx);
                return self.stepH2(slot_idx, fd);
            }
        }
        const t = slot.transport();
        var result: conn_mod.StepResult = .want_read;
        for (0..max_tls_rounds) |_| {
            // Between requests, a record without data is not the start of the next
            // one: the idle deadline stands.
            if (c.state == .keep_alive_idle and slot.noData()) {
                slot.limitRecord();
                break;
            }
            slot.idle_deadline_ns = null;
            result = c.step(t, self.dispatcher);
            // No event announces input that the TLS layer has taken from the socket.
            if (result != .want_read or !slot.readable()) break;
        }
        self.handleStepResult(slot_idx, fd, result, c);
    }

    /// Wait for input. If the TLS layer has some already, wait for the socket to be
    /// writable too: that is at once, after others had their turn.
    fn awaitInput(self: *Worker, slot_idx: usize, fd: i32) !void {
        try self.interest(slot_idx, fd, true, self.slots[slot_idx].readable());
    }

    fn handleStepResult(
        self: *Worker,
        slot_idx: usize,
        fd: i32,
        result: conn_mod.StepResult,
        c: *Conn,
    ) void {
        switch (result) {
            .want_read => {
                // Draining: a connection that waits for its next request ends.
                if (self.draining and self.waitsForRequest(slot_idx)) {
                    self.closeSlot(slot_idx, fd);
                    return;
                }
                // R7: after the peer's EOF nothing more can arrive; a read wait
                // would never end (Conn does not ask for one, but be safe).
                if (c.peer_eof and !self.slots[slot_idx].readable()) {
                    self.closeSlot(slot_idx, fd);
                    return;
                }
                self.awaitInput(slot_idx, fd) catch {
                    // epoll_ctl MOD failed — connection is unregisterable; close it.
                    self.closeSlot(slot_idx, fd);
                    return;
                };
                // Update timer deadline.
                if (c.deadline_ns != no_deadline) {
                    self.timer.insert(slot_idx, c.deadline_ns);
                } else {
                    self.timer.remove(slot_idx);
                }
            },
            .want_write => {
                self.rearmWrite(fd, slot_idx, c) catch {
                    self.closeSlot(slot_idx, fd);
                    return;
                };
                if (c.deadline_ns != no_deadline) {
                    self.timer.insert(slot_idx, c.deadline_ns);
                } else {
                    self.timer.remove(slot_idx);
                }
            },
            .want_stream_repoll => {
                // Producer returned chunk(0) — not ready yet (e.g. sparse SSE stream).
                // Wait for nothing but the peer's going away (hup → closeSlot): input has
                // to wait for the end of the stream, and must not wake the worker.
                // R7: after the peer's EOF no hup would come to reap it, so it
                // closes at once (Conn does not park then, but be safe). Draining: a
                // stream of unknown length may never end; it closes too.
                if (c.peer_eof or (self.draining and endless(c))) {
                    self.closeSlot(slot_idx, fd);
                    return;
                }
                self.park(slot_idx, fd) catch {
                    self.closeSlot(slot_idx, fd);
                    return;
                };
                if (c.deadline_ns != no_deadline) {
                    self.timer.insert(slot_idx, c.deadline_ns);
                } else {
                    self.timer.remove(slot_idx);
                }
            },
            .done_close => {
                self.closeSlot(slot_idx, fd);
            },
            .upgraded => {
                // Draining: no WebSocket session starts.
                if (self.draining) {
                    self.closeSlot(slot_idx, fd);
                    return;
                }
                const slot = &self.slots[slot_idx];
                const up = c.ws_upgrade.?;
                slot.ensureWsOut(self.gpa) catch {
                    self.closeSlot(slot_idx, fd);
                    return;
                };
                slot.ws = ws_session.WsSession.init(
                    slot.read_buf,
                    slot.ws_out_buf,
                    up.handler,
                    up.state_ptr,
                    slot.arena.allocator(),
                    self.opts.ws_max_message_size,
                );
                slot.ws.?.bind();
                slot.ws.?.seed(c.read_buf[c.r_start..c.r_end]);
                const ws_result = slot.ws.?.start(slot.transport());
                // A hup that came with the handshake: what arrived before it has
                // been answered; like any WebSocket slot after a hup, it closes.
                self.handleWsResult(slot_idx, fd, if (c.peer_eof) .done_close else ws_result);
            },
        }
    }

    /// Wait for what the slot's WebSocket session asks for, or close it. The
    /// slot may be free again on return.
    fn handleWsResult(self: *Worker, slot_idx: usize, fd: i32, first: conn_mod.StepResult) void {
        const slot = &self.slots[slot_idx];
        var result = first;
        for (1..max_tls_rounds) |_| {
            if (result != .want_read or !slot.readable()) break;
            result = slot.ws.?.onReadable(slot.transport());
        }
        const write = switch (result) {
            .want_read => false,
            .want_write => true,
            // The last two are not expected from WsSession; treat as close.
            .done_close, .want_stream_repoll, .upgraded => return self.closeWsSlot(slot_idx, fd),
        };
        (if (write) self.interest(slot_idx, fd, false, true) else self.awaitInput(slot_idx, fd)) catch
            return self.closeWsSlot(slot_idx, fd);
        self.armWsIdle(slot_idx, &slot.conn);
    }

    /// What the poller reports for the slot's connection. kqueue can report one fd
    /// twice in a batch; by the second time, the slot may have a new connection.
    fn token(self: *const Worker, slot_idx: usize) u64 {
        return @as(u64, self.slots[slot_idx].generation) << 32 | @as(u32, @intCast(slot_idx));
    }

    /// Wait for the fd to be readable and/or writable, and for the peer's going away.
    fn interest(self: *Worker, slot_idx: usize, fd: i32, read: bool, write: bool) !void {
        self.unpark(slot_idx, fd);
        try self.poller.mod(fd, self.token(slot_idx), read, write);
    }

    /// Wait for the peer's going away only.
    fn park(self: *Worker, slot_idx: usize, fd: i32) !void {
        const slot = &self.slots[slot_idx];
        if (slot.parked) return;
        try self.poller.park(fd, self.token(slot_idx));
        slot.parked = true;
    }

    fn unpark(self: *Worker, slot_idx: usize, fd: i32) void {
        const slot = &self.slots[slot_idx];
        if (slot.parked) self.poller.unpark(fd);
        slot.parked = false;
    }

    /// Re-arm a connection for writing. After the peer's EOF (R7) the hup
    /// (which would be reported forever) is left out.
    fn rearmWrite(self: *Worker, fd: i32, slot_idx: usize, c: *const Conn) !void {
        self.unpark(slot_idx, fd);
        if (c.peer_eof) return self.poller.modNoHup(fd, self.token(slot_idx), true);
        return self.interest(slot_idx, fd, false, true);
    }

    fn closeWsSlot(self: *Worker, slot_idx: usize, fd: i32) void {
        const slot = &self.slots[slot_idx];
        if (slot.ws) |*sess| sess.onClose(slot.transport());
        slot.ws = null;
        self.closeSlot(slot_idx, fd);
    }

    fn armWsIdle(self: *Worker, slot_idx: usize, c: *Conn) void {
        if (c.idle_timeout_ms == 0) {
            self.timer.remove(slot_idx);
            return;
        }
        const deadline = monotonicNow() + @as(i96, c.idle_timeout_ms) * 1_000_000;
        self.timer.insert(slot_idx, deadline);
    }

    fn closeSlot(self: *Worker, slot_idx: usize, fd: i32) void {
        self.slots[slot_idx].endH2();
        self.slots[slot_idx].endTls();
        self.poller.del(fd);
        closeFd(fd);
        self.timer.remove(slot_idx);
        self.slots[slot_idx].conn.cleanup.run();
        self.freeSlot(slot_idx);
        // If accept was paused due to fd exhaustion, re-register the listen fd
        // now that a slot + fd have been freed.
        if (self.accept_paused) self.resumeAccept();
    }

    /// Stop listening for `accept_retry_ms`, or until a connection closes.
    fn pauseAccept(self: *Worker, e: std.posix.E) void {
        const now = monotonicNow();
        if (now >= self.accept_warn_at) {
            std.log.warn("accept: {}, retrying every {d} ms", .{ e, accept_retry_ms });
            self.accept_warn_at = now + accept_warn_ms * std.time.ns_per_ms;
        }
        self.poller.del(self.listen_fd);
        self.accept_paused = true;
        self.accept_retry_at = now + accept_retry_ms * std.time.ns_per_ms;
    }

    /// Stop listening until one of this worker's connections closes. No warning:
    /// the other workers sharing the socket may have room.
    fn pauseFull(self: *Worker) void {
        self.poller.del(self.listen_fd);
        self.accept_paused = true;
        // No timed retry; far enough out that adding a wait to it can't overflow.
        self.accept_retry_at = std.math.maxInt(i64);
    }

    /// Close the listen socket if another worker still listens (see `listeners`).
    /// Connections already queued on it are reset, as a full worker would have
    /// closed them anyway.
    fn leaveListeners(self: *Worker) bool {
        const group = self.listeners orelse return false;
        var n = group.load(.acquire);
        while (n > 1) n = group.cmpxchgWeak(n, n - 1, .acq_rel, .acquire) orelse {
            self.poller.del(self.listen_fd);
            closeFd(self.listen_fd);
            self.listen_fd = -1;
            self.accept_paused = true;
            self.accept_retry_at = std.math.maxInt(i64);
            return true;
        };
        return false;
    }

    /// The poller is level-triggered, so connections already waiting are
    /// reported at once. If the poller refuses, stay paused and retry.
    fn resumeAccept(self: *Worker) void {
        if (self.listen_fd < 0) {
            // Not while draining for shutdown: the port is about to close.
            if (self.shutdown.load(.acquire)) return;
            self.listen_fd = openListen(self.addr) catch |e| {
                const now = monotonicNow();
                if (now >= self.accept_warn_at) {
                    std.log.warn("listen again: {t}, retrying every {d} ms", .{ e, accept_retry_ms });
                    self.accept_warn_at = now + accept_warn_ms * std.time.ns_per_ms;
                }
                self.accept_retry_at = now + accept_retry_ms * std.time.ns_per_ms;
                return;
            };
            _ = self.listeners.?.fetchAdd(1, .acq_rel);
        }
        self.poller.add(self.listen_fd, LISTEN_TOKEN, true, false) catch {
            self.accept_retry_at = monotonicNow() + accept_retry_ms * std.time.ns_per_ms;
            return;
        };
        self.accept_paused = false;
    }

    fn freeSlot(self: *Worker, slot_idx: usize) void {
        const slot = &self.slots[slot_idx];
        slot.active = false;
        slot.fd = -1;
        slot.ws = null;
        // Reset arena (retain capacity so the allocator re-uses it).
        _ = slot.arena.reset(.retain_capacity);
        self.free[self.free_len] = slot_idx;
        self.free_len += 1;
    }

    /// The shutdown begins: stop listening, and close the connections that would
    /// hold the drain without a request in progress. The rest run on under their
    /// own deadlines; their answers say `connection: close` (`Conn.stopping`).
    fn startDrain(self: *Worker) void {
        self.draining = true;
        if (self.listen_fd >= 0) {
            if (!self.accept_paused) self.poller.del(self.listen_fd);
            closeFd(self.listen_fd);
            self.listen_fd = -1;
            if (self.listeners) |group| _ = group.fetchSub(1, .acq_rel);
        }
        // Never again: `resumeAccept` also refuses during a shutdown.
        self.accept_paused = true;
        self.accept_retry_at = std.math.maxInt(i64);
        for (self.slots, 0..) |*slot, i| {
            if (!slot.active) continue;
            const fd = slot.fd;
            if (slot.ws != null) {
                self.closeWsSlot(i, fd);
            } else if (slot.h2 != null) {
                self.stepH2(i, fd);
            } else if (slot.handshaking() or endless(&slot.conn) or self.waitsForRequest(i)) {
                self.closeSlot(i, fd);
            }
        }
    }

    /// Whether the connection sends a stream of unknown length, such as SSE: it may never end.
    fn endless(c: *const Conn) bool {
        const ps = c.pull_streamer orelse return false;
        return ps.length == null;
    }

    /// Whether an HTTP/1.1 connection waits for a request with nothing of one here:
    /// nothing buffered, no TLS record begun, and nothing in the kernel.
    fn waitsForRequest(self: *Worker, slot_idx: usize) bool {
        const slot = &self.slots[slot_idx];
        const c = &slot.conn;
        if (c.state != .keep_alive_idle and c.state != .reading_head) return false;
        if (c.r_end != c.r_start) return false;
        if (slot.tls) |*t| if (t.readable() or t.partial()) return false;
        var fds = [1]std.posix.pollfd{.{ .fd = slot.fd, .events = std.posix.POLL.IN, .revents = 0 }};
        return (std.posix.poll(&fds, 0) catch 1) == 0;
    }

    fn drainAll(self: *Worker) void {
        for (self.slots, 0..) |*slot, i| {
            if (!slot.active) continue;
            if (slot.ws) |*sess| {
                sess.onClose(slot.transport());
                slot.ws = null;
            }
            if (slot.h2) |h2| h2.goodbye(slot.transport());
            slot.endH2();
            slot.endTls();
            self.poller.del(slot.fd);
            closeFd(slot.fd);
            self.timer.remove(i);
            slot.conn.cleanup.run();
            _ = slot.arena.reset(.retain_capacity);
            slot.active = false;
        }
        // Reset free list.
        self.free_len = self.opts.max_connections;
        for (self.free, 0..) |*f, i| f.* = self.opts.max_connections - 1 - i;
    }
};

// ---------------------------------------------------------------------------
// Connection slot
// ---------------------------------------------------------------------------

/// Owns the memory for one connection: buffers, arena, and the Conn state machine.
/// Buffers are allocated lazily on first accept (`ensureBuffers`) and retained across
/// reuse, so idle workers commit no per-connection buffer memory.
const Slot = struct {
    read_buf: []u8 = &.{},
    write_buf: []u8 = &.{},
    read_size: usize,
    write_size: usize,
    arena: std.heap.ArenaAllocator,
    conn: Conn = undefined, // valid only when active
    fd: i32 = -1,
    active: bool = false,
    parked: bool = false, // see Worker.park
    generation: u32 = 0, // of connections in this slot, see Worker.token
    h2: ?*h2_conn.Conn = null,
    maybe_h2: bool = false, // the first bytes decide
    timer_ns: i96 = no_deadline, // what an HTTP/2 connection has in the timer wheel
    read_alloc: usize, // of read_buf; HTTP/1.1 uses read_size of it
    free_idx: usize = 0, // index back into Worker.slots (set at alloc time)
    ws: ?ws_session.WsSession = null,
    ws_out_buf: []u8 = &.{}, // outbound WS buffer (lazily allocated on upgrade)
    tls: ?TlsSession = null, // while active, with WorkerOpts.tls
    idle_deadline_ns: ?i96 = null, // while a shorter one holds, see limitRecord

    fn transport(self: *Slot) Transport {
        return if (self.tls) |*t| t.transport() else sockTransport(self.fd);
    }

    fn handshaking(self: *const Slot) bool {
        return if (self.tls) |*t| t.hs != null else false;
    }

    /// Whether input waits that the poller does not know of.
    fn readable(self: *const Slot) bool {
        return if (self.tls) |*t| t.readable() else false;
    }

    /// Whether the event was only for the TLS layer: nothing to read came of it.
    fn noData(self: *Slot) bool {
        return if (self.tls) |*t| t.advance() == .nothing else false;
    }

    /// The rest of a record has to come within read_timeout_ms. Whether it is a
    /// request or not shows then; if not, the idle deadline holds again.
    fn limitRecord(self: *Slot) void {
        const c = &self.conn;
        if (!self.tls.?.partial()) {
            c.deadline_ns = self.idle_deadline_ns orelse return;
            self.idle_deadline_ns = null;
        } else if (self.idle_deadline_ns == null and c.read_timeout_ms != 0) {
            self.idle_deadline_ns = c.deadline_ns;
            const limit = monotonicNow() + @as(i96, c.read_timeout_ms) * std.time.ns_per_ms;
            if (c.deadline_ns == no_deadline or limit < c.deadline_ns) c.deadline_ns = limit;
        }
    }

    fn startH2(self: *Slot, w: *Worker) !void {
        const c = &self.conn;
        const h2 = try w.gpa.create(h2_conn.Conn);
        errdefer w.gpa.destroy(h2);
        const rest = c.r_end - h2_preface.len;
        h2.* = try .init(w.gpa, w.opts.http2.?, w.dispatcher, &w.h2_buffers, &w.date_cache, self.read_buf, rest);
        std.mem.copyForwards(u8, self.read_buf[0..rest], self.read_buf[h2_preface.len..c.r_end]);
        self.h2 = h2;
        self.maybe_h2 = false;
        c.r_end = 0;
    }

    fn endH2(self: *Slot) void {
        const h2 = self.h2 orelse return;
        const gpa = h2.gpa;
        h2.deinit();
        gpa.destroy(h2);
        self.h2 = null;
    }

    /// Before the fd is closed.
    fn endTls(self: *Slot) void {
        if (self.tls) |*t| {
            t.close();
            t.deinit();
        }
        self.tls = null;
    }

    // No allocation here — record sizes + init the (lazy) arena. Infallible.
    fn init(gpa: std.mem.Allocator, read_buf_size: usize, write_buf_size: usize) Slot {
        return .{
            .read_size = read_buf_size,
            .read_alloc = read_buf_size,
            .write_size = write_buf_size,
            .arena = std.heap.ArenaAllocator.init(gpa),
        };
    }

    // Allocate the read/write buffers on first use; idempotent (retained across reuse).
    fn ensureBuffers(self: *Slot, gpa: std.mem.Allocator) !void {
        if (self.read_buf.len == 0) self.read_buf = try gpa.alloc(u8, self.read_alloc);
        if (self.write_buf.len == 0) self.write_buf = try gpa.alloc(u8, self.write_size);
    }

    fn ensureWsOut(self: *Slot, gpa: std.mem.Allocator) !void {
        if (self.ws_out_buf.len == 0) self.ws_out_buf = try gpa.alloc(u8, self.write_size);
    }

    fn deinit(self: *Slot, gpa: std.mem.Allocator) void {
        if (self.read_buf.len != 0) gpa.free(self.read_buf);
        if (self.write_buf.len != 0) gpa.free(self.write_buf);
        if (self.ws_out_buf.len != 0) gpa.free(self.ws_out_buf);
        self.arena.deinit();
    }
};

// ---------------------------------------------------------------------------
// SockTransport — real non-blocking socket IO
// ---------------------------------------------------------------------------

/// Build a `Transport` vtable that reads/writes the given fd via syscalls.
fn sockTransport(fd: i32) Transport {
    // We store the fd as a usize and cast it in the vtable functions.
    // Zig requires that `context` is `*anyopaque`, so we bitcast the fd integer
    // into a pointer (it is never dereferenced, only bitcast back).
    const ctx: *anyopaque = @ptrFromInt(@as(usize, @intCast(fd)));
    return .{
        .context = ctx,
        .readFn = sockReadFn,
        .writeFn = sockWriteFn,
        .shutdownSendFn = sockShutdownSendFn,
    };
}

fn sockShutdownSendFn(ctx: *anyopaque) void {
    const fd: i32 = @intCast(@intFromPtr(ctx));
    if (builtin.os.tag == .linux) {
        _ = linux.shutdown(@intCast(fd), linux.SHUT.WR);
    } else {
        _ = std.c.shutdown(fd, std.c.SHUT.WR);
    }
}

fn sockReadFn(ctx: *anyopaque, buf: []u8) IoResult {
    const fd: i32 = @intCast(@intFromPtr(ctx));
    // std.posix.read handles EINTR internally (retries) and maps EAGAIN →
    // error.WouldBlock.  Works on both Linux and macOS.
    const n = std.posix.read(fd, buf) catch |err| switch (err) {
        error.WouldBlock => return .would_block,
        error.ConnectionResetByPeer => return .closed,
        else => return .closed,
    };
    if (n == 0) return .closed; // EOF
    return .{ .ok = n };
}

fn sockWriteFn(ctx: *anyopaque, buf: []const u8) IoResult {
    const fd: i32 = @intCast(@intFromPtr(ctx));
    if (builtin.os.tag == .linux) {
        // MSG_NOSIGNAL suppresses SIGPIPE on Linux when writing to a closed peer.
        const rc = linux.sendto(@intCast(fd), buf.ptr, buf.len, linux.MSG.NOSIGNAL, null, 0);
        const e = linux.errno(rc);
        return switch (e) {
            .SUCCESS => .{ .ok = @intCast(rc) },
            .AGAIN => .would_block,
            .CONNRESET, .CONNABORTED, .PIPE => .closed,
            .INTR => .would_block,
            else => .closed,
        };
    } else {
        // macOS/BSD: SO_NOSIGPIPE is set on the socket at accept time so we
        // don't need MSG_NOSIGNAL.  Use std.c.send (no flags needed).
        const rc = std.c.send(fd, buf.ptr, buf.len, 0);
        if (rc < 0) {
            const e = std.posix.errno(rc);
            return switch (e) {
                .AGAIN => .would_block, // EAGAIN == EWOULDBLOCK on Darwin
                .CONNRESET, .CONNABORTED, .PIPE => .closed,
                .INTR => .would_block,
                else => .closed,
            };
        }
        return .{ .ok = @intCast(rc) };
    }
}

// ---------------------------------------------------------------------------
// Timer-expiry callback (thread-local worker pointer)
// ---------------------------------------------------------------------------

/// Thread-local pointer to the running Worker.  Set at the top of `run`.
threadlocal var g_worker: ?*Worker = null;

fn expiredCb(slot_idx: usize) void {
    const w = g_worker orelse return;
    if (slot_idx >= w.opts.max_connections) return;
    const slot = &w.slots[slot_idx];
    if (!slot.active) return;

    const fd = slot.fd;

    // WS slot: idle timeout → close the session.
    if (slot.ws != null) {
        w.closeWsSlot(slot_idx, fd);
        return;
    }

    if (slot.h2 != null) {
        slot.timer_ns = no_deadline;
        return w.stepH2(slot_idx, fd);
    }

    // The handshake took too long: close without a word.
    if (slot.handshaking()) return w.closeSlot(slot_idx, fd);

    if (slot.maybe_h2) {
        if (slot.tls != null) return w.closeSlot(slot_idx, fd);
        slot.maybe_h2 = false; // a slow HTTP/1.1 request, then
    }

    const result = slot.conn.onDeadline();
    switch (result) {
        .want_write => {
            // Send the 408 best-effort.
            w.stepConn(slot_idx, fd);
        },
        .done_close => {
            w.closeSlot(slot_idx, fd);
        },
        .want_read => {
            // Shouldn't happen from onDeadline, but handle gracefully.
            if (slot.conn.peer_eof) return w.closeSlot(slot_idx, fd);
            w.interest(slot_idx, fd, true, false) catch {
                w.closeSlot(slot_idx, fd);
            };
        },
        .want_stream_repoll => {
            // onDeadline for .streaming returns .want_write, not .want_stream_repoll.
            // This branch is unreachable in practice but required by the exhaustive switch.
            // Treat as another park: keep read armed, re-insert the timer.
            if (slot.conn.peer_eof) return w.closeSlot(slot_idx, fd);
            w.interest(slot_idx, fd, true, false) catch {
                w.closeSlot(slot_idx, fd);
                return;
            };
            if (slot.conn.deadline_ns != no_deadline) {
                w.timer.insert(slot_idx, slot.conn.deadline_ns);
            }
        },
        .upgraded => {
            // onDeadline on a non-WS conn returning .upgraded is unexpected; close.
            w.closeSlot(slot_idx, fd);
        },
    }
}

// ---------------------------------------------------------------------------
// Cross-platform fd helpers
// ---------------------------------------------------------------------------

/// Close a file descriptor.  Works on Linux (linux.close) and macOS/BSD (std.c.close).
/// A non-blocking listen socket on `addr` with SO_REUSEADDR and SO_REUSEPORT.
fn openListen(addr: net.IpAddress) !i32 {
    // Create listen socket.
    // Linux: linux.socket returns usize (raw syscall); macOS/BSD: std.c.socket returns c_int.
    const lfd: i32 = if (builtin.os.tag == .linux) blk: {
        const rc = linux.socket(
            std.posix.AF.INET,
            std.posix.SOCK.STREAM | std.posix.SOCK.NONBLOCK | std.posix.SOCK.CLOEXEC,
            0,
        );
        if (linux.errno(rc) != .SUCCESS) return std.posix.unexpectedErrno(linux.errno(rc));
        break :blk @intCast(rc);
    } else blk: {
        const rc = std.c.socket(std.posix.AF.INET, std.posix.SOCK.STREAM, 0);
        if (rc < 0) return std.posix.unexpectedErrno(std.posix.errno(rc));
        // Set NONBLOCK + CLOEXEC via fcntl.
        setFdFlags(rc, std.c.O{ .NONBLOCK = true, .CLOEXEC = true });
        break :blk rc;
    };
    errdefer closeFd(lfd);

    // SO_REUSEADDR and SO_REUSEPORT via std.posix.setsockopt (available on
    // both Linux and macOS in Zig 0.16).
    const one: c_int = 1;
    try std.posix.setsockopt(lfd, std.posix.SOL.SOCKET, std.posix.SO.REUSEADDR, std.mem.asBytes(&one));
    try std.posix.setsockopt(lfd, std.posix.SOL.SOCKET, std.posix.SO.REUSEPORT, std.mem.asBytes(&one));

    // Bind. Back the sockaddr with `sockaddr.storage` (aligned + sized for
    // IPv6); a bare `sockaddr` would trap on the alignment cast on Linux.
    var ss: std.posix.sockaddr.storage = undefined;
    const sa_len = ipAddrToSockaddr(addr, &ss);
    if (builtin.os.tag == .linux) {
        const rc = linux.bind(lfd, @ptrCast(&ss), sa_len);
        if (linux.errno(rc) != .SUCCESS) return std.posix.unexpectedErrno(linux.errno(rc));
    } else {
        const rc = std.c.bind(lfd, @ptrCast(&ss), sa_len);
        if (rc != 0) return std.posix.unexpectedErrno(std.posix.errno(rc));
    }

    // Listen.
    if (builtin.os.tag == .linux) {
        const rc = linux.listen(lfd, Worker.BACKLOG);
        if (linux.errno(rc) != .SUCCESS) return std.posix.unexpectedErrno(linux.errno(rc));
    } else {
        const rc = std.c.listen(lfd, Worker.BACKLOG);
        if (rc != 0) return std.posix.unexpectedErrno(std.posix.errno(rc));
    }
    return lfd;
}

/// A CLOEXEC duplicate of `fd`, for a worker that shares another worker's socket.
fn dupFd(fd: i32) !i32 {
    if (builtin.os.tag == .linux) {
        const rc = linux.fcntl(fd, linux.F.DUPFD_CLOEXEC, 0);
        if (linux.errno(rc) != .SUCCESS) return std.posix.unexpectedErrno(linux.errno(rc));
        return @intCast(rc);
    }
    const rc = std.c.fcntl(fd, std.c.F.DUPFD_CLOEXEC, @as(c_int, 0));
    if (rc < 0) return std.posix.unexpectedErrno(std.posix.errno(rc));
    return rc;
}

fn closeFd(fd: i32) void {
    if (builtin.os.tag == .linux) {
        _ = linux.close(@intCast(fd));
    } else {
        _ = std.c.close(fd);
    }
}

/// Copy per-connection configuration fields from WorkerOpts onto a freshly
/// initialised Conn.  Called by acceptLoop; also used directly by tests so
/// that a regression (dropped assignment) fails the test, not just the
/// inline logic.
fn applyConnConfig(conn: *Conn, opts: WorkerOpts) void {
    conn.keep_alive = opts.keep_alive;
    conn.max_keep_alive_requests = opts.max_keep_alive_requests;
    conn.max_body_size = opts.max_body_size;
    conn.read_timeout_ms = opts.read_timeout_ms;
    conn.idle_timeout_ms = opts.idle_timeout_ms;
    conn.stream_repoll_ms = opts.stream_repoll_ms;
    conn.stream_idle_timeout_ms = opts.stream_idle_timeout_ms;
}

const AcceptFailure = enum {
    /// Only that one connection is lost, or a signal came in: accept the next.
    skip,
    /// No connection is waiting.
    drained,
    /// Out of fds or memory, usually: accepting again at once would spin.
    pause,
};

fn acceptFailure(e: std.posix.E) AcceptFailure {
    return switch (e) {
        .INTR, .CONNABORTED, .PROTO => .skip,
        .AGAIN => .drained, // EAGAIN == EWOULDBLOCK on Linux and Darwin
        else => .pause,
    };
}

/// Set O_NONBLOCK + O_CLOEXEC on `fd` via fcntl.  macOS/BSD only.
/// On Linux, prefer to set these flags atomically at socket/pipe creation time.
fn setFdFlags(fd: i32, flags: std.c.O) void {
    // Get current file status flags and add the requested ones.
    const cur = std.c.fcntl(fd, std.c.F.GETFL);
    // Build the new flags value by ORing the packed struct bits.
    // Cast through u32 to avoid packed-struct comparisons.
    const cur_u: u32 = @bitCast(@as(std.c.O, @bitCast(@as(u32, @intCast(if (cur < 0) 0 else cur)))));
    const add_u: u32 = @bitCast(flags);
    _ = std.c.fcntl(fd, std.c.F.SETFL, cur_u | add_u);
    // Also set FD_CLOEXEC via F.SETFD (separate from O_CLOEXEC on some BSDs).
    if (flags.CLOEXEC) {
        _ = std.c.fcntl(fd, std.c.F.SETFD, @as(c_int, std.c.FD_CLOEXEC));
    }
}

// Sentinel value matching conn.zig's private `no_deadline` constant.
// conn.zig initialises `deadline_ns` to `maxInt(i96)`; we compare against this
// to decide whether to arm the timer wheel after accepting a connection.
const no_deadline: i96 = std.math.maxInt(i96);

// ---------------------------------------------------------------------------
// Address helpers
// ---------------------------------------------------------------------------

/// Convert a `net.IpAddress` into a caller-provided `sockaddr.storage` for
/// syscall use, returning the sockaddr length. `storage` is used purely as an
/// aligned (align 8), full-size (128 B) backing buffer — large enough for
/// `sockaddr.in6` and aligned for the `u32` fields, so the reinterpret casts
/// below are sound. (A bare `sockaddr` is only 16 B / align 2 — casting it to
/// `sockaddr.in`/`.in6` traps `incorrect alignment` on Linux and is undersized
/// for IPv6.)
fn ipAddrToSockaddr(addr: net.IpAddress, out: *std.posix.sockaddr.storage) std.posix.socklen_t {
    switch (addr) {
        .ip4 => |ip4| {
            const sa: *std.posix.sockaddr.in = @ptrCast(out);
            sa.* = .{
                .family = std.posix.AF.INET,
                // Ip4Address.bytes is in network byte order (big-endian).
                .addr = @bitCast(ip4.bytes),
                // Ip4Address.port is in native byte order; syscalls want big-endian.
                .port = std.mem.nativeToBig(u16, ip4.port),
                .zero = @splat(0),
            };
            return @sizeOf(std.posix.sockaddr.in);
        },
        .ip6 => |ip6| {
            const sa: *std.posix.sockaddr.in6 = @ptrCast(out);
            sa.* = .{
                .family = std.posix.AF.INET6,
                .port = std.mem.nativeToBig(u16, ip6.port),
                .flowinfo = ip6.flow,
                .addr = ip6.bytes,
                .scope_id = 0,
            };
            return @sizeOf(std.posix.sockaddr.in6);
        },
    }
}

// ---------------------------------------------------------------------------
// Test helpers — cross-platform socket primitives
// ---------------------------------------------------------------------------

/// Get the bound port from a listening fd via getsockname.
/// The port a socket is bound to (the same offset in sockaddr.in and .in6).
fn boundPort(fd: i32) u16 {
    var ss: std.posix.sockaddr.storage = undefined;
    var sa_len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.storage);
    if (builtin.os.tag == .linux) {
        _ = linux.getsockname(@intCast(fd), @ptrCast(&ss), &sa_len);
    } else {
        _ = std.c.getsockname(fd, @ptrCast(&ss), &sa_len);
    }
    const sa_in: *const std.posix.sockaddr.in = @ptrCast(&ss);
    return std.mem.bigToNative(u16, sa_in.port);
}

/// Create a blocking client socket and connect to localhost:port.
/// Returns the fd; caller must closeFd.
fn testConnect(port: u16) !i32 {
    const fd: i32 = if (builtin.os.tag == .linux) blk: {
        const rc = linux.socket(std.posix.AF.INET, std.posix.SOCK.STREAM | std.posix.SOCK.CLOEXEC, 0);
        if (linux.errno(rc) != .SUCCESS) return error.SocketFailed;
        break :blk @as(i32, @intCast(rc));
    } else blk: {
        const rc = std.c.socket(std.posix.AF.INET, std.posix.SOCK.STREAM, 0);
        if (rc < 0) return error.SocketFailed;
        setFdFlags(rc, std.c.O{ .CLOEXEC = true });
        break :blk rc;
    };
    errdefer closeFd(fd);

    var sa_in = std.posix.sockaddr.in{
        .family = std.posix.AF.INET,
        .port = std.mem.nativeToBig(u16, port),
        .addr = std.mem.nativeToBig(u32, 0x7F000001),
        .zero = @splat(0),
    };
    const ok: bool = if (builtin.os.tag == .linux) blk: {
        const rc = linux.connect(@intCast(fd), @ptrCast(&sa_in), @sizeOf(std.posix.sockaddr.in));
        break :blk linux.errno(rc) == .SUCCESS;
    } else blk: {
        const rc = std.c.connect(fd, @ptrCast(&sa_in), @sizeOf(std.posix.sockaddr.in));
        break :blk rc == 0;
    };
    if (!ok) return error.ConnectFailed;
    return fd;
}

/// Sleep for `ms` milliseconds.
fn testSleep(ms: u64) void {
    if (builtin.os.tag == .linux) {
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

/// Write all bytes to fd.
fn testWrite(fd: i32, data: []const u8) !void {
    var sent: usize = 0;
    while (sent < data.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(linux.write(@intCast(fd), data[sent..].ptr, data.len - sent))
        else
            std.c.write(fd, data[sent..].ptr, data.len - sent);
        if (n <= 0) return error.SendFailed;
        sent += @intCast(n);
    }
}

/// Read bytes from a blocking fd into buf until a complete HTTP response.
fn testRecvResponse(fd: i32, buf: []u8) []u8 {
    var total: usize = 0;
    while (total < buf.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(linux.read(@intCast(fd), buf[total..].ptr, buf.len - total))
        else
            std.c.read(fd, buf[total..].ptr, buf.len - total);
        if (n <= 0) break;
        total += @intCast(n);
        const so_far = buf[0..total];
        if (std.mem.indexOf(u8, so_far, "\r\n\r\n")) |sep| {
            const headers = so_far[0 .. sep + 4];
            if (std.mem.indexOf(u8, headers, "content-length: ")) |cl_start| {
                const after = headers[cl_start + "content-length: ".len ..];
                const end = std.mem.indexOfAny(u8, after, "\r\n") orelse after.len;
                const clen = std.fmt.parseInt(usize, after[0..end], 10) catch 0;
                if (total - (sep + 4) >= clen) break;
            } else break;
        }
    }
    return buf[0..total];
}

/// Set fd to non-blocking mode.
fn testSetNonblock(fd: i32) void {
    if (builtin.os.tag == .linux) {
        _ = linux.fcntl(@intCast(fd), linux.F.SETFL, linux.SOCK.NONBLOCK);
    } else {
        setFdFlags(fd, std.c.O{ .NONBLOCK = true });
    }
}

/// Read one chunk from fd in non-blocking mode.
/// Returns: positive = bytes read, 0 = EOF, -1 = EAGAIN, -2 = RST/error.
fn testReadNonblock(fd: i32, buf: []u8) isize {
    if (builtin.os.tag == .linux) {
        const rc = linux.read(@intCast(fd), buf.ptr, buf.len);
        const e = linux.errno(rc);
        if (e == .SUCCESS and rc == 0) return 0; // EOF
        if (e == .AGAIN) return -1;
        if (e == .CONNRESET or e == .PIPE) return -2;
        if (e != .SUCCESS) return -2;
        return @intCast(rc);
    } else {
        const rc = std.c.read(fd, buf.ptr, buf.len);
        if (rc == 0) return 0; // EOF
        if (rc < 0) {
            const e = std.posix.errno(rc);
            if (e == .AGAIN) return -1; // EAGAIN == EWOULDBLOCK on Darwin
            return -2;
        }
        return rc;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// A worker that counts the requests it serves.
const SpreadCounter = struct {
    n: std.atomic.Value(u32) = .init(0),
    fn dispatch(ctx: *anyopaque, req: *const request.Request, arena: *std.heap.ArenaAllocator) Response {
        _ = req;
        _ = arena;
        const c: *SpreadCounter = @ptrCast(@alignCast(ctx));
        _ = c.n.fetchAdd(1, .monotonic);
        return Response.text("ok");
    }
};

const spread_opts = WorkerOpts{
    .max_connections = 64,
    .read_buffer_size = 4096,
    .write_buffer_size = 4096,
    .keep_alive = true,
    .max_keep_alive_requests = 100,
    .max_body_size = 0,
    .read_timeout_ms = 5000,
    .idle_timeout_ms = 5000,
    .tcp_nodelay = true,
};

test "worker: workers sharing a socket divide a burst of connections" {
    if (!reactor_supported) return error.SkipZigTest;
    // Workers share a socket only outside Linux. On Linux the kernel wakes whichever
    // worker it likes, and on a small machine one of them may take all connections.
    if (builtin.os.tag == .linux) return error.SkipZigTest;
    const testing = std.testing;
    const n_workers = 4;
    const n_conns = 64;

    var shutdown = std.atomic.Value(bool).init(false);
    var counters: [n_workers]SpreadCounter = @splat(.{});
    var workers: [n_workers]Worker = undefined;
    var threads: [n_workers]std.Thread = undefined;
    const addr = net.IpAddress{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };

    var inited: usize = 0;
    defer for (workers[0..inited]) |*w| w.deinit();
    for (0..n_workers) |i| {
        const disp = Dispatcher{ .ctx = @ptrCast(&counters[i]), .dispatchFn = SpreadCounter.dispatch };
        workers[i] = if (i == 0)
            try Worker.init(testing.allocator, disp, spread_opts, addr, &shutdown)
        else
            try Worker.initShared(testing.allocator, disp, spread_opts, addr, &shutdown, workers[0].listen_fd);
        inited += 1;
    }
    workers[0].shared_listen = true;
    const port = boundPort(workers[0].listen_fd);

    for (0..n_workers) |i| threads[i] = try std.Thread.spawn(.{}, Worker.run, .{&workers[i]});
    defer {
        shutdown.store(true, .release);
        for (&workers) |*w| w.wake();
        for (threads) |t| t.join();
    }
    testSleep(10);

    // All at once, as a load generator opens them; each one stays open.
    var fds: [n_conns]i32 = undefined;
    var opened: usize = 0;
    defer for (fds[0..opened]) |fd| closeFd(fd);
    for (&fds) |*fd| {
        fd.* = try testConnect(port);
        opened += 1;
    }
    for (fds) |fd| try testWrite(fd, "GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    for (fds) |fd| {
        var buf: [1024]u8 = undefined;
        try testing.expect(std.mem.indexOf(u8, testRecvResponse(fd, &buf), "200") != null);
    }

    // Not all four need a share: with fewer free cores than workers, the
    // workers that run take the connections. But one worker taking all of
    // them is what a socket per worker does on macOS.
    var total: u32 = 0;
    var serving: usize = 0;
    for (&counters) |*c| {
        const n = c.n.load(.monotonic);
        if (n > 0) serving += 1;
        total += n;
    }
    try testing.expect(serving >= 2);
    try testing.expectEqual(@as(u32, n_conns), total);
}

test "worker: a full worker leaves a shared socket's connections to the others" {
    if (!reactor_supported) return error.SkipZigTest;
    const testing = std.testing;

    var shutdown = std.atomic.Value(bool).init(false);
    var counters: [2]SpreadCounter = @splat(.{});
    const addr = net.IpAddress{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var one = spread_opts;
    one.max_connections = 1;

    var full = try Worker.init(testing.allocator, .{ .ctx = @ptrCast(&counters[0]), .dispatchFn = SpreadCounter.dispatch }, one, addr, &shutdown);
    defer full.deinit();
    var other = try Worker.initShared(testing.allocator, .{ .ctx = @ptrCast(&counters[1]), .dispatchFn = SpreadCounter.dispatch }, spread_opts, addr, &shutdown, full.listen_fd);
    defer other.deinit();
    full.shared_listen = true;
    const port = boundPort(full.listen_fd);

    var t_full = try std.Thread.spawn(.{}, Worker.run, .{&full});
    var t_other: ?std.Thread = null;
    defer {
        shutdown.store(true, .release);
        full.wake();
        other.wake();
        t_full.join();
        if (t_other) |t| t.join();
    }

    // Only `full` runs: it takes the first connection and has no room left.
    const c1 = try testConnect(port);
    defer closeFd(c1);
    var buf: [1024]u8 = undefined;
    try testWrite(c1, "GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    try testing.expect(std.mem.indexOf(u8, testRecvResponse(c1, &buf), "200") != null);
    try testing.expectEqual(@as(u32, 1), counters[0].n.load(.monotonic));

    // The second one waits for a worker with room instead of being shed.
    const c2 = try testConnect(port);
    defer closeFd(c2);
    try testWrite(c2, "GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    testSleep(150); // past accept_retry_ms
    t_other = try std.Thread.spawn(.{}, Worker.run, .{&other});
    try testing.expect(std.mem.indexOf(u8, testRecvResponse(c2, &buf), "200") != null);
    try testing.expectEqual(@as(u32, 1), counters[1].n.load(.monotonic));
}

test "worker: on Linux a full worker leaves new connections to the others" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const testing = std.testing;

    var shutdown = std.atomic.Value(bool).init(false);
    var counters: [2]SpreadCounter = @splat(.{});
    var one = spread_opts;
    one.max_connections = 1;

    var full = try Worker.init(testing.allocator, .{ .ctx = @ptrCast(&counters[0]), .dispatchFn = SpreadCounter.dispatch }, one, .{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, &shutdown);
    defer full.deinit();
    const port = boundPort(full.listen_fd);
    var other = try Worker.init(testing.allocator, .{ .ctx = @ptrCast(&counters[1]), .dispatchFn = SpreadCounter.dispatch }, spread_opts, .{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = port } }, &shutdown);
    defer other.deinit();
    var listeners = std.atomic.Value(u32).init(2);
    full.listeners = &listeners;
    other.listeners = &listeners;

    const t_full = try std.Thread.spawn(.{}, Worker.run, .{&full});
    const t_other = try std.Thread.spawn(.{}, Worker.run, .{&other});
    defer {
        shutdown.store(true, .release);
        full.wake();
        other.wake();
        t_full.join();
        t_other.join();
    }

    // The kernel picks a socket per connection; about half go to `full` until
    // it takes one. Every one is served: none is shed.
    var buf: [1024]u8 = undefined;
    var fds: [40]i32 = undefined;
    var opened: usize = 0;
    defer for (fds[0..opened]) |fd| closeFd(fd);
    for (&fds) |*fd| {
        fd.* = try testConnect(port);
        opened += 1;
        try testWrite(fd.*, "GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        try testing.expect(std.mem.indexOf(u8, testRecvResponse(fd.*, &buf), "200") != null);
    }
    try testing.expectEqual(@as(u32, 1), counters[0].n.load(.monotonic));
    try testing.expectEqual(@as(u32, 39), counters[1].n.load(.monotonic));
    try testing.expectEqual(@as(u32, 1), listeners.load(.acquire));

    // Its connection closes: it listens again and takes new ones.
    for (fds[0..opened]) |fd| closeFd(fd);
    opened = 0;
    var waited: usize = 0;
    while (listeners.load(.acquire) != 2 and waited < 200) : (waited += 1) testSleep(5);
    try testing.expectEqual(@as(u32, 2), listeners.load(.acquire));
    for (&fds) |*fd| {
        fd.* = try testConnect(port);
        opened += 1;
        try testWrite(fd.*, "GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        try testing.expect(std.mem.indexOf(u8, testRecvResponse(fd.*, &buf), "200") != null);
        if (counters[0].n.load(.monotonic) == 2) break;
    }
    try testing.expectEqual(@as(u32, 2), counters[0].n.load(.monotonic));
}

test "worker: integration — accept, keep-alive, shutdown" {
    // Skip only on platforms without a reactor backend (Windows, wasm).
    if (!reactor_supported) return error.SkipZigTest;

    const testing = std.testing;

    // Build a minimal dispatcher that serves three routes.
    const Bundle = struct { io: std.Io };

    const DispCtx = struct {
        fn dispatch(ctx: *anyopaque, req: *const request.Request, arena: *std.heap.ArenaAllocator) Response {
            _ = @as(*Bundle, @ptrCast(@alignCast(ctx))).io;
            _ = arena;
            if (std.mem.eql(u8, req.path, "/")) {
                return Response.text("hello");
            } else if (std.mem.startsWith(u8, req.path, "/users/")) {
                return Response.text(req.path["/users/".len..]);
            } else if (std.mem.eql(u8, req.path, "/echo")) {
                return Response.text(req.body);
            }
            return Response.fromStatus(.not_found);
        }
    };

    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    var bundle = Bundle{ .io = threaded.io() };

    const disp = Dispatcher{
        .ctx = @ptrCast(&bundle),
        .dispatchFn = DispCtx.dispatch,
    };

    const opts = WorkerOpts{
        .max_connections = 64,
        .read_buffer_size = 16 * 1024,
        .write_buffer_size = 8 * 1024,
        .keep_alive = true,
        .max_keep_alive_requests = 100,
        .max_body_size = 0,
        .read_timeout_ms = 5000,
        .idle_timeout_ms = 5000,
        .tcp_nodelay = true,
    };

    var shutdown = std.atomic.Value(bool).init(false);
    const listen_addr = net.IpAddress{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };

    var worker = try Worker.init(testing.allocator, disp, opts, listen_addr, &shutdown);
    defer worker.deinit();

    const port = boundPort(worker.listen_fd);

    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});

    testSleep(10);

    const cfd = try testConnect(port);
    defer closeFd(cfd);

    // --- Request 1: GET / ---
    try testWrite(cfd, "GET / HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n");
    var rbuf1: [4096]u8 = undefined;
    const resp1 = testRecvResponse(cfd, &rbuf1);
    try testing.expect(std.mem.indexOf(u8, resp1, "200") != null);
    try testing.expect(std.mem.indexOf(u8, resp1, "hello") != null);

    // --- Request 2: keep-alive ---
    try testWrite(cfd, "GET / HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n");
    var rbuf2: [4096]u8 = undefined;
    const resp2 = testRecvResponse(cfd, &rbuf2);
    try testing.expect(std.mem.indexOf(u8, resp2, "200") != null);
    try testing.expect(std.mem.indexOf(u8, resp2, "hello") != null);

    shutdown.store(true, .release);
    worker.wake();
    thread.join();
}

test "worker: idle connection closed after read timeout (no bytes sent)" {
    if (!reactor_supported) return error.SkipZigTest;

    const testing = std.testing;

    const Bundle = struct { io: std.Io };
    const DispCtx = struct {
        fn dispatch(ctx: *anyopaque, req: *const request.Request, arena: *std.heap.ArenaAllocator) Response {
            _ = @as(*Bundle, @ptrCast(@alignCast(ctx))).io;
            _ = req;
            _ = arena;
            return Response.text("ok");
        }
    };

    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    var bundle = Bundle{ .io = threaded.io() };

    const disp = Dispatcher{
        .ctx = @ptrCast(&bundle),
        .dispatchFn = DispCtx.dispatch,
    };

    const opts = WorkerOpts{
        .max_connections = 64,
        .read_buffer_size = 4 * 1024,
        .write_buffer_size = 4 * 1024,
        .keep_alive = false,
        .max_keep_alive_requests = 1,
        .max_body_size = 0,
        .read_timeout_ms = 200,
        .idle_timeout_ms = 200,
        .tcp_nodelay = true,
    };

    var shutdown = std.atomic.Value(bool).init(false);
    const listen_addr = net.IpAddress{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };

    var worker = try Worker.init(testing.allocator, disp, opts, listen_addr, &shutdown);
    defer worker.deinit();

    const port = boundPort(worker.listen_fd);
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});

    testSleep(10);

    // Connect a client but send ZERO bytes.
    const cfd = try testConnect(port);
    defer closeFd(cfd);

    // Wait up to 1 s for the worker to time-out and close the idle connection.
    var got_eof = false;
    var drain_buf: [4096]u8 = undefined;
    var attempts: usize = 0;
    while (attempts < 20) : (attempts += 1) {
        testSleep(50);
        const n = testReadNonblock(cfd, &drain_buf);
        if (n == 0 or n == -2) { // EOF or RST
            got_eof = true;
            break;
        }
        // n > 0: drained some bytes (likely 408 response); keep polling.
        // n == -1: EAGAIN, nothing yet.
    }

    try testing.expect(got_eof);

    // Verify the slot was freed by doing a real request on a second connection.
    const cfd2 = try testConnect(port);
    defer closeFd(cfd2);

    try testWrite(cfd2, "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    var rbuf: [2048]u8 = undefined;
    var total: usize = 0;
    var attempts2: usize = 0;
    while (total < rbuf.len and attempts2 < 40) : (attempts2 += 1) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(linux.read(@intCast(cfd2), rbuf[total..].ptr, rbuf.len - total))
        else
            std.c.read(cfd2, rbuf[total..].ptr, rbuf.len - total);
        if (n <= 0) break;
        total += @intCast(n);
        if (std.mem.indexOf(u8, rbuf[0..total], "\r\n\r\n") != null) break;
    }
    try testing.expect(std.mem.indexOf(u8, rbuf[0..total], "200") != null);

    shutdown.store(true, .release);
    worker.wake();
    thread.join();
}

test "worker: write-stall deadline — server reaps a peer that stops reading" {
    // TCP_WINDOW_CLAMP is Linux-specific; skip on macOS/BSD.
    if (builtin.os.tag != .linux) return error.SkipZigTest;

    const testing = std.testing;

    // Response body must exceed sndbuf_override + client rcvbuf to force EAGAIN.
    const BODY_SIZE: usize = 3 * 1024;

    const Bundle = struct { io: std.Io };
    const DispCtx = struct {
        fn dispatch(ctx: *anyopaque, req: *const request.Request, arena: *std.heap.ArenaAllocator) Response {
            _ = @as(*Bundle, @ptrCast(@alignCast(ctx))).io;
            _ = req;
            _ = arena;
            var body_buf: [BODY_SIZE]u8 = undefined;
            @memset(&body_buf, 'X');
            return Response.text(&body_buf);
        }
    };

    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    var bundle = Bundle{ .io = threaded.io() };

    const disp = Dispatcher{
        .ctx = @ptrCast(&bundle),
        .dispatchFn = DispCtx.dispatch,
    };

    const opts = WorkerOpts{
        .max_connections = 64,
        .read_buffer_size = 16 * 1024,
        .write_buffer_size = 4 * 1024,
        .keep_alive = false,
        .max_keep_alive_requests = 1,
        .max_body_size = 0,
        .read_timeout_ms = 300,
        .idle_timeout_ms = 5000,
        .tcp_nodelay = true,
        .sndbuf_override = 2048,
    };

    var shutdown = std.atomic.Value(bool).init(false);
    const listen_addr = net.IpAddress{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };

    var worker = try Worker.init(testing.allocator, disp, opts, listen_addr, &shutdown);
    defer worker.deinit();

    const port = boundPort(worker.listen_fd);
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});

    testSleep(10);

    // Create client socket with a very small receive buffer.
    const cfd_rc = linux.socket(std.posix.AF.INET, std.posix.SOCK.STREAM | std.posix.SOCK.CLOEXEC, 0);
    try testing.expectEqual(linux.E.SUCCESS, linux.errno(cfd_rc));
    const cfd: i32 = @intCast(cfd_rc);
    defer closeFd(cfd);

    const rcvbuf: c_int = 128;
    _ = linux.setsockopt(@intCast(cfd), std.posix.SOL.SOCKET, std.posix.SO.RCVBUF, @ptrCast(&rcvbuf), @sizeOf(c_int));
    const TCP_WINDOW_CLAMP: u32 = 10;
    const wclamp: c_int = 1;
    _ = linux.setsockopt(@intCast(cfd), std.posix.IPPROTO.TCP, TCP_WINDOW_CLAMP, @ptrCast(&wclamp), @sizeOf(c_int));

    var sa_in = std.posix.sockaddr.in{
        .family = std.posix.AF.INET,
        .port = std.mem.nativeToBig(u16, port),
        .addr = std.mem.nativeToBig(u32, 0x7F000001),
        .zero = @splat(0),
    };
    const connect_rc = linux.connect(@intCast(cfd), @ptrCast(&sa_in), @sizeOf(std.posix.sockaddr.in));
    try testing.expectEqual(linux.E.SUCCESS, linux.errno(connect_rc));

    try testWrite(cfd, "GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");

    // Do NOT read — let the server's send fill the tiny receive window.
    testSetNonblock(cfd);

    var drain_buf: [4096]u8 = undefined;
    var got_close = false;
    var attempts: usize = 0;
    while (attempts < 30) : (attempts += 1) {
        testSleep(50);
        var inner: usize = 0;
        while (inner < 256) : (inner += 1) {
            const n = testReadNonblock(cfd, &drain_buf);
            if (n == 0 or n == -2) {
                got_close = true;
                break;
            }
            if (n == -1) break;
        }
        if (got_close) break;
    }

    try testing.expect(got_close);

    shutdown.store(true, .release);
    worker.wake();
    thread.join();
}

test "worker: stream_repoll_ms propagates from WorkerOpts to conn (default=5, custom=99)" {
    // Drives applyConnConfig — the same helper acceptLoop uses — so a regression
    // (dropped assignment inside applyConnConfig) will fail this test, not just
    // the inline acceptLoop logic.
    const testing = std.testing;
    var rbuf: [4096]u8 = undefined;
    var wbuf: [4096]u8 = undefined;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    // Default path: WorkerOpts.stream_repoll_ms == 5 → conn gets 5.
    {
        var c = conn_mod.Conn.init(&rbuf, &wbuf, &arena);
        const opts = WorkerOpts{
            .read_buffer_size = 4096,
            .write_buffer_size = 4096,
            .keep_alive = false,
            .max_keep_alive_requests = 1,
            .max_body_size = 0,
            .read_timeout_ms = 5000,
            .idle_timeout_ms = 5000,
            .tcp_nodelay = false,
            // stream_repoll_ms left as default (5)
        };
        applyConnConfig(&c, opts);
        try testing.expectEqual(@as(u32, 5), c.stream_repoll_ms);
    }

    // Custom path: WorkerOpts{ .stream_repoll_ms = 99 } → conn gets 99.
    {
        _ = arena.reset(.retain_capacity);
        var c = conn_mod.Conn.init(&rbuf, &wbuf, &arena);
        const opts = WorkerOpts{
            .read_buffer_size = 4096,
            .write_buffer_size = 4096,
            .keep_alive = false,
            .max_keep_alive_requests = 1,
            .max_body_size = 0,
            .read_timeout_ms = 5000,
            .idle_timeout_ms = 5000,
            .stream_repoll_ms = 99,
            .tcp_nodelay = false,
        };
        applyConnConfig(&c, opts);
        try testing.expectEqual(@as(u32, 99), c.stream_repoll_ms);
    }
}

test "worker: stream_idle_timeout_ms propagates from WorkerOpts to conn" {
    // Drives applyConnConfig — ensures the new stream_idle_timeout_ms field
    // lands on Conn so a dropped assignment is caught before any behavior lands.
    const testing = std.testing;
    var rbuf: [4096]u8 = undefined;
    var wbuf: [4096]u8 = undefined;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    var c = conn_mod.Conn.init(&rbuf, &wbuf, &arena);
    const opts = WorkerOpts{
        .read_buffer_size = 4096,
        .write_buffer_size = 4096,
        .keep_alive = false,
        .max_keep_alive_requests = 1,
        .max_body_size = 0,
        .read_timeout_ms = 5000,
        .idle_timeout_ms = 5000,
        .tcp_nodelay = false,
        .stream_idle_timeout_ms = 1234,
    };
    applyConnConfig(&c, opts);
    try testing.expectEqual(@as(u32, 1234), c.stream_idle_timeout_ms);
}

test "evented slot buffers are lazy: none allocated at Worker.init" {
    if (!reactor_supported) return error.SkipZigTest;

    const testing = std.testing;

    const Bundle = struct { io: std.Io };
    const DispCtx = struct {
        fn dispatch(ctx: *anyopaque, req: *const request.Request, arena: *std.heap.ArenaAllocator) Response {
            _ = @as(*Bundle, @ptrCast(@alignCast(ctx))).io;
            _ = req;
            _ = arena;
            return Response.text("ok");
        }
    };

    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    var bundle = Bundle{ .io = threaded.io() };

    const disp = Dispatcher{
        .ctx = @ptrCast(&bundle),
        .dispatchFn = DispCtx.dispatch,
    };

    const opts = WorkerOpts{
        .max_connections = 4,
        .read_buffer_size = 16 * 1024,
        .write_buffer_size = 8 * 1024,
        .keep_alive = false,
        .max_keep_alive_requests = 1,
        .max_body_size = 0,
        .read_timeout_ms = 5000,
        .idle_timeout_ms = 5000,
        .tcp_nodelay = false,
    };

    var shutdown = std.atomic.Value(bool).init(false);
    const listen_addr = net.IpAddress{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };

    var w = try Worker.init(testing.allocator, disp, opts, listen_addr, &shutdown);
    defer w.deinit();

    for (w.slots) |s| {
        try testing.expectEqual(@as(usize, 0), s.read_buf.len);
        try testing.expectEqual(@as(usize, 0), s.write_buf.len);
    }
}

test "evented slot ensureBuffers allocates once and is idempotent" {
    var slot = Slot.init(std.testing.allocator, 16 * 1024, 8 * 1024);
    defer slot.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), slot.read_buf.len);
    try slot.ensureBuffers(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 16 * 1024), slot.read_buf.len);
    try std.testing.expectEqual(@as(usize, 8 * 1024), slot.write_buf.len);
    const rptr = slot.read_buf.ptr;
    const wptr = slot.write_buf.ptr;
    try slot.ensureBuffers(std.testing.allocator); // idempotent — no realloc
    try std.testing.expectEqual(rptr, slot.read_buf.ptr);
    try std.testing.expectEqual(wptr, slot.write_buf.ptr);
}

/// Run a one-off worker against a client that has already queued `raw` and
/// its FIN, so the worker's first readable event for the slot carries the hup.
/// Reads the reply into `buf`; `eof` is false if the server had not closed the
/// connection after 5 s.
fn testRequestThenFin(disp: Dispatcher, raw: []const u8, buf: []u8) !struct { got: []const u8, eof: bool } {
    const testing = std.testing;
    const opts = WorkerOpts{
        .max_connections = 8,
        .read_buffer_size = 4 * 1024,
        .write_buffer_size = 4 * 1024,
        .keep_alive = true,
        .max_keep_alive_requests = 100,
        .max_body_size = 0,
        .read_timeout_ms = 5000,
        .idle_timeout_ms = 5000,
        .tcp_nodelay = true,
    };
    var shutdown = std.atomic.Value(bool).init(false);
    const listen_addr = net.IpAddress{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var worker = try Worker.init(testing.allocator, disp, opts, listen_addr, &shutdown);
    defer worker.deinit();
    const port = boundPort(worker.listen_fd);

    const cfd = try testConnect(port);
    defer closeFd(cfd);
    try testWrite(cfd, raw);
    if (builtin.os.tag == .linux) {
        _ = linux.shutdown(@intCast(cfd), linux.SHUT.WR);
    } else {
        _ = std.c.shutdown(cfd, std.c.SHUT.WR);
    }
    @import("../sock_writer.zig").setTimeout(cfd, .receive, 5_000);

    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});

    var total: usize = 0;
    var eof = false;
    while (total < buf.len) {
        const n: isize = if (builtin.os.tag == .linux)
            @bitCast(linux.read(@intCast(cfd), buf[total..].ptr, buf.len - total))
        else
            std.c.read(cfd, buf[total..].ptr, buf.len - total);
        if (n == 0) eof = true;
        if (n <= 0) break;
        total += @intCast(n);
    }

    shutdown.store(true, .release);
    worker.wake();
    thread.join();
    return .{ .got = buf[0..total], .eof = eof };
}

test "worker: R7 a hup on a reading slot still produces the response" {
    if (!reactor_supported) return error.SkipZigTest;
    const testing = std.testing;

    const DispCtx = struct {
        fn dispatch(_: *anyopaque, _: *const request.Request, _: *std.heap.ArenaAllocator) Response {
            return Response.text("ok");
        }
    };
    var dummy: u8 = 0;
    var buf: [2048]u8 = undefined;
    const r = try testRequestThenFin(.{ .ctx = @ptrCast(&dummy), .dispatchFn = DispCtx.dispatch }, "GET / HTTP/1.1\r\nHost: x\r\n\r\n", &buf);
    try testing.expect(std.mem.startsWith(u8, r.got, "HTTP/1.1 200 "));
    try testing.expect(std.mem.indexOf(u8, r.got, "connection: close\r\n") != null);
    try testing.expect(std.mem.endsWith(u8, r.got, "ok"));
    try testing.expect(r.eof);
}

test "worker: R7 a stream that parks after the hup is closed" {
    if (!reactor_supported) return error.SkipZigTest;
    const testing = std.testing;

    const DispCtx = struct {
        fn neverReady(_: *anyopaque, _: []u8) @import("../http/response.zig").PullResult {
            return .{ .chunk = 0 };
        }
        fn dispatch(ctx: *anyopaque, _: *const request.Request, _: *std.heap.ArenaAllocator) Response {
            return .{ .pull_streamer = .{ .context = ctx, .nextFn = neverReady } };
        }
    };
    var dummy: u8 = 0;
    var buf: [2048]u8 = undefined;
    const r = try testRequestThenFin(.{ .ctx = @ptrCast(&dummy), .dispatchFn = DispCtx.dispatch }, "GET / HTTP/1.1\r\nHost: x\r\n\r\n", &buf);
    try testing.expect(std.mem.startsWith(u8, r.got, "HTTP/1.1 200 "));
    try testing.expect(r.eof);
}

test "worker: WebSocket frames that arrive with the handshake and a hup are answered, then the slot closes" {
    if (!reactor_supported) return error.SkipZigTest;
    const testing = std.testing;
    const ws = @import("../ws.zig");

    const DispCtx = struct {
        closed: usize = 0,
        fn onMessage(conn: *ws.WsConn, frame: ws.Frame) void {
            conn.send(frame.opcode, frame.payload) catch {};
        }
        fn onClose(conn: *ws.WsConn) void {
            const self: *@This() = @ptrCast(@alignCast(conn.state_ptr));
            self.closed += 1;
        }
        fn dispatch(ctx: *anyopaque, _: *const request.Request, _: *std.heap.ArenaAllocator) Response {
            var r = Response.fromStatus(.switching_protocols);
            r.upgrade = .{ .accept = @splat('a'), .handler = .{ .on_message = onMessage, .on_close = onClose }, .state_ptr = ctx };
            return r;
        }
    };
    var disp = DispCtx{};
    var buf: [2048]u8 = undefined;
    const r = try testRequestThenFin(
        .{ .ctx = @ptrCast(&disp), .dispatchFn = DispCtx.dispatch },
        "GET / HTTP/1.1\r\nHost: x\r\n\r\n" ++ "\x81\x82\x00\x00\x00\x00hi" ++ "\x81\x83\x00\x00\x00\x00you",
        &buf,
    );
    try testing.expect(std.mem.startsWith(u8, r.got, "HTTP/1.1 101 "));
    try testing.expect(std.mem.endsWith(u8, r.got, "\r\n\r\n" ++ "\x81\x02hi" ++ "\x81\x03you"));
    try testing.expect(r.eof);
    try testing.expectEqual(@as(usize, 1), disp.closed);
}

// A worker whose listen fd is out of the poller, as after an accept that
// failed for lack of fds, with no connection whose close could bring it back.
test "worker: a paused worker without connections accepts again" {
    if (!reactor_supported) return error.SkipZigTest;
    const testing = std.testing;

    const DispCtx = struct {
        fn dispatch(_: *anyopaque, _: *const request.Request, _: *std.heap.ArenaAllocator) Response {
            return Response.text("ok");
        }
    };
    var dummy: u8 = 0;
    var shutdown = std.atomic.Value(bool).init(false);
    var worker = try Worker.init(testing.allocator, .{ .ctx = @ptrCast(&dummy), .dispatchFn = DispCtx.dispatch }, .{
        .max_connections = 4,
        .read_buffer_size = 4096,
        .write_buffer_size = 4096,
        .keep_alive = true,
        .max_keep_alive_requests = 100,
        .max_body_size = 0,
        .read_timeout_ms = 5000,
        .idle_timeout_ms = 5000,
        .tcp_nodelay = true,
    }, .{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } }, &shutdown);
    defer worker.deinit();
    worker.pauseAccept(.MFILE);
    const t0 = monotonicNow();

    const cfd = try testConnect(boundPort(worker.listen_fd));
    defer closeFd(cfd);
    try testWrite(cfd, "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});

    testSetNonblock(cfd);
    var buf: [1024]u8 = undefined;
    var n: isize = -1;
    for (0..300) |_| {
        n = testReadNonblock(cfd, &buf);
        if (n != -1) break;
        testSleep(10);
    }
    const ms = @divTrunc(monotonicNow() - t0, std.time.ns_per_ms);
    shutdown.store(true, .release);
    worker.wake();
    thread.join();
    try testing.expect(n > 0);
    // An idle worker polls for 1000 ms at a time unless the retry shortens it.
    try testing.expect(ms < 900);
    // The answer shows that it accepted again (the shutdown has closed the socket since).
    try testing.expect(std.mem.startsWith(u8, buf[0..@intCast(n)], "HTTP/1.1 200 "));
}

test "worker: acceptFailure" {
    const expectEqual = std.testing.expectEqual;
    for ([_]std.posix.E{ .INTR, .CONNABORTED, .PROTO }) |e| try expectEqual(AcceptFailure.skip, acceptFailure(e));
    try expectEqual(AcceptFailure.drained, acceptFailure(.AGAIN));
    for ([_]std.posix.E{ .MFILE, .NFILE, .NOBUFS, .NOMEM, .PERM, .NETDOWN, .BADF }) |e| try expectEqual(AcceptFailure.pause, acceptFailure(e));
}
