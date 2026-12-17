//! Native TLS 1.3 for the threaded backend (`App.serveTls`), built on the pinned
//! pure-Zig ianic/tls.zig package (imported as "tls").
//!
//! This file knows nothing about HTTP. It provides:
//!   * `Tls`/`TlsSource` — the public certificate/key configuration;
//!   * `loadCertKeyPair` — PEM loading plus a startup check that the private
//!     key belongs to the leaf certificate (tls.zig does not check this);
//!   * `SocketReader` — an `Io.Reader` over a socket whose receives honor a
//!     caller-set timeout/deadline and record *why* a read failed;
//!   * `TlsConn` — one server-side TLS connection (handshake, recv, writer,
//!     close_notify). It must not be moved after `handshake`.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const net = std.Io.net;
const tls = @import("tls");
const SockWriter = @import("sock_writer.zig").SockWriter;
const Certificate = std.crypto.Certificate;
const EcdsaP256Sha256 = std.crypto.sign.ecdsa.EcdsaP256Sha256;
const EcdsaP384Sha384 = std.crypto.sign.ecdsa.EcdsaP384Sha384;

/// Where a PEM certificate chain or private key comes from. A `.path` is
/// resolved against the process cwd (`std.Io.Dir.cwd()`); `.pem` is the PEM text
/// itself (e.g. from `@embedFile` or a secret store).
pub const TlsSource = union(enum) { path: []const u8, pem: []const u8 };

/// Certificate (chain, leaf first) and its private key for `App.serveTls`.
pub const Tls = struct { cert: TlsSource, key: TlsSource };

pub const CertKeyPair = tls.config.CertKeyPair;
const PrivateKey = tls.config.PrivateKey;
const EcdsaKeyPair = @typeInfo(@FieldType(CertKeyPair, "ecdsa_key_pair")).optional.child;

/// Per-connection TLS buffer sizes (only TLS connections allocate these).
pub const input_buffer_len = tls.input_buffer_len;
pub const output_buffer_len = tls.output_buffer_len;

/// What the server offers, in its order of preference.
const alpn_protocols = [_][]const u8{ "h2", "http/1.1" };

/// Upper bound on a PEM file read from disk.
const max_pem_file_size = 1 << 20;

/// Load and validate the certificate/key pair. Errors (all before any socket
/// work): file/parse errors from the sources; `error.NoCertificate` when the cert
/// PEM yields no usable certificate (no `BEGIN CERTIFICATE`, or every certificate
/// expired: std's bundle silently drops expired certs); `error.KeyCertMismatch`
/// when the key's public key is not the leaf's; `error.UnsupportedKey` for key
/// types tls.zig cannot sign with (e.g. P-521). Nothing leaks on any error path.
pub fn loadCertKeyPair(gpa: std.mem.Allocator, io: Io, cfg: Tls) !CertKeyPair {
    const cert_pem = try readSource(gpa, io, cfg.cert);
    defer if (cfg.cert == .path) gpa.free(cert_pem);
    const key_pem = try readSource(gpa, io, cfg.key);
    defer if (cfg.key == .path) gpa.free(key_pem);

    // Key first (no allocation), then the derived ECDSA key pair, then the
    // bundle. This is CertKeyPair.fromSlice's construction, reordered so every
    // fallible step that does not allocate runs before the bundle exists:
    // fromSlice itself leaks the bundle if base64/DER parsing or the ECDSA
    // derivation fails after the bundle was allocated.
    try checkKeyPem(key_pem);
    const key = try PrivateKey.parsePem(key_pem);
    const ecdsa_key_pair = try deriveEcdsaKeyPair(key);
    var bundle = try bundleFromPem(gpa, io, cert_pem);
    errdefer bundle.deinit(gpa);
    if (bundle.map.count() == 0) return error.NoCertificate;

    const pair: CertKeyPair = .{ .bundle = bundle, .key = key, .ecdsa_key_pair = ecdsa_key_pair };
    try checkKeyMatchesCert(&pair);
    return pair;
}

fn readSource(gpa: std.mem.Allocator, io: Io, src: TlsSource) ![]const u8 {
    return switch (src) {
        .pem => |p| p,
        .path => |p| try Io.Dir.cwd().readFileAlloc(io, p, gpa, .limited(max_pem_file_size)),
    };
}

/// The ECDSA key pair tls.zig caches on CertKeyPair (same derivation as its
/// private `EcdsaKeyPair.init`); null for RSA/Ed25519.
fn deriveEcdsaKeyPair(key: PrivateKey) !?EcdsaKeyPair {
    return switch (key.signature_scheme) {
        .ecdsa_secp256r1_sha256 => .{ .ecdsa_secp256r1_sha256 = try ecdsaFromKey(EcdsaP256Sha256, key) },
        .ecdsa_secp384r1_sha384 => .{ .ecdsa_secp384r1_sha384 = try ecdsaFromKey(EcdsaP384Sha384, key) },
        .rsa_pss_rsae_sha256, .rsa_pss_rsae_sha384, .rsa_pss_rsae_sha512, .ed25519 => null,
        else => error.UnsupportedKey,
    };
}

fn ecdsaFromKey(comptime Ecdsa: type, key: PrivateKey) !Ecdsa.KeyPair {
    const len = Ecdsa.SecretKey.encoded_length;
    const sk = try Ecdsa.SecretKey.fromBytes(key.key.ecdsa[0..len].*);
    return Ecdsa.KeyPair.fromSecretKey(sk);
}

/// tls.zig's `cert.fromSlice` with an errdefer: every PEM certificate block is
/// base64-decoded and parsed into the bundle (expired ones are dropped by std).
fn bundleFromPem(gpa: std.mem.Allocator, io: Io, pem: []const u8) !Certificate.Bundle {
    const base64 = std.base64.standard.decoderWithIgnore(" \t\r\n");
    const begin_marker = "-----BEGIN CERTIFICATE-----";
    const end_marker = "-----END CERTIFICATE-----";
    const now_sec = Io.Clock.real.now(io).toSeconds();

    var bundle: Certificate.Bundle = .empty;
    errdefer bundle.deinit(gpa);
    var i: usize = 0;
    while (std.mem.indexOfPos(u8, pem, i, begin_marker)) |begin| {
        const start = begin + begin_marker.len;
        const end = std.mem.indexOfPos(u8, pem, start, end_marker) orelse return error.MissingEndCertificateMarker;
        i = end + end_marker.len;
        const encoded = std.mem.trim(u8, pem[start..end], " \t\r\n");
        const decoded_start: u32 = @intCast(bundle.bytes.items.len);
        try bundle.bytes.ensureUnusedCapacity(gpa, encoded.len / 4 * 3 + 3);
        const dest = bundle.bytes.allocatedSlice()[decoded_start..];
        const n = try base64.decode(dest, encoded);
        if (!certDerOk(dest[0..n])) return error.InvalidCertificate;
        bundle.bytes.items.len += n;
        try bundle.parseCert(gpa, decoded_start, now_sec);
    }
    return bundle;
}

/// Fail with `error.KeyCertMismatch` unless the pair's private key is the one
/// whose public key is in the leaf (first) certificate of the bundle.
fn checkKeyMatchesCert(pair: *const CertKeyPair) !void {
    const leaf: Certificate = .{ .buffer = pair.bundle.bytes.items, .index = 0 };
    const parsed = leaf.parse() catch return error.KeyCertMismatch;
    const cert_pub = parsed.pubKey();
    switch (pair.key.signature_scheme) {
        .ecdsa_secp256r1_sha256 => {
            if (parsed.pub_key_algo != .X9_62_id_ecPublicKey or
                parsed.pub_key_algo.X9_62_id_ecPublicKey != .X9_62_prime256v1) return error.KeyCertMismatch;
            const pub_key = pair.ecdsa_key_pair.?.ecdsa_secp256r1_sha256.public_key.toUncompressedSec1();
            if (!std.mem.eql(u8, cert_pub, &pub_key)) return error.KeyCertMismatch;
        },
        .ecdsa_secp384r1_sha384 => {
            if (parsed.pub_key_algo != .X9_62_id_ecPublicKey or
                parsed.pub_key_algo.X9_62_id_ecPublicKey != .secp384r1) return error.KeyCertMismatch;
            const pub_key = pair.ecdsa_key_pair.?.ecdsa_secp384r1_sha384.public_key.toUncompressedSec1();
            if (!std.mem.eql(u8, cert_pub, &pub_key)) return error.KeyCertMismatch;
        },
        .rsa_pss_rsae_sha256, .rsa_pss_rsae_sha384, .rsa_pss_rsae_sha512 => {
            if (parsed.pub_key_algo != .rsaEncryption) return error.KeyCertMismatch;
            // The BIT STRING holds DER that std parses without bounds checks.
            const root = derRoot(cert_pub) orelse return error.KeyCertMismatch;
            var ints: [2]DerNode = undefined;
            if ((derChildren(cert_pub, root, &ints) orelse return error.KeyCertMismatch) != 2) return error.KeyCertMismatch;
            const c = Certificate.rsa.PublicKey.parseDer(cert_pub) catch return error.KeyCertMismatch;
            const kp = pair.key.key.rsa.public;
            // Serialize the key's n and e at the cert modulus width; an
            // Overflow means the key's value is wider than the cert's.
            var buf: [512]u8 = undefined;
            const n = c.modulus.len;
            if (n == 0 or n > buf.len) return error.KeyCertMismatch;
            kp.modulus.toBytes(buf[0..n], .big) catch return error.KeyCertMismatch;
            if (!std.mem.eql(u8, buf[0..n], c.modulus)) return error.KeyCertMismatch;
            kp.public_exponent.toBytes(buf[0..n], .big) catch return error.KeyCertMismatch;
            if (!std.mem.eql(u8, trimLeadingZeros(buf[0..n]), trimLeadingZeros(c.exponent))) return error.KeyCertMismatch;
        },
        .ed25519 => {
            if (parsed.pub_key_algo != .curveEd25519) return error.KeyCertMismatch;
            const pub_key = pair.key.key.ed25519.public_key.toBytes();
            if (!std.mem.eql(u8, cert_pub, &pub_key)) return error.KeyCertMismatch;
        },
        else => return error.UnsupportedKey,
    }
}

fn trimLeadingZeros(b: []const u8) []const u8 {
    var i: usize = 0;
    while (i < b.len and b[i] == 0) i += 1;
    return b[i..];
}

// --- Bounds-checked DER pre-validation --------------------------------------
// std's `der.Element.parse` (used by `Certificate.parse` and tls.zig's
// `PrivateKey.parseDer`/`parseEcDer`) does no bounds checking, and those
// parsers descend into whatever bytes sit where they expect a container, read
// "the next element" past a container's last child, and read the first byte of
// a BIT STRING without checking it exists. Base64-valid but malformed DER inside
// a PEM block would index out of bounds (a panic in safe builds, UB in
// ReleaseFast). These checks run first, so such input is a startup error. They
// mirror every descent std/tls.zig make: each element they parse is a validated
// node, each element they look inside is constructed (so its children were
// validated), and each "next" element they read exists.

const DerNode = struct { tag: u8, start: usize, end: usize };

fn derNode(b: []const u8, i: usize, limit: usize) ?DerNode {
    if (limit > b.len or i >= limit or limit - i < 2) return null;
    const tag = b[i];
    if (tag & 0x1f == 0x1f) return null; // high-tag-number form: unsupported
    const size_byte = b[i + 1];
    var p = i + 2;
    var len: usize = size_byte;
    if (size_byte >= 0x80) {
        const n: usize = size_byte & 0x7f;
        if (n == 0 or n > 4 or n > limit - p) return null;
        len = 0;
        for (b[p .. p + n]) |x| len = (len << 8) | x;
        p += n;
    }
    if (len > limit - p) return null;
    return .{ .tag = tag, .start = p, .end = p + len };
}

fn isConstructed(n: DerNode) bool {
    return n.tag & 0x20 != 0;
}

fn tagNumber(n: DerNode) u8 {
    return n.tag & 0x1f;
}

/// Every element in [start, end) is in bounds and exactly tiles its parent;
/// constructed elements recurse; no empty BIT STRING (std reads its first byte).
fn derTreeOk(b: []const u8, start: usize, end: usize, depth: u8) bool {
    if (depth > 24) return false;
    var i = start;
    while (i < end) {
        const n = derNode(b, i, end) orelse return false;
        if (isConstructed(n) and !derTreeOk(b, n.start, n.end, depth + 1)) return false;
        if (n.tag == 0x03 and n.start == n.end) return false;
        i = n.end;
    }
    return true;
}

/// The direct children of `parent` (up to `out.len` stored); returns the total
/// count, or null when `parent` is primitive (its contents are not elements we
/// validated) or a child is malformed. Never asserts.
fn derChildren(b: []const u8, parent: DerNode, out: []DerNode) ?usize {
    if (!isConstructed(parent)) return null;
    var i = parent.start;
    var k: usize = 0;
    while (i < parent.end) : (k += 1) {
        const n = derNode(b, i, parent.end) orelse return null;
        if (k < out.len) out[k] = n;
        i = n.end;
    }
    return k;
}

/// `parent` is constructed with at least `min` children (the first stored in `out`).
fn derAtLeast(b: []const u8, parent: DerNode, out: []DerNode, min: usize) bool {
    const k = derChildren(b, parent, out) orelse return false;
    return k >= min;
}

fn derRoot(b: []const u8) ?DerNode {
    const top = derNode(b, 0, b.len) orelse return null;
    if (top.tag != 0x30 or top.end != b.len or !derTreeOk(b, top.start, top.end, 0)) return null;
    return top;
}

fn contentsOf(b: []const u8, n: DerNode) []const u8 {
    return b[n.start..n.end];
}

/// An OID std's `parseEnum` would accept the tag of (tag number 6), looked up in `E.map`.
fn oidLookup(comptime E: type, b: []const u8, n: DerNode) ?E {
    if (tagNumber(n) != 6) return null;
    return E.map.get(contentsOf(b, n));
}

/// A BIT STRING as `parseBitString` reads it: tag number 3 and at least the
/// unused-bits byte (we also require the universal primitive tag 0x03).
fn bitStringOk(n: DerNode) bool {
    return n.tag == 0x03 and n.end > n.start;
}

/// Name = SEQUENCE OF RDN; RDN = SET OF ATAV; ATAV = SEQUENCE { type, value }.
/// `Certificate.parse` walks all three levels of the subject and reads
/// type/value pairs inside each ATAV.
fn nameOk(b: []const u8, name: DerNode) bool {
    if (!isConstructed(name)) return false;
    var i = name.start;
    while (i < name.end) {
        const rdn = derNode(b, i, name.end) orelse return false;
        if (!isConstructed(rdn)) return false;
        var j = rdn.start;
        while (j < rdn.end) {
            const atav = derNode(b, j, rdn.end) orelse return false;
            var tv: [2]DerNode = undefined;
            if ((derChildren(b, atav, &tv) orelse return false) != 2) return false;
            j = atav.end;
        }
        i = rdn.end;
    }
    return true;
}

/// The shape `Certificate.parse` walks (std 0.17.1), descent by descent:
///   Certificate = SEQ{tbs, sigAlg, sig}: tbs and sigAlg are entered, sig is
///     a BIT STRING whose first byte is read;
///   tbs = SEQ{[0]version?, serial, sigAlg, issuer, validity, subject, spki, ext?}:
///     [0] contents compared as 3 bytes; validity entered, 2 times read;
///     subject walked to type/value pairs; spki entered (alg, key BIT STRING),
///     alg entered (OID; for id-ecPublicKey the next element is the curve OID);
///   ext (v2/v3, the element after spki when its tag number is 3): entered,
///     its first child entered and walked; each Extension entered (OID), and
///     for a known OID the next element (critical BOOLEAN?) and the one after.
fn certDerOk(d: []const u8) bool {
    const top = derRoot(d) orelse return false;
    var c: [3]DerNode = undefined;
    if ((derChildren(d, top, &c) orelse return false) != 3) return false;
    if (c[0].tag != 0x30 or !bitStringOk(c[2])) return false;
    var sig_alg: [1]DerNode = undefined;
    if (!derAtLeast(d, c[1], &sig_alg, 1)) return false;

    var t: [8]DerNode = undefined;
    const tn = derChildren(d, c[0], &t) orelse return false;
    const has_version = tn > 0 and t[0].tag == 0xa0;
    const off: usize = @intFromBool(has_version);
    if (tn < off + 6) return false;
    var v1 = true;
    if (has_version) {
        const ver = contentsOf(d, t[0]);
        if (std.mem.eql(u8, ver, "\x02\x01\x02") or std.mem.eql(u8, ver, "\x02\x01\x01")) {
            v1 = false;
        } else if (!std.mem.eql(u8, ver, "\x02\x01\x00")) return false;
    }
    const issuer = t[off + 2];
    const validity = t[off + 3];
    const subject = t[off + 4];
    const spki = t[off + 5];

    var times: [2]DerNode = undefined;
    if ((derChildren(d, validity, &times) orelse return false) != 2) return false;
    if (!nameOk(d, subject) or !nameOk(d, issuer)) return false;

    var s: [2]DerNode = undefined;
    if (spki.tag != 0x30 or (derChildren(d, spki, &s) orelse return false) != 2) return false;
    if (!bitStringOk(s[1])) return false;
    var alg: [2]DerNode = undefined;
    const an = derChildren(d, s[0], &alg) orelse return false;
    if (an < 1) return false;
    if (oidLookup(Certificate.AlgorithmCategory, d, alg[0])) |cat| {
        if (cat == .X9_62_id_ecPublicKey and an < 2) return false;
    }

    if (v1 or tn < off + 7) return true;
    const outer = t[off + 6];
    if (tagNumber(outer) != 3) return true; // std stops looking here
    var exts: [1]DerNode = undefined;
    if (!derAtLeast(d, outer, &exts, 1) or !isConstructed(exts[0])) return false;
    var i = exts[0].start;
    while (i < exts[0].end) {
        const ext = derNode(d, i, exts[0].end) orelse return false;
        var e: [2]DerNode = undefined;
        const en = derChildren(d, ext, &e) orelse return false;
        if (en < 1) return false;
        if (oidLookup(Certificate.ExtensionId, d, e[0]) != null) {
            if (en < 2) return false;
            if (tagNumber(e[1]) == 1 and en < 3) return false; // critical BOOLEAN, then the value
        }
        i = ext.end;
    }
    return true;
}

/// Locate the key PEM block the way tls.zig's `PrivateKey.parsePem` does and check
/// the DER shape its parser walks (PKCS#8, or SEC1 "EC PRIVATE KEY").
fn checkKeyPem(pem: []const u8) !void {
    const markers = [_][2][]const u8{
        .{ "-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----" },
        .{ "-----BEGIN EC PRIVATE KEY-----", "-----END EC PRIVATE KEY-----" },
    };
    for (markers, 0..) |m, idx| {
        const b = std.mem.indexOf(u8, pem, m[0]) orelse continue;
        const s = b + m[0].len;
        const e = std.mem.indexOfPos(u8, pem, s, m[1]) orelse continue;
        var buf: [4096]u8 = undefined;
        const base64 = std.base64.standard.decoderWithIgnore(" \t\r\n");
        const n = base64.decode(&buf, std.mem.trim(u8, pem[s..e], " \t\r\n")) catch return error.InvalidPrivateKey;
        const ok = if (idx == 0) pkcs8DerOk(buf[0..n]) else sec1DerOk(buf[0..n]);
        if (!ok) return error.InvalidPrivateKey;
        return;
    }
    // No markers: let parsePem report it (error.MissingEndMarker).
}

/// The EC private scalar must be exactly the curve's width: tls.zig copies it
/// into a fixed 66-byte buffer and we read the curve's width back out.
fn ecScalarOk(b: []const u8, curve: DerNode, scalar: DerNode) bool {
    const want: usize = switch (oidLookup(Certificate.NamedCurve, b, curve) orelse return false) {
        .X9_62_prime256v1 => 32,
        .secp384r1 => 48,
        .secp521r1 => 66,
    };
    return scalar.end - scalar.start == want;
}

/// tls.zig `PrivateKey.parseDer` (pinned 99a8cd4): info SEQ entered -> version,
/// algorithm SEQ (entered: OID [, curve OID]), privateKey OCTET STRING whose
/// contents are parsed as DER: RSA SEQ{version, n, e, d, ...}; EC SEQ{version,
/// scalar, ...}; Ed25519 an inner element (the seed).
fn pkcs8DerOk(d: []const u8) bool {
    const top = derRoot(d) orelse return false;
    var c: [3]DerNode = undefined;
    if (!derAtLeast(d, top, &c, 3) or c[2].tag != 0x04) return false;
    var alg: [2]DerNode = undefined;
    const an = derChildren(d, c[1], &alg) orelse return false;
    if (an < 1) return false;
    const inner = contentsOf(d, c[2]);
    const first = derNode(inner, 0, inner.len) orelse return false;
    if (!derTreeOk(inner, 0, inner.len, 0)) return false;
    const cat = oidLookup(Certificate.AlgorithmCategory, d, alg[0]) orelse return false;
    switch (cat) {
        .rsaEncryption => {
            var r: [4]DerNode = undefined;
            return derAtLeast(inner, first, &r, 4);
        },
        .X9_62_id_ecPublicKey => {
            var k: [2]DerNode = undefined;
            return an >= 2 and derAtLeast(inner, first, &k, 2) and ecScalarOk(d, alg[1], k[1]);
        },
        .curveEd25519 => return true, // reads `first`'s contents (in bounds)
        .rsassa_pss => return false, // parseDer rejects it
    }
}

/// tls.zig `PrivateKey.parseEcDer` (RFC 5915): SEQ{version, scalar, [0]{curve OID}, ...}.
fn sec1DerOk(d: []const u8) bool {
    const top = derRoot(d) orelse return false;
    var c: [3]DerNode = undefined;
    if (!derAtLeast(d, top, &c, 3)) return false;
    var p: [1]DerNode = undefined;
    return derAtLeast(d, c[2], &p, 1) and ecScalarOk(d, p[0], c[1]);
}

/// The one absolute handshake budget (R11): `read_timeout_ms`, else
/// `idle_timeout_ms`, else none. Returned as a duration; the caller turns it
/// into an absolute deadline once, with `.toDeadline(io)`, when the handshake
/// starts, so a client trickling bytes cannot extend it.
pub fn handshakeTimeout(read_timeout_ms: u32, idle_timeout_ms: u32) Io.Timeout {
    const ms = if (read_timeout_ms != 0) read_timeout_ms else idle_timeout_ms;
    if (ms == 0) return .none;
    return .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(@intCast(ms)), .clock = .awake } };
}

/// An `Io.Reader` over a socket. Every receive uses `deadline` (set by the
/// caller: one absolute `.deadline` for the whole handshake, then one per
/// `TlsConn.recv` call). On failure, `last` records why: `.timeout`, or `.closed` for
/// EOF and every other error. tls.zig only sees `ReadFailed`/`EndOfStream`.
pub const SocketReader = struct {
    io: Io,
    socket: net.Socket,
    interface: Io.Reader,
    deadline: Io.Timeout = .none,
    last: Last = .none,
    /// Something was received since `deadline` was set.
    received: bool = false,
    /// Cleared when bytes come: the connection is no longer waiting for a request.
    idle: ?*std.atomic.Value(bool) = null,
    /// When bytes come, `deadline` becomes this from then on (see `TlsConn.recvFirst`).
    then: ?Io.Timeout = null,

    pub const Last = enum { none, timeout, closed };

    pub fn init(io: Io, socket: net.Socket, buffer: []u8) SocketReader {
        return .{
            .io = io,
            .socket = socket,
            .interface = .{
                .vtable = &.{ .stream = stream, .readVec = readVec },
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn recv(self: *SocketReader, dst: []u8) Io.Reader.Error!usize {
        // A receive returns what is there even when its deadline has passed, so without
        // this a stream of empty records would never time out.
        if (self.received) if (self.deadline.toDurationFromNow(self.io)) |left| if (left.raw.nanoseconds <= 0) {
            self.last = .timeout;
            return error.ReadFailed;
        };
        const msg = self.socket.receiveTimeout(self.io, dst, self.deadline) catch |err| {
            self.last = if (err == error.Timeout) .timeout else .closed;
            return error.ReadFailed;
        };
        if (msg.data.len == 0) {
            self.last = .closed;
            return error.EndOfStream;
        }
        self.received = true;
        if (self.idle) |f| f.store(false, .seq_cst);
        if (self.then) |t| {
            self.deadline = t.toDeadline(self.io);
            self.then = null;
        }
        return msg.data.len;
    }

    fn stream(r: *Io.Reader, w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        const self: *SocketReader = @alignCast(@fieldParentPtr("interface", r));
        const dest = limit.slice(try w.writableSliceGreedy(1));
        const n = try self.recv(dest);
        w.advance(n);
        return n;
    }

    /// Receives straight into the reader's own buffer (allowed by the
    /// `readVec` contract: return 0 after advancing `end`).
    fn readVec(r: *Io.Reader, data: [][]u8) Io.Reader.Error!usize {
        const self: *SocketReader = @alignCast(@fieldParentPtr("interface", r));
        if (r.end == r.buffer.len and r.seek > 0) {
            const len = r.end - r.seek;
            std.mem.copyForwards(u8, r.buffer[0..len], r.buffer[r.seek..r.end]);
            r.seek = 0;
            r.end = len;
        }
        if (r.end < r.buffer.len) {
            r.end += try self.recv(r.buffer[r.end..]);
            return 0;
        }
        for (data) |d| {
            if (d.len != 0) return self.recv(d);
        }
        return 0;
    }
};

/// One server-side TLS connection. **Must not be moved after `handshake`**:
/// `tls.Connection` keeps pointers to `reader.interface`/`sock_writer.interface`,
/// and `pw` points at `conn`.
pub const TlsConn = struct {
    rng_src: std.Random.IoSource,
    reader: SocketReader,
    sock_writer: SockWriter,
    plain_buf: []u8,
    conn: tls.Connection = undefined,
    pw: tls.Connection.Writer = undefined,
    established: bool = false,

    /// `in_buf` >= `input_buffer_len`, `out_buf` >= `output_buffer_len`;
    /// `plain_buf` buffers plaintext before encryption (the app's write buffer);
    /// `write_limit_ms`: see `SockWriter`.
    pub fn init(io: Io, stream: net.Stream, in_buf: []u8, out_buf: []u8, plain_buf: []u8, write_limit_ms: u32) TlsConn {
        std.debug.assert(in_buf.len >= input_buffer_len);
        std.debug.assert(out_buf.len >= output_buffer_len);
        return .{
            .rng_src = .{ .io = io },
            .reader = .init(io, stream.socket, in_buf),
            .sock_writer = .init(io, stream, out_buf, write_limit_ms),
            .plain_buf = plain_buf,
        };
    }

    /// Run the TLS 1.3 server handshake. `deadline` bounds every receive of the
    /// whole handshake (pass an absolute `.deadline`; see `handshakeTimeout`).
    /// HTTP/2 is offered only with `http2`.
    pub fn handshake(self: *TlsConn, io: Io, pair: *CertKeyPair, deadline: Io.Timeout, http2: bool) !void {
        self.reader.deadline = deadline;
        self.reader.last = .none;
        self.reader.received = false;
        self.conn = try tls.server(&self.reader.interface, &self.sock_writer.interface, .{
            .auth = pair,
            .rng = self.rng_src.interface(),
            .now = Io.Clock.real.now(io),
            .alpn_protocols = if (http2) &alpn_protocols else alpn_protocols[1..],
        });
        self.pw = self.conn.writer(self.plain_buf);
        self.established = true;
    }

    /// Read decrypted bytes into `buf`. `timeout` bounds the whole call: it is
    /// turned into one absolute deadline at entry and every socket receive in
    /// the loop uses it, so records that yield no plaintext (empty
    /// application data, KeyUpdate, NewSessionTicket) cannot extend it
    /// (`.none` stays unbounded). `Timeout` only when the socket timed out;
    /// EOF, close_notify, and every TLS/socket error are `Closed`.
    pub fn recv(self: *TlsConn, buf: []u8, timeout: Io.Timeout) error{ Timeout, Closed }!usize {
        self.reader.then = null;
        return self.recvLoop(buf, timeout);
    }

    /// `recv` while waiting for a request: its first bytes may take `idle`, but a
    /// record that has begun (now, or when bytes come) has to be complete within
    /// `busy`, like a request head that has begun.
    pub fn recvFirst(self: *TlsConn, buf: []u8, idle: Io.Timeout, busy: Io.Timeout) error{ Timeout, Closed }!usize {
        const begun = self.reader.interface.end != self.reader.interface.seek;
        self.reader.then = if (begun) null else busy;
        defer self.reader.then = null;
        return self.recvLoop(buf, if (begun) busy else idle);
    }

    fn recvLoop(self: *TlsConn, buf: []u8, timeout: Io.Timeout) error{ Timeout, Closed }!usize {
        self.reader.deadline = timeout.toDeadline(self.reader.io);
        self.reader.last = .none;
        self.reader.received = false;
        while (true) {
            const n = self.conn.read(buf) catch
                return if (self.reader.last == .timeout) error.Timeout else error.Closed;
            if (n > 0) return n;
            if (self.conn.eof() or self.reader.last != .none) return error.Closed;
        }
    }

    /// `flag` is cleared whenever bytes come in.
    pub fn watchIdle(self: *TlsConn, flag: *std.atomic.Value(bool)) void {
        self.reader.idle = flag;
    }

    /// Whether received bytes wait here, decrypted or not.
    pub fn hasBuffered(self: *const TlsConn) bool {
        return self.conn.cleartext_buf.len != 0 or self.reader.interface.end != self.reader.interface.seek;
    }

    /// Plaintext writer: flushing encrypts into records and flushes the socket.
    pub fn writer(self: *TlsConn) *Io.Writer {
        return &self.pw.interface;
    }

    /// Whether the socket takes a close_notify within `ms`, so that `close` does not
    /// block on a client that stopped reading.
    pub fn canClose(self: *const TlsConn, ms: i32) bool {
        if (builtin.os.tag == .windows) return true; // no poll
        var fds = [_]std.posix.pollfd{.{ .fd = self.reader.socket.handle, .events = std.posix.POLL.OUT, .revents = 0 }};
        return (std.posix.poll(&fds, ms) catch 0) != 0;
    }

    /// Best effort: flush pending plaintext, then send close_notify.
    pub fn close(self: *TlsConn) void {
        if (!self.established) return;
        self.pw.interface.flush() catch {};
        self.conn.close() catch {};
    }

    /// Negotiated ALPN protocol.
    pub fn alpn(self: *const TlsConn) ?[]const u8 {
        return self.conn.alpn_protocol;
    }
};

// ----------------------------------------------------------------------------
const testing = std.testing;

const fx = struct {
    const ec_cert = @embedFile("testdata/tls/ec_cert.pem");
    const ec_key = @embedFile("testdata/tls/ec_key.pem");
    const ec2_key = @embedFile("testdata/tls/ec2_key.pem");
    const rsa_cert = @embedFile("testdata/tls/rsa_cert.pem");
    const rsa_key = @embedFile("testdata/tls/rsa_key.pem");
    const ec384_cert = @embedFile("testdata/tls/ec384_cert.pem");
    const ec384_key = @embedFile("testdata/tls/ec384_key.pem");
    const ed25519_cert = @embedFile("testdata/tls/ed25519_cert.pem");
    const ed25519_key = @embedFile("testdata/tls/ed25519_key.pem");
};

fn expectLoads(cert: []const u8, key: []const u8) !void {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    var pair = try loadCertKeyPair(testing.allocator, threaded.io(), .{ .cert = .{ .pem = cert }, .key = .{ .pem = key } });
    pair.deinit(testing.allocator);
}

fn expectLoadError(expected: anyerror, cfg: Tls) !void {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    if (loadCertKeyPair(testing.allocator, threaded.io(), cfg)) |p| {
        var pair = p;
        pair.deinit(testing.allocator);
        return error.TestExpectedError;
    } else |e| try testing.expectEqual(expected, e);
}

test "tls: loadCertKeyPair accepts matching EC P-256, P-384, RSA-2048, Ed25519 pairs" {
    try expectLoads(fx.ec_cert, fx.ec_key);
    try expectLoads(fx.ec384_cert, fx.ec384_key);
    try expectLoads(fx.rsa_cert, fx.rsa_key);
    try expectLoads(fx.ed25519_cert, fx.ed25519_key);
}

test "tls: loadCertKeyPair from .path (repo-relative, cwd = build root)" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    var pair = try loadCertKeyPair(testing.allocator, threaded.io(), .{
        .cert = .{ .path = "src/testdata/tls/ec_cert.pem" },
        .key = .{ .path = "src/testdata/tls/ec_key.pem" },
    });
    defer pair.deinit(testing.allocator);
    try testing.expectEqual(@as(u32, 1), pair.bundle.map.count());
}

test "tls: key/cert mismatch is detected for every key type" {
    const m = error.KeyCertMismatch;
    try expectLoadError(m, .{ .cert = .{ .pem = fx.ec_cert }, .key = .{ .pem = fx.ec2_key } });
    try expectLoadError(m, .{ .cert = .{ .pem = fx.ec_cert }, .key = .{ .pem = fx.rsa_key } });
    try expectLoadError(m, .{ .cert = .{ .pem = fx.rsa_cert }, .key = .{ .pem = fx.ec_key } });
    try expectLoadError(m, .{ .cert = .{ .pem = fx.ec384_cert }, .key = .{ .pem = fx.ec_key } });
    try expectLoadError(m, .{ .cert = .{ .pem = fx.ec_cert }, .key = .{ .pem = fx.ec384_key } });
    try expectLoadError(m, .{ .cert = .{ .pem = fx.ed25519_cert }, .key = .{ .pem = fx.ec_key } });
    try expectLoadError(m, .{ .cert = .{ .pem = fx.ec_cert }, .key = .{ .pem = fx.ed25519_key } });
    try expectLoadError(m, .{ .cert = .{ .pem = fx.rsa_cert }, .key = .{ .pem = fx.ed25519_key } });
}

test "tls: non-PEM cert -> NoCertificate; bad key and missing file -> error; no leaks" {
    try expectLoadError(error.NoCertificate, .{ .cert = .{ .pem = "this is not a certificate" }, .key = .{ .pem = fx.ec_key } });
    // A BEGIN marker with garbage inside must not leak the partially built bundle.
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    const bad_cert = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
    try testing.expect(std.meta.isError(loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = bad_cert }, .key = .{ .pem = fx.ec_key } })));
    try testing.expect(std.meta.isError(loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = fx.ec_cert }, .key = .{ .pem = "garbage" } })));
    try testing.expect(std.meta.isError(loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = fx.ec_cert }, .key = .{ .pem = "-----BEGIN PRIVATE KEY-----\n!!!\n-----END PRIVATE KEY-----\n" } })));
    try testing.expectError(error.FileNotFound, loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .path = "src/testdata/tls/nope.pem" }, .key = .{ .pem = fx.ec_key } }));
    try testing.expectError(error.FileNotFound, loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = fx.ec_cert }, .key = .{ .path = "src/testdata/tls/nope.pem" } }));
}

test "tls: handshake deadline is read_timeout, else idle_timeout, else none" {
    const d = Io.Duration.fromMilliseconds;
    try testing.expectEqual(d(300), handshakeTimeout(300, 60_000).duration.raw);
    try testing.expectEqual(d(60_000), handshakeTimeout(0, 60_000).duration.raw);
    try testing.expect(handshakeTimeout(0, 0) == .none);
}

fn pemWrap(out: []u8, label: []const u8, der_bytes: []const u8) []const u8 {
    var w: Io.Writer = .fixed(out);
    w.print("-----BEGIN {s}-----\n", .{label}) catch unreachable;
    var b64: [8192]u8 = undefined;
    w.writeAll(std.base64.standard.Encoder.encode(&b64, der_bytes)) catch unreachable;
    w.print("\n-----END {s}-----\n", .{label}) catch unreachable;
    return w.buffered();
}

fn pemDecode(out: []u8, pem: []const u8, label_begin: []const u8, label_end: []const u8) []u8 {
    const s = std.mem.indexOf(u8, pem, label_begin).? + label_begin.len;
    const e = std.mem.indexOf(u8, pem, label_end).?;
    const dec = std.base64.standard.decoderWithIgnore(" \t\r\n");
    const n = dec.decode(out, std.mem.trim(u8, pem[s..e], " \t\r\n")) catch unreachable;
    return out[0..n];
}

/// The certificate half of `loadCertKeyPair` (pre-check, std parse into the
/// bundle, key/cert match) for an already-parsed key. Returns whether it loaded.
fn certPathLoads(io: Io, cert_der: []const u8, key: PrivateKey, ecdsa: ?EcdsaKeyPair) bool {
    var pem: [8192]u8 = undefined;
    var bundle = bundleFromPem(testing.allocator, io, pemWrap(&pem, "CERTIFICATE", cert_der)) catch return false;
    defer bundle.deinit(testing.allocator);
    if (bundle.map.count() == 0) return false;
    const pair: CertKeyPair = .{ .bundle = bundle, .key = key, .ecdsa_key_pair = ecdsa };
    checkKeyMatchesCert(&pair) catch return false;
    return true;
}

/// The key half of `loadCertKeyPair`. Returns whether it loaded.
fn keyPathLoads(key_der: []const u8) bool {
    var pem: [8192]u8 = undefined;
    const p = pemWrap(&pem, "PRIVATE KEY", key_der);
    checkKeyPem(p) catch return false;
    const key = PrivateKey.parsePem(p) catch return false;
    _ = deriveEcdsaKeyPair(key) catch return false;
    return true;
}

/// Offsets of every DER tag byte reachable by walking `b`: constructed elements,
/// plus OCTET/BIT STRING contents that themselves parse as DER (SPKI, extensions).
fn collectTags(b: []const u8, start: usize, end: usize, depth: u8, out: []usize, n: *usize) void {
    if (depth > 24) return;
    var i = start;
    while (i < end) {
        const node = derNode(b, i, end) orelse return;
        if (n.* < out.len) out[n.*] = i;
        n.* += 1;
        if (isConstructed(node)) {
            collectTags(b, node.start, node.end, depth + 1, out, n);
        } else if (node.tag == 0x04 and node.end > node.start and derTreeOk(b, node.start, node.end, 0)) {
            collectTags(b, node.start, node.end, depth + 1, out, n);
        } else if (node.tag == 0x03 and node.end > node.start + 1 and derTreeOk(b, node.start + 1, node.end, 0)) {
            collectTags(b, node.start + 1, node.end, depth + 1, out, n);
        }
        i = node.end;
    }
}

/// Structured mutations of `der` at every tag byte: constructed bit, class bits,
/// tag-number swaps, and length-field mutations (+-1, indefinite, 0x81 0xff,
/// 0x84 huge). Calls `ctx.run(mutated)` for each; returns the mutation count.
fn mutateStructured(der_bytes: []const u8, ctx: anytype) usize {
    const swaps = [_]u8{ 0x02, 0x03, 0x04, 0x05, 0x06, 0x0c, 0x13, 0x17, 0x18, 0x30, 0x31, 0xa0, 0xa3 };
    const len_fields = [_][]const u8{ "\x80", "\x81\xff", "\x84\xff\xff\xff\xff", "\x84\x7f\xff\xff\xff", "\x00" };
    var tags: [1024]usize = undefined;
    var nt: usize = 0;
    collectTags(der_bytes, 0, der_bytes.len, 0, &tags, &nt);
    std.debug.assert(nt <= tags.len);
    var m: [4096]u8 = undefined;
    var count: usize = 0;
    for (tags[0..nt]) |pos| {
        const tag = der_bytes[pos];
        var new_tags: [3 + swaps.len]u8 = undefined;
        new_tags[0] = tag ^ 0x20;
        new_tags[1] = (tag & 0x1f) | 0x80;
        new_tags[2] = (tag & 0x1f) | 0xa0;
        @memcpy(new_tags[3..], &swaps);
        for (new_tags) |nt_byte| {
            if (nt_byte == tag) continue;
            @memcpy(m[0..der_bytes.len], der_bytes);
            m[pos] = nt_byte;
            ctx.run(m[0..der_bytes.len]);
            count += 1;
        }
        const size_byte = der_bytes[pos + 1];
        const hdr_end = pos + 2 + if (size_byte >= 0x80) @as(usize, size_byte & 0x7f) else 0;
        for ([_]u8{ 1, 0xff }) |delta| {
            @memcpy(m[0..der_bytes.len], der_bytes);
            m[hdr_end - 1] +%= delta;
            ctx.run(m[0..der_bytes.len]);
            count += 1;
        }
        for (len_fields) |lf| {
            const head = der_bytes[0 .. pos + 1];
            const tail = der_bytes[hdr_end..];
            @memcpy(m[0..head.len], head);
            @memcpy(m[head.len..][0..lf.len], lf);
            @memcpy(m[head.len + lf.len ..][0..tail.len], tail);
            ctx.run(m[0 .. head.len + lf.len + tail.len]);
            count += 1;
        }
    }
    return count;
}

fn hexDer(comptime h: []const u8) [h.len / 2]u8 {
    var out: [h.len / 2]u8 = undefined;
    _ = std.fmt.hexToBytes(&out, h) catch unreachable;
    return out;
}

test "tls: malformed DER inside valid PEM (truncated / corrupted) is an error, never a panic" {
    var threaded = Io.Threaded.init(testing.allocator, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();
    var prng: std.Random.DefaultPrng = .init(0x5eed);
    const rnd = prng.random();
    const Case = struct { cert: []const u8, key: []const u8, label: []const u8 };
    const cases = [_]Case{
        .{ .cert = fx.ec_cert, .key = fx.ec_key, .label = "PRIVATE KEY" },
        .{ .cert = fx.rsa_cert, .key = fx.rsa_key, .label = "PRIVATE KEY" },
        .{ .cert = fx.ed25519_cert, .key = fx.ed25519_key, .label = "PRIVATE KEY" },
        .{ .cert = fx.ec384_cert, .key = fx.ec384_key, .label = "PRIVATE KEY" },
    };
    for (cases, 0..) |cs, ci| {
        var cbuf: [4096]u8 = undefined;
        const cder = pemDecode(&cbuf, cs.cert, "-----BEGIN CERTIFICATE-----", "-----END CERTIFICATE-----");
        var kbuf: [4096]u8 = undefined;
        const kder = pemDecode(&kbuf, cs.key, "-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----");
        const key = try PrivateKey.parsePem(cs.key);
        const ecdsa = try deriveEcdsaKeyPair(key);
        try testing.expect(certPathLoads(io, cder, key, ecdsa));
        try testing.expect(keyPathLoads(kder));

        // Structured: every tag byte and length field of the cert and the key.
        const CertRun = struct {
            io: Io,
            key: PrivateKey,
            ecdsa: ?EcdsaKeyPair,
            fn run(self: @This(), d: []const u8) void {
                _ = certPathLoads(self.io, d, self.key, self.ecdsa);
            }
        };
        const KeyRun = struct {
            fn run(_: @This(), d: []const u8) void {
                _ = keyPathLoads(d);
            }
        };
        try testing.expect(mutateStructured(cder, CertRun{ .io = io, .key = key, .ecdsa = ecdsa }) > 500);
        try testing.expect(mutateStructured(kder, KeyRun{}) > 50);

        if (ci == 3) continue; // truncations + random flips: first three fixtures
        var mut: [4096]u8 = undefined;
        var pem: [8192]u8 = undefined;
        // Every truncation of the cert and the key.
        for (1..cder.len) |len| {
            const p = pemWrap(&pem, "CERTIFICATE", cder[0..len]);
            if (loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = p }, .key = .{ .pem = cs.key } })) |pair| {
                var pp = pair;
                pp.deinit(testing.allocator);
            } else |_| {}
        }
        for (1..kder.len) |len| {
            const p = pemWrap(&pem, cs.label, kder[0..len]);
            if (loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = cs.cert }, .key = .{ .pem = p } })) |pair| {
                var pp = pair;
                pp.deinit(testing.allocator);
            } else |_| {}
        }
        // Random single-byte corruptions.
        for (0..400) |_| {
            @memcpy(mut[0..cder.len], cder);
            mut[rnd.uintLessThan(usize, cder.len)] = rnd.int(u8);
            const p = pemWrap(&pem, "CERTIFICATE", mut[0..cder.len]);
            if (loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = p }, .key = .{ .pem = cs.key } })) |pair| {
                var pp = pair;
                pp.deinit(testing.allocator);
            } else |_| {}
            @memcpy(mut[0..kder.len], kder);
            mut[rnd.uintLessThan(usize, kder.len)] = rnd.int(u8);
            const kp = pemWrap(&pem, cs.label, mut[0..kder.len]);
            if (loadCertKeyPair(testing.allocator, io, .{ .cert = .{ .pem = cs.cert }, .key = .{ .pem = kp } })) |pair| {
                var pp = pair;
                pp.deinit(testing.allocator);
            } else |_| {}
        }
    }

    // Regressions: DER that passed an earlier, shallower pre-check and then made
    // std's Certificate.parse index out of bounds (or panicked in the check itself).
    var ebuf: [4096]u8 = undefined;
    const ec = pemDecode(&ebuf, fx.ec_cert, "-----BEGIN CERTIFICATE-----", "-----END CERTIFICATE-----");
    const top = derNode(ec, 0, ec.len).?;
    const tbs = derNode(ec, top.start, top.end).?;
    const sig_alg = derNode(ec, tbs.end, top.end).?;
    var t: [8]DerNode = undefined;
    _ = derChildren(ec, tbs, &t).?;
    const subject = t[5];
    const rdn = derNode(ec, subject.start, subject.end).?;
    const atav = derNode(ec, rdn.start, rdn.end).?;
    const huge_oid = "\x06\x84\x00\xff\xff\xff"; // an OID element whose length runs off the buffer
    var crafted: [12][]const u8 = undefined;
    var bufs: [12][4096]u8 = undefined;
    var nc: usize = 0;
    // 1. validity encoded as OCTET STRING '04 02 ff ff' (old pre-check force-unwrapped its children).
    const r_validity = hexDer("3082017c30820123a00302010202145fbc054b49722c94473feb74dfdec008d4559905300a06082a8648ce3d04030230" ++
        "143112301006035504030c096c6f63616c686f73740402ffff30143112301006035504030c096c6f63616c686f737430" ++
        "59301306072a8648ce3d020106082a8648ce3d03010703420004b205de464157294784b048fc759397509f34788336bb" ++
        "3ed2ee1b38e51ec93be5ae10c8a52c3e637b1fe83bdd05369ccfcd081176694a0f306db6bb9c909c9e20a36f306d301d" ++
        "0603551d0e04160414762c72e1dc8bf4c623ec207653c6e33396b8205f301f0603551d23041830168014762c72e1dc8b" ++
        "f4c623ec207653c6e33396b8205f300f0603551d130101ff040530030101ff301a0603551d110413301182096c6f6361" ++
        "6c686f737487047f000001300a06082a8648ce3d0403020347003044022024473afc0f501a720d6bcb9bc7c9311eac95" ++
        "6d4d265c1979768e6341e0a7251a022074a55d2d4950bc1608c55913e04d8e80d2ddc1f3d230f271255edc1607da30f0");
    crafted[nc] = &r_validity;
    nc += 1;
    // 2. extensions wrapper [3] made primitive (0x83) around an oversized SEQUENCE.
    const r_ext = hexDer("308201373081dfa00302010202145fbc054b49722c94473feb74dfdec008d4559905300a06082a8648ce3d0403023014" ++
        "3112301006035504030c096c6f63616c686f73743020170d3236313231313138313930325a180f323132363131313731" ++
        "38313930325a30143112301006035504030c096c6f63616c686f73743059301306072a8648ce3d020106082a8648ce3d" ++
        "03010703420004b205de464157294784b048fc759397509f34788336bb3ed2ee1b38e51ec93be5ae10c8a52c3e637b1f" ++
        "e83bdd05369ccfcd081176694a0f306db6bb9c909c9e20830d308400ffffff30820058060100300a06082a8648ce3d04" ++
        "03020347003044022024473afc0f501a720d6bcb9bc7c9311eac956d4d265c1979768e6341e0a7251a022074a55d2d49" ++
        "50bc1608c55913e04d8e80d2ddc1f3d230f271255edc1607da30f0");
    crafted[nc] = &r_ext;
    nc += 1;
    // 3-5. primitive subject / RDN / ATAV (std's name walk descends into each).
    for ([_]struct { at: usize, tag: u8 }{
        .{ .at = subject.start - 2, .tag = 0x10 },
        .{ .at = rdn.start - 2, .tag = 0x11 },
        .{ .at = atav.start - 2, .tag = 0x10 },
    }) |p| {
        const m = bufs[nc][0..ec.len];
        @memcpy(m, ec);
        m[p.at] = p.tag;
        @memcpy(m[atav.start..][0..huge_oid.len], huge_oid);
        crafted[nc] = m;
        nc += 1;
    }
    // 6. primitive outer signatureAlgorithm (parseAlgorithm slices its first child).
    {
        const m = bufs[nc][0..ec.len];
        @memcpy(m, ec);
        m[sig_alg.start - 2] = 0x10;
        @memcpy(m[sig_alg.start..][0..huge_oid.len], huge_oid);
        crafted[nc] = m;
        nc += 1;
    }
    // 7-9. the signature as an empty element with tag number 3 but not 0x03, at the
    // very end of the cert (parseBitString checks the tag number, then reads byte 0).
    for ([_]u8{ 0x23, 0x83, 0xa3 }) |tag| {
        const m = &bufs[nc];
        @memcpy(m[0..sig_alg.end], ec[0..sig_alg.end]);
        m[sig_alg.end] = tag;
        m[sig_alg.end + 1] = 0;
        const total = sig_alg.end + 2;
        std.debug.assert(ec[1] == 0x82);
        std.mem.writeInt(u16, m[2..4], @intCast(total - 4), .big);
        crafted[nc] = m[0..total];
        nc += 1;
    }
    for (crafted[0..nc]) |d| {
        var pem: [8192]u8 = undefined;
        try expectLoadError(error.InvalidCertificate, .{ .cert = .{ .pem = pemWrap(&pem, "CERTIFICATE", d) }, .key = .{ .pem = fx.ec_key } });
    }
}
