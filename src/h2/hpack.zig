//! HPACK header compression (RFC 7541): no I/O. `Decoder` holds the dynamic
//! table of one connection. The encoder half is stateless: it never adds to the
//! peer's table, so header blocks can be encoded in any order by any task.

const std = @import("std");
const Header = @import("../http/request.zig").Header;

/// Every failure means the two sides' tables may differ: a connection error
/// (RFC 9113 §4.3, COMPRESSION_ERROR).
pub const Error = error{InvalidHpack};

/// The dynamic table size we allow: the protocol's default, so it is never announced.
pub const max_table_size = 4096;

/// What an entry costs on top of its bytes (RFC 7541 §4.1).
pub const entry_overhead = 32;

pub const static_table = [_]Header{
    .{ .name = ":authority", .value = "" },
    .{ .name = ":method", .value = "GET" },
    .{ .name = ":method", .value = "POST" },
    .{ .name = ":path", .value = "/" },
    .{ .name = ":path", .value = "/index.html" },
    .{ .name = ":scheme", .value = "http" },
    .{ .name = ":scheme", .value = "https" },
    .{ .name = ":status", .value = "200" },
    .{ .name = ":status", .value = "204" },
    .{ .name = ":status", .value = "206" },
    .{ .name = ":status", .value = "304" },
    .{ .name = ":status", .value = "400" },
    .{ .name = ":status", .value = "404" },
    .{ .name = ":status", .value = "500" },
    .{ .name = "accept-charset", .value = "" },
    .{ .name = "accept-encoding", .value = "gzip, deflate" },
    .{ .name = "accept-language", .value = "" },
    .{ .name = "accept-ranges", .value = "" },
    .{ .name = "accept", .value = "" },
    .{ .name = "access-control-allow-origin", .value = "" },
    .{ .name = "age", .value = "" },
    .{ .name = "allow", .value = "" },
    .{ .name = "authorization", .value = "" },
    .{ .name = "cache-control", .value = "" },
    .{ .name = "content-disposition", .value = "" },
    .{ .name = "content-encoding", .value = "" },
    .{ .name = "content-language", .value = "" },
    .{ .name = "content-length", .value = "" },
    .{ .name = "content-location", .value = "" },
    .{ .name = "content-range", .value = "" },
    .{ .name = "content-type", .value = "" },
    .{ .name = "cookie", .value = "" },
    .{ .name = "date", .value = "" },
    .{ .name = "etag", .value = "" },
    .{ .name = "expect", .value = "" },
    .{ .name = "expires", .value = "" },
    .{ .name = "from", .value = "" },
    .{ .name = "host", .value = "" },
    .{ .name = "if-match", .value = "" },
    .{ .name = "if-modified-since", .value = "" },
    .{ .name = "if-none-match", .value = "" },
    .{ .name = "if-range", .value = "" },
    .{ .name = "if-unmodified-since", .value = "" },
    .{ .name = "last-modified", .value = "" },
    .{ .name = "link", .value = "" },
    .{ .name = "location", .value = "" },
    .{ .name = "max-forwards", .value = "" },
    .{ .name = "proxy-authenticate", .value = "" },
    .{ .name = "proxy-authorization", .value = "" },
    .{ .name = "range", .value = "" },
    .{ .name = "referer", .value = "" },
    .{ .name = "refresh", .value = "" },
    .{ .name = "retry-after", .value = "" },
    .{ .name = "server", .value = "" },
    .{ .name = "set-cookie", .value = "" },
    .{ .name = "strict-transport-security", .value = "" },
    .{ .name = "transfer-encoding", .value = "" },
    .{ .name = "user-agent", .value = "" },
    .{ .name = "vary", .value = "" },
    .{ .name = "via", .value = "" },
    .{ .name = "www-authenticate", .value = "" },
};

/// Code lengths by symbol; 256 is EOS. The code is canonical, so the codes follow
/// from the lengths (RFC 7541 Appendix B).
const code_lengths = [257]u5{
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 28,
    6,  10, 10, 12, 13, 6,  8,  11, 10, 10, 8,  11, 8,  6,  6,  6,  5,  5,  5,  6,  6,  6,  6,  6,  6,  6,  7,  8,  15, 6,  12, 10,
    13, 6,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  7,  8,  7,  8,  13, 19, 13, 14, 6,
    15, 5,  6,  5,  6,  5,  6,  6,  6,  5,  7,  7,  6,  6,  6,  5,  6,  7,  6,  5,  5,  6,  7,  7,  7,  7,  7,  15, 11, 14, 13, 28,
    20, 22, 20, 20, 22, 22, 22, 23, 22, 23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24,
    22, 21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
    26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27,
    20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26,
    30,
};

const Code = struct { bits: u32, len: u5 };

const codes: [257]Code = blk: {
    @setEvalBranchQuota(20_000);
    var out: [257]Code = undefined;
    var next: u32 = 0;
    for (1..31) |len| {
        next <<= 1;
        for (code_lengths, 0..) |l, sym| if (l == len) {
            out[sym] = .{ .bits = next, .len = l };
            next += 1;
        };
    }
    break :blk out;
};

/// Per code length: the first code, how many there are, and where their symbols
/// start in `symbols`.
const Level = struct { first: u32 = 0, count: u32 = 0, start: u32 = 0 };
const symbols: [257]u16 = blk: {
    @setEvalBranchQuota(20_000);
    var out: [257]u16 = undefined;
    var n = 0;
    for (1..31) |len| for (code_lengths, 0..) |l, sym| if (l == len) {
        out[n] = sym;
        n += 1;
    };
    break :blk out;
};
const levels: [31]Level = blk: {
    @setEvalBranchQuota(20_000);
    var out: [31]Level = @splat(.{});
    var next: u32 = 0;
    var start: u32 = 0;
    for (1..31) |len| {
        next <<= 1;
        out[len] = .{ .first = next, .start = start };
        for (code_lengths) |l| if (l == len) {
            out[len].count += 1;
        };
        next += out[len].count;
        start += out[len].count;
    }
    break :blk out;
};

/// Decode Huffman `src` into `out`, which must hold `src.len * 8 / 5` bytes.
fn huffmanDecode(src: []const u8, out: []u8) Error![]u8 {
    var n: usize = 0;
    var code: u32 = 0;
    var len: u5 = 0;
    for (src) |byte| {
        var i: u4 = 8;
        while (i != 0) {
            i -= 1;
            code = code << 1 | (byte >> @intCast(i) & 1);
            len += 1;
            const level = levels[len];
            if (code -% level.first < level.count) {
                const sym = symbols[level.start + code - level.first];
                if (sym == 256) return error.InvalidHpack; // EOS inside a string
                out[n] = @intCast(sym);
                n += 1;
                code = 0;
                len = 0;
            } else if (len == 30) return error.InvalidHpack;
        }
    }
    // Padding: fewer than 8 bits, all ones (§5.2).
    if (len > 7 or code != (@as(u32, 1) << len) - 1) return error.InvalidHpack;
    return out[0..n];
}

/// An integer with an N-bit prefix (§5.1). Anything beyond 2^28 is refused: no
/// length or index here is ever that large.
fn readInt(src: []const u8, pos: *usize, comptime prefix: u4) Error!usize {
    const mask: u8 = (1 << prefix) - 1;
    if (pos.* >= src.len) return error.InvalidHpack;
    var v: usize = src[pos.*] & mask;
    pos.* += 1;
    if (v < mask) return v;
    var shift: u5 = 0;
    while (shift <= 21) : (shift += 7) {
        if (pos.* >= src.len) return error.InvalidHpack;
        const b = src[pos.*];
        pos.* += 1;
        v += @as(usize, b & 0x7f) << shift;
        if (b & 0x80 == 0) return v;
    }
    return error.InvalidHpack;
}

pub const Decoder = struct {
    /// The entries' bytes, oldest first, without gaps: names and values in turn.
    bytes: [max_table_size]u8 = undefined,
    len: usize = 0,
    /// Oldest first. Each entry costs at least `entry_overhead`.
    entries: [max_table_size / entry_overhead]Entry = undefined,
    count: usize = 0,
    /// The size the peer's encoder chose (§6.3).
    max_size: usize = max_table_size,

    const Entry = struct { name_len: u16, value_len: u16 };

    fn size(self: *const Decoder) usize {
        return self.len + self.count * entry_overhead;
    }

    fn evictTo(self: *Decoder, target: usize) void {
        var gone: usize = 0;
        var gone_bytes: usize = 0;
        var left = self.size();
        while (left > target) : (gone += 1) {
            const e = self.entries[gone];
            const n = @as(usize, e.name_len) + e.value_len;
            gone_bytes += n;
            left -= n + entry_overhead;
        }
        if (gone == 0) return;
        std.mem.copyForwards(u8, self.bytes[0 .. self.len - gone_bytes], self.bytes[gone_bytes..self.len]);
        std.mem.copyForwards(Entry, self.entries[0 .. self.count - gone], self.entries[gone..self.count]);
        self.len -= gone_bytes;
        self.count -= gone;
    }

    /// `name` and `value` must not point into the table.
    fn add(self: *Decoder, name: []const u8, value: []const u8) void {
        const cost = name.len + value.len + entry_overhead;
        // An entry larger than the table empties it (§4.4).
        if (cost > self.max_size) return self.evictTo(0);
        self.evictTo(self.max_size - cost);
        @memcpy(self.bytes[self.len..][0..name.len], name);
        @memcpy(self.bytes[self.len + name.len ..][0..value.len], value);
        self.len += name.len + value.len;
        self.entries[self.count] = .{ .name_len = @intCast(name.len), .value_len = @intCast(value.len) };
        self.count += 1;
    }

    fn get(self: *const Decoder, index: usize) Error!Header {
        if (index == 0) return error.InvalidHpack;
        if (index <= static_table.len) return static_table[index - 1];
        const back = index - static_table.len; // 1 is the newest
        if (back > self.count) return error.InvalidHpack;
        var pos = self.len;
        var i = self.count;
        for (0..back) |_| {
            i -= 1;
            pos -= @as(usize, self.entries[i].name_len) + self.entries[i].value_len;
        }
        const e = self.entries[i];
        return .{ .name = self.bytes[pos..][0..e.name_len], .value = self.bytes[pos + e.name_len ..][0..e.value_len] };
    }

    /// Decode one whole header block. `sink.field(name, value)` gets each field in
    /// order; the slices are valid during that call only. `scratch` must hold
    /// `scratchLen(block.len)` bytes.
    pub fn decode(self: *Decoder, block: []const u8, scratch: []u8, sink: anytype) Error!void {
        var pos: usize = 0;
        var fields = false;
        while (pos < block.len) {
            const b = block[pos];
            if (b & 0x80 != 0) { // indexed (§6.1)
                const h = try self.get(try readInt(block, &pos, 7));
                sink.field(h.name, h.value);
            } else if (b & 0xe0 == 0x20) { // table size update, only at the start (§4.2)
                const n = try readInt(block, &pos, 5);
                if (fields or n > max_table_size) return error.InvalidHpack;
                self.max_size = n;
                self.evictTo(n);
                continue;
            } else {
                const index = if (b & 0x40 != 0) try readInt(block, &pos, 6) else try readInt(block, &pos, 4);
                // Both are copied: adding the entry moves the table's bytes.
                var room = scratch;
                const name = try if (index != 0) copy(&room, (try self.get(index)).name) else string(block, &pos, &room);
                const value = try string(block, &pos, &room);
                if (b & 0x40 != 0) self.add(name, value);
                sink.field(name, value);
            }
            fields = true;
        }
    }

    /// A name from the table plus a Huffman-coded string of the whole block.
    pub fn scratchLen(block_len: usize) usize {
        return max_table_size + block_len * 8 / 5 + 1;
    }

    fn copy(room: *[]u8, s: []const u8) Error![]const u8 {
        @memcpy(room.*[0..s.len], s);
        defer room.* = room.*[s.len..];
        return room.*[0..s.len];
    }

    fn string(block: []const u8, pos: *usize, room: *[]u8) Error![]const u8 {
        if (pos.* >= block.len) return error.InvalidHpack;
        const coded = block[pos.*] & 0x80 != 0;
        const n = try readInt(block, pos, 7);
        if (n > block.len - pos.*) return error.InvalidHpack;
        const raw = block[pos.*..][0..n];
        pos.* += n;
        if (!coded) return copy(room, raw);
        const out = try huffmanDecode(raw, room.*);
        room.* = room.*[out.len..];
        return out;
    }
};

// Encoding --------------------------------------------------------------------

/// Announces an empty dynamic table (§6.3). Sent once, at the start of the first
/// block: from then on any table size the peer asks for is respected.
pub const empty_table_update = [1]u8{0x20};

const List = std.ArrayList(u8);

fn writeInt(gpa: std.mem.Allocator, out: *List, comptime prefix: u4, first: u8, value: usize) error{OutOfMemory}!void {
    const mask: u8 = (1 << prefix) - 1;
    if (value < mask) return out.append(gpa, first | @as(u8, @intCast(value)));
    try out.append(gpa, first | mask);
    var v = value - mask;
    while (v >= 0x80) : (v >>= 7) try out.append(gpa, @as(u8, @truncate(v)) | 0x80);
    try out.append(gpa, @intCast(v));
}

fn writeString(gpa: std.mem.Allocator, out: *List, s: []const u8, comptime lower: bool) error{OutOfMemory}!void {
    var bits: usize = 0;
    for (s) |c| bits += codes[if (lower) std.ascii.toLower(c) else c].len;
    const coded = (bits + 7) / 8;
    if (coded >= s.len) {
        try writeInt(gpa, out, 7, 0, s.len);
        const dst = try out.addManyAsSlice(gpa, s.len);
        for (dst, s) |*d, c| d.* = if (lower) std.ascii.toLower(c) else c;
        return;
    }
    try writeInt(gpa, out, 7, 0x80, coded);
    try out.ensureUnusedCapacity(gpa, coded);
    var acc: u64 = 0;
    var n: u6 = 0;
    for (s) |raw| {
        const code = codes[if (lower) std.ascii.toLower(raw) else raw];
        acc = acc << code.len | code.bits;
        n += code.len;
        while (n >= 8) {
            n -= 8;
            out.appendAssumeCapacity(@truncate(acc >> n));
        }
    }
    if (n != 0) out.appendAssumeCapacity(@truncate(acc << (8 - n) | (@as(u64, 0xff) >> n)));
}

/// Append one field; the name is written in lower case (RFC 9113 §8.2).
pub fn encode(gpa: std.mem.Allocator, out: *List, name: []const u8, value: []const u8) error{OutOfMemory}!void {
    var name_index: usize = 0;
    for (static_table, 1..) |h, i| {
        if (!std.ascii.eqlIgnoreCase(h.name, name)) continue;
        if (std.mem.eql(u8, h.value, value)) return writeInt(gpa, out, 7, 0x80, i);
        if (name_index == 0) name_index = i;
    }
    // Literal, not indexed; cookies "never indexed", also not by proxies (§7.1.3).
    const secret = std.ascii.eqlIgnoreCase(name, "set-cookie");
    try writeInt(gpa, out, 4, if (secret) 0x10 else 0, name_index);
    if (name_index == 0) try writeString(gpa, out, name, true);
    try writeString(gpa, out, value, false);
}

// Tests -------------------------------------------------------------------------
const testing = std.testing;

const Collect = struct {
    buf: [1024]u8 = undefined,
    len: usize = 0,
    fn field(c: *Collect, name: []const u8, value: []const u8) void {
        const s = std.fmt.bufPrint(c.buf[c.len..], "{s}: {s}\n", .{ name, value }) catch return;
        c.len += s.len;
    }
};

fn expectBlock(d: *Decoder, hex: []const u8, want: []const u8, table_size: usize) !void {
    var block: [512]u8 = undefined;
    var scratch: [Decoder.scratchLen(512)]u8 = undefined;
    var c = Collect{};
    try d.decode(try std.fmt.hexToBytes(&block, hex), &scratch, &c);
    try testing.expectEqualStrings(want, c.buf[0..c.len]);
    try testing.expectEqual(table_size, d.size());
}

test "hpack: RFC 7541 C.3" {
    var d = Decoder{};
    try expectBlock(&d, "828684410f7777772e6578616d706c652e636f6d", ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\n", 57);
    try expectBlock(&d, "828684be58086e6f2d6361636865", ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\ncache-control: no-cache\n", 110);
    try expectBlock(&d, "828785bf400a637573746f6d2d6b65790c637573746f6d2d76616c7565", ":method: GET\n:scheme: https\n:path: /index.html\n:authority: www.example.com\ncustom-key: custom-value\n", 164);
}

test "hpack: RFC 7541 C.4" {
    var d = Decoder{};
    try expectBlock(&d, "828684418cf1e3c2e5f23a6ba0ab90f4ff", ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\n", 57);
    try expectBlock(&d, "828684be5886a8eb10649cbf", ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\ncache-control: no-cache\n", 110);
    try expectBlock(&d, "828785bf408825a849e95ba97d7f8925a849e95bb8e8b4bf", ":method: GET\n:scheme: https\n:path: /index.html\n:authority: www.example.com\ncustom-key: custom-value\n", 164);
}

test "hpack: RFC 7541 C.5" {
    var d = Decoder{ .max_size = 256 };
    try expectBlock(&d, "4803333032580770726976617465611d4d6f6e2c203231204f637420323031332032303a31333a323120474d546e1768747470733a2f2f7777772e6578616d706c652e636f6d", ":status: 302\ncache-control: private\ndate: Mon, 21 Oct 2013 20:13:21 GMT\nlocation: https://www.example.com\n", 222);
    try expectBlock(&d, "4803333037c1c0bf", ":status: 307\ncache-control: private\ndate: Mon, 21 Oct 2013 20:13:21 GMT\nlocation: https://www.example.com\n", 222);
    try expectBlock(&d, "88c1611d4d6f6e2c203231204f637420323031332032303a31333a323220474d54c05a04677a69707738666f6f3d4153444a4b48514b425a584f5157454f50495541585157454f49553b206d61782d6167653d333630303b2076657273696f6e3d31", ":status: 200\ncache-control: private\ndate: Mon, 21 Oct 2013 20:13:22 GMT\nlocation: https://www.example.com\ncontent-encoding: gzip\nset-cookie: foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1\n", 215);
}

test "hpack: RFC 7541 C.6" {
    var d = Decoder{ .max_size = 256 };
    try expectBlock(&d, "488264025885aec3771a4b6196d07abe941054d444a8200595040b8166e082a62d1bff6e919d29ad171863c78f0b97c8e9ae82ae43d3", ":status: 302\ncache-control: private\ndate: Mon, 21 Oct 2013 20:13:21 GMT\nlocation: https://www.example.com\n", 222);
    try expectBlock(&d, "4883640effc1c0bf", ":status: 307\ncache-control: private\ndate: Mon, 21 Oct 2013 20:13:21 GMT\nlocation: https://www.example.com\n", 222);
    try expectBlock(&d, "88c16196d07abe941054d444a8200595040b8166e084a62d1bffc05a839bd9ab77ad94e7821dd7f2e6c7b335dfdfcd5b3960d5af27087f3672c1ab270fb5291f9587316065c003ed4ee5b1063d5007", ":status: 200\ncache-control: private\ndate: Mon, 21 Oct 2013 20:13:22 GMT\nlocation: https://www.example.com\ncontent-encoding: gzip\nset-cookie: foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1\n", 215);
}

test "hpack: what the encoder writes, the decoder reads" {
    const gpa = testing.allocator;
    var out: List = .empty;
    defer out.deinit(gpa);
    try out.appendSlice(gpa, &empty_table_update);
    var all: [256]u8 = undefined;
    for (&all, 0..) |*c, i| c.* = @intCast(i);
    try encode(gpa, &out, ":status", "200");
    try encode(gpa, &out, ":status", "418");
    try encode(gpa, &out, "X-Long", &@as([300]u8, @splat('a')));
    try encode(gpa, &out, "Set-Cookie", "id=1");
    try encode(gpa, &out, "x-bytes", &all);
    var d = Decoder{};
    var scratch: [Decoder.scratchLen(1024)]u8 = undefined;
    const Check = struct {
        n: usize = 0,
        bytes: []const u8,
        fn field(c: *@This(), name: []const u8, value: []const u8) void {
            const ok = switch (c.n) {
                0 => std.mem.eql(u8, name, ":status") and std.mem.eql(u8, value, "200"),
                1 => std.mem.eql(u8, name, ":status") and std.mem.eql(u8, value, "418"),
                2 => std.mem.eql(u8, name, "x-long") and value.len == 300,
                3 => std.mem.eql(u8, name, "set-cookie") and std.mem.eql(u8, value, "id=1"),
                4 => std.mem.eql(u8, name, "x-bytes") and std.mem.eql(u8, value, c.bytes),
                else => false,
            };
            if (ok) c.n += 1;
        }
    };
    var c = Check{ .bytes = &all };
    try d.decode(out.items, &scratch, &c);
    try testing.expectEqual(@as(usize, 5), c.n);
    try testing.expectEqual(@as(usize, 0), d.count);
}

test "hpack: malformed blocks" {
    const rows = [_][]const u8{
        "80", // index 0
        "be", // index 62 of an empty table
        "ff8080808001", // index too large
        "ff", // integer cut off
        "00", // no name
        "0003666f", // name cut off
        "000161", // no value
        "8220", // size update after a field
        "3fe21f", // table size 4097
        "00810000", // padding of zeros
        "0082ffff00", // 16 bits of padding
        "0084ffffffff00", // EOS
        "0081fe00", // padding that is not all ones
    };
    for (rows) |hex| {
        var d = Decoder{};
        var block: [16]u8 = undefined;
        var scratch: [Decoder.scratchLen(16)]u8 = undefined;
        var c = Collect{};
        testing.expectError(error.InvalidHpack, d.decode(try std.fmt.hexToBytes(&block, hex), &scratch, &c)) catch |e| {
            std.debug.print("row {s}\n", .{hex});
            return e;
        };
    }
}

test "hpack: entries leave the table oldest first, an oversized one empties it" {
    var d = Decoder{};
    const v: [1000]u8 = @splat('v');
    for (0..5) |_| d.add("n", &v);
    try testing.expectEqual(@as(usize, 3), d.count);
    d.add("last", "one");
    try testing.expectEqualStrings("last", (try d.get(62)).name);
    try testing.expectEqualStrings(&v, (try d.get(63)).value);
    const big: [max_table_size]u8 = @splat('x');
    d.add("n", &big);
    try testing.expectEqual(@as(usize, 0), d.count);
    try testing.expectEqual(@as(usize, 0), d.len);
}

test "fuzz: hpack decoder" {
    try testing.fuzz({}, fuzzDecode, .{});
}

fn fuzzDecode(_: void, smith: *testing.Smith) anyerror!void {
    var d = Decoder{};
    var block: [256]u8 = undefined;
    var scratch: [Decoder.scratchLen(256)]u8 = undefined;
    for (0..4) |_| {
        const n = smith.slice(&block);
        var c = Collect{};
        d.decode(block[0..n], &scratch, &c) catch return;
        try testing.expect(d.size() <= d.max_size);
    }
}
