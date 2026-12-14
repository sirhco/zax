const std = @import("std");

/// A u64 that many threads add to, also where the CPU has no 64-bit atomics.
pub const Counter = if (@bitSizeOf(usize) >= 64) struct {
    value: std.atomic.Value(u64) = .init(0),

    const Self = @This();

    /// Returns the value before.
    pub fn add(self: *Self, n: u64) u64 {
        return self.value.fetchAdd(n, .monotonic);
    }

    pub fn load(self: *const Self) u64 {
        return self.value.load(.monotonic);
    }
} else Locked;

const Locked = struct {
    lock: std.atomic.Value(u32) = .init(0),
    value: u64 = 0,

    pub fn add(self: *Locked, n: u64) u64 {
        acquire(&self.lock);
        defer self.lock.store(0, .release);
        defer self.value +%= n;
        return self.value;
    }

    pub fn load(self: *const Locked) u64 {
        const lock: *std.atomic.Value(u32) = @constCast(&self.lock);
        acquire(lock);
        defer lock.store(0, .release);
        return self.value;
    }

    fn acquire(lock: *std.atomic.Value(u32)) void {
        while (lock.swap(1, .acquire) != 0) {
            // The holder may need this CPU.
            std.Thread.yield() catch std.atomic.spinLoopHint();
        }
    }
};

fn testAdds(comptime C: type) !void {
    var c: C = .{};
    const T = struct {
        fn run(p: *C) void {
            for (0..1000) |_| _ = p.add(1 << 31);
        }
    };
    var threads: [4]std.Thread = undefined;
    for (&threads) |*t| t.* = try std.Thread.spawn(.{}, T.run, .{&c});
    for (threads) |t| t.join();
    try std.testing.expectEqual(@as(u64, 4000 << 31), c.load());
    try std.testing.expectEqual(@as(u64, 4000 << 31), c.add(1));
    try std.testing.expectEqual(@as(u64, (4000 << 31) + 1), c.load());
}

test "Counter: adds from several threads, past 32 bits" {
    try testAdds(Counter);
    try testAdds(Locked);
}
