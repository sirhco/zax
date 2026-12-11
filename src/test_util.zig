const std = @import("std");

/// Test-only: comptime string repetition (replaces the `**` operator removed in
/// Zig 0.17). Returns a pointer to a comptime-built array so the result works with
/// `++` and coerces to `[]const u8`. Never re-exported from root.zig.
pub fn repeat(comptime s: []const u8, comptime n: usize) *const [s.len * n]u8 {
    const S = struct {
        const v: [s.len * n]u8 = blk: {
            @setEvalBranchQuota(2 * (s.len + 1) * n + 1000);
            var out: [s.len * n]u8 = undefined;
            for (0..n) |i| {
                for (s, 0..) |c, j| out[i * s.len + j] = c;
            }
            break :blk out;
        };
    };
    return &S.v;
}

test "repeat: length, content, ++ and slice coercion" {
    const a = repeat("ab", 3);
    try std.testing.expectEqualStrings("ababab", a);
    const big: []const u8 = repeat("x", 2000);
    try std.testing.expectEqual(@as(usize, 2000), big.len);
    try std.testing.expect(std.mem.allEqual(u8, big, 'x'));
    const cat = "GET " ++ repeat("a", 120) ++ "\r\n";
    try std.testing.expectEqual(@as(usize, 4 + 120 + 2), cat.len);
    const hdrs = "A\r\n" ++ repeat("X: y\r\n", 80) ++ "\r\n";
    try std.testing.expectEqual(@as(usize, 3 + 6 * 80 + 2), hdrs.len);
    try std.testing.expectEqual(@as(usize, 4096), repeat("a", 4096).len);
}
