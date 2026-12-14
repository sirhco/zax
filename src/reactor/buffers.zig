//! Buffers that the connections of one worker share. A connection has one only while
//! bytes wait in it, so idle connections have none.

const std = @import("std");

pub fn Pool(comptime len: usize) type {
    return struct {
        gpa: std.mem.Allocator,
        free: [max_free][]u8 = undefined,
        free_len: usize = 0,

        const Self = @This();
        const max_free = 32;

        pub fn deinit(self: *Self) void {
            for (self.free[0..self.free_len]) |b| self.gpa.free(b);
            self.* = undefined;
        }

        pub fn get(self: *Self) ?[]u8 {
            if (self.free_len == 0) return self.gpa.alloc(u8, len) catch null;
            self.free_len -= 1;
            return self.free[self.free_len];
        }

        pub fn put(self: *Self, b: *[]u8) void {
            if (b.len == 0) return;
            if (self.free_len == max_free) {
                self.gpa.free(b.*);
            } else {
                self.free[self.free_len] = b.*;
                self.free_len += 1;
            }
            b.* = &.{};
        }
    };
}
