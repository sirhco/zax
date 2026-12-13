//! Work to do when a request is over, however it ends: the response was sent,
//! middleware dropped it, or the client went away. Both backends run the list
//! right before they reset the request arena.

const std = @import("std");

pub const Cleanup = struct {
    first: ?*Node = null,

    /// Usually embedded in an arena-allocated object; must stay put until `run`.
    pub const Node = struct {
        next: ?*Node = null,
        func: *const fn (node: *Node) void,
    };

    pub fn add(self: *Cleanup, node: *Node) void {
        node.next = self.first;
        self.first = node;
    }

    /// Call every `func` once, latest first, and empty the list.
    pub fn run(self: *Cleanup) void {
        while (self.first) |node| {
            self.first = node.next;
            node.func(node);
        }
    }
};

test "Cleanup: runs each node once, latest first" {
    const T = struct {
        var order: [2]u8 = undefined;
        var n: usize = 0;
        id: u8,
        node: Cleanup.Node = .{ .func = call },
        fn call(node: *Cleanup.Node) void {
            const self: *@This() = @alignCast(@fieldParentPtr("node", node));
            order[n] = self.id;
            n += 1;
        }
    };
    var a = T{ .id = 'a' };
    var b = T{ .id = 'b' };
    var c = Cleanup{};
    c.add(&a.node);
    c.add(&b.node);
    c.run();
    c.run();
    try std.testing.expectEqualStrings("ba", T.order[0..T.n]);
}
