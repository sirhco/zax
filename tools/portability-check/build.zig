const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const zax = b.dependency("zax", .{
        .target = target,
        .optimize = optimize,
    }).module("zax");

    const exe = b.addExecutable(.{
        .name = "portability-check",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zax", .module = zax },
            },
        }),
    });
    b.installArtifact(exe);
}
