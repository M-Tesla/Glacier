//! Drop an accepted socket that sits idle. A receive timeout makes Zig's
//! threaded I/O treat EAGAIN as a programmer bug and abort the process.
//! This waits, then shutdown(SHUT_RDWR), so the blocked read sees EOF.

const std = @import("std");
const builtin = @import("builtin");

const supported = builtin.os.tag != .windows and builtin.cpu.arch != .wasm32;

pub const Guard = struct {
    wake_r: c_int = -1,
    wake_w: c_int = -1,
    thread: ?std.Thread = null,

    pub fn arm(sock: c_int) Guard {
        if (comptime !supported) return .{};
        var fds: [2]c_int = .{ -1, -1 };
        if (std.c.pipe(&fds) != 0) return .{};
        const th = std.Thread.spawn(.{}, watch, .{ sock, fds[0], idleMs() }) catch {
            _ = std.c.close(fds[0]);
            _ = std.c.close(fds[1]);
            return .{};
        };
        return .{ .wake_r = fds[0], .wake_w = fds[1], .thread = th };
    }

    pub fn disarm(self: *Guard) void {
        if (self.wake_w >= 0) {
            var b: [1]u8 = .{0};
            _ = std.c.write(self.wake_w, &b, 1);
        }
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }
        if (self.wake_w >= 0) {
            _ = std.c.close(self.wake_w);
            self.wake_w = -1;
        }
        if (self.wake_r >= 0) {
            _ = std.c.close(self.wake_r);
            self.wake_r = -1;
        }
    }
};

fn idleMs() i32 {
    var ms: u64 = 15_000;
    if (std.c.getenv("GLACIER_QUERY_MS")) |p| {
        const s = std.mem.span(p);
        if (s.len > 0) ms = std.fmt.parseInt(u64, s, 10) catch ms;
    }
    if (ms == 0) ms = 15_000;
    return @intCast(@min(ms, std.math.maxInt(i32)));
}

fn watch(sock: c_int, wake_r: c_int, timeout_ms: i32) void {
    if (comptime !supported) return;
    const in: i16 = 0x001;
    const dead: i16 = 0x008 | 0x010 | 0x020;
    var fds = [2]std.posix.pollfd{
        .{ .fd = sock, .events = in, .revents = 0 },
        .{ .fd = wake_r, .events = in, .revents = 0 },
    };
    while (true) {
        fds[0].revents = 0;
        fds[1].revents = 0;
        const n = std.posix.poll(&fds, timeout_ms) catch return;
        if (fds[1].revents != 0) return;
        const ev = fds[0].revents;
        if (n == 0 or (ev & dead) != 0) {
            _ = std.c.shutdown(sock, 2);
            return;
        }
        var step = [1]std.posix.pollfd{.{ .fd = wake_r, .events = in, .revents = 0 }};
        const woke = std.posix.poll(&step, 200) catch return;
        if (woke != 0) return;
    }
}

/// Live sockets from one peer. The global cap stays 64; this stops one
/// address from taking all of them. `slot` 255 means "nothing to release".
pub const per_ip_cap: u8 = 8;

pub const Ticket = struct { slot: u8 = 255 };

const peer_slots = 64;

const PeerSlot = struct {
    n: u8 = 0,
    key: [18]u8 = [_]u8{0} ** 18,
};

pub const PeerGate = struct {
    held: std.atomic.Value(u8) = .init(0),
    slots: [peer_slots]PeerSlot = [_]PeerSlot{.{}} ** peer_slots,

    pub fn admit(self: *PeerGate, fd: c_int) ?Ticket {
        if (comptime !supported) return .{};
        const key = peerKey(fd);
        self.acquire();
        defer self.releaseLock();
        var free: ?usize = null;
        for (&self.slots, 0..) |*s, i| {
            if (s.n > 0 and std.mem.eql(u8, &s.key, &key)) {
                if (s.n >= per_ip_cap) return null;
                s.n += 1;
                return .{ .slot = @intCast(i) };
            }
            if (s.n == 0 and free == null) free = i;
        }
        const i = free orelse return null;
        self.slots[i] = .{ .n = 1, .key = key };
        return .{ .slot = @intCast(i) };
    }

    pub fn release(self: *PeerGate, ticket: Ticket) void {
        if (comptime !supported) return;
        if (ticket.slot >= peer_slots) return;
        self.acquire();
        defer self.releaseLock();
        const s = &self.slots[ticket.slot];
        if (s.n > 0) s.n -= 1;
    }

    fn acquire(self: *PeerGate) void {
        while (self.held.cmpxchgWeak(0, 1, .acquire, .monotonic) != null)
            std.atomic.spinLoopHint();
    }

    fn releaseLock(self: *PeerGate) void {
        self.held.store(0, .release);
    }
};

fn peerKey(fd: c_int) [18]u8 {
    var key = [_]u8{0} ** 18;
    var storage: [128]u8 align(8) = [_]u8{0} ** 128;
    var len: std.posix.socklen_t = @intCast(storage.len);
    if (std.c.getpeername(fd, @ptrCast(&storage), &len) != 0 or len < 2) {
        key[0] = 0xff;
        return key;
    }
    const family = std.mem.readInt(u16, storage[0..2], builtin.cpu.arch.endian());
    if (family == 2 and len >= 8) {
        key[0] = 1;
        @memcpy(key[1..5], storage[4..8]);
    } else if (family == 10 and len >= 24) {
        key[0] = 2;
        @memcpy(key[1..17], storage[8..24]);
    } else key[0] = 0xff;
    return key;
}
