//! Scan / filter / aggregate / having / window / project / scalars / CASE / distinct / order / offset / limit.
//! JOIN is a hash join of two scans (INNER / LEFT / RIGHT / FULL). `COUNT(*)` after
//! JOIN counts key frequencies (no gathered match rows). Window: OVER + ROWS/RANGE + LAG/LEAD.
//! UNION is concatenated in the session so each arm can scan its own FROM.
//! Expr: arithmetic, col vs col, nested scalar calls (abs/round/cast/coalesce/lower/upper/length/trim/replace/substr/concat/left/right/date_trunc/extract/year/month/day/hour/ceil/greatest).
//! Aggregates: COUNT/SUM/AVG/MIN/MAX(DISTINCT col). GROUP BY may emit first-row exprs.

const std = @import("std");
const builtin = @import("builtin");
const parquet = @import("../formats/parquet_wrap.zig");
const avro = @import("../formats/avro_wrap.zig");
const native = @import("../formats/native.zig");
const sql = @import("../sql/parser.zig");
const batch_mod = @import("batch.zig");
const iceberg = @import("../table/iceberg.zig");
const vfs = @import("../vfs/source.zig");
const spill = @import("../vfs/spill.zig");
const aws = @import("../kernel/aws.zig");

const Batch = batch_mod.Batch;
const Column = batch_mod.Column;
const DataType = batch_mod.DataType;

pub const ScanStats = struct {
    files_opened: usize = 0,
    files_pruned: usize = 0,
    row_groups_pruned: usize = 0,
};

/// Bound for the statement currently running on this thread.
pub const CancelState = struct {
    flag: std.atomic.Value(u8) = .init(0),
    /// When non-zero, the Nth `checkCancel` of this statement sets the flag.
    after: u32 = 0,
    checks: std.atomic.Value(u32) = .init(0),
    /// Awake-clock nanoseconds. 0 means no deadline.
    deadline_ns: i128 = 0,
    io: std.Io = undefined,
    has_io: bool = false,
};

threadlocal var bound_cancel: ?*CancelState = null;
threadlocal var bound_quiet: bool = false;
threadlocal var cancel_tick: u32 = 0;
threadlocal var cancel_seen: bool = false;

pub fn bindCancel(state: ?*CancelState) void {
    bound_cancel = state;
    cancel_seen = false;
    if (state == null) bound_quiet = false;
}

pub fn checkCancel() !void {
    const st = bound_cancel orelse return;
    if (!bound_quiet) {
        const n = st.checks.fetchAdd(1, .monotonic) + 1;
        if (st.after != 0 and n >= st.after) st.flag.store(1, .release);
        if (st.deadline_ns != 0 and st.has_io) {
            const now = std.Io.Clock.Timestamp.now(st.io, .awake).raw.toNanoseconds();
            if (now >= st.deadline_ns) st.flag.store(1, .release);
        }
    }
    if (st.flag.load(.acquire) != 0) {
        cancel_seen = true;
        return error.QueryCanceled;
    }
}

fn pollCancel() !void {
    if (cancel_seen) return error.QueryCanceled;
    cancel_tick +%= 1;
    if (cancel_tick & 16383 != 0) return;
    try checkCancel();
}

pub fn execute(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
    right_files: ?[]const iceberg.DataFile,
) !Batch {
    if (query.isNoFrom()) {
        var batch = if (query.isLiteralOnly())
            try batchFromLiterals(allocator, query, 1)
        else
            try projectItems(allocator, .{ .columns = &.{}, .len = 1 }, query);
        if (query.offset != null or query.limit != null) {
            batch = try takeRange(allocator, batch, query.offset orelse 0, query.limit);
        }
        return batch;
    }
    if (query.having != null and !query.needsAgg()) return error.InvalidSyntax;
    if (query.join) |_| {
        const rf = right_files orelse return error.TableNotFound;
        return executeJoin(allocator, t, files, rf, query, stats);
    }
    return executeNoJoin(allocator, t, files, query, fallback_schema, stats);
}

fn topNShape(query: sql.Query) bool {
    if (query.where != null or query.distinct or query.needsAgg() or query.hasWindow()) return false;
    if (query.group_by.len != 0 or query.grouping_sets.len != 0 or query.order_by.len == 0) return false;
    if (query.limit == null or query.items.len == 0) return false;
    const keep = (query.offset orelse 0) +| query.limit.?;
    if (keep == 0 or keep > (1 << 20)) return false;
    for (query.items) |item| if (item != .column) return false;
    return true;
}

const TopKind = enum { int, float };

const TopSlot = struct {
    name: []const u8,
    out_name: []const u8,
    kind: TopKind,
    width: u8,
    out: DataType,
    date: bool,
    cols: []i32,
};

const TopRank = struct { file: u32, rg: i32, bound: u64 };

const TopRun = struct {
    kind: TopKind,
    desc: bool,
    slots: []u64,
    stride: usize,
    n: usize,
    keep: usize,
    lead: usize,
    order_slot: []usize,
    order_desc: []bool,
    kinds: []TopKind,
    widths: []u8,
};

fn topCell(kind: TopKind, raw: u64, other: u64) std.math.Order {
    return switch (kind) {
        .int => std.math.order(@as(i64, @bitCast(raw)), @as(i64, @bitCast(other))),
        .float => std.math.order(@as(f64, @bitCast(raw)), @as(f64, @bitCast(other))),
    };
}

fn scanTopN(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    stats: ?*ScanStats,
) !?Batch {
    if (!topNShape(query) or filesHaveDeletes(files) or files.len == 0) return null;
    const heap = std.heap.smp_allocator;
    const nfiles = files.len;
    var slots: std.ArrayList(TopSlot) = .empty;
    defer {
        for (slots.items) |s| {
            if (s.cols.len > 0) heap.free(s.cols);
            heap.free(s.name);
        }
        slots.deinit(heap);
    }
    var lead: usize = 0;
    var lead_desc = false;
    var planned = false;
    var ranks: std.ArrayList(TopRank) = .empty;
    defer ranks.deinit(heap);

    for (files, 0..) |file, fi| {
        if (file.format != .parquet or file.bytes != null or aws.isRemote(file.path)) return null;
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        if (!planned) {
            for (query.items) |item| {
                const cref = item.column;
                var col_i: i32 = 0;
                var found = false;
                while (col_i < reader.numColumns()) : (col_i += 1) {
                    const meta = reader.column(col_i) orelse continue;
                    if (!colSame(meta.name, cref.name)) continue;
                    const slot = try topSlot(heap, reader, col_i, meta, cref, nfiles) orelse return null;
                    try slots.append(heap, slot);
                    found = true;
                    break;
                }
                if (!found) return null;
            }
            for (query.order_by) |ob| {
                var hit: ?usize = null;
                for (slots.items, 0..) |s, si| {
                    if (!colSame(s.name, ob.column) and !colSame(s.out_name, ob.column)) continue;
                    if (hit != null) return null;
                    hit = si;
                }
                if (hit == null) {
                    var col_i: i32 = 0;
                    var found = false;
                    while (col_i < reader.numColumns()) : (col_i += 1) {
                        const meta = reader.column(col_i) orelse continue;
                        if (!colSame(meta.name, ob.column)) continue;
                        const cref = sql.ColumnRef{ .name = ob.column, .alias = null };
                        const slot = try topSlot(heap, reader, col_i, meta, cref, nfiles) orelse return null;
                        try slots.append(heap, slot);
                        hit = slots.items.len - 1;
                        found = true;
                        break;
                    }
                    if (!found) return null;
                }
            }
            const lead_name = query.order_by[0].column;
            var found_lead = false;
            for (slots.items, 0..) |s, si| {
                if (!colSame(s.name, lead_name) and !colSame(s.out_name, lead_name)) continue;
                lead = si;
                lead_desc = query.order_by[0].desc;
                found_lead = true;
                break;
            }
            if (!found_lead) return null;
            planned = true;
        }
        for (slots.items, 0..) |*s, si| {
            var col_i: i32 = 0;
            var found = false;
            while (col_i < reader.numColumns()) : (col_i += 1) {
                const meta = reader.column(col_i) orelse continue;
                if (!colSame(meta.name, s.name)) continue;
                const width: u8 = switch (meta.physical_type) {
                    .int32, .float => 4,
                    .int64, .double => 8,
                    else => return null,
                };
                const kind: TopKind = if (meta.physical_type == .float or meta.physical_type == .double) .float else .int;
                if (kind != s.kind or width != s.width) return null;
                if (!columnAllPresent(reader, col_i)) return null;
                s.cols[fi] = col_i;
                found = true;
                if (si == lead) {
                    var rg: i32 = 0;
                    const nrg = reader.numRowGroups();
                    while (rg < nrg) : (rg += 1) {
                        const b = reader.columnBounds(rg, col_i) catch return null;
                        if (b.num_values <= 0) continue;
                        if (b.has_min_max == 0 or b.min_exact == 0 or b.max_exact == 0) return null;
                        const raw = if (lead_desc) b.maxBytes() else b.minBytes();
                        const bound = readTopBits(raw, s.kind, s.width) orelse return null;
                        try ranks.append(heap, .{ .file = @intCast(fi), .rg = rg, .bound = bound });
                    }
                }
                break;
            }
            if (!found) return null;
        }
    }
    if (!planned) return null;

    const keep: usize = @intCast((query.offset orelse 0) +| query.limit.?);
    const stride = slots.items.len;
    const store = try heap.alloc(u64, keep * stride);
    defer heap.free(store);
    @memset(store, 0);
    var order_slot = try heap.alloc(usize, query.order_by.len);
    defer heap.free(order_slot);
    var order_desc = try heap.alloc(bool, query.order_by.len);
    defer heap.free(order_desc);
    for (query.order_by, 0..) |ob, oi| {
        order_desc[oi] = ob.desc;
        var hit = false;
        for (slots.items, 0..) |s, si| {
            if (!colSame(s.name, ob.column) and !colSame(s.out_name, ob.column)) continue;
            order_slot[oi] = si;
            hit = true;
            break;
        }
        if (!hit) return null;
    }
    const kinds = try heap.alloc(TopKind, stride);
    defer heap.free(kinds);
    const widths = try heap.alloc(u8, stride);
    defer heap.free(widths);
    for (slots.items, kinds, widths) |s, *k, *w| {
        k.* = s.kind;
        w.* = s.width;
    }

    var run = TopRun{
        .kind = slots.items[lead].kind,
        .desc = lead_desc,
        .slots = store,
        .stride = stride,
        .n = 0,
        .keep = keep,
        .lead = lead,
        .order_slot = order_slot,
        .order_desc = order_desc,
        .kinds = kinds,
        .widths = widths,
    };

    std.mem.sort(TopRank, ranks.items, run, topRankBefore);
    var opened = false;
    var reader: parquet.Reader = undefined;
    var open_file: u32 = 0;
    defer if (opened) reader.close();
    var ri: usize = 0;
    while (ri < ranks.items.len) : (ri += 1) {
        const rank = ranks.items[ri];
        if (run.n == run.keep and topBoundLoses(run, rank.bound)) {
            if (stats) |s| s.row_groups_pruned += ranks.items.len - ri;
            break;
        }
        if (!opened or open_file != rank.file) {
            if (opened) reader.close();
            reader = try parquet.openLocation(allocator, t, files[rank.file].path);
            opened = true;
            open_file = rank.file;
            if (stats) |s| s.files_opened += 1;
        }
        const ids = try heap.alloc(i32, stride);
        defer heap.free(ids);
        for (slots.items, 0..) |s, si| ids[si] = s.cols[rank.file];
        if (!try absorbTopGroup(&run, reader, ids, rank.rg)) return null;
    }
    return try finishTop(allocator, query, slots.items, &run);
}

fn topSlot(
    heap: std.mem.Allocator,
    reader: parquet.Reader,
    col_i: i32,
    meta: parquet.Column,
    cref: sql.ColumnRef,
    nfiles: usize,
) !?TopSlot {
    if (reader.columnRepLevel(col_i) != 0) return null;
    const logical = parquet.columnLogical(reader, col_i);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);
    if (lid == .decimal or lid == .timestamp or lid == .uuid) return null;
    const width: u8 = switch (meta.physical_type) {
        .int32, .float => 4,
        .int64, .double => 8,
        else => return null,
    };
    const kind: TopKind = if (meta.physical_type == .float or meta.physical_type == .double) .float else .int;
    const out: DataType = switch (meta.physical_type) {
        .int32 => .int32,
        .int64 => .int64,
        .float => .float32,
        .double => .float64,
        else => return null,
    };
    const cols = try heap.alloc(i32, nfiles);
    @memset(cols, -1);
    cols[0] = col_i;
    return .{
        .name = try heap.dupe(u8, meta.name),
        .out_name = cref.alias orelse cref.name,
        .kind = kind,
        .width = width,
        .out = out,
        .date = lid == .date,
        .cols = cols,
    };
}

fn readTopBits(bytes: []const u8, kind: TopKind, width: u8) ?u64 {
    if (kind == .int and width == 4 and bytes.len >= 4) {
        return @bitCast(@as(i64, std.mem.readInt(i32, bytes[0..4], .little)));
    }
    if (kind == .int and width == 8 and bytes.len >= 8) {
        return std.mem.readInt(u64, bytes[0..8], .little);
    }
    if (kind == .float and width == 4 and bytes.len >= 4) {
        const f: f64 = @as(f32, @bitCast(std.mem.readInt(u32, bytes[0..4], .little)));
        return @bitCast(f);
    }
    if (kind == .float and width == 8 and bytes.len >= 8) {
        return std.mem.readInt(u64, bytes[0..8], .little);
    }
    return null;
}

fn topRankBefore(run: TopRun, a: TopRank, b: TopRank) bool {
    const ord = topCell(run.kind, a.bound, b.bound);
    if (ord == .eq) return false;
    if (run.desc) return ord == .gt;
    return ord == .lt;
}

fn topBoundLoses(run: TopRun, bound: u64) bool {
    const worst = run.slots[run.lead];
    const ord = topCell(run.kind, bound, worst);
    if (run.desc) return ord == .lt;
    return ord == .gt;
}

fn topRowBefore(run: TopRun, a: usize, b: usize) bool {
    const as = a * run.stride;
    const bs = b * run.stride;
    for (run.order_slot, run.order_desc) |slot, desc| {
        const ord = topCell(run.kinds[slot], run.slots[as + slot], run.slots[bs + slot]);
        if (ord == .eq) continue;
        if (desc) return ord == .gt;
        return ord == .lt;
    }
    return false;
}

fn topCandBeforeRun(run: TopRun, cand: []const u64, row: usize) bool {
    const base = row * run.stride;
    for (run.order_slot, run.order_desc) |slot, desc| {
        const ord = topCell(run.kinds[slot], cand[slot], run.slots[base + slot]);
        if (ord == .eq) continue;
        if (desc) return ord == .gt;
        return ord == .lt;
    }
    return false;
}

fn topSiftUp(run: TopRun, start: usize) void {
    var i = start;
    while (i > 0) {
        const parent = (i - 1) / 2;
        if (!topRowBefore(run, parent, i)) break;
        var c: usize = 0;
        while (c < run.stride) : (c += 1) {
            std.mem.swap(u64, &run.slots[parent * run.stride + c], &run.slots[i * run.stride + c]);
        }
        i = parent;
    }
}

fn topSiftDown(run: TopRun, start: usize) void {
    var i = start;
    while (true) {
        var worst = i;
        const left = i * 2 + 1;
        const right = left + 1;
        if (left < run.n and topRowBefore(run, worst, left)) worst = left;
        if (right < run.n and topRowBefore(run, worst, right)) worst = right;
        if (worst == i) break;
        var c: usize = 0;
        while (c < run.stride) : (c += 1) {
            std.mem.swap(u64, &run.slots[worst * run.stride + c], &run.slots[i * run.stride + c]);
        }
        i = worst;
    }
}

fn offerTop(run: *TopRun, cand: []const u64) void {
    if (run.n < run.keep) {
        const base = run.n * run.stride;
        @memcpy(run.slots[base..][0..run.stride], cand);
        run.n += 1;
        topSiftUp(run.*, run.n - 1);
        return;
    }
    if (!topCandBeforeRun(run.*, cand, 0)) return;
    @memcpy(run.slots[0..run.stride], cand);
    topSiftDown(run.*, 0);
}

fn absorbTopGroup(run: *TopRun, reader: parquet.Reader, ids: []const i32, rg: i32) !bool {
    var none: [0]u8 = .{};
    var slice = RgSlice{ .lo = rg, .hi = rg + 1, .where = null, .stats = null, .seen = &none };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(ids, 262144, &hook, false, true, false);
    defer br.close();
    const cand = try std.heap.smp_allocator.alloc(u64, run.stride);
    defer std.heap.smp_allocator.free(cand);
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        const n0 = rb.numRows();
        const kn: usize = @intCast(n0);
        var cols_ptr: [16][*]const u8 = undefined;
        var cols_null: [16]?[*]const u8 = undefined;
        if (run.stride > cols_ptr.len) return false;
        var si: usize = 0;
        while (si < run.stride) : (si += 1) {
            const vals = try rb.columnValues(@intCast(si));
            if (@as(usize, @intCast(@max(vals.n, 0))) != kn) return error.ParquetOpenFailed;
            if (vals.nulls != null and bitmapHasNull(vals.nulls, kn)) return false;
            cols_ptr[si] = vals.ptr;
            cols_null[si] = vals.nulls;
        }
        var row: usize = 0;
        while (row < kn) : (row += 1) {
            if ((row & 8191) == 0) try pollCancel();
            var s: usize = 0;
            while (s < run.stride) : (s += 1) {
                cand[s] = readRowBits(cols_ptr[s], row, run.kinds[s], run.widths[s]);
            }
            offerTop(run, cand);
        }
    }
    return true;
}

fn readRowBits(ptr: [*]const u8, row: usize, kind: TopKind, width: u8) u64 {
    const off = row * width;
    if (kind == .int and width == 4) {
        return @bitCast(@as(i64, std.mem.readInt(i32, ptr[off..][0..4], .little)));
    }
    if (kind == .float and width == 4) {
        const f: f64 = @as(f32, @bitCast(std.mem.readInt(u32, ptr[off..][0..4], .little)));
        return @bitCast(f);
    }
    return std.mem.readInt(u64, ptr[off..][0..8], .little);
}

fn finishTop(allocator: std.mem.Allocator, query: sql.Query, slots: []const TopSlot, run: *TopRun) !Batch {
    const nout = query.items.len;
    const idx = try allocator.alloc(usize, run.n);
    defer allocator.free(idx);
    for (idx, 0..) |*slot, i| slot.* = i;
    std.mem.sort(usize, idx, run.*, topRowBefore);
    const off_u = query.offset orelse 0;
    const start: usize = if (off_u >= run.n) run.n else @intCast(off_u);
    const want: usize = @intCast(@min(query.limit.?, @as(u64, run.n - start)));
    const cols = try allocator.alloc(Column, nout);
    var oi: usize = 0;
    while (oi < nout) : (oi += 1) {
        const slot = slots[oi];
        const name = try allocator.dupe(u8, slot.out_name);
        var col = Column{ .name = name, .data_type = slot.out, .len = want, .logical_date = slot.date };
        switch (slot.out) {
            .int32 => {
                const vals = try allocator.alloc(i32, want);
                var j: usize = 0;
                while (j < want) : (j += 1) {
                    const bits = run.slots[idx[start + j] * run.stride + oi];
                    vals[j] = @intCast(@as(i64, @bitCast(bits)));
                }
                col.i32s = vals;
            },
            .int64 => {
                const vals = try allocator.alloc(i64, want);
                var j: usize = 0;
                while (j < want) : (j += 1) {
                    vals[j] = @bitCast(run.slots[idx[start + j] * run.stride + oi]);
                }
                col.i64s = vals;
            },
            .float32 => {
                const vals = try allocator.alloc(f32, want);
                var j: usize = 0;
                while (j < want) : (j += 1) {
                    const f: f64 = @bitCast(run.slots[idx[start + j] * run.stride + oi]);
                    vals[j] = @floatCast(f);
                }
                col.f32s = vals;
            },
            .float64 => {
                const vals = try allocator.alloc(f64, want);
                var j: usize = 0;
                while (j < want) : (j += 1) {
                    vals[j] = @bitCast(run.slots[idx[start + j] * run.stride + oi]);
                }
                col.f64s = vals;
            },
            else => return error.TypeMismatch,
        }
        cols[oi] = col;
    }
    return .{ .columns = cols, .len = want };
}

fn executeNoJoin(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
) !Batch {
    if (files.len == 0) {
        const fields = fallback_schema orelse return error.TableNotFound;
        return executeOnBatch(allocator, try emptyFromSchema(allocator, fields), query);
    }
    if (try scanTopN(allocator, t, files, query, stats)) |batch| return batch;

    if (canStreamQuery(query) and filesAreStreamable(files) and !filesHaveDeletes(files)) {
        return executeStream(allocator, t, files, query, fallback_schema, stats);
    }
    if (filesAreStreamable(files) and !filesHaveDeletes(files) and
        (!query.hasWindow() or (query.order_by.len > 0 and !query.needsAgg())))
    {
        return executeCapped(allocator, t, files, query, fallback_schema, stats);
    }

    var parts: std.ArrayList(Batch) = .empty;
    const wanted = try wantedForScan(allocator, query, files);
    if (try parallelFinish(allocator, t, files, query, wanted, fallback_schema, stats, &parts)) {
        if (parts.items.len == 0) {
            if (fallback_schema) |fields| return emptyFromSchema(allocator, fields);
            return .{ .columns = &.{}, .len = 0 };
        }
        const scanned = if (parts.items.len == 1)
            parts.items[0]
        else
            try concatBatches(allocator, parts.items);
        return applyTail(allocator, scanned, query, .{});
    }
    for (files) |file| {
        try checkCancel();
        if (query.where) |expr| {
            if (iceberg.canSkipFile(file, expr)) {
                if (stats) |s| s.files_pruned += 1;
                continue;
            }
        }
        if (stats) |s| s.files_opened += 1;
        const scanned_file = switch (file.format) {
            .parquet => try scanParquet(allocator, t, file, wanted, query.where, stats),
            .avro => try scanAvro(allocator, t, file),
            .glacier => try scanNativeAll(allocator, t, file, wanted, query.where),
        };
        try parts.append(allocator, try finishScan(allocator, scanned_file, file, fallback_schema, wanted));
    }

    if (parts.items.len == 0) {
        if (fallback_schema) |fields| return emptyFromSchema(allocator, fields);
        return .{ .columns = &.{}, .len = 0 };
    }
    const scanned = if (parts.items.len == 1)
        parts.items[0]
    else
        try concatBatches(allocator, parts.items);
    return applyTail(allocator, scanned, query, .{});
}

fn filesHaveDeletes(files: []const iceberg.DataFile) bool {
    for (files) |f| {
        if (f.deleted_pos.len > 0 or f.eq_deletes.len > 0) return true;
    }
    return false;
}

/// 1 when the column has a null, 0 when every row group says it has none.
/// Null when a group does not publish a null count, so the caller keeps the slow plan.
pub fn nullGroupExtra(t: vfs.Transport, files: []const iceberg.DataFile, column: []const u8) !?u64 {
    if (filesHaveDeletes(files)) return null;
    var extra: u64 = 0;
    for (files) |file| {
        if (file.format != .parquet or file.bytes != null) return null;
        const remote = aws.isRemote(file.path);
        var owned: ?parquet.Reader = null;
        defer if (owned) |*r| r.close();
        var lease: ?parquet.MetaLease = null;
        defer if (lease) |*held| held.release();
        const reader: parquet.Reader = if (remote) blk: {
            owned = try parquet.openLocation(t.allocator, t, file.path);
            break :blk owned.?;
        } else blk: {
            lease = try parquet.leaseLocalMeta(t.io, file.path);
            break :blk lease.?.reader;
        };
        const col = findFileCol(reader, column) orelse return null;
        if (reader.columnRepLevel(col) != 0) return null;
        var rg: i32 = 0;
        const nrg = reader.numRowGroups();
        while (rg < nrg) : (rg += 1) {
            const b = reader.columnBounds(rg, col) catch return null;
            if (b.num_values < 0) return null;
            if (b.num_values == 0) continue;
            if (b.has_null_count == 0 or b.null_count < 0) return null;
            if (b.null_count > 0) extra = 1;
        }
    }
    return extra;
}

/// True when every exact minimum is >= 0. Null when a group hides its minimum,
/// so a running sum may peak before the end.
pub fn columnNonNegative(t: vfs.Transport, files: []const iceberg.DataFile, column: []const u8) !?bool {
    if (filesHaveDeletes(files)) return null;
    for (files) |file| {
        if (file.format != .parquet or file.bytes != null) return null;
        const remote = aws.isRemote(file.path);
        var owned: ?parquet.Reader = null;
        defer if (owned) |*r| r.close();
        var lease: ?parquet.MetaLease = null;
        defer if (lease) |*held| held.release();
        const reader: parquet.Reader = if (remote) blk: {
            owned = try parquet.openLocation(t.allocator, t, file.path);
            break :blk owned.?;
        } else blk: {
            lease = try parquet.leaseLocalMeta(t.io, file.path);
            break :blk lease.?.reader;
        };
        const col = findFileCol(reader, column) orelse return null;
        if (reader.columnRepLevel(col) != 0) return null;
        const meta = reader.column(col) orelse return null;
        const lid: parquet.LogicalId = @enumFromInt(parquet.columnLogical(reader, col).id);
        if (lid == .timestamp or lid == .uuid) return null;
        switch (meta.physical_type) {
            .int32, .int64, .float, .double => {},
            else => return null,
        }
        var rg: i32 = 0;
        const nrg = reader.numRowGroups();
        while (rg < nrg) : (rg += 1) {
            const b = reader.columnBounds(rg, col) catch return null;
            if (b.num_values <= 0) continue;
            const all_null = b.has_null_count != 0 and b.null_count == b.num_values;
            if (all_null) continue;
            if (b.has_min_max == 0 or b.min_exact == 0) return null;
            const negative = switch (meta.physical_type) {
                .float, .double => blk: {
                    const v = statF64(b.minBytes(), meta.physical_type) orelse return null;
                    if (!std.math.isFinite(v)) return null;
                    break :blk v < 0;
                },
                else => blk: {
                    const v = statI128(b.minBytes(), meta.physical_type) orelse return null;
                    break :blk v < 0;
                },
            };
            if (negative) return false;
        }
    }
    return true;
}

fn filesHaveEqDeletes(files: []const iceberg.DataFile) bool {
    for (files) |f| {
        if (f.eq_deletes.len > 0) return true;
    }
    return false;
}

/// Equality deletes need the matching columns even when the query is COUNT(*).
fn wantedForScan(
    allocator: std.mem.Allocator,
    query: sql.Query,
    files: []const iceberg.DataFile,
) !?[]const []const u8 {
    const wanted = try collectScanColumns(allocator, query);
    if (!filesHaveEqDeletes(files)) return wanted;
    if (wanted == null) return null;
    if (wanted.?.len == 0) return null;
    var names: std.ArrayList([]const u8) = .empty;
    try names.appendSlice(allocator, wanted.?);
    for (files) |f| {
        for (f.eq_deletes) |eq| {
            for (eq.cols) |c| try addScanName(&names, allocator, c.name);
        }
    }
    return names.items;
}

fn finishScan(
    allocator: std.mem.Allocator,
    batch: Batch,
    file: iceberg.DataFile,
    schema: ?[]const iceberg.SchemaField,
    wanted: ?[]const []const u8,
) !Batch {
    var out = try applyDeletes(allocator, batch, file);
    if (schema) |fields| out = try alignToSchema(allocator, out, fields, wanted);
    return out;
}

fn applyDeletes(allocator: std.mem.Allocator, input: Batch, file: iceberg.DataFile) !Batch {
    if (file.deleted_pos.len == 0 and file.eq_deletes.len == 0) return input;
    const keep = try allocator.alloc(bool, input.len);
    @memset(keep, true);
    for (file.deleted_pos) |p| {
        if (p < input.len) keep[@intCast(p)] = false;
    }
    if (file.eq_deletes.len > 0) {
        var row: usize = 0;
        while (row < input.len) : (row += 1) {
            if (!keep[row]) continue;
            for (file.eq_deletes) |eq| {
                if (rowMatchesEq(input, row, eq)) {
                    keep[row] = false;
                    break;
                }
            }
        }
    }
    var n_keep: usize = 0;
    for (keep) |k| {
        if (k) n_keep += 1;
    }
    if (n_keep == input.len) return input;
    const columns = try allocator.alloc(Column, input.columns.len);
    for (input.columns, 0..) |src, ci| {
        columns[ci] = try compactColumn(allocator, src, keep, n_keep);
    }
    return .{ .columns = columns, .len = n_keep };
}

fn rowMatchesEq(input: Batch, row: usize, eq: iceberg.EqDelete) bool {
    if (eq.len == 0 or eq.cols.len == 0) return false;
    var ei: usize = 0;
    while (ei < eq.len) : (ei += 1) {
        var ok = true;
        for (eq.cols) |ecol| {
            const idx = input.lookup(ecol.name) catch {
                ok = false;
                break;
            };
            const col = input.columns[idx];
            if (col.isNull(row)) {
                ok = false;
                break;
            }
            if (ecol.i64s.len > ei) {
                const got: i64 = switch (col.data_type) {
                    .int32 => col.i32s[row],
                    .int64, .timestamp, .timestamptz => col.i64s[row],
                    else => {
                        ok = false;
                        break;
                    },
                };
                if (got != ecol.i64s[ei]) {
                    ok = false;
                    break;
                }
            } else if (ecol.strs.len > ei) {
                if (col.data_type != .utf8 or !std.mem.eql(u8, col.strAt(row), ecol.strs[ei])) {
                    ok = false;
                    break;
                }
            } else {
                ok = false;
                break;
            }
        }
        if (ok) return true;
    }
    return false;
}

fn alignToSchema(
    allocator: std.mem.Allocator,
    input: Batch,
    fields: []const iceberg.SchemaField,
    wanted: ?[]const []const u8,
) !Batch {
    if (fields.len == 0) return input;
    const use = if (wanted) |names| blk: {
        if (names.len == 0) return input;
        var picked: std.ArrayList(iceberg.SchemaField) = .empty;
        for (fields) |f| {
            for (names) |n| {
                if (std.ascii.eqlIgnoreCase(f.name, n)) {
                    try picked.append(allocator, f);
                    break;
                }
            }
        }
        if (picked.items.len == 0) return input;
        break :blk picked.items;
    } else fields;
    const columns = try allocator.alloc(Column, use.len);
    for (use, 0..) |f, i| {
        const want = try icebergType(f);
        if (input.columnIndex(f.name)) |idx| {
            columns[i] = try promoteColumn(allocator, input.columns[idx], want);
            columns[i].name = f.name;
        } else {
            if (f.required) return error.ColumnNotFound;
            columns[i] = try nullColumn(allocator, f.name, want, input.len, f);
        }
    }
    return .{ .columns = columns, .len = input.len };
}

fn nullColumn(
    allocator: std.mem.Allocator,
    name: []const u8,
    dt: DataType,
    n: usize,
    f: iceberg.SchemaField,
) !Column {
    var col: Column = .{
        .name = name,
        .data_type = dt,
        .len = n,
        .decimal_precision = f.decimal_precision,
        .decimal_scale = f.decimal_scale,
    };
    try allocTyped(allocator, &col, n);
    if (dt == .utf8) {
        col.utf8.offsets = try allocator.alloc(u32, n + 1);
        @memset(col.utf8.offsets, 0);
        col.utf8.bytes = &.{};
    }
    if (n > 0) {
        col.valid = try allocator.alloc(u8, n);
        @memset(col.valid, 0);
    }
    return col;
}

fn promoteColumn(allocator: std.mem.Allocator, src: Column, want: DataType) !Column {
    if (src.data_type == want) return src;
    if (src.data_type == .int32 and want == .int64) {
        const i64s = try allocator.alloc(i64, src.len);
        for (src.i32s, 0..) |v, i| i64s[i] = v;
        var dst = src;
        dst.data_type = .int64;
        dst.i64s = i64s;
        dst.i32s = &.{};
        dst.valid = try dupeValid(allocator, src);
        return dst;
    }
    if (src.data_type == .float32 and want == .float64) {
        const f64s = try allocator.alloc(f64, src.len);
        for (src.f32s, 0..) |v, i| f64s[i] = v;
        var dst = src;
        dst.data_type = .float64;
        dst.f64s = f64s;
        dst.f32s = &.{};
        dst.valid = try dupeValid(allocator, src);
        return dst;
    }
    if ((src.data_type == .int32 or src.data_type == .int64) and want == .float64) {
        const f64s = try allocator.alloc(f64, src.len);
        var i: usize = 0;
        while (i < src.len) : (i += 1) {
            const v: i64 = if (src.data_type == .int32) src.i32s[i] else src.i64s[i];
            f64s[i] = @floatFromInt(v);
        }
        var dst = src;
        dst.data_type = .float64;
        dst.f64s = f64s;
        dst.valid = try dupeValid(allocator, src);
        return dst;
    }
    return error.TypeMismatch;
}

fn scanAllQuery(from: []const u8) sql.Query {
    return .{
        .items = &.{.star},
        .from = from,
        .where = null,
        .group_by = &.{},
        .having = null,
        .order_by = &.{},
        .distinct = false,
        .limit = null,
        .offset = null,
    };
}

fn tableQual(from: []const u8, alias: ?[]const u8, fallback: []const u8) []const u8 {
    if (alias) |a| {
        if (a.len > 0) return a;
    }
    const trimmed = std.mem.trimEnd(u8, from, "/");
    const stem = std.fs.path.stem(trimmed);
    if (stem.len > 0) return stem;
    return fallback;
}

fn executeJoin(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    left_files: []const iceberg.DataFile,
    right_files: []const iceberg.DataFile,
    query: sql.Query,
    stats: ?*ScanStats,
) !Batch {
    if (query.join == null) return error.InvalidSyntax;
    if (left_files.len == 0 or right_files.len == 0) return error.TableNotFound;

    const left = try executeNoJoin(allocator, t, left_files, scanAllQuery(query.from), null, stats);
    const right = try executeNoJoin(allocator, t, right_files, scanAllQuery(query.join.?.table), null, stats);
    return joinAndTail(allocator, left, right, query);
}

pub fn joinAndTail(allocator: std.mem.Allocator, left: Batch, right: Batch, query: sql.Query) !Batch {
    const j = query.join orelse return error.InvalidSyntax;
    const lq = tableQual(query.from, query.from_alias, "left");
    const rq = tableQual(j.table, j.alias, "right");
    if (std.ascii.eqlIgnoreCase(lq, rq)) return error.InvalidSyntax;
    const shared = if (j.natural) try naturalNames(allocator, left, right) else j.using;
    const eqs = if (shared.len > 0) try usingEqs(allocator, lq, rq, shared) else j.eqs;
    const keys: JoinKeys = if (eqs.len == 0)
        .{ .left = &.{}, .right = &.{} }
    else
        try resolveJoinKeys(allocator, left, right, lq, rq, eqs);
    if (isJoinCountStar(query)) {
        const n = try hashJoinCount(allocator, left, right, keys.left, keys.right, j.kind);
        const counted = try countStarBatch(allocator, n, query);
        return applyTail(allocator, counted, query, .{ .agg_done = true });
    }
    const joined = try hashJoin(allocator, left, right, keys.left, keys.right, lq, rq, j.kind);
    const shaped = if (shared.len == 0) joined else try shapeUsing(allocator, joined, lq, rq, shared);
    return applyTail(allocator, shaped, query, .{});
}

fn naturalNames(allocator: std.mem.Allocator, left: Batch, right: Batch) ![]const []const u8 {
    var names: std.ArrayList([]const u8) = .empty;
    errdefer names.deinit(allocator);
    for (left.columns) |col| {
        const tail = columnTail(col.name);
        var hit = false;
        for (right.columns) |other| {
            if (std.ascii.eqlIgnoreCase(columnTail(other.name), tail)) hit = true;
        }
        if (!hit) continue;
        var seen = false;
        for (names.items) |prev| {
            if (std.ascii.eqlIgnoreCase(prev, tail)) seen = true;
        }
        if (!seen) try names.append(allocator, tail);
    }
    return names.toOwnedSlice(allocator);
}

fn usingEqs(
    allocator: std.mem.Allocator,
    lq: []const u8,
    rq: []const u8,
    names: []const []const u8,
) ![]const sql.JoinEq {
    const eqs = try allocator.alloc(sql.JoinEq, names.len);
    for (names, 0..) |name, i| {
        eqs[i] = .{
            .left = .{ .qualifier = lq, .name = name },
            .right = .{ .qualifier = rq, .name = name },
        };
    }
    return eqs;
}

fn shapeUsing(
    allocator: std.mem.Allocator,
    joined: Batch,
    lq: []const u8,
    rq: []const u8,
    names: []const []const u8,
) !Batch {
    var n_keep: usize = names.len;
    for (joined.columns) |col| {
        if (qualMatches(col.name, lq) or qualMatches(col.name, rq)) {
            if (!listedName(columnTail(col.name), names)) n_keep += 1;
        }
    }
    const columns = try allocator.alloc(Column, n_keep);
    var i: usize = 0;
    for (names) |name| {
        const li = try qualIndex(joined, lq, name);
        const ri = try qualIndex(joined, rq, name);
        columns[i] = try coalesceColumns(allocator, joined.columns[li], joined.columns[ri], columnTail(joined.columns[li].name));
        i += 1;
    }
    for (joined.columns) |col| {
        if (!qualMatches(col.name, lq)) continue;
        if (listedName(columnTail(col.name), names)) continue;
        columns[i] = col;
        i += 1;
    }
    for (joined.columns) |col| {
        if (!qualMatches(col.name, rq)) continue;
        if (listedName(columnTail(col.name), names)) continue;
        columns[i] = col;
        i += 1;
    }
    return .{ .columns = columns, .len = joined.len };
}

fn qualMatches(name: []const u8, qual: []const u8) bool {
    const dot = std.mem.lastIndexOfScalar(u8, name, '.') orelse return false;
    return std.ascii.eqlIgnoreCase(name[0..dot], qual);
}

fn columnTail(name: []const u8) []const u8 {
    const dot = std.mem.lastIndexOfScalar(u8, name, '.') orelse return name;
    return name[dot + 1 ..];
}

fn listedName(name: []const u8, names: []const []const u8) bool {
    for (names) |n| {
        if (std.ascii.eqlIgnoreCase(n, name)) return true;
    }
    return false;
}

fn qualIndex(batch: Batch, qual: []const u8, name: []const u8) !usize {
    for (batch.columns, 0..) |col, i| {
        if (!qualMatches(col.name, qual)) continue;
        if (std.ascii.eqlIgnoreCase(columnTail(col.name), name)) return i;
    }
    return error.ColumnNotFound;
}

fn coalesceColumns(allocator: std.mem.Allocator, left: Column, right: Column, name: []const u8) !Column {
    if (left.data_type != right.data_type or left.len != right.len) return error.TypeMismatch;
    var dst: Column = .{
        .name = name,
        .data_type = left.data_type,
        .len = left.len,
        .decimal_precision = left.decimal_precision,
        .decimal_scale = left.decimal_scale,
        .logical_date = left.logical_date or right.logical_date,
    };
    const picks = try allocator.alloc(CoalescePick, left.len);
    defer allocator.free(picks);
    var any_null = false;
    for (picks, 0..) |*p, i| {
        const ln = left.isNull(i);
        const rn = right.isNull(i);
        if (ln and rn) {
            p.* = .none;
            any_null = true;
        } else if (ln) {
            p.* = .other;
        } else {
            p.* = .src;
        }
    }
    if (left.data_type == .utf8) {
        dst.utf8 = try coalesceUtf8(allocator, left, right, null, picks);
    } else {
        try allocTyped(allocator, &dst, left.len);
        for (picks, 0..) |p, i| switch (p) {
            .src => copyTypedCell(&dst, i, left, i),
            .other => copyTypedCell(&dst, i, right, i),
            .none, .lit => {},
        };
    }
    if (any_null) {
        dst.valid = try allocator.alloc(u8, left.len);
        for (picks, 0..) |p, i| dst.valid[i] = if (p == .none) 0 else 1;
    }
    return dst;
}

pub fn executeOnBatch(allocator: std.mem.Allocator, input: Batch, query: sql.Query) !Batch {
    if (query.having != null and !query.needsAgg()) return error.InvalidSyntax;
    return applyTail(allocator, input, query, .{});
}

pub fn rowMatches(allocator: std.mem.Allocator, input: Batch, row: usize, expr: *const sql.BoolExpr, query: ?sql.Query) !bool {
    return evalBool(allocator, input, row, expr, query);
}

pub fn takeRows(allocator: std.mem.Allocator, input: Batch, keep: []const bool) !Batch {
    var n_keep: usize = 0;
    for (keep) |k| if (k) {
        n_keep += 1;
    };
    if (n_keep == input.len) return input;
    const columns = try allocator.alloc(Column, input.columns.len);
    for (input.columns, 0..) |src, ci| {
        columns[ci] = try compactColumn(allocator, src, keep, n_keep);
    }
    return .{ .columns = columns, .len = n_keep };
}

const JoinKeys = struct { left: []const usize, right: []const usize };

fn resolveJoinKeys(
    allocator: std.mem.Allocator,
    left: Batch,
    right: Batch,
    lq: []const u8,
    rq: []const u8,
    eqs: []const sql.JoinEq,
) !JoinKeys {
    if (eqs.len == 0) return error.InvalidSyntax;
    const l_idxs = try allocator.alloc(usize, eqs.len);
    const r_idxs = try allocator.alloc(usize, eqs.len);
    for (eqs, 0..) |eq, i| {
        const l_side = try bindJoinName(eq.left, left, right, lq, rq);
        const r_side = try bindJoinName(eq.right, left, right, lq, rq);
        if (l_side.side == r_side.side) return error.InvalidSyntax;
        if (l_side.side == .left) {
            l_idxs[i] = l_side.idx;
            r_idxs[i] = r_side.idx;
        } else {
            l_idxs[i] = r_side.idx;
            r_idxs[i] = l_side.idx;
        }
        if (left.columns[l_idxs[i]].data_type != right.columns[r_idxs[i]].data_type)
            return error.TypeMismatch;
    }
    return .{ .left = l_idxs, .right = r_idxs };
}

const JoinSide = enum { left, right };
const BoundName = struct { side: JoinSide, idx: usize };

fn bindJoinName(
    q: sql.QualName,
    left: Batch,
    right: Batch,
    lq: []const u8,
    rq: []const u8,
) !BoundName {
    if (q.qualifier) |qual| {
        if (std.ascii.eqlIgnoreCase(qual, lq)) {
            const idx = left.columnIndex(q.name) orelse return error.ColumnNotFound;
            return .{ .side = .left, .idx = idx };
        }
        if (std.ascii.eqlIgnoreCase(qual, rq)) {
            const idx = right.columnIndex(q.name) orelse return error.ColumnNotFound;
            return .{ .side = .right, .idx = idx };
        }
        return error.ColumnNotFound;
    }
    const li = left.columnIndex(q.name);
    const ri = right.columnIndex(q.name);
    if (li != null and ri != null) return error.AmbiguousColumn;
    if (li) |idx| return .{ .side = .left, .idx = idx };
    if (ri) |idx| return .{ .side = .right, .idx = idx };
    return error.ColumnNotFound;
}

fn qualifyBatch(allocator: std.mem.Allocator, batch: Batch, qual: []const u8) !Batch {
    const columns = try allocator.alloc(Column, batch.columns.len);
    for (batch.columns, columns) |src, *dst| {
        dst.* = src;
        dst.name = try std.fmt.allocPrint(allocator, "{s}.{s}", .{ qual, src.name });
    }
    return .{ .columns = columns, .len = batch.len };
}

fn hconcat(allocator: std.mem.Allocator, left: Batch, right: Batch) !Batch {
    if (left.len != right.len) return error.SchemaMismatch;
    const columns = try allocator.alloc(Column, left.columns.len + right.columns.len);
    @memcpy(columns[0..left.columns.len], left.columns);
    @memcpy(columns[left.columns.len..], right.columns);
    return .{ .columns = columns, .len = left.len };
}

const JoinRef = struct { idx: usize, present: bool };

fn rowBytes(b: Batch) usize {
    if (b.len == 0) return 1;
    return @max(1, spill.batchBytes(b) / b.len);
}

fn admitJoin(used: *usize, cost: usize) !void {
    const cap = spill.memoryCap();
    if (cost > cap or used.* > cap - cost) return error.OutOfMemory;
    used.* += cost;
}

fn hashJoin(
    allocator: std.mem.Allocator,
    left: Batch,
    right: Batch,
    left_idxs: []const usize,
    right_idxs: []const usize,
    lq: []const u8,
    rq: []const u8,
    kind: sql.JoinKind,
) !Batch {
    var left_rows: std.ArrayList(JoinRef) = .empty;
    var right_rows: std.ArrayList(JoinRef) = .empty;
    var join_bytes: usize = 0;
    const join_cost = rowBytes(left) + rowBytes(right);

    switch (kind) {
        .inner, .left, .full => {
            var map: std.StringArrayHashMapUnmanaged(std.ArrayList(usize)) = .empty;
            var used: []u8 = &.{};
            if (kind == .full and right.len > 0) {
                used = try allocator.alloc(u8, right.len);
                @memset(used, 0);
            }
            var row: usize = 0;
            while (row < right.len) : (row += 1) {
                if (rowHasNullKey(right, row, right_idxs)) continue;
                const key = try encodeKey(allocator, right, row, right_idxs);
                if (map.getPtr(key)) |list| {
                    try list.append(allocator, row);
                    allocator.free(key);
                } else {
                    var list: std.ArrayList(usize) = .empty;
                    try list.append(allocator, row);
                    try map.put(allocator, key, list);
                }
            }
            row = 0;
            while (row < left.len) : (row += 1) {
                const unmatched = rowHasNullKey(left, row, left_idxs);
                if (unmatched) {
                    if (kind == .inner) continue;
                    try admitJoin(&join_bytes, join_cost);
            try left_rows.append(allocator, .{ .idx = row, .present = true });
                    try right_rows.append(allocator, .{ .idx = 0, .present = false });
                    continue;
                }
                const key = try encodeKey(allocator, left, row, left_idxs);
                defer allocator.free(key);
                if (map.get(key)) |list| {
                    for (list.items) |rrow| {
                        try admitJoin(&join_bytes, join_cost);
            try left_rows.append(allocator, .{ .idx = row, .present = true });
                        try right_rows.append(allocator, .{ .idx = rrow, .present = true });
                        if (used.len > 0) used[rrow] = 1;
                    }
                } else if (kind != .inner) {
                    try admitJoin(&join_bytes, join_cost);
            try left_rows.append(allocator, .{ .idx = row, .present = true });
                    try right_rows.append(allocator, .{ .idx = 0, .present = false });
                }
            }
            if (kind == .full) {
                row = 0;
                while (row < right.len) : (row += 1) {
                    if (used.len > 0 and used[row] != 0) continue;
                    try admitJoin(&join_bytes, join_cost);
            try left_rows.append(allocator, .{ .idx = 0, .present = false });
                    try right_rows.append(allocator, .{ .idx = row, .present = true });
                }
            }
        },
        .right => {
            var map: std.StringArrayHashMapUnmanaged(std.ArrayList(usize)) = .empty;
            var row: usize = 0;
            while (row < left.len) : (row += 1) {
                if (rowHasNullKey(left, row, left_idxs)) continue;
                const key = try encodeKey(allocator, left, row, left_idxs);
                if (map.getPtr(key)) |list| {
                    try list.append(allocator, row);
                    allocator.free(key);
                } else {
                    var list: std.ArrayList(usize) = .empty;
                    try list.append(allocator, row);
                    try map.put(allocator, key, list);
                }
            }
            row = 0;
            while (row < right.len) : (row += 1) {
                if (rowHasNullKey(right, row, right_idxs)) {
                    try admitJoin(&join_bytes, join_cost);
            try left_rows.append(allocator, .{ .idx = 0, .present = false });
                    try right_rows.append(allocator, .{ .idx = row, .present = true });
                    continue;
                }
                const key = try encodeKey(allocator, right, row, right_idxs);
                defer allocator.free(key);
                if (map.get(key)) |list| {
                    for (list.items) |lrow| {
                        try admitJoin(&join_bytes, join_cost);
            try left_rows.append(allocator, .{ .idx = lrow, .present = true });
                        try right_rows.append(allocator, .{ .idx = row, .present = true });
                    }
                } else {
                    try admitJoin(&join_bytes, join_cost);
            try left_rows.append(allocator, .{ .idx = 0, .present = false });
                    try right_rows.append(allocator, .{ .idx = row, .present = true });
                }
            }
        },
    }

    const l_g = try gatherRowsMaybe(allocator, left, left_rows.items);
    const r_g = try gatherRowsMaybe(allocator, right, right_rows.items);
    const l_q = try qualifyBatch(allocator, l_g, lq);
    const r_q = try qualifyBatch(allocator, r_g, rq);
    return hconcat(allocator, l_q, r_q);
}

fn isJoinCountStar(query: sql.Query) bool {
    if (query.where != null or query.having != null) return false;
    if (query.group_by.len != 0 or query.grouping_sets.len != 0) return false;
    if (query.distinct or query.hasWindow()) return false;
    if (query.items.len != 1) return false;
    const agg = switch (query.items[0]) {
        .agg => |a| a,
        else => return false,
    };
    return agg.kind == .count and !agg.distinct and agg.arg == null;
}

fn countStarBatch(allocator: std.mem.Allocator, n: i64, query: sql.Query) !Batch {
    const name = try aggName(allocator, query.items[0].agg);
    const i64s = try allocator.alloc(i64, 1);
    i64s[0] = n;
    const columns = try allocator.alloc(Column, 1);
    columns[0] = .{ .name = name, .data_type = .int64, .len = 1, .i64s = i64s };
    return .{ .columns = columns, .len = 1 };
}

const KeyCounts = struct {
    map: std.StringArrayHashMapUnmanaged(u64),
    nulls: u64,
};

fn keyCounts(
    allocator: std.mem.Allocator,
    batch: Batch,
    idxs: []const usize,
) !KeyCounts {
    var map: std.StringArrayHashMapUnmanaged(u64) = .empty;
    var nulls: u64 = 0;
    var row: usize = 0;
    while (row < batch.len) : (row += 1) {
        if (rowHasNullKey(batch, row, idxs)) {
            nulls += 1;
            continue;
        }
        const key = try encodeKey(allocator, batch, row, idxs);
        if (map.getPtr(key)) |n| {
            n.* += 1;
            allocator.free(key);
        } else {
            try map.put(allocator, key, 1);
        }
    }
    return .{ .map = map, .nulls = nulls };
}

fn addProduct(n: *u64, a: u64, b: u64) !void {
    const prod = try std.math.mul(u64, a, b);
    n.* = try std.math.add(u64, n.*, prod);
}

fn hashJoinCount(
    allocator: std.mem.Allocator,
    left: Batch,
    right: Batch,
    left_idxs: []const usize,
    right_idxs: []const usize,
    kind: sql.JoinKind,
) !i64 {
    const left_c = try keyCounts(allocator, left, left_idxs);
    const right_c = try keyCounts(allocator, right, right_idxs);
    var n: u64 = 0;
    switch (kind) {
        .inner => {
            var it = left_c.map.iterator();
            while (it.next()) |kv| {
                const r = right_c.map.get(kv.key_ptr.*) orelse 0;
                try addProduct(&n, kv.value_ptr.*, r);
            }
        },
        .left => {
            n = left_c.nulls;
            var it = left_c.map.iterator();
            while (it.next()) |kv| {
                const r = right_c.map.get(kv.key_ptr.*) orelse 0;
                if (r == 0) {
                    n = try std.math.add(u64, n, kv.value_ptr.*);
                } else {
                    try addProduct(&n, kv.value_ptr.*, r);
                }
            }
        },
        .right => {
            n = right_c.nulls;
            var it = right_c.map.iterator();
            while (it.next()) |kv| {
                const l = left_c.map.get(kv.key_ptr.*) orelse 0;
                if (l == 0) {
                    n = try std.math.add(u64, n, kv.value_ptr.*);
                } else {
                    try addProduct(&n, l, kv.value_ptr.*);
                }
            }
        },
        .full => {
            n = try std.math.add(u64, left_c.nulls, right_c.nulls);
            var lit = left_c.map.iterator();
            while (lit.next()) |kv| {
                const r = right_c.map.get(kv.key_ptr.*) orelse 0;
                if (r == 0) {
                    n = try std.math.add(u64, n, kv.value_ptr.*);
                } else {
                    try addProduct(&n, kv.value_ptr.*, r);
                }
            }
            var rit = right_c.map.iterator();
            while (rit.next()) |kv| {
                if (left_c.map.contains(kv.key_ptr.*)) continue;
                n = try std.math.add(u64, n, kv.value_ptr.*);
            }
        },
    }
    return std.math.cast(i64, n) orelse error.Overflow;
}

fn rowHasNullKey(batch: Batch, row: usize, idxs: []const usize) bool {
    for (idxs) |i| {
        if (batch.columns[i].isNull(row)) return true;
    }
    return false;
}

const Tail = struct {
    where_done: bool = false,
    agg_done: bool = false,
    sort_done: bool = false,
    distinct_done: bool = false,
    range_done: bool = false,
};

fn applyTail(allocator: std.mem.Allocator, scanned: Batch, query: sql.Query, t: Tail) !Batch {
    var batch = scanned;
    if (!t.where_done) {
        if (query.where) |expr| {
            batch = try filterExpr(allocator, batch, expr, null);
        }
    }
    if (query.needsAgg() and !t.agg_done) {
        batch = try aggregateBatch(allocator, batch, query);
        if (query.having) |expr| {
            batch = try filterExpr(allocator, batch, expr, query);
        }
    }
    const push_win = canPushLimitBeforeWindow(query);
    if (push_win) {
        if (query.order_by.len > 0 and !t.sort_done) {
            batch = try sortBatch(allocator, batch, query.order_by);
        }
        if (!t.range_done) {
            const keep = (query.offset orelse 0) + (query.limit orelse 0);
            batch = try takeRange(allocator, batch, 0, keep);
        }
        if (query.hasWindow()) {
            batch = try applyWindows(allocator, batch, query);
        }
        if ((!query.needsAgg() and !query.isStar()) or (query.needsAgg() and query.hasWindow())) {
            batch = try projectItems(allocator, batch, query);
        }
        if (query.distinct and !t.distinct_done) {
            batch = try distinctBatch(allocator, batch);
        }
        if (!t.range_done and (query.offset != null or query.limit != null)) {
            batch = try takeRange(allocator, batch, query.offset orelse 0, query.limit);
        }
        return batch;
    }
    if (query.hasWindow()) {
        batch = try applyWindows(allocator, batch, query);
    }
    if (query.order_by.len > 0 and !t.sort_done) {
        const keep: u64 = if (!query.distinct and !query.hasWindow()) blk: {
            const lim = query.limit orelse break :blk batch.len;
            const off = query.offset orelse 0;
            break :blk off +| lim;
        } else batch.len;
        if (keep < @as(u64, batch.len)) {
            batch = try topKBatch(allocator, batch, query.order_by, @intCast(keep));
        } else {
            batch = try sortBatch(allocator, batch, query.order_by);
        }
    }
    if ((!query.needsAgg() and !query.isStar()) or (query.needsAgg() and query.hasWindow())) {
        batch = try projectItems(allocator, batch, query);
    }
    if (query.distinct and !t.distinct_done) {
        batch = try distinctBatch(allocator, batch);
    }
    if (!t.range_done and (query.offset != null or query.limit != null)) {
        batch = try takeRange(allocator, batch, query.offset orelse 0, query.limit);
    }
    return batch;
}

fn ordersEqual(a: []const sql.OrderBy, b: []const sql.OrderBy) bool {
    if (a.len != b.len) return false;
    for (a, b) |l, r| {
        if (!std.ascii.eqlIgnoreCase(l.column, r.column)) return false;
        if (l.desc != r.desc) return false;
    }
    return true;
}

fn boundLooksForward(b: sql.FrameBound) bool {
    return switch (b) {
        .unbounded_following, .following => true,
        else => false,
    };
}

fn windowPrefixPushable(w: sql.Window, order: []const sql.OrderBy) bool {
    if (w.kind == .lead) return false;
    if (!ordersEqual(w.spec.order_by, order)) return false;
    switch (w.kind) {
        .lead => return false,
        .row_number, .rank, .dense_rank, .lag => return true,
        .count, .sum, .avg, .min, .max => {
            const frame = w.spec.frame orelse return false;
            if (frame.unit != .rows) return false;
            return !boundLooksForward(frame.start) and !boundLooksForward(frame.end);
        },
    }
}

/// `COUNT(*)` of `ROW_NUMBER() = 1` is the number of partitions.
/// `key` is null when `PARTITION BY` is empty: the count is 1 if any row remains.
pub const RowNumberOne = struct {
    key: ?[]const u8,
    alias: ?[]const u8,
};

fn windowSpecOf(query: sql.Query, w: sql.Window) ?sql.WindowSpec {
    if (w.spec.ref) |name| {
        for (query.named_windows) |nw| {
            if (std.ascii.eqlIgnoreCase(nw.name, name)) return nw.spec;
        }
        return null;
    }
    return w.spec;
}

fn columnEqualToOne(col_e: *const sql.Expr, lit_e: *const sql.Expr, qual: ?[]const u8) ?[]const u8 {
    const raw = sql.asColumn(col_e) orelse return null;
    const lit = sql.asLiteral(lit_e) orelse return null;
    const n: i64 = switch (lit) {
        .int => |v| v,
        else => return null,
    };
    if (n != 1) return null;
    if (std.mem.indexOfScalar(u8, raw, '.')) |dot| {
        const have = qual orelse return null;
        if (!std.ascii.eqlIgnoreCase(raw[0..dot], have)) return null;
        return raw[dot + 1 ..];
    }
    return raw;
}

fn whereIsRowNumberOne(expr: *const sql.BoolExpr, qual: ?[]const u8) ?[]const u8 {
    if (expr.* != .cmp) return null;
    const c = expr.cmp;
    if (c.op != .eq) return null;
    return columnEqualToOne(c.left, c.right, qual) orelse columnEqualToOne(c.right, c.left, qual);
}

pub fn rowNumberOneCount(query: sql.Query) ?RowNumberOne {
    const sub = query.from_sub orelse return null;
    if (query.join != null or query.union_right != null) return null;
    if (query.group_by.len != 0 or query.grouping_sets.len != 0 or query.having != null) return null;
    if (query.distinct or query.limit != null or query.offset != null or query.hasWindow()) return null;
    if (query.items.len != 1 or query.items[0] != .agg) return null;
    const agg = query.items[0].agg;
    if (agg.kind != .count or agg.distinct or agg.arg != null) return null;
    const filtered = whereIsRowNumberOne(query.where orelse return null, query.from_alias orelse if (query.from.len > 0) query.from else null) orelse return null;

    if (sub.join != null or sub.union_right != null or sub.from_sub != null) return null;
    if (sub.group_by.len != 0 or sub.grouping_sets.len != 0 or sub.having != null) return null;
    if (sub.distinct or sub.limit != null or sub.offset != null or sub.needsAgg()) return null;
    if (sub.from.len == 0) return null;

    var found = false;
    var key: ?[]const u8 = null;
    for (sub.items) |item| {
        if (item != .window) continue;
        const w = item.window;
        const label: []const u8 = if (w.alias) |a| a else if (w.kind == .row_number) "row_number" else continue;
        if (!std.ascii.eqlIgnoreCase(label, filtered)) continue;
        if (found) return null;
        found = true;
        if (w.kind != .row_number) return null;
        const spec = windowSpecOf(sub.*, w) orelse return null;
        if (spec.partition_by.len > 1) return null;
        key = if (spec.partition_by.len == 1) spec.partition_by[0] else null;
    }
    if (!found) return null;
    return .{ .key = key, .alias = agg.alias };
}

/// `MAX` of a prefix `SUM` is the total when every value is >= 0.
/// The order does not change that peak.
pub const RunningSumMax = struct {
    column: []const u8,
    alias: ?[]const u8,
};

fn prefixSumFrame(spec: sql.WindowSpec) bool {
    if (spec.partition_by.len != 0) return false;
    if (spec.frame) |frame| {
        if (frame.start != .unbounded_preceding or frame.end != .current_row) return false;
        return frame.unit == .rows or frame.unit == .range;
    }
    return spec.order_by.len > 0;
}

fn sumLabelMatches(want: []const u8, arg: []const u8) bool {
    const prefix = "sum_";
    if (want.len != prefix.len + arg.len) return false;
    if (!std.ascii.eqlIgnoreCase(want[0..prefix.len], prefix)) return false;
    return std.ascii.eqlIgnoreCase(want[prefix.len..], arg);
}

fn bareName(raw: []const u8, qual: ?[]const u8) ?[]const u8 {
    if (std.mem.indexOfScalar(u8, raw, '.')) |dot| {
        const have = qual orelse return null;
        if (!std.ascii.eqlIgnoreCase(raw[0..dot], have)) return null;
        return raw[dot + 1 ..];
    }
    return raw;
}

pub fn runningSumMax(query: sql.Query) ?RunningSumMax {
    const sub = query.from_sub orelse return null;
    if (query.join != null or query.union_right != null) return null;
    if (query.where != null or query.group_by.len != 0 or query.grouping_sets.len != 0 or query.having != null) return null;
    if (query.distinct or query.limit != null or query.offset != null or query.hasWindow()) return null;
    if (query.items.len != 1 or query.items[0] != .agg) return null;
    const agg = query.items[0].agg;
    if (agg.kind != .max or agg.distinct) return null;
    const want = bareName(agg.arg orelse return null, query.from_alias orelse if (query.from.len > 0) query.from else null) orelse return null;

    if (sub.join != null or sub.union_right != null or sub.from_sub != null) return null;
    if (sub.group_by.len != 0 or sub.grouping_sets.len != 0 or sub.having != null) return null;
    if (sub.distinct or sub.limit != null or sub.offset != null or sub.needsAgg()) return null;
    if (sub.from.len == 0) return null;

    var found = false;
    var column: []const u8 = "";
    for (sub.items) |item| {
        if (item != .window) continue;
        const w = item.window;
        const matches = if (w.alias) |a|
            std.ascii.eqlIgnoreCase(a, want)
        else if (w.arg) |arg|
            sumLabelMatches(want, arg)
        else
            std.ascii.eqlIgnoreCase(want, "sum");
        if (!matches) continue;
        if (found) return null;
        found = true;
        if (w.kind != .sum) return null;
        const spec = windowSpecOf(sub.*, w) orelse return null;
        if (!prefixSumFrame(spec)) return null;
        column = w.arg orelse return null;
    }
    if (!found or column.len == 0) return null;
    return .{ .column = column, .alias = agg.alias };
}

fn canPushLimitBeforeWindow(query: sql.Query) bool {
    if (query.limit == null) return false;
    if (query.order_by.len == 0) return false;
    if (query.needsAgg() or query.distinct) return false;
    if (!query.hasWindow()) return false;
    for (query.items) |item| {
        switch (item) {
            .window => |w| if (!windowPrefixPushable(w, query.order_by)) return false,
            else => {},
        }
    }
    return true;
}

fn frameIsRunningRows(frame: sql.WindowFrame) bool {
    return frame.unit == .rows and frame.start == .unbounded_preceding and frame.end == .current_row;
}

fn frameIsRunningRange(frame: sql.WindowFrame) bool {
    return frame.unit == .range and frame.start == .unbounded_preceding and frame.end == .current_row;
}

fn frameIsWholePartition(frame: sql.WindowFrame) bool {
    return frame.start == .unbounded_preceding and frame.end == .unbounded_following;
}

fn applyWindows(allocator: std.mem.Allocator, input: Batch, query: sql.Query) !Batch {
    var n_win: usize = 0;
    for (query.items) |item| {
        if (item == .window) n_win += 1;
    }
    if (n_win == 0) return input;
    if (spill.batchBytes(input) > spill.memoryCap()) return error.OutOfMemory;
    const columns = try allocator.alloc(Column, input.columns.len + n_win);
    @memcpy(columns[0..input.columns.len], input.columns);
    var i = input.columns.len;
    for (query.items) |item| {
        if (item == .window) {
            var w = item.window;
            if (w.spec.ref) |name| {
                var found = false;
                for (query.named_windows) |nw| {
                    if (std.ascii.eqlIgnoreCase(nw.name, name)) {
                        w.spec = nw.spec;
                        found = true;
                        break;
                    }
                }
                if (!found) return error.InvalidSyntax;
            }
            columns[i] = try evalWindow(allocator, input, w);
            i += 1;
        }
    }
    const out: Batch = .{ .columns = columns, .len = input.len };
    if (spill.batchBytes(out) > spill.memoryCap()) return error.OutOfMemory;
    return out;
}

fn windowName(allocator: std.mem.Allocator, w: sql.Window) ![]const u8 {
    if (w.alias) |a| return a;
    const prefix = switch (w.kind) {
        .count => "count",
        .sum => "sum",
        .avg => "avg",
        .min => "min",
        .max => "max",
        .row_number => "row_number",
        .rank => "rank",
        .dense_rank => "dense_rank",
        .lag => "lag",
        .lead => "lead",
    };
    if (w.arg) |arg| return std.fmt.allocPrint(allocator, "{s}_{s}", .{ prefix, arg });
    return prefix;
}

fn windowToAgg(kind: sql.WindowKind) !sql.AggKind {
    return switch (kind) {
        .count => .count,
        .sum => .sum,
        .avg => .avg,
        .min => .min,
        .max => .max,
        .row_number, .rank, .dense_rank, .lag, .lead => error.InvalidSyntax,
    };
}

fn partitionRows(
    allocator: std.mem.Allocator,
    input: Batch,
    partition_by: []const []const u8,
) ![][]usize {
    if (input.len == 0) return &.{};
    if (partition_by.len == 0) {
        const all = try allocator.alloc(usize, input.len);
        for (all, 0..) |*slot, i| slot.* = i;
        const groups = try allocator.alloc([]usize, 1);
        groups[0] = all;
        return groups;
    }
    const idxs = try allocator.alloc(usize, partition_by.len);
    for (partition_by, 0..) |name, i| idxs[i] = try input.lookup(name);

    var map: std.StringArrayHashMapUnmanaged(std.ArrayList(usize)) = .empty;
    var row: usize = 0;
    while (row < input.len) : (row += 1) {
        const key = try encodeKey(allocator, input, row, idxs);
        if (map.getPtr(key)) |list| {
            try list.append(allocator, row);
            allocator.free(key);
        } else {
            var list: std.ArrayList(usize) = .empty;
            try list.append(allocator, row);
            try map.put(allocator, key, list);
        }
    }
    const groups = try allocator.alloc([]usize, map.count());
    for (map.values(), 0..) |list, i| groups[i] = list.items;
    return groups;
}

fn sortPartition(input: Batch, rows: []usize, keys: []const sql.OrderBy) !void {
    if (keys.len == 0 or rows.len <= 1) return;
    for (keys) |ob| _ = try input.lookup(ob.column);
    try sortChecked(rows, SortCtx{ .batch = input, .keys = keys });
}

fn orderKeysEqual(input: Batch, keys: []const sql.OrderBy, a: usize, b: usize) bool {
    if (keys.len == 0) return true;
    for (keys) |ob| {
        const col_i = input.lookup(ob.column) catch return false;
        if (compareCells(input.columns[col_i], a, b) != .eq) return false;
    }
    return true;
}

const FrameSpan = struct {
    start: usize = 0,
    end: usize = 0,
    empty: bool = false,
};

fn boundHasOffset(b: sql.FrameBound) bool {
    return switch (b) {
        .preceding, .following => true,
        else => false,
    };
}

fn peerStart(input: Batch, g: []const usize, i: usize, keys: []const sql.OrderBy) usize {
    var s = i;
    while (s > 0 and orderKeysEqual(input, keys, g[s], g[s - 1])) s -= 1;
    return s;
}

fn peerEnd(input: Batch, g: []const usize, i: usize, keys: []const sql.OrderBy) usize {
    var e = i;
    while (e + 1 < g.len and orderKeysEqual(input, keys, g[e], g[e + 1])) e += 1;
    return e;
}

fn rowsBoundRaw(len: usize, i: usize, bound: sql.FrameBound) isize {
    const ii: isize = @intCast(i);
    const last: isize = if (len == 0) -1 else @intCast(len - 1);
    return switch (bound) {
        .unbounded_preceding => 0,
        .unbounded_following => last,
        .current_row => ii,
        .preceding => |n| precedingBound(ii, n),
        .following => |n| followingBound(ii, last, n),
    };
}

fn precedingBound(ii: isize, n: u64) isize {
    if (n > std.math.maxInt(isize)) return std.math.minInt(isize);
    const off: isize = @intCast(n);
    const r = @subWithOverflow(ii, off);
    if (r[1] != 0) return std.math.minInt(isize);
    return r[0];
}

fn followingBound(ii: isize, last: isize, n: u64) isize {
    if (n > std.math.maxInt(isize)) return last;
    const off: isize = @intCast(n);
    const r = @addWithOverflow(ii, off);
    if (r[1] != 0) return last;
    return r[0];
}

fn rowsFrameSpan(len: usize, i: usize, frame: sql.WindowFrame) FrameSpan {
    if (len == 0) return .{ .empty = true };
    const last: isize = @intCast(len - 1);
    const start_raw = rowsBoundRaw(len, i, frame.start);
    const end_raw = rowsBoundRaw(len, i, frame.end);
    if (start_raw > last or end_raw < 0) return .{ .empty = true };
    const start: usize = @intCast(@max(start_raw, 0));
    const end: usize = @intCast(@min(end_raw, last));
    if (start > end) return .{ .empty = true };
    return .{ .start = start, .end = end };
}

fn orderedF64(col: Column, row: usize, desc: bool) !f64 {
    const v = try cellAsF64(col, row);
    return if (desc) -v else v;
}

fn rangeOffset(n: u64) ?f64 {
    if (n > (1 << 53)) return null;
    return @floatFromInt(n);
}

fn rangeEdgeValue(bound: sql.FrameBound, curr: f64) f64 {
    return switch (bound) {
        .unbounded_preceding => -std.math.inf(f64),
        .unbounded_following => std.math.inf(f64),
        .current_row => curr,
        .preceding => |n| if (rangeOffset(n)) |d| curr - d else -std.math.inf(f64),
        .following => |n| if (rangeOffset(n)) |d| curr + d else std.math.inf(f64),
    };
}

fn rangeValueSpan(
    input: Batch,
    g: []const usize,
    i: usize,
    ob: sql.OrderBy,
    frame: sql.WindowFrame,
) !FrameSpan {
    const col = input.columns[try input.lookup(ob.column)];
    const orig = g[i];
    if (col.isNull(orig)) {
        const keys = [_]sql.OrderBy{ob};
        return .{
            .start = peerStart(input, g, i, &keys),
            .end = peerEnd(input, g, i, &keys),
        };
    }
    const curr = try orderedF64(col, orig, ob.desc);
    const lo = rangeEdgeValue(frame.start, curr);
    const hi = rangeEdgeValue(frame.end, curr);
    var start: ?usize = null;
    var end: usize = 0;
    for (g, 0..) |row, j| {
        if (col.isNull(row)) continue;
        const v = try orderedF64(col, row, ob.desc);
        if (v < lo or v > hi) continue;
        if (start == null) start = j;
        end = j;
    }
    if (start) |s| return .{ .start = s, .end = end };
    return .{ .empty = true };
}

fn rangeFrameSpan(
    input: Batch,
    g: []const usize,
    i: usize,
    spec: sql.WindowSpec,
    frame: sql.WindowFrame,
) !FrameSpan {
    if (g.len == 0) return .{ .empty = true };
    const keys = spec.order_by;
    if (boundHasOffset(frame.start) or boundHasOffset(frame.end)) {
        if (keys.len != 1) return error.UnsupportedSql;
        return rangeValueSpan(input, g, i, keys[0], frame);
    }
    const start: usize = switch (frame.start) {
        .unbounded_preceding => 0,
        .unbounded_following => g.len,
        .current_row => peerStart(input, g, i, keys),
        .preceding, .following => unreachable,
    };
    const end: usize = switch (frame.end) {
        .unbounded_following => g.len - 1,
        .unbounded_preceding => 0,
        .current_row => peerEnd(input, g, i, keys),
        .preceding, .following => unreachable,
    };
    if (start >= g.len or start > end) return .{ .empty = true };
    return .{ .start = start, .end = end };
}

fn windowFrameSpan(
    input: Batch,
    g: []const usize,
    i: usize,
    spec: sql.WindowSpec,
    frame: sql.WindowFrame,
) !FrameSpan {
    return switch (frame.unit) {
        .rows => rowsFrameSpan(g.len, i, frame),
        .range => rangeFrameSpan(input, g, i, spec, frame),
        .groups => groupsFrameSpan(input, g, i, spec, frame),
    };
}

fn groupsFrameSpan(
    input: Batch,
    g: []const usize,
    i: usize,
    spec: sql.WindowSpec,
    frame: sql.WindowFrame,
) !FrameSpan {
    if (g.len == 0) return .{ .empty = true };
    var n_groups: usize = 0;
    var cur: usize = 0;
    var row: usize = 0;
    while (row < g.len) {
        const pe = peerEnd(input, g, row, spec.order_by);
        if (i >= row and i <= pe) cur = n_groups;
        n_groups += 1;
        row = pe + 1;
    }
    const start_g = rowsBoundRaw(n_groups, cur, frame.start);
    const end_g = rowsBoundRaw(n_groups, cur, frame.end);
    const last_g: isize = if (n_groups == 0) -1 else @intCast(n_groups - 1);
    if (start_g > last_g or end_g < 0) return .{ .empty = true };
    const gs: usize = @intCast(@max(start_g, 0));
    const ge: usize = @intCast(@min(end_g, last_g));
    var gi: usize = 0;
    row = 0;
    var start: usize = 0;
    var end: usize = 0;
    while (row < g.len) {
        const pe = peerEnd(input, g, row, spec.order_by);
        if (gi == gs) start = row;
        if (gi == ge) {
            end = pe;
            break;
        }
        gi += 1;
        row = pe + 1;
    }
    if (start > end) return .{ .empty = true };
    return .{ .start = start, .end = end };
}

fn writeDefaultOrNull(dst: *Column, row: usize, lit: ?sql.Literal, allocator: std.mem.Allocator) !void {
    if (lit) |l| {
        switch (l) {
            .null => {
                try markNull(dst, row, allocator);
                if (dst.data_type == .utf8) try appendUtf8(dst, "", row, allocator);
            },
            .string => |s| {
                if (dst.data_type != .utf8) return error.TypeMismatch;
                try appendUtf8(dst, s, row, allocator);
            },
            .int, .float => try writeLitCell(dst, row, l),
        }
        return;
    }
    try markNull(dst, row, allocator);
    if (dst.data_type == .utf8) try appendUtf8(dst, "", row, allocator);
}

fn writeSrcWindowCell(dst: *Column, di: usize, src: Column, si: usize, allocator: std.mem.Allocator) !void {
    if (src.isNull(si)) {
        try markNull(dst, di, allocator);
        if (dst.data_type == .utf8) try appendUtf8(dst, "", di, allocator);
        return;
    }
    if (src.data_type == .utf8) {
        try appendUtf8(dst, src.strAt(si), di, allocator);
        return;
    }
    copyTypedCell(dst, di, src, si);
}

fn evalLagLead(allocator: std.mem.Allocator, input: Batch, w: sql.Window, groups: [][]usize) !Column {
    const arg = w.arg orelse return error.InvalidSyntax;
    const src = input.columns[try input.lookup(arg)];
    const n = input.len;
    const name = try windowName(allocator, w);
    var dst: Column = .{
        .name = name,
        .data_type = src.data_type,
        .len = n,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    if (n == 0) return dst;
    try allocTyped(allocator, &dst, n);
    if (dst.data_type == .utf8) {
        dst.utf8.offsets = try allocator.alloc(u32, n + 1);
        dst.utf8.offsets[0] = 0;
        dst.utf8.bytes = &.{};
    }
    const from = try allocator.alloc(?usize, n);
    @memset(from, null);
    const off: usize = @intCast(w.offset);
    for (groups) |g| {
        for (g, 0..) |orig, i| {
            const src_i: ?usize = switch (w.kind) {
                .lag => if (off <= i) g[i - off] else null,
                .lead => if (i + off < g.len) g[i + off] else null,
                else => return error.InvalidSyntax,
            };
            from[orig] = src_i;
        }
    }
    var row: usize = 0;
    while (row < n) : (row += 1) {
        if (from[row]) |si| {
            try writeSrcWindowCell(&dst, row, src, si, allocator);
        } else {
            try writeDefaultOrNull(&dst, row, w.default_lit, allocator);
        }
    }
    return dst;
}

fn evalWindow(allocator: std.mem.Allocator, input: Batch, w: sql.Window) !Column {
    const n = input.len;
    const name = try windowName(allocator, w);
    const groups = try partitionRows(allocator, input, w.spec.partition_by);
    for (groups) |g| try sortPartition(input, g, w.spec.order_by);

    switch (w.kind) {
        .lag, .lead => return evalLagLead(allocator, input, w, groups),
        .row_number, .rank, .dense_rank => {
            const i64s = try allocator.alloc(i64, n);
            if (n > 0) @memset(i64s, 0);
            for (groups) |g| {
                var rn: i64 = 0;
                var rank: i64 = 1;
                var dense: i64 = 1;
                for (g, 0..) |orig, i| {
                    rn += 1;
                    if (i == 0) {
                        rank = 1;
                        dense = 1;
                    } else if (!orderKeysEqual(input, w.spec.order_by, orig, g[i - 1])) {
                        rank = rn;
                        dense += 1;
                    }
                    i64s[orig] = switch (w.kind) {
                        .row_number => rn,
                        .rank => rank,
                        .dense_rank => dense,
                        else => unreachable,
                    };
                }
            }
            return .{ .name = name, .data_type = .int64, .len = n, .i64s = i64s };
        },
        .count, .sum, .avg, .min, .max => {
            const kind = try windowToAgg(w.kind);
            const src = if (w.arg) |arg| blk: {
                const idx = try input.lookup(arg);
                break :blk input.columns[idx];
            } else null;
            if (n == 0) {
                var col = try finalizeAgg(allocator, .{ .kind = kind }, src, name, 1);
                col.len = 0;
                return col;
            }
            const snaps = try allocator.alloc(AggState, n);
            const running_rows = if (w.spec.frame) |frame| frameIsRunningRows(frame) else w.spec.order_by.len > 0;
            const running_range = if (w.spec.frame) |frame| frameIsRunningRange(frame) else false;
            const whole = if (w.spec.frame) |frame| frameIsWholePartition(frame) else w.spec.order_by.len == 0;
            if (running_range) {
                for (groups) |g| {
                    var state = AggState{ .kind = kind };
                    var i: usize = 0;
                    while (i < g.len) {
                        const pe = peerEnd(input, g, i, w.spec.order_by);
                        var k = i;
                        while (k <= pe) : (k += 1) {
                            try feed(&state, src, g[k], allocator);
                        }
                        k = i;
                        while (k <= pe) : (k += 1) {
                            snaps[g[k]] = state;
                        }
                        i = pe + 1;
                    }
                }
            } else if (running_rows) {
                for (groups) |g| {
                    var state = AggState{ .kind = kind };
                    for (g) |orig| {
                        try feed(&state, src, orig, allocator);
                        snaps[orig] = state;
                    }
                }
            } else if (whole) {
                for (groups) |g| {
                    var state = AggState{ .kind = kind };
                    for (g) |orig| try feed(&state, src, orig, allocator);
                    for (g) |orig| snaps[orig] = state;
                }
            } else if (w.spec.frame) |frame| {
                for (groups) |g| {
                    for (g, 0..) |orig, i| {
                        const span = try windowFrameSpan(input, g, i, w.spec, frame);
                        var state = AggState{ .kind = kind };
                        if (!span.empty) {
                            var k = span.start;
                            while (k <= span.end) : (k += 1) {
                                try feed(&state, src, g[k], allocator);
                            }
                        }
                        snaps[orig] = state;
                    }
                }
            } else {
                for (groups) |g| {
                    var state = AggState{ .kind = kind };
                    for (g) |orig| try feed(&state, src, orig, allocator);
                    for (g) |orig| snaps[orig] = state;
                }
            }
            var template = snaps[0];
            for (snaps) |st| widenIntegerSum(&template, st);
            var col = try finalizeAgg(allocator, template, src, name, n);
            var row: usize = 0;
            while (row < n) : (row += 1) {
                try writeAggCell(&col, snaps[row], row, allocator);
            }
            return col;
        },
    }
}

pub fn copyTo(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    dest: []const u8,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
    right_files: ?[]const iceberg.DataFile,
) !u64 {
    if (query.join == null and canStreamQuery(query) and filesAreStreamable(files) and files.len > 0) {
        return copyStream(allocator, t, files, query, dest, fallback_schema, stats);
    }
    const batch = try execute(allocator, t, files, query, fallback_schema, stats, right_files);
    return writeGlacier(allocator, t, dest, batch);
}

pub fn writeGlacier(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    dest: []const u8,
    batch: Batch,
) !u64 {
    var w = try native.Writer.create(allocator, t.io, dest, batch);
    errdefer {
        w.file.close(t.io);
        allocator.free(w.types);
    }
    if (batch.len > 0) {
        const page: usize = 65536;
        var off: usize = 0;
        while (off < batch.len) {
            const n: u64 = @intCast(@min(page, batch.len - off));
            const piece = try takeRange(allocator, batch, off, n);
            try w.writePage(piece);
            off += @intCast(n);
        }
    }
    const n = batch.len;
    try w.close(allocator);
    return n;
}

pub fn concatUnion(allocator: std.mem.Allocator, left: Batch, right: Batch) !Batch {
    if (left.columns.len != right.columns.len) return error.SchemaMismatch;
    if (left.columns.len == 0) return left;
    for (left.columns, right.columns) |lc, rc| {
        if (lc.data_type != rc.data_type) return error.SchemaMismatch;
    }
    if (left.len == 0) return right;
    if (right.len == 0) return left;
    return concatBatches(allocator, &.{ left, right });
}

pub fn distinctRows(allocator: std.mem.Allocator, input: Batch) !Batch {
    return distinctBatch(allocator, input);
}

pub fn finishUnion(allocator: std.mem.Allocator, input: Batch, query: sql.Query) !Batch {
    var batch = input;
    if (query.order_by.len > 0) {
        batch = try sortBatch(allocator, batch, query.order_by);
    }
    if (query.offset != null or query.limit != null) {
        batch = try takeRange(allocator, batch, query.offset orelse 0, query.limit);
    }
    return batch;
}

fn copyStream(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    dest: []const u8,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
) !u64 {
    const wanted = try collectScanColumns(allocator, query);
    var offset_left: u64 = query.offset orelse 0;
    var limit_left: ?u64 = query.limit;
    var writer: ?native.Writer = null;
    var writer_closed = false;
    errdefer if (!writer_closed) {
        if (writer) |*w| {
            w.file.close(t.io);
            allocator.free(w.types);
        }
    };
    var n_rows: u64 = 0;
    var vec_aa = std.heap.ArenaAllocator.init(t.allocator);
    defer vec_aa.deinit();

    for (files) |file| {
        try checkCancel();
        if (limit_left) |lim| {
            if (lim == 0) break;
        }
        if (query.where) |expr| {
            if (iceberg.canSkipFile(file, expr)) {
                if (stats) |s| s.files_pruned += 1;
                continue;
            }
        }
        if (stats) |s| s.files_opened += 1;
        n_rows += try copyFilePages(
            allocator,
            t,
            file,
            query,
            wanted,
            &offset_left,
            &limit_left,
            &writer,
            dest,
            &vec_aa,
        );
    }

    if (writer == null) {
        const schema = if (fallback_schema) |fields|
            try emptyFromSchema(allocator, fields)
        else
            Batch{ .columns = &.{}, .len = 0 };
        var w = try native.Writer.create(allocator, t.io, dest, schema);
        try w.close(allocator);
        return 0;
    }
    try writer.?.close(allocator);
    writer_closed = true;
    return n_rows;
}

fn copyFilePages(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    query: sql.Query,
    wanted: ?[]const []const u8,
    offset_left: *u64,
    limit_left: *?u64,
    writer: *?native.Writer,
    dest: []const u8,
    vec_aa: *std.heap.ArenaAllocator,
) !u64 {
    var n_rows: u64 = 0;
    switch (file.format) {
        .avro => return error.UnsupportedType,
        .glacier => {
            var reader = try native.Reader.openLocation(allocator, t, file.path);
            defer reader.close();
            while (try reader.nextPage(vec_aa.allocator(), wanted, query.where)) |page| {
                var vec = page;
                if (query.where) |expr| {
                    vec = try filterExpr(vec_aa.allocator(), vec, expr, null);
                }
                const wrote = try emitCopyPage(allocator, t, query, vec, offset_left, limit_left, writer, dest);
                n_rows += wrote;
                _ = vec_aa.reset(.retain_capacity);
                if (limit_left.*) |lim| {
                    if (lim == 0) break;
                }
            }
        },
        .parquet => {
            var reader = try parquet.openLocation(allocator, t, file.path);
            defer reader.close();
            const picked = try pickParquetColumns(allocator, reader, wanted);
            const batch_size = streamBatchSize(query.where != null, offset_left.*, limit_left.*);
            var rg_filter: RgFilter = .{};
            defer rg_filter.deinit();
            var br = try beginParquetBatch(reader, picked, batch_size, query.where, null, &rg_filter);
            defer br.close();
            while (try br.next()) |rb_val| {
                var rb = rb_val;
                defer rb.deinit();
                if (rb.numRows() <= 0) continue;
                var vec = try batchFromRowBatch(vec_aa.allocator(), reader, rb, picked);
                if (query.where) |expr| {
                    vec = try filterExpr(vec_aa.allocator(), vec, expr, null);
                }
                const wrote = try emitCopyPage(allocator, t, query, vec, offset_left, limit_left, writer, dest);
                n_rows += wrote;
                _ = vec_aa.reset(.retain_capacity);
                if (limit_left.*) |lim| {
                    if (lim == 0) break;
                }
            }
        },
    }
    return n_rows;
}

fn emitCopyPage(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    query: sql.Query,
    vec: Batch,
    offset_left: *u64,
    limit_left: *?u64,
    writer: *?native.Writer,
    dest: []const u8,
) !u64 {
    var out = vec;
    if (out.len == 0) return 0;
    if (offset_left.* > 0) {
        if (offset_left.* >= out.len) {
            offset_left.* -= out.len;
            return 0;
        }
        out = try takeRange(allocator, out, offset_left.*, null);
        offset_left.* = 0;
    }
    if (limit_left.*) |*lim| {
        if (lim.* == 0) return 0;
        if (out.len > lim.*) {
            out = try takeRange(allocator, out, 0, lim.*);
            lim.* = 0;
        } else {
            lim.* -= out.len;
        }
    }
    if (!query.isStar()) out = try projectItems(allocator, out, query);
    if (out.len == 0) return 0;
    if (writer.* == null) {
        writer.* = try native.Writer.create(allocator, t.io, dest, out);
    }
    try writer.*.?.writePage(out);
    return out.len;
}

fn projectItems(allocator: std.mem.Allocator, input: Batch, query: sql.Query) !Batch {
    const columns = try allocator.alloc(Column, query.items.len);
    for (query.items, 0..) |item, i| {
        columns[i] = switch (item) {
            .star => return error.InvalidSyntax,
            .agg => |agg| blk: {
                const name = try aggName(allocator, agg);
                const idx = try input.lookup(name);
                var col = input.columns[idx];
                if (agg.alias) |alias| col.name = alias;
                break :blk col;
            },
            .window => |w| blk: {
                const name = try windowName(allocator, w);
                const idx = try input.lookup(name);
                var col = input.columns[idx];
                if (w.alias) |alias| col.name = alias;
                break :blk col;
            },
            .column => |c| blk: {
                const key = if (c.qualifier) |q|
                    try std.fmt.allocPrint(allocator, "{s}.{s}", .{ q, c.name })
                else
                    c.name;
                const idx = try input.lookup(key);
                var col = input.columns[idx];
                if (c.alias) |alias| col.name = alias;
                break :blk col;
            },
            .scalar => |s| try evalScalar(allocator, input, s),
            .literal => |lit| try fillLiteralColumn(allocator, lit, input.len),
            .case => |cs| try evalCase(allocator, input, cs),
            .expr => |ex| try evalComputed(allocator, input, ex, query),
            .grouping => |g| blk: {
                const name = g.alias orelse g.name;
                const idx = try input.lookup(name);
                var col = input.columns[idx];
                col.name = name;
                break :blk col;
            },
        };
    }
    return .{ .columns = columns, .len = input.len };
}

fn batchFromLiterals(allocator: std.mem.Allocator, query: sql.Query, len: usize) !Batch {
    const columns = try allocator.alloc(Column, query.items.len);
    for (query.items, 0..) |item, i| {
        columns[i] = try fillLiteralColumn(allocator, item.literal, len);
    }
    return .{ .columns = columns, .len = len };
}

fn fillLiteralColumn(allocator: std.mem.Allocator, lit: sql.LiteralItem, len: usize) !Column {
    const name = lit.name;
    switch (lit.value) {
        .int => |v| {
            const i64s = try allocator.alloc(i64, len);
            @memset(i64s, v);
            return .{ .name = name, .data_type = .int64, .len = len, .i64s = i64s };
        },
        .float => |v| {
            const f64s = try allocator.alloc(f64, len);
            @memset(f64s, v);
            return .{ .name = name, .data_type = .float64, .len = len, .f64s = f64s };
        },
        .string => |s| {
            const offsets = try allocator.alloc(u32, len + 1);
            const bytes = try allocator.alloc(u8, s.len * len);
            var off: u32 = 0;
            for (0..len) |i| {
                offsets[i] = off;
                if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
                off += @intCast(s.len);
            }
            offsets[len] = off;
            return .{
                .name = name,
                .data_type = .utf8,
                .len = len,
                .utf8 = .{ .offsets = offsets, .bytes = bytes },
            };
        },
        .null => {
            const i64s = try allocator.alloc(i64, len);
            if (len > 0) @memset(i64s, 0);
            const valid = try allocator.alloc(u8, len);
            if (len > 0) @memset(valid, 0);
            return .{
                .name = name,
                .data_type = .int64,
                .len = len,
                .i64s = i64s,
                .valid = valid,
            };
        },
    }
}

fn scanAvro(allocator: std.mem.Allocator, t: vfs.Transport, file: iceberg.DataFile) !Batch {
    var reader = if (file.bytes) |b|
        try avro.openMemory(allocator, b)
    else
        try avro.openLocation(allocator, t, file.path);
    defer reader.close();

    const n_rows: usize = @intCast(reader.numRows());
    const n_cols: usize = @intCast(reader.numColumns());
    const columns = try allocator.alloc(Column, n_cols);

    var i: i32 = 0;
    while (i < reader.numColumns()) : (i += 1) {
        const meta = reader.column(i) orelse return error.AvroOpenFailed;
        const name = try allocator.dupe(u8, meta.name);
        columns[@intCast(i)] = try readAvroColumn(allocator, reader, i, meta.physical_type, name, n_rows);
    }
    return .{ .columns = columns, .len = n_rows };
}

fn readAvroColumn(
    allocator: std.mem.Allocator,
    reader: avro.Reader,
    index: i32,
    physical: avro.PhysicalType,
    name: []const u8,
    n_rows: usize,
) !Column {
    var col: Column = .{
        .name = name,
        .data_type = switch (physical) {
            .boolean => .boolean,
            .int32 => .int32,
            .int64 => .int64,
            .double => .float64,
            .byte_array => .utf8,
            else => return error.UnsupportedType,
        },
        .len = n_rows,
    };
    switch (physical) {
        .boolean => {
            col.bools = try allocator.alloc(u8, n_rows);
            const got = reader.readAllValues(index, col.bools);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.AvroOpenFailed;
        },
        .int32 => {
            col.i32s = try allocator.alloc(i32, n_rows);
            const got = reader.readAllValues(index, col.i32s);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.AvroOpenFailed;
        },
        .int64 => {
            col.i64s = try allocator.alloc(i64, n_rows);
            const got = reader.readAllValues(index, col.i64s);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.AvroOpenFailed;
        },
        .double => {
            col.f64s = try allocator.alloc(f64, n_rows);
            const got = reader.readAllValues(index, col.f64s);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.AvroOpenFailed;
        },
        .byte_array => {
            const bas = try allocator.alloc(avro.ByteArray, n_rows);
            defer allocator.free(bas);
            const got = reader.readAllValues(index, bas);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.AvroOpenFailed;
            var nbytes: usize = 0;
            for (bas) |ba| nbytes += @intCast(ba.length);
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, n_rows + 1);
            var off: u32 = 0;
            for (bas, 0..) |ba, row| {
                offsets[row] = off;
                const n: usize = @intCast(ba.length);
                if (n > 0) @memcpy(bytes[off..][0..n], ba.data[0..n]);
                off += @intCast(n);
            }
            offsets[n_rows] = off;
            col.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
        else => return error.UnsupportedType,
    }
    return col;
}

fn canStreamQuery(query: sql.Query) bool {
    return query.join == null and !query.hasWindow() and query.order_by.len == 0 and !query.distinct and !query.needsAgg();
}

/// Name of the scan path `execute` would take for this query and these files.
pub fn explainScanMode(query: sql.Query, files: []const iceberg.DataFile) []const u8 {
    if (canStreamQuery(query) and filesAreStreamable(files) and !filesHaveDeletes(files)) return "stream";
    if (filesAreStreamable(files) and !filesHaveDeletes(files) and
        (!query.hasWindow() or (query.order_by.len > 0 and !query.needsAgg())))
    {
        if (query.needsAgg() and query.group_by.len == 0) return "aggregate";
        if (query.needsAgg()) return "hash_aggregate";
        if (topNShape(query)) return "topn";
        if (query.order_by.len > 0) return "sort";
        if (query.distinct) return "distinct";
    }
    if (canParallelFiles(files, query.where)) return "parallel_scan";
    return "scan";
}

fn filesAreStreamable(files: []const iceberg.DataFile) bool {
    for (files) |file| {
        if (file.format != .parquet and file.format != .glacier) return false;
        if (file.bytes != null) return false;
    }
    return true;
}

fn cappedVecSize(cap: usize) i32 {
    const per_row: usize = 64;
    const n = @max(cap / per_row, 1);
    return @intCast(@min(n, 65536));
}

fn executeCapped(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
) !Batch {
    const wanted = try collectScanColumns(allocator, query);
    const cap = spill.memoryCap();
    const vec_size = cappedVecSize(cap);

    if (query.needsAgg() and query.group_by.len == 0 and query.grouping_sets.len == 0) {
        return executeGlobalAgg(allocator, t, files, query, fallback_schema, stats, wanted, vec_size);
    }
    if (query.group_by.len > 1 and dictTextShape(query)) {
        if (try executeMultiDictAgg(allocator, t, files, query, stats, wanted, vec_size)) |batch| return batch;
    }
    if (hashAggFast(query)) {
        return executeHashAgg(allocator, t, files, query, fallback_schema, stats, wanted, vec_size);
    }

    var tmp = try spill.Dir.init(t.allocator, t.io);
    defer tmp.deinit();
    var vec_aa = std.heap.ArenaAllocator.init(t.allocator);
    defer vec_aa.deinit();
    var work_aa = std.heap.ArenaAllocator.init(t.allocator);
    defer work_aa.deinit();

    const mode: CapMode = if (query.needsAgg())
        .hash_agg
    else if (query.order_by.len > 0)
        .order
    else
        .hash_distinct;

    var ctx = CapCtx{
        .allocator = allocator,
        .io = t.io,
        .cap = cap,
        .query = query,
        .tmp = &tmp,
        .vec_aa = &vec_aa,
        .work_aa = &work_aa,
        .mode = mode,
        .run_paths = .empty,
        .part_paths = .{null} ** spill.partition_count,
        .part_writers = .{null} ** spill.partition_count,
        .stats = stats,
    };
    errdefer ctx.closeParts() catch {};

    for (files) |file| {
        try checkCancel();
        if (query.where) |expr| {
            if (iceberg.canSkipFile(file, expr)) {
                if (stats) |s| s.files_pruned += 1;
                continue;
            }
        }
        if (stats) |s| s.files_opened += 1;
        try ctx.ingestFile(t, file, wanted, vec_size);
    }

    try ctx.closeParts();

    if (!ctx.spilled) {
        const scanned: Batch = if (ctx.grow != null) blk: {
            const frozen = try ctx.grow.?.freeze();
            ctx.grow = null;
            break :blk try cloneBatch(allocator, frozen);
        } else if (ctx.schema_batch) |s|
            s
        else if (fallback_schema) |fields|
            try emptyFromSchema(allocator, fields)
        else
            .{ .columns = &.{}, .len = 0 };
        return applyTail(allocator, scanned, query, .{ .where_done = true });
    }

    return ctx.finishSpilled();
}

const CapMode = enum { order, hash_agg, hash_distinct };

const CapCtx = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    cap: usize,
    query: sql.Query,
    tmp: *spill.Dir,
    vec_aa: *std.heap.ArenaAllocator,
    work_aa: *std.heap.ArenaAllocator,
    mode: CapMode,
    grow: ?spill.Grow = null,
    work_bytes: usize = 0,
    spilled: bool = false,
    schema_batch: ?Batch = null,
    metas: []const spill.ColMeta = &.{},
    part_idxs: []const usize = &.{},
    run_paths: std.ArrayList([]const u8),
    part_paths: [spill.partition_count]?[]const u8,
    part_writers: [spill.partition_count]?spill.RunWriter,
    stats: ?*ScanStats = null,

    fn ingestFile(
        self: *CapCtx,
        t: vfs.Transport,
        file: iceberg.DataFile,
        wanted: ?[]const []const u8,
        vec_size: i32,
    ) !void {
        switch (file.format) {
            .parquet => try self.ingestParquet(t, file, wanted, vec_size),
            .glacier => try self.ingestNative(t, file, wanted),
            .avro => return error.UnsupportedType,
        }
    }

    fn ingestParquet(
        self: *CapCtx,
        t: vfs.Transport,
        file: iceberg.DataFile,
        wanted: ?[]const []const u8,
        vec_size: i32,
    ) !void {
        if (comptime builtin.cpu.arch != .wasm32 and !builtin.single_threaded) {
            var scratch = std.heap.ArenaAllocator.init(std.heap.smp_allocator);
            defer scratch.deinit();
            if (try parallelParquetScan(scratch.allocator(), t, file, wanted, self.query.where, self.stats, vec_size)) |batch| {
                if (batch.columns.len > 0) try self.ingestVec(batch);
                return;
            }
        }
        var reader = try parquet.openLocation(self.allocator, t, file.path);
        defer reader.close();
        const picked = try pickParquetColumns(self.allocator, reader, wanted);
        if (picked.len == 0) return error.ColumnNotFound;
        if (self.schema_batch == null) {
            const empty = try emptyFromPicked(self.allocator, reader, picked);
            try self.noteSchema(empty);
        }
        var rg_filter: RgFilter = .{};
        defer rg_filter.deinit();
        var br = try beginParquetBatch(reader, picked, vec_size, self.query.where, self.stats, &rg_filter);
        defer br.close();
        while (try br.next()) |rb_val| {
            var rb = rb_val;
            defer rb.deinit();
            if (rb.numRows() <= 0) continue;
            const va = self.vec_aa.allocator();
            var vec = try batchFromRowBatch(va, reader, rb, picked);
            if (self.query.where) |expr| {
                vec = try filterExpr(va, vec, expr, null);
            }
            if (vec.len == 0) {
                _ = self.vec_aa.reset(.retain_capacity);
                continue;
            }
            try self.ingestVec(vec);
        }
    }

    fn ingestNative(
        self: *CapCtx,
        t: vfs.Transport,
        file: iceberg.DataFile,
        wanted: ?[]const []const u8,
    ) !void {
        var reader = try native.Reader.openLocation(self.allocator, t, file.path);
        defer reader.close();
        while (try reader.nextPage(self.vec_aa.allocator(), wanted, self.query.where)) |page| {
            var vec = page;
            if (vec.len == 0) {
                _ = self.vec_aa.reset(.retain_capacity);
                continue;
            }
            if (self.query.where) |expr| {
                vec = try filterExpr(self.vec_aa.allocator(), vec, expr, null);
            }
            if (vec.len == 0) {
                _ = self.vec_aa.reset(.retain_capacity);
                continue;
            }
            try self.ingestVec(vec);
        }
    }

    fn ingestVec(self: *CapCtx, vec: Batch) !void {
        try self.noteSchema(vec);
        if (self.spilled and self.mode != .order) {
            try self.writeBatchToParts(vec);
            _ = self.vec_aa.reset(.retain_capacity);
            return;
        }

        var row: usize = 0;
        const add = spill.batchBytes(vec);
        if (self.work_bytes + add > self.cap) try self.spillWork();
        if (self.grow == null) {
            self.grow = try spill.Grow.init(self.work_aa.allocator(), self.metas);
        }
        while (row < vec.len) : (row += 1) {
            try self.grow.?.appendBatch(vec, row);
        }
        self.work_bytes += add;
        _ = self.vec_aa.reset(.retain_capacity);

        if (self.work_bytes > self.cap) {
            try self.spillWork();
        }
    }

    fn noteSchema(self: *CapCtx, vec: Batch) !void {
        if (self.schema_batch == null) {
            self.schema_batch = try emptyFromBatch(self.allocator, vec);
        }
        if (self.metas.len == 0 and vec.columns.len > 0) {
            self.metas = try colMetas(self.allocator, vec);
            self.part_idxs = try self.resolveIdxs(vec);
        }
    }

    fn resolveIdxs(self: *CapCtx, vec: Batch) ![]const usize {
        switch (self.mode) {
            .order => return &.{},
            .hash_agg => {
                const idxs = try self.allocator.alloc(usize, self.query.group_by.len);
                for (self.query.group_by, 0..) |name, i| {
                    idxs[i] = vec.columnIndex(name) orelse return error.ColumnNotFound;
                }
                return idxs;
            },
            .hash_distinct => {
                const idxs = try self.allocator.alloc(usize, vec.columns.len);
                for (idxs, 0..) |*slot, i| slot.* = i;
                return idxs;
            },
        }
    }

    fn spillWork(self: *CapCtx) !void {
        if (self.grow == null) return;
        if (self.grow.?.len == 0) {
            self.grow = null;
            return;
        }
        const batch = try self.grow.?.freeze();
        self.grow = null;
        self.spilled = true;
        switch (self.mode) {
            .order => {
                const sorted = try sortBatch(self.work_aa.allocator(), batch, self.query.order_by);
                const path = try self.tmp.nextPath(self.allocator);
                try spill.writeBatch(self.io, path, sorted);
                try self.run_paths.append(self.allocator, path);
            },
            .hash_agg, .hash_distinct => try self.writeBatchToParts(batch),
        }
        self.work_bytes = 0;
        _ = self.work_aa.reset(.retain_capacity);
    }

    fn writeBatchToParts(self: *CapCtx, batch: Batch) !void {
        var row: usize = 0;
        while (row < batch.len) : (row += 1) {
            const key = try encodeKey(self.vec_aa.allocator(), batch, row, self.part_idxs);
            const p: usize = if (self.query.grouping_sets.len > 0)
                0
            else
                @intCast(std.hash.Wyhash.hash(0, key) % @as(u64, spill.partition_count));
            try self.ensurePart(p);
            try self.part_writers[p].?.appendRow(batch, row);
        }
        self.spilled = true;
    }

    fn ensurePart(self: *CapCtx, p: usize) !void {
        if (self.part_writers[p] != null) return;
        const path = try self.tmp.nextPath(self.allocator);
        self.part_paths[p] = path;
        self.part_writers[p] = try spill.RunWriter.create(self.io, path, self.schema_batch.?);
    }

    fn closeParts(self: *CapCtx) !void {
        for (&self.part_writers) |*slot| {
            if (slot.*) |*w| {
                try w.close();
                slot.* = null;
            }
        }
    }

    fn finishSpilled(self: *CapCtx) !Batch {
        switch (self.mode) {
            .order => {
                if (self.grow != null) try self.spillWork();
                const q = self.query;
                const win_push = q.hasWindow() and canPushLimitBeforeWindow(q);
                const plain_push = !q.distinct and !q.needsAgg() and !q.hasWindow();
                const merge_off: u64 = if (plain_push) q.offset orelse 0 else 0;
                const merge_lim: ?u64 = if (plain_push)
                    q.limit
                else if (win_push)
                    (q.offset orelse 0) + q.limit.?
                else
                    null;
                const merged = try mergeRuns(
                    self.allocator,
                    self.io,
                    self.run_paths.items,
                    q.order_by,
                    merge_off,
                    merge_lim,
                    self.schema_batch,
                );
                return applyTail(self.allocator, merged, q, .{
                    .where_done = true,
                    .sort_done = true,
                    .range_done = plain_push,
                });
            },
            .hash_agg => {
                var parts: std.ArrayList(Batch) = .empty;
                for (self.part_paths) |opt| {
                    const path = opt orelse continue;
                    var cur = try spill.Cursor.open(self.allocator, self.io, path);
                    defer cur.close();
                    const grouped = try aggregateFromCursor(self.allocator, &cur, self.query);
                    if (grouped.len > 0) try parts.append(self.allocator, grouped);
                }
                var grouped: Batch = if (parts.items.len == 0)
                    self.schema_batch orelse .{ .columns = &.{}, .len = 0 }
                else if (parts.items.len == 1)
                    parts.items[0]
                else
                    try concatBatches(self.allocator, parts.items);
                if (self.query.having) |expr| {
                    grouped = try filterExpr(self.allocator, grouped, expr, self.query);
                }
                return applyTail(self.allocator, grouped, self.query, .{
                    .where_done = true,
                    .agg_done = true,
                });
            },
            .hash_distinct => {
                var parts: std.ArrayList(Batch) = .empty;
                for (self.part_paths) |opt| {
                    const path = opt orelse continue;
                    var cur = try spill.Cursor.open(self.allocator, self.io, path);
                    defer cur.close();
                    const uniq = try distinctFromCursor(self.allocator, &cur);
                    if (uniq.len > 0) try parts.append(self.allocator, uniq);
                }
                const uniq: Batch = if (parts.items.len == 0)
                    self.schema_batch orelse .{ .columns = &.{}, .len = 0 }
                else if (parts.items.len == 1)
                    parts.items[0]
                else
                    try concatBatches(self.allocator, parts.items);
                return applyTail(self.allocator, uniq, self.query, .{
                    .where_done = true,
                    .distinct_done = true,
                });
            },
        }
    }
};

fn aggIsDistinct(query: sql.Query) bool {
    for (query.items) |item| {
        if (item == .agg and item.agg.distinct) return true;
    }
    return false;
}

fn hashAggFast(query: sql.Query) bool {
    if (query.grouping_sets.len != 0 or query.group_by.len != 1 or query.hasWindow()) return false;
    if (aggIsDistinct(query)) return false;
    for (query.items) |item| {
        switch (item) {
            .agg, .column, .grouping => {},
            else => return false,
        }
    }
    return true;
}

/// Several dictionary text keys, plus count/sum/avg/min/max of numbers.
/// The scan groups by dictionary index and turns an index into text once per group.
fn dictTextShape(query: sql.Query) bool {
    if (query.where != null or query.group_by.len == 0 or query.grouping_sets.len != 0 or query.hasWindow()) return false;
    if (aggIsDistinct(query)) return false;
    for (query.items) |item| {
        switch (item) {
            .column => |c| {
                var found = false;
                for (query.group_by) |g| if (colSame(g, c.name)) {
                    found = true;
                };
                if (!found) return false;
            },
            .grouping => {},
            .agg => |agg| {
                if (agg.kind == .count and agg.arg == null) continue;
                switch (agg.kind) {
                    .sum, .avg, .min, .max => if (agg.arg == null) return false,
                    else => return false,
                }
            },
            else => return false,
        }
    }
    return true;
}

const SimplePred = struct {
    name: []const u8,
    op: sql.CmpOp,
    lit: sql.Literal,
};

fn simplePred(expr: *const sql.BoolExpr) ?SimplePred {
    if (expr.* != .cmp) return null;
    const c = expr.cmp;
    if (sql.asColumn(c.left)) |name| {
        if (sql.asLiteral(c.right)) |lit| return .{ .name = name, .op = c.op, .lit = lit };
    }
    if (sql.asColumn(c.right)) |name| {
        if (sql.asLiteral(c.left)) |lit| return .{ .name = name, .op = flipCmp(c.op), .lit = lit };
    }
    return null;
}

fn colSame(a: []const u8, b: []const u8) bool {
    if (std.ascii.eqlIgnoreCase(a, b)) return true;
    const at = if (std.mem.lastIndexOfScalar(u8, a, '.')) |d| a[d + 1 ..] else a;
    const bt = if (std.mem.lastIndexOfScalar(u8, b, '.')) |d| b[d + 1 ..] else b;
    return std.ascii.eqlIgnoreCase(at, bt);
}

fn arrowIsNull(nulls: ?[*]const u8, i: usize) bool {
    const p = nulls orelse return false;
    const bit: u8 = (p[i >> 3] >> @intCast(i & 7)) & 1;
    return bit == 0;
}

fn bitmapHasNull(nulls: ?[*]const u8, n: usize) bool {
    if (nulls == null or n == 0) return false;
    var i: usize = 0;
    while (i < n) : (i += 1) {
        if (arrowIsNull(nulls, i)) return true;
    }
    return false;
}

fn cmpI64(op: sql.CmpOp, v: i64, lit: i64) bool {
    return switch (op) {
        .eq => v == lit,
        .ne => v != lit,
        .lt => v < lit,
        .le => v <= lit,
        .gt => v > lit,
        .ge => v >= lit,
    };
}

fn cmpBytes(op: sql.CmpOp, a: []const u8, b: []const u8) bool {
    const ord = std.mem.order(u8, a, b);
    return switch (op) {
        .eq => ord == .eq,
        .ne => ord != .eq,
        .lt => ord == .lt,
        .le => ord != .gt,
        .gt => ord == .gt,
        .ge => ord != .lt,
    };
}

fn textPredKeep(pred: ScanPred, s: []const u8) ?bool {
    const hit: bool = switch (pred.form) {
        .cmp => switch (pred.lit) {
            .string => |lit| cmpBytes(pred.op, s, lit),
            .null => return false,
            else => return null,
        },
        .inset => blk: {
            var saw_null = false;
            var any = false;
            for (pred.values) |v| switch (v) {
                .null => saw_null = true,
                .string => |lit| if (std.mem.eql(u8, s, lit)) {
                    any = true;
                },
                else => return null,
            };
            if (saw_null and pred.negated) return false;
            break :blk any;
        },
        .between => blk: {
            if (pred.lo == .null or pred.hi == .null) return false;
            const lo = switch (pred.lo) {
                .string => |x| x,
                else => return null,
            };
            const hi = switch (pred.hi) {
                .string => |x| x,
                else => return null,
            };
            break :blk std.mem.order(u8, s, lo) != .lt and std.mem.order(u8, s, hi) != .gt;
        },
        .like => likeMatch(s, pred.pattern, pred.escape, pred.fold),
    };
    return if (pred.negated) !hit else hit;
}

fn cmpF64(op: sql.CmpOp, v: f64, lit: f64) bool {
    return switch (op) {
        .eq => v == lit,
        .ne => v != lit,
        .lt => v < lit,
        .le => v <= lit,
        .gt => v > lit,
        .ge => v >= lit,
    };
}

const ScanPred = struct {
    name: []const u8,
    form: enum { cmp, inset, between, like },
    negated: bool = false,
    op: sql.CmpOp = .eq,
    lit: sql.Literal = .null,
    values: []const sql.Literal = &.{},
    lo: sql.Literal = .null,
    hi: sql.Literal = .null,
    pattern: []const u8 = &.{},
    escape: u8 = 0,
    fold: bool = false,
};

fn scanPred(expr: *const sql.BoolExpr) ?ScanPred {
    switch (expr.*) {
        .@"not" => |inner| {
            var pred = scanPred(inner) orelse return null;
            pred.negated = !pred.negated;
            return pred;
        },
        .cmp => {
            const s = simplePred(expr) orelse return null;
            return .{ .name = s.name, .form = .cmp, .op = s.op, .lit = s.lit };
        },
        .in_list => |p| {
            const name = switch (p.left) {
                .column => |n| n,
                .agg => return null,
            };
            return .{
                .name = name,
                .form = .inset,
                .negated = p.negated,
                .values = p.values,
            };
        },
        .between => |b| {
            const name = switch (b.left) {
                .column => |n| n,
                .agg => return null,
            };
            return .{
                .name = name,
                .form = .between,
                .negated = b.negated,
                .lo = b.lo,
                .hi = b.hi,
            };
        },
        .like => |p| {
            const name = switch (p.left) {
                .column => |n| n,
                .agg => return null,
            };
            return .{
                .name = name,
                .form = .like,
                .negated = p.negated,
                .pattern = p.pattern,
                .escape = p.escape,
                .fold = p.fold,
            };
        },
        else => return null,
    }
}

const ReadyPred = struct {
    mode: enum { none, all, cmp_i, cmp_f, in_i, in_f, between_i, between_f } = .all,
    flip: bool = false,
    op: sql.CmpOp = .eq,
    bound_i: i64 = 0,
    bound_f: f64 = 0,
    lo_i: i64 = 0,
    hi_i: i64 = 0,
    lo_f: f64 = 0,
    hi_f: f64 = 0,
    ints: []const i64 = &.{},
    floats: []const f64 = &.{},
    bits: []u64 = &.{},
    bit_lo: i64 = 0,
    bit_n: u64 = 0,

    fn keepI(self: ReadyPred, v: i64) bool {
        const hit = switch (self.mode) {
            .none => false,
            .all => true,
            .cmp_i => cmpI64(self.op, v, self.bound_i),
            .cmp_f => cmpF64(self.op, @floatFromInt(v), self.bound_f),
            .in_i => self.inI(v) or (self.floats.len > 0 and self.inF(@floatFromInt(v))),
            .in_f => self.inF(@floatFromInt(v)),
            .between_i => v >= self.lo_i and v <= self.hi_i,
            .between_f => blk: {
                const f: f64 = @floatFromInt(v);
                break :blk f >= self.lo_f and f <= self.hi_f;
            },
        };
        return if (self.flip) !hit else hit;
    }

    fn keepF(self: ReadyPred, v: f64) bool {
        const hit = switch (self.mode) {
            .none => false,
            .all => true,
            .cmp_i => cmpF64(self.op, v, @floatFromInt(self.bound_i)),
            .cmp_f => cmpF64(self.op, v, self.bound_f),
            .in_i => blk: {
                const n = exactI64(v) orelse break :blk false;
                break :blk self.inI(n);
            },
            .in_f => self.inF(v),
            .between_i => v >= @as(f64, @floatFromInt(self.lo_i)) and v <= @as(f64, @floatFromInt(self.hi_i)),
            .between_f => v >= self.lo_f and v <= self.hi_f,
        };
        return if (self.flip) !hit else hit;
    }

    fn inI(self: ReadyPred, v: i64) bool {
        if (self.bit_n != 0) {
            if (v < self.bit_lo) return false;
            const delta = std.math.sub(i64, v, self.bit_lo) catch return false;
            if (delta < 0) return false;
            const d: u64 = @intCast(delta);
            if (d >= self.bit_n) return false;
            return (self.bits[@intCast(d >> 6)] >> @intCast(d & 63)) & 1 == 1;
        }
        return searchI64(self.ints, v);
    }

    fn inF(self: ReadyPred, v: f64) bool {
        return searchF64(self.floats, v);
    }
};

fn exactI64(f: f64) ?i64 {
    if (!std.math.isFinite(f)) return null;
    if (f < -9223372036854775808.0 or f >= 9223372036854775808.0) return null;
    const t = @trunc(f);
    if (t != f) return null;
    const n: i64 = @intFromFloat(t);
    if (@as(f64, @floatFromInt(n)) != f) return null;
    return n;
}

fn litF64(lit: sql.Literal) ?f64 {
    return switch (lit) {
        .int => |n| @floatFromInt(n),
        .float => |f| if (std.math.isNan(f)) null else f,
        .string, .null => null,
    };
}

fn lessI64(_: void, a: i64, b: i64) bool {
    return a < b;
}

fn lessF64(_: void, a: f64, b: f64) bool {
    return a < b;
}

fn searchI64(items: []const i64, v: i64) bool {
    var lo: usize = 0;
    var hi: usize = items.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (items[mid] == v) return true;
        if (items[mid] < v) lo = mid + 1 else hi = mid;
    }
    return false;
}

fn searchF64(items: []const f64, v: f64) bool {
    var lo: usize = 0;
    var hi: usize = items.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        const m = items[mid];
        if (m == v) return true;
        if (m < v) lo = mid + 1 else hi = mid;
    }
    return false;
}

fn sortUniqueI64(s: []i64) []i64 {
    if (s.len == 0) return s;
    std.mem.sort(i64, s, {}, lessI64);
    var n: usize = 0;
    for (s) |v| {
        if (n == 0 or s[n - 1] != v) {
            s[n] = v;
            n += 1;
        }
    }
    return s[0..n];
}

fn sortUniqueF64(s: []f64) []f64 {
    if (s.len == 0) return s;
    std.mem.sort(f64, s, {}, lessF64);
    var n: usize = 0;
    for (s) |v| {
        if (n == 0 or s[n - 1] != v) {
            s[n] = v;
            n += 1;
        }
    }
    return s[0..n];
}

const BitSet = struct { bits: []u64 = &.{}, lo: i64 = 0, n: u64 = 0 };

fn fillBits(alloc: std.mem.Allocator, ints: []const i64) !BitSet {
    const empty = BitSet{};
    if (ints.len == 0) return empty;
    const lo = ints[0];
    const hi = ints[ints.len - 1];
    const span = std.math.sub(i64, hi, lo) catch return empty;
    if (span < 0 or span > 65536) return empty;
    const nbits: u64 = @intCast(span + 1);
    const nwords: usize = @intCast((nbits + 63) / 64);
    const bits = try alloc.alloc(u64, nwords);
    @memset(bits, 0);
    for (ints) |v| {
        const d: u64 = @intCast(v - lo);
        bits[@intCast(d >> 6)] |= @as(u64, 1) << @intCast(d & 63);
    }
    return .{ .bits = bits, .lo = lo, .n = nbits };
}

fn prepareScan(
    pred: ScanPred,
    as_float: bool,
    wide_int: bool,
    date_col: bool,
    alloc: std.mem.Allocator,
) !?ReadyPred {
    switch (pred.form) {
        .cmp => {
            const sp = SimplePred{ .name = pred.name, .op = pred.op, .lit = pred.lit };
            if (as_float) {
                const b = predBoundF64(sp) orelse return null;
                return .{ .mode = .cmp_f, .flip = pred.negated, .op = pred.op, .bound_f = b };
            }
            const b = predBoundI64(sp, date_col) orelse return null;
            return .{ .mode = .cmp_i, .flip = pred.negated, .op = pred.op, .bound_i = b };
        },
        .between => {
            if (pred.lo == .null or pred.hi == .null) return .{ .mode = .none };
            if (as_float) {
                const lo = litF64(pred.lo) orelse return null;
                const hi = litF64(pred.hi) orelse return null;
                return .{ .mode = .between_f, .flip = pred.negated, .lo_f = lo, .hi_f = hi };
            }
            const lo_i = litExactI64(pred.lo, date_col);
            const hi_i = litExactI64(pred.hi, date_col);
            if (lo_i != null and hi_i != null) {
                return .{ .mode = .between_i, .flip = pred.negated, .lo_i = lo_i.?, .hi_i = hi_i.? };
            }
            if (wide_int) return null;
            const lo = litF64(pred.lo) orelse return null;
            const hi = litF64(pred.hi) orelse return null;
            return .{ .mode = .between_f, .flip = pred.negated, .lo_f = lo, .hi_f = hi };
        },
        .inset => {
            var exact: std.ArrayList(i64) = .empty;
            var fuzzy: std.ArrayList(f64) = .empty;
            var saw_null = false;
            for (pred.values) |lit| {
                switch (lit) {
                    .null => saw_null = true,
                    .int => |n| {
                        if (as_float) try fuzzy.append(alloc, @floatFromInt(n)) else try exact.append(alloc, n);
                    },
                    .float => |f| {
                        if (std.math.isNan(f)) continue;
                        if (as_float) {
                            try fuzzy.append(alloc, f);
                        } else if (exactI64(f)) |n| {
                            try exact.append(alloc, n);
                        } else {
                            if (wide_int or !std.math.isFinite(f)) return null;
                            try fuzzy.append(alloc, f);
                        }
                    },
                    .string => |s| {
                        if (!date_col or as_float) return null;
                        const d = parseIsoDate(s) orelse return null;
                        try exact.append(alloc, d);
                    },
                }
            }
            if (saw_null and pred.negated) return .{ .mode = .none };
            if (exact.items.len == 0 and fuzzy.items.len == 0) {
                return .{ .mode = if (pred.negated and !saw_null) .all else .none };
            }
            const ints = sortUniqueI64(exact.items);
            const floats = sortUniqueF64(fuzzy.items);
            if (as_float) {
                return .{ .mode = .in_f, .flip = pred.negated, .floats = floats };
            }
            const bits = try fillBits(alloc, ints);
            return .{
                .mode = .in_i,
                .flip = pred.negated,
                .ints = ints,
                .floats = floats,
                .bits = bits.bits,
                .bit_lo = bits.lo,
                .bit_n = bits.n,
            };
        },
        .like => return null,
    }
}

fn litExactI64(lit: sql.Literal, date_col: bool) ?i64 {
    return switch (lit) {
        .int => |n| n,
        .float => |f| exactI64(f),
        .string => |s| if (date_col) parseIsoDate(s) else null,
        .null => null,
    };
}

fn parseIsoDate(s: []const u8) ?i64 {
    if (s.len != 10 or s[4] != '-' or s[7] != '-') return null;
    const y = std.fmt.parseInt(i64, s[0..4], 10) catch return null;
    const m = std.fmt.parseInt(u32, s[5..7], 10) catch return null;
    const d = std.fmt.parseInt(u32, s[8..10], 10) catch return null;
    if (m < 1 or m > 12 or d < 1) return null;
    const dim: u32 = switch (m) {
        1, 3, 5, 7, 8, 10, 12 => 31,
        4, 6, 9, 11 => 30,
        2 => blk: {
            const leap = @mod(y, 4) == 0 and (@mod(y, 100) != 0 or @mod(y, 400) == 0);
            break :blk if (leap) @as(u32, 29) else 28;
        },
        else => return null,
    };
    if (d > dim) return null;
    return unixDaysFromCivil(y, m, d) catch null;
}

fn predBoundI64(pred: SimplePred, date_col: bool) ?i64 {
    return switch (pred.lit) {
        .int => |n| n,
        .float => |f| blk: {
            if (f < -(1 << 53) or f > (1 << 53)) return null;
            break :blk @as(i64, @intFromFloat(f));
        },
        .string => |s| if (date_col) parseIsoDate(s) else null,
        .null => null,
    };
}

fn predBoundF64(pred: SimplePred) ?f64 {
    return switch (pred.lit) {
        .int => |n| @floatFromInt(n),
        .float => |f| f,
        .string, .null => null,
    };
}

fn dictMask(col: NumCol, ready: ReadyPred, as_float: bool, alloc: std.mem.Allocator) ![]u8 {
    const nd: usize = switch (col.kind) {
        .i32 => col.i32s.len,
        .i64 => col.i64s.len,
        .f32 => col.f32s.len,
        .f64 => col.f64s.len,
    };
    const pass = try alloc.alloc(u8, nd);
    var i: usize = 0;
    while (i < nd) : (i += 1) {
        if (as_float) {
            const v: f64 = switch (col.kind) {
                .f64 => if (i >= col.f64s.len) return error.ParquetOpenFailed else col.f64s[i],
                .f32 => if (i >= col.f32s.len) return error.ParquetOpenFailed else col.f32s[i],
                .i32 => if (i >= col.i32s.len) return error.ParquetOpenFailed else @floatFromInt(col.i32s[i]),
                .i64 => if (i >= col.i64s.len) return error.ParquetOpenFailed else @floatFromInt(col.i64s[i]),
            };
            pass[i] = if (ready.keepF(v)) 1 else 0;
        } else {
            const v: i64 = switch (col.kind) {
                .i32 => if (i >= col.i32s.len) return error.ParquetOpenFailed else col.i32s[i],
                .i64 => if (i >= col.i64s.len) return error.ParquetOpenFailed else col.i64s[i],
                else => return error.ParquetOpenFailed,
            };
            pass[i] = if (ready.keepI(v)) 1 else 0;
        }
    }
    return pass;
}

fn bumpAccs(accs: []NumAcc, cols: []const NumCol, row: usize) !void {
    for (accs) |*a| {
        if (a.col) |ci| try takeNum(a, cols[ci], row) else a.count += 1;
    }
}

const NumCol = struct {
    nulls: ?[*]const u8 = null,
    n: usize,
    kind: enum { i32, i64, f32, f64 },
    i32s: []const i32 = &.{},
    i64s: []const i64 = &.{},
    f32s: []const f32 = &.{},
    f64s: []const f64 = &.{},
    idx: []const u32 = &.{},
    dict: bool = false,
    hist: bool = false,
    is_date: bool = false,
    is_decimal: bool = false,
    dec_scale: i32 = 0,
    dec_prec: i32 = 0,

    fn atI64(self: NumCol, i: usize) ?i64 {
        if (arrowIsNull(self.nulls, i)) return null;
        if (self.dict) {
            const ix = self.idx[i];
            return switch (self.kind) {
                .i32 => if (ix >= self.i32s.len) null else self.i32s[ix],
                .i64 => if (ix >= self.i64s.len) null else self.i64s[ix],
                .f32, .f64 => null,
            };
        }
        return switch (self.kind) {
            .i32 => self.i32s[i],
            .i64 => self.i64s[i],
            else => null,
        };
    }

    fn atF64(self: NumCol, i: usize) ?f64 {
        if (arrowIsNull(self.nulls, i)) return null;
        if (self.dict) {
            const ix = self.idx[i];
            return switch (self.kind) {
                .f64 => if (ix >= self.f64s.len) null else self.f64s[ix],
                .f32 => if (ix >= self.f32s.len) null else self.f32s[ix],
                .i32 => if (ix >= self.i32s.len) null else @floatFromInt(self.i32s[ix]),
                .i64 => if (ix >= self.i64s.len) null else @floatFromInt(self.i64s[ix]),
            };
        }
        return switch (self.kind) {
            .f64 => self.f64s[i],
            .f32 => self.f32s[i],
            .i32 => @floatFromInt(self.i32s[i]),
            .i64 => @floatFromInt(self.i64s[i]),
        };
    }
};

fn alignedSlice(comptime T: type, ptr: [*]const u8, n: usize) []const T {
    const p: [*]const T = @ptrCast(@alignCast(ptr));
    return p[0..n];
}

fn numSlice(comptime T: type, alloc: std.mem.Allocator, ptr: [*]const u8, n: usize) ![]const T {
    if (n == 0) return &.{};
    if (@intFromPtr(ptr) % @alignOf(T) == 0) return alignedSlice(T, ptr, n);
    const bytes = n * @sizeOf(T);
    const raw = try alloc.alloc(u8, bytes);
    @memcpy(raw, ptr[0..bytes]);
    return alignedSlice(T, raw.ptr, n);
}

fn loadDictFixed(comptime T: type, dict: parquet.RowBatch.DictCol, alloc: std.mem.Allocator) ![]T {
    const n: usize = @intCast(dict.dict_count);
    const width = @sizeOf(T);
    const out = try alloc.alloc(T, n);
    var i: usize = 0;
    while (i < n) : (i += 1) {
        const p = dict.dict_ptr + i * width;
        out[i] = switch (T) {
            i32 => std.mem.readInt(i32, p[0..4], .little),
            i64 => std.mem.readInt(i64, p[0..8], .little),
            f32 => @bitCast(std.mem.readInt(u32, p[0..4], .little)),
            f64 => @bitCast(std.mem.readInt(u64, p[0..8], .little)),
            else => @compileError("dict width"),
        };
    }
    return out;
}

fn loadNumCol(
    alloc: std.mem.Allocator,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    picked_i: usize,
    file_col: i32,
) !?NumCol {
    const meta = reader.column(file_col) orelse return error.ParquetOpenFailed;
    const logical = parquet.columnLogical(reader, file_col);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);
    if (lid == .timestamp or lid == .uuid) return null;
    const dec = lid == .decimal;
    if (dec and meta.physical_type != .int32 and meta.physical_type != .int64) return null;
    const is_date = lid == .date;
    if (rb.columnDictionary(@intCast(picked_i))) |dict| {
        if (dict.offsets != null) return null;
        const n: usize = if (dict.histogram) @intCast(dict.nrows) else dict.indices.len;
        var col: ?NumCol = switch (meta.physical_type) {
            .int32 => .{ .n = n, .kind = .i32, .dict = true, .hist = dict.histogram, .idx = dict.indices, .nulls = dict.nulls, .i32s = try loadDictFixed(i32, dict, alloc) },
            .int64 => .{ .n = n, .kind = .i64, .dict = true, .hist = dict.histogram, .idx = dict.indices, .nulls = dict.nulls, .i64s = try loadDictFixed(i64, dict, alloc) },
            .float => .{ .n = n, .kind = .f32, .dict = true, .idx = dict.indices, .nulls = dict.nulls, .f32s = try loadDictFixed(f32, dict, alloc) },
            .double => .{ .n = n, .kind = .f64, .dict = true, .idx = dict.indices, .nulls = dict.nulls, .f64s = try loadDictFixed(f64, dict, alloc) },
            else => null,
        };
        if (col) |*c| {
            c.is_date = is_date and (c.kind == .i32 or c.kind == .i64);
            if (dec) {
                c.is_decimal = true;
                c.dec_scale = logical.scale;
                c.dec_prec = logical.precision;
            }
        }
        return col;
    }
    const vals = rb.columnValues(@intCast(picked_i)) catch return null;
    if (vals.n < 0) return null;
    const n: usize = @intCast(vals.n);
    if (n == 0) return .{
        .n = 0,
        .kind = if (meta.physical_type == .int32) .i32 else .i64,
        .is_date = is_date,
        .is_decimal = dec,
        .dec_scale = if (dec) logical.scale else 0,
        .dec_prec = if (dec) logical.precision else 0,
    };
    var col: ?NumCol = switch (meta.physical_type) {
        .int32 => .{ .n = n, .kind = .i32, .nulls = vals.nulls, .i32s = try numSlice(i32, alloc, vals.ptr, n) },
        .int64 => .{ .n = n, .kind = .i64, .nulls = vals.nulls, .i64s = try numSlice(i64, alloc, vals.ptr, n) },
        .float => .{ .n = n, .kind = .f32, .nulls = vals.nulls, .f32s = try numSlice(f32, alloc, vals.ptr, n) },
        .double => .{ .n = n, .kind = .f64, .nulls = vals.nulls, .f64s = try numSlice(f64, alloc, vals.ptr, n) },
        else => null,
    };
    if (col) |*c| {
        c.is_date = is_date and (c.kind == .i32 or c.kind == .i64);
        if (dec) {
            c.is_decimal = true;
            c.dec_scale = logical.scale;
            c.dec_prec = logical.precision;
        }
    }
    return col;
}

fn findPicked(reader: parquet.Reader, picked: []const i32, name: []const u8) ?usize {
    for (picked, 0..) |file_col, i| {
        const meta = reader.column(file_col) orelse continue;
        if (colSame(meta.name, name)) return i;
    }
    return null;
}

fn dictIntAt(col: NumCol, ix: u32) ?i64 {
    return switch (col.kind) {
        .i32 => if (ix >= col.i32s.len) null else col.i32s[ix],
        .i64 => if (ix >= col.i64s.len) null else col.i64s[ix],
        else => null,
    };
}

const NumAcc = struct {
    kind: sql.AggKind,
    col: ?usize,
    is_float: bool = false,
    count: u64 = 0,
    sum_i: i128 = 0,
    sum_f: f64 = 0,
    min_i: i64 = 0,
    max_i: i64 = 0,
    min_f: f64 = 0,
    max_f: f64 = 0,
    seen: bool = false,
    is_date: bool = false,
    is_decimal: bool = false,
    min_d: i128 = 0,
    max_d: i128 = 0,
    dec_scale: i32 = 0,
    dec_prec: i32 = 0,
};

fn commitNumAcc(st: *AggState, a: NumAcc) !void {
    switch (a.kind) {
        .count => st.count += a.count,
        .sum, .avg => {
            st.count += a.count;
            st.inited = true;
            if (a.is_decimal) {
                st.is_decimal = true;
                st.decimal_precision = a.dec_prec;
                st.decimal_scale = a.dec_scale;
                st.sum_d = try addI128(st.sum_d, a.sum_i);
                const scale = pow10i128(a.dec_scale);
                st.sum_f += @as(f64, @floatFromInt(a.sum_i)) / @as(f64, @floatFromInt(scale));
            } else if (a.is_float) {
                st.is_float = true;
                st.sum_f += a.sum_f;
            } else {
                st.sum_w = try addI128(st.sum_w, a.sum_i);
                st.sum_f = @floatFromInt(st.sum_w);
            }
        },
        .min => {
            if (!a.seen) return;
            st.count += a.count;
            if (a.is_date) st.is_date = true;
            if (a.is_decimal) {
                st.is_decimal = true;
                st.decimal_precision = a.dec_prec;
                st.decimal_scale = a.dec_scale;
                if (!st.inited or a.min_d < st.min_d) st.min_d = a.min_d;
                st.inited = true;
                return;
            }
            if (a.is_float) {
                st.is_float = true;
                if (!st.inited or a.min_f < st.min_f) st.min_f = a.min_f;
            } else if (!st.inited or a.min_i < st.min_i) st.min_i = a.min_i;
            st.inited = true;
        },
        .max => {
            if (!a.seen) return;
            st.count += a.count;
            if (a.is_date) st.is_date = true;
            if (a.is_decimal) {
                st.is_decimal = true;
                st.decimal_precision = a.dec_prec;
                st.decimal_scale = a.dec_scale;
                if (!st.inited or a.max_d > st.max_d) st.max_d = a.max_d;
                st.inited = true;
                return;
            }
            if (a.is_float) {
                st.is_float = true;
                if (!st.inited or a.max_f > st.max_f) st.max_f = a.max_f;
            } else if (!st.inited or a.max_i > st.max_i) st.max_i = a.max_i;
            st.inited = true;
        },
    }
}

fn sumDictI64(idx: []const u32, dict: []const i64) !i128 {
    if (dict.len == 0 or idx.len == 0) return 0;
    const n = dict.len;
    if (n <= 4096 and n * 16 < idx.len) {
        var counts = [_]u32{0} ** 4096;
        const p = idx.ptr;
        var i: usize = 0;
        const end = idx.len & ~@as(usize, 7);
        while (i < end) : (i += 8) {
            if ((i & 65535) == 0) try checkCancel();
            const k0 = p[i];
            const k1 = p[i + 1];
            const k2 = p[i + 2];
            const k3 = p[i + 3];
            const k4 = p[i + 4];
            const k5 = p[i + 5];
            const k6 = p[i + 6];
            const k7 = p[i + 7];
            if (k0 >= n or k1 >= n or k2 >= n or k3 >= n or k4 >= n or k5 >= n or k6 >= n or k7 >= n) {
                return error.ParquetOpenFailed;
            }
            counts[k0] += 1;
            counts[k1] += 1;
            counts[k2] += 1;
            counts[k3] += 1;
            counts[k4] += 1;
            counts[k5] += 1;
            counts[k6] += 1;
            counts[k7] += 1;
        }
        while (i < idx.len) : (i += 1) {
            const k = p[i];
            if (k >= n) return error.ParquetOpenFailed;
            counts[k] += 1;
        }
        var sum: i128 = 0;
        var d: usize = 0;
        while (d < n) : (d += 1) sum += @as(i128, dict[d]) * @as(i128, counts[d]);
        return sum;
    }
    var s0: i128 = 0;
    var s1: i128 = 0;
    var s2: i128 = 0;
    var s3: i128 = 0;
    const p = idx.ptr;
    var i: usize = 0;
    while (i + 4 <= idx.len) : (i += 4) {
        if ((i & 65535) == 0) try checkCancel();
        const a = p[i];
        const b = p[i + 1];
        const c = p[i + 2];
        const e = p[i + 3];
        if (a >= n or b >= n or c >= n or e >= n) return error.ParquetOpenFailed;
        s0 += @as(i128, dict[a]);
        s1 += @as(i128, dict[b]);
        s2 += @as(i128, dict[c]);
        s3 += @as(i128, dict[e]);
    }
    while (i < idx.len) : (i += 1) {
        const k = p[i];
        if (k >= n) return error.ParquetOpenFailed;
        s0 += @as(i128, dict[k]);
    }
    return s0 + s1 + s2 + s3;
}

fn sumDictI32(idx: []const u32, dict: []const i32) !i128 {
    if (dict.len == 0 or idx.len == 0) return 0;
    const n = dict.len;
    if (n <= 4096 and n * 16 < idx.len) {
        var counts = [_]u32{0} ** 4096;
        const p = idx.ptr;
        var i: usize = 0;
        const end = idx.len & ~@as(usize, 7);
        while (i < end) : (i += 8) {
            if ((i & 65535) == 0) try checkCancel();
            const k0 = p[i];
            const k1 = p[i + 1];
            const k2 = p[i + 2];
            const k3 = p[i + 3];
            const k4 = p[i + 4];
            const k5 = p[i + 5];
            const k6 = p[i + 6];
            const k7 = p[i + 7];
            if (k0 >= n or k1 >= n or k2 >= n or k3 >= n or k4 >= n or k5 >= n or k6 >= n or k7 >= n) {
                return error.ParquetOpenFailed;
            }
            counts[k0] += 1;
            counts[k1] += 1;
            counts[k2] += 1;
            counts[k3] += 1;
            counts[k4] += 1;
            counts[k5] += 1;
            counts[k6] += 1;
            counts[k7] += 1;
        }
        while (i < idx.len) : (i += 1) {
            const k = p[i];
            if (k >= n) return error.ParquetOpenFailed;
            counts[k] += 1;
        }
        var sum: i128 = 0;
        var d: usize = 0;
        while (d < n) : (d += 1) sum += @as(i128, dict[d]) * @as(i128, counts[d]);
        return sum;
    }
    var s0: i128 = 0;
    const p = idx.ptr;
    var i: usize = 0;
    while (i < idx.len) : (i += 1) {
        if ((i & 65535) == 0) try checkCancel();
        const k = p[i];
        if (k >= n) return error.ParquetOpenFailed;
        s0 += @as(i128, dict[k]);
    }
    return s0;
}

fn sumI64s(xs: []const i64) !i128 {
    var s0: i128 = 0;
    var s1: i128 = 0;
    var s2: i128 = 0;
    var s3: i128 = 0;
    var i: usize = 0;
    while (i + 4 <= xs.len) : (i += 4) {
        if ((i & 65535) == 0) try checkCancel();
        s0 += @as(i128, xs[i]);
        s1 += @as(i128, xs[i + 1]);
        s2 += @as(i128, xs[i + 2]);
        s3 += @as(i128, xs[i + 3]);
    }
    while (i < xs.len) : (i += 1) s0 += @as(i128, xs[i]);
    return s0 + s1 + s2 + s3;
}

fn sumI32s(xs: []const i32) !i128 {
    var s0: i128 = 0;
    var s1: i128 = 0;
    var s2: i128 = 0;
    var s3: i128 = 0;
    var i: usize = 0;
    while (i + 4 <= xs.len) : (i += 4) {
        if ((i & 65535) == 0) try checkCancel();
        s0 += @as(i128, xs[i]);
        s1 += @as(i128, xs[i + 1]);
        s2 += @as(i128, xs[i + 2]);
        s3 += @as(i128, xs[i + 3]);
    }
    while (i < xs.len) : (i += 1) s0 += @as(i128, xs[i]);
    return s0 + s1 + s2 + s3;
}

fn extremeI64(xs: []const i64, max: bool) !i64 {
    var m: i64 = xs[0];
    var i: usize = 1;
    while (i < xs.len) : (i += 1) {
        if ((i & 65535) == 0) try checkCancel();
        const v = xs[i];
        m = if (max) @max(m, v) else @min(m, v);
    }
    return m;
}

fn extremeI32(xs: []const i32, max: bool) !i32 {
    var m: i32 = xs[0];
    var i: usize = 1;
    while (i < xs.len) : (i += 1) {
        if ((i & 65535) == 0) try checkCancel();
        const v = xs[i];
        m = if (max) @max(m, v) else @min(m, v);
    }
    return m;
}

fn denseValid(nulls: ?[*]const u8, n: usize) bool {
    const p = nulls orelse return true;
    var i: usize = 0;
    while (i + 8 <= n) : (i += 8) {
        if (p[i >> 3] != 0xff) return false;
    }
    while (i < n) : (i += 1) {
        if (arrowIsNull(p, i)) return false;
    }
    return true;
}

fn plainCols(accs: []const NumAcc, cols: []const NumCol) bool {
    for (accs) |a| {
        const ci = a.col orelse continue;
        if (ci >= cols.len) return false;
        const c = cols[ci];
        if (c.n == 0 or !denseValid(c.nulls, c.n)) return false;
        if (c.dict and (a.kind == .min or a.kind == .max)) return false;
        if (c.dict and c.kind != .i32 and c.kind != .i64) return false;
        if (c.hist) {
            const dn: usize = switch (c.kind) {
                .i64 => c.i64s.len,
                .i32 => c.i32s.len,
                else => return false,
            };
            if (c.idx.len != dn) return false;
            continue;
        }
        if (c.dict) {
            if (c.idx.len != c.n) return false;
            continue;
        }
        const got: usize = switch (c.kind) {
            .i64 => c.i64s.len,
            .i32 => c.i32s.len,
            .f64 => c.f64s.len,
            .f32 => c.f32s.len,
        };
        if (got != c.n) return false;
    }
    return true;
}

fn accumPlain(a: *NumAcc, col: NumCol) !void {
    switch (a.kind) {
        .count => a.count += col.n,
        .sum, .avg => {
            if (col.hist) {
                var sum: i128 = 0;
                switch (col.kind) {
                    .i64 => for (col.i64s, col.idx) |v, k| {
                        sum += @as(i128, v) * @as(i128, k);
                    },
                    .i32 => for (col.i32s, col.idx) |v, k| {
                        sum += @as(i128, v) * @as(i128, k);
                    },
                    else => return error.ParquetOpenFailed,
                }
                a.sum_i = try addI128(a.sum_i, sum);
                a.count += col.n;
                return;
            }
            if (col.dict) {
                const sum: i128 = switch (col.kind) {
                    .i64 => try sumDictI64(col.idx, col.i64s),
                    .i32 => try sumDictI32(col.idx, col.i32s),
                    else => return error.ParquetOpenFailed,
                };
                a.sum_i = try addI128(a.sum_i, sum);
                a.count += col.n;
                return;
            }
            const sum: i128 = switch (col.kind) {
                .i64 => try sumI64s(col.i64s),
                .i32 => try sumI32s(col.i32s),
                .f64 => {
                    var s: f64 = 0;
                    for (col.f64s, 0..) |v, i| {
                        if ((i & 65535) == 0) try checkCancel();
                        s += v;
                    }
                    a.sum_f += s;
                    a.count += col.n;
                    return;
                },
                .f32 => {
                    var s: f64 = 0;
                    for (col.f32s, 0..) |v, i| {
                        if ((i & 65535) == 0) try checkCancel();
                        s += v;
                    }
                    a.sum_f += s;
                    a.count += col.n;
                    return;
                },
            };
            a.sum_i = try addI128(a.sum_i, sum);
            a.count += col.n;
        },
        .min, .max => {
            const want_max = a.kind == .max;
            switch (col.kind) {
                .i64 => {
                    const m = try extremeI64(col.i64s, want_max);
                    if (a.is_decimal) {
                        const v: i128 = m;
                        if (!a.seen or (want_max and v > a.max_d) or (!want_max and v < a.min_d)) {
                            if (want_max) a.max_d = v else a.min_d = v;
                        }
                    } else if (!a.seen or (want_max and m > a.max_i) or (!want_max and m < a.min_i)) {
                        if (want_max) a.max_i = m else a.min_i = m;
                    }
                },
                .i32 => {
                    const m = try extremeI32(col.i32s, want_max);
                    const v: i128 = m;
                    if (a.is_decimal) {
                        if (!a.seen or (want_max and v > a.max_d) or (!want_max and v < a.min_d)) {
                            if (want_max) a.max_d = v else a.min_d = v;
                        }
                    } else {
                        const iv: i64 = m;
                        if (!a.seen or (want_max and iv > a.max_i) or (!want_max and iv < a.min_i)) {
                            if (want_max) a.max_i = iv else a.min_i = iv;
                        }
                    }
                },
                .f64 => {
                    var m: f64 = col.f64s[0];
                    for (col.f64s[1..], 0..) |v, i| {
                        if ((i & 65535) == 0) try checkCancel();
                        m = if (want_max) @max(m, v) else @min(m, v);
                    }
                    if (!a.seen or (want_max and m > a.max_f) or (!want_max and m < a.min_f)) {
                        if (want_max) a.max_f = m else a.min_f = m;
                    }
                },
                .f32 => {
                    var m: f64 = col.f32s[0];
                    for (col.f32s[1..], 0..) |v, i| {
                        if ((i & 65535) == 0) try checkCancel();
                        const f: f64 = v;
                        m = if (want_max) @max(m, f) else @min(m, f);
                    }
                    if (!a.seen or (want_max and m > a.max_f) or (!want_max and m < a.min_f)) {
                        if (want_max) a.max_f = m else a.min_f = m;
                    }
                },
            }
            a.seen = true;
            a.count += col.n;
        },
    }
}

fn decAt(col: NumCol, row: usize) ?i128 {
    if (arrowIsNull(col.nulls, row)) return null;
    if (col.dict) {
        const ix = col.idx[row];
        return switch (col.kind) {
            .i32 => if (ix >= col.i32s.len) null else col.i32s[ix],
            .i64 => if (ix >= col.i64s.len) null else col.i64s[ix],
            else => null,
        };
    }
    return switch (col.kind) {
        .i32 => col.i32s[row],
        .i64 => col.i64s[row],
        else => null,
    };
}

fn takeNum(a: *NumAcc, col: NumCol, row: usize) !void {
    if (a.is_decimal or col.is_decimal) {
        const v = decAt(col, row) orelse return;
        switch (a.kind) {
            .count => a.count += 1,
            .sum, .avg => {
                a.sum_i = try addI128(a.sum_i, v);
                a.count += 1;
            },
            .min => {
                if (!a.seen or v < a.min_d) a.min_d = v;
                a.seen = true;
                a.count += 1;
            },
            .max => {
                if (!a.seen or v > a.max_d) a.max_d = v;
                a.seen = true;
                a.count += 1;
            },
        }
        return;
    }
    if (a.is_float) {
        const v = col.atF64(row) orelse return;
        switch (a.kind) {
            .count => a.count += 1,
            .sum, .avg => {
                a.sum_f += v;
                a.count += 1;
            },
            .min => {
                if (!a.seen or v < a.min_f) a.min_f = v;
                a.seen = true;
                a.count += 1;
            },
            .max => {
                if (!a.seen or v > a.max_f) a.max_f = v;
                a.seen = true;
                a.count += 1;
            },
        }
        return;
    }
    const v = col.atI64(row) orelse return;
    switch (a.kind) {
        .count => a.count += 1,
        .sum, .avg => {
            a.sum_i = try addI128(a.sum_i, @as(i128, v));
            a.count += 1;
        },
        .min => {
            if (!a.seen or v < a.min_i) a.min_i = v;
            a.seen = true;
            a.count += 1;
        },
        .max => {
            if (!a.seen or v > a.max_i) a.max_i = v;
            a.seen = true;
            a.count += 1;
        },
    }
}

fn addI128(a: i128, b: i128) !i128 {
    const r = @addWithOverflow(a, b);
    if (r[1] != 0) return error.Overflow;
    return r[0];
}

fn i128FitsI64(v: i128) bool {
    return v >= std.math.minInt(i64) and v <= std.math.maxInt(i64);
}

fn widenIntegerSum(template: *AggState, st: AggState) void {
    if (template.kind != .sum or template.is_float or template.is_decimal) return;
    if (st.is_float or st.is_decimal) return;
    if (!i128FitsI64(st.sum_w)) template.wide_sum = true;
}

fn commitGroupedNum(
    st: *AggState,
    kind: sql.AggKind,
    n: u64,
    sum_i: i128,
    sum_f: f64,
    ext_i: i64,
    ext_f: f64,
    is_float: bool,
    is_date: bool,
) !void {
    if (n == 0) return;
    if (is_date and (kind == .min or kind == .max)) st.is_date = true;
    const had = st.inited;
    st.count += n;
    st.inited = true;
    switch (kind) {
        .count => {},
        .sum, .avg => {
            if (is_float) {
                st.is_float = true;
                st.sum_f += sum_f;
            } else {
                st.sum_w = try addI128(st.sum_w, sum_i);
            }
        },
        .min => {
            if (is_float) {
                st.is_float = true;
                if (!had or ext_f < st.min_f) st.min_f = ext_f;
            } else if (!had or ext_i < st.min_i) st.min_i = ext_i;
        },
        .max => {
            if (is_float) {
                st.is_float = true;
                if (!had or ext_f > st.max_f) st.max_f = ext_f;
            } else if (!had or ext_i > st.max_i) st.max_i = ext_i;
        },
    }
}

fn addI64(a: i64, b: i64) !i64 {
    const r = @addWithOverflow(a, b);
    if (r[1] != 0) return error.Overflow;
    return r[0];
}

fn subI64(a: i64, b: i64) !i64 {
    const r = @subWithOverflow(a, b);
    if (r[1] != 0) return error.Overflow;
    return r[0];
}

fn mulI64(a: i64, b: i64) !i64 {
    const r = @mulWithOverflow(a, b);
    if (r[1] != 0) return error.Overflow;
    return r[0];
}

fn countedDense(accs: []const NumAcc, cols: []const NumCol) bool {
    if (accs.len == 0) return false;
    for (accs) |a| {
        if (a.kind != .count) return false;
        if (a.col) |ci| {
            if (ci >= cols.len) return false;
            const c = cols[ci];
            if (c.nulls != null or c.hist) return false;
        }
    }
    return true;
}

fn inListF(fs: []const f64, v: f64) bool {
    if (fs.len > 16) return searchF64(fs, v);
    for (fs) |f| if (v == f) return true;
    return false;
}

fn passesI(ready: ReadyPred, v: i64) bool {
    return switch (ready.mode) {
        .cmp_i => cmpI64(ready.op, v, ready.bound_i) != ready.flip,
        .between_i => (v >= ready.lo_i and v <= ready.hi_i) != ready.flip,
        .in_i => ready.inI(v) != ready.flip,
        else => ready.keepI(v),
    };
}

fn passesF(ready: ReadyPred, v: f64) bool {
    return switch (ready.mode) {
        .cmp_f => cmpF64(ready.op, v, ready.bound_f) != ready.flip,
        .between_f => (v >= ready.lo_f and v <= ready.hi_f) != ready.flip,
        .in_f => inListF(ready.floats, v) != ready.flip,
        else => ready.keepF(v),
    };
}

fn countKept(col: NumCol, ready: ReadyPred) !u64 {
    var n: u64 = 0;
    switch (col.kind) {
        .i32 => for (col.i32s, 0..) |v, i| {
            if ((i & 65535) == 0) try checkCancel();
            if (passesI(ready, v)) n += 1;
        },
        .i64 => for (col.i64s, 0..) |v, i| {
            if ((i & 65535) == 0) try checkCancel();
            if (passesI(ready, v)) n += 1;
        },
        .f32 => for (col.f32s, 0..) |v, i| {
            if ((i & 65535) == 0) try checkCancel();
            if (passesF(ready, v)) n += 1;
        },
        .f64 => for (col.f64s, 0..) |v, i| {
            if ((i & 65535) == 0) try checkCancel();
            if (passesF(ready, v)) n += 1;
        },
    }
    return n;
}

fn countPlainBlob(blob: []const u8, nrows: i64, pred: ScanPred, plan: ?*const LikePlan) !?u64 {
    var matched: u64 = 0;
    var off: usize = 0;
    var row: i64 = 0;
    while (row < nrows) : (row += 1) {
        if ((@as(u64, @intCast(row)) & 65535) == 0) try checkCancel();
        if (off + 4 > blob.len) return null;
        const len = std.mem.readInt(u32, blob[off..][0..4], .little);
        off += 4;
        if (off + len > blob.len) return null;
        const keep = textKeep(pred, plan, blob[off..][0..len]) orelse return null;
        if (keep) matched += 1;
        off += len;
    }
    return matched;
}

fn countDict(idx: []const u32, pass: []const u8) !u64 {
    var any = false;
    for (pass) |bit| if (bit != 0) {
        any = true;
        break;
    };
    if (!any) return 0;
    var n: u64 = 0;
    for (idx, 0..) |ix, i| {
        if ((i & 65535) == 0) try checkCancel();
        if (ix < pass.len and pass[ix] != 0) n += 1;
    }
    return n;
}

fn wantIndexHist(reader: parquet.Reader, picked: []const i32, query: sql.Query) bool {
    if (countSumScan(query)) return true;
    if (!textCountFilter(query)) return false;
    const pred = scanPred(query.where.?) orelse return false;
    const pi = findPicked(reader, picked, pred.name) orelse return false;
    const meta = reader.column(picked[pi]) orelse return false;
    return meta.physical_type == .byte_array;
}

fn feedTextDictCount(
    states: []AggState,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    picked: []const i32,
    query: sql.Query,
    pred: ScanPred,
    alloc: std.mem.Allocator,
) !bool {
    if (!textCountFilter(query)) return false;
    const pi = findPicked(reader, picked, pred.name) orelse return false;
    const meta = reader.column(picked[pi]) orelse return error.ParquetOpenFailed;
    if (meta.physical_type != .byte_array) return false;
    const logical = parquet.columnLogical(reader, picked[pi]);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);
    if (lid == .decimal or lid == .uuid) return false;
    const plain = rb.plainBlob(@intCast(pi));
    const d = rb.columnDictionary(@intCast(pi));
    if (d == null and plain.nrows == 0) return false;
    var like_plan: LikePlan = undefined;
    const plan: ?*const LikePlan = if (pred.form == .like) blk: {
        like_plan = compileLike(pred.pattern, pred.escape, pred.fold);
        break :blk &like_plan;
    } else null;
    var matched: u64 = 0;
    var covered: u64 = 0;
    if (d) |dict| {
        if (dict.histogram and dict.offsets != null and dict.dict_count > 0) {
            const rows: usize = @intCast(dict.nrows);
            if (bitmapHasNull(dict.nulls, rows)) return false;
            const nd: usize = @intCast(dict.dict_count);
            if (dict.indices.len != nd) return false;
            const pass = try alloc.alloc(u8, nd);
            var i: usize = 0;
            while (i < nd) : (i += 1) {
                const s = dictBytes(dict, i) orelse return false;
                const keep = textKeep(pred, plan, s) orelse return false;
                pass[i] = if (keep) 1 else 0;
            }
            var total: u64 = 0;
            for (dict.indices, pass) |k, bit| {
                total += k;
                if (bit != 0) matched += k;
            }
            covered += total;
        } else if (plain.nrows == 0 and dict.offsets != null and dict.dict_count > 0) {
            if (bitmapHasNull(dict.nulls, dict.indices.len)) return false;
            const nd: usize = @intCast(dict.dict_count);
            const pass = try alloc.alloc(u8, nd);
            var i: usize = 0;
            while (i < nd) : (i += 1) {
                const s = dictBytes(dict, i) orelse return false;
                const keep = textKeep(pred, plan, s) orelse return false;
                pass[i] = if (keep) 1 else 0;
            }
            matched += try countDict(dict.indices, pass);
            covered += @intCast(dict.indices.len);
        } else if (plain.nrows == 0) return false;
    }
    if (plain.nrows > 0 and plain.bytes.len == 0) {
        const live = live_plain orelse return false;
        if (live.rows != @as(u64, @intCast(plain.nrows))) return false;
        matched += live.matches;
        covered += live.rows;
        live.matches = 0;
        live.rows = 0;
    } else if (plain.nrows > 0) {
        const extra = (try countPlainBlob(plain.bytes, plain.nrows, pred, plan)) orelse return false;
        matched += extra;
        covered += @intCast(plain.nrows);
    }
    if (covered != @as(u64, @intCast(rb.numRows()))) return false;
    var ai: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        states[ai].count += matched;
        if (matched > 0) states[ai].inited = true;
        ai += 1;
    }
    return true;
}

fn feedGlobalFast(
    states: []AggState,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    picked: []const i32,
    query: sql.Query,
) !bool {
    if (aggIsDistinct(query)) return false;
    const pred: ?ScanPred = if (query.where) |w| scanPred(w) orelse return false else null;
    var arena = std.heap.ArenaAllocator.init(reader.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    if (pred) |p| {
        if (try feedTextDictCount(states, reader, rb, picked, query, p, aa)) return true;
    }

    const Use = struct { kind: sql.AggKind, picked: ?usize };
    var uses: std.ArrayList(Use) = .empty;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (agg.arg) |arg| {
            const pi = findPicked(reader, picked, arg) orelse return false;
            try uses.append(aa, .{ .kind = agg.kind, .picked = pi });
        } else if (agg.kind == .count) {
            try uses.append(aa, .{ .kind = .count, .picked = null });
        } else return false;
    }
    if (uses.items.len == 0) return false;
    const pred_pi: ?usize = if (pred) |p| findPicked(reader, picked, p.name) orelse return false else null;
    if (pred_pi == null) {
        var any_col = false;
        for (uses.items) |u| if (u.picked != null) { any_col = true; break; };
        if (!any_col) return false;
    }

    const Ref = struct { picked: usize, at: usize };
    var refs: std.ArrayList(Ref) = .empty;
    var cols: std.ArrayList(NumCol) = .empty;
    var n: usize = 0;
    for (uses.items) |u| if (u.picked) |pi| {
        var seen = false;
        for (refs.items) |r| if (r.picked == pi) { seen = true; break; };
        if (seen) continue;
        const loaded = try loadNumCol(aa, reader, rb, pi, picked[pi]) orelse return false;
        if (refs.items.len == 0) n = loaded.n else if (loaded.n != n) return false;
        try refs.append(aa, .{ .picked = pi, .at = cols.items.len });
        try cols.append(aa, loaded);
    };
    if (pred_pi) |pi| {
        var seen = false;
        for (refs.items) |r| if (r.picked == pi) { seen = true; break; };
        if (!seen) {
            const loaded = try loadNumCol(aa, reader, rb, pi, picked[pi]) orelse return false;
            if (refs.items.len == 0) n = loaded.n else if (loaded.n != n) return false;
            try refs.append(aa, .{ .picked = pi, .at = cols.items.len });
            try cols.append(aa, loaded);
        }
    }
    if (cols.items.len == 0 or n == 0) return true;

    const accs = try aa.alloc(NumAcc, uses.items.len);
    for (uses.items, accs) |u, *a| {
        const at: ?usize = if (u.picked) |pi| blk: {
            for (refs.items) |r| if (r.picked == pi) break :blk r.at;
            return false;
        } else null;
        const is_float = if (at) |i| cols.items[i].kind == .f32 or cols.items[i].kind == .f64 else false;
        const is_date = if (at) |i| cols.items[i].is_date and (u.kind == .min or u.kind == .max) else false;
        const is_decimal = if (at) |i| cols.items[i].is_decimal else false;
        const dec_scale = if (at) |i| cols.items[i].dec_scale else 0;
        const dec_prec = if (at) |i| cols.items[i].dec_prec else 0;
        a.* = .{
            .kind = u.kind,
            .col = at,
            .is_float = is_float,
            .is_date = is_date,
            .is_decimal = is_decimal,
            .dec_scale = dec_scale,
            .dec_prec = dec_prec,
        };
    }

    var pred_at: ?usize = null;
    if (pred_pi) |pi| {
        for (refs.items) |r| if (r.picked == pi) {
            pred_at = r.at;
            break;
        };
    }
    var pass: []const u8 = &.{};
    var ready = ReadyPred{};
    var pred_float = false;
    if (pred_at) |ati| {
        const p = pred.?;
        const pc = cols.items[ati];
        if (pc.is_decimal) return false;
        pred_float = pc.kind == .f32 or pc.kind == .f64;
        const wide = pc.kind == .i64;
        ready = try prepareScan(p, pred_float, wide, pc.is_date, aa) orelse return false;
        if (ready.mode == .none and !ready.flip) {
            for (states[0..accs.len], accs) |*st, a| try commitNumAcc(st, a);
            return true;
        }
        if (countedDense(accs, cols.items) and pc.nulls == null and !pc.hist) {
            const matched: u64 = if (pc.dict) blk: {
                pass = try dictMask(pc, ready, pred_float, aa);
                break :blk try countDict(pc.idx, pass);
            } else try countKept(pc, ready);
            for (accs) |*a| a.count += matched;
            for (states[0..accs.len], accs) |*st, a| try commitNumAcc(st, a);
            return true;
        }
        if (pc.dict) pass = try dictMask(pc, ready, pred_float, aa);
        if (!pc.dict and pc.nulls == null) {
            switch (pc.kind) {
                .i32 => {
                    const xs = pc.i32s;
                    var row: usize = 0;
                    while (row < n) : (row += 1) {
                        try pollCancel();
                        if (!ready.keepI(@as(i64, xs[row]))) continue;
                        try bumpAccs(accs, cols.items, row);
                    }
                },
                .i64 => {
                    const xs = pc.i64s;
                    var row: usize = 0;
                    while (row < n) : (row += 1) {
                        try pollCancel();
                        if (!ready.keepI(xs[row])) continue;
                        try bumpAccs(accs, cols.items, row);
                    }
                },
                .f32 => {
                    const xs = pc.f32s;
                    var row: usize = 0;
                    while (row < n) : (row += 1) {
                        try pollCancel();
                        if (!ready.keepF(@as(f64, @floatCast(xs[row])))) continue;
                        try bumpAccs(accs, cols.items, row);
                    }
                },
                .f64 => {
                    const xs = pc.f64s;
                    var row: usize = 0;
                    while (row < n) : (row += 1) {
                        try pollCancel();
                        if (!ready.keepF(xs[row])) continue;
                        try bumpAccs(accs, cols.items, row);
                    }
                },
            }
            for (states[0..accs.len], accs) |*st, a| try commitNumAcc(st, a);
            return true;
        }
    }

    if (pred_at == null and plainCols(accs, cols.items)) {
        for (accs) |*a| {
            if (a.col) |ci| try accumPlain(a, cols.items[ci]) else a.count += n;
        }
        for (states[0..accs.len], accs) |*st, a| try commitNumAcc(st, a);
        return true;
    }

    var row: usize = 0;
    while (row < n) : (row += 1) {
        try pollCancel();
        if (pred_at) |ati| {
            const pc = cols.items[ati];
            if (arrowIsNull(pc.nulls, row)) continue;
            if (pc.dict) {
                const ix = pc.idx[row];
                if (ix >= pass.len) return error.ParquetOpenFailed;
                if (pass[ix] == 0) continue;
            } else if (pred_float) {
                const v = pc.atF64(row) orelse continue;
                if (!ready.keepF(v)) continue;
            } else {
                const v = pc.atI64(row) orelse continue;
                if (!ready.keepI(v)) continue;
            }
        }
        try bumpAccs(accs, cols.items, row);
    }
    for (states[0..accs.len], accs) |*st, a| try commitNumAcc(st, a);
    return true;
}

const GroupAcc = struct {
    alloc: std.mem.Allocator,
    ints: std.AutoArrayHashMapUnmanaged(i64, []AggState) = .empty,
    strs: std.StringArrayHashMapUnmanaged([]AggState) = .empty,
    kind: enum { none, ints, strs, runs } = .none,
    key_dt: DataType = .int64,
    key_date: bool = false,
    sum_float: bool = false,
    run_keys: []i64 = &.{},
    run_pay: []NumPay = &.{},
    run_desc: []RunAgg = &.{},

    fn deinit(self: *GroupAcc) void {
        var ii = self.ints.iterator();
        while (ii.next()) |e| self.alloc.free(e.value_ptr.*);
        self.ints.deinit(self.alloc);
        var si = self.strs.iterator();
        while (si.next()) |e| {
            self.alloc.free(e.key_ptr.*);
            self.alloc.free(e.value_ptr.*);
        }
        self.strs.deinit(self.alloc);
        if (self.run_keys.len > 0) std.heap.smp_allocator.free(self.run_keys);
        if (self.run_pay.len > 0) std.heap.smp_allocator.free(self.run_pay);
        if (self.run_desc.len > 0) self.alloc.free(self.run_desc);
    }

    fn touchInt(self: *GroupAcc, key: i64, query: sql.Query) ![]AggState {
        self.kind = .ints;
        const gop = try self.ints.getOrPut(self.alloc, key);
        if (!gop.found_existing) gop.value_ptr.* = try makeStates(self.alloc, query);
        return gop.value_ptr.*;
    }

    fn touchUtf8(self: *GroupAcc, text: []const u8, query: sql.Query) ![]AggState {
        if (self.kind == .ints) return error.TypeMismatch;
        self.kind = .strs;
        self.key_dt = .utf8;
        var buf: [512]u8 = undefined;
        var heap: ?[]u8 = null;
        const key: []const u8 = if (text.len + 1 > buf.len) blk: {
            const big = try self.alloc.alloc(u8, text.len + 1);
            big[0] = 1;
            @memcpy(big[1..], text);
            heap = big;
            break :blk big;
        } else blk: {
            buf[0] = 1;
            if (text.len > 0) @memcpy(buf[1..][0..text.len], text);
            break :blk buf[0 .. text.len + 1];
        };
        if (self.strs.getPtr(key)) |sts| {
            if (heap) |h| self.alloc.free(h);
            return sts.*;
        }
        const owned = heap orelse try self.alloc.dupe(u8, key);
        const sts = try makeStates(self.alloc, query);
        try self.strs.put(self.alloc, owned, sts);
        return sts;
    }

    fn touchBlob(self: *GroupAcc, blob: []const u8, query: sql.Query) ![]AggState {
        if (self.kind == .ints) return error.TypeMismatch;
        self.kind = .strs;
        self.key_dt = .utf8;
        if (self.strs.getPtr(blob)) |sts| return sts.*;
        const owned = try self.alloc.dupe(u8, blob);
        const sts = try makeStates(self.alloc, query);
        try self.strs.put(self.alloc, owned, sts);
        return sts;
    }

    fn touchFields(self: *GroupAcc, texts: []const []const u8, query: sql.Query) ![]AggState {
        var buf: std.ArrayList(u8) = .empty;
        errdefer buf.deinit(self.alloc);
        for (texts) |s| {
            try buf.append(self.alloc, 1);
            try buf.append(self.alloc, @intFromEnum(DataType.utf8));
            var lenb: [4]u8 = undefined;
            std.mem.writeInt(u32, &lenb, @intCast(s.len), .little);
            try buf.appendSlice(self.alloc, &lenb);
            try buf.appendSlice(self.alloc, s);
        }
        if (self.strs.getPtr(buf.items)) |sts| {
            buf.deinit(self.alloc);
            buf = .empty;
            return sts.*;
        }
        const owned = try buf.toOwnedSlice(self.alloc);
        self.kind = .strs;
        self.key_dt = .utf8;
        const sts = try makeStates(self.alloc, query);
        try self.strs.put(self.alloc, owned, sts);
        return sts;
    }
};

fn mergeAggInto(dst: *AggState, src: AggState) !void {
    switch (dst.kind) {
        .count => dst.count += src.count,
        .sum, .avg => {
            dst.count += src.count;
            if (src.is_float or dst.is_float) {
                const base: f64 = if (dst.is_float) dst.sum_f else @floatFromInt(dst.sum_w);
                const add: f64 = if (src.is_float) src.sum_f else @floatFromInt(src.sum_w);
                dst.sum_f = base + add;
                dst.is_float = true;
            } else if (src.is_decimal or dst.is_decimal) {
                dst.sum_d = try addI128(dst.sum_d, src.sum_d);
                dst.sum_f += src.sum_f;
                dst.is_decimal = true;
                if (dst.decimal_precision == 0) {
                    dst.decimal_precision = src.decimal_precision;
                    dst.decimal_scale = src.decimal_scale;
                }
            } else {
                dst.sum_w = try addI128(dst.sum_w, src.sum_w);
                dst.sum_f = @floatFromInt(dst.sum_w);
            }
            dst.inited = dst.inited or src.inited;
        },
        .min => {
            dst.count += src.count;
            if (!src.inited) return;
            if (!dst.inited) {
                dst.* = src;
                dst.kind = .min;
                return;
            }
            if (src.is_str or dst.is_str) {
                if (std.mem.order(u8, src.min_s, dst.min_s) == .lt) dst.min_s = src.min_s;
                dst.is_str = true;
            } else if (src.is_uuid or dst.is_uuid) {
                if (std.mem.order(u8, &src.min_u, &dst.min_u) == .lt) dst.min_u = src.min_u;
                dst.is_uuid = true;
            } else if (src.is_decimal or dst.is_decimal) {
                if (src.min_d < dst.min_d) dst.min_d = src.min_d;
                dst.is_decimal = true;
                if (dst.decimal_precision == 0) {
                    dst.decimal_precision = src.decimal_precision;
                    dst.decimal_scale = src.decimal_scale;
                }
            } else if (src.is_float or dst.is_float) {
                const a: f64 = if (dst.is_float) dst.min_f else @floatFromInt(dst.min_i);
                const b: f64 = if (src.is_float) src.min_f else @floatFromInt(src.min_i);
                dst.min_f = @min(a, b);
                dst.is_float = true;
            } else if (src.min_i < dst.min_i) dst.min_i = src.min_i;
            dst.inited = true;
        },
        .max => {
            dst.count += src.count;
            if (!src.inited) return;
            if (!dst.inited) {
                dst.* = src;
                dst.kind = .max;
                return;
            }
            if (src.is_str or dst.is_str) {
                if (std.mem.order(u8, src.max_s, dst.max_s) == .gt) dst.max_s = src.max_s;
                dst.is_str = true;
            } else if (src.is_uuid or dst.is_uuid) {
                if (std.mem.order(u8, &src.max_u, &dst.max_u) == .gt) dst.max_u = src.max_u;
                dst.is_uuid = true;
            } else if (src.is_decimal or dst.is_decimal) {
                if (src.max_d > dst.max_d) dst.max_d = src.max_d;
                dst.is_decimal = true;
                if (dst.decimal_precision == 0) {
                    dst.decimal_precision = src.decimal_precision;
                    dst.decimal_scale = src.decimal_scale;
                }
            } else if (src.is_float or dst.is_float) {
                const a: f64 = if (dst.is_float) dst.max_f else @floatFromInt(dst.max_i);
                const b: f64 = if (src.is_float) src.max_f else @floatFromInt(src.max_i);
                dst.max_f = @max(a, b);
                dst.is_float = true;
            } else if (src.max_i > dst.max_i) dst.max_i = src.max_i;
            dst.inited = true;
        },
    }
}

fn columnsHaveOffsetIndex(reader: parquet.Reader, picked: []const i32) bool {
    if (picked.len == 0 or reader.numRowGroups() < 1) return false;
    for (picked) |col| {
        if (reader.hasOffsetIndex(0, col)) continue;
        if (reader.columnRepeats(col)) return false;
    }
    return true;
}

fn groupFileCol(reader: parquet.Reader, file_col: i32) bool {
    if (numericFileCol(reader, file_col)) return true;
    const meta = reader.column(file_col) orelse return false;
    return meta.physical_type == .byte_array;
}

fn numericFileCol(reader: parquet.Reader, file_col: i32) bool {
    const meta = reader.column(file_col) orelse return false;
    switch (meta.physical_type) {
        .int32, .int64, .float, .double => {},
        else => return false,
    }
    const logical = parquet.columnLogical(reader, file_col);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);
    return lid != .decimal and lid != .timestamp and lid != .uuid;
}

fn decimalFixedCol(reader: parquet.Reader, file_col: i32) bool {
    const meta = reader.column(file_col) orelse return false;
    switch (meta.physical_type) {
        .int32, .int64 => {},
        else => return false,
    }
    const logical = parquet.columnLogical(reader, file_col);
    return @as(parquet.LogicalId, @enumFromInt(logical.id)) == .decimal;
}

fn aggNumericCol(reader: parquet.Reader, file_col: i32) bool {
    return numericFileCol(reader, file_col) or decimalFixedCol(reader, file_col);
}

const RgQueue = struct {
    next: usize = 0,
    nrg: i32,
};

const GSlice = struct {
    path: []const u8,
    query: sql.Query,
    wanted: ?[]const []const u8,
    vec_size: i32,
    lo: i32,
    hi: i32,
    row_off: i64 = 0,
    row_len: i64 = 0,
    stats: ?*ScanStats,
    cancel: ?*CancelState,
    queue: ?*RgQueue = null,
    states: []AggState = &.{},
    any: bool = false,
    slow: bool = false,
    err: ?anyerror = null,
};

fn columnSplitQuery(query: sql.Query) bool {
    if (query.where != null or query.group_by.len != 0 or query.grouping_sets.len != 0) return false;
    if (aggIsDistinct(query)) return false;
    var cols: usize = 0;
    for (query.items) |item| {
        if (item != .agg) return false;
        switch (item.agg.kind) {
            .count, .sum, .avg, .min, .max => {},
        }
        if (item.agg.arg != null) cols += 1;
    }
    return cols > 0;
}

const AggCol = struct {
    file_col: i32,
    name: []const u8,
    items: []sql.SelectItem,
    ix: []usize,
    sum_dict: bool,
};

fn freeAggColumns(allocator: std.mem.Allocator, cols: []AggCol) void {
    for (cols) |c| {
        allocator.free(c.items);
        allocator.free(c.ix);
    }
    allocator.free(cols);
}

fn findFileCol(reader: parquet.Reader, name: []const u8) ?i32 {
    var i: i32 = 0;
    const n = reader.numColumns();
    while (i < n) : (i += 1) {
        const meta = reader.column(i) orelse continue;
        if (colSame(meta.name, name)) return i;
    }
    return null;
}

fn buildAggColumns(allocator: std.mem.Allocator, reader: parquet.Reader, query: sql.Query) ![]AggCol {
    const Ref = struct { item: sql.SelectItem, ix: usize, name: ?[]const u8 };
    var refs: std.ArrayList(Ref) = .empty;
    defer refs.deinit(allocator);
    var ai: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        try refs.append(allocator, .{ .item = item, .ix = ai, .name = item.agg.arg });
        ai += 1;
    }
    var groups: std.ArrayList(AggCol) = .empty;
    errdefer {
        for (groups.items) |g| {
            allocator.free(g.items);
            allocator.free(g.ix);
        }
        groups.deinit(allocator);
    }
    var stars: std.ArrayList(Ref) = .empty;
    defer stars.deinit(allocator);
    for (refs.items) |r| {
        const name = r.name orelse {
            try stars.append(allocator, r);
            continue;
        };
        var slot: ?*AggCol = null;
        for (groups.items) |*g| {
            if (colSame(g.name, name)) {
                slot = g;
                break;
            }
        }
        if (slot == null) {
            const fc = findFileCol(reader, name) orelse return error.ParquetOpenFailed;
            try groups.append(allocator, .{
                .file_col = fc,
                .name = name,
                .items = try allocator.alloc(sql.SelectItem, 0),
                .ix = try allocator.alloc(usize, 0),
                .sum_dict = true,
            });
            slot = &groups.items[groups.items.len - 1];
        }
        const g = slot.?;
        if (r.item.agg.kind == .min or r.item.agg.kind == .max) g.sum_dict = false;
        const items = try allocator.alloc(sql.SelectItem, g.items.len + 1);
        @memcpy(items[0..g.items.len], g.items);
        items[g.items.len] = r.item;
        allocator.free(g.items);
        g.items = items;
        const ix = try allocator.alloc(usize, g.ix.len + 1);
        @memcpy(ix[0..g.ix.len], g.ix);
        ix[g.ix.len] = r.ix;
        allocator.free(g.ix);
        g.ix = ix;
    }
    if (groups.items.len > 0) {
        for (stars.items) |r| {
            const g = &groups.items[0];
            const items = try allocator.alloc(sql.SelectItem, g.items.len + 1);
            @memcpy(items[0..g.items.len], g.items);
            items[g.items.len] = r.item;
            allocator.free(g.items);
            g.items = items;
            const ix = try allocator.alloc(usize, g.ix.len + 1);
            @memcpy(ix[0..g.ix.len], g.ix);
            ix[g.ix.len] = r.ix;
            allocator.free(g.ix);
            g.ix = ix;
        }
    }
    return groups.toOwnedSlice(allocator);
}

const GMorsel = struct {
    lo: i32 = 0,
    hi: i32 = 0,
    row_off: i64 = 0,
    row_len: i64 = 0,
    file_col: i32,
    items: []const sql.SelectItem,
    ix: []const usize,
    sum_dict: bool,
};

const GShare = struct {
    path: []const u8,
    query: sql.Query,
    vec_size: i32,
    stats: ?*ScanStats,
    cancel: ?*CancelState,
    morsels: []const GMorsel,
    next: usize = 0,
};

const GPull = struct {
    share: *GShare,
    states: []AggState = &.{},
    any: bool = false,
    slow: bool = false,
    err: ?anyerror = null,
};

fn pullGlobal(job: *GPull) error{Canceled}!void {
    bindCancel(job.share.cancel);
    defer bindCancel(null);
    pullGlobalInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn pullGlobalInner(job: *GPull) !void {
    const heap = std.heap.smp_allocator;
    job.states = try makeStates(heap, job.share.query);
    var reader = try parquet.openLocalPath(heap, job.share.path);
    defer reader.close();
    while (true) {
        const i = @atomicRmw(usize, &job.share.next, .Add, 1, .acq_rel);
        if (i >= job.share.morsels.len) break;
        try checkCancel();
        try scanGlobalMorsel(reader, job, job.share.morsels[i]);
        if (job.slow) return;
    }
}

fn scanGlobalMorsel(reader: parquet.Reader, job: *GPull, m: GMorsel) !void {
    const heap = std.heap.smp_allocator;
    var picked = [_]i32{m.file_col};
    var q = job.share.query;
    q.items = m.items;
    q.where = null;
    const small = try makeStates(heap, q);
    defer heap.free(small);
    var slice = RgSlice{
        .lo = m.lo,
        .hi = m.hi,
        .where = null,
        .stats = job.share.stats,
        .seen = &.{},
    };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    const ranged = m.row_len > 0;
    var br = try reader.openBatchFilteredThread(&picked, job.share.vec_size, if (ranged) null else &hook, true, true, m.sum_dict);
    defer br.close();
    if (ranged) try br.setRowRange(m.row_off, m.row_len);
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        if (!try feedGlobalFast(small, reader, rb, &picked, q)) {
            job.slow = true;
            return;
        }
        job.any = true;
    }
    for (m.ix, small) |dst, src| try mergeAggInto(&job.states[dst], src);
}

fn parallelGlobalColumns(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    path: []const u8,
    query: sql.Query,
    states: []AggState,
    any: *bool,
    sample: *?Batch,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    vec_size: i32,
    groups: []const AggCol,
    nrg: i32,
    nrows: i64,
    by_row: bool,
    width: usize,
) !bool {
    var morsels: std.ArrayList(GMorsel) = .empty;
    defer morsels.deinit(allocator);
    if (by_row) {
        const base: i64 = @divFloor(nrows, @as(i64, @intCast(width)));
        var extra: i64 = @mod(nrows, @as(i64, @intCast(width)));
        var off: i64 = 0;
        var s: usize = 0;
        while (s < width) : (s += 1) {
            const span = base + if (extra > 0) blk: {
                extra -= 1;
                break :blk @as(i64, 1);
            } else 0;
            for (groups) |g| {
                try morsels.append(allocator, .{
                    .row_off = off,
                    .row_len = span,
                    .file_col = g.file_col,
                    .items = g.items,
                    .ix = g.ix,
                    .sum_dict = g.sum_dict,
                });
            }
            off += span;
        }
    } else {
        var rg: i32 = 0;
        while (rg < nrg) : (rg += 1) {
            for (groups) |g| {
                try morsels.append(allocator, .{
                    .lo = rg,
                    .hi = rg + 1,
                    .file_col = g.file_col,
                    .items = g.items,
                    .ix = g.ix,
                    .sum_dict = g.sum_dict,
                });
            }
        }
    }
    if (morsels.items.len < 2) return false;
    const n = @min(width, morsels.items.len);
    var share = GShare{
        .path = path,
        .query = query,
        .vec_size = vec_size,
        .stats = stats,
        .cancel = bound_cancel,
        .morsels = morsels.items,
    };
    const jobs = try allocator.alloc(GPull, n);
    defer allocator.free(jobs);
    const heap = std.heap.smp_allocator;
    defer for (jobs) |job| if (job.states.len > 0) heap.free(job.states);
    for (jobs) |*job| job.* = .{ .share = &share };

    var group: std.Io.Group = .init;
    var joined = false;
    defer if (!joined) group.cancel(t.io);
    for (jobs) |*job| {
        group.concurrent(t.io, pullGlobal, .{job}) catch |err| switch (err) {
            error.ConcurrencyUnavailable => try pullGlobalInner(job),
        };
    }
    group.await(t.io) catch |err| {
        joined = true;
        if (err == error.Canceled) return error.QueryCanceled;
        return err;
    };
    joined = true;
    for (jobs) |job| {
        if (job.err) |e| return e;
        if (job.slow) return false;
    }
    for (jobs) |job| {
        for (states, job.states) |*dst, src| try mergeAggInto(dst, src);
        any.* = any.* or job.any;
    }
    if (any.* and sample.* == null) {
        var reader = try parquet.openLocation(allocator, t, path);
        defer reader.close();
        const picked = try pickParquetColumns(allocator, reader, wanted);
        defer allocator.free(picked);
        sample.* = try emptyFromPicked(allocator, reader, picked);
    }
    return true;
}

fn countSumScan(query: sql.Query) bool {
    if (query.where != null or query.group_by.len != 0 or query.grouping_sets.len != 0) return false;
    if (query.items.len == 0) return false;
    for (query.items) |item| {
        if (item != .agg) return false;
        switch (item.agg.kind) {
            .sum, .avg, .count => {},
            .min, .max => return false,
        }
    }
    return true;
}

/// COUNT of a dictionary text column: the predicate is applied to each
/// dictionary entry once, then the index histogram is the row count.
fn textCountFilter(query: sql.Query) bool {
    const expr = query.where orelse return false;
    if (query.group_by.len != 0 or query.grouping_sets.len != 0 or query.hasWindow()) return false;
    if (aggIsDistinct(query) or query.items.len == 0) return false;
    const pred = scanPred(expr) orelse return false;
    for (query.items) |item| {
        if (item != .agg or item.agg.kind != .count) return false;
        if (item.agg.arg) |arg| if (!colSame(arg, pred.name)) return false;
    }
    return true;
}

fn globalSliceJob(job: *GSlice) error{Canceled}!void {
    bindCancel(job.cancel);
    defer bindCancel(null);
    globalSliceJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn globalSliceJobInner(job: *GSlice) !void {
    const heap = std.heap.smp_allocator;
    job.states = try makeStates(heap, job.query);
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    const picked = try pickParquetColumns(heap, reader, job.wanted);
    defer heap.free(picked);
    if (job.queue) |q| {
        while (true) {
            const i = @atomicRmw(usize, &q.next, .Add, 1, .acq_rel);
            if (i >= @as(usize, @intCast(q.nrg))) break;
            const rg: i32 = @intCast(i);
            try readGlobalSpan(job, reader, picked, rg, rg + 1, 0, 0);
            if (job.slow) return;
        }
    } else try readGlobalSpan(job, reader, picked, job.lo, job.hi, job.row_off, job.row_len);
}

fn dictValueKept(bytes: []const u8, i: i32, width: i32, as_float: bool, ready: ReadyPred) bool {
    const off: usize = @as(usize, @intCast(i)) * @as(usize, @intCast(width));
    if (as_float) {
        const v: f64 = if (width == 4)
            @as(f32, @bitCast(std.mem.readInt(u32, bytes[off..][0..4], .little)))
        else
            @bitCast(std.mem.readInt(u64, bytes[off..][0..8], .little));
        return ready.keepF(v);
    }
    const v: i64 = if (width == 4)
        std.mem.readInt(i32, bytes[off..][0..4], .little)
    else
        std.mem.readInt(i64, bytes[off..][0..8], .little);
    return ready.keepI(v);
}

/// True when the predicate's dictionary contains no passing value, so the
/// row group contributes nothing. A plain chunk, a decimal, or a dictionary
/// that does contain a hit returns false and the scan proceeds.
fn rowGroupDictMiss(reader: parquet.Reader, rg: i32, query: sql.Query) !bool {
    const expr = query.where orelse return false;
    const pred = scanPred(expr) orelse return false;
    const n = reader.numColumns();
    var col_i: i32 = 0;
    var found = false;
    while (col_i < n) : (col_i += 1) {
        const meta = reader.column(col_i) orelse continue;
        if (colSame(meta.name, pred.name)) {
            found = true;
            break;
        }
    }
    if (!found) return false;
    const meta = reader.column(col_i) orelse return false;
    switch (meta.physical_type) {
        .int32, .int64, .float, .double => {},
        else => return false,
    }
    const logical = parquet.columnLogical(reader, col_i);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);
    if (lid == .decimal or lid == .timestamp or lid == .uuid) return false;
    const dict = parquet.loadFixedDict(reader.handle, rg, col_i) catch return false;
    const got = dict orelse return false;
    defer got.deinit();
    var arena = std.heap.ArenaAllocator.init(reader.allocator);
    defer arena.deinit();
    const as_float = meta.physical_type == .float or meta.physical_type == .double;
    const ready = try prepareScan(pred, as_float, meta.physical_type == .int64, lid == .date, arena.allocator()) orelse return false;
    const nbytes: usize = @as(usize, @intCast(got.n)) * @as(usize, @intCast(got.width));
    const bytes = got.ptr[0..nbytes];
    var i: i32 = 0;
    while (i < got.n) : (i += 1) {
        if (dictValueKept(bytes, i, got.width, as_float, ready)) return false;
    }
    return true;
}

fn readGlobalSpan(job: *GSlice, reader: parquet.Reader, picked: []const i32, lo: i32, hi: i32, row_off: i64, row_len: i64) !void {
    const ranged_now = row_len > 0;
    if (!ranged_now and hi == lo + 1) {
        if (takeZoneGroup(job, reader, picked, lo)) return;
        if (try rowGroupDictMiss(reader, lo, job.query)) return;
    }
    const heap = std.heap.smp_allocator;
    const ranged = row_len > 0;
    const nrg: usize = if (ranged) 0 else @intCast(@max(reader.numRowGroups(), 0));
    var seen: []u8 = &.{};
    if (!ranged and job.query.where != null) seen = try heap.alloc(u8, nrg);
    defer if (seen.len > 0) heap.free(seen);
    if (seen.len > 0) @memset(seen, 0);
    var slice = RgSlice{
        .lo = lo,
        .hi = hi,
        .where = job.query.where,
        .stats = job.stats,
        .seen = seen,
    };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    const hist = !ranged and wantIndexHist(reader, picked, job.query);
    var vec = job.vec_size;
    if (hist and hi == lo + 1) {
        if (job.query.where) |expr| if (scanPred(expr)) |pred| {
            if (findPicked(reader, picked, pred.name)) |pi| {
                if (parquet.rawColumnStats(reader.handle, lo, picked[pi])) |st| {
                    if (st.num_values > 0 and st.num_values < std.math.maxInt(i32)) {
                        const n: i32 = @intCast(st.num_values);
                        if (n > vec) vec = n;
                    }
                } else |_| {}
            }
        };
    }
    var br = try reader.openBatchFilteredThread(picked, vec, if (ranged) null else &hook, true, true, hist);
    if (ranged) try br.setRowRange(row_off, row_len);
    var like_plan: LikePlan = undefined;
    var plain_scan = PlainScan{};
    if (hist) if (job.query.where) |w| if (scanPred(w)) |pred| if (pred.form == .like) {
        like_plan = compileLike(pred.pattern, pred.escape, pred.fold);
        plain_scan = .{ .plan = &like_plan, .negated = pred.negated, .on = true };
        br.setPlainPage(glacierPlainPage, &plain_scan);
    };
    live_plain = if (plain_scan.on) &plain_scan else null;
    defer live_plain = null;
    defer br.close();
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) {
            plain_scan.matches = 0;
            plain_scan.rows = 0;
            continue;
        }
        if (!try feedGlobalFast(job.states, reader, rb, picked, job.query)) {
            job.slow = true;
            return;
        }
        job.any = true;
    }
}

fn parallelParquetGlobal(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    query: sql.Query,
    states: []AggState,
    any: *bool,
    sample: *?Batch,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    vec_size: i32,
) !bool {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return false;
    if (file.bytes != null or aws.isRemote(file.path)) return false;
    const width = scanWidth();
    if (width < 2 or aggIsDistinct(query)) return false;
    if (query.where) |w| if (scanPred(w) == null) return false;

    const plan = blk: {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const n = reader.numRowGroups();
        const picked = try pickParquetColumns(allocator, reader, wanted);
        defer allocator.free(picked);
        if (picked.len == 0) return false;
        for (query.items) |item| {
            if (item != .agg) continue;
            switch (item.agg.kind) {
                .count, .sum, .avg, .min, .max => {},
            }
            if (item.agg.arg) |arg| {
                const pi = findPicked(reader, picked, arg) orelse return false;
                if (!aggNumericCol(reader, picked[pi])) return false;
            } else if (item.agg.kind != .count) return false;
        }
        if (query.where) |w| {
            if (scanPred(w)) |p| {
                const pi = findPicked(reader, picked, p.name) orelse return false;
                if (!numericFileCol(reader, picked[pi])) {
                    if (!textCountFilter(query)) return false;
                    const meta = reader.column(picked[pi]) orelse return false;
                    if (meta.physical_type != .byte_array) return false;
                }
            }
        }
        const nrows = reader.numRows();
        const by_row = n < 2 and nrows >= 65536 and columnsHaveOffsetIndex(reader, picked);
        if (n < 2 and !by_row) return false;
        const groups = if (columnSplitQuery(query)) try buildAggColumns(allocator, reader, query) else null;
        break :blk .{ .nrg = n, .nrows = nrows, .by_row = by_row, .groups = groups };
    };
    defer if (plan.groups) |g| freeAggColumns(allocator, g);
    if (plan.groups) |groups| {
        if (try parallelGlobalColumns(allocator, t, file.path, query, states, any, sample, stats, wanted, vec_size, groups, plan.nrg, plan.nrows, plan.by_row, width)) return true;
    }

    const n: usize = if (plan.by_row) width else @min(width, @as(usize, @intCast(plan.nrg)));
    var queue = RgQueue{ .nrg = plan.nrg };
    const jobs = try allocator.alloc(GSlice, n);
    defer allocator.free(jobs);
    const heap = std.heap.smp_allocator;
    defer for (jobs) |job| if (job.states.len > 0) heap.free(job.states);

    if (plan.by_row) {
        const base: i64 = @divFloor(plan.nrows, @as(i64, @intCast(n)));
        var extra: i64 = @mod(plan.nrows, @as(i64, @intCast(n)));
        var off: i64 = 0;
        for (jobs) |*job| {
            const span = base + if (extra > 0) blk: {
                extra -= 1;
                break :blk @as(i64, 1);
            } else 0;
            job.* = .{
                .path = file.path,
                .query = query,
                .wanted = wanted,
                .vec_size = vec_size,
                .lo = 0,
                .hi = 0,
                .row_off = off,
                .row_len = span,
                .stats = stats,
                .cancel = bound_cancel,
            };
            off += span;
        }
    } else {
        for (jobs) |*job| {
            job.* = .{
                .path = file.path,
                .query = query,
                .wanted = wanted,
                .vec_size = vec_size,
                .lo = 0,
                .hi = 0,
                .stats = stats,
                .cancel = bound_cancel,
                .queue = &queue,
            };
        }
    }

    const pruned_before: usize = if (stats) |s| s.row_groups_pruned else 0;
    var group: std.Io.Group = .init;
    var joined = false;
    defer if (!joined) group.cancel(t.io);
    for (jobs) |*job| {
        group.concurrent(t.io, globalSliceJob, .{job}) catch |err| switch (err) {
            error.ConcurrencyUnavailable => try globalSliceJobInner(job),
        };
    }
    group.await(t.io) catch |err| {
        joined = true;
        if (err == error.Canceled) return error.QueryCanceled;
        return err;
    };
    joined = true;

    for (jobs) |job| {
        if (job.err) |e| return e;
        if (job.slow) {
            if (stats) |s| s.row_groups_pruned = pruned_before;
            return false;
        }
    }
    for (jobs) |job| {
        for (states, job.states) |*dst, src| try mergeAggInto(dst, src);
        any.* = any.* or job.any;
    }
    if (any.* and sample.* == null) {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const picked = try pickParquetColumns(allocator, reader, wanted);
        defer allocator.free(picked);
        sample.* = try emptyFromPicked(allocator, reader, picked);
    }
    return true;
}

const HSlice = struct {
    path: []const u8,
    query: sql.Query,
    wanted: ?[]const []const u8,
    vec_size: i32,
    lo: i32,
    hi: i32,
    row_off: i64 = 0,
    row_len: i64 = 0,
    stats: ?*ScanStats,
    cancel: ?*CancelState,
    queue: ?*RgQueue = null,
    acc: GroupAcc = undefined,
    slow: bool = false,
    err: ?anyerror = null,
};

fn groupSliceJob(job: *HSlice) error{Canceled}!void {
    bindCancel(job.cancel);
    defer bindCancel(null);
    groupSliceJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn groupSliceJobInner(job: *HSlice) !void {
    const heap = std.heap.smp_allocator;
    job.acc = .{ .alloc = heap };
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    const picked = try pickParquetColumns(heap, reader, job.wanted);
    defer heap.free(picked);
    if (job.queue) |q| {
        while (true) {
            const i = @atomicRmw(usize, &q.next, .Add, 1, .acq_rel);
            if (i >= @as(usize, @intCast(q.nrg))) break;
            const rg: i32 = @intCast(i);
            try readGroupSpan(job, reader, picked, rg, rg + 1, 0, 0, &.{});
            if (job.slow) return;
        }
    } else try readGroupSpan(job, reader, picked, job.lo, job.hi, job.row_off, job.row_len, &.{});
}

fn scatterKeyAt(bytes: [*]const u8, width: i32, i: usize) i64 {
    if (width == 8) {
        const p: *const [8]u8 = @ptrCast(bytes + i * 8);
        return std.mem.readInt(i64, p, .little);
    }
    const p: *const [4]u8 = @ptrCast(bytes + i * 4);
    return std.mem.readInt(i32, p, .little);
}

fn scatterShape(reader: parquet.Reader, picked: []const i32, query: sql.Query) bool {
    if (query.where != null or query.group_by.len != 1) return false;
    const gi = findPicked(reader, picked, query.group_by[0]) orelse return false;
    const key_meta = reader.column(picked[gi]) orelse return false;
    if (key_meta.physical_type != .int32 and key_meta.physical_type != .int64) return false;
    if (!numericFileCol(reader, picked[gi])) return false;
    var measures: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (agg.distinct) return false;
        if (agg.kind == .count and agg.arg == null) continue;
        if (agg.kind != .sum and agg.kind != .avg) return false;
        const arg = agg.arg orelse return false;
        const pi = findPicked(reader, picked, arg) orelse return false;
        const meta = reader.column(picked[pi]) orelse return false;
        if (meta.physical_type != .float and meta.physical_type != .double) return false;
        if (!numericFileCol(reader, picked[pi])) return false;
        measures += 1;
    }
    return measures > 0;
}

fn scatterOne(acc: *GroupAcc, reader: parquet.Reader, picked: []const i32, query: sql.Query, rg: i32) !bool {
    const gi = findPicked(reader, picked, query.group_by[0]) orelse return false;
    const key_col = picked[gi];
    const key_meta = reader.column(key_col) orelse return false;
    const Part = struct {
        ui: usize,
        kind: sql.AggKind,
        got: parquet.GroupSum,
    };
    var parts: std.ArrayList(Part) = .empty;
    defer {
        for (parts.items) |p| p.got.deinit();
        parts.deinit(std.heap.smp_allocator);
    }
    var ui: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (!(agg.kind == .count and agg.arg == null)) {
            const arg = agg.arg orelse return false;
            const pi = findPicked(reader, picked, arg) orelse return false;
            const got = try parquet.groupScatter(reader.handle, rg, key_col, picked[pi]) orelse return false;
            parts.append(std.heap.smp_allocator, .{ .ui = ui, .kind = agg.kind, .got = got }) catch |err| {
                got.deinit();
                return err;
            };
        }
        ui += 1;
    }
    if (parts.items.len == 0) return false;
    const base = parts.items[0].got;
    const nslots: usize = base.nslots;
    if (nslots == 0) return true;
    const key_bytes = base.key orelse return error.ParquetOpenFailed;
    const base_counts = base.counts orelse return error.ParquetOpenFailed;
    for (parts.items) |p| {
        if (p.got.nslots != base.nslots or p.got.key_width != base.key_width) return error.ParquetOpenFailed;
        const counts = p.got.counts orelse return error.ParquetOpenFailed;
        var i: usize = 0;
        while (i < nslots) : (i += 1) {
            if (counts[i] != base_counts[i]) return error.ParquetOpenFailed;
        }
    }
    acc.key_dt = if (key_meta.physical_type == .int32) .int32 else .int64;
    const logical = parquet.columnLogical(reader, key_col);
    if (@as(parquet.LogicalId, @enumFromInt(logical.id)) == .date) acc.key_date = true;
    acc.sum_float = true;
    var i: usize = 0;
    while (i < nslots) : (i += 1) {
        if ((i & 65535) == 0) try checkCancel();
        const n = base_counts[i];
        if (n == 0) continue;
        const sts = try acc.touchInt(scatterKeyAt(key_bytes, base.key_width, i), query);
        var aj: usize = 0;
        for (query.items) |item| {
            if (item != .agg) continue;
            if (item.agg.kind == .count and item.agg.arg == null) {
                try commitGroupedNum(&sts[aj], .count, n, 0, 0, 0, 0, false, false);
            }
            aj += 1;
        }
        for (parts.items) |p| {
            const sums = p.got.sums orelse return error.ParquetOpenFailed;
            try commitGroupedNum(&sts[p.ui], p.kind, n, 0, sums[i], 0, 0, true, false);
        }
    }
    return true;
}

fn foldMultiDict(
    acc: *GroupAcc,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    picked: []const i32,
    query: sql.Query,
    alloc: std.mem.Allocator,
) !bool {
    if (acc.kind == .ints or !dictTextShape(query)) return false;
    const KeyD = struct {
        indices: []const u32,
        nd: usize,
        dict: parquet.RowBatch.DictCol,
    };
    const Meas = struct {
        ui: usize,
        kind: sql.AggKind,
        col: NumCol,
        is_float: bool,
        is_date: bool,
    };
    const Slot = struct {
        sum_i: i128 = 0,
        sum_f: f64 = 0,
        ext_i: i64 = 0,
        ext_f: f64 = 0,
        seen: bool = false,
    };
    var keys: std.ArrayList(KeyD) = .empty;
    defer keys.deinit(alloc);
    var nrows: usize = 0;
    for (query.group_by) |gname| {
        const pi = findPicked(reader, picked, gname) orelse return false;
        const meta = reader.column(picked[pi]) orelse return error.ParquetOpenFailed;
        if (meta.physical_type != .byte_array) return false;
        const d = rb.columnDictionary(@intCast(pi)) orelse return false;
        if (d.histogram or d.offsets == null or d.dict_count <= 0) return false;
        const n: usize = d.indices.len;
        if (bitmapHasNull(d.nulls, n)) return false;
        if (keys.items.len == 0) nrows = n else if (n != nrows) return false;
        try keys.append(alloc, .{ .indices = d.indices, .nd = @intCast(d.dict_count), .dict = d });
    }
    if (keys.items.len == 0 or nrows == 0) return false;
    var prod: usize = 1;
    for (keys.items) |k| {
        if (k.nd == 0 or prod > (1 << 20) / k.nd) return false;
        prod *= k.nd;
    }
    var meases: std.ArrayList(Meas) = .empty;
    defer meases.deinit(alloc);
    var ui: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (agg.kind == .count and agg.arg == null) {
            ui += 1;
            continue;
        }
        const arg = agg.arg orelse return false;
        const pi = findPicked(reader, picked, arg) orelse return false;
        const col = try loadNumCol(alloc, reader, rb, pi, picked[pi]) orelse return false;
        if (col.is_decimal or col.hist or col.n != nrows) return false;
        if (bitmapHasNull(col.nulls, col.n)) return false;
        const is_float = col.kind == .f32 or col.kind == .f64;
        if (is_float) acc.sum_float = true;
        try meases.append(alloc, .{
            .ui = ui,
            .kind = agg.kind,
            .col = col,
            .is_float = is_float,
            .is_date = col.is_date,
        });
        ui += 1;
    }
    const nmeas = meases.items.len;
    const counts = try alloc.alloc(u64, prod);
    defer alloc.free(counts);
    @memset(counts, 0);
    const slots = try alloc.alloc(Slot, prod * nmeas);
    defer alloc.free(slots);
    @memset(slots, .{});
    var plain_f64 = nmeas > 0;
    for (meases.items) |m| {
        if ((m.kind != .sum and m.kind != .avg) or m.col.dict or m.col.kind != .f64) plain_f64 = false;
    }
    var row: usize = 0;
    if (plain_f64) {
        while (row < nrows) : (row += 1) {
            if ((row & 65535) == 0) try checkCancel();
            var slot: usize = 0;
            var stride: usize = 1;
            for (keys.items) |k| {
                const ix: usize = k.indices[row];
                if (ix >= k.nd) return error.ParquetOpenFailed;
                slot += ix * stride;
                stride *= k.nd;
            }
            counts[slot] += 1;
            for (meases.items, 0..) |m, mi| slots[slot * nmeas + mi].sum_f += m.col.f64s[row];
        }
    } else {
        while (row < nrows) : (row += 1) {
            if ((row & 65535) == 0) try checkCancel();
            var slot: usize = 0;
            var stride: usize = 1;
            for (keys.items) |k| {
                const ix: usize = k.indices[row];
                if (ix >= k.nd) return error.ParquetOpenFailed;
                slot += ix * stride;
                stride *= k.nd;
            }
            counts[slot] += 1;
            for (meases.items, 0..) |m, mi| {
                const st = &slots[slot * nmeas + mi];
                switch (m.kind) {
                    .count => {},
                    .sum, .avg => if (m.is_float) {
                        st.sum_f += m.col.atF64(row) orelse return error.ParquetOpenFailed;
                    } else {
                        st.sum_i = try addI128(st.sum_i, m.col.atI64(row) orelse return error.ParquetOpenFailed);
                    },
                    .min, .max => if (m.is_float) {
                        const fv = m.col.atF64(row) orelse return error.ParquetOpenFailed;
                        if (!st.seen or (m.kind == .min and fv < st.ext_f) or (m.kind == .max and fv > st.ext_f)) st.ext_f = fv;
                        st.seen = true;
                    } else {
                        const iv = m.col.atI64(row) orelse return error.ParquetOpenFailed;
                        if (!st.seen or (m.kind == .min and iv < st.ext_i) or (m.kind == .max and iv > st.ext_i)) st.ext_i = iv;
                        st.seen = true;
                    },
                }
            }
        }
    }
    var slot: usize = 0;
    while (slot < prod) : (slot += 1) {
        if (counts[slot] == 0) continue;
        const texts = try alloc.alloc([]const u8, keys.items.len);
        defer alloc.free(texts);
        var rest = slot;
        for (keys.items, 0..) |k, ki| {
            const ix = rest % k.nd;
            rest /= k.nd;
            texts[ki] = dictBytes(k.dict, ix) orelse return error.ParquetOpenFailed;
        }
        const sts = if (texts.len == 1)
            try acc.touchUtf8(texts[0], query)
        else
            try acc.touchFields(texts, query);
        var aj: usize = 0;
        for (query.items) |item| {
            if (item != .agg) continue;
            if (item.agg.kind == .count and item.agg.arg == null) {
                try commitGroupedNum(&sts[aj], .count, counts[slot], 0, 0, 0, 0, false, false);
            }
            aj += 1;
        }
        for (meases.items, 0..) |m, mi| {
            const st = slots[slot * nmeas + mi];
            try commitGroupedNum(&sts[m.ui], m.kind, counts[slot], st.sum_i, st.sum_f, st.ext_i, st.ext_f, m.is_float, m.is_date);
        }
    }
    return true;
}

fn executeMultiDictAgg(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    vec_size: i32,
) !?Batch {
    if (query.group_by.len < 2 or !dictTextShape(query)) return null;
    for (files) |file| {
        if (file.format != .parquet or file.bytes != null or aws.isRemote(file.path)) return null;
    }
    try validateAgg(query);
    var acc = GroupAcc{ .alloc = allocator };
    defer acc.deinit();
    for (files) |file| {
        try checkCancel();
        if (try parallelParquetGroups(allocator, t, file, query, &acc, stats, wanted, vec_size)) continue;
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const picked = try pickParquetColumns(allocator, reader, wanted);
        defer allocator.free(picked);
        const nrg = reader.numRowGroups();
        var job = HSlice{
            .path = file.path,
            .query = query,
            .wanted = wanted,
            .vec_size = vec_size,
            .lo = 0,
            .hi = nrg,
            .stats = stats,
            .cancel = bound_cancel,
            .acc = .{ .alloc = allocator },
        };
        defer job.acc.deinit();
        try readGroupSpan(&job, reader, picked, 0, nrg, 0, 0, &.{});
        if (job.err) |e| return e;
        if (job.slow or job.acc.kind == .ints) return null;
        acc.sum_float = acc.sum_float or job.acc.sum_float;
        acc.key_dt = .utf8;
        var it = job.acc.strs.iterator();
        while (it.next()) |e| {
            const dst = try acc.touchBlob(e.key_ptr.*, query);
            for (dst, e.value_ptr.*) |*d, s| {
                var src = s;
                if (src.is_str) {
                    src.min_s = try acc.alloc.dupe(u8, src.min_s);
                    src.max_s = try acc.alloc.dupe(u8, src.max_s);
                }
                try mergeAggInto(d, src);
            }
        }
    }
    if (stats) |s| s.files_opened += files.len;
    var batch = try finishGroups(allocator, &acc, query);
    if (query.having) |expr| batch = try filterExpr(allocator, batch, expr, query);
    return try applyTail(allocator, batch, query, .{ .where_done = true, .agg_done = true });
}

fn readGroupSpan(job: *HSlice, reader: parquet.Reader, picked: []const i32, lo: i32, hi: i32, row_off: i64, row_len: i64, ids: []const i32) !void {
    if (row_len == 0 and ids.len == 0 and scatterShape(reader, picked, job.query)) {
        var rg = lo;
        while (rg < hi) : (rg += 1) {
            try checkCancel();
            if (!try scatterOne(&job.acc, reader, picked, job.query, rg)) {
                try readGroupBatches(job, reader, picked, rg, rg + 1, 0, 0, &.{});
            }
        }
        return;
    }
    try readGroupBatches(job, reader, picked, lo, hi, row_off, row_len, ids);
}

fn readGroupBatches(job: *HSlice, reader: parquet.Reader, picked: []const i32, lo: i32, hi: i32, row_off: i64, row_len: i64, ids: []const i32) !void {
    const heap = std.heap.smp_allocator;
    const ranged = row_len > 0 and ids.len == 0;
    const nrg: usize = if (ranged) 0 else @intCast(@max(reader.numRowGroups(), 0));
    var seen: []u8 = &.{};
    if (!ranged and job.query.where != null) seen = try heap.alloc(u8, nrg);
    defer if (seen.len > 0) heap.free(seen);
    if (seen.len > 0) @memset(seen, 0);
    var slice = RgSlice{
        .lo = lo,
        .hi = hi,
        .ids = ids,
        .where = job.query.where,
        .stats = job.stats,
        .seen = seen,
    };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(picked, job.vec_size, if (ranged) null else &hook, true, true, false);
    if (ranged) try br.setRowRange(row_off, row_len);
    defer br.close();
    var scratch = std.heap.ArenaAllocator.init(heap);
    defer scratch.deinit();
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        if (job.query.group_by.len > 1) {
            if (!try foldMultiDict(&job.acc, reader, rb, picked, job.query, scratch.allocator())) {
                job.slow = true;
                return;
            }
        } else if (!try foldGroupBatch(&job.acc, reader, rb, picked, job.query, scratch.allocator())) {
            job.slow = true;
            return;
        }
        _ = scratch.reset(.retain_capacity);
    }
}

const NumPay = struct {
    count: u64 = 0,
    sum_f: f64 = 0,
    sum_i: i128 = 0,
    ext_f: f64 = 0,
    ext_i: i64 = 0,
    is_float: bool = false,
    is_date: bool = false,
    seen: bool = false,
};

const RunAgg = struct {
    kind: sql.AggKind,
    col: i32 = -1,
    width: u8 = 0,
    is_float: bool = false,
    is_date: bool = false,
    out: DataType = .int64,
};

const FSumHit = struct { key: i64, sum: f64 };

const SumTop = struct {
    keep: usize,
    sum_first: bool,
    sum_desc: bool,
    key_desc: bool,
    sum_used: bool,
    key_used: bool,
};

const RunJob = struct {
    path: []const u8,
    key_col: i32,
    key_width: u8,
    aggs: []const RunAgg,
    lo: i32,
    hi: i32,
    keys: std.ArrayList(i64) = .empty,
    pays: std.ArrayList(NumPay) = .empty,
    cancel: ?*CancelState,
    slow: bool = false,
    err: ?anyerror = null,
    top: ?SumTop = null,
    hits: []FSumHit = &.{},
    nhit: usize = 0,
    cur_key: i64 = 0,
    cur_sum: f64 = 0,
    saw_cur: bool = false,
    have_first: bool = false,
    have_last: bool = false,
    one_key: bool = false,
    first_key: i64 = 0,
    first_sum: f64 = 0,
    last_key: i64 = 0,
    last_sum: f64 = 0,
};

fn sortedIntShape(query: sql.Query) bool {
    if (query.where != null or query.group_by.len != 1 or query.grouping_sets.len != 0 or query.hasWindow()) return false;
    if (aggIsDistinct(query) or query.items.len == 0) return false;
    for (query.items) |item| {
        switch (item) {
            .column => |c| if (!colSame(c.name, query.group_by[0])) return false,
            .agg => |agg| switch (agg.kind) {
                .count, .sum, .avg, .min, .max => if (agg.kind != .count and agg.arg == null) return false,
            },
            else => return false,
        }
    }
    return true;
}

fn boundsRise(reader: parquet.Reader, col: i32, width: u8) bool {
    var prev: ?i64 = null;
    var rg: i32 = 0;
    const nrg = reader.numRowGroups();
    while (rg < nrg) : (rg += 1) {
        const b = reader.columnBounds(rg, col) catch return false;
        if (b.num_values <= 0) continue;
        if (b.has_null_count == 0 or b.null_count != 0) return false;
        if (b.has_min_max == 0 or b.min_exact == 0 or b.max_exact == 0) return false;
        const mn = readStatInt(b.minBytes(), width) orelse return false;
        const mx = readStatInt(b.maxBytes(), width) orelse return false;
        if (mx < mn) return false;
        if (prev) |p| if (mn < p) return false;
        prev = mx;
    }
    return prev != null;
}

fn columnAllPresent(reader: parquet.Reader, col: i32) bool {
    var rg: i32 = 0;
    const nrg = reader.numRowGroups();
    while (rg < nrg) : (rg += 1) {
        const b = reader.columnBounds(rg, col) catch return false;
        if (b.num_values > 0 and (b.has_null_count == 0 or b.null_count != 0)) return false;
    }
    return true;
}

fn fastSumSpec(query: sql.Query, aggs: []const RunAgg, key_width: u8) ?SumTop {
    if (key_width != 8 or aggs.len != 1) return null;
    const agg = aggs[0];
    if (agg.kind != .sum or !agg.is_float or agg.width != 8) return null;
    const lim = query.limit orelse return null;
    const keep_u = (query.offset orelse 0) +| lim;
    if (keep_u == 0 or keep_u > (1 << 20)) return null;
    var sum_used = false;
    var key_used = false;
    var sum_desc = false;
    var key_desc = false;
    var sum_at: usize = 0;
    var key_at: usize = 0;
    if (query.order_by.len == 0) return null;
    for (query.order_by, 0..) |ob, i| {
        if (colSame(ob.column, query.group_by[0])) {
            if (key_used) return null;
            key_used = true;
            key_desc = ob.desc;
            key_at = i;
        } else if (orderAgg(query, ob.column) != null) {
            if (sum_used) return null;
            sum_used = true;
            sum_desc = ob.desc;
            sum_at = i;
        } else return null;
    }
    if (!sum_used and !key_used) return null;
    return .{
        .keep = @intCast(keep_u),
        .sum_first = sum_used and (!key_used or sum_at < key_at),
        .sum_desc = sum_desc,
        .key_desc = key_desc,
        .sum_used = sum_used,
        .key_used = key_used,
    };
}

fn hitWorse(a: FSumHit, b: FSumHit, top: SumTop) bool {
    if (top.sum_used and top.key_used and !top.sum_first) {
        if (a.key != b.key) return if (top.key_desc) a.key < b.key else a.key > b.key;
        if (a.sum != b.sum) return if (top.sum_desc) a.sum < b.sum else a.sum > b.sum;
        return false;
    }
    if (top.sum_used and a.sum != b.sum) return if (top.sum_desc) a.sum < b.sum else a.sum > b.sum;
    if (top.key_used and a.key != b.key) return if (top.key_desc) a.key < b.key else a.key > b.key;
    return false;
}

fn offerSum(hits: []FSumHit, n: *usize, hit: FSumHit, top: SumTop) void {
    if (n.* < hits.len) {
        hits[n.*] = hit;
        n.* += 1;
        var i = n.* - 1;
        while (i > 0) {
            const parent = (i - 1) / 2;
            if (!hitWorse(hits[i], hits[parent], top)) break;
            std.mem.swap(FSumHit, &hits[parent], &hits[i]);
            i = parent;
        }
        return;
    }
    if (!hitWorse(hits[0], hit, top)) return;
    hits[0] = hit;
    var i: usize = 0;
    while (true) {
        var worst = i;
        const left = i * 2 + 1;
        const right = left + 1;
        if (left < n.* and hitWorse(hits[left], hits[worst], top)) worst = left;
        if (right < n.* and hitWorse(hits[right], hits[worst], top)) worst = right;
        if (worst == i) break;
        std.mem.swap(FSumHit, &hits[worst], &hits[i]);
        i = worst;
    }
}

fn hitBefore(top: SumTop, a: FSumHit, b: FSumHit) bool {
    return hitWorse(b, a, top);
}

fn absorbTop(job: *RunJob, pending: *?FSumHit, hits: []FSumHit, n: *usize, top: SumTop) void {
    if (!job.have_first) return;
    if (job.one_key) {
        if (pending.*) |*p| {
            if (p.key == job.first_key) {
                p.sum += job.first_sum;
                return;
            }
            offerSum(hits, n, p.*, top);
        }
        pending.* = .{ .key = job.first_key, .sum = job.first_sum };
        return;
    }
    var first = FSumHit{ .key = job.first_key, .sum = job.first_sum };
    if (pending.*) |p| {
        if (p.key == first.key) first.sum += p.sum else offerSum(hits, n, p, top);
        pending.* = null;
    }
    offerSum(hits, n, first, top);
    for (job.hits[0..job.nhit]) |h| offerSum(hits, n, h, top);
    if (job.have_last) pending.* = .{ .key = job.last_key, .sum = job.last_sum };
}

fn runTopSum(job: *RunJob, top: SumTop) !void {
    const heap = std.heap.smp_allocator;
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    var cols = [2]i32{ job.key_col, job.aggs[0].col };
    var none: [0]u8 = .{};
    var slice = RgSlice{ .lo = job.lo, .hi = job.hi, .where = null, .stats = null, .seen = &none };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(&cols, 262144, &hook, false, true, false);
    defer br.close();
    job.hits = try heap.alloc(FSumHit, top.keep);
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        const keyv = try rb.columnValues(0);
        const valv = try rb.columnValues(1);
        if (keyv.n <= 0) continue;
        const kn: usize = @intCast(keyv.n);
        if (@as(usize, @intCast(@max(valv.n, 0))) != kn) return error.ParquetOpenFailed;
        const kb = keyv.ptr[0 .. kn * 8];
        const vb = valv.ptr[0 .. kn * 8];
        var i: usize = 0;
        var cur = job.cur_key;
        var sum = job.cur_sum;
        var have = job.saw_cur;
        while (i < kn) : (i += 1) {
            const k = std.mem.readInt(i64, kb[i * 8 ..][0..8], .little);
            const v: f64 = @bitCast(std.mem.readInt(u64, vb[i * 8 ..][0..8], .little));
            if (have and k != cur) {
                if (k < cur) {
                    job.slow = true;
                    return;
                }
                if (!job.have_first) {
                    job.first_key = cur;
                    job.first_sum = sum;
                    job.have_first = true;
                } else offerSum(job.hits, &job.nhit, .{ .key = cur, .sum = sum }, top);
                sum = 0;
            }
            have = true;
            cur = k;
            sum += v;
        }
        job.cur_key = cur;
        job.cur_sum = sum;
        job.saw_cur = have;
    }
    if (!job.saw_cur) return;
    if (!job.have_first) {
        job.first_key = job.cur_key;
        job.first_sum = job.cur_sum;
        job.have_first = true;
        job.one_key = true;
    } else {
        job.last_key = job.cur_key;
        job.last_sum = job.cur_sum;
        job.have_last = true;
    }
}

fn runJob(job: *RunJob) error{Canceled}!void {
    bindCancel(job.cancel);
    defer bindCancel(null);
    runJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn runJobInner(job: *RunJob) !void {
    if (job.top) |top| {
        try runTopSum(job, top);
        return;
    }
    const heap = std.heap.smp_allocator;
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    var cols: std.ArrayList(i32) = .empty;
    defer cols.deinit(heap);
    try cols.append(heap, job.key_col);
    for (job.aggs) |agg| if (agg.col >= 0) try cols.append(heap, agg.col);
    var none: [0]u8 = .{};
    var slice = RgSlice{ .lo = job.lo, .hi = job.hi, .where = null, .stats = null, .seen = &none };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(cols.items, 262144, &hook, false, true, false);
    defer br.close();
    var have = false;
    var cur: i64 = 0;
    const running = try heap.alloc(NumPay, job.aggs.len);
    defer heap.free(running);
    @memset(running, .{});
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        const keyv = try rb.columnValues(0);
        if (keyv.n <= 0) continue;
        const kn: usize = @intCast(keyv.n);
        if (keyv.nulls != null and bitmapHasNull(keyv.nulls, kn)) {
            job.slow = true;
            return;
        }
        const key_bytes = keyv.ptr[0 .. kn * job.key_width];
        var meas = try heap.alloc(struct { bytes: []const u8, nulls: ?[*]const u8, width: u8 }, job.aggs.len);
        defer heap.free(meas);
        var batch_i: i32 = 1;
        for (job.aggs, 0..) |agg, ai| {
            if (agg.col < 0) {
                meas[ai] = .{ .bytes = &.{}, .nulls = null, .width = 0 };
                continue;
            }
            const vals = try rb.columnValues(batch_i);
            batch_i += 1;
            const n: usize = @intCast(@max(vals.n, 0));
            if (n != kn) return error.ParquetOpenFailed;
            meas[ai] = .{
                .bytes = if (n == 0) &.{} else vals.ptr[0 .. n * agg.width],
                .nulls = vals.nulls,
                .width = agg.width,
            };
        }
        var row: usize = 0;
        while (row < kn) : (row += 1) {
            if ((row & 8191) == 0) try pollCancel();
            const off = row * job.key_width;
            const key: i64 = if (job.key_width == 4)
                @as(i64, std.mem.readInt(i32, key_bytes[off..][0..4], .little))
            else
                std.mem.readInt(i64, key_bytes[off..][0..8], .little);
            if (have and key < cur) {
                job.slow = true;
                return;
            }
            if (have and key != cur) {
                try job.keys.append(heap, cur);
                try job.pays.appendSlice(heap, running);
                @memset(running, .{});
            }
            have = true;
            cur = key;
            for (job.aggs, meas, 0..) |agg, mv, ai| {
                if (agg.col >= 0 and arrowIsNull(mv.nulls, row)) continue;
                const voff = row * mv.width;
                switch (agg.kind) {
                    .count => {
                        running[ai].count += 1;
                        running[ai].seen = true;
                    },
                    .sum, .avg => {
                        if (agg.is_float) {
                            const fv: f64 = if (mv.width == 4)
                                @as(f32, @bitCast(std.mem.readInt(u32, mv.bytes[voff..][0..4], .little)))
                            else
                                @bitCast(std.mem.readInt(u64, mv.bytes[voff..][0..8], .little));
                            running[ai].sum_f += fv;
                            running[ai].is_float = true;
                        } else {
                            const iv: i64 = if (mv.width == 4)
                                std.mem.readInt(i32, mv.bytes[voff..][0..4], .little)
                            else
                                std.mem.readInt(i64, mv.bytes[voff..][0..8], .little);
                            running[ai].sum_i += iv;
                        }
                        running[ai].count += 1;
                        running[ai].seen = true;
                    },
                    .min, .max => {
                        if (agg.is_float) {
                            const fv: f64 = if (mv.width == 4)
                                @as(f32, @bitCast(std.mem.readInt(u32, mv.bytes[voff..][0..4], .little)))
                            else
                                @bitCast(std.mem.readInt(u64, mv.bytes[voff..][0..8], .little));
                            if (!running[ai].seen or (agg.kind == .min and fv < running[ai].ext_f) or (agg.kind == .max and fv > running[ai].ext_f))
                                running[ai].ext_f = fv;
                            running[ai].is_float = true;
                        } else {
                            const iv: i64 = if (mv.width == 4)
                                std.mem.readInt(i32, mv.bytes[voff..][0..4], .little)
                            else
                                std.mem.readInt(i64, mv.bytes[voff..][0..8], .little);
                            if (!running[ai].seen or (agg.kind == .min and iv < running[ai].ext_i) or (agg.kind == .max and iv > running[ai].ext_i))
                                running[ai].ext_i = iv;
                            running[ai].is_date = agg.is_date;
                        }
                        running[ai].count += 1;
                        running[ai].seen = true;
                    },
                }
            }
        }
    }
    if (have) {
        try job.keys.append(heap, cur);
        try job.pays.appendSlice(heap, running);
    }
}

fn combinePay(dst: *NumPay, src: NumPay, agg: RunAgg) void {
    switch (agg.kind) {
        .count => {
            dst.count += src.count;
            dst.seen = dst.seen or src.seen;
        },
        .sum, .avg => {
            dst.count += src.count;
            dst.sum_f += src.sum_f;
            dst.sum_i += src.sum_i;
            dst.is_float = dst.is_float or src.is_float;
            dst.seen = dst.seen or src.seen;
        },
        .min => {
            dst.count += src.count;
            if (!src.seen) return;
            if (!dst.seen or (agg.is_float and src.ext_f < dst.ext_f) or (!agg.is_float and src.ext_i < dst.ext_i)) {
                dst.ext_f = src.ext_f;
                dst.ext_i = src.ext_i;
            }
            dst.is_float = agg.is_float;
            dst.is_date = agg.is_date;
            dst.seen = true;
        },
        .max => {
            dst.count += src.count;
            if (!src.seen) return;
            if (!dst.seen or (agg.is_float and src.ext_f > dst.ext_f) or (!agg.is_float and src.ext_i > dst.ext_i)) {
                dst.ext_f = src.ext_f;
                dst.ext_i = src.ext_i;
            }
            dst.is_float = agg.is_float;
            dst.is_date = agg.is_date;
            dst.seen = true;
        },
    }
}

fn sortedIntGroups(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    acc: *GroupAcc,
    stats: ?*ScanStats,
) !bool {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return false;
    if (!sortedIntShape(query) or filesHaveDeletes(files) or files.len == 0) return false;
    const heap = std.heap.smp_allocator;
    const nagg = countAggs(query);
    const aggs = try heap.alloc(RunAgg, nagg);
    defer heap.free(aggs);
    var key_col: i32 = 0;
    var key_width: u8 = 0;
    var key_dt: DataType = .int64;
    var key_date = false;
    var values_clean = true;
    var planned = false;
    for (files) |file| {
        if (file.format != .parquet or file.bytes != null or aws.isRemote(file.path)) return false;
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        var found_key = false;
        var col_i: i32 = 0;
        while (col_i < reader.numColumns()) : (col_i += 1) {
            const meta = reader.column(col_i) orelse continue;
            if (!colSame(meta.name, query.group_by[0])) continue;
            if (!numericFileCol(reader, col_i) or reader.columnRepLevel(col_i) != 0) return false;
            const width: u8 = switch (meta.physical_type) {
                .int32 => 4,
                .int64 => 8,
                else => return false,
            };
            if (!boundsRise(reader, col_i, width)) return false;
            if (!planned) {
                key_col = col_i;
                key_width = width;
                key_dt = if (width == 4) .int32 else .int64;
                const logical = parquet.columnLogical(reader, col_i);
                key_date = @as(parquet.LogicalId, @enumFromInt(logical.id)) == .date;
            } else if (key_col != col_i or key_width != width) return false;
            found_key = true;
            break;
        }
        if (!found_key) return false;
        var ai: usize = 0;
        for (query.items) |item| {
            if (item != .agg) continue;
            const agg = item.agg;
            if (agg.kind == .count and agg.arg == null) {
                if (!planned) aggs[ai] = .{ .kind = .count, .out = .int64 };
                ai += 1;
                continue;
            }
            const name = agg.arg orelse return false;
            var mc: i32 = 0;
            var found = false;
            while (mc < reader.numColumns()) : (mc += 1) {
                const meta = reader.column(mc) orelse continue;
                if (!colSame(meta.name, name)) continue;
                if (reader.columnRepLevel(mc) != 0) return false;
                const logical = parquet.columnLogical(reader, mc);
                const lid: parquet.LogicalId = @enumFromInt(logical.id);
                if (lid == .decimal or lid == .timestamp or lid == .uuid) return false;
                const width: u8 = switch (meta.physical_type) {
                    .int32 => 4,
                    .int64 => 8,
                    .float => 4,
                    .double => 8,
                    else => return false,
                };
                const is_float = meta.physical_type == .float or meta.physical_type == .double;
                const is_date = lid == .date;
                const out: DataType = switch (agg.kind) {
                    .count => .int64,
                    .avg => .float64,
                    .sum => if (is_float) .float64 else .int64,
                    .min, .max => switch (meta.physical_type) {
                        .int32 => .int32,
                        .int64 => .int64,
                        .float => .float32,
                        .double => .float64,
                        else => return false,
                    },
                };
                if (!planned) {
                    aggs[ai] = .{
                        .kind = agg.kind,
                        .col = mc,
                        .width = width,
                        .is_float = is_float,
                        .is_date = is_date,
                        .out = out,
                    };
                } else if (aggs[ai].col != mc or aggs[ai].width != width or aggs[ai].kind != agg.kind) return false;
                if (!columnAllPresent(reader, mc)) values_clean = false;
                found = true;
                break;
            }
            if (!found) return false;
            ai += 1;
        }
        planned = true;
    }
    if (!planned) return false;
    const top_opt: ?SumTop = if (values_clean) fastSumSpec(query, aggs, key_width) else null;

    var merged_keys: std.ArrayList(i64) = .empty;
    var merged_pays: std.ArrayList(NumPay) = .empty;
    errdefer merged_keys.deinit(heap);
    errdefer merged_pays.deinit(heap);
    var top_hits: []FSumHit = &.{};
    var top_n: usize = 0;
    var pending: ?FSumHit = null;
    if (top_opt) |spec| top_hits = try heap.alloc(FSumHit, spec.keep);
    defer if (top_hits.len > 0) heap.free(top_hits);
    for (files) |file| {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const nrg = reader.numRowGroups();
        if (nrg <= 0) {
            if (stats) |s| s.files_opened += 1;
            continue;
        }
        const width_n = @min(scanWidth(), @as(usize, @intCast(nrg)));
        const groups: i32 = @intCast((@as(usize, @intCast(nrg)) + width_n - 1) / width_n);
        const jobs = try heap.alloc(RunJob, width_n);
        defer heap.free(jobs);
        for (jobs, 0..) |*job, w| {
            const lo: i32 = @intCast(w * @as(usize, @intCast(groups)));
            var hi: i32 = lo + groups;
            if (hi > nrg) hi = nrg;
            job.* = .{
                .path = file.path,
                .key_col = key_col,
                .key_width = key_width,
                .aggs = aggs,
                .lo = lo,
                .hi = hi,
                .cancel = bound_cancel,
                .top = top_opt,
            };
        }
        defer for (jobs) |*job| {
            job.keys.deinit(heap);
            job.pays.deinit(heap);
            if (job.hits.len > 0) heap.free(job.hits);
        };
        var group: std.Io.Group = .init;
        var joined = false;
        defer if (!joined) group.cancel(t.io);
        for (jobs) |*job| {
            group.concurrent(t.io, runJob, .{job}) catch |err| switch (err) {
                error.ConcurrencyUnavailable => try runJobInner(job),
            };
        }
        group.await(t.io) catch |err| {
            joined = true;
            if (err == error.Canceled) return error.QueryCanceled;
            return err;
        };
        joined = true;
        for (jobs) |job| {
            if (job.err) |e| return e;
            if (job.slow) return false;
        }
        if (stats) |s| s.files_opened += 1;
        if (top_opt) |spec| {
            for (jobs) |*job| absorbTop(job, &pending, top_hits, &top_n, spec);
        } else for (jobs) |*job| {
            var ri: usize = 0;
            while (ri < job.keys.items.len) : (ri += 1) {
                const key = job.keys.items[ri];
                const src = job.pays.items[ri * nagg ..][0..nagg];
                if (merged_keys.items.len > 0 and merged_keys.items[merged_keys.items.len - 1] == key) {
                    const base = (merged_keys.items.len - 1) * nagg;
                    for (aggs, 0..) |agg, ai| combinePay(&merged_pays.items[base + ai], src[ai], agg);
                } else if (merged_keys.items.len > 0 and key < merged_keys.items[merged_keys.items.len - 1]) {
                    return false;
                } else {
                    try merged_keys.append(heap, key);
                    try merged_pays.appendSlice(heap, src);
                }
            }
            job.keys.deinit(heap);
            job.pays.deinit(heap);
            job.keys = .empty;
            job.pays = .empty;
        }
    }
    if (top_opt) |spec| {
        if (pending) |p| offerSum(top_hits, &top_n, p, spec);
        std.mem.sort(FSumHit, top_hits[0..top_n], spec, hitBefore);
        acc.kind = .runs;
        acc.key_dt = key_dt;
        acc.key_date = key_date;
        acc.sum_float = true;
        acc.run_keys = try heap.alloc(i64, top_n);
        acc.run_pay = try heap.alloc(NumPay, top_n);
        for (top_hits[0..top_n], 0..) |h, i| {
            acc.run_keys[i] = h.key;
            acc.run_pay[i] = .{ .sum_f = h.sum, .count = 1, .is_float = true, .seen = true };
        }
        acc.run_desc = try allocator.dupe(RunAgg, aggs);
        merged_keys.deinit(heap);
        merged_pays.deinit(heap);
        return true;
    }
    acc.kind = .runs;
    acc.key_dt = key_dt;
    acc.key_date = key_date;
    acc.sum_float = blk: {
        for (aggs) |agg| if (agg.is_float) break :blk true;
        break :blk false;
    };
    acc.run_keys = try merged_keys.toOwnedSlice(heap);
    acc.run_pay = try merged_pays.toOwnedSlice(heap);
    acc.run_desc = try allocator.dupe(RunAgg, aggs);
    return true;
}

/// Float slots, not a hash entry, while the integer domain stays inside 4,194,304 keys.
const dense_sum_span: u64 = 1 << 22;

const DenseJob = struct {
    path: []const u8,
    key_col: i32,
    key_width: u8,
    val_col: i32,
    lo: i32,
    hi: i32,
    min: i64,
    span: u64,
    sums: []f64 = &.{},
    bits: []u64 = &.{},
    cancel: ?*CancelState,
    slow: bool = false,
    err: ?anyerror = null,
};

fn sumSpan(min: i64, max: i64) ?u64 {
    if (max < min) return 0;
    const span: i128 = @as(i128, max) - @as(i128, min) + 1;
    if (span <= 0 or span > dense_sum_span) return null;
    return @intCast(span);
}

fn denseSumJob(job: *DenseJob) error{Canceled}!void {
    bindCancel(job.cancel);
    defer bindCancel(null);
    denseSumJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn denseSumJobInner(job: *DenseJob) !void {
    const heap = std.heap.smp_allocator;
    const span: usize = @intCast(job.span);
    job.sums = try heap.alloc(f64, span);
    @memset(job.sums, 0);
    const nwords = (span + 63) / 64;
    job.bits = try heap.alloc(u64, nwords);
    @memset(job.bits, 0);
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    var cols = [2]i32{ job.key_col, job.val_col };
    var none: [0]u8 = .{};
    var slice = RgSlice{ .lo = job.lo, .hi = job.hi, .where = null, .stats = null, .seen = &none };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(&cols, 262144, &hook, false, true, false);
    defer br.close();
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        const keyv = try rb.columnValues(0);
        const valv = try rb.columnValues(1);
        if (keyv.n <= 0) continue;
        const kn: usize = @intCast(keyv.n);
        if (@as(usize, @intCast(@max(valv.n, 0))) != kn) return error.ParquetOpenFailed;
        const kb = keyv.ptr[0 .. kn * job.key_width];
        const vb = valv.ptr[0 .. kn * 8];
        var row: usize = 0;
        while (row < kn) : (row += 1) {
            if ((row & 8191) == 0) try pollCancel();
            const koff = row * job.key_width;
            const key: i64 = if (job.key_width == 4)
                @as(i64, std.mem.readInt(i32, kb[koff..][0..4], .little))
            else
                std.mem.readInt(i64, kb[koff..][0..8], .little);
            if (key < job.min) {
                job.slow = true;
                return;
            }
            const delta: u64 = @intCast(key - job.min);
            if (delta >= job.span) {
                job.slow = true;
                return;
            }
            const v: f64 = @bitCast(std.mem.readInt(u64, vb[row * 8 ..][0..8], .little));
            const di: usize = @intCast(delta);
            job.sums[di] += v;
            job.bits[di >> 6] |= @as(u64, 1) << @truncate(di);
        }
    }
}

fn denseSumGroups(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    acc: *GroupAcc,
    stats: ?*ScanStats,
) !bool {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return false;
    if (!sortedIntShape(query) or filesHaveDeletes(files) or files.len == 0) return false;
    const heap = std.heap.smp_allocator;
    var key_col: i32 = 0;
    var key_width: u8 = 0;
    var key_dt: DataType = .int64;
    var key_date = false;
    var val_col: i32 = 0;
    var gmin: i64 = 0;
    var gmax: i64 = 0;
    var saw_dom = false;
    var planned = false;
    var agg_desc: RunAgg = .{ .kind = .sum, .out = .float64, .is_float = true };
    for (files) |file| {
        if (file.format != .parquet or file.bytes != null or aws.isRemote(file.path)) return false;
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        var found_key = false;
        var col_i: i32 = 0;
        while (col_i < reader.numColumns()) : (col_i += 1) {
            const meta = reader.column(col_i) orelse continue;
            if (!colSame(meta.name, query.group_by[0])) continue;
            if (!numericFileCol(reader, col_i) or reader.columnRepLevel(col_i) != 0) return false;
            const width: u8 = switch (meta.physical_type) {
                .int32 => 4,
                .int64 => 8,
                else => return false,
            };
            if (!columnAllPresent(reader, col_i)) return false;
            const dom = intDomain(reader, col_i, width) orelse return false;
            if (!planned) {
                key_col = col_i;
                key_width = width;
                key_dt = if (width == 4) .int32 else .int64;
                const logical = parquet.columnLogical(reader, col_i);
                key_date = @as(parquet.LogicalId, @enumFromInt(logical.id)) == .date;
            } else if (key_col != col_i or key_width != width) return false;
            if (!saw_dom or dom.min < gmin) gmin = dom.min;
            if (!saw_dom or dom.max > gmax) gmax = dom.max;
            saw_dom = true;
            found_key = true;
            break;
        }
        if (!found_key) return false;
        var nagg: usize = 0;
        for (query.items) |item| {
            if (item != .agg) continue;
            nagg += 1;
            if (nagg > 1) return false;
            const agg = item.agg;
            if (agg.kind != .sum) return false;
            const name = agg.arg orelse return false;
            var mc: i32 = 0;
            var found = false;
            while (mc < reader.numColumns()) : (mc += 1) {
                const meta = reader.column(mc) orelse continue;
                if (!colSame(meta.name, name)) continue;
                if (reader.columnRepLevel(mc) != 0) return false;
                const logical = parquet.columnLogical(reader, mc);
                const lid: parquet.LogicalId = @enumFromInt(logical.id);
                if (lid == .decimal or lid == .timestamp or lid == .uuid) return false;
                if (meta.physical_type != .double) return false;
                if (!columnAllPresent(reader, mc)) return false;
                if (!planned) {
                    val_col = mc;
                    agg_desc = .{ .kind = .sum, .col = mc, .width = 8, .is_float = true, .out = .float64 };
                } else if (val_col != mc) return false;
                found = true;
                break;
            }
            if (!found) return false;
        }
        if (nagg != 1) return false;
        planned = true;
    }
    if (!planned or !saw_dom) return false;
    const span = sumSpan(gmin, gmax) orelse return false;
    const spec = fastSumSpec(query, &.{agg_desc}, key_width);
    if (span == 0) {
        acc.kind = .runs;
        acc.key_dt = key_dt;
        acc.key_date = key_date;
        acc.sum_float = true;
        acc.run_desc = try allocator.dupe(RunAgg, &.{agg_desc});
        return true;
    }

    const total = try heap.alloc(f64, @intCast(span));
    defer heap.free(total);
    @memset(total, 0);
    const nwords = (@as(usize, @intCast(span)) + 63) / 64;
    const seen = try heap.alloc(u64, nwords);
    defer heap.free(seen);
    @memset(seen, 0);

    for (files) |file| {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const nrg = reader.numRowGroups();
        if (nrg <= 0) {
            if (stats) |s| s.files_opened += 1;
            continue;
        }
        const width_n = @min(scanWidth(), @as(usize, @intCast(nrg)));
        const groups: i32 = @intCast((@as(usize, @intCast(nrg)) + width_n - 1) / width_n);
        const jobs = try heap.alloc(DenseJob, width_n);
        defer heap.free(jobs);
        for (jobs, 0..) |*job, w| {
            const lo: i32 = @intCast(w * @as(usize, @intCast(groups)));
            var hi: i32 = lo + groups;
            if (hi > nrg) hi = nrg;
            job.* = .{
                .path = file.path,
                .key_col = key_col,
                .key_width = key_width,
                .val_col = val_col,
                .lo = lo,
                .hi = hi,
                .min = gmin,
                .span = span,
                .cancel = bound_cancel,
            };
        }
        defer for (jobs) |*job| {
            if (job.sums.len > 0) heap.free(job.sums);
            if (job.bits.len > 0) heap.free(job.bits);
        };
        var group: std.Io.Group = .init;
        var joined = false;
        defer if (!joined) group.cancel(t.io);
        for (jobs) |*job| {
            group.concurrent(t.io, denseSumJob, .{job}) catch |err| switch (err) {
                error.ConcurrencyUnavailable => try denseSumJobInner(job),
            };
        }
        group.await(t.io) catch |err| {
            joined = true;
            if (err == error.Canceled) return error.QueryCanceled;
            return err;
        };
        joined = true;
        for (jobs) |job| {
            if (job.err) |e| return e;
            if (job.slow) return false;
        }
        if (stats) |s| s.files_opened += 1;
        for (jobs) |job| {
            for (total, job.sums) |*dst, src| dst.* += src;
            for (seen, job.bits) |*dst, src| dst.* |= src;
        }
    }

    if (spec) |top| {
        var hits = try heap.alloc(FSumHit, top.keep);
        defer heap.free(hits);
        var nh: usize = 0;
        var i: usize = 0;
        while (i < span) : (i += 1) {
            if ((seen[i >> 6] & (@as(u64, 1) << @truncate(i))) == 0) continue;
            offerSum(hits, &nh, .{ .key = gmin + @as(i64, @intCast(i)), .sum = total[i] }, top);
        }
        std.mem.sort(FSumHit, hits[0..nh], top, hitBefore);
        acc.kind = .runs;
        acc.key_dt = key_dt;
        acc.key_date = key_date;
        acc.sum_float = true;
        acc.run_keys = try heap.alloc(i64, nh);
        acc.run_pay = try heap.alloc(NumPay, nh);
        for (hits[0..nh], 0..) |h, ri| {
            acc.run_keys[ri] = h.key;
            acc.run_pay[ri] = .{ .sum_f = h.sum, .count = 1, .is_float = true, .seen = true };
        }
        acc.run_desc = try allocator.dupe(RunAgg, &.{agg_desc});
        return true;
    }

    var nseen: usize = 0;
    for (seen) |w| nseen += @popCount(w);
    acc.kind = .runs;
    acc.key_dt = key_dt;
    acc.key_date = key_date;
    acc.sum_float = true;
    acc.run_keys = try heap.alloc(i64, nseen);
    acc.run_pay = try heap.alloc(NumPay, nseen);
    var ri: usize = 0;
    var i: usize = 0;
    while (i < span) : (i += 1) {
        if ((seen[i >> 6] & (@as(u64, 1) << @truncate(i))) == 0) continue;
        acc.run_keys[ri] = gmin + @as(i64, @intCast(i));
        acc.run_pay[ri] = .{ .sum_f = total[i], .count = 1, .is_float = true, .seen = true };
        ri += 1;
    }
    acc.run_desc = try allocator.dupe(RunAgg, &.{agg_desc});
    return true;
}

const CountJob = struct {
    path: []const u8,
    key_col: i32,
    key_width: u8,
    lo: i32,
    hi: i32,
    min: i64,
    span: u64,
    counts: []u64 = &.{},
    bits: []u64 = &.{},
    cancel: ?*CancelState,
    slow: bool = false,
    err: ?anyerror = null,
};

fn denseCountJob(job: *CountJob) error{Canceled}!void {
    bindCancel(job.cancel);
    defer bindCancel(null);
    denseCountJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn denseCountJobInner(job: *CountJob) !void {
    const heap = std.heap.smp_allocator;
    const span: usize = @intCast(job.span);
    job.counts = try heap.alloc(u64, span);
    @memset(job.counts, 0);
    const nwords = (span + 63) / 64;
    job.bits = try heap.alloc(u64, nwords);
    @memset(job.bits, 0);
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    var cols = [1]i32{job.key_col};
    var none: [0]u8 = .{};
    var slice = RgSlice{ .lo = job.lo, .hi = job.hi, .where = null, .stats = null, .seen = &none };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(&cols, 262144, &hook, false, true, false);
    defer br.close();
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        const keyv = try rb.columnValues(0);
        if (keyv.n <= 0) continue;
        const kn: usize = @intCast(keyv.n);
        if (keyv.nulls != null and bitmapHasNull(keyv.nulls, kn)) {
            job.slow = true;
            return;
        }
        const kb = keyv.ptr[0 .. kn * job.key_width];
        var row: usize = 0;
        while (row < kn) : (row += 1) {
            if ((row & 8191) == 0) try pollCancel();
            const koff = row * job.key_width;
            const key: i64 = if (job.key_width == 4)
                @as(i64, std.mem.readInt(i32, kb[koff..][0..4], .little))
            else
                std.mem.readInt(i64, kb[koff..][0..8], .little);
            if (key < job.min) {
                job.slow = true;
                return;
            }
            const delta: u64 = @intCast(key - job.min);
            if (delta >= job.span) {
                job.slow = true;
                return;
            }
            const di: usize = @intCast(delta);
            job.counts[di] += 1;
            job.bits[di >> 6] |= @as(u64, 1) << @truncate(di);
        }
    }
}

fn denseCountGroups(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    acc: *GroupAcc,
    stats: ?*ScanStats,
) !bool {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return false;
    if (!sortedIntShape(query) or filesHaveDeletes(files) or files.len == 0) return false;
    var ncount: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        ncount += 1;
        if (ncount > 1 or item.agg.kind != .count or item.agg.arg != null) return false;
    }
    if (ncount != 1) return false;
    const heap = std.heap.smp_allocator;
    var key_col: i32 = 0;
    var key_width: u8 = 0;
    var key_dt: DataType = .int64;
    var key_date = false;
    var gmin: i64 = 0;
    var gmax: i64 = 0;
    var saw_dom = false;
    var planned = false;
    for (files) |file| {
        if (file.format != .parquet or file.bytes != null or aws.isRemote(file.path)) return false;
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        var found_key = false;
        var col_i: i32 = 0;
        while (col_i < reader.numColumns()) : (col_i += 1) {
            const meta = reader.column(col_i) orelse continue;
            if (!colSame(meta.name, query.group_by[0])) continue;
            if (!numericFileCol(reader, col_i) or reader.columnRepLevel(col_i) != 0) return false;
            const width: u8 = switch (meta.physical_type) {
                .int32 => 4,
                .int64 => 8,
                else => return false,
            };
            if (!columnAllPresent(reader, col_i)) return false;
            const dom = intDomain(reader, col_i, width) orelse return false;
            if (!planned) {
                key_col = col_i;
                key_width = width;
                key_dt = if (width == 4) .int32 else .int64;
                const logical = parquet.columnLogical(reader, col_i);
                key_date = @as(parquet.LogicalId, @enumFromInt(logical.id)) == .date;
            } else if (key_col != col_i or key_width != width) return false;
            if (!saw_dom or dom.min < gmin) gmin = dom.min;
            if (!saw_dom or dom.max > gmax) gmax = dom.max;
            saw_dom = true;
            found_key = true;
            break;
        }
        if (!found_key) return false;
        planned = true;
    }
    if (!planned or !saw_dom) return false;
    const span = sumSpan(gmin, gmax) orelse return false;
    const agg_desc = RunAgg{ .kind = .count, .out = .int64 };
    if (span == 0) {
        acc.kind = .runs;
        acc.key_dt = key_dt;
        acc.key_date = key_date;
        acc.run_desc = try allocator.dupe(RunAgg, &.{agg_desc});
        return true;
    }
    const total = try heap.alloc(u64, @intCast(span));
    defer heap.free(total);
    @memset(total, 0);
    const nwords = (@as(usize, @intCast(span)) + 63) / 64;
    const seen = try heap.alloc(u64, nwords);
    defer heap.free(seen);
    @memset(seen, 0);
    for (files) |file| {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const nrg = reader.numRowGroups();
        if (nrg <= 0) {
            if (stats) |s| s.files_opened += 1;
            continue;
        }
        const width_n = @min(scanWidth(), @as(usize, @intCast(nrg)));
        const groups: i32 = @intCast((@as(usize, @intCast(nrg)) + width_n - 1) / width_n);
        const jobs = try heap.alloc(CountJob, width_n);
        defer heap.free(jobs);
        for (jobs, 0..) |*job, w| {
            const lo: i32 = @intCast(w * @as(usize, @intCast(groups)));
            var hi: i32 = lo + groups;
            if (hi > nrg) hi = nrg;
            job.* = .{
                .path = file.path,
                .key_col = key_col,
                .key_width = key_width,
                .lo = lo,
                .hi = hi,
                .min = gmin,
                .span = span,
                .cancel = bound_cancel,
            };
        }
        defer for (jobs) |*job| {
            if (job.counts.len > 0) heap.free(job.counts);
            if (job.bits.len > 0) heap.free(job.bits);
        };
        var group: std.Io.Group = .init;
        var joined = false;
        defer if (!joined) group.cancel(t.io);
        for (jobs) |*job| {
            group.concurrent(t.io, denseCountJob, .{job}) catch |err| switch (err) {
                error.ConcurrencyUnavailable => try denseCountJobInner(job),
            };
        }
        group.await(t.io) catch |err| {
            joined = true;
            if (err == error.Canceled) return error.QueryCanceled;
            return err;
        };
        joined = true;
        for (jobs) |job| {
            if (job.err) |e| return e;
            if (job.slow) return false;
        }
        if (stats) |s| s.files_opened += 1;
        for (jobs) |job| {
            for (total, job.counts) |*dst, src| dst.* += src;
            for (seen, job.bits) |*dst, src| dst.* |= src;
        }
    }
    var nseen: usize = 0;
    for (seen) |w| nseen += @popCount(w);
    acc.kind = .runs;
    acc.key_dt = key_dt;
    acc.key_date = key_date;
    acc.run_keys = try heap.alloc(i64, nseen);
    acc.run_pay = try heap.alloc(NumPay, nseen);
    var ri: usize = 0;
    var i: usize = 0;
    while (i < span) : (i += 1) {
        if ((seen[i >> 6] & (@as(u64, 1) << @truncate(i))) == 0) continue;
        acc.run_keys[ri] = gmin + @as(i64, @intCast(i));
        acc.run_pay[ri] = .{ .count = total[i], .seen = true };
        ri += 1;
    }
    acc.run_desc = try allocator.dupe(RunAgg, &.{agg_desc});
    return true;
}

fn payState(p: NumPay, agg: RunAgg) AggState {
    return .{
        .kind = agg.kind,
        .count = p.count,
        .sum_f = p.sum_f,
        .sum_w = p.sum_i,
        .min_i = p.ext_i,
        .max_i = p.ext_i,
        .min_f = p.ext_f,
        .max_f = p.ext_f,
        .is_float = agg.is_float or p.is_float,
        .is_date = agg.is_date or p.is_date,
        .inited = p.seen or agg.kind == .count,
        .wide_sum = !agg.is_float and (agg.kind == .sum or agg.kind == .avg) and !i128FitsI64(p.sum_i),
    };
}

fn payOrder(agg: RunAgg, x: NumPay, y: NumPay) std.math.Order {
    if (agg.kind == .avg) {
        if (x.count == 0 and y.count == 0) return .eq;
        if (x.count == 0) return .gt;
        if (y.count == 0) return .lt;
        const xa: f64 = if (agg.is_float) x.sum_f else @floatFromInt(x.sum_i);
        const ya: f64 = if (agg.is_float) y.sum_f else @floatFromInt(y.sum_i);
        return std.math.order(xa / @as(f64, @floatFromInt(x.count)), ya / @as(f64, @floatFromInt(y.count)));
    }
    const xn = agg.kind != .count and !x.seen;
    const yn = agg.kind != .count and !y.seen;
    if (xn and yn) return .eq;
    if (xn) return .gt;
    if (yn) return .lt;
    return switch (agg.kind) {
        .count => std.math.order(x.count, y.count),
        .sum => if (agg.is_float) std.math.order(x.sum_f, y.sum_f) else std.math.order(x.sum_i, y.sum_i),
        .avg => unreachable,
        .min, .max => if (agg.is_float) std.math.order(x.ext_f, y.ext_f) else std.math.order(x.ext_i, y.ext_i),
    };
}

fn orderAgg(query: sql.Query, name: []const u8) ?usize {
    var ai: usize = 0;
    for (query.items) |item| {
        switch (item) {
            .agg => |agg| {
                if (agg.alias) |al| if (colSame(al, name)) return ai;
                ai += 1;
            },
            else => {},
        }
    }
    return null;
}

fn runBefore(acc: *GroupAcc, query: sql.Query, a: usize, b: usize) bool {
    const nd = acc.run_desc.len;
    for (query.order_by) |ob| {
        if (colSame(ob.column, query.group_by[0])) {
            const ord = std.math.order(acc.run_keys[a], acc.run_keys[b]);
            if (ord == .eq) continue;
            return if (ob.desc) ord == .gt else ord == .lt;
        }
        const ai = orderAgg(query, ob.column) orelse return false;
        const ord = payOrder(acc.run_desc[ai], acc.run_pay[a * nd + ai], acc.run_pay[b * nd + ai]);
        if (ord == .eq) continue;
        return if (ob.desc) ord == .gt else ord == .lt;
    }
    return false;
}

fn siftUpRun(acc: *GroupAcc, query: sql.Query, heap: []usize, start: usize) void {
    var i = start;
    while (i > 0) {
        const parent = (i - 1) / 2;
        if (!runBefore(acc, query, heap[parent], heap[i])) break;
        std.mem.swap(usize, &heap[parent], &heap[i]);
        i = parent;
    }
}

fn siftDownRun(acc: *GroupAcc, query: sql.Query, heap: []usize, start: usize) void {
    var i = start;
    while (true) {
        var worst = i;
        const left = i * 2 + 1;
        const right = left + 1;
        if (left < heap.len and runBefore(acc, query, heap[worst], heap[left])) worst = left;
        if (right < heap.len and runBefore(acc, query, heap[worst], heap[right])) worst = right;
        if (worst == i) break;
        std.mem.swap(usize, &heap[worst], &heap[i]);
        i = worst;
    }
}

/// Indices of the leading rows, already ordered. Null when the sort keys are not the group key or an aggregate alias.
fn leadingRuns(allocator: std.mem.Allocator, acc: *GroupAcc, query: sql.Query) !?[]usize {
    if (query.having != null or query.distinct or query.hasWindow() or query.order_by.len == 0) return null;
    const lim = query.limit orelse return null;
    const keep_u = (query.offset orelse 0) +| lim;
    if (keep_u >= acc.run_keys.len) return null;
    const keep: usize = @intCast(keep_u);
    for (query.order_by) |ob| {
        if (colSame(ob.column, query.group_by[0])) continue;
        if (orderAgg(query, ob.column) == null) return null;
    }
    const heap = try allocator.alloc(usize, keep);
    var n: usize = 0;
    var row: usize = 0;
    while (row < acc.run_keys.len) : (row += 1) {
        if ((row & 8191) == 0) try pollCancel();
        if (n < keep) {
            heap[n] = row;
            n += 1;
            siftUpRun(acc, query, heap[0..n], n - 1);
        } else if (runBefore(acc, query, row, heap[0])) {
            heap[0] = row;
            siftDownRun(acc, query, heap[0..n], 0);
        }
    }
    var i: usize = 1;
    while (i < n) : (i += 1) siftUpRun(acc, query, heap[0..n], i);
    std.mem.sort(usize, heap[0..n], SortRun{ .acc = acc, .query = query }, SortRun.before);
    return heap[0..n];
}

const SortRun = struct {
    acc: *GroupAcc,
    query: sql.Query,
    fn before(ctx: SortRun, a: usize, b: usize) bool {
        return runBefore(ctx.acc, ctx.query, a, b);
    }
};

fn finishRuns(allocator: std.mem.Allocator, acc: *GroupAcc, query: sql.Query) !Batch {
    if (try leadingRuns(allocator, acc, query)) |idx| {
        defer allocator.free(idx);
        return finishRunRows(allocator, acc, query, idx);
    }
    const all = try allocator.alloc(usize, acc.run_keys.len);
    defer allocator.free(all);
    for (all, 0..) |*slot, i| slot.* = i;
    return finishRunRows(allocator, acc, query, all);
}

fn finishRunRows(allocator: std.mem.Allocator, acc: *GroupAcc, query: sql.Query, idx: []const usize) !Batch {
    const n = idx.len;
    const nd = acc.run_desc.len;
    const ncols = aggOutLen(query);
    const out_cols = try allocator.alloc(Column, ncols);
    var col_i: usize = 0;
    var agg_i: usize = 0;
    for (query.items) |item| {
        switch (item) {
            .window => {},
            .column => |c| {
                const name = c.alias orelse c.name;
                var col: Column = .{
                    .name = name,
                    .data_type = acc.key_dt,
                    .len = n,
                    .logical_date = acc.key_date and (acc.key_dt == .int32 or acc.key_dt == .int64),
                };
                switch (acc.key_dt) {
                    .int32 => {
                        col.i32s = try allocator.alloc(i32, n);
                        for (idx, 0..) |src, i| col.i32s[i] = @intCast(acc.run_keys[src]);
                    },
                    .int64 => {
                        col.i64s = try allocator.alloc(i64, n);
                        for (idx, 0..) |src, i| col.i64s[i] = acc.run_keys[src];
                    },
                    else => return error.TypeMismatch,
                }
                out_cols[col_i] = col;
                col_i += 1;
            },
            .agg => |agg| {
                const desc = acc.run_desc[agg_i];
                var template = if (n == 0) payState(.{}, desc) else payState(acc.run_pay[idx[0] * nd + agg_i], desc);
                if (!desc.is_float and (agg.kind == .sum or agg.kind == .avg)) {
                    for (idx) |src| {
                        const p = acc.run_pay[src * nd + agg_i];
                        if (!i128FitsI64(p.sum_i)) template.wide_sum = true;
                    }
                }
                const dummy: Column = .{
                    .name = agg.arg orelse "",
                    .data_type = desc.out,
                    .len = 0,
                    .logical_date = desc.is_date,
                };
                var col = try finalizeAgg(allocator, template, dummy, try aggName(allocator, agg), n);
                for (idx, 0..) |src, i| {
                    const p = acc.run_pay[src * nd + agg_i];
                    try writeAggCell(&col, payState(p, desc), i, allocator);
                }
                out_cols[col_i] = col;
                col_i += 1;
                agg_i += 1;
            },
            else => return error.UnsupportedSql,
        }
    }
    return .{ .columns = out_cols, .len = n };
}

fn parallelParquetGroups(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    query: sql.Query,
    acc: *GroupAcc,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    vec_size: i32,
) !bool {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return false;
    if (file.bytes != null or aws.isRemote(file.path)) return false;
    if (!hashAggFast(query) and !(query.group_by.len > 1 and dictTextShape(query))) return false;
    const width = scanWidth();
    if (width < 2) return false;

    const plan = blk: {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const n = reader.numRowGroups();
        const picked = try pickParquetColumns(allocator, reader, wanted);
        defer allocator.free(picked);
        const gi = findPicked(reader, picked, query.group_by[0]) orelse return false;
        if (!groupFileCol(reader, picked[gi])) return false;
        if (query.group_by.len > 1) {
            for (query.group_by) |gname| {
                const gj = findPicked(reader, picked, gname) orelse return false;
                const meta = reader.column(picked[gj]) orelse return false;
                if (meta.physical_type != .byte_array) return false;
            }
        }
        for (query.items) |item| {
            if (item != .agg) continue;
            if (item.agg.arg) |arg| {
                const pi = findPicked(reader, picked, arg) orelse return false;
                if (!groupFileCol(reader, picked[pi])) return false;
            }
        }
        if (query.where) |w| {
            if (scanPred(w)) |p| {
                const pi = findPicked(reader, picked, p.name) orelse return false;
                if (!numericFileCol(reader, picked[pi])) return false;
            } else return false;
        }
        const nrows = reader.numRows();
        const by_row = n < 2 and nrows >= 65536 and columnsHaveOffsetIndex(reader, picked);
        if (n < 2 and !by_row) return false;
        break :blk .{ .nrg = n, .nrows = nrows, .by_row = by_row };
    };

    const n: usize = if (plan.by_row) width else @min(width, @as(usize, @intCast(plan.nrg)));
    var queue = RgQueue{ .nrg = plan.nrg };
    const jobs = try allocator.alloc(HSlice, n);
    defer allocator.free(jobs);
    defer for (jobs) |*job| job.acc.deinit();

    if (plan.by_row) {
        const base: i64 = @divFloor(plan.nrows, @as(i64, @intCast(n)));
        var extra: i64 = @mod(plan.nrows, @as(i64, @intCast(n)));
        var off: i64 = 0;
        for (jobs) |*job| {
            const span = base + if (extra > 0) blk: {
                extra -= 1;
                break :blk @as(i64, 1);
            } else 0;
            job.* = .{
                .path = file.path,
                .query = query,
                .wanted = wanted,
                .vec_size = vec_size,
                .lo = 0,
                .hi = 0,
                .row_off = off,
                .row_len = span,
                .stats = stats,
                .cancel = bound_cancel,
                .acc = .{ .alloc = std.heap.smp_allocator },
            };
            off += span;
        }
    } else {
        for (jobs) |*job| {
            job.* = .{
                .path = file.path,
                .query = query,
                .wanted = wanted,
                .vec_size = vec_size,
                .lo = 0,
                .hi = 0,
                .stats = stats,
                .cancel = bound_cancel,
                .queue = &queue,
                .acc = .{ .alloc = std.heap.smp_allocator },
            };
        }
    }

    var group: std.Io.Group = .init;
    var joined = false;
    defer if (!joined) group.cancel(t.io);
    for (jobs) |*job| {
        group.concurrent(t.io, groupSliceJob, .{job}) catch |err| switch (err) {
            error.ConcurrencyUnavailable => try groupSliceJobInner(job),
        };
    }
    group.await(t.io) catch |err| {
        joined = true;
        if (err == error.Canceled) return error.QueryCanceled;
        return err;
    };
    joined = true;

    for (jobs) |job| {
        if (job.err) |e| return e;
        if (job.slow) return false;
    }
    for (jobs) |job| {
        acc.sum_float = acc.sum_float or job.acc.sum_float;
        if (job.acc.kind == .ints) {
            acc.key_dt = job.acc.key_dt;
            acc.key_date = acc.key_date or job.acc.key_date;
            var it = job.acc.ints.iterator();
            while (it.next()) |e| {
                const dst = try acc.touchInt(e.key_ptr.*, query);
                for (dst, e.value_ptr.*) |*d, s| try mergeAggInto(d, s);
            }
        } else if (job.acc.kind == .strs) {
            acc.key_dt = .utf8;
            var it = job.acc.strs.iterator();
            while (it.next()) |e| {
                const raw = e.key_ptr.*;
                const dst = if (query.group_by.len > 1)
                    try acc.touchBlob(raw, query)
                else if (raw.len > 0 and raw[0] == 1)
                    try acc.touchUtf8(raw[1..], query)
                else
                    try acc.touchUtf8("", query);
                for (dst, e.value_ptr.*) |*d, s| {
                    var src = s;
                    if (src.is_str) {
                        src.min_s = try acc.alloc.dupe(u8, src.min_s);
                        src.max_s = try acc.alloc.dupe(u8, src.max_s);
                    }
                    try mergeAggInto(d, src);
                }
            }
        }
    }
    return true;
}

fn executeHashAgg(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    vec_size: i32,
) !Batch {
    _ = fallback_schema;
    try validateAgg(query);
    var acc = GroupAcc{ .alloc = allocator };
    defer acc.deinit();
    var vec_aa = std.heap.ArenaAllocator.init(t.allocator);
    defer vec_aa.deinit();

    if (try sortedIntGroups(allocator, t, files, query, &acc, stats)) {} else if (try denseSumGroups(allocator, t, files, query, &acc, stats)) {} else if (try denseCountGroups(allocator, t, files, query, &acc, stats)) {} else for (files) |file| {
        try checkCancel();
        if (query.where) |expr| {
            if (iceberg.canSkipFile(file, expr)) {
                if (stats) |s| s.files_pruned += 1;
                continue;
            }
        }
        if (stats) |s| s.files_opened += 1;
        switch (file.format) {
            .avro => return error.UnsupportedType,
            .glacier => {
                var reader = try native.Reader.openLocation(allocator, t, file.path);
                defer reader.close();
                while (try reader.nextPage(vec_aa.allocator(), wanted, query.where)) |page| {
                    var vec = page;
                    if (query.where) |expr| vec = try filterExpr(vec_aa.allocator(), vec, expr, null);
                    if (vec.len == 0) {
                        _ = vec_aa.reset(.retain_capacity);
                        continue;
                    }
                    try ingestGroupRows(&acc, vec, query);
                    _ = vec_aa.reset(.retain_capacity);
                }
            },
            .parquet => {
                if (try parallelParquetGroups(allocator, t, file, query, &acc, stats, wanted, vec_size))
                    continue;
                var reader = try parquet.openLocation(allocator, t, file.path);
                defer reader.close();
                const picked = try pickParquetColumns(allocator, reader, wanted);
                if (picked.len == 0) return error.ColumnNotFound;
                var rg_filter: RgFilter = .{ .preserve_dict = true };
                defer rg_filter.deinit();
                var br = try beginParquetBatch(reader, picked, vec_size, query.where, stats, &rg_filter);
                defer br.close();
                while (try br.next()) |rb_val| {
                    var rb = rb_val;
                    defer rb.deinit();
                    if (rb.numRows() <= 0) continue;
                    if (try foldGroupBatch(&acc, reader, rb, picked, query, vec_aa.allocator())) {
                        _ = vec_aa.reset(.retain_capacity);
                        continue;
                    }
                    var vec = try batchFromRowBatch(vec_aa.allocator(), reader, rb, picked);
                    if (query.where) |expr| vec = try filterExpr(vec_aa.allocator(), vec, expr, null);
                    if (vec.len > 0) try ingestGroupRows(&acc, vec, query);
                    _ = vec_aa.reset(.retain_capacity);
                }
            },
        }
    }

    var batch = try finishGroups(allocator, &acc, query);
    if (query.having) |expr| batch = try filterExpr(allocator, batch, expr, query);
    return applyTail(allocator, batch, query, .{ .where_done = true, .agg_done = true });
}

fn dictBytes(dict: parquet.RowBatch.DictCol, ix: usize) ?[]const u8 {
    const offs = dict.offsets orelse return null;
    if (ix >= @as(usize, @intCast(dict.dict_count))) return null;
    const at: usize = offs[ix];
    const len = std.mem.readInt(u32, dict.dict_ptr[at..][0..4], .little);
    return dict.dict_ptr[at + 4 ..][0..len];
}

const DictRank = struct {
    dict: parquet.RowBatch.DictCol,
    fn less(ctx: DictRank, a: u32, b: u32) bool {
        const sa = dictBytes(ctx.dict, a) orelse return false;
        const sb = dictBytes(ctx.dict, b) orelse return false;
        return std.mem.order(u8, sa, sb) == .lt;
    }
};

fn rankDict(dict: parquet.RowBatch.DictCol, alloc: std.mem.Allocator) ![]u32 {
    const n: usize = @intCast(dict.dict_count);
    const order = try alloc.alloc(u32, n);
    var i: usize = 0;
    while (i < n) : (i += 1) order[i] = @intCast(i);
    std.mem.sort(u32, order, DictRank{ .dict = dict }, DictRank.less);
    const rank = try alloc.alloc(u32, n);
    for (order, 0..) |ix, pos| rank[ix] = @intCast(pos);
    return rank;
}

fn keepStrExtreme(st: *AggState, kind: sql.AggKind, text: []const u8, alloc: std.mem.Allocator) !void {
    const cur = if (kind == .min) st.min_s else st.max_s;
    const ord = std.mem.order(u8, text, cur);
    const replace = !st.inited or (kind == .min and ord == .lt) or (kind == .max and ord == .gt);
    if (replace) {
        const owned = try alloc.dupe(u8, text);
        if (kind == .min) st.min_s = owned else st.max_s = owned;
    }
    st.is_str = true;
    st.inited = true;
}

fn foldDictText(
    acc: *GroupAcc,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    picked: []const i32,
    gi: usize,
    query: sql.Query,
    alloc: std.mem.Allocator,
) !bool {
    if (query.where != null) return false;
    const key_dict = rb.columnDictionary(@intCast(gi)) orelse return false;
    if (key_dict.offsets == null or key_dict.dict_count <= 0) return false;
    const nrows = key_dict.indices.len;
    if (bitmapHasNull(key_dict.nulls, nrows)) return false;
    const nd: usize = @intCast(key_dict.dict_count);

    const Use = struct {
        kind: sql.AggKind,
        dict: parquet.RowBatch.DictCol = undefined,
        rank: []const u32 = &.{},
        valued: bool = false,
    };
    var uses: std.ArrayList(Use) = .empty;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (agg.kind == .count and agg.arg == null) {
            try uses.append(alloc, .{ .kind = .count });
            continue;
        }
        if (agg.kind != .min and agg.kind != .max) return false;
        const arg = agg.arg orelse return false;
        const pi = findPicked(reader, picked, arg) orelse return false;
        const meta = reader.column(picked[pi]) orelse return error.ParquetOpenFailed;
        if (meta.physical_type != .byte_array) return false;
        const vd = rb.columnDictionary(@intCast(pi)) orelse return false;
        if (vd.offsets == null or vd.indices.len != nrows) return false;
        if (bitmapHasNull(vd.nulls, nrows)) return false;
        const rank = try rankDict(vd, alloc);
        try uses.append(alloc, .{ .kind = agg.kind, .dict = vd, .rank = rank, .valued = true });
    }
    if (uses.items.len == 0) return false;

    const counts = try alloc.alloc(u64, nd);
    @memset(counts, 0);
    const nuse = uses.items.len;
    const best = try alloc.alloc(u32, nd * nuse);
    const saw = try alloc.alloc(u8, nd * nuse);
    @memset(saw, 0);

    var row: usize = 0;
    while (row < nrows) : (row += 1) {
        const ki: usize = key_dict.indices[row];
        if (ki >= nd) return error.ParquetOpenFailed;
        counts[ki] += 1;
        for (uses.items, 0..) |u, ui| {
            if (!u.valued) continue;
            const vi = u.dict.indices[row];
            if (vi >= u.rank.len) return error.ParquetOpenFailed;
            const slot = ki * nuse + ui;
            if (saw[slot] == 0 or switch (u.kind) {
                .min => u.rank[vi] < u.rank[best[slot]],
                .max => u.rank[vi] > u.rank[best[slot]],
                else => false,
            }) {
                best[slot] = vi;
                saw[slot] = 1;
            }
        }
    }

    var ki: usize = 0;
    while (ki < nd) : (ki += 1) {
        if (counts[ki] == 0) continue;
        const text = dictBytes(key_dict, ki) orelse return error.ParquetOpenFailed;
        const sts = try acc.touchUtf8(text, query);
        for (uses.items, 0..) |u, ui| {
            const st = &sts[ui];
            st.count += counts[ki];
            if (!u.valued) continue;
            const vi = best[ki * nuse + ui];
            const extreme = dictBytes(u.dict, vi) orelse return error.ParquetOpenFailed;
            try keepStrExtreme(st, u.kind, extreme, acc.alloc);
        }
    }
    return true;
}

fn foldGroupBatch(
    acc: *GroupAcc,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    picked: []const i32,
    query: sql.Query,
    alloc: std.mem.Allocator,
) !bool {
    const gname = query.group_by[0];
    const gi = findPicked(reader, picked, gname) orelse return false;
    const key_meta = reader.column(picked[gi]) orelse return error.ParquetOpenFailed;
    if (key_meta.physical_type == .byte_array) {
        if (acc.kind == .ints) return false;
        if (try foldDictText(acc, reader, rb, picked, gi, query, alloc)) return true;
        return foldMultiDict(acc, reader, rb, picked, query, alloc);
    }
    const filt: ?ScanPred = if (query.where) |w| scanPred(w) orelse return false else null;
    const key = try loadNumCol(alloc, reader, rb, gi, picked[gi]) orelse return false;
    if (key.is_decimal) return false;
    if (key.kind != .i32 and key.kind != .i64) return false;
    acc.key_dt = if (key.kind == .i32) .int32 else .int64;
    if (key.is_date) acc.key_date = true;
    if (acc.kind == .strs) return false;

    const Use = struct {
        kind: sql.AggKind,
        name: []const u8 = "",
        col: ?NumCol = null,
    };
    var uses: std.ArrayList(Use) = .empty;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (agg.arg) |arg| {
            const pi = findPicked(reader, picked, arg) orelse return false;
            const loaded = try loadNumCol(alloc, reader, rb, pi, picked[pi]) orelse return false;
            if (loaded.is_decimal) return false;
            if (loaded.n != key.n) return false;
            if (loaded.kind == .f32 or loaded.kind == .f64) acc.sum_float = true;
            try uses.append(alloc, .{ .kind = agg.kind, .name = arg, .col = loaded });
        } else if (agg.kind == .count) {
            try uses.append(alloc, .{ .kind = .count });
        } else return false;
    }

    var pred_on_key = false;
    var pred_ui: ?usize = null;
    if (filt) |p| {
        if (colSame(p.name, gname)) {
            pred_on_key = true;
        } else {
            for (uses.items, 0..) |u, ui| {
                if (u.col != null and colSame(p.name, u.name)) {
                    pred_ui = ui;
                    break;
                }
            }
            if (pred_ui == null) return false;
        }
    }
    var ready = ReadyPred{};
    var pred_float = false;
    if (filt) |p| {
        if (pred_on_key) {
            ready = try prepareScan(p, false, key.kind == .i64, key.is_date, alloc) orelse return false;
        } else if (pred_ui) |ui| {
            const c = uses.items[ui].col.?;
            pred_float = c.kind == .f32 or c.kind == .f64;
            ready = try prepareScan(p, pred_float, c.kind == .i64, c.is_date, alloc) orelse return false;
        }
    }

    if (bitmapHasNull(key.nulls, key.n)) return false;
    for (uses.items) |u| if (u.col) |c| {
        if (bitmapHasNull(c.nulls, c.n)) return false;
    };

    const key_int_dict = key.dict and (key.kind == .i32 or key.kind == .i64);
    if (key_int_dict and pred_ui == null) {
        const nkeys: usize = if (key.kind == .i32) key.i32s.len else key.i64s.len;
        const nuse = uses.items.len;
        const counts = try alloc.alloc(u64, nkeys);
        @memset(counts, 0);
        const Slot = struct {
            sum_i: i128 = 0,
            sum_f: f64 = 0,
            ext_i: i64 = 0,
            ext_f: f64 = 0,
            is_float: bool = false,
            seen: bool = false,
        };
        const slots = try alloc.alloc(Slot, nkeys * nuse);
        @memset(slots, .{});
        var row: usize = 0;
        while (row < key.n) : (row += 1) {
            if ((row & 65535) == 0) try checkCancel();
            const ki: usize = key.idx[row];
            if (ki >= nkeys) return error.ParquetOpenFailed;
            if (filt != null) {
                const kv = key.atI64(row) orelse return error.ParquetOpenFailed;
                if (!ready.keepI(kv)) continue;
            }
            counts[ki] += 1;
            for (uses.items, 0..) |u, ui| {
                const c = u.col orelse continue;
                const slot = &slots[ki * nuse + ui];
                const is_float = c.kind == .f32 or c.kind == .f64;
                slot.is_float = is_float;
                switch (u.kind) {
                    .count => {},
                    .sum, .avg => {
                        if (is_float) {
                            const fv: f64 = if (c.dict) blk: {
                                const ix = c.idx[row];
                                switch (c.kind) {
                                    .f64 => {
                                        if (ix >= c.f64s.len) return error.ParquetOpenFailed;
                                        break :blk c.f64s[ix];
                                    },
                                    .f32 => {
                                        if (ix >= c.f32s.len) return error.ParquetOpenFailed;
                                        break :blk c.f32s[ix];
                                    },
                                    else => return error.ParquetOpenFailed,
                                }
                            } else switch (c.kind) {
                                .f64 => c.f64s[row],
                                .f32 => c.f32s[row],
                                else => return error.ParquetOpenFailed,
                            };
                            slot.sum_f += fv;
                        } else {
                            const iv: i64 = if (c.dict) blk: {
                                const ix = c.idx[row];
                                switch (c.kind) {
                                    .i32 => {
                                        if (ix >= c.i32s.len) return error.ParquetOpenFailed;
                                        break :blk c.i32s[ix];
                                    },
                                    .i64 => {
                                        if (ix >= c.i64s.len) return error.ParquetOpenFailed;
                                        break :blk c.i64s[ix];
                                    },
                                    else => return error.ParquetOpenFailed,
                                }
                            } else switch (c.kind) {
                                .i32 => c.i32s[row],
                                .i64 => c.i64s[row],
                                else => return error.ParquetOpenFailed,
                            };
                            slot.sum_i = try addI128(slot.sum_i, iv);
                        }
                    },
                    .min, .max => {
                        if (is_float) {
                            const fv = c.atF64(row) orelse return error.ParquetOpenFailed;
                            if (!slot.seen or (u.kind == .min and fv < slot.ext_f) or (u.kind == .max and fv > slot.ext_f))
                                slot.ext_f = fv;
                        } else {
                            const iv = c.atI64(row) orelse return error.ParquetOpenFailed;
                            if (!slot.seen or (u.kind == .min and iv < slot.ext_i) or (u.kind == .max and iv > slot.ext_i))
                                slot.ext_i = iv;
                        }
                        slot.seen = true;
                    },
                }
            }
        }
        var i: usize = 0;
        while (i < nkeys) : (i += 1) {
            if (counts[i] == 0) continue;
            const k = dictIntAt(key, @intCast(i)) orelse return error.ParquetOpenFailed;
            const sts = try acc.touchInt(k, query);
            for (uses.items, 0..) |u, ui| {
                const slot = slots[i * nuse + ui];
                const n: u64 = if (u.col == null) counts[i] else if (slot.seen or u.kind == .sum or u.kind == .avg or u.kind == .count) counts[i] else 0;
                const date_unit = if (u.col) |c| c.is_date else false;
                try commitGroupedNum(&sts[ui], u.kind, n, slot.sum_i, slot.sum_f, slot.ext_i, slot.ext_f, slot.is_float, date_unit);
            }
        }
        return true;
    }

    var row: usize = 0;
    while (row < key.n) : (row += 1) {
        const kv = key.atI64(row) orelse return error.ParquetOpenFailed;
        if (filt != null) {
            if (pred_on_key) {
                if (!ready.keepI(kv)) continue;
            } else if (pred_ui) |ui| {
                const c = uses.items[ui].col.?;
                if (pred_float) {
                    const fv = c.atF64(row) orelse return error.ParquetOpenFailed;
                    if (!ready.keepF(fv)) continue;
                } else {
                    const iv = c.atI64(row) orelse return error.ParquetOpenFailed;
                    if (!ready.keepI(iv)) continue;
                }
            }
        }
        const sts = try acc.touchInt(kv, query);
        for (uses.items, 0..) |u, ui| {
            const c = u.col orelse {
                try commitGroupedNum(&sts[ui], u.kind, 1, 0, 0, 0, 0, false, false);
                continue;
            };
            const is_float = c.kind == .f32 or c.kind == .f64;
            if (is_float) {
                const fv = c.atF64(row) orelse return error.ParquetOpenFailed;
                try commitGroupedNum(&sts[ui], u.kind, 1, 0, fv, 0, fv, true, false);
            } else {
                const iv = c.atI64(row) orelse return error.ParquetOpenFailed;
                try commitGroupedNum(&sts[ui], u.kind, 1, @as(i128, iv), 0, iv, 0, false, c.is_date);
            }
        }
    }
    return true;
}

fn ingestGroupRows(acc: *GroupAcc, vec: Batch, query: sql.Query) !void {
    const gname = query.group_by[0];
    const gi = findBatchCol(vec, gname) orelse return error.ColumnNotFound;
    const col = vec.columns[gi];
    var row: usize = 0;
    while (row < vec.len) : (row += 1) {
        try pollCancel();
        switch (col.data_type) {
            .int32, .int64 => {
                if (acc.kind == .strs) return error.TypeMismatch;
                acc.key_dt = col.data_type;
                if (col.logical_date) acc.key_date = true;
                if (col.isNull(row)) continue;
                const key: i64 = if (col.data_type == .int32) col.i32s[row] else col.i64s[row];
                const sts = try acc.touchInt(key, query);
                try feedRow(sts, vec, query, row, acc.alloc);
            },
            .utf8 => {
                if (acc.kind == .ints) return error.TypeMismatch;
                acc.kind = .strs;
                acc.key_dt = .utf8;
                var buf: [512]u8 = undefined;
                var heap: ?[]u8 = null;
                const key: []const u8 = if (col.isNull(row)) blk: {
                    buf[0] = 0;
                    break :blk buf[0..1];
                } else blk: {
                    const s = col.strAt(row);
                    if (s.len + 1 > buf.len) {
                        const big = try acc.alloc.alloc(u8, s.len + 1);
                        big[0] = 1;
                        @memcpy(big[1..], s);
                        heap = big;
                        break :blk big;
                    }
                    buf[0] = 1;
                    @memcpy(buf[1..][0..s.len], s);
                    break :blk buf[0 .. s.len + 1];
                };
                if (acc.strs.getPtr(key)) |sts| {
                    try feedRow(sts.*, vec, query, row, acc.alloc);
                    if (heap) |h| acc.alloc.free(h);
                } else {
                    const owned = heap orelse try acc.alloc.dupe(u8, key);
                    const sts = try makeStates(acc.alloc, query);
                    try feedRow(sts, vec, query, row, acc.alloc);
                    try acc.strs.put(acc.alloc, owned, sts);
                }
            },
            else => return error.UnsupportedType,
        }
    }
}

fn findBatchCol(vec: Batch, name: []const u8) ?usize {
    if (vec.columnIndex(name)) |i| return i;
    const tail = if (std.mem.lastIndexOfScalar(u8, name, '.')) |d| name[d + 1 ..] else return null;
    return vec.columnIndex(tail);
}

fn groupedValueType(acc: *GroupAcc, agg_i: usize, kind: sql.AggKind) DataType {
    if (kind == .count) return .int64;
    if (kind == .avg) return .float64;
    var is_str = false;
    var is_uuid = false;
    var is_decimal = false;
    var is_float = false;
    var wide = false;
    const groups: []const []AggState = switch (acc.kind) {
        .ints => acc.ints.values(),
        .strs => acc.strs.values(),
        .runs => &.{},
        .none => &.{},
    };
    for (groups) |sts| {
        if (agg_i >= sts.len) continue;
        const st = sts[agg_i];
        is_str = is_str or st.is_str;
        is_uuid = is_uuid or st.is_uuid;
        is_decimal = is_decimal or st.is_decimal;
        is_float = is_float or st.is_float;
        wide = wide or !i128FitsI64(st.sum_w);
    }
    return switch (kind) {
        .sum => if (is_float) .float64 else if (is_decimal or wide) .decimal128 else .int64,
        .min, .max => if (is_str) .utf8 else if (is_uuid) .uuid else if (is_decimal) .decimal128 else if (is_float) .float64 else .int64,
        .count, .avg => .int64,
    };
}

fn finishGroups(allocator: std.mem.Allocator, acc: *GroupAcc, query: sql.Query) !Batch {
    if (acc.kind == .runs) return finishRuns(allocator, acc, query);
    const n: usize = switch (acc.kind) {
        .none => 0,
        .ints => acc.ints.count(),
        .strs => acc.strs.count(),
        .runs => 0,
    };
    const ncols = aggOutLen(query);
    const out_cols = try allocator.alloc(Column, ncols);
    var col_i: usize = 0;
    var agg_i: usize = 0;
    const int_keys = acc.ints.keys();
    const int_vals = acc.ints.values();
    const str_keys = acc.strs.keys();
    const str_vals = acc.strs.values();
    for (query.items) |item| {
        switch (item) {
            .window => {},
            .column => |c| {
                const name = c.alias orelse c.name;
                const field: ?usize = if (query.group_by.len > 1) blk: {
                    for (query.group_by, 0..) |g, i| if (colSame(g, c.name)) break :blk i;
                    return error.ColumnNotFound;
                } else null;
                out_cols[col_i] = try finishKeyColumn(allocator, acc, name, n, int_keys, str_keys, field);
                col_i += 1;
            },
            .grouping => |g| {
                out_cols[col_i] = try groupingColumn(allocator, g.alias orelse g.name, n, &.{});
                col_i += 1;
            },
            .agg => |agg| {
                const dummy: Column = .{
                    .name = agg.arg orelse "",
                    .data_type = groupedValueType(acc, agg_i, agg.kind),
                    .len = 0,
                };
                var template: AggState = if (n == 0)
                    .{ .kind = agg.kind, .is_float = acc.sum_float and (agg.kind == .sum or agg.kind == .avg or agg.kind == .min or agg.kind == .max) }
                else switch (acc.kind) {
                    .ints => int_vals[0][agg_i],
                    .strs => str_vals[0][agg_i],
                    .runs => .{ .kind = agg.kind },
                    .none => .{ .kind = agg.kind },
                };
                switch (acc.kind) {
                    .ints => for (int_vals) |sts| {
                        if (agg_i < sts.len) widenIntegerSum(&template, sts[agg_i]);
                    },
                    .strs => for (str_vals) |sts| {
                        if (agg_i < sts.len) widenIntegerSum(&template, sts[agg_i]);
                    },
                    .runs, .none => {},
                }
                var col = try finalizeAgg(allocator, template, dummy, try aggName(allocator, agg), n);
                if (n > 0) {
                    switch (acc.kind) {
                        .ints => for (int_vals, 0..) |sts, gi| try writeAggCell(&col, sts[agg_i], gi, allocator),
                        .strs => for (str_vals, 0..) |sts, gi| try writeAggCell(&col, sts[agg_i], gi, allocator),
                        .runs, .none => {},
                    }
                }
                out_cols[col_i] = col;
                col_i += 1;
                agg_i += 1;
            },
            else => return error.UnsupportedSql,
        }
    }
    return .{ .columns = out_cols, .len = n };
}

fn groupFieldText(blob: []const u8, field: usize) !?[]const u8 {
    var i: usize = 0;
    var f: usize = 0;
    while (f <= field) {
        if (i >= blob.len) return error.ParquetOpenFailed;
        const present = blob[i];
        i += 1;
        if (present == 0) {
            if (f == field) return null;
            f += 1;
            continue;
        }
        if (i >= blob.len) return error.ParquetOpenFailed;
        const tag = blob[i];
        i += 1;
        if (tag != @intFromEnum(DataType.utf8)) return error.ParquetOpenFailed;
        if (i + 4 > blob.len) return error.ParquetOpenFailed;
        const len: usize = std.mem.readInt(u32, blob[i..][0..4], .little);
        i += 4;
        if (i + len > blob.len) return error.ParquetOpenFailed;
        if (f == field) return blob[i..][0..len];
        i += len;
        f += 1;
    }
    return error.ParquetOpenFailed;
}

fn finishKeyColumn(
    allocator: std.mem.Allocator,
    acc: *GroupAcc,
    name: []const u8,
    n: usize,
    int_keys: []i64,
    str_keys: [][]const u8,
    field: ?usize,
) !Column {
    var col: Column = .{
        .name = name,
        .data_type = acc.key_dt,
        .len = n,
        .logical_date = acc.key_date and (acc.key_dt == .int32 or acc.key_dt == .int64),
    };
    switch (acc.key_dt) {
        .int32 => {
            col.i32s = try allocator.alloc(i32, n);
            for (int_keys, 0..) |k, i| col.i32s[i] = @intCast(k);
        },
        .int64 => {
            col.i64s = try allocator.alloc(i64, n);
            @memcpy(col.i64s, int_keys);
        },
        .utf8 => if (field) |fi| {
            var nbytes: usize = 0;
            var any_null = false;
            for (str_keys) |k| {
                const text = try groupFieldText(k, fi);
                if (text) |s| nbytes += s.len else any_null = true;
            }
            const bytes = try allocator.alloc(u8, nbytes);
            const offs = try allocator.alloc(u32, n + 1);
            const valid = try allocator.alloc(u8, n);
            var off: u32 = 0;
            for (str_keys, 0..) |k, i| {
                offs[i] = off;
                const text = try groupFieldText(k, fi);
                if (text) |s| {
                    valid[i] = 1;
                    if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
                    off += @intCast(s.len);
                } else {
                    valid[i] = 0;
                }
            }
            offs[n] = off;
            col.utf8 = .{ .offsets = offs, .bytes = bytes };
            if (any_null) col.valid = valid else allocator.free(valid);
        } else {
            var nbytes: usize = 0;
            for (str_keys) |k| {
                if (k.len > 0 and k[0] == 1) nbytes += k.len - 1;
            }
            const bytes = try allocator.alloc(u8, nbytes);
            const offs = try allocator.alloc(u32, n + 1);
            const valid = try allocator.alloc(u8, n);
            var off: u32 = 0;
            var any_null = false;
            for (str_keys, 0..) |k, i| {
                offs[i] = off;
                if (k.len == 0 or k[0] == 0) {
                    valid[i] = 0;
                    any_null = true;
                } else {
                    valid[i] = 1;
                    const s = k[1..];
                    if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
                    off += @intCast(s.len);
                }
            }
            offs[n] = off;
            col.utf8 = .{ .offsets = offs, .bytes = bytes };
            if (any_null) col.valid = valid else allocator.free(valid);
        },
        else => return error.UnsupportedType,
    }
    return col;
}

const ZoneHit = enum { all, none };

fn flipZone(hit: ZoneHit) ZoneHit {
    return if (hit == .all) .none else .all;
}

/// What a comparison says about every value inside `[min, max]`.
/// `min_lit` is the order of the stored minimum against the literal, and that
/// stored minimum is a lower bound. `max_lit` uses the stored maximum, an
/// upper bound. `point` is true only when both bounds are exact and equal.
fn zoneOrd(op: sql.CmpOp, min_lit: std.math.Order, max_lit: std.math.Order, point: bool) ?ZoneHit {
    const min_gt = min_lit == .gt;
    const min_ge = min_lit != .lt;
    const max_lt = max_lit == .lt;
    const max_le = max_lit != .gt;
    const min_eq = min_lit == .eq;
    return switch (op) {
        .ge => if (min_ge) .all else if (max_lt) .none else null,
        .gt => if (min_gt) .all else if (max_le) .none else null,
        .le => if (max_le) .all else if (min_gt) .none else null,
        .lt => if (max_lt) .all else if (min_ge) .none else null,
        .eq => if (point and min_eq) .all else if (min_gt or max_lt) .none else null,
        .ne => if (min_gt or max_lt) .all else if (point and min_eq) .none else null,
    };
}

fn zoneBytes(pred: ScanPred, b: parquet.StatBounds) ?ZoneHit {
    if (b.has_min_max == 0) return null;
    const minb = b.minBytes();
    const maxb = b.maxBytes();
    const point = b.min_exact != 0 and b.max_exact != 0 and std.mem.eql(u8, minb, maxb);
    const hit: ZoneHit = switch (pred.form) {
        .cmp => blk: {
            const lit = switch (pred.lit) {
                .string => |s| s,
                else => return null,
            };
            break :blk zoneOrd(pred.op, std.mem.order(u8, minb, lit), std.mem.order(u8, maxb, lit), point) orelse return null;
        },
        .between => blk: {
            const lo = switch (pred.lo) {
                .string => |s| s,
                else => return null,
            };
            const hi = switch (pred.hi) {
                .string => |s| s,
                else => return null,
            };
            if (std.mem.order(u8, lo, hi) == .gt) break :blk ZoneHit.none;
            const min_ge = std.mem.order(u8, minb, lo) != .lt;
            const max_le = std.mem.order(u8, maxb, hi) != .gt;
            if (min_ge and max_le) break :blk ZoneHit.all;
            if (std.mem.order(u8, maxb, lo) == .lt or std.mem.order(u8, minb, hi) == .gt) break :blk ZoneHit.none;
            return null;
        },
        .inset => blk: {
            if (pred.negated) {
                for (pred.values) |v| if (v == .null) return null;
            }
            var outside = true;
            var point_hit = false;
            for (pred.values) |v| switch (v) {
                .null => {},
                .string => |s| {
                    if (std.mem.order(u8, s, minb) == .lt or std.mem.order(u8, s, maxb) == .gt) continue;
                    outside = false;
                    if (point and std.mem.eql(u8, s, minb)) point_hit = true;
                },
                else => return null,
            };
            if (point and point_hit) break :blk ZoneHit.all;
            if (outside) break :blk ZoneHit.none;
            return null;
        },
        .like => blk: {
            if (!likeMatchesAll(pred.pattern, pred.escape)) return null;
            break :blk ZoneHit.all;
        },
    };
    return if (pred.negated) flipZone(hit) else hit;
}

fn zoneBoundI64(bytes: []const u8, phys: parquet.PhysicalType) ?i64 {
    const wide = statI128(bytes, phys) orelse return null;
    if (wide < std.math.minInt(i64) or wide > std.math.maxInt(i64)) return null;
    return @intCast(wide);
}

fn zoneLitI64(lit: sql.Literal, phys: parquet.PhysicalType) ?i64 {
    if (lit != .int) return null;
    const n = lit.int;
    if (phys == .int32 and (n < std.math.minInt(i32) or n > std.math.maxInt(i32))) return null;
    return n;
}

fn zoneInts(pred: ScanPred, b: parquet.StatBounds, phys: parquet.PhysicalType) ?ZoneHit {
    if (b.has_min_max == 0) return null;
    const minv = zoneBoundI64(b.minBytes(), phys) orelse return null;
    const maxv = zoneBoundI64(b.maxBytes(), phys) orelse return null;
    const point = minv == maxv;
    const hit: ZoneHit = switch (pred.form) {
        .cmp => blk: {
            const lit = zoneLitI64(pred.lit, phys) orelse return null;
            break :blk zoneOrd(pred.op, std.math.order(minv, lit), std.math.order(maxv, lit), point) orelse return null;
        },
        .between => blk: {
            const lo = zoneLitI64(pred.lo, phys) orelse return null;
            const hi = zoneLitI64(pred.hi, phys) orelse return null;
            if (lo > hi) break :blk ZoneHit.none;
            if (minv >= lo and maxv <= hi) break :blk ZoneHit.all;
            if (maxv < lo or minv > hi) break :blk ZoneHit.none;
            return null;
        },
        .inset => blk: {
            if (pred.negated) {
                for (pred.values) |v| if (v == .null) return null;
            }
            var outside = true;
            var point_hit = false;
            for (pred.values) |v| {
                if (v == .null) continue;
                const n = zoneLitI64(v, phys) orelse return null;
                if (n < minv or n > maxv) continue;
                outside = false;
                if (point and n == minv) point_hit = true;
            }
            if (point and point_hit) break :blk ZoneHit.all;
            if (outside) break :blk ZoneHit.none;
            return null;
        },
        .like => return null,
    };
    return if (pred.negated) flipZone(hit) else hit;
}

/// Rows of this group that survive the predicate, when min/max and the null
/// count already decide it. Null means the pages still have to be read.
fn zoneGroupRows(pred: ScanPred, b: parquet.StatBounds, phys: parquet.PhysicalType) ?u64 {
    const hit: ZoneHit = switch (phys) {
        .byte_array => zoneBytes(pred, b) orelse return null,
        .int32, .int64 => zoneInts(pred, b, phys) orelse return null,
        else => return null,
    };
    switch (hit) {
        .none => return 0,
        .all => {
            if (b.has_null_count == 0 or b.num_values < 0 or b.null_count < 0) return null;
            if (b.null_count > b.num_values) return null;
            return @intCast(b.num_values - b.null_count);
        },
    }
}

fn addZoneCount(states: []AggState, query: sql.Query, n: u64) void {
    var ai: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        states[ai].count += n;
        if (n > 0) states[ai].inited = true;
        ai += 1;
    }
}

const ZoneCol = struct {
    index: i32,
    phys: parquet.PhysicalType,
};

/// COUNT whose predicate is settled by column statistics on every row group.
/// A group that still needs its pages makes the whole call give up, with no
/// counts published.
fn globalCountFromZone(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    path: []const u8,
    query: sql.Query,
    states: []AggState,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    sample: *?Batch,
) !bool {
    if (!textCountFilter(query)) return false;
    const pred = scanPred(query.where.?) orelse return false;
    if (aws.isRemote(path)) {
        var reader = try parquet.openLocation(allocator, t, path);
        defer reader.close();
        return finishZoneCount(allocator, reader, query, pred, states, stats, wanted, sample);
    }
    var lease = try parquet.leaseLocalMeta(t.io, path);
    defer lease.release();
    return finishZoneCount(allocator, lease.reader, query, pred, states, stats, wanted, sample);
}

fn finishZoneCount(
    allocator: std.mem.Allocator,
    reader: parquet.Reader,
    query: sql.Query,
    pred: ScanPred,
    states: []AggState,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    sample: *?Batch,
) !bool {
    const picked = try pickParquetColumns(allocator, reader, wanted);
    defer allocator.free(picked);
    const col = zoneFileCol(reader, picked, pred) orelse return false;
    const nrg = reader.numRowGroups();
    if (nrg <= 0) return false;
    var total: u64 = 0;
    var pruned: usize = 0;
    var rg: i32 = 0;
    while (rg < nrg) : (rg += 1) {
        try checkCancel();
        const b = reader.columnBounds(rg, col.index) catch return false;
        const rows = zoneGroupRows(pred, b, col.phys) orelse return false;
        if (rows == 0) pruned += 1 else total += rows;
    }
    if (sample.* == null) sample.* = try emptyFromPicked(allocator, reader, picked);
    addZoneCount(states, query, total);
    if (stats) |s| s.row_groups_pruned += pruned;
    return true;
}

fn zoneFileCol(reader: parquet.Reader, picked: []const i32, pred: ScanPred) ?ZoneCol {
    const pi = findPicked(reader, picked, pred.name) orelse return null;
    const file_col = picked[pi];
    if (reader.columnRepeats(file_col)) return null;
    const meta = reader.column(file_col) orelse return null;
    const lid: parquet.LogicalId = @enumFromInt(parquet.columnLogical(reader, file_col).id);
    if (lid == .decimal or lid == .uuid) return null;
    switch (meta.physical_type) {
        .byte_array, .int32, .int64 => {},
        else => return null,
    }
    return .{ .index = file_col, .phys = meta.physical_type };
}

/// True when this row group was answered from statistics.
fn takeZoneGroup(job: *GSlice, reader: parquet.Reader, picked: []const i32, rg: i32) bool {
    if (!textCountFilter(job.query)) return false;
    const pred = scanPred(job.query.where.?) orelse return false;
    const col = zoneFileCol(reader, picked, pred) orelse return false;
    const b = reader.columnBounds(rg, col.index) catch return false;
    const rows = zoneGroupRows(pred, b, col.phys) orelse return false;
    addZoneCount(job.states, job.query, rows);
    if (rows == 0) {
        if (job.stats) |s| _ = @atomicRmw(usize, &s.row_groups_pruned, .Add, 1, .monotonic);
    } else job.any = true;
    return true;
}

/// Unfiltered COUNT/MIN/MAX of text, taken from exact Parquet statistics.
/// A row group whose bound is missing or truncated falls back to a scan.
fn globalByteAggFromStats(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    path: []const u8,
    query: sql.Query,
    states: []AggState,
    wanted: ?[]const []const u8,
    sample: *?Batch,
) !bool {
    if (query.where != null or aggIsDistinct(query)) return false;
    const remote = aws.isRemote(path);
    var owned: ?parquet.Reader = null;
    defer if (owned) |*r| r.close();
    var lease: ?parquet.MetaLease = null;
    defer if (lease) |*held| held.release();
    const reader: parquet.Reader = if (remote) blk: {
        owned = try parquet.openLocation(allocator, t, path);
        break :blk owned.?;
    } else blk: {
        lease = try parquet.leaseLocalMeta(t.io, path);
        break :blk lease.?.reader;
    };
    const picked = try pickParquetColumns(allocator, reader, wanted);
    defer allocator.free(picked);
    const nrg = reader.numRowGroups();
    if (nrg <= 0) return false;

    const Use = struct { state: usize, kind: sql.AggKind, col: i32 };
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    var uses: std.ArrayList(Use) = .empty;
    var si: usize = 0;
    var text = false;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (agg.kind != .count and agg.kind != .min and agg.kind != .max) return false;
        if (agg.arg) |arg| {
            const pi = findPicked(reader, picked, arg) orelse return false;
            const file_col = picked[pi];
            const meta = reader.column(file_col) orelse return false;
            if (meta.physical_type != .byte_array) return false;
            const lid: parquet.LogicalId = @enumFromInt(parquet.columnLogical(reader, file_col).id);
            if (lid == .decimal or lid == .uuid) return false;
            text = true;
            try uses.append(aa, .{ .state = si, .kind = agg.kind, .col = file_col });
        } else if (agg.kind == .count) {
            try uses.append(aa, .{ .state = si, .kind = .count, .col = -1 });
        } else return false;
        si += 1;
    }
    if (!text or uses.items.len != states.len) return false;

    const best = try aa.alloc([]const u8, states.len);
    const have = try aa.alloc(bool, states.len);
    @memset(have, false);
    const nonnull = try aa.alloc(u64, states.len);
    @memset(nonnull, 0);
    var rows: u64 = 0;
    var anchor: i32 = -1;
    for (uses.items) |u| if (u.col >= 0) {
        anchor = u.col;
        break;
    };
    if (anchor < 0) return false;

    var rg: i32 = 0;
    while (rg < nrg) : (rg += 1) {
        try checkCancel();
        const base = reader.columnBounds(rg, anchor) catch return false;
        if (base.num_values < 0) return false;
        rows += @intCast(base.num_values);
        for (uses.items) |u| {
            if (u.col < 0) continue;
            const b = if (u.col == anchor) base else reader.columnBounds(rg, u.col) catch return false;
            if (b.num_values < 0) return false;
            const values: u64 = @intCast(b.num_values);
            if (u.kind == .count) {
                if (b.has_null_count == 0) return false;
                if (b.null_count < 0 or @as(u64, @intCast(b.null_count)) > values) return false;
                nonnull[u.state] += values - @as(u64, @intCast(b.null_count));
                continue;
            }
            const all_null = b.has_null_count != 0 and b.null_count == b.num_values;
            if (all_null or values == 0) continue;
            if (b.has_min_max == 0 or b.min_exact == 0 or b.max_exact == 0) return false;
            const bound = if (u.kind == .min) b.minBytes() else b.maxBytes();
            const worse = !have[u.state] or switch (u.kind) {
                .min => std.mem.order(u8, bound, best[u.state]) == .lt,
                .max => std.mem.order(u8, bound, best[u.state]) == .gt,
                .count, .sum, .avg => false,
            };
            if (worse) {
                best[u.state] = try aa.dupe(u8, bound);
                have[u.state] = true;
            }
        }
    }

    for (uses.items) |u| {
        switch (u.kind) {
            .count => states[u.state].count += if (u.col < 0) rows else nonnull[u.state],
            .min => if (have[u.state]) {
                states[u.state].min_s = try allocator.dupe(u8, best[u.state]);
                states[u.state].is_str = true;
                states[u.state].inited = true;
            },
            .max => if (have[u.state]) {
                states[u.state].max_s = try allocator.dupe(u8, best[u.state]);
                states[u.state].is_str = true;
                states[u.state].inited = true;
            },
            .sum, .avg => return false,
        }
    }
    if (sample.* == null) sample.* = try emptyFromPicked(allocator, reader, picked);
    return true;
}

fn statI128(bytes: []const u8, phys: parquet.PhysicalType) ?i128 {
    return switch (phys) {
        .int32 => if (bytes.len < 4) null else std.mem.readInt(i32, bytes[0..4], .little),
        .int64 => if (bytes.len < 8) null else std.mem.readInt(i64, bytes[0..8], .little),
        else => null,
    };
}

fn statF64(bytes: []const u8, phys: parquet.PhysicalType) ?f64 {
    return switch (phys) {
        .float => blk: {
            if (bytes.len < 4) break :blk null;
            const f: f32 = @bitCast(std.mem.readInt(u32, bytes[0..4], .little));
            break :blk f;
        },
        .double => if (bytes.len < 8) null else @bitCast(std.mem.readInt(u64, bytes[0..8], .little)),
        else => null,
    };
}

/// Unfiltered COUNT/MIN/MAX of a fixed-width number, taken from exact
/// Parquet statistics. A missing or truncated bound falls back to a scan.
fn globalNumAggFromStats(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    path: []const u8,
    query: sql.Query,
    states: []AggState,
    wanted: ?[]const []const u8,
    sample: *?Batch,
) !bool {
    if (query.where != null or aggIsDistinct(query)) return false;
    const remote = aws.isRemote(path);
    var owned: ?parquet.Reader = null;
    defer if (owned) |*r| r.close();
    var lease: ?parquet.MetaLease = null;
    defer if (lease) |*held| held.release();
    const reader: parquet.Reader = if (remote) blk: {
        owned = try parquet.openLocation(allocator, t, path);
        break :blk owned.?;
    } else blk: {
        lease = try parquet.leaseLocalMeta(t.io, path);
        break :blk lease.?.reader;
    };
    const nrg = reader.numRowGroups();
    if (nrg <= 0) return false;

    const Use = struct {
        state: usize,
        kind: sql.AggKind,
        col: i32,
        phys: parquet.PhysicalType = .boolean,
        is_float: bool = false,
        is_decimal: bool = false,
        is_date: bool = false,
        scale: i32 = 0,
        prec: i32 = 0,
    };
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    var uses: std.ArrayList(Use) = .empty;
    var si: usize = 0;
    var numeric = false;
    for (query.items) |item| {
        if (item != .agg) continue;
        const agg = item.agg;
        if (agg.kind != .count and agg.kind != .min and agg.kind != .max) return false;
        if (agg.arg) |arg| {
            const file_col = findFileCol(reader, arg) orelse return false;
            const meta = reader.column(file_col) orelse return false;
            const logical = parquet.columnLogical(reader, file_col);
            const lid: parquet.LogicalId = @enumFromInt(logical.id);
            if (lid == .timestamp or lid == .uuid) return false;
            const dec = lid == .decimal;
            const is_date = lid == .date;
            switch (meta.physical_type) {
                .int32, .int64 => {},
                .float, .double => if (dec or is_date) return false,
                else => return false,
            }
            if (dec and logical.scale < 0) return false;
            numeric = true;
            try uses.append(aa, .{
                .state = si,
                .kind = agg.kind,
                .col = file_col,
                .phys = meta.physical_type,
                .is_float = meta.physical_type == .float or meta.physical_type == .double,
                .is_decimal = dec,
                .is_date = is_date,
                .scale = if (dec) logical.scale else 0,
                .prec = if (dec) logical.precision else 0,
            });
        } else if (agg.kind == .count) {
            try uses.append(aa, .{ .state = si, .kind = .count, .col = -1 });
        } else return false;
        si += 1;
    }
    if (!numeric or uses.items.len != states.len) return false;

    const Acc = struct {
        have: bool = false,
        count: u64 = 0,
        min_i: i64 = 0,
        max_i: i64 = 0,
        min_d: i128 = 0,
        max_d: i128 = 0,
        min_f: f64 = 0,
        max_f: f64 = 0,
    };
    const acc = try aa.alloc(Acc, states.len);
    @memset(acc, .{});
    var rows: u64 = 0;
    var anchor: i32 = -1;
    for (uses.items) |u| if (u.col >= 0) {
        anchor = u.col;
        break;
    };
    if (anchor < 0) return false;

    var rg: i32 = 0;
    while (rg < nrg) : (rg += 1) {
        try checkCancel();
        const base = reader.columnBounds(rg, anchor) catch return false;
        if (base.num_values < 0) return false;
        rows += @intCast(base.num_values);
        for (uses.items) |u| {
            if (u.col < 0) continue;
            const b = if (u.col == anchor) base else reader.columnBounds(rg, u.col) catch return false;
            if (b.num_values < 0) return false;
            const values: u64 = @intCast(b.num_values);
            if (u.kind == .count) {
                if (b.has_null_count == 0) return false;
                if (b.null_count < 0 or @as(u64, @intCast(b.null_count)) > values) return false;
                acc[u.state].count += values - @as(u64, @intCast(b.null_count));
                continue;
            }
            const all_null = b.has_null_count != 0 and b.null_count == b.num_values;
            if (all_null or values == 0) continue;
            if (b.has_min_max == 0 or b.min_exact == 0 or b.max_exact == 0) return false;
            const a = &acc[u.state];
            if (u.is_float) {
                const lo = statF64(b.minBytes(), u.phys) orelse return false;
                const hi = statF64(b.maxBytes(), u.phys) orelse return false;
                if (!std.math.isFinite(lo) or !std.math.isFinite(hi)) return false;
                const bound = if (u.kind == .min) lo else hi;
                const worse = !a.have or (u.kind == .min and bound < a.min_f) or (u.kind == .max and bound > a.max_f);
                if (worse) {
                    if (u.kind == .min) a.min_f = bound else a.max_f = bound;
                    a.have = true;
                }
            } else if (u.is_decimal) {
                const lo = statI128(b.minBytes(), u.phys) orelse return false;
                const hi = statI128(b.maxBytes(), u.phys) orelse return false;
                const bound = if (u.kind == .min) lo else hi;
                const worse = !a.have or (u.kind == .min and bound < a.min_d) or (u.kind == .max and bound > a.max_d);
                if (worse) {
                    if (u.kind == .min) a.min_d = bound else a.max_d = bound;
                    a.have = true;
                }
            } else {
                const lo = statI128(b.minBytes(), u.phys) orelse return false;
                const hi = statI128(b.maxBytes(), u.phys) orelse return false;
                if (lo < std.math.minInt(i64) or hi > std.math.maxInt(i64)) return false;
                const bound: i64 = @intCast(if (u.kind == .min) lo else hi);
                const worse = !a.have or (u.kind == .min and bound < a.min_i) or (u.kind == .max and bound > a.max_i);
                if (worse) {
                    if (u.kind == .min) a.min_i = bound else a.max_i = bound;
                    a.have = true;
                }
            }
        }
    }

    for (uses.items) |u| {
        const a = acc[u.state];
        switch (u.kind) {
            .count => states[u.state].count += if (u.col < 0) rows else a.count,
            .min => if (a.have) {
                states[u.state].inited = true;
                if (u.is_decimal) {
                    states[u.state].is_decimal = true;
                    states[u.state].decimal_scale = u.scale;
                    states[u.state].decimal_precision = u.prec;
                    states[u.state].min_d = a.min_d;
                } else if (u.is_float) {
                    states[u.state].is_float = true;
                    states[u.state].min_f = a.min_f;
                } else {
                    if (u.is_date) states[u.state].is_date = true;
                    states[u.state].min_i = a.min_i;
                }
            },
            .max => if (a.have) {
                states[u.state].inited = true;
                if (u.is_decimal) {
                    states[u.state].is_decimal = true;
                    states[u.state].decimal_scale = u.scale;
                    states[u.state].decimal_precision = u.prec;
                    states[u.state].max_d = a.max_d;
                } else if (u.is_float) {
                    states[u.state].is_float = true;
                    states[u.state].max_f = a.max_f;
                } else {
                    if (u.is_date) states[u.state].is_date = true;
                    states[u.state].max_i = a.max_i;
                }
            },
            .sum, .avg => return false,
        }
    }
    if (sample.* == null) {
        const picked = try pickParquetColumns(allocator, reader, wanted);
        defer allocator.free(picked);
        sample.* = try emptyFromPicked(allocator, reader, picked);
    }
    return true;
}

fn distinctIntShape(query: sql.Query) bool {
    if (query.where != null or query.group_by.len != 0 or query.grouping_sets.len != 0 or query.hasWindow()) return false;
    if (query.items.len == 0) return false;
    for (query.items) |item| {
        if (item != .agg or item.agg.kind != .count or !item.agg.distinct) return false;
        if (item.agg.arg == null) return false;
    }
    return true;
}

const DistinctJob = struct {
    path: []const u8,
    cols: []const i32,
    widths: []const u8,
    bits: []const bool,
    mins: []const i64,
    spans: []const u64,
    words: [][]u64,
    lo: i32,
    hi: i32,
    maps: []std.AutoHashMapUnmanaged(i64, void),
    cancel: ?*CancelState,
    err: ?anyerror = null,
};

/// Bits, not a hash bucket, while the integer domain stays inside 8 MiB.
const distinct_bitset_span: u64 = 1 << 26;

fn distinctJob(job: *DistinctJob) error{Canceled}!void {
    bindCancel(job.cancel);
    defer bindCancel(null);
    distinctJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn distinctJobInner(job: *DistinctJob) !void {
    const heap = std.heap.smp_allocator;
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    var none: [0]u8 = .{};
    var slice = RgSlice{ .lo = job.lo, .hi = job.hi, .where = null, .stats = null, .seen = &none };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(job.cols, 262144, &hook, false, true, false);
    defer br.close();
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        for (job.widths, job.maps, job.words, job.bits, job.mins, job.spans, 0..) |width, *map, words, bit, min, span, pi| {
            const vals = try rb.columnValues(@intCast(pi));
            if (vals.n <= 0) continue;
            const n: usize = @intCast(vals.n);
            const bytes = vals.ptr[0 .. n * width];
            try insertDistinct(map, bit, words, min, span, bytes, n, width, vals.nulls);
        }
    }
}

const IntDomain = struct { min: i64, max: i64 };

fn readStatInt(bytes: []const u8, width: u8) ?i64 {
    if (width == 4 and bytes.len >= 4) return std.mem.readInt(i32, bytes[0..4], .little);
    if (width == 8 and bytes.len >= 8) return std.mem.readInt(i64, bytes[0..8], .little);
    return null;
}

fn intDomain(reader: parquet.Reader, col: i32, width: u8) ?IntDomain {
    var gmin: i64 = 0;
    var gmax: i64 = 0;
    var any = false;
    var rg: i32 = 0;
    const nrg = reader.numRowGroups();
    while (rg < nrg) : (rg += 1) {
        const b = reader.columnBounds(rg, col) catch return null;
        if (b.num_values <= 0) continue;
        if (b.has_null_count != 0 and b.null_count == b.num_values) continue;
        if (b.has_min_max == 0 or b.min_exact == 0 or b.max_exact == 0) return null;
        const mn = readStatInt(b.minBytes(), width) orelse return null;
        const mx = readStatInt(b.maxBytes(), width) orelse return null;
        if (!any or mn < gmin) gmin = mn;
        if (!any or mx > gmax) gmax = mx;
        any = true;
    }
    if (!any) return .{ .min = 0, .max = -1 };
    return .{ .min = gmin, .max = gmax };
}

fn noteDomain(mins: []i64, spans: []u64, bits: []bool, ai: usize, dom: ?IntDomain) void {
    bits[ai] = false;
    spans[ai] = 0;
    if (dom) |d| if (domainSpan(d.min, d.max)) |sp| {
        mins[ai] = d.min;
        spans[ai] = sp;
        bits[ai] = true;
    };
}

fn mergeDomain(mins: []i64, spans: []u64, bits: []bool, ai: usize, dom: ?IntDomain) void {
    const d = dom orelse {
        bits[ai] = false;
        return;
    };
    if (!bits[ai]) return;
    if (spans[ai] == 0) {
        noteDomain(mins, spans, bits, ai, d);
        return;
    }
    const old_max: i64 = mins[ai] + @as(i64, @intCast(spans[ai] - 1));
    const lo: i64 = if (d.min < mins[ai]) d.min else mins[ai];
    const hi: i64 = if (d.max > old_max) d.max else old_max;
    if (domainSpan(lo, hi)) |sp| {
        mins[ai] = lo;
        spans[ai] = sp;
    } else bits[ai] = false;
}

fn domainSpan(min: i64, max: i64) ?u64 {
    if (max < min) return 0;
    const span: i128 = @as(i128, max) - @as(i128, min) + 1;
    if (span <= 0 or span > distinct_bitset_span) return null;
    return @intCast(span);
}

fn insertDistinct(
    map: *std.AutoHashMapUnmanaged(i64, void),
    bits: bool,
    words: []u64,
    min: i64,
    span: u64,
    bytes: []const u8,
    n: usize,
    width: u8,
    nulls: ?[*]const u8,
) !void {
    const heap = std.heap.smp_allocator;
    var i: usize = 0;
    while (i < n) : (i += 1) {
        if ((i & 8191) == 0) try pollCancel();
        if (arrowIsNull(nulls, i)) continue;
        const off = i * width;
        const v: i64 = if (width == 4)
            @as(i64, std.mem.readInt(i32, bytes[off..][0..4], .little))
        else
            std.mem.readInt(i64, bytes[off..][0..8], .little);
        if (bits) {
            if (span == 0 or v < min) return error.ParquetStatsFailed;
            const delta: u64 = @intCast(v - min);
            if (delta >= span) return error.ParquetStatsFailed;
            words[delta >> 6] |= @as(u64, 1) << @truncate(delta);
        } else try map.put(heap, v, {});
    }
}

fn distinctIntFiles(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    states: []AggState,
    sample: *?Batch,
) !bool {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return false;
    if (!distinctIntShape(query) or filesHaveDeletes(files)) return false;
    const nagg = states.len;
    if (nagg == 0) return false;
    const heap = std.heap.smp_allocator;
    const cols = try heap.alloc(i32, nagg);
    defer heap.free(cols);
    const widths = try heap.alloc(u8, nagg);
    defer heap.free(widths);
    const bits = try heap.alloc(bool, nagg);
    defer heap.free(bits);
    const mins = try heap.alloc(i64, nagg);
    defer heap.free(mins);
    const spans = try heap.alloc(u64, nagg);
    defer heap.free(spans);
    @memset(bits, false);
    @memset(mins, 0);
    @memset(spans, 0);
    var planned = false;
    for (files) |file| {
        if (file.format != .parquet or file.bytes != null or aws.isRemote(file.path)) return false;
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        var ai: usize = 0;
        for (query.items) |item| {
            if (item != .agg) continue;
            const name = item.agg.arg orelse return false;
            var col_i: i32 = 0;
            var found = false;
            while (col_i < reader.numColumns()) : (col_i += 1) {
                const meta = reader.column(col_i) orelse continue;
                if (!colSame(meta.name, name)) continue;
                const logical = parquet.columnLogical(reader, col_i);
                const lid: parquet.LogicalId = @enumFromInt(logical.id);
                if (lid == .uuid or lid == .timestamp or reader.columnRepLevel(col_i) != 0) return false;
                const width: u8 = switch (meta.physical_type) {
                    .int32 => 4,
                    .int64 => 8,
                    else => return false,
                };
                const dom = intDomain(reader, col_i, width);
                if (!planned) {
                    cols[ai] = col_i;
                    widths[ai] = width;
                    noteDomain(mins, spans, bits, ai, dom);
                } else if (cols[ai] != col_i or widths[ai] != width) {
                    return false;
                } else mergeDomain(mins, spans, bits, ai, dom);
                found = true;
                break;
            }
            if (!found) return false;
            ai += 1;
        }
        if (!planned) {
            const picked = try pickParquetColumns(allocator, reader, null);
            defer allocator.free(picked);
            planned = true;
        }
    }
    if (!planned) return false;
    {
        var reader = try parquet.openLocation(allocator, t, files[0].path);
        defer reader.close();
        sample.* = try emptyFromPicked(allocator, reader, cols);
    }

    const global: []std.AutoHashMapUnmanaged(i64, void) = try heap.alloc(std.AutoHashMapUnmanaged(i64, void), nagg);
    defer heap.free(global);
    for (global) |*m| m.* = .empty;
    defer for (global) |*m| m.deinit(heap);
    const gwords = try heap.alloc([]u64, nagg);
    defer heap.free(gwords);
    var none_words: [0]u64 = .{};
    for (gwords, spans, bits) |*slot, sp, bit| {
        if (!bit or sp == 0) {
            slot.* = &none_words;
            continue;
        }
        const nwords = (sp + 63) / 64;
        const buf = try heap.alloc(u64, nwords);
        @memset(buf, 0);
        slot.* = buf;
    }
    defer for (gwords) |buf| if (buf.len > 0) heap.free(buf);

    for (files) |file| {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const nrg = reader.numRowGroups();
        if (nrg <= 0) continue;
        const width_n = @min(scanWidth(), @as(usize, @intCast(nrg)));
        const groups: i32 = @intCast((@as(usize, @intCast(nrg)) + width_n - 1) / width_n);
        const jobs = try heap.alloc(DistinctJob, width_n);
        defer heap.free(jobs);
        for (jobs, 0..) |*job, w| {
            const maps = try heap.alloc(std.AutoHashMapUnmanaged(i64, void), nagg);
            for (maps) |*m| m.* = .empty;
            const words = try heap.alloc([]u64, nagg);
            for (words, spans, bits) |*slot, sp, bit| {
                if (!bit or sp == 0) {
                    slot.* = &none_words;
                    continue;
                }
                const buf = try heap.alloc(u64, (sp + 63) / 64);
                @memset(buf, 0);
                slot.* = buf;
            }
            const lo: i32 = @intCast(w * @as(usize, @intCast(groups)));
            var hi: i32 = lo + groups;
            if (hi > nrg) hi = nrg;
            job.* = .{
                .path = file.path,
                .cols = cols,
                .widths = widths,
                .bits = bits,
                .mins = mins,
                .spans = spans,
                .words = words,
                .lo = lo,
                .hi = hi,
                .maps = maps,
                .cancel = bound_cancel,
            };
        }
        defer for (jobs) |job| {
            for (job.maps) |*m| m.deinit(heap);
            heap.free(job.maps);
            for (job.words) |buf| if (buf.len > 0) heap.free(buf);
            heap.free(job.words);
        };

        var group: std.Io.Group = .init;
        var joined = false;
        defer if (!joined) group.cancel(t.io);
        for (jobs) |*job| {
            group.concurrent(t.io, distinctJob, .{job}) catch |err| switch (err) {
                error.ConcurrencyUnavailable => try distinctJobInner(job),
            };
        }
        group.await(t.io) catch |err| {
            joined = true;
            if (err == error.Canceled) return error.QueryCanceled;
            return err;
        };
        joined = true;
        for (jobs) |job| if (job.err) |e| return e;
        for (jobs) |job| {
            for (global, job.maps, bits) |*dst, *src, bit| {
                if (bit) continue;
                var it = src.iterator();
                while (it.next()) |e| try dst.put(heap, e.key_ptr.*, {});
            }
            for (gwords, job.words) |dst, src| {
                for (dst, src) |*d, s| d.* |= s;
            }
        }
    }
    for (states, global, gwords, bits) |*st, *m, words, bit| {
        if (bit) {
            var n: u64 = 0;
            for (words) |w| n += @popCount(w);
            st.count = n;
        } else st.count = @intCast(m.count());
    }
    return true;
}

fn executeGlobalAgg(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
    wanted: ?[]const []const u8,
    vec_size: i32,
) !Batch {
    _ = fallback_schema;
    try validateAgg(query);
    var vec_aa = std.heap.ArenaAllocator.init(t.allocator);
    defer vec_aa.deinit();
    const states = try makeStates(allocator, query);
    var sample: ?Batch = null;
    var any = false;
    const distinct_ints = try distinctIntFiles(allocator, t, files, query, states, &sample);
    if (distinct_ints) any = true;

    for (files) |file| {
        if (distinct_ints) break;
        try checkCancel();
        if (query.where) |expr| {
            if (iceberg.canSkipFile(file, expr)) {
                if (stats) |s| s.files_pruned += 1;
                continue;
            }
        }
        if (stats) |s| s.files_opened += 1;
        switch (file.format) {
            .avro => return error.UnsupportedType,
            .glacier => {
                var reader = try native.Reader.openLocation(allocator, t, file.path);
                defer reader.close();
                if (wanted != null and wanted.?.len == 0) {
                    var n = reader.numRows();
                    if (query.where) |expr| {
                        const probe: Batch = .{ .columns = &.{}, .len = 1 };
                        if (!try evalBool(allocator, probe, 0, expr, query)) n = 0;
                    }
                    for (states) |*s| {
                        if (s.kind != .count or s.distinct) return error.InvalidSyntax;
                        s.count += n;
                        if (n > 0) s.inited = true;
                    }
                    any = any or n > 0;
                    continue;
                }
                while (try reader.nextPage(vec_aa.allocator(), wanted, query.where)) |page| {
                    var vec = page;
                    if (query.where) |expr| {
                        vec = try filterExpr(vec_aa.allocator(), vec, expr, null);
                    }
                    if (vec.len == 0) {
                        _ = vec_aa.reset(.retain_capacity);
                        continue;
                    }
                    if (sample == null) sample = try emptyFromBatch(allocator, vec);
                    var row: usize = 0;
                    while (row < vec.len) : (row += 1) {
                        try pollCancel();
                        try feedRow(states, vec, query, row, allocator);
                        any = true;
                    }
                    _ = vec_aa.reset(.retain_capacity);
                }
            },
            .parquet => {
                if (try globalCountFromZone(allocator, t, file.path, query, states, stats, wanted, &sample) or
                    try globalByteAggFromStats(allocator, t, file.path, query, states, wanted, &sample) or
                    try globalNumAggFromStats(allocator, t, file.path, query, states, wanted, &sample))
                {
                    any = true;
                    if (sample == null) {
                        var reader = try parquet.openLocation(allocator, t, file.path);
                        defer reader.close();
                        const picked = try pickParquetColumns(allocator, reader, wanted);
                        defer allocator.free(picked);
                        sample = try emptyFromPicked(allocator, reader, picked);
                    }
                    continue;
                }
                if (try parallelParquetGlobal(allocator, t, file, query, states, &any, &sample, stats, wanted, vec_size))
                    continue;
                var reader = try parquet.openLocation(allocator, t, file.path);
                defer reader.close();
                const picked = try pickParquetColumns(allocator, reader, wanted);
                if (picked.len == 0) {
                    var n: u64 = @intCast(reader.numRows());
                    if (query.where) |expr| {
                        const probe: Batch = .{ .columns = &.{}, .len = 1 };
                        if (!try evalBool(allocator, probe, 0, expr, query)) n = 0;
                    }
                    for (states) |*s| {
                        if (s.kind != .count or s.distinct) return error.InvalidSyntax;
                        s.count += n;
                        if (n > 0) s.inited = true;
                    }
                    any = any or n > 0;
                    continue;
                }
                var rg_filter: RgFilter = .{};
                defer rg_filter.deinit();
                var br = try beginParquetBatch(reader, picked, vec_size, query.where, stats, &rg_filter);
                defer br.close();
                while (try br.next()) |rb_val| {
                    var rb = rb_val;
                    defer rb.deinit();
                    if (rb.numRows() <= 0) continue;
                    const va = vec_aa.allocator();
                    if (try feedGlobalFast(states, reader, rb, picked, query)) {
                        any = true;
                        if (sample == null) sample = try emptyFromPicked(allocator, reader, picked);
                        continue;
                    }
                    var vec = try batchFromRowBatch(va, reader, rb, picked);
                    if (query.where) |expr| {
                        vec = try filterExpr(va, vec, expr, null);
                    }
                    if (vec.len == 0) {
                        _ = vec_aa.reset(.retain_capacity);
                        continue;
                    }
                    if (sample == null) sample = try emptyFromBatch(allocator, vec);
                    var row: usize = 0;
                    while (row < vec.len) : (row += 1) {
                        try pollCancel();
                        try feedRow(states, vec, query, row, allocator);
                        any = true;
                    }
                    _ = vec_aa.reset(.retain_capacity);
                }
            },
        }
    }

    const input = sample orelse Batch{ .columns = &.{}, .len = 0 };
    const n_groups: usize = 1;
    const out_cols = try allocator.alloc(Column, query.items.len);
    var agg_i: usize = 0;
    for (query.items, 0..) |item, col_i| {
        const agg = item.agg;
        const src = try aggColumn(input, agg);
        const name = try aggName(allocator, agg);
        const template = if (any) states[agg_i] else AggState{ .kind = agg.kind };
        var col = try finalizeAgg(allocator, template, src, name, n_groups);
        try writeAggCell(&col, if (any) states[agg_i] else AggState{ .kind = agg.kind }, 0, allocator);
        out_cols[col_i] = col;
        agg_i += 1;
    }
    var batch: Batch = .{ .columns = out_cols, .len = 1 };
    if (query.having) |expr| {
        batch = try filterExpr(allocator, batch, expr, query);
    }
    return applyTail(allocator, batch, query, .{
        .where_done = true,
        .agg_done = true,
    });
}

fn colMetas(allocator: std.mem.Allocator, b: Batch) ![]spill.ColMeta {
    const metas = try allocator.alloc(spill.ColMeta, b.columns.len);
    for (b.columns, metas) |col, *m| {
        m.* = .{
            .name = try allocator.dupe(u8, col.name),
            .data_type = col.data_type,
            .decimal_precision = col.decimal_precision,
            .decimal_scale = col.decimal_scale,
            .logical_date = col.logical_date,
        };
    }
    return metas;
}

fn emptyFromBatch(allocator: std.mem.Allocator, b: Batch) !Batch {
    const columns = try allocator.alloc(Column, b.columns.len);
    for (b.columns, 0..) |src, i| {
        columns[i] = .{
            .name = try allocator.dupe(u8, src.name),
            .data_type = src.data_type,
            .len = 0,
            .decimal_precision = src.decimal_precision,
            .decimal_scale = src.decimal_scale,
            .logical_date = src.logical_date,
        };
        if (src.data_type == .utf8) {
            columns[i].utf8.offsets = try allocator.alloc(u32, 1);
            columns[i].utf8.offsets[0] = 0;
        }
    }
    return .{ .columns = columns, .len = 0 };
}

fn cloneBatch(allocator: std.mem.Allocator, src: Batch) !Batch {
    if (src.len == 0) return emptyFromBatch(allocator, src);
    const idx = try allocator.alloc(usize, src.len);
    for (idx, 0..) |*slot, i| slot.* = i;
    const out = try gatherRows(allocator, src, idx);
    for (out.columns) |*c| c.name = try allocator.dupe(u8, c.name);
    return out;
}

fn batchFromMeta(allocator: std.mem.Allocator, cols: []const spill.ColMeta) !Batch {
    const columns = try allocator.alloc(Column, cols.len);
    for (cols, 0..) |m, i| {
        var col: Column = .{
            .name = m.name,
            .data_type = m.data_type,
            .len = 1,
            .decimal_precision = m.decimal_precision,
            .decimal_scale = m.decimal_scale,
            .logical_date = m.logical_date,
        };
        switch (m.data_type) {
            .boolean => col.bools = try allocator.alloc(u8, 1),
            .int32 => col.i32s = try allocator.alloc(i32, 1),
            .int64, .timestamp, .timestamptz => col.i64s = try allocator.alloc(i64, 1),
            .float32 => col.f32s = try allocator.alloc(f32, 1),
            .float64 => col.f64s = try allocator.alloc(f64, 1),
            .utf8 => {
                col.utf8.offsets = try allocator.alloc(u32, 2);
                col.utf8.offsets[0] = 0;
                col.utf8.offsets[1] = 0;
                col.utf8.bytes = &.{};
            },
            .uuid => col.uuids = try allocator.alloc([16]u8, 1),
            .decimal128 => col.i128s = try allocator.alloc(i128, 1),
        }
        columns[i] = col;
    }
    return .{ .columns = columns, .len = 1 };
}

fn fillFromCursor(allocator: std.mem.Allocator, batch: *Batch, cur: *const spill.Cursor) !void {
    batch.len = 1;
    for (batch.columns, cur.cols, cur.cells) |*col, meta, cell| {
        col.len = 1;
        switch (meta.data_type) {
            .boolean => col.bools[0] = cell.boolean,
            .int32 => col.i32s[0] = cell.i32,
            .int64, .timestamp, .timestamptz => col.i64s[0] = cell.i64,
            .float32 => col.f32s[0] = cell.f32,
            .float64 => col.f64s[0] = cell.f64,
            .utf8 => {
                col.utf8.offsets[0] = 0;
                col.utf8.offsets[1] = @intCast(cell.str.len);
                if (col.utf8.bytes.len == 0) {
                    col.utf8.bytes = try allocator.dupe(u8, cell.str);
                } else {
                    col.utf8.bytes = try allocator.realloc(col.utf8.bytes, cell.str.len);
                    if (cell.str.len > 0) @memcpy(col.utf8.bytes, cell.str);
                }
            },
            .uuid => col.uuids[0] = cell.uuid,
            .decimal128 => col.i128s[0] = cell.i128,
        }
    }
}

fn aggregateFromCursor(allocator: std.mem.Allocator, cur: *spill.Cursor, query: sql.Query) !Batch {
    if (query.grouping_sets.len > 0) {
        var grow = try spill.Grow.init(allocator, cur.cols);
        while (try cur.next()) try grow.appendCursor(cur);
        const snap = try grow.freeze();
        return aggregateGroupingSets(allocator, snap, query);
    }
    try validateAgg(query);
    var rowb = try batchFromMeta(allocator, cur.cols);
    var grow = try spill.Grow.init(allocator, cur.cols);
    var groups: std.StringArrayHashMapUnmanaged(Group) = .empty;
    const group_idxs = try allocator.alloc(usize, query.group_by.len);
    for (query.group_by, 0..) |name, i| {
        group_idxs[i] = cur.columnIndex(name) orelse return error.ColumnNotFound;
    }

    while (try cur.next()) {
        try fillFromCursor(allocator, &rowb, cur);
        const encoded = try encodeKey(allocator, rowb, 0, group_idxs);
        if (groups.getPtr(encoded)) |g| {
            try feedRow(g.states, rowb, query, 0, allocator);
            allocator.free(encoded);
        } else {
            const states = try makeStates(allocator, query);
            try feedRow(states, rowb, query, 0, allocator);
            try grow.appendCursor(cur);
            try groups.put(allocator, encoded, .{ .first_row = grow.len - 1, .states = states });
        }
    }

    const n_groups = groups.count();
    const snap = try grow.freeze();
    const first_rows = try allocator.alloc(usize, n_groups);
    for (groups.values(), 0..) |g, i| first_rows[i] = g.first_row;

    const out_cols = try allocator.alloc(Column, aggOutLen(query));
    var col_i: usize = 0;
    if (query.hasWindow()) {
        for (query.group_by) |gname| {
            const src_i = snap.columnIndex(gname) orelse return error.ColumnNotFound;
            out_cols[col_i] = try copyKeyColumn(allocator, snap.columns[src_i], first_rows, gname);
            col_i += 1;
        }
    }
    var agg_i: usize = 0;
    for (query.items) |item| {
        switch (item) {
            .star, .scalar, .literal, .case => return error.UnsupportedSql,
            .expr => |ex| {
                out_cols[col_i] = try evalGroupComputed(allocator, snap, first_rows, ex, query);
                col_i += 1;
            },
            .window => {},
            .column => |c| {
                const src_i = snap.columnIndex(c.name) orelse return error.ColumnNotFound;
                const name = c.alias orelse c.name;
                out_cols[col_i] = try copyKeyColumn(allocator, snap.columns[src_i], first_rows, name);
                col_i += 1;
            },
            .grouping => |g| {
                out_cols[col_i] = try groupingColumn(allocator, g.alias orelse g.name, n_groups, &.{});
                col_i += 1;
            },
            .agg => |agg| {
                const src = try aggColumn(snap, agg);
                const name = try aggName(allocator, agg);
                var template = if (n_groups == 0)
                    AggState{ .kind = agg.kind }
                else
                    groups.values()[0].states[agg_i];
                if (n_groups > 0) for (groups.values()) |g| widenIntegerSum(&template, g.states[agg_i]);
                var col = try finalizeAgg(allocator, template, src, name, n_groups);
                if (n_groups > 0) {
                    for (groups.values(), 0..) |g, gi| {
                        try writeAggCell(&col, g.states[agg_i], gi, allocator);
                    }
                }
                out_cols[col_i] = col;
                col_i += 1;
                agg_i += 1;
            },
        }
    }
    return .{ .columns = out_cols, .len = n_groups };
}

fn distinctFromCursor(allocator: std.mem.Allocator, cur: *spill.Cursor) !Batch {
    var grow = try spill.Grow.init(allocator, cur.cols);
    var rowb = try batchFromMeta(allocator, cur.cols);
    const col_idxs = try allocator.alloc(usize, cur.cols.len);
    for (col_idxs, 0..) |*slot, i| slot.* = i;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    while (try cur.next()) {
        try fillFromCursor(allocator, &rowb, cur);
        const key = try encodeKey(allocator, rowb, 0, col_idxs);
        const gop = try seen.getOrPut(allocator, key);
        if (gop.found_existing) {
            allocator.free(key);
        } else {
            try grow.appendCursor(cur);
        }
    }
    return grow.freeze();
}

fn mergeRuns(
    allocator: std.mem.Allocator,
    io: std.Io,
    paths: []const []const u8,
    keys: []const sql.OrderBy,
    offset: u64,
    limit: ?u64,
    schema: ?Batch,
) !Batch {
    if (paths.len == 0) {
        return schema orelse .{ .columns = &.{}, .len = 0 };
    }
    const cursors = try allocator.alloc(spill.Cursor, paths.len);
    const alive = try allocator.alloc(bool, paths.len);
    var opened: usize = 0;
    errdefer {
        var i: usize = 0;
        while (i < opened) : (i += 1) cursors[i].close();
    }
    for (paths, 0..) |path, i| {
        cursors[i] = try spill.Cursor.open(allocator, io, path);
        opened += 1;
        alive[i] = try cursors[i].next();
    }

    var grow = try spill.Grow.init(allocator, cursors[0].cols);
    var skipped: u64 = 0;
    var emitted: u64 = 0;
    while (true) {
        var best: ?usize = null;
        for (cursors, 0..) |*c, i| {
            if (!alive[i]) continue;
            if (best == null or cursorLess(c, &cursors[best.?], keys)) best = i;
        }
        if (best == null) break;
        if (skipped < offset) {
            skipped += 1;
        } else {
            if (limit) |lim| {
                if (emitted >= lim) break;
            }
            try grow.appendCursor(&cursors[best.?]);
            emitted += 1;
        }
        alive[best.?] = try cursors[best.?].next();
    }
    for (cursors) |*c| c.close();
    if (grow.len == 0) {
        return schema orelse try grow.freeze();
    }
    return grow.freeze();
}

fn cursorLess(a: *const spill.Cursor, b: *const spill.Cursor, keys: []const sql.OrderBy) bool {
    for (keys) |ob| {
        const ai = a.columnIndex(ob.column) orelse return false;
        const bi = b.columnIndex(ob.column) orelse return false;
        const ord = compareCursorCells(a, ai, b, bi);
        if (ord == .eq) continue;
        if (ob.desc) return ord == .gt;
        return ord == .lt;
    }
    return false;
}

fn compareCursorCells(a: *const spill.Cursor, ai: usize, b: *const spill.Cursor, bi: usize) std.math.Order {
    const ac = a.cells[ai];
    const bc = b.cells[bi];
    return switch (a.cols[ai].data_type) {
        .boolean => std.math.order(ac.boolean, bc.boolean),
        .int32 => std.math.order(ac.i32, bc.i32),
        .int64, .timestamp, .timestamptz => std.math.order(ac.i64, bc.i64),
        .float32 => std.math.order(ac.f32, bc.f32),
        .float64 => std.math.order(ac.f64, bc.f64),
        .utf8 => std.mem.order(u8, ac.str, bc.str),
        .uuid => std.mem.order(u8, &ac.uuid, &bc.uuid),
        .decimal128 => std.math.order(ac.i128, bc.i128),
    };
}

fn streamBatchSize(has_where: bool, offset_left: u64, limit_left: ?u64) i32 {
    if (has_where) return 65536;
    const cap: u64 = 65536;
    const need = offset_left + (limit_left orelse cap);
    const n = @max(@min(need, cap), 1);
    return @intCast(n);
}

fn executeStream(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
) !Batch {
    const wanted = try collectScanColumns(allocator, query);
    var offset_left: u64 = query.offset orelse 0;
    var limit_left: ?u64 = query.limit;
    var parts: std.ArrayList(Batch) = .empty;
    var empty_schema: ?Batch = null;

    if ((query.offset orelse 0) == 0 and query.limit == null) {
        if (try parallelStream(allocator, t, files, query, wanted, fallback_schema, stats, &parts, &empty_schema)) {
            return finishStream(allocator, query, fallback_schema, &parts, empty_schema);
        }
    }

    for (files) |file| {
        try checkCancel();
        if (limit_left) |lim| {
            if (lim == 0) break;
        }
        if (query.where) |expr| {
            if (iceberg.canSkipFile(file, expr)) {
                if (stats) |s| s.files_pruned += 1;
                continue;
            }
        }
        if (stats) |s| s.files_opened += 1;
        const piece = switch (file.format) {
            .parquet => try scanParquetStream(allocator, t, file, wanted, query.where, &offset_left, &limit_left, stats),
            .glacier => try scanNativeStream(allocator, t, file, wanted, query.where, &offset_left, &limit_left),
            .avro => return error.UnsupportedType,
        };
        if (piece.len > 0) {
            try parts.append(allocator, piece);
        } else if (empty_schema == null and piece.columns.len > 0) {
            empty_schema = piece;
        }
    }

    return finishStream(allocator, query, fallback_schema, &parts, empty_schema);
}

fn finishStream(
    allocator: std.mem.Allocator,
    query: sql.Query,
    fallback_schema: ?[]const iceberg.SchemaField,
    parts: *std.ArrayList(Batch),
    empty_schema: ?Batch,
) !Batch {
    var scanned: Batch = if (parts.items.len == 0) blk: {
        if (empty_schema) |s| break :blk s;
        if (fallback_schema) |fields| break :blk try emptyFromSchema(allocator, fields);
        break :blk .{ .columns = &.{}, .len = 0 };
    } else if (parts.items.len == 1)
        parts.items[0]
    else
        try concatBatches(allocator, parts.items);

    if (!query.isStar()) {
        scanned = try projectItems(allocator, scanned, query);
    }
    return scanned;
}

const ScanMode = enum { finish, stream };

const PSlot = struct {
    arena: std.heap.ArenaAllocator,
    batch: Batch = .{ .columns = &.{}, .len = 0 },
    err: ?anyerror = null,
    ran: bool = false,
};

const PJob = struct {
    t: vfs.Transport,
    file: iceberg.DataFile,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
    schema: ?[]const iceberg.SchemaField,
    mode: ScanMode,
    slot: *PSlot,
    cancel: ?*CancelState,
    offset: u64 = 0,
    limit: ?u64 = null,
    stats: ?*ScanStats = null,
};

fn scanWidth() usize {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return 1;
    if (std.c.getenv("GLACIER_THREADS")) |raw| {
        const text = std.mem.span(raw);
        if (text.len == 0) return 1;
        return @max(std.fmt.parseInt(usize, text, 10) catch 1, 1);
    }
    return @max(std.Thread.getCpuCount() catch 1, 1);
}

fn canParallelFiles(files: []const iceberg.DataFile, where: ?*const sql.BoolExpr) bool {
    if (scanWidth() < 2) return false;
    var n: usize = 0;
    for (files) |file| {
        if (file.bytes != null) return false;
        if (aws.isRemote(file.path)) return false;
        if (where) |expr| {
            if (iceberg.canSkipFile(file, expr)) continue;
        }
        n += 1;
    }
    return n >= 2;
}

fn parallelFinish(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    wanted: ?[]const []const u8,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
    parts: *std.ArrayList(Batch),
) !bool {
    const got = try parallelBatches(allocator, t, files, wanted, query.where, fallback_schema, stats, .finish) orelse return false;
    for (got) |batch| try parts.append(allocator, batch);
    return true;
}

fn parallelStream(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    query: sql.Query,
    wanted: ?[]const []const u8,
    fallback_schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
    parts: *std.ArrayList(Batch),
    empty_schema: *?Batch,
) !bool {
    const got = try parallelBatches(allocator, t, files, wanted, query.where, fallback_schema, stats, .stream) orelse return false;
    for (got) |piece| {
        if (piece.len > 0) {
            try parts.append(allocator, piece);
        } else if (empty_schema.* == null and piece.columns.len > 0) {
            empty_schema.* = piece;
        }
    }
    return true;
}

fn parallelBatches(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    files: []const iceberg.DataFile,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
    schema: ?[]const iceberg.SchemaField,
    stats: ?*ScanStats,
    mode: ScanMode,
) !?[]Batch {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return null;
    if (!canParallelFiles(files, where)) return null;

    const slots = try allocator.alloc(PSlot, files.len);
    for (slots) |*s| s.* = .{ .arena = .init(std.heap.smp_allocator) };
    defer for (slots) |*s| s.arena.deinit();

    const jobs = try allocator.alloc(PJob, files.len);
    var n_jobs: usize = 0;
    for (files, 0..) |file, i| {
        try checkCancel();
        if (where) |expr| {
            if (iceberg.canSkipFile(file, expr)) {
                if (stats) |s| s.files_pruned += 1;
                continue;
            }
        }
        if (stats) |s| s.files_opened += 1;
        jobs[n_jobs] = .{
            .t = t,
            .file = file,
            .wanted = wanted,
            .where = where,
            .schema = schema,
            .mode = mode,
            .slot = &slots[i],
            .cancel = bound_cancel,
            .stats = stats,
        };
        n_jobs += 1;
    }

    var group: std.Io.Group = .init;
    var joined = false;
    defer if (!joined) group.cancel(t.io);
    for (jobs[0..n_jobs]) |*job| {
        group.concurrent(t.io, parallelScanJob, .{job}) catch |err| switch (err) {
            error.ConcurrencyUnavailable => try parallelScanJobInner(job),
        };
    }
    group.await(t.io) catch |err| {
        joined = true;
        if (err == error.Canceled) return error.QueryCanceled;
        return err;
    };
    joined = true;

    var failed: ?anyerror = null;
    for (jobs[0..n_jobs]) |job| {
        if (job.slot.err) |e| {
            failed = e;
            break;
        }
    }
    if (failed) |e| return e;
    try checkCancel();

    var out: std.ArrayList(Batch) = .empty;
    for (slots) |*s| {
        if (!s.ran) continue;
        try out.append(allocator, try cloneBatch(allocator, s.batch));
    }
    return try out.toOwnedSlice(allocator);
}

fn parallelScanJob(job: *PJob) error{Canceled}!void {
    bindCancel(job.cancel);
    bound_quiet = true;
    defer {
        bound_quiet = false;
        bindCancel(null);
    }
    parallelScanJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.slot.err = err,
    };
}

fn parallelScanJobInner(job: *PJob) !void {
    const a = job.slot.arena.allocator();
    job.slot.ran = true;
    job.slot.batch = switch (job.mode) {
        .finish => blk: {
            const scanned = switch (job.file.format) {
                .parquet => try scanParquet(a, job.t, job.file, job.wanted, job.where, job.stats),
                .avro => try scanAvro(a, job.t, job.file),
                .glacier => try scanNativeAll(a, job.t, job.file, job.wanted, job.where),
            };
            break :blk try finishScan(a, scanned, job.file, job.schema, job.wanted);
        },
        .stream => switch (job.file.format) {
            .parquet => try scanParquetStream(a, job.t, job.file, job.wanted, job.where, &job.offset, &job.limit, job.stats),
            .glacier => try scanNativeStream(a, job.t, job.file, job.wanted, job.where, &job.offset, &job.limit),
            .avro => return error.UnsupportedType,
        },
    };
}

const RgCtx = struct {
    where: *const sql.BoolExpr,
    stats: ?*ScanStats,
    seen: []u8,
};

const RgSlice = struct {
    lo: i32,
    hi: i32,
    ids: []const i32 = &.{},
    where: ?*const sql.BoolExpr,
    stats: ?*ScanStats,
    seen: []u8,
};

const RgFilter = struct {
    ctx: RgCtx = undefined,
    hook: parquet.RgHook = undefined,
    seen: []u8 = &.{},
    preserve_dict: bool = false,
    allocator: std.mem.Allocator = if (builtin.cpu.arch == .wasm32)
        std.heap.wasm_allocator
    else
        std.heap.page_allocator,

    fn deinit(self: *RgFilter) void {
        if (self.seen.len == 0) return;
        self.allocator.free(self.seen);
        self.seen = &.{};
    }
};

fn beginParquetBatch(
    reader: parquet.Reader,
    picked: []const i32,
    batch_size: i32,
    where: ?*const sql.BoolExpr,
    stats: ?*ScanStats,
    filter: *RgFilter,
) !parquet.BatchReader {
    const preserve = filter.preserve_dict;
    if (where) |expr| {
        const n: usize = @intCast(@max(reader.numRowGroups(), 0));
        const seen = try reader.allocator.alloc(u8, n);
        @memset(seen, 0);
        filter.* = .{
            .allocator = reader.allocator,
            .seen = seen,
            .preserve_dict = preserve,
            .ctx = .{ .where = expr, .stats = stats, .seen = seen },
        };
        filter.hook = .{ .keep = keepRowGroup, .user = &filter.ctx };
        return reader.openBatchFilteredEx(picked, batch_size, &filter.hook, filter.preserve_dict);
    }
    return reader.openBatchFilteredEx(picked, batch_size, null, filter.preserve_dict);
}

fn keepRowGroupSlice(reader: ?*anyopaque, rg: i32, user: ?*anyopaque) callconv(.c) c_int {
    const ctx: *RgSlice = @ptrCast(@alignCast(user orelse return 1));
    if (ctx.ids.len > 0) {
        var hit = false;
        for (ctx.ids) |id| {
            if (id == rg) {
                hit = true;
                break;
            }
        }
        if (!hit) return 0;
    } else if (rg < ctx.lo or rg >= ctx.hi) return 0;
    const expr = ctx.where orelse return 1;
    const handle = reader orelse return 1;
    const keep = rgMayMatch(handle, rg, expr);
    if (rg >= 0 and @as(usize, @intCast(rg)) < ctx.seen.len) {
        const i: usize = @intCast(rg);
        if (ctx.seen[i] == 0) {
            ctx.seen[i] = 1;
            if (!keep) {
                if (ctx.stats) |s| {
                    _ = @atomicRmw(usize, &s.row_groups_pruned, .Add, 1, .monotonic);
                }
            }
        }
    }
    return if (keep) 1 else 0;
}

fn keepRowGroup(reader: ?*anyopaque, rg: i32, user: ?*anyopaque) callconv(.c) c_int {
    const ctx: *RgCtx = @ptrCast(@alignCast(user orelse return 1));
    const handle = reader orelse return 1;
    const keep = rgMayMatch(handle, rg, ctx.where);
    if (rg >= 0 and @as(usize, @intCast(rg)) < ctx.seen.len) {
        const i: usize = @intCast(rg);
        if (ctx.seen[i] == 0) {
            ctx.seen[i] = 1;
            if (!keep) {
                if (ctx.stats) |s| {
                    _ = @atomicRmw(usize, &s.row_groups_pruned, .Add, 1, .monotonic);
                }
            }
        }
    }
    return if (keep) 1 else 0;
}

fn rgMayMatch(handle: *anyopaque, rg: i32, expr: *const sql.BoolExpr) bool {
    return switch (expr.*) {
        .@"and" => |b| rgMayMatch(handle, rg, b.left) and rgMayMatch(handle, rg, b.right),
        .@"or" => |b| rgMayMatch(handle, rg, b.left) or rgMayMatch(handle, rg, b.right),
        .cmp => |cmp| rgCmpMayMatch(handle, rg, cmp),
        .between => |b| rgBetweenMayMatch(handle, rg, b),
        .in_list => |p| rgInMayMatch(handle, rg, p),
        .isnull => |n| rgNullMayMatch(handle, rg, n),
        else => true,
    };
}

fn flipCmp(op: sql.CmpOp) sql.CmpOp {
    return switch (op) {
        .eq, .ne => op,
        .lt => .gt,
        .le => .ge,
        .gt => .lt,
        .ge => .le,
    };
}

const RgCol = struct {
    index: i32,
    physical: parquet.PhysicalType,
};

fn findRgCol(handle: *anyopaque, name: []const u8) ?RgCol {
    const n = parquet.rawNumColumns(handle);
    var i: i32 = 0;
    while (i < n) : (i += 1) {
        const col = parquet.rawColumnName(handle, i) orelse continue;
        if (std.ascii.eqlIgnoreCase(col, name)) {
            return .{ .index = i, .physical = parquet.rawColumnType(handle, i) };
        }
    }
    return null;
}

fn rgCmpMayMatch(handle: *anyopaque, rg: i32, cmp: sql.Cmp) bool {
    if (sql.asColumn(cmp.left)) |name| {
        if (sql.asLiteral(cmp.right)) |lit| return rgColLit(handle, rg, name, cmp.op, lit);
    }
    if (sql.asColumn(cmp.right)) |name| {
        if (sql.asLiteral(cmp.left)) |lit| return rgColLit(handle, rg, name, flipCmp(cmp.op), lit);
    }
    return true;
}

fn rgBetweenMayMatch(handle: *anyopaque, rg: i32, between: sql.Between) bool {
    if (between.negated) return true;
    const name = switch (between.left) {
        .column => |n| n,
        .agg => return true,
    };
    return rgColLit(handle, rg, name, .ge, between.lo) and rgColLit(handle, rg, name, .le, between.hi);
}

fn rgInMayMatch(handle: *anyopaque, rg: i32, in_list: sql.InList) bool {
    if (in_list.negated) return true;
    const name = switch (in_list.left) {
        .column => |n| n,
        .agg => return true,
    };
    if (in_list.values.len == 0) return false;
    for (in_list.values) |lit| {
        if (lit == .null) continue;
        if (rgColLit(handle, rg, name, .eq, lit)) return true;
    }
    return false;
}

fn rgNullMayMatch(handle: *anyopaque, rg: i32, isnull: sql.IsNull) bool {
    const name = switch (isnull.left) {
        .column => |n| n,
        .agg => return true,
    };
    const col = findRgCol(handle, name) orelse return true;
    const st = parquet.rawColumnStats(handle, rg, col.index) catch return true;
    if (st.has_null_count == 0) return true;
    if (isnull.negated) return st.null_count != st.num_values;
    return st.null_count != 0;
}

fn rgColLit(handle: *anyopaque, rg: i32, name: []const u8, op: sql.CmpOp, lit: sql.Literal) bool {
    const col = findRgCol(handle, name) orelse return true;
    var i32v: i32 = 0;
    var i64v: i64 = 0;
    var f32v: f32 = 0;
    var f64v: f64 = 0;
    const bytes: []const u8 = switch (col.physical) {
        .int32 => blk: {
            if (lit != .int) return true;
            if (lit.int < std.math.minInt(i32) or lit.int > std.math.maxInt(i32)) return true;
            i32v = @intCast(lit.int);
            break :blk std.mem.asBytes(&i32v);
        },
        .int64 => blk: {
            if (lit != .int) return true;
            i64v = lit.int;
            break :blk std.mem.asBytes(&i64v);
        },
        .float => blk: {
            f32v = switch (lit) {
                .int => |v| blk2: {
                    if (v < -(1 << 24) or v > (1 << 24)) return true;
                    break :blk2 @floatFromInt(v);
                },
                .float => |v| blk2: {
                    const f: f32 = @floatCast(v);
                    if (@as(f64, f) != v) return true;
                    break :blk2 f;
                },
                else => return true,
            };
            break :blk std.mem.asBytes(&f32v);
        },
        .double => blk: {
            f64v = switch (lit) {
                .int => |v| blk2: {
                    if (v < -(1 << 53) or v > (1 << 53)) return true;
                    break :blk2 @floatFromInt(v);
                },
                .float => |v| v,
                else => return true,
            };
            break :blk std.mem.asBytes(&f64v);
        },
        .byte_array => blk: {
            if (lit != .string) return true;
            break :blk lit.string;
        },
        else => return true,
    };
    return parquet.rawRowGroupMightMatch(handle, rg, col.index, @intFromEnum(op), bytes);
}

fn scanParquetStream(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
    offset_left: *u64,
    limit_left: *?u64,
    stats: ?*ScanStats,
) !Batch {
    var reader = try parquet.openLocation(allocator, t, file.path);
    defer reader.close();
    const picked = try pickParquetColumns(allocator, reader, wanted);

    if (picked.len == 0) {
        var n: u64 = @intCast(reader.numRows());
        if (where != null) return error.ColumnNotFound;
        if (offset_left.* >= n) {
            offset_left.* -= n;
            return .{ .columns = &.{}, .len = 0 };
        }
        n -= offset_left.*;
        offset_left.* = 0;
        if (limit_left.*) |*lim| {
            if (n > lim.*) n = lim.*;
            lim.* -= n;
        }
        return .{ .columns = &.{}, .len = @intCast(n) };
    }

    if (where == null) {
        const nfile: u64 = @intCast(reader.numRows());
        if (offset_left.* >= nfile) {
            offset_left.* -= nfile;
            return try emptyFromPicked(allocator, reader, picked);
        }
    }

    if (offset_left.* == 0 and limit_left.* == null and file.bytes == null) {
        if (try parallelParquetScan(allocator, t, file, wanted, where, stats, 65536)) |batch| return batch;
    }

    const batch_size = streamBatchSize(where != null, offset_left.*, limit_left.*);
    var rg_filter: RgFilter = .{};
    defer rg_filter.deinit();
    var br = try beginParquetBatch(reader, picked, batch_size, where, stats, &rg_filter);
    defer br.close();

    var parts: std.ArrayList(Batch) = .empty;
    while (true) {
        try checkCancel();
        const rb_val = (try br.next()) orelse break;
        var rb = rb_val;
        defer rb.deinit();
        const nrows64 = rb.numRows();
        if (nrows64 <= 0) continue;
        const nrows: u64 = @intCast(nrows64);

        if (where == null and offset_left.* >= nrows) {
            offset_left.* -= nrows;
            continue;
        }

        var vec = try batchFromRowBatch(allocator, reader, rb, picked);
        if (where) |expr| {
            vec = try filterExpr(allocator, vec, expr, null);
        }
        if (offset_left.* > 0) {
            if (offset_left.* >= vec.len) {
                offset_left.* -= vec.len;
                continue;
            }
            vec = try takeRange(allocator, vec, offset_left.*, null);
            offset_left.* = 0;
        }
        if (limit_left.*) |*lim| {
            if (lim.* == 0) break;
            if (vec.len > lim.*) {
                vec = try takeRange(allocator, vec, 0, lim.*);
                lim.* = 0;
            } else {
                lim.* -= vec.len;
            }
        }
        if (vec.len > 0) try parts.append(allocator, vec);
        if (limit_left.*) |lim| {
            if (lim == 0) break;
        }
    }

    if (parts.items.len == 0) return try emptyFromPicked(allocator, reader, picked);
    if (parts.items.len == 1) return parts.items[0];
    return concatBatches(allocator, parts.items);
}

fn scanNativeStream(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
    offset_left: *u64,
    limit_left: *?u64,
) !Batch {
    var reader = try native.Reader.openLocation(allocator, t, file.path);
    defer reader.close();

    if (wanted != null and wanted.?.len == 0) {
        var n: u64 = reader.numRows();
        if (where != null) return error.ColumnNotFound;
        if (offset_left.* >= n) {
            offset_left.* -= n;
            return .{ .columns = &.{}, .len = 0 };
        }
        n -= offset_left.*;
        offset_left.* = 0;
        if (limit_left.*) |*lim| {
            if (n > lim.*) n = lim.*;
            lim.* -= n;
        }
        return .{ .columns = &.{}, .len = @intCast(n) };
    }

    var parts: std.ArrayList(Batch) = .empty;
    while (true) {
        try checkCancel();
        const page = (try reader.nextPage(allocator, wanted, where)) orelse break;
        var vec = page;
        if (where) |expr| {
            vec = try filterExpr(allocator, vec, expr, null);
        }
        if (offset_left.* > 0) {
            if (offset_left.* >= vec.len) {
                offset_left.* -= vec.len;
                continue;
            }
            vec = try takeRange(allocator, vec, offset_left.*, null);
            offset_left.* = 0;
        }
        if (limit_left.*) |*lim| {
            if (lim.* == 0) break;
            if (vec.len > lim.*) {
                vec = try takeRange(allocator, vec, 0, lim.*);
                lim.* = 0;
            } else {
                lim.* -= vec.len;
            }
        }
        if (vec.len > 0) try parts.append(allocator, vec);
        if (limit_left.*) |lim| {
            if (lim == 0) break;
        }
    }
    if (parts.items.len == 0) return try native.emptySchema(allocator, reader.cols);
    if (parts.items.len == 1) return parts.items[0];
    return concatBatches(allocator, parts.items);
}

fn scanNativeAll(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
) !Batch {
    var offset: u64 = 0;
    var limit: ?u64 = null;
    return scanNativeStream(allocator, t, file, wanted, where, &offset, &limit);
}

fn expandDictDecimal(
    allocator: std.mem.Allocator,
    meta: parquet.Column,
    logical: parquet.LogicalC,
    name: []const u8,
    dict: parquet.RowBatch.DictCol,
) !Column {
    if (logical.precision > 38 or logical.precision <= 0) return error.UnsupportedType;
    const n = dict.indices.len;
    const out = try allocator.alloc(i128, n);
    switch (meta.physical_type) {
        .int32 => {
            const src = try loadDictFixed(i32, dict, allocator);
            defer allocator.free(src);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= src.len) return error.ParquetOpenFailed;
                slot.* = src[ix];
            }
        },
        .int64 => {
            const src = try loadDictFixed(i64, dict, allocator);
            defer allocator.free(src);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= src.len) return error.ParquetOpenFailed;
                slot.* = src[ix];
            }
        },
        .fixed_len_byte_array => {
            const w: usize = @intCast(logical.type_length);
            if (w == 0 or w > 16 or dict.offsets != null) return error.UnsupportedType;
            const count: usize = @intCast(dict.dict_count);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= count) return error.ParquetOpenFailed;
                slot.* = decimalFromBe((dict.dict_ptr + ix * w)[0..w]);
            }
        },
        .byte_array => {
            const offs = dict.offsets orelse return error.ParquetOpenFailed;
            const count: usize = @intCast(dict.dict_count);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= count) return error.ParquetOpenFailed;
                const at: usize = offs[ix];
                const len = std.mem.readInt(u32, dict.dict_ptr[at..][0..4], .little);
                const bytes = if (len == 0) &[_]u8{} else dict.dict_ptr[at + 4 ..][0..len];
                slot.* = decimalFromBe(bytes);
            }
        },
        else => return error.UnsupportedType,
    }
    var col: Column = .{
        .name = name,
        .data_type = .decimal128,
        .len = n,
        .i128s = out,
        .decimal_precision = logical.precision,
        .decimal_scale = logical.scale,
    };
    col.valid = try copyArrowValid(allocator, dict.nulls, n);
    return col;
}

fn expandDictColumn(
    allocator: std.mem.Allocator,
    reader: parquet.Reader,
    file_col: i32,
    name: []const u8,
    dict: parquet.RowBatch.DictCol,
) !Column {
    const meta = reader.column(file_col) orelse return error.ParquetOpenFailed;
    const logical = parquet.columnLogical(reader, file_col);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);
    if (lid == .timestamp or lid == .uuid) return error.UnsupportedType;
    const n = dict.indices.len;
    if (lid == .decimal) return expandDictDecimal(allocator, meta, logical, name, dict);
    switch (meta.physical_type) {
        .int32 => {
            const src = try loadDictFixed(i32, dict, allocator);
            defer allocator.free(src);
            const out = try allocator.alloc(i32, n);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= src.len) return error.ParquetOpenFailed;
                slot.* = src[ix];
            }
            var col: Column = .{ .name = name, .data_type = .int32, .len = n, .i32s = out, .logical_date = lid == .date };
            col.valid = try copyArrowValid(allocator, dict.nulls, n);
            return col;
        },
        .int64 => {
            const src = try loadDictFixed(i64, dict, allocator);
            defer allocator.free(src);
            const out = try allocator.alloc(i64, n);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= src.len) return error.ParquetOpenFailed;
                slot.* = src[ix];
            }
            var col: Column = .{ .name = name, .data_type = .int64, .len = n, .i64s = out, .logical_date = lid == .date };
            col.valid = try copyArrowValid(allocator, dict.nulls, n);
            return col;
        },
        .float => {
            const src = try loadDictFixed(f32, dict, allocator);
            defer allocator.free(src);
            const out = try allocator.alloc(f32, n);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= src.len) return error.ParquetOpenFailed;
                slot.* = src[ix];
            }
            var col: Column = .{ .name = name, .data_type = .float32, .len = n, .f32s = out };
            col.valid = try copyArrowValid(allocator, dict.nulls, n);
            return col;
        },
        .double => {
            const src = try loadDictFixed(f64, dict, allocator);
            defer allocator.free(src);
            const out = try allocator.alloc(f64, n);
            for (dict.indices, out) |ix, *slot| {
                if (ix >= src.len) return error.ParquetOpenFailed;
                slot.* = src[ix];
            }
            var col: Column = .{ .name = name, .data_type = .float64, .len = n, .f64s = out };
            col.valid = try copyArrowValid(allocator, dict.nulls, n);
            return col;
        },
        .byte_array => {
            const offs = dict.offsets orelse return error.ParquetOpenFailed;
            var nbytes: usize = 0;
            for (dict.indices) |ix| {
                if (ix >= @as(usize, @intCast(dict.dict_count))) return error.ParquetOpenFailed;
                const at: usize = offs[ix];
                const len = std.mem.readInt(u32, dict.dict_ptr[at..][0..4], .little);
                nbytes += len;
            }
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, n + 1);
            var off: u32 = 0;
            for (dict.indices, 0..) |ix, row| {
                offsets[row] = off;
                const at: usize = offs[ix];
                const len = std.mem.readInt(u32, dict.dict_ptr[at..][0..4], .little);
                if (len > 0) @memcpy(bytes[off..][0..len], dict.dict_ptr[at + 4 ..][0..len]);
                off += len;
            }
            offsets[n] = off;
            var col: Column = .{
                .name = name,
                .data_type = .utf8,
                .len = n,
                .utf8 = .{ .offsets = offsets, .bytes = bytes },
            };
            col.valid = try copyArrowValid(allocator, dict.nulls, n);
            return col;
        },
        else => return error.UnsupportedType,
    }
}

fn batchFromRowBatch(
    allocator: std.mem.Allocator,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    picked: []const i32,
) !Batch {
    const n_rows: usize = @intCast(rb.numRows());
    const columns = try allocator.alloc(Column, picked.len);
    for (picked, 0..) |file_col, out_i| {
        const meta = reader.column(file_col) orelse return error.ParquetOpenFailed;
        const name = try allocator.dupe(u8, meta.name);
        if (reader.columnRepLevel(file_col) > 0) {
            columns[out_i] = try fillListAsUtf8(allocator, reader, rb, @intCast(out_i), file_col, name);
            continue;
        }
        if (rb.columnDictionary(@intCast(out_i))) |dict| {
            columns[out_i] = try expandDictColumn(allocator, reader, file_col, name, dict);
            continue;
        }
        const vals = try rb.columnValues(@intCast(out_i));
        if (n_rows > 0 and vals.n < @as(i64, @intCast(n_rows))) return error.ParquetOpenFailed;
        var col = try fillColumnFromPtr(allocator, reader, file_col, name, n_rows, vals.ptr);
        col.valid = try copyArrowValid(allocator, vals.nulls, n_rows);
        columns[out_i] = col;
    }
    var len = n_rows;
    if (picked.len == 1 and reader.columnRepLevel(picked[0]) > 0) len = columns[0].len;
    return .{ .columns = columns, .len = len };
}

fn emptyFromPicked(allocator: std.mem.Allocator, reader: parquet.Reader, picked: []const i32) !Batch {
    const columns = try allocator.alloc(Column, picked.len);
    for (picked, 0..) |file_col, out_i| {
        const meta = reader.column(file_col) orelse return error.ParquetOpenFailed;
        const name = try allocator.dupe(u8, meta.name);
        columns[out_i] = try fillColumnFromPtr(allocator, reader, file_col, name, 0, undefined);
    }
    return .{ .columns = columns, .len = 0 };
}

fn pickParquetColumns(
    allocator: std.mem.Allocator,
    reader: parquet.Reader,
    wanted: ?[]const []const u8,
) ![]i32 {
    const n_file_cols: i32 = reader.numColumns();
    var i: i32 = 0;
    while (i < n_file_cols) : (i += 1) {
        if (reader.columnRepLevel(i) > 1) return error.UnsupportedNested;
    }

    var picked: std.ArrayList(i32) = .empty;
    i = 0;
    while (i < n_file_cols) : (i += 1) {
        const meta = reader.column(i) orelse return error.ParquetOpenFailed;
        if (wanted) |names| {
            var keep = false;
            for (names) |n| {
                if (std.ascii.eqlIgnoreCase(n, meta.name)) {
                    keep = true;
                    break;
                }
            }
            if (!keep) continue;
        }
        try picked.append(allocator, i);
    }
    return picked.items;
}

fn collectScanColumns(allocator: std.mem.Allocator, query: sql.Query) !?[]const []const u8 {
    for (query.items) |item| {
        if (item == .star) return null;
    }
    var names: std.ArrayList([]const u8) = .empty;
    for (query.items) |item| {
        switch (item) {
            .star => {},
            .column => |c| try addScanName(&names, allocator, c.name),
            .agg => |a| if (a.arg) |arg| try addScanName(&names, allocator, arg),
            .window => |w| {
                var spec = w.spec;
                if (spec.ref) |name| {
                    for (query.named_windows) |nw| {
                        if (std.ascii.eqlIgnoreCase(nw.name, name)) {
                            spec = nw.spec;
                            break;
                        }
                    }
                }
                if (w.arg) |arg| try addScanName(&names, allocator, arg);
                for (spec.partition_by) |p| try addScanName(&names, allocator, p);
                for (spec.order_by) |ob| try addScanName(&names, allocator, ob.column);
            },
            .scalar => |s| {
                try addScanName(&names, allocator, s.arg);
                if (s.coalesce_col) |c| try addScanName(&names, allocator, c);
            },
            .literal => {},
            .expr => |ex| try addScanNamesFromValue(&names, allocator, ex.expr),
            .case => |cs| {
                for (cs.arms) |arm| {
                    try addScanNamesFromBool(&names, allocator, arm.when);
                    try addScanNameFromCaseValue(&names, allocator, arm.then);
                }
                try addScanNameFromCaseValue(&names, allocator, cs.else_value);
            },
            .grouping => |g| try addScanName(&names, allocator, g.name),
        }
    }
    for (query.group_by) |g| try addScanName(&names, allocator, g);
    for (query.order_by) |ob| try addScanName(&names, allocator, ob.column);
    if (query.where) |e| try addScanNamesFromBool(&names, allocator, e);
    if (query.having) |e| try addScanNamesFromBool(&names, allocator, e);
    return names.items;
}

fn addScanName(names: *std.ArrayList([]const u8), allocator: std.mem.Allocator, name: []const u8) !void {
    for (names.items) |n| {
        if (std.ascii.eqlIgnoreCase(n, name)) return;
    }
    try names.append(allocator, name);
}

fn addScanNameFromCaseValue(names: *std.ArrayList([]const u8), allocator: std.mem.Allocator, v: sql.CaseValue) !void {
    switch (v) {
        .column => |n| try addScanName(names, allocator, n),
        .literal, .null => {},
    }
}

fn addScanNamesFromValue(names: *std.ArrayList([]const u8), allocator: std.mem.Allocator, e: *const sql.Expr) !void {
    switch (e.*) {
        .literal => {},
        .column => |n| {
            const bare = if (std.mem.lastIndexOfScalar(u8, n, '.')) |d| n[d + 1 ..] else n;
            try addScanName(names, allocator, bare);
        },
        .agg => |a| if (a.arg) |arg| try addScanName(names, allocator, arg),
        .binary => |b| {
            try addScanNamesFromValue(names, allocator, b.left);
            try addScanNamesFromValue(names, allocator, b.right);
        },
        .unary_minus => |a| try addScanNamesFromValue(names, allocator, a),
        .call => |c| {
            for (c.args) |arg| try addScanNamesFromValue(names, allocator, arg);
        },
        .subquery => {},
    }
}

fn addScanNamesFromLeft(names: *std.ArrayList([]const u8), allocator: std.mem.Allocator, left: sql.CmpLeft) !void {
    switch (left) {
        .column => |n| try addScanName(names, allocator, n),
        .agg => |a| if (a.arg) |arg| try addScanName(names, allocator, arg),
    }
}

fn addScanNamesFromBool(names: *std.ArrayList([]const u8), allocator: std.mem.Allocator, expr: *const sql.BoolExpr) !void {
    switch (expr.*) {
        .cmp => |c| {
            try addScanNamesFromValue(names, allocator, c.left);
            try addScanNamesFromValue(names, allocator, c.right);
        },
        .isnull => |p| try addScanNamesFromLeft(names, allocator, p.left),
        .like => |p| try addScanNamesFromLeft(names, allocator, p.left),
        .in_list => |p| try addScanNamesFromLeft(names, allocator, p.left),
        .in_query => |p| try addScanNamesFromLeft(names, allocator, p.left),
        .cmp_query => |p| try addScanNamesFromValue(names, allocator, p.left),
        .between => |p| try addScanNamesFromLeft(names, allocator, p.left),
        .exists => {},
        .@"not" => |inner| try addScanNamesFromBool(names, allocator, inner),
        .@"and", .@"or" => |b| {
            try addScanNamesFromBool(names, allocator, b.left);
            try addScanNamesFromBool(names, allocator, b.right);
        },
    }
}

const ScanChunk = struct {
    rg: i32,
    batch: Batch,
};

const PScan = struct {
    path: []const u8,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
    vec_size: i32,
    lo: i32,
    hi: i32,
    row_off: i64 = 0,
    row_len: i64 = 0,
    stats: ?*ScanStats,
    cancel: ?*CancelState,
    queue: ?*RgQueue = null,
    batch: Batch = .{ .columns = &.{}, .len = 0 },
    chunks: []ScanChunk = &.{},
    err: ?anyerror = null,
};

fn pScanJob(job: *PScan) error{Canceled}!void {
    bindCancel(job.cancel);
    bound_quiet = true;
    defer {
        bound_quiet = false;
        bindCancel(null);
    }
    pScanJobInner(job) catch |err| switch (err) {
        error.QueryCanceled => return error.Canceled,
        else => job.err = err,
    };
}

fn freeBatch(allocator: std.mem.Allocator, batch: Batch) void {
    freeBatchBuffers(allocator, batch, true);
}

fn freeBatchBuffers(allocator: std.mem.Allocator, batch: Batch, free_names: bool) void {
    if (batch.columns.len == 0) return;
    for (batch.columns) |col| {
        if (free_names and col.name.len > 0) allocator.free(col.name);
        if (col.bools.len > 0) allocator.free(col.bools);
        if (col.i32s.len > 0) allocator.free(col.i32s);
        if (col.i64s.len > 0) allocator.free(col.i64s);
        if (col.f32s.len > 0) allocator.free(col.f32s);
        if (col.f64s.len > 0) allocator.free(col.f64s);
        if (col.utf8.offsets.len > 0) allocator.free(col.utf8.offsets);
        if (col.utf8.bytes.len > 0) allocator.free(col.utf8.bytes);
        if (col.uuids.len > 0) allocator.free(col.uuids);
        if (col.i128s.len > 0) allocator.free(col.i128s);
        if (col.valid.len > 0) allocator.free(col.valid);
    }
    allocator.free(batch.columns);
}

fn pScanJobInner(job: *PScan) !void {
    const heap = std.heap.smp_allocator;
    var reader = try parquet.openLocalPath(heap, job.path);
    defer reader.close();
    const picked = try pickParquetColumns(heap, reader, job.wanted);
    defer heap.free(picked);
    var parts: std.ArrayList(Batch) = .empty;
    var handed = false;
    defer if (!handed) {
        for (parts.items) |p| freeBatch(heap, p);
        parts.deinit(heap);
    };
    if (job.queue) |q| {
        var chunks: std.ArrayList(ScanChunk) = .empty;
        errdefer {
            for (chunks.items) |c| freeBatch(heap, c.batch);
            chunks.deinit(heap);
        }
        while (true) {
            const i = @atomicRmw(usize, &q.next, .Add, 1, .acq_rel);
            if (i >= @as(usize, @intCast(q.nrg))) break;
            const rg: i32 = @intCast(i);
            var one: std.ArrayList(Batch) = .empty;
            var kept = false;
            defer if (!kept) {
                for (one.items) |p| freeBatch(heap, p);
                one.deinit(heap);
            };
            try readScanSpan(job, reader, picked, rg, rg + 1, 0, 0, &.{}, &one);
            if (one.items.len == 0) {
                kept = true;
                one.deinit(heap);
                continue;
            }
            const batch = if (one.items.len == 1) one.items[0] else blk: {
                const merged = try concatBatches(heap, one.items);
                for (one.items) |p| freeBatch(heap, p);
                break :blk merged;
            };
            kept = true;
            one.deinit(heap);
            try chunks.append(heap, .{ .rg = rg, .batch = batch });
        }
        job.chunks = try chunks.toOwnedSlice(heap);
        handed = true;
        return;
    }
    try readScanSpan(job, reader, picked, job.lo, job.hi, job.row_off, job.row_len, &.{}, &parts);
    if (parts.items.len == 0) {
        job.batch = try emptyFromPicked(heap, reader, picked);
    } else if (parts.items.len == 1) {
        job.batch = parts.items[0];
    } else {
        job.batch = try concatBatches(heap, parts.items);
        for (parts.items) |p| freeBatch(heap, p);
    }
    handed = true;
    parts.deinit(heap);
}

fn readScanSpan(job: *PScan, reader: parquet.Reader, picked: []const i32, lo: i32, hi: i32, row_off: i64, row_len: i64, ids: []const i32, parts: *std.ArrayList(Batch)) !void {
    const heap = std.heap.smp_allocator;
    const ranged = row_len > 0 and ids.len == 0;
    const nrg: usize = if (ranged) 0 else @intCast(@max(reader.numRowGroups(), 0));
    var seen: []u8 = &.{};
    if (!ranged and job.where != null) seen = try heap.alloc(u8, nrg);
    defer if (seen.len > 0) heap.free(seen);
    if (seen.len > 0) @memset(seen, 0);
    var slice = RgSlice{
        .lo = lo,
        .hi = hi,
        .ids = ids,
        .where = job.where,
        .stats = job.stats,
        .seen = seen,
    };
    var hook = parquet.RgHook{ .keep = keepRowGroupSlice, .user = &slice };
    var br = try reader.openBatchFilteredThread(picked, job.vec_size, if (ranged) null else &hook, false, true, false);
    if (ranged) try br.setRowRange(row_off, row_len);
    defer br.close();
    while (try br.next()) |rb_val| {
        try checkCancel();
        var rb = rb_val;
        defer rb.deinit();
        if (rb.numRows() <= 0) continue;
        const raw = try batchFromRowBatch(heap, reader, rb, picked);
        var vec = raw;
        if (job.where) |expr| {
            vec = try filterExpr(heap, raw, expr, null);
            if (vec.columns.ptr != raw.columns.ptr) freeBatchBuffers(heap, raw, false);
        }
        if (vec.len == 0) {
            freeBatch(heap, vec);
            continue;
        }
        try parts.append(heap, vec);
    }
}

fn parallelParquetScan(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
    stats: ?*ScanStats,
    vec_size: i32,
) !?Batch {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.single_threaded) return null;
    if (file.bytes != null or aws.isRemote(file.path)) return null;
    const width = scanWidth();
    if (width < 2) return null;

    const plan = blk: {
        var reader = try parquet.openLocation(allocator, t, file.path);
        defer reader.close();
        const n = reader.numRowGroups();
        const picked = try pickParquetColumns(allocator, reader, wanted);
        defer allocator.free(picked);
        if (picked.len == 0) return null;
        const nrows = reader.numRows();
        const by_row = n < 2 and nrows >= 65536 and columnsHaveOffsetIndex(reader, picked);
        if (n < 2 and !by_row) return null;
        break :blk .{ .nrg = n, .nrows = nrows, .by_row = by_row };
    };

    const n: usize = if (plan.by_row) width else @min(width, @as(usize, @intCast(plan.nrg)));
    var queue = RgQueue{ .nrg = plan.nrg };
    const jobs = try allocator.alloc(PScan, n);
    defer allocator.free(jobs);
    const heap = std.heap.smp_allocator;
    defer for (jobs) |job| freeBatch(heap, job.batch);

    if (plan.by_row) {
        const base: i64 = @divFloor(plan.nrows, @as(i64, @intCast(n)));
        var extra: i64 = @mod(plan.nrows, @as(i64, @intCast(n)));
        var off: i64 = 0;
        for (jobs) |*job| {
            const span = base + if (extra > 0) blk: {
                extra -= 1;
                break :blk @as(i64, 1);
            } else 0;
            job.* = .{
                .path = file.path,
                .wanted = wanted,
                .where = where,
                .vec_size = vec_size,
                .lo = 0,
                .hi = 0,
                .row_off = off,
                .row_len = span,
                .stats = stats,
                .cancel = bound_cancel,
            };
            off += span;
        }
    } else {
        for (jobs) |*job| {
            job.* = .{
                .path = file.path,
                .wanted = wanted,
                .where = where,
                .vec_size = vec_size,
                .lo = 0,
                .hi = 0,
                .stats = stats,
                .cancel = bound_cancel,
                .queue = &queue,
            };
        }
    }

    var group: std.Io.Group = .init;
    var joined = false;
    defer if (!joined) group.cancel(t.io);
    for (jobs) |*job| {
        group.concurrent(t.io, pScanJob, .{job}) catch |err| switch (err) {
            error.ConcurrencyUnavailable => try pScanJobInner(job),
        };
    }
    group.await(t.io) catch |err| {
        joined = true;
        if (err == error.Canceled) return error.QueryCanceled;
        return err;
    };
    joined = true;
    for (jobs) |job| if (job.err) |e| return e;

    if (jobs.len > 0 and jobs[0].queue != null) {
        var chunks: std.ArrayList(ScanChunk) = .empty;
        defer {
            for (chunks.items) |c| freeBatch(heap, c.batch);
            chunks.deinit(allocator);
        }
        for (jobs) |*job| {
            for (job.chunks) |c| try chunks.append(allocator, c);
            if (job.chunks.len > 0) heap.free(job.chunks);
            job.chunks = &.{};
        }
        std.mem.sort(ScanChunk, chunks.items, {}, struct {
            fn less(_: void, a: ScanChunk, b: ScanChunk) bool {
                return a.rg < b.rg;
            }
        }.less);
        var ordered: std.ArrayList(Batch) = .empty;
        defer ordered.deinit(allocator);
        for (chunks.items) |c| {
            if (c.batch.len == 0) continue;
            try ordered.append(allocator, c.batch);
        }
        if (ordered.items.len == 0) return null;
        return try concatBatches(allocator, ordered.items);
    }

    var parts: std.ArrayList(Batch) = .empty;
    defer parts.deinit(allocator);
    for (jobs) |job| {
        if (job.batch.columns.len == 0) continue;
        try parts.append(allocator, job.batch);
    }
    if (parts.items.len == 0) return null;
    return try concatBatches(allocator, parts.items);
}

fn scanParquet(
    allocator: std.mem.Allocator,
    t: vfs.Transport,
    file: iceberg.DataFile,
    wanted: ?[]const []const u8,
    where: ?*const sql.BoolExpr,
    stats: ?*ScanStats,
) !Batch {
    if (file.bytes == null) {
        if (try parallelParquetScan(allocator, t, file, wanted, where, stats, 65536)) |batch| return batch;
    }
    var reader = if (file.bytes) |b|
        try parquet.openMemory(allocator, b)
    else
        try parquet.openLocation(allocator, t, file.path);
    defer reader.close();

    const picked = try pickParquetColumns(allocator, reader, wanted);
    if (picked.len == 0) {
        return .{ .columns = &.{}, .len = @intCast(reader.numRows()) };
    }
    var rg_filter: RgFilter = .{};
    defer rg_filter.deinit();
    var br = try beginParquetBatch(reader, picked, 65536, where, stats, &rg_filter);
    defer br.close();
    var parts: std.ArrayList(Batch) = .empty;
    while (try br.next()) |rb_raw| {
        var rb = rb_raw;
        defer rb.deinit();
        try parts.append(allocator, try batchFromRowBatch(allocator, reader, rb, picked));
    }
    if (parts.items.len == 0) return emptyFromPicked(allocator, reader, picked);
    if (parts.items.len == 1) return parts.items[0];
    return concatBatches(allocator, parts.items);
}

fn readColumn(
    allocator: std.mem.Allocator,
    reader: parquet.Reader,
    index: i32,
    name: []const u8,
    n_rows: usize,
) !Column {
    const meta = reader.column(index) orelse return error.ParquetOpenFailed;
    const logical = parquet.columnLogical(reader, index);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);

    if (meta.physical_type == .int96) return error.UnsupportedType;

    if (lid == .uuid) {
        if (meta.physical_type != .fixed_len_byte_array or logical.type_length != 16)
            return error.UnsupportedType;
        const col: Column = .{
            .name = name,
            .data_type = .uuid,
            .len = n_rows,
            .uuids = try allocator.alloc([16]u8, n_rows),
        };
        const got = reader.readAllValues(index, col.uuids);
        if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
        return col;
    }

    if (lid == .decimal) {
        if (logical.precision > 38 or logical.precision <= 0) return error.UnsupportedType;
        const col: Column = .{
            .name = name,
            .data_type = .decimal128,
            .len = n_rows,
            .i128s = try allocator.alloc(i128, n_rows),
            .decimal_precision = logical.precision,
            .decimal_scale = logical.scale,
        };
        switch (meta.physical_type) {
            .int32 => {
                const tmp = try allocator.alloc(i32, n_rows);
                defer allocator.free(tmp);
                const got = reader.readAllValues(index, tmp);
                if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
                for (tmp, 0..) |v, i| col.i128s[i] = v;
            },
            .int64 => {
                const tmp = try allocator.alloc(i64, n_rows);
                defer allocator.free(tmp);
                const got = reader.readAllValues(index, tmp);
                if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
                for (tmp, 0..) |v, i| col.i128s[i] = v;
            },
            .fixed_len_byte_array => {
                const w: usize = @intCast(logical.type_length);
                if (w == 0 or w > 16) return error.UnsupportedType;
                const raw = try allocator.alloc(u8, n_rows * w);
                defer allocator.free(raw);
                const got = reader.readAllValues(index, raw);
                if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
                var i: usize = 0;
                while (i < n_rows) : (i += 1) {
                    col.i128s[i] = decimalFromBe(raw[i * w ..][0..w]);
                }
            },
            .byte_array => {
                const bas = try allocator.alloc(parquet.ByteArray, n_rows);
                defer allocator.free(bas);
                var got: i64 = -1;
                defer if (got > 0) parquet.freeByteArrays(bas[0..@intCast(got)]);
                got = reader.readAllValues(index, bas);
                if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
                for (bas, 0..) |ba, i| {
                    const n: usize = @intCast(ba.length);
                    col.i128s[i] = decimalFromBe(if (n == 0) &.{} else ba.data[0..n]);
                }
            },
            else => return error.UnsupportedType,
        }
        return col;
    }

    if (lid == .timestamp and meta.physical_type == .int64) {
        const col: Column = .{
            .name = name,
            .data_type = if (logical.utc != 0) .timestamptz else .timestamp,
            .len = n_rows,
            .i64s = try allocator.alloc(i64, n_rows),
        };
        const got = reader.readAllValues(index, col.i64s);
        if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
        if (logical.time_unit != 1) {
            for (col.i64s) |*v| v.* = toMicros(v.*, logical.time_unit);
        }
        return col;
    }

    var col: Column = .{
        .name = name,
        .data_type = switch (meta.physical_type) {
            .boolean => .boolean,
            .int32 => .int32,
            .int64 => .int64,
            .float => .float32,
            .double => .float64,
            .byte_array => .utf8,
            else => return error.UnsupportedType,
        },
        .len = n_rows,
    };
    switch (meta.physical_type) {
        .boolean => {
            col.bools = try allocator.alloc(u8, n_rows);
            const got = reader.readAllValues(index, col.bools);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
        },
        .int32 => {
            col.i32s = try allocator.alloc(i32, n_rows);
            const got = reader.readAllValues(index, col.i32s);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
        },
        .int64 => {
            col.i64s = try allocator.alloc(i64, n_rows);
            const got = reader.readAllValues(index, col.i64s);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
        },
        .float => {
            col.f32s = try allocator.alloc(f32, n_rows);
            const got = reader.readAllValues(index, col.f32s);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
        },
        .double => {
            col.f64s = try allocator.alloc(f64, n_rows);
            const got = reader.readAllValues(index, col.f64s);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
        },
        .byte_array => {
            const bas = try allocator.alloc(parquet.ByteArray, n_rows);
            defer allocator.free(bas);
            var got: i64 = -1;
            defer if (got > 0) parquet.freeByteArrays(bas[0..@intCast(got)]);
            got = reader.readAllValues(index, bas);
            if (got < 0 or @as(usize, @intCast(got)) != n_rows) return error.ParquetOpenFailed;
            var nbytes: usize = 0;
            for (bas) |ba| nbytes += @intCast(ba.length);
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, n_rows + 1);
            var off: u32 = 0;
            for (bas, 0..) |ba, row| {
                offsets[row] = off;
                const n: usize = @intCast(ba.length);
                if (n > 0) @memcpy(bytes[off..][0..n], ba.data[0..n]);
                off += @intCast(n);
            }
            offsets[n_rows] = off;
            col.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
        else => return error.UnsupportedType,
    }
    return col;
}

fn copyUnaligned(comptime T: type, dest: []T, src: [*]const u8) void {
    @memcpy(std.mem.sliceAsBytes(dest), src[0 .. dest.len * @sizeOf(T)]);
}

fn loadUnaligned(comptime T: type, src: [*]const u8, i: usize) T {
    var v: T = undefined;
    @memcpy(std.mem.asBytes(&v), src[i * @sizeOf(T) ..][0..@sizeOf(T)]);
    return v;
}

fn arrowBitIsNull(bitmap: ?[*]const u8, i: usize) bool {
    const bits = bitmap orelse return false;
    const byte = bits[i / 8];
    const bit: u8 = @as(u8, 1) << @intCast(i % 8);
    return byte & bit == 0;
}

fn fillListAsUtf8(
    allocator: std.mem.Allocator,
    reader: parquet.Reader,
    rb: parquet.RowBatch,
    batch_col: i32,
    file_col: i32,
    name: []const u8,
) !Column {
    const list = rb.columnList(batch_col) catch return error.UnsupportedNested;
    const n: usize = @intCast(@max(list.n_lists, 0));
    var col: Column = .{ .name = name, .data_type = .utf8, .len = n };
    col.utf8.offsets = try allocator.alloc(u32, n + 1);
    col.utf8.offsets[0] = 0;
    col.utf8.bytes = &.{};
    var any_null = false;
    const valid = try allocator.alloc(u8, n);
    @memset(valid, 1);
    const meta = reader.column(file_col) orelse return error.ParquetOpenFailed;
    var row: usize = 0;
    while (row < n) : (row += 1) {
        if (arrowBitIsNull(list.list_validity, row)) {
            valid[row] = 0;
            any_null = true;
            try appendUtf8(&col, "", row, allocator);
            continue;
        }
        const start: usize = @intCast(list.offsets[row]);
        const end: usize = @intCast(list.offsets[row + 1]);
        var buf: std.ArrayList(u8) = .empty;
        try buf.append(allocator, '[');
        var k = start;
        var first = true;
        while (k < end) : (k += 1) {
            if (!first) try buf.appendSlice(allocator, ", ");
            first = false;
            if (arrowBitIsNull(list.value_validity, k)) {
                try buf.appendSlice(allocator, "null");
                continue;
            }
            switch (meta.physical_type) {
                .int32 => {
                    const v = loadUnaligned(i32, list.values, k);
                    var tmp: [24]u8 = undefined;
                    const s = try std.fmt.bufPrint(&tmp, "{d}", .{v});
                    try buf.appendSlice(allocator, s);
                },
                .int64 => {
                    const v = loadUnaligned(i64, list.values, k);
                    var tmp: [32]u8 = undefined;
                    const s = try std.fmt.bufPrint(&tmp, "{d}", .{v});
                    try buf.appendSlice(allocator, s);
                },
                .byte_array => {
                    const ba = loadUnaligned(parquet.ByteArray, list.values, k);
                    try buf.append(allocator, '"');
                    if (ba.length > 0) try buf.appendSlice(allocator, ba.data[0..@intCast(ba.length)]);
                    try buf.append(allocator, '"');
                },
                else => return error.UnsupportedNested,
            }
        }
        try buf.append(allocator, ']');
        try appendUtf8(&col, buf.items, row, allocator);
    }
    col.valid = if (any_null) valid else &.{};
    return col;
}

fn fillColumnFromPtr(
    allocator: std.mem.Allocator,
    reader: parquet.Reader,
    index: i32,
    name: []const u8,
    n_rows: usize,
    src: [*]const u8,
) !Column {
    const meta = reader.column(index) orelse return error.ParquetOpenFailed;
    const logical = parquet.columnLogical(reader, index);
    const lid: parquet.LogicalId = @enumFromInt(logical.id);

    if (meta.physical_type == .int96) return error.UnsupportedType;

    if (lid == .uuid) {
        if (meta.physical_type != .fixed_len_byte_array or logical.type_length != 16)
            return error.UnsupportedType;
        const uuids = try allocator.alloc([16]u8, n_rows);
        if (n_rows > 0) @memcpy(std.mem.sliceAsBytes(uuids), src[0 .. n_rows * 16]);
        return .{ .name = name, .data_type = .uuid, .len = n_rows, .uuids = uuids };
    }

    if (lid == .decimal) {
        if (logical.precision > 38 or logical.precision <= 0) return error.UnsupportedType;
        const i128s = try allocator.alloc(i128, n_rows);
        if (n_rows > 0) {
            switch (meta.physical_type) {
                .int32 => {
                    var i: usize = 0;
                    while (i < n_rows) : (i += 1) i128s[i] = loadUnaligned(i32, src, i);
                },
                .int64 => {
                    var i: usize = 0;
                    while (i < n_rows) : (i += 1) i128s[i] = loadUnaligned(i64, src, i);
                },
                .fixed_len_byte_array => {
                    const w: usize = @intCast(logical.type_length);
                    if (w == 0 or w > 16) return error.UnsupportedType;
                    var i: usize = 0;
                    while (i < n_rows) : (i += 1) {
                        i128s[i] = decimalFromBe(src[i * w ..][0..w]);
                    }
                },
                .byte_array => {
                    var i: usize = 0;
                    while (i < n_rows) : (i += 1) {
                        const ba = loadUnaligned(parquet.ByteArray, src, i);
                        const n: usize = @intCast(ba.length);
                        i128s[i] = decimalFromBe(if (n == 0) &.{} else ba.data[0..n]);
                    }
                },
                else => return error.UnsupportedType,
            }
        }
        return .{
            .name = name,
            .data_type = .decimal128,
            .len = n_rows,
            .i128s = i128s,
            .decimal_precision = logical.precision,
            .decimal_scale = logical.scale,
        };
    }

    if (lid == .timestamp and meta.physical_type == .int64) {
        const i64s = try allocator.alloc(i64, n_rows);
        if (n_rows > 0) {
            copyUnaligned(i64, i64s, src);
            if (logical.time_unit != 1) {
                for (i64s) |*v| v.* = toMicros(v.*, logical.time_unit);
            }
        }
        return .{
            .name = name,
            .data_type = if (logical.utc != 0) .timestamptz else .timestamp,
            .len = n_rows,
            .i64s = i64s,
        };
    }

    var col: Column = .{
        .name = name,
        .data_type = switch (meta.physical_type) {
            .boolean => .boolean,
            .int32 => .int32,
            .int64 => .int64,
            .float => .float32,
            .double => .float64,
            .byte_array => .utf8,
            else => return error.UnsupportedType,
        },
        .len = n_rows,
    };
    if (lid == .date and (meta.physical_type == .int32 or meta.physical_type == .int64)) col.logical_date = true;
    if (n_rows == 0) {
        if (col.data_type == .utf8) {
            col.utf8.offsets = try allocator.alloc(u32, 1);
            col.utf8.offsets[0] = 0;
        }
        return col;
    }
    switch (meta.physical_type) {
        .boolean => {
            col.bools = try allocator.alloc(u8, n_rows);
            @memcpy(col.bools, src[0..n_rows]);
        },
        .int32 => {
            col.i32s = try allocator.alloc(i32, n_rows);
            copyUnaligned(i32, col.i32s, src);
        },
        .int64 => {
            col.i64s = try allocator.alloc(i64, n_rows);
            copyUnaligned(i64, col.i64s, src);
        },
        .float => {
            col.f32s = try allocator.alloc(f32, n_rows);
            copyUnaligned(f32, col.f32s, src);
        },
        .double => {
            col.f64s = try allocator.alloc(f64, n_rows);
            copyUnaligned(f64, col.f64s, src);
        },
        .byte_array => {
            var nbytes: usize = 0;
            var row: usize = 0;
            while (row < n_rows) : (row += 1) {
                nbytes += @intCast(loadUnaligned(parquet.ByteArray, src, row).length);
            }
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, n_rows + 1);
            var off: u32 = 0;
            row = 0;
            while (row < n_rows) : (row += 1) {
                offsets[row] = off;
                const ba = loadUnaligned(parquet.ByteArray, src, row);
                const n: usize = @intCast(ba.length);
                if (n > 0) @memcpy(bytes[off..][0..n], ba.data[0..n]);
                off += @intCast(n);
            }
            offsets[n_rows] = off;
            col.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
        else => return error.UnsupportedType,
    }
    return col;
}

fn toMicros(v: i64, unit: i32) i64 {
    return switch (unit) {
        0 => v *% 1000,
        1 => v,
        2 => @divTrunc(v, 1000),
        else => v,
    };
}

fn decimalFromBe(bytes: []const u8) i128 {
    if (bytes.len == 0) return 0;
    var buf: [16]u8 = undefined;
    const fill: u8 = if (bytes[0] & 0x80 != 0) 0xff else 0x00;
    @memset(&buf, fill);
    if (bytes.len >= 16) {
        @memcpy(&buf, bytes[bytes.len - 16 ..][0..16]);
    } else {
        @memcpy(buf[16 - bytes.len ..], bytes);
    }
    return std.mem.readInt(i128, &buf, .big);
}

fn filterScan(allocator: std.mem.Allocator, input: Batch, expr: *const sql.BoolExpr) !?Batch {
    const pred = scanPred(expr) orelse return null;
    const idx = input.lookup(pred.name) catch return null;
    const col = input.columns[idx];
    const as_float = switch (col.data_type) {
        .float32, .float64 => true,
        .int32, .int64 => false,
        else => return null,
    };
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const ready = try prepareScan(pred, as_float, col.data_type == .int64, col.logical_date, arena.allocator()) orelse return null;
    const keep = try allocator.alloc(bool, input.len);
    defer allocator.free(keep);
    var n_keep: usize = 0;
    var row: usize = 0;
    while (row < input.len) : (row += 1) {
        if ((row & 16383) == 0) try checkCancel();
        if (col.isNull(row)) {
            keep[row] = false;
            continue;
        }
        const ok = switch (col.data_type) {
            .float64 => ready.keepF(col.f64s[row]),
            .float32 => ready.keepF(@as(f64, @floatCast(col.f32s[row]))),
            .int32 => ready.keepI(@as(i64, col.i32s[row])),
            .int64 => ready.keepI(col.i64s[row]),
            else => false,
        };
        keep[row] = ok;
        if (ok) n_keep += 1;
    }
    if (n_keep == input.len) return input;
    const columns = try allocator.alloc(Column, input.columns.len);
    for (input.columns, 0..) |src, ci| {
        columns[ci] = try compactColumn(allocator, src, keep, n_keep);
    }
    return .{ .columns = columns, .len = n_keep };
}

fn filterExpr(allocator: std.mem.Allocator, input: Batch, expr: *const sql.BoolExpr, query: ?sql.Query) !Batch {
    if (try filterScan(allocator, input, expr)) |out| return out;
    const keep = try allocator.alloc(bool, input.len);
    defer allocator.free(keep);
    var n_keep: usize = 0;
    var row: usize = 0;
    while (row < input.len) : (row += 1) {
        try pollCancel();
        const ok = try evalBool(allocator, input, row, expr, query);
        keep[row] = ok;
        if (ok) n_keep += 1;
    }
    if (n_keep == input.len) return input;

    const columns = try allocator.alloc(Column, input.columns.len);
    for (input.columns, 0..) |src, ci| {
        columns[ci] = try compactColumn(allocator, src, keep, n_keep);
    }
    return .{ .columns = columns, .len = n_keep };
}

const Truth = enum { t, f, u };

fn evalBool(allocator: std.mem.Allocator, input: Batch, row: usize, expr: *const sql.BoolExpr, query: ?sql.Query) !bool {
    return (try evalTruth(allocator, input, row, expr, query)) == .t;
}

fn negateTruth(t: Truth) Truth {
    return switch (t) {
        .t => .f,
        .f => .t,
        .u => .u,
    };
}

fn evalTruth(allocator: std.mem.Allocator, input: Batch, row: usize, expr: *const sql.BoolExpr, query: ?sql.Query) !Truth {
    try enterEval();
    defer eval_depth -= 1;
    return switch (expr.*) {
        .cmp => |c| cmpTruth(allocator, input, row, c, query),
        .isnull => |p| blk: {
            const idx = try resolveCmpLeft(input, p.left, query);
            const n = input.columns[idx].isNull(row);
            break :blk if ((if (p.negated) !n else n)) .t else .f;
        },
        .like => |p| blk: {
            const idx = try resolveCmpLeft(input, p.left, query);
            if (input.columns[idx].isNull(row)) break :blk .u;
            const m = try evalLike(input, row, p, query);
            const t: Truth = if (m) .t else .f;
            break :blk if (p.negated) negateTruth(t) else t;
        },
        .in_list => |p| inListTruth(input, row, p, query),
        .in_query, .cmp_query, .exists => error.UnsupportedSql,
        .between => |p| blk: {
            const t = try betweenTruth(input, row, p, query);
            break :blk if (p.negated) negateTruth(t) else t;
        },
        .@"and" => |b| blk: {
            const l = try evalTruth(allocator, input, row, b.left, query);
            if (l == .f) break :blk .f;
            const r = try evalTruth(allocator, input, row, b.right, query);
            if (r == .f) break :blk .f;
            break :blk if (l == .u or r == .u) .u else .t;
        },
        .@"or" => |b| blk: {
            const l = try evalTruth(allocator, input, row, b.left, query);
            if (l == .t) break :blk .t;
            const r = try evalTruth(allocator, input, row, b.right, query);
            if (r == .t) break :blk .t;
            break :blk if (l == .u or r == .u) .u else .f;
        },
        .@"not" => |inner| negateTruth(try evalTruth(allocator, input, row, inner, query)),
    };
}

const DateCell = union(enum) { not_date, null, days: i64 };

fn dateColumnDays(input: Batch, row: usize, expr: *const sql.Expr) DateCell {
    if (expr.* != .column) return .not_date;
    const idx = input.lookup(expr.column) catch return .not_date;
    const col = input.columns[idx];
    if (!col.logical_date) return .not_date;
    if (col.isNull(row)) return .null;
    const days: i64 = switch (col.data_type) {
        .int32 => col.i32s[row],
        .int64 => col.i64s[row],
        else => return .not_date,
    };
    return .{ .days = days };
}

fn cmpDateLiteral(input: Batch, row: usize, pred: sql.Cmp) !?Truth {
    const left = dateColumnDays(input, row, pred.left);
    const right = dateColumnDays(input, row, pred.right);
    if (left != .not_date) {
        if (pred.right.* != .literal or pred.right.literal != .string) return null;
        if (left == .null) return .u;
        const days = parseIsoDate(pred.right.literal.string) orelse return error.TypeMismatch;
        return if (cmpI64(pred.op, left.days, days)) .t else .f;
    }
    if (right != .not_date) {
        if (pred.left.* != .literal or pred.left.literal != .string) return null;
        if (right == .null) return .u;
        const days = parseIsoDate(pred.left.literal.string) orelse return error.TypeMismatch;
        return if (cmpI64(flipCmp(pred.op), right.days, days)) .t else .f;
    }
    return null;
}

fn cmpTruth(allocator: std.mem.Allocator, input: Batch, row: usize, pred: sql.Cmp, query: ?sql.Query) !Truth {
    if (try cmpDateLiteral(input, row, pred)) |t| return t;
    const lhs = try evalValue(allocator, input, row, pred.left, query);
    const rhs = try evalValue(allocator, input, row, pred.right, query);
    if (lhs == .null or rhs == .null) return .u;
    return if (try cmpCells(pred.op, lhs, rhs)) .t else .f;
}

fn inListTruth(input: Batch, row: usize, pred: sql.InList, query: ?sql.Query) !Truth {
    const lhs = try cellFromCmpLeft(input, row, pred.left, query);
    if (lhs == .null) return .u;
    var saw_null = false;
    var matched = false;
    for (pred.values) |lit| {
        if (lit == .null) {
            saw_null = true;
            continue;
        }
        if (try cmpCells(.eq, lhs, cellFromLiteral(lit))) {
            matched = true;
            break;
        }
    }
    if (pred.negated) {
        if (matched) return .f;
        if (saw_null) return .u;
        return .t;
    }
    if (matched) return .t;
    if (saw_null) return .u;
    return .f;
}

fn betweenTruth(input: Batch, row: usize, pred: sql.Between, query: ?sql.Query) !Truth {
    const lhs = try cellFromCmpLeft(input, row, pred.left, query);
    if (lhs == .null or pred.lo == .null or pred.hi == .null) return .u;
    const ge = try cmpCells(.ge, lhs, cellFromLiteral(pred.lo));
    const le = try cmpCells(.le, lhs, cellFromLiteral(pred.hi));
    return if (ge and le) .t else .f;
}

fn evalLike(input: Batch, row: usize, pred: sql.Like, query: ?sql.Query) !bool {
    const idx = try resolveCmpLeft(input, pred.left, query);
    const col = input.columns[idx];
    if (col.isNull(row)) return false;
    if (col.data_type != .utf8) return error.TypeMismatch;
    return likeMatch(col.strAt(row), pred.pattern, pred.escape, pred.fold);
}

fn evalInList(input: Batch, row: usize, pred: sql.InList, query: ?sql.Query) !bool {
    const lhs = try cellFromCmpLeft(input, row, pred.left, query);
    if (lhs == .null) return false;
    for (pred.values) |lit| {
        if (lit == .null) continue;
        if (try cmpCells(.eq, lhs, cellFromLiteral(lit))) return true;
    }
    return false;
}

fn evalBetween(input: Batch, row: usize, pred: sql.Between, query: ?sql.Query) !bool {
    if (pred.lo == .null or pred.hi == .null) return false;
    const lhs = try cellFromCmpLeft(input, row, pred.left, query);
    if (lhs == .null) return false;
    const ge = try cmpCells(.ge, lhs, cellFromLiteral(pred.lo));
    const le = try cmpCells(.le, lhs, cellFromLiteral(pred.hi));
    return ge and le;
}

fn utf8Step(s: []const u8, i: usize) usize {
    if (i >= s.len) return 1;
    return std.unicode.utf8ByteSequenceLength(s[i]) catch 1;
}

fn likeMatchesAll(pat: []const u8, esc: u8) bool {
    if (esc != 0 or pat.len == 0) return false;
    for (pat) |c| if (c != '%') return false;
    return true;
}

extern "c" fn memchr(s: [*]const u8, c: c_int, n: usize) ?*anyopaque;

const LikeSeg = struct {
    lit: []const u8,
    head: u64,
    head_n: u8,
};

const LikePlan = struct {
    segs: [32]LikeSeg = undefined,
    n: u8 = 0,
    start_pct: bool = false,
    end_pct: bool = false,
    kind: enum { empty, all, segs, utf8 } = .segs,
    /// One literal. `general` is the multi-literal matcher.
    shape: enum { general, prefix, suffix, contains, exact } = .general,
    pattern: []const u8 = &.{},
    escape: u8 = 0,
    fold: bool = false,
};

const PlainScan = struct {
    plan: *const LikePlan = undefined,
    negated: bool = false,
    matches: u64 = 0,
    rows: u64 = 0,
    on: bool = false,
};

threadlocal var live_plain: ?*PlainScan = null;

fn glacierPlainPage(data: [*]const u8, size: usize, nvalues: i32, ctx: ?*anyopaque) callconv(.c) void {
    const scan: *PlainScan = @ptrCast(@alignCast(ctx orelse return));
    if (nvalues <= 0) return;
    const got = countPlainFast(data[0..size], nvalues, scan.plan) orelse return;
    const n: u64 = @intCast(nvalues);
    scan.rows += n;
    scan.matches += if (scan.negated) n - got else got;
}

fn countPlainFast(bytes: []const u8, nvalues: i32, plan: *const LikePlan) ?u64 {
    const n: usize = @intCast(nvalues);
    if (plan.kind == .all) return @intCast(nvalues);
    if (plan.fold or plan.kind != .segs or plan.shape == .general or plan.n != 1) {
        var matched: u64 = 0;
        var off: usize = 0;
        var i: usize = 0;
        while (i < n) : (i += 1) {
            if (off + 4 > bytes.len) return null;
            const len = std.mem.readInt(u32, bytes[off..][0..4], .little);
            off += 4;
            if (off + len > bytes.len) return null;
            if (likePlanMatch(plan, bytes[off..][0..len])) matched += 1;
            off += len;
        }
        return matched;
    }
    const lit = plan.segs[0].lit;
    var matched: u64 = 0;
    var off: usize = 0;
    var i: usize = 0;
    while (i < n) : (i += 1) {
        if (off + 4 > bytes.len) return null;
        const len = std.mem.readInt(u32, bytes[off..][0..4], .little);
        off += 4;
        if (off + len > bytes.len) return null;
        const s = bytes[off..][0..len];
        const hit = switch (plan.shape) {
            .prefix => s.len >= lit.len and std.mem.eql(u8, s[0..lit.len], lit),
            .suffix => s.len >= lit.len and std.mem.eql(u8, s[s.len - lit.len ..], lit),
            .exact => s.len == lit.len and std.mem.eql(u8, s, lit),
            .contains => findLikeLit(s, plan.segs[0], false) != null,
            .general => false,
        };
        if (hit) matched += 1;
        off += len;
    }
    return matched;
}

fn textKeep(pred: ScanPred, plan: ?*const LikePlan, s: []const u8) ?bool {
    if (plan) |p| {
        const hit = likePlanMatch(p, s);
        return if (pred.negated) !hit else hit;
    }
    return textPredKeep(pred, s);
}

fn packLikeHead(lit: []const u8) struct { head: u64, n: u8 } {
    if (lit.len <= 1) return .{ .head = if (lit.len == 1) lit[0] else 0, .n = 1 };
    const n: u8 = if (lit.len < 4) 2 else if (lit.len < 8) 4 else 8;
    var tmp = [_]u8{0} ** 8;
    @memcpy(tmp[0..n], lit[0..n]);
    return .{ .head = std.mem.readInt(u64, &tmp, .little), .n = n };
}

/// Split a `%`-only pattern once. `_`, an escape, or a non-ASCII byte stays on
/// the code-point matcher. The segments are the same shape DuckDB binds:
/// literals in order, plus whether the pattern starts or ends with `%`.
fn compileLike(pat: []const u8, esc: u8, fold: bool) LikePlan {
    var plan = LikePlan{ .pattern = pat, .escape = esc, .fold = fold };
    if (esc != 0) {
        plan.kind = .utf8;
        return plan;
    }
    if (pat.len == 0) {
        plan.kind = .empty;
        return plan;
    }
    for (pat) |c| if (c >= 128 or c == '_') {
        plan.kind = .utf8;
        return plan;
    };
    plan.start_pct = pat[0] == '%';
    plan.end_pct = pat[pat.len - 1] == '%';
    var i: usize = 0;
    while (i < pat.len) {
        if (pat[i] == '%') {
            i += 1;
            continue;
        }
        const start = i;
        while (i < pat.len and pat[i] != '%') i += 1;
        if (plan.n == plan.segs.len) {
            plan.kind = .utf8;
            return plan;
        }
        const lit = pat[start..i];
        const head = packLikeHead(lit);
        plan.segs[plan.n] = .{ .lit = lit, .head = head.head, .head_n = head.n };
        plan.n += 1;
    }
    if (plan.n == 0) {
        plan.kind = .all;
        return plan;
    }
    if (plan.n == 1) {
        plan.shape = if (plan.start_pct and plan.end_pct)
            .contains
        else if (plan.start_pct)
            .suffix
        else if (plan.end_pct)
            .prefix
        else
            .exact;
    }
    return plan;
}

fn findByte(hay: []const u8, byte: u8) ?usize {
    if (hay.len == 0) return null;
    if (comptime builtin.link_libc) {
        const p = memchr(hay.ptr, byte, hay.len) orelse return null;
        return @intFromPtr(p) - @intFromPtr(hay.ptr);
    }
    return std.mem.indexOfScalar(u8, hay, byte);
}

fn likeSegAt(seg: LikeSeg, hay: []const u8, fold: bool) bool {
    if (fold) {
        if (hay.len < seg.lit.len) return false;
        for (seg.lit, hay[0..seg.lit.len]) |p, h| {
            if (std.ascii.toLower(p) != std.ascii.toLower(h)) return false;
        }
        return true;
    }
    if (seg.lit.len == 1) return hay.len > 0 and hay[0] == seg.lit[0];
    switch (seg.head_n) {
        2 => if (std.mem.readInt(u16, hay[0..2], .little) != @as(u16, @truncate(seg.head))) return false,
        4 => if (std.mem.readInt(u32, hay[0..4], .little) != @as(u32, @truncate(seg.head))) return false,
        8 => if (std.mem.readInt(u64, hay[0..8], .little) != seg.head) return false,
        else => return false,
    }
    if (seg.lit.len == seg.head_n) return true;
    return std.mem.eql(u8, hay[seg.head_n..seg.lit.len], seg.lit[seg.head_n..]);
}

/// First byte via memchr, then the widest integer that fits the literal.
fn findLikeLit(hay: []const u8, seg: LikeSeg, fold: bool) ?usize {
    const n = seg.lit.len;
    if (n == 0) return 0;
    if (n > hay.len) return null;
    if (fold) {
        var i: usize = 0;
        const stop = hay.len - n + 1;
        while (i < stop) : (i += 1) {
            if (likeSegAt(seg, hay[i..], true)) return i;
        }
        return null;
    }
    if (n == 1) return findByte(hay, seg.lit[0]);
    var i: usize = 0;
    const stop = hay.len - n + 1;
    while (i < stop) {
        const rel = findByte(hay[i..stop], seg.lit[0]) orelse return null;
        const at = i + rel;
        if (likeSegAt(seg, hay[at..], false)) return at;
        i = at + 1;
    }
    return null;
}

fn likePlanMatch(plan: *const LikePlan, str: []const u8) bool {
    switch (plan.kind) {
        .empty => return str.len == 0,
        .all => return true,
        .utf8 => return likeUtf8(str, plan.pattern, plan.escape, plan.fold),
        .segs => {},
    }
    var seg_i: usize = 0;
    var s = str;
    if (!plan.start_pct) {
        const seg = plan.segs[0];
        if (s.len < seg.lit.len or !likeSegAt(seg, s, plan.fold)) return false;
        s = s[seg.lit.len..];
        seg_i = 1;
        if (plan.n == 1) return plan.end_pct or s.len == 0;
    }
    const last = plan.n - 1;
    while (seg_i < last) : (seg_i += 1) {
        const seg = plan.segs[seg_i];
        const at = findLikeLit(s, seg, plan.fold) orelse return false;
        const skip = at + seg.lit.len;
        s = s[skip..];
    }
    const end = plan.segs[last];
    if (!plan.end_pct) {
        if (s.len < end.lit.len) return false;
        return likeSegAt(end, s[s.len - end.lit.len ..], plan.fold);
    }
    return findLikeLit(s, end, plan.fold) != null;
}

fn likeMatch(str: []const u8, pat: []const u8, esc: u8, fold: bool) bool {
    const plan = compileLike(pat, esc, fold);
    return likePlanMatch(&plan, str);
}

fn foldCp(cp: u21) u21 {
    if (cp >= 'A' and cp <= 'Z') return cp + ('a' - 'A');
    if (cp >= 0xC0 and cp <= 0xDE and cp != 0xD7) return cp + 0x20;
    return cp;
}

fn cpEqual(a: []const u8, b: []const u8, fold: bool) bool {
    if (std.mem.eql(u8, a, b)) return true;
    if (!fold) return false;
    const ca = std.unicode.utf8Decode(a) catch return false;
    const cb = std.unicode.utf8Decode(b) catch return false;
    return foldCp(ca) == foldCp(cb);
}

fn likeUtf8(str: []const u8, pat: []const u8, esc: u8, fold: bool) bool {
    const step_cap: usize = 1 << 20;
    var steps: usize = 0;
    var si: usize = 0;
    var pi: usize = 0;
    var star_pi: ?usize = null;
    var star_si: usize = 0;
    while (true) {
        steps += 1;
        if (steps > step_cap) return false;
        if (pi < pat.len and esc != 0 and pat[pi] == esc) {
            if (pi + 1 >= pat.len or si >= str.len) {
                if (star_pi == null) return false;
            } else {
                const plen = utf8Step(pat, pi + 1);
                const slen = utf8Step(str, si);
                if (plen == slen and pi + 1 + plen <= pat.len and si + slen <= str.len and
                    cpEqual(pat[pi + 1 ..][0..plen], str[si..][0..slen], fold))
                {
                    pi += 1 + plen;
                    si += slen;
                    continue;
                }
            }
        } else if (pi < pat.len and pat[pi] == '%') {
            while (pi < pat.len and pat[pi] == '%') pi += 1;
            star_pi = pi;
            star_si = si;
            if (pi == pat.len) return true;
            continue;
        } else if (pi < pat.len and si < str.len and pat[pi] == '_') {
            si += utf8Step(str, si);
            pi += 1;
            continue;
        } else if (pi < pat.len and si < str.len) {
            const plen = utf8Step(pat, pi);
            const slen = utf8Step(str, si);
            if (pi + plen <= pat.len and si + slen <= str.len and
                cpEqual(pat[pi..][0..plen], str[si..][0..slen], fold))
            {
                pi += plen;
                si += slen;
                continue;
            }
        } else if (pi == pat.len and si == str.len) return true;
        const sp = star_pi orelse return false;
        if (star_si >= str.len) return false;
        star_si += utf8Step(str, star_si);
        si = star_si;
        pi = sp;
    }
}

const CaseResolved = union(enum) {
    none,
    int: i64,
    float: f64,
    str: []const u8,
};

fn caseName(c: sql.Case) []const u8 {
    return c.alias orelse "case";
}

fn isIntDt(dt: DataType) bool {
    return dt == .int32 or dt == .int64;
}

fn isFloatDt(dt: DataType) bool {
    return dt == .float32 or dt == .float64;
}

fn unifyDt(a: DataType, b: DataType) !DataType {
    if (a == b) return a;
    if (isIntDt(a) and isIntDt(b)) return .int64;
    if ((isIntDt(a) or isFloatDt(a)) and (isIntDt(b) or isFloatDt(b))) return .float64;
    return error.TypeMismatch;
}

fn typeOfCaseValue(input: Batch, v: sql.CaseValue) !?DataType {
    return switch (v) {
        .null => null,
        .literal => |lit| switch (lit) {
            .null => null,
            .int => .int64,
            .float => .float64,
            .string => .utf8,
        },
        .column => |name| input.columns[try input.lookup(name)].data_type,
    };
}

fn unifyCaseType(input: Batch, c: sql.Case) !DataType {
    var acc: ?DataType = null;
    for (c.arms) |arm| {
        if (try typeOfCaseValue(input, arm.then)) |dt| {
            acc = if (acc) |cur| try unifyDt(cur, dt) else dt;
        }
    }
    if (try typeOfCaseValue(input, c.else_value)) |dt| {
        acc = if (acc) |cur| try unifyDt(cur, dt) else dt;
    }
    return acc orelse .int64;
}

fn resolveCaseValue(input: Batch, row: usize, v: sql.CaseValue) !CaseResolved {
    return switch (v) {
        .null => .none,
        .literal => |lit| switch (lit) {
            .null => .none,
            .int => |n| .{ .int = n },
            .float => |n| .{ .float = n },
            .string => |s| .{ .str = s },
        },
        .column => |name| blk: {
            const col = input.columns[try input.lookup(name)];
            if (col.isNull(row)) break :blk .none;
            break :blk switch (col.data_type) {
                .int32 => .{ .int = col.i32s[row] },
                .int64, .timestamp, .timestamptz => .{ .int = col.i64s[row] },
                .float32 => .{ .float = col.f32s[row] },
                .float64 => .{ .float = col.f64s[row] },
                .utf8 => .{ .str = col.strAt(row) },
                else => error.TypeMismatch,
            };
        },
    };
}

fn pickCase(allocator: std.mem.Allocator, input: Batch, row: usize, c: sql.Case) !CaseResolved {
    for (c.arms) |arm| {
        if (try evalBool(allocator, input, row, arm.when, null)) {
            return resolveCaseValue(input, row, arm.then);
        }
    }
    return resolveCaseValue(input, row, c.else_value);
}

fn resolvedAsI64(v: CaseResolved) !i64 {
    return switch (v) {
        .none => 0,
        .int => |n| n,
        .float => |n| try i64FromFloat(n),
        .str => error.TypeMismatch,
    };
}

fn resolvedAsF64(v: CaseResolved) !f64 {
    return switch (v) {
        .none => 0,
        .int => |n| @floatFromInt(n),
        .float => |n| n,
        .str => error.TypeMismatch,
    };
}

fn evalCase(allocator: std.mem.Allocator, input: Batch, c: sql.Case) !Column {
    const n = input.len;
    const name = caseName(c);
    const dt = try unifyCaseType(input, c);
    var dst: Column = .{ .name = name, .data_type = dt, .len = n };
    const valid = try allocator.alloc(u8, n);
    var any_null = false;
    var row: usize = 0;
    if (dt == .utf8) {
        var strs = try allocator.alloc([]const u8, n);
        var nbytes: usize = 0;
        while (row < n) : (row += 1) {
            const picked = try pickCase(allocator, input, row, c);
            switch (picked) {
                .none => {
                    strs[row] = "";
                    valid[row] = 0;
                    any_null = true;
                },
                .str => |s| {
                    strs[row] = s;
                    valid[row] = 1;
                    nbytes += s.len;
                },
                else => return error.TypeMismatch,
            }
        }
        const bytes = try allocator.alloc(u8, nbytes);
        const offsets = try allocator.alloc(u32, n + 1);
        var off: u32 = 0;
        row = 0;
        while (row < n) : (row += 1) {
            offsets[row] = off;
            const s = strs[row];
            if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
            off += @intCast(s.len);
        }
        offsets[n] = off;
        dst.utf8 = .{ .offsets = offsets, .bytes = bytes };
    } else {
        try allocTyped(allocator, &dst, n);
        while (row < n) : (row += 1) {
            const picked = try pickCase(allocator, input, row, c);
            if (picked == .none) {
                valid[row] = 0;
                any_null = true;
                continue;
            }
            valid[row] = 1;
            switch (dt) {
                .int32 => dst.i32s[row] = @intCast(try resolvedAsI64(picked)),
                .int64, .timestamp, .timestamptz => dst.i64s[row] = try resolvedAsI64(picked),
                .float32 => dst.f32s[row] = @floatCast(try resolvedAsF64(picked)),
                .float64 => dst.f64s[row] = try resolvedAsF64(picked),
                else => return error.TypeMismatch,
            }
        }
    }
    dst.valid = if (any_null) valid else &.{};
    return dst;
}

fn compactColumn(allocator: std.mem.Allocator, src: Column, keep: []const bool, n_keep: usize) !Column {
    var dst: Column = .{
        .name = src.name,
        .data_type = src.data_type,
        .len = n_keep,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    switch (src.data_type) {
        .boolean => {
            dst.bools = try allocator.alloc(u8, n_keep);
            var o: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) {
                    dst.bools[o] = src.bools[i];
                    o += 1;
                }
            }
        },
        .int32 => {
            dst.i32s = try allocator.alloc(i32, n_keep);
            var o: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) {
                    dst.i32s[o] = src.i32s[i];
                    o += 1;
                }
            }
        },
        .int64, .timestamp, .timestamptz => {
            dst.i64s = try allocator.alloc(i64, n_keep);
            var o: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) {
                    dst.i64s[o] = src.i64s[i];
                    o += 1;
                }
            }
        },
        .float32 => {
            dst.f32s = try allocator.alloc(f32, n_keep);
            var o: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) {
                    dst.f32s[o] = src.f32s[i];
                    o += 1;
                }
            }
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, n_keep);
            var o: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) {
                    dst.f64s[o] = src.f64s[i];
                    o += 1;
                }
            }
        },
        .utf8 => {
            var nbytes: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) nbytes += src.strAt(i).len;
            }
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, n_keep + 1);
            var o: usize = 0;
            var off: u32 = 0;
            for (keep, 0..) |k, i| {
                if (!k) continue;
                offsets[o] = off;
                const s = src.strAt(i);
                @memcpy(bytes[off..][0..s.len], s);
                off += @intCast(s.len);
                o += 1;
            }
            offsets[n_keep] = off;
            dst.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
        .uuid => {
            dst.uuids = try allocator.alloc([16]u8, n_keep);
            var o: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) {
                    dst.uuids[o] = src.uuids[i];
                    o += 1;
                }
            }
        },
        .decimal128 => {
            dst.i128s = try allocator.alloc(i128, n_keep);
            var o: usize = 0;
            for (keep, 0..) |k, i| {
                if (k) {
                    dst.i128s[o] = src.i128s[i];
                    o += 1;
                }
            }
        },
    }
    dst.valid = try compactValid(allocator, src, keep, n_keep);
    return dst;
}

fn evalCmp(allocator: std.mem.Allocator, input: Batch, row: usize, pred: sql.Cmp, query: ?sql.Query) !bool {
    if (try cmpDateLiteral(input, row, pred)) |t| return t == .t;
    const lhs = try evalValue(allocator, input, row, pred.left, query);
    const rhs = try evalValue(allocator, input, row, pred.right, query);
    return cmpCells(pred.op, lhs, rhs);
}

const Cell = union(enum) {
    null,
    bool: bool,
    i64: i64,
    /// Days since 1970-01-01. A timestamp stays `.i64` microseconds.
    date: i64,
    f64: f64,
    utf8: []const u8,
    uuid: [16]u8,
    decimal: struct { v: i128, scale: i32 },
};

const EvalError = error{
    ColumnNotFound,
    AmbiguousColumn,
    TypeMismatch,
    InvalidSyntax,
    OutOfMemory,
    UnsupportedSql,
    Overflow,
};

threadlocal var eval_depth: u16 = 0;
const eval_depth_max: u16 = 1024;

fn enterEval() EvalError!void {
    if (eval_depth == eval_depth_max) return error.InvalidSyntax;
    eval_depth += 1;
}

fn cellFromLiteral(lit: sql.Literal) Cell {
    return switch (lit) {
        .int => |v| .{ .i64 = v },
        .float => |v| .{ .f64 = v },
        .string => |s| .{ .utf8 = s },
        .null => .null,
    };
}

fn cellFromColumn(col: Column, row: usize) Cell {
    if (col.isNull(row)) return .null;
    if (col.logical_date) {
        const days: i64 = switch (col.data_type) {
            .int32 => col.i32s[row],
            .int64 => col.i64s[row],
            else => return .null,
        };
        return .{ .date = days };
    }
    return switch (col.data_type) {
        .boolean => .{ .bool = col.bools[row] != 0 },
        .int32 => .{ .i64 = col.i32s[row] },
        .int64, .timestamp, .timestamptz => .{ .i64 = col.i64s[row] },
        .float32 => .{ .f64 = col.f32s[row] },
        .float64 => .{ .f64 = col.f64s[row] },
        .utf8 => .{ .utf8 = col.strAt(row) },
        .uuid => .{ .uuid = col.uuids[row] },
        .decimal128 => .{ .decimal = .{ .v = col.i128s[row], .scale = col.decimal_scale } },
    };
}

fn cellFromCmpLeft(input: Batch, row: usize, left: sql.CmpLeft, query: ?sql.Query) !Cell {
    const idx = try resolveCmpLeft(input, left, query);
    return cellFromColumn(input.columns[idx], row);
}

fn evalValue(allocator: std.mem.Allocator, input: Batch, row: usize, expr: *const sql.Expr, query: ?sql.Query) EvalError!Cell {
    try enterEval();
    defer eval_depth -= 1;
    return switch (expr.*) {
        .literal => |lit| cellFromLiteral(lit),
        .column => |name| blk: {
            const idx = try input.lookup(name);
            break :blk cellFromColumn(input.columns[idx], row);
        },
        .agg => |a| blk: {
            const idx = try resolveCmpLeft(input, .{ .agg = .{ .kind = a.kind, .arg = a.arg } }, query);
            break :blk cellFromColumn(input.columns[idx], row);
        },
        .unary_minus => |arg| blk: {
            const v = try evalValue(allocator, input, row, arg, query);
            break :blk try cellNeg(v);
        },
        .binary => |b| blk: {
            const l = try evalValue(allocator, input, row, b.left, query);
            const r = try evalValue(allocator, input, row, b.right, query);
            break :blk try cellArith(b.op, l, r);
        },
        .call => |c| try evalCall(allocator, input, row, c, query),
        .subquery => error.UnsupportedSql,
    };
}

fn cellNeg(v: Cell) !Cell {
    return switch (v) {
        .null => .null,
        .i64 => |n| blk: {
            if (n == std.math.minInt(i64)) return error.Overflow;
            break :blk .{ .i64 = -n };
        },
        .date => |n| blk: {
            if (n == std.math.minInt(i64)) return error.Overflow;
            break :blk .{ .date = -n };
        },
        .f64 => |n| .{ .f64 = -n },
        .decimal => |d| .{ .decimal = .{ .v = -d.v, .scale = d.scale } },
        else => error.TypeMismatch,
    };
}

fn asF64(v: Cell) !?f64 {
    return switch (v) {
        .null => null,
        .i64 => |n| @floatFromInt(n),
        .date => |n| @floatFromInt(n),
        .f64 => |n| n,
        .decimal => |d| @as(f64, @floatFromInt(d.v)) / @as(f64, @floatFromInt(pow10i128(d.scale))),
        else => error.TypeMismatch,
    };
}

fn i64FromFloat(n: f64) !i64 {
    if (!std.math.isFinite(n)) return error.Overflow;
    if (n < -9223372036854775808.0 or n >= 9223372036854775808.0) return error.Overflow;
    return @intFromFloat(n);
}

fn i64FromRound(n: f64) !i64 {
    if (!std.math.isFinite(n)) return error.Overflow;
    return i64FromFloat(@round(n));
}

fn asI64(v: Cell) !?i64 {
    return switch (v) {
        .null => null,
        .i64 => |n| n,
        .date => |n| n,
        .f64 => |n| try i64FromFloat(n),
        else => error.TypeMismatch,
    };
}

fn i64Checked(op: sql.ArithOp, a: i64, b: i64) !i64 {
    switch (op) {
        .add => {
            const r = @addWithOverflow(a, b);
            if (r[1] != 0) return error.Overflow;
            return r[0];
        },
        .sub => {
            const r = @subWithOverflow(a, b);
            if (r[1] != 0) return error.Overflow;
            return r[0];
        },
        .mul => {
            const r = @mulWithOverflow(a, b);
            if (r[1] != 0) return error.Overflow;
            return r[0];
        },
        .div => {
            if (b == 0) return error.TypeMismatch;
            if (a == std.math.minInt(i64) and b == -1) return error.Overflow;
            return @divTrunc(a, b);
        },
        .mod => {
            if (b == 0) return error.TypeMismatch;
            if (a == std.math.minInt(i64) and b == -1) return error.Overflow;
            return @rem(a, b);
        },
    }
}

fn cellArith(op: sql.ArithOp, lhs: Cell, rhs: Cell) !Cell {
    if (lhs == .null or rhs == .null) return .null;
    if (lhs == .date or rhs == .date) {
        if (lhs == .date and rhs == .date) {
            if (op == .sub) return .{ .i64 = try i64Checked(.sub, lhs.date, rhs.date) };
            return error.TypeMismatch;
        }
        const days = if (lhs == .date) lhs.date else rhs.date;
        const other = if (lhs == .date) rhs else lhs;
        if (other == .i64 and (op == .add or op == .sub)) {
            if (rhs == .date and op == .sub) return .{ .i64 = try i64Checked(.sub, other.i64, days) };
            const delta: i64 = if (op == .sub) try i64Checked(.sub, 0, other.i64) else other.i64;
            return .{ .date = try i64Checked(.add, days, delta) };
        }
    }
    const use_float = lhs == .f64 or rhs == .f64 or lhs == .decimal or rhs == .decimal or op == .div;
    if (op == .mod) {
        const a = try asI64(lhs) orelse return .null;
        const b = try asI64(rhs) orelse return .null;
        return .{ .i64 = try i64Checked(.mod, a, b) };
    }
    if (use_float) {
        const a = try asF64(lhs) orelse return .null;
        const b = try asF64(rhs) orelse return .null;
        if (op == .div and b == 0) return .null;
        const out: f64 = switch (op) {
            .add => a + b,
            .sub => a - b,
            .mul => a * b,
            .div => a / b,
            .mod => return error.TypeMismatch,
        };
        return .{ .f64 = out };
    }
    const a = try asI64(lhs) orelse return .null;
    const b = try asI64(rhs) orelse return .null;
    if (op == .div and b == 0) return .null;
    return .{ .i64 = try i64Checked(op, a, b) };
}

fn evalCall(allocator: std.mem.Allocator, input: Batch, row: usize, c: sql.Call, query: ?sql.Query) EvalError!Cell {
    if (c.args.len == 0) return error.InvalidSyntax;
    const a0 = try evalValue(allocator, input, row, c.args[0], query);
    switch (c.kind) {
        .abs => return switch (a0) {
            .null => .null,
            .i64 => |n| .{ .i64 = try absI64(n) },
            .f64 => |n| .{ .f64 = @abs(n) },
            .decimal => |d| .{ .decimal = .{ .v = if (d.v < 0) -d.v else d.v, .scale = d.scale } },
            else => error.TypeMismatch,
        },
        .round => return switch (a0) {
            .null => .null,
            .i64 => a0,
            .f64 => |n| .{ .f64 = @round(n) },
            else => error.TypeMismatch,
        },
        .cast => {
            const ty = c.cast_type orelse return error.InvalidSyntax;
            return castCell(a0, ty);
        },
        .coalesce => {
            var i: usize = 0;
            while (i < c.args.len) : (i += 1) {
                const v = try evalValue(allocator, input, row, c.args[i], query);
                if (v != .null) return v;
            }
            return .null;
        },
        .lower => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const out = try allocator.alloc(u8, s.len);
            for (s, 0..) |ch, i| {
                out[i] = if (ch >= 'A' and ch <= 'Z') ch + 32 else ch;
            }
            return .{ .utf8 = out };
        },
        .substr => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const start_v = try evalValue(allocator, input, row, c.args[1], query);
            const start = try asI64(start_v) orelse return .null;
            var count: ?i64 = null;
            if (c.args.len > 2) {
                const len_v = try evalValue(allocator, input, row, c.args[2], query);
                count = try asI64(len_v) orelse return .null;
            }
            return .{ .utf8 = substrUtf8(s, start, count) };
        },
        .concat => {
            var buf: std.ArrayList(u8) = .empty;
            for (c.args) |arg| {
                const v = try evalValue(allocator, input, row, arg, query);
                const s = switch (v) {
                    .null => return .null,
                    .utf8 => |s| s,
                    else => return error.TypeMismatch,
                };
                try buf.appendSlice(allocator, s);
            }
            return .{ .utf8 = try buf.toOwnedSlice(allocator) };
        },
        .date_trunc => {
            const unit = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const ts = try evalValue(allocator, input, row, c.args[1], query);
            return truncTemporal(unit, ts);
        },
        .upper => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const out = try allocator.alloc(u8, s.len);
            for (s, 0..) |ch, i| {
                out[i] = if (ch >= 'a' and ch <= 'z') ch - 32 else ch;
            }
            return .{ .utf8 = out };
        },
        .length => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            return .{ .i64 = try utf8Codepoints(s) };
        },
        .trim, .ltrim, .rtrim => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            return .{ .utf8 = trimAscii(s, c.kind) };
        },
        .replace => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const from_v = try evalValue(allocator, input, row, c.args[1], query);
            const to_v = try evalValue(allocator, input, row, c.args[2], query);
            const from = switch (from_v) {
                .null => return .null,
                .utf8 => |x| x,
                else => return error.TypeMismatch,
            };
            const to = switch (to_v) {
                .null => return .null,
                .utf8 => |x| x,
                else => return error.TypeMismatch,
            };
            return .{ .utf8 = try replaceAll(allocator, s, from, to) };
        },
        .extract => {
            const unit = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const ts = try evalValue(allocator, input, row, c.args[1], query);
            if (ts == .null) return .null;
            return .{ .i64 = try calendarField(ts, unit) };
        },
        .year, .month, .day, .hour, .minute, .second => {
            if (a0 == .null) return .null;
            const unit: []const u8 = switch (c.kind) {
                .year => "year",
                .month => "month",
                .day => "day",
                .hour => "hour",
                .minute => "minute",
                .second => "second",
                else => unreachable,
            };
            return .{ .i64 = try calendarField(a0, unit) };
        },
        .left, .right => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const n_v = try evalValue(allocator, input, row, c.args[1], query);
            const n = try asI64(n_v) orelse return .null;
            return .{ .utf8 = leftRightUtf8(s, n, c.kind == .right) };
        },
        .starts_with, .ends_with, .contains => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const p_v = try evalValue(allocator, input, row, c.args[1], query);
            const p = switch (p_v) {
                .null => return .null,
                .utf8 => |x| x,
                else => return error.TypeMismatch,
            };
            const ok: bool = switch (c.kind) {
                .starts_with => std.mem.startsWith(u8, s, p),
                .ends_with => std.mem.endsWith(u8, s, p),
                .contains => std.mem.indexOf(u8, s, p) != null,
                else => unreachable,
            };
            return .{ .bool = ok };
        },
        .position => {
            const s = switch (a0) {
                .null => return .null,
                .utf8 => |s| s,
                else => return error.TypeMismatch,
            };
            const p_v = try evalValue(allocator, input, row, c.args[1], query);
            const p = switch (p_v) {
                .null => return .null,
                .utf8 => |x| x,
                else => return error.TypeMismatch,
            };
            if (p.len == 0) return .{ .i64 = 1 };
            if (std.mem.indexOf(u8, s, p)) |i| return .{ .i64 = @intCast(i + 1) };
            return .{ .i64 = 0 };
        },
        .ceil, .floor => {
            if (a0 == .null) return .null;
            if (a0 == .i64) return a0;
            const n = try asF64(a0) orelse return .null;
            const out = if (c.kind == .ceil) @ceil(n) else @floor(n);
            return .{ .f64 = out };
        },
        .sign => {
            if (a0 == .null) return .null;
            const n = try asF64(a0) orelse return .null;
            const s: i64 = if (n < 0) -1 else if (n > 0) 1 else 0;
            return .{ .i64 = s };
        },
        .greatest, .least => {
            var best: ?Cell = null;
            const want_min = c.kind == .least;
            for (c.args) |arg| {
                const v = try evalValue(allocator, input, row, arg, query);
                if (v == .null) continue;
                if (best) |b| {
                    const ord = try cellOrd(b, v);
                    if (want_min) {
                        if (ord == .gt) best = v;
                    } else if (ord == .lt) best = v;
                } else {
                    best = v;
                }
            }
            return best orelse .null;
        },
    }
}

fn leftRightUtf8(s: []const u8, n: i64, from_right: bool) []const u8 {
    if (n <= 0 or s.len == 0) return s[0..0];
    const take: usize = @intCast(n);
    if (take >= s.len) return s;
    if (from_right) return s[s.len - take ..];
    return s[0..take];
}

fn cellOrd(a: Cell, b: Cell) EvalError!std.math.Order {
    if (a == .utf8 and b == .utf8) return std.mem.order(u8, a.utf8, b.utf8);
    const af = asF64(a) catch return error.TypeMismatch;
    const bf = asF64(b) catch return error.TypeMismatch;
    const x = af orelse return error.TypeMismatch;
    const y = bf orelse return error.TypeMismatch;
    if (x < y) return .lt;
    if (x > y) return .gt;
    return .eq;
}

fn isAsciiSpace(ch: u8) bool {
    return ch == ' ' or ch == '\t' or ch == '\n' or ch == '\r';
}

fn trimAscii(s: []const u8, kind: sql.ScalarKind) []const u8 {
    var a: usize = 0;
    var b: usize = s.len;
    if (kind == .trim or kind == .ltrim) {
        while (a < b and isAsciiSpace(s[a])) a += 1;
    }
    if (kind == .trim or kind == .rtrim) {
        while (b > a and isAsciiSpace(s[b - 1])) b -= 1;
    }
    return s[a..b];
}

fn replaceAll(allocator: std.mem.Allocator, s: []const u8, from: []const u8, to: []const u8) ![]const u8 {
    if (from.len == 0) return s;
    var buf: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < s.len) {
        if (i + from.len <= s.len and std.mem.eql(u8, s[i..][0..from.len], from)) {
            try buf.appendSlice(allocator, to);
            i += from.len;
        } else {
            try buf.append(allocator, s[i]);
            i += 1;
        }
    }
    return buf.toOwnedSlice(allocator);
}

fn calendarField(v: Cell, unit: []const u8) EvalError!i64 {
    return switch (v) {
        .date => |days| extractFromDays(unit, days),
        .i64 => |micros| extractField(unit, micros),
        .utf8 => |s| extractFromDays(unit, parseIsoDate(s) orelse return error.TypeMismatch),
        else => error.TypeMismatch,
    };
}

fn truncTemporal(unit: []const u8, v: Cell) EvalError!Cell {
    return switch (v) {
        .null => .null,
        .date => |days| .{ .date = try dateTruncDays(unit, days) },
        .i64 => |micros| .{ .i64 = try dateTruncMicros(unit, micros) },
        .utf8 => |s| .{ .date = try dateTruncDays(unit, parseIsoDate(s) orelse return error.TypeMismatch) },
        else => error.TypeMismatch,
    };
}

fn extractFromDays(unit: []const u8, days: i64) EvalError!i64 {
    const civil = try civilFromUnixDays(days);
    if (eqlUnit(unit, "year") or eqlUnit(unit, "years")) return civil.year;
    if (eqlUnit(unit, "month") or eqlUnit(unit, "months")) return @intCast(civil.month);
    if (eqlUnit(unit, "day") or eqlUnit(unit, "days")) return @intCast(civil.day);
    if (eqlUnit(unit, "hour") or eqlUnit(unit, "hours")) return 0;
    if (eqlUnit(unit, "minute") or eqlUnit(unit, "minutes")) return 0;
    if (eqlUnit(unit, "second") or eqlUnit(unit, "seconds")) return 0;
    return error.InvalidSyntax;
}

fn dateTruncDays(unit: []const u8, days: i64) EvalError!i64 {
    if (eqlUnit(unit, "hour") or eqlUnit(unit, "hours") or
        eqlUnit(unit, "minute") or eqlUnit(unit, "minutes") or
        eqlUnit(unit, "second") or eqlUnit(unit, "seconds") or
        eqlUnit(unit, "day") or eqlUnit(unit, "days"))
        return days;
    const civil = try civilFromUnixDays(days);
    if (eqlUnit(unit, "month") or eqlUnit(unit, "months"))
        return unixDaysFromCivil(civil.year, civil.month, 1);
    if (eqlUnit(unit, "year") or eqlUnit(unit, "years"))
        return unixDaysFromCivil(civil.year, 1, 1);
    return error.InvalidSyntax;
}

fn extractField(unit: []const u8, micros: i64) EvalError!i64 {
    const days = @divFloor(micros, us_per_day);
    const civil = try civilFromUnixDays(days);
    if (eqlUnit(unit, "year") or eqlUnit(unit, "years")) return civil.year;
    if (eqlUnit(unit, "month") or eqlUnit(unit, "months")) return @intCast(civil.month);
    if (eqlUnit(unit, "day") or eqlUnit(unit, "days")) return @intCast(civil.day);
    const tod = try subI64(micros, try mulI64(days, us_per_day));
    if (eqlUnit(unit, "hour") or eqlUnit(unit, "hours")) return @divFloor(tod, us_per_hour);
    if (eqlUnit(unit, "minute") or eqlUnit(unit, "minutes")) return @divFloor(@mod(tod, us_per_hour), us_per_minute);
    if (eqlUnit(unit, "second") or eqlUnit(unit, "seconds")) return @divFloor(@mod(tod, us_per_minute), us_per_second);
    return error.InvalidSyntax;
}

fn utf8Codepoints(s: []const u8) !i64 {
    const n = std.unicode.utf8CountCodepoints(s) catch return error.TypeMismatch;
    return std.math.cast(i64, n) orelse return error.Overflow;
}

fn substrUtf8(s: []const u8, start: i64, count: ?i64) []const u8 {
    if (s.len == 0) return s;
    const begin: usize = if (start <= 1) 0 else blk: {
        const i: usize = @intCast(start - 1);
        break :blk if (i > s.len) s.len else i;
    };
    if (begin >= s.len) return s[s.len..];
    if (count) |n| {
        if (n <= 0) return s[begin..begin];
        const take: usize = @intCast(n);
        const end = @min(s.len, begin + take);
        return s[begin..end];
    }
    return s[begin..];
}

const us_per_second: i64 = 1_000_000;
const us_per_minute: i64 = 60 * us_per_second;
const us_per_hour: i64 = 60 * us_per_minute;
const us_per_day: i64 = 24 * us_per_hour;

fn truncUnit(micros: i64, unit: i64) EvalError!i64 {
    return mulI64(@divFloor(micros, unit), unit);
}

fn dateTruncMicros(unit: []const u8, micros: i64) EvalError!i64 {
    if (eqlUnit(unit, "second") or eqlUnit(unit, "seconds"))
        return truncUnit(micros, us_per_second);
    if (eqlUnit(unit, "minute") or eqlUnit(unit, "minutes"))
        return truncUnit(micros, us_per_minute);
    if (eqlUnit(unit, "hour") or eqlUnit(unit, "hours"))
        return truncUnit(micros, us_per_hour);
    if (eqlUnit(unit, "day") or eqlUnit(unit, "days"))
        return truncUnit(micros, us_per_day);
    const days = @divFloor(micros, us_per_day);
    const civil = try civilFromUnixDays(days);
    if (eqlUnit(unit, "month") or eqlUnit(unit, "months"))
        return mulI64(try unixDaysFromCivil(civil.year, civil.month, 1), us_per_day);
    if (eqlUnit(unit, "year") or eqlUnit(unit, "years"))
        return mulI64(try unixDaysFromCivil(civil.year, 1, 1), us_per_day);
    return error.InvalidSyntax;
}

fn eqlUnit(a: []const u8, b: []const u8) bool {
    return std.ascii.eqlIgnoreCase(a, b);
}

fn civilFromUnixDays(z: i64) EvalError!struct { year: i64, month: u32, day: u32 } {
    const z0 = try addI64(z, 719468);
    const era = @divFloor(z0, 146097);
    const doe: i64 = try subI64(z0, try mulI64(era, 146097));
    const yoe: i64 = @divFloor(try subI64(try addI64(try subI64(doe, @divFloor(doe, 1460)), @divFloor(doe, 36524)), @divFloor(doe, 146096)), 365);
    var y = try addI64(yoe, try mulI64(era, 400));
    const doy: i64 = try subI64(doe, try subI64(try addI64(try mulI64(365, yoe), @divFloor(yoe, 4)), @divFloor(yoe, 100)));
    const mp: i64 = @divFloor(try addI64(try mulI64(5, doy), 2), 153);
    const d: i64 = try addI64(try subI64(doy, @divFloor(try addI64(try mulI64(153, mp), 2), 5)), 1);
    const m: i64 = try addI64(mp, if (mp < 10) @as(i64, 3) else -9);
    if (m <= 2) y = try addI64(y, 1);
    return .{
        .year = y,
        .month = std.math.cast(u32, m) orelse return error.Overflow,
        .day = std.math.cast(u32, d) orelse return error.Overflow,
    };
}

fn unixDaysFromCivil(y: i64, m: u32, d: u32) EvalError!i64 {
    var yy = y;
    const mm: i64 = m;
    if (mm <= 2) yy = try subI64(yy, 1);
    const era = @divFloor(yy, 400);
    const yoe = try subI64(yy, try mulI64(era, 400));
    const adj: i64 = if (mm > 2) -3 else 9;
    const doy = try subI64(try addI64(@divFloor(try addI64(try mulI64(153, try addI64(mm, adj)), 2), 5), d), 1);
    const doe = try addI64(try subI64(try addI64(try mulI64(yoe, 365), @divFloor(yoe, 4)), @divFloor(yoe, 100)), doy);
    return try subI64(try addI64(try mulI64(era, 146097), doe), 719468);
}

test "length counts unicode code points" {
    try std.testing.expectEqual(@as(i64, 0), try utf8Codepoints(""));
    try std.testing.expectEqual(@as(i64, 4), try utf8Codepoints("ação"));
    try std.testing.expectEqual(@as(i64, 1), try utf8Codepoints("🦆"));
    try std.testing.expectError(error.TypeMismatch, utf8Codepoints("\xff"));
}

test "iso date is days since the unix epoch" {
    try std.testing.expectEqual(@as(i64, 0), parseIsoDate("1970-01-01").?);
    try std.testing.expectEqual(@as(i64, 8095), parseIsoDate("1992-03-01").?);
    try std.testing.expect(parseIsoDate("1998-09-02") != null);
    try std.testing.expect(parseIsoDate("1992-02-31") == null);
}

test "window offset does not cast a huge preceding" {
    const huge = std.math.maxInt(u64);
    const back = rowsFrameSpan(10, 3, .{
        .unit = .rows,
        .start = .{ .preceding = huge },
        .end = .current_row,
    });
    try std.testing.expect(!back.empty);
    try std.testing.expectEqual(@as(usize, 0), back.start);
    try std.testing.expectEqual(@as(usize, 3), back.end);
    const fwd = rowsFrameSpan(10, 3, .{
        .unit = .rows,
        .start = .current_row,
        .end = .{ .following = huge },
    });
    try std.testing.expect(!fwd.empty);
    try std.testing.expectEqual(@as(usize, 3), fwd.start);
    try std.testing.expectEqual(@as(usize, 9), fwd.end);
}

test "calendar fields follow the value unit" {
    try std.testing.expectEqual(@as(i64, 1998), try extractFromDays("year", 10471));
    try std.testing.expectEqual(@as(i64, 9), try extractFromDays("month", 10471));
    try std.testing.expectEqual(@as(i64, 2), try extractFromDays("day", 10471));
    try std.testing.expectEqual(@as(i64, 0), try extractFromDays("hour", 10471));
    try std.testing.expectEqual(@as(i64, 1970), try extractField("year", 0));
    try std.testing.expectEqual(@as(i64, 1998), try calendarField(.{ .utf8 = "1998-09-02" }, "year"));
    try std.testing.expectEqual(@as(i64, 1998), try calendarField(.{ .date = 10471 }, "year"));
}

test "date_trunc rejects an overflowing timestamp" {
    try std.testing.expectError(error.Overflow, dateTruncMicros("second", std.math.minInt(i64)));
    try std.testing.expectEqual(@as(i64, 1_000_000), try dateTruncMicros("second", 1_500_000));
}

fn castCell(v: Cell, ty: sql.CastType) !Cell {
    if (v == .null) return .null;
    return switch (ty) {
        .int64 => .{ .i64 = try asI64(v) orelse return .null },
        .float64 => .{ .f64 = try asF64(v) orelse return .null },
        .boolean => switch (v) {
            .bool => |b| .{ .bool = b },
            .i64 => |n| .{ .bool = n != 0 },
            else => error.TypeMismatch,
        },
        .utf8 => error.TypeMismatch,
    };
}

fn cmpCells(op: sql.CmpOp, lhs: Cell, rhs: Cell) !bool {
    if (lhs == .null or rhs == .null) return false;
    if (lhs == .uuid or rhs == .uuid) {
        const a = switch (lhs) {
            .uuid => |u| u,
            .utf8 => |s| try parseUuid(s),
            else => return error.TypeMismatch,
        };
        const b = switch (rhs) {
            .uuid => |u| u,
            .utf8 => |s| try parseUuid(s),
            else => return error.TypeMismatch,
        };
        const ord = std.mem.order(u8, &a, &b);
        return switch (op) {
            .eq => ord == .eq,
            .ne => ord != .eq,
            .lt => ord == .lt,
            .le => ord != .gt,
            .gt => ord == .gt,
            .ge => ord != .lt,
        };
    }
    if (lhs == .utf8 or rhs == .utf8) {
        const a = switch (lhs) {
            .utf8 => |s| s,
            else => return error.TypeMismatch,
        };
        const b = switch (rhs) {
            .utf8 => |s| s,
            else => return error.TypeMismatch,
        };
        const ord = std.mem.order(u8, a, b);
        return switch (op) {
            .eq => ord == .eq,
            .ne => ord != .eq,
            .lt => ord == .lt,
            .le => ord != .gt,
            .gt => ord == .gt,
            .ge => ord != .lt,
        };
    }
    const use_float = lhs == .f64 or rhs == .f64 or lhs == .decimal or rhs == .decimal;
    if (use_float) {
        const a = try asF64(lhs) orelse return false;
        const b = try asF64(rhs) orelse return false;
        return switch (op) {
            .eq => a == b,
            .ne => a != b,
            .lt => a < b,
            .le => a <= b,
            .gt => a > b,
            .ge => a >= b,
        };
    }
    const a = try asI64(lhs) orelse return false;
    const b = try asI64(rhs) orelse return false;
    return cmpOrd(a, op, b);
}

fn cellType(v: Cell) DataType {
    return switch (v) {
        .null, .i64, .date => .int64,
        .bool => .boolean,
        .f64 => .float64,
        .utf8 => .utf8,
        .uuid => .uuid,
        .decimal => .decimal128,
    };
}

fn evalComputed(allocator: std.mem.Allocator, input: Batch, c: sql.Computed, query: sql.Query) !Column {
    const name = c.alias orelse c.sql_text;
    var ty: DataType = .int64;
    var as_date = false;
    var row: usize = 0;
    while (row < input.len) : (row += 1) {
        try pollCancel();
        const v = try evalValue(allocator, input, row, c.expr, query);
        if (v != .null) {
            as_date = v == .date;
            ty = cellType(v);
            break;
        }
    }
    var dst: Column = .{ .name = name, .data_type = ty, .len = input.len, .logical_date = as_date };
    const valid = try allocator.alloc(u8, input.len);
    switch (ty) {
        .int64, .timestamp, .timestamptz => dst.i64s = try allocator.alloc(i64, input.len),
        .float64 => dst.f64s = try allocator.alloc(f64, input.len),
        .boolean => dst.bools = try allocator.alloc(u8, input.len),
        .utf8 => dst.utf8 = .{
            .offsets = try allocator.alloc(u32, input.len + 1),
            .bytes = &.{},
        },
        .uuid => dst.uuids = try allocator.alloc([16]u8, input.len),
        .decimal128 => dst.i128s = try allocator.alloc(i128, input.len),
        else => return error.TypeMismatch,
    }
    var utf8_bytes: std.ArrayList(u8) = .empty;
    row = 0;
    while (row < input.len) : (row += 1) {
        try pollCancel();
        const v = try evalValue(allocator, input, row, c.expr, query);
        if (v == .null) {
            valid[row] = 0;
            switch (ty) {
                .int64, .timestamp, .timestamptz => dst.i64s[row] = 0,
                .float64 => dst.f64s[row] = 0,
                .boolean => dst.bools[row] = 0,
                .utf8 => dst.utf8.offsets[row] = @intCast(utf8_bytes.items.len),
                .uuid => dst.uuids[row] = @splat(0),
                .decimal128 => dst.i128s[row] = 0,
                else => {},
            }
            continue;
        }
        valid[row] = 1;
        switch (ty) {
            .int64, .timestamp, .timestamptz => dst.i64s[row] = try asI64(v) orelse 0,
            .float64 => dst.f64s[row] = try asF64(v) orelse 0,
            .boolean => dst.bools[row] = switch (v) {
                .bool => |b| if (b) 1 else 0,
                .i64 => |n| if (n != 0) 1 else 0,
                else => return error.TypeMismatch,
            },
            .utf8 => {
                dst.utf8.offsets[row] = @intCast(utf8_bytes.items.len);
                try utf8_bytes.appendSlice(allocator, switch (v) {
                    .utf8 => |s| s,
                    else => return error.TypeMismatch,
                });
            },
            .uuid => dst.uuids[row] = switch (v) {
                .uuid => |u| u,
                else => return error.TypeMismatch,
            },
            .decimal128 => {
                const d = switch (v) {
                    .decimal => |x| x,
                    else => return error.TypeMismatch,
                };
                dst.i128s[row] = d.v;
                dst.decimal_scale = d.scale;
            },
            else => return error.TypeMismatch,
        }
    }
    if (ty == .utf8) {
        dst.utf8.offsets[input.len] = @intCast(utf8_bytes.items.len);
        dst.utf8.bytes = try utf8_bytes.toOwnedSlice(allocator);
    }
    var any_null = false;
    for (valid) |b| {
        if (b == 0) {
            any_null = true;
            break;
        }
    }
    dst.valid = if (any_null) valid else &.{};
    return dst;
}

fn evalGroupComputed(
    allocator: std.mem.Allocator,
    input: Batch,
    first_rows: []const usize,
    c: sql.Computed,
    query: sql.Query,
) !Column {
    const subset = try gatherRows(allocator, input, first_rows);
    return evalComputed(allocator, subset, c, query);
}

fn resolveCmpLeft(input: Batch, left: sql.CmpLeft, query: ?sql.Query) !usize {
    switch (left) {
        .column => |name| return try input.lookup(name),
        .agg => |a| {
            const q = query orelse return error.InvalidSyntax;
            for (q.items, 0..) |item, i| {
                if (item == .agg and item.agg.kind == a.kind and sql.aggArgsEqual(item.agg.arg, a.arg)) {
                    return i;
                }
            }
            return error.ColumnNotFound;
        },
    }
}

fn cmpOrd(lhs: i64, op: sql.CmpOp, rhs: i64) bool {
    return switch (op) {
        .eq => lhs == rhs,
        .ne => lhs != rhs,
        .lt => lhs < rhs,
        .le => lhs <= rhs,
        .gt => lhs > rhs,
        .ge => lhs >= rhs,
    };
}

fn pow10i128(scale: i32) i128 {
    var p: i128 = 1;
    var i: i32 = 0;
    while (i < scale) : (i += 1) p *= 10;
    return p;
}

fn parseUuid(s: []const u8) ![16]u8 {
    var hex: [32]u8 = undefined;
    var n: usize = 0;
    for (s) |ch| {
        if (ch == '-') continue;
        if (n >= 32) return error.TypeMismatch;
        hex[n] = ch;
        n += 1;
    }
    if (n != 32) return error.TypeMismatch;
    var out: [16]u8 = undefined;
    _ = std.fmt.hexToBytes(&out, &hex) catch return error.TypeMismatch;
    return out;
}

fn identTail(name: []const u8) []const u8 {
    return if (std.mem.lastIndexOfScalar(u8, name, '.')) |d| name[d + 1 ..] else name;
}

fn identQual(name: []const u8) ?[]const u8 {
    const d = std.mem.lastIndexOfScalar(u8, name, '.') orelse return null;
    if (d == 0) return null;
    return name[0..d];
}

fn sameGroupKey(group_key: []const u8, qual: ?[]const u8, name: []const u8) bool {
    if (!std.ascii.eqlIgnoreCase(identTail(group_key), name)) return false;
    const gq = identQual(group_key);
    if (gq == null or qual == null) return true;
    return std.ascii.eqlIgnoreCase(gq.?, qual.?);
}

fn groupHas(query: sql.Query, qual: ?[]const u8, name: []const u8) bool {
    for (query.group_by) |g| {
        if (sameGroupKey(g, qual, name)) return true;
    }
    return false;
}

fn inGroupBy(query: sql.Query, name: []const u8) bool {
    return groupHas(query, identQual(name), identTail(name));
}

fn inGroupedOutput(query: sql.Query, name: []const u8) bool {
    if (inGroupBy(query, name)) return true;
    for (query.items) |item| {
        switch (item) {
            .column => |c| {
                if (std.ascii.eqlIgnoreCase(c.name, name)) return true;
                if (c.alias) |a| {
                    if (std.ascii.eqlIgnoreCase(a, name)) return true;
                }
            },
            .agg => |a| {
                if (a.alias) |al| {
                    if (std.ascii.eqlIgnoreCase(al, name)) return true;
                }
            },
            .grouping => |g| {
                if (std.ascii.eqlIgnoreCase(g.name, name)) return true;
                if (g.alias) |al| {
                    if (std.ascii.eqlIgnoreCase(al, name)) return true;
                }
            },
            else => {},
        }
    }
    return false;
}

fn validateWindowInAgg(query: sql.Query, w: sql.Window) !void {
    if (w.arg) |arg| {
        if (!inGroupedOutput(query, arg)) return error.InvalidSyntax;
    }
    for (w.spec.partition_by) |p| {
        if (!inGroupedOutput(query, p)) return error.InvalidSyntax;
    }
    for (w.spec.order_by) |ob| {
        if (!inGroupedOutput(query, ob.column)) return error.InvalidSyntax;
    }
}

fn validateAgg(query: sql.Query) !void {
    if (query.isStar() and query.needsAgg()) return error.UnsupportedSql;
    if (query.hasAgg() and query.group_by.len == 0) {
        for (query.items) |item| {
            switch (item) {
                .agg, .window => {},
                else => return error.InvalidSyntax,
            }
        }
        return;
    }
    for (query.items) |item| {
        switch (item) {
            .star => return error.UnsupportedSql,
            .column => |c| if (!groupHas(query, c.qualifier, c.name)) return error.InvalidSyntax,
            .scalar => return error.UnsupportedSql,
            .literal => return error.UnsupportedSql,
            .case => return error.UnsupportedSql,
            .expr => {},
            .agg => {},
            .window => |w| try validateWindowInAgg(query, w),
            .grouping => |g| if (!inGroupBy(query, g.name)) return error.InvalidSyntax,
        }
    }
}

const AggState = struct {
    kind: sql.AggKind,
    count: u64 = 0,
    sum_i: i64 = 0,
    sum_f: f64 = 0,
    sum_d: i128 = 0,
    sum_w: i128 = 0,
    min_i: i64 = 0,
    max_i: i64 = 0,
    min_f: f64 = 0,
    max_f: f64 = 0,
    min_s: []const u8 = "",
    max_s: []const u8 = "",
    min_d: i128 = 0,
    max_d: i128 = 0,
    min_u: [16]u8 = @splat(0),
    max_u: [16]u8 = @splat(0),
    is_float: bool = false,
    is_str: bool = false,
    is_decimal: bool = false,
    is_uuid: bool = false,
    is_date: bool = false,
    wide_sum: bool = false,
    inited: bool = false,
    decimal_precision: i32 = 0,
    decimal_scale: i32 = 0,
    distinct: bool = false,
    seen: std.StringHashMapUnmanaged(void) = .empty,
};

const Group = struct {
    first_row: usize,
    states: []AggState,
    set_i: usize = 0,
};

fn numericI64(col: Column, row: usize) !i64 {
    return switch (col.data_type) {
        .int32 => col.i32s[row],
        .int64, .timestamp, .timestamptz => col.i64s[row],
        else => error.TypeMismatch,
    };
}

fn feed(state: *AggState, col: ?Column, row: usize, str_alloc: ?std.mem.Allocator) !void {
    const c = col orelse {
        if (state.kind != .count or state.distinct) return error.InvalidSyntax;
        state.count += 1;
        return;
    };
    if (c.isNull(row)) return;
    if (c.logical_date and (state.kind == .min or state.kind == .max)) state.is_date = true;
    if (state.distinct) {
        const a = str_alloc orelse return error.InvalidSyntax;
        const key = try encodeColKey(a, c, row);
        const gop = try state.seen.getOrPut(a, key);
        if (gop.found_existing) {
            a.free(key);
            return;
        }
    }
    state.count += 1;
    switch (state.kind) {
        .count => {},
        .sum, .avg => {
            if (c.data_type == .timestamp or c.data_type == .timestamptz or c.data_type == .uuid)
                return error.TypeMismatch;
            if (c.data_type == .decimal128) {
                state.is_decimal = true;
                state.decimal_precision = c.decimal_precision;
                state.decimal_scale = c.decimal_scale;
                const summed = @addWithOverflow(state.sum_d, c.i128s[row]);
                if (summed[1] != 0) return error.Overflow;
                state.sum_d = summed[0];
                const scale = pow10i128(c.decimal_scale);
                state.sum_f += @as(f64, @floatFromInt(c.i128s[row])) / @as(f64, @floatFromInt(scale));
            } else if (c.data_type == .float64 or c.data_type == .float32) {
                state.is_float = true;
                state.sum_f += if (c.data_type == .float32) @floatCast(c.f32s[row]) else c.f64s[row];
            } else {
                const v = try numericI64(c, row);
                state.sum_w = try addI128(state.sum_w, @as(i128, v));
            }
        },
        .min => switch (c.data_type) {
            .utf8 => {
                state.is_str = true;
                const s = c.strAt(row);
                if (!state.inited or std.mem.order(u8, s, state.min_s) == .lt) {
                    state.min_s = if (str_alloc) |a| try a.dupe(u8, s) else s;
                }
            },
            .uuid => {
                state.is_uuid = true;
                if (!state.inited or std.mem.order(u8, &c.uuids[row], &state.min_u) == .lt)
                    state.min_u = c.uuids[row];
            },
            .decimal128 => {
                state.is_decimal = true;
                state.decimal_precision = c.decimal_precision;
                state.decimal_scale = c.decimal_scale;
                if (!state.inited or c.i128s[row] < state.min_d) state.min_d = c.i128s[row];
            },
            .float32, .float64 => {
                state.is_float = true;
                const v: f64 = if (c.data_type == .float32) @floatCast(c.f32s[row]) else c.f64s[row];
                if (!state.inited or v < state.min_f) state.min_f = v;
            },
            else => {
                const v = try numericI64(c, row);
                if (!state.inited or v < state.min_i) state.min_i = v;
            },
        },
        .max => switch (c.data_type) {
            .utf8 => {
                state.is_str = true;
                const s = c.strAt(row);
                if (!state.inited or std.mem.order(u8, s, state.max_s) == .gt) {
                    state.max_s = if (str_alloc) |a| try a.dupe(u8, s) else s;
                }
            },
            .uuid => {
                state.is_uuid = true;
                if (!state.inited or std.mem.order(u8, &c.uuids[row], &state.max_u) == .gt)
                    state.max_u = c.uuids[row];
            },
            .decimal128 => {
                state.is_decimal = true;
                state.decimal_precision = c.decimal_precision;
                state.decimal_scale = c.decimal_scale;
                if (!state.inited or c.i128s[row] > state.max_d) state.max_d = c.i128s[row];
            },
            .float32, .float64 => {
                state.is_float = true;
                const v: f64 = if (c.data_type == .float32) @floatCast(c.f32s[row]) else c.f64s[row];
                if (!state.inited or v > state.max_f) state.max_f = v;
            },
            else => {
                const v = try numericI64(c, row);
                if (!state.inited or v > state.max_i) state.max_i = v;
            },
        },
    }
    state.inited = true;
}

fn encodeKey(allocator: std.mem.Allocator, input: Batch, row: usize, group_idxs: []const usize) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(allocator);
    for (group_idxs) |idx| {
        const col = input.columns[idx];
        try buf.append(allocator, if (col.isNull(row)) 0 else 1);
        if (col.isNull(row)) continue;
        try buf.append(allocator, @intFromEnum(col.data_type));
        switch (col.data_type) {
            .boolean => try buf.append(allocator, col.bools[row]),
            .int32 => {
                var b: [4]u8 = undefined;
                std.mem.writeInt(i32, &b, col.i32s[row], .little);
                try buf.appendSlice(allocator, &b);
            },
            .int64, .timestamp, .timestamptz => {
                var b: [8]u8 = undefined;
                std.mem.writeInt(i64, &b, col.i64s[row], .little);
                try buf.appendSlice(allocator, &b);
            },
            .uuid => try buf.appendSlice(allocator, &col.uuids[row]),
            .decimal128 => {
                var b: [16]u8 = undefined;
                std.mem.writeInt(i128, &b, col.i128s[row], .little);
                try buf.appendSlice(allocator, &b);
            },
            .float32 => {
                var b: [4]u8 = undefined;
                std.mem.writeInt(u32, &b, @bitCast(col.f32s[row]), .little);
                try buf.appendSlice(allocator, &b);
            },
            .float64 => {
                var b: [8]u8 = undefined;
                std.mem.writeInt(u64, &b, @bitCast(col.f64s[row]), .little);
                try buf.appendSlice(allocator, &b);
            },
            .utf8 => {
                const s = col.strAt(row);
                var lenb: [4]u8 = undefined;
                std.mem.writeInt(u32, &lenb, @intCast(s.len), .little);
                try buf.appendSlice(allocator, &lenb);
                try buf.appendSlice(allocator, s);
            },
        }
    }
    return buf.toOwnedSlice(allocator);
}

fn encodeColKey(allocator: std.mem.Allocator, col: Column, row: usize) ![]u8 {
    var cols = [_]Column{col};
    const input = Batch{ .columns = &cols, .len = row + 1 };
    const idxs = [_]usize{0};
    return encodeKey(allocator, input, row, &idxs);
}

fn aggColumn(input: Batch, agg: sql.Agg) !?Column {
    const name = agg.arg orelse return null;
    const idx = try input.lookup(name);
    return input.columns[idx];
}

fn countAggs(query: sql.Query) usize {
    var n: usize = 0;
    for (query.items) |item| {
        if (item == .agg) n += 1;
    }
    return n;
}

fn aggOutLen(query: sql.Query) usize {
    var n: usize = 0;
    if (query.hasWindow()) n += query.group_by.len;
    for (query.items) |item| {
        if (item != .window) n += 1;
    }
    return n;
}

fn makeStates(allocator: std.mem.Allocator, query: sql.Query) ![]AggState {
    const n = countAggs(query);
    const states = try allocator.alloc(AggState, n);
    var i: usize = 0;
    for (query.items) |item| {
        if (item == .agg) {
            states[i] = .{ .kind = item.agg.kind, .distinct = item.agg.distinct };
            i += 1;
        }
    }
    return states;
}

fn feedRow(states: []AggState, input: Batch, query: sql.Query, row: usize, str_alloc: ?std.mem.Allocator) !void {
    var i: usize = 0;
    for (query.items) |item| {
        if (item != .agg) continue;
        try feed(&states[i], try aggColumn(input, item.agg), row, str_alloc);
        i += 1;
    }
}

fn aggOutType(state: AggState, src: ?Column) DataType {
    return switch (state.kind) {
        .count => .int64,
        .avg => .float64,
        .sum => if (state.is_float) .float64 else if (state.is_decimal or state.wide_sum or !i128FitsI64(state.sum_w)) .decimal128 else .int64,
        .min, .max => if (src) |c| c.data_type else .int64,
    };
}

fn aggName(allocator: std.mem.Allocator, agg: sql.Agg) ![]const u8 {
    if (agg.alias) |a| return a;
    const prefix = switch (agg.kind) {
        .count => "count",
        .sum => "sum",
        .avg => "avg",
        .min => "min",
        .max => "max",
    };
    if (agg.arg) |arg| return std.fmt.allocPrint(allocator, "{s}_{s}", .{ prefix, arg });
    return prefix;
}

fn finalizeAgg(allocator: std.mem.Allocator, state: AggState, src: ?Column, name: []const u8, n_groups: usize) !Column {
    var col: Column = .{
        .name = name,
        .data_type = aggOutType(state, src),
        .len = n_groups,
        .decimal_precision = state.decimal_precision,
        .decimal_scale = state.decimal_scale,
    };
    var state_date = state.is_date;
    if (src) |c| {
        if (col.decimal_precision == 0) col.decimal_precision = c.decimal_precision;
        if (col.decimal_scale == 0) col.decimal_scale = c.decimal_scale;
        if ((state.kind == .min or state.kind == .max) and c.logical_date) state_date = true;
    }
    if (state.kind == .min or state.kind == .max) col.logical_date = state_date;
    if (col.data_type == .decimal128 and !state.is_decimal and col.decimal_precision == 0) {
        col.decimal_precision = 38;
        col.decimal_scale = 0;
    }
    switch (col.data_type) {
        .int64, .timestamp, .timestamptz => col.i64s = try allocator.alloc(i64, n_groups),
        .float32 => col.f32s = try allocator.alloc(f32, n_groups),
        .float64 => col.f64s = try allocator.alloc(f64, n_groups),
        .int32 => col.i32s = try allocator.alloc(i32, n_groups),
        .boolean => col.bools = try allocator.alloc(u8, n_groups),
        .utf8 => {
            col.utf8.offsets = try allocator.alloc(u32, n_groups + 1);
            col.utf8.bytes = &.{};
        },
        .uuid => col.uuids = try allocator.alloc([16]u8, n_groups),
        .decimal128 => col.i128s = try allocator.alloc(i128, n_groups),
    }
    return col;
}

fn writeAggCell(col: *Column, state: AggState, row: usize, allocator: std.mem.Allocator) !void {
    if (state.kind != .count and !state.inited) {
        try markNull(col, row, allocator);
        if (col.data_type == .utf8) try appendUtf8(col, "", row, allocator);
        return;
    }
    switch (state.kind) {
        .count => col.i64s[row] = @intCast(state.count),
        .sum => {
            if (col.data_type == .float64) {
                col.f64s[row] = state.sum_f;
            } else if (col.data_type == .decimal128) {
                col.i128s[row] = if (state.is_decimal) state.sum_d else state.sum_w;
            } else {
                col.i64s[row] = @intCast(state.sum_w);
            }
        },
        .avg => {
            const sum: f64 = if (state.is_float or state.is_decimal)
                state.sum_f
            else
                @floatFromInt(state.sum_w);
            col.f64s[row] = if (state.count == 0) 0 else sum / @as(f64, @floatFromInt(state.count));
        },
        .min => switch (col.data_type) {
            .int64, .timestamp, .timestamptz => col.i64s[row] = state.min_i,
            .int32 => col.i32s[row] = @intCast(state.min_i),
            .float32 => col.f32s[row] = @floatCast(state.min_f),
            .float64 => col.f64s[row] = state.min_f,
            .utf8 => try appendUtf8(col, state.min_s, row, allocator),
            .uuid => col.uuids[row] = state.min_u,
            .decimal128 => col.i128s[row] = state.min_d,
            else => return error.TypeMismatch,
        },
        .max => switch (col.data_type) {
            .int64, .timestamp, .timestamptz => col.i64s[row] = state.max_i,
            .int32 => col.i32s[row] = @intCast(state.max_i),
            .float32 => col.f32s[row] = @floatCast(state.max_f),
            .float64 => col.f64s[row] = state.max_f,
            .utf8 => try appendUtf8(col, state.max_s, row, allocator),
            .uuid => col.uuids[row] = state.max_u,
            .decimal128 => col.i128s[row] = state.max_d,
            else => return error.TypeMismatch,
        },
    }
}

fn appendUtf8(col: *Column, s: []const u8, row: usize, allocator: std.mem.Allocator) !void {
    const old = col.utf8.bytes.len;
    col.utf8.bytes = try allocator.realloc(col.utf8.bytes, old + s.len);
    if (s.len > 0) @memcpy(col.utf8.bytes[old..][0..s.len], s);
    col.utf8.offsets[row] = @intCast(old);
    col.utf8.offsets[row + 1] = @intCast(old + s.len);
}

fn copyKeyColumn(allocator: std.mem.Allocator, src: Column, first_rows: []const usize, name: []const u8) !Column {
    var dst: Column = .{
        .name = name,
        .data_type = src.data_type,
        .len = first_rows.len,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    switch (src.data_type) {
        .boolean => {
            dst.bools = try allocator.alloc(u8, first_rows.len);
            for (first_rows, 0..) |r, i| dst.bools[i] = src.bools[r];
        },
        .int32 => {
            dst.i32s = try allocator.alloc(i32, first_rows.len);
            for (first_rows, 0..) |r, i| dst.i32s[i] = src.i32s[r];
        },
        .int64, .timestamp, .timestamptz => {
            dst.i64s = try allocator.alloc(i64, first_rows.len);
            for (first_rows, 0..) |r, i| dst.i64s[i] = src.i64s[r];
        },
        .uuid => {
            dst.uuids = try allocator.alloc([16]u8, first_rows.len);
            for (first_rows, 0..) |r, i| dst.uuids[i] = src.uuids[r];
        },
        .decimal128 => {
            dst.i128s = try allocator.alloc(i128, first_rows.len);
            for (first_rows, 0..) |r, i| dst.i128s[i] = src.i128s[r];
        },
        .float32 => {
            dst.f32s = try allocator.alloc(f32, first_rows.len);
            for (first_rows, 0..) |r, i| dst.f32s[i] = src.f32s[r];
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, first_rows.len);
            for (first_rows, 0..) |r, i| dst.f64s[i] = src.f64s[r];
        },
        .utf8 => {
            var nbytes: usize = 0;
            for (first_rows) |r| nbytes += src.strAt(r).len;
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, first_rows.len + 1);
            var off: u32 = 0;
            for (first_rows, 0..) |r, i| {
                offsets[i] = off;
                const s = src.strAt(r);
                if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
                off += @intCast(s.len);
            }
            offsets[first_rows.len] = off;
            dst.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
    }
    dst.valid = try mapValid(allocator, src, first_rows);
    return dst;
}

fn setHasName(set: []const []const u8, name: []const u8) bool {
    for (set) |g| {
        if (sameGroupKey(g, identQual(name), identTail(name))) return true;
    }
    return false;
}

fn exprCoveredBySet(e: *const sql.Expr, set: []const []const u8) bool {
    return switch (e.*) {
        .literal => true,
        .column => |n| setHasName(set, n),
        .binary => |b| exprCoveredBySet(b.left, set) and exprCoveredBySet(b.right, set),
        .unary_minus => |arg| exprCoveredBySet(arg, set),
        .call => |c| blk: {
            for (c.args) |arg| if (!exprCoveredBySet(arg, set)) break :blk false;
            break :blk true;
        },
        .agg, .subquery => true,
    };
}

fn encodeSetKey(
    allocator: std.mem.Allocator,
    input: Batch,
    row: usize,
    set_i: usize,
    idxs: []const usize,
) ![]u8 {
    const body = try encodeKey(allocator, input, row, idxs);
    defer allocator.free(body);
    var buf: std.ArrayList(u8) = .empty;
    var prefix: [4]u8 = undefined;
    std.mem.writeInt(u32, &prefix, @intCast(set_i), .little);
    try buf.appendSlice(allocator, &prefix);
    try buf.appendSlice(allocator, body);
    return buf.toOwnedSlice(allocator);
}

fn nullsLike(allocator: std.mem.Allocator, src: Column, n: usize, name: []const u8) !Column {
    var dst: Column = .{
        .name = name,
        .data_type = src.data_type,
        .len = n,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    try allocTyped(allocator, &dst, n);
    if (src.data_type == .utf8) {
        dst.utf8.offsets = try allocator.alloc(u32, n + 1);
        @memset(dst.utf8.offsets, 0);
        dst.utf8.bytes = &.{};
    }
    if (n > 0) {
        dst.valid = try allocator.alloc(u8, n);
        @memset(dst.valid, 0);
    }
    return dst;
}

fn groupingColumn(allocator: std.mem.Allocator, name: []const u8, n: usize, bits: []const u8) !Column {
    const i64s = try allocator.alloc(i64, n);
    if (bits.len == n) {
        for (bits, 0..) |bit, i| i64s[i] = bit;
    } else if (n > 0) {
        @memset(i64s, 0);
    }
    return .{ .name = name, .data_type = .int64, .len = n, .i64s = i64s };
}

fn aggregateGroupingSets(allocator: std.mem.Allocator, input: Batch, query: sql.Query) !Batch {
    try validateAgg(query);

    var groups: std.StringArrayHashMapUnmanaged(Group) = .empty;
    if (input.len == 0) {
        for (query.grouping_sets, 0..) |set, set_i| {
            if (set.len != 0) continue;
            const states = try makeStates(allocator, query);
            const key = try allocator.alloc(u8, 4);
            std.mem.writeInt(u32, key[0..4], @intCast(set_i), .little);
            try groups.put(allocator, key, .{ .first_row = 0, .states = states, .set_i = set_i });
        }
    } else {
        const idx_per_set = try allocator.alloc([]const usize, query.grouping_sets.len);
        for (query.grouping_sets, 0..) |set, si| {
            const idxs = try allocator.alloc(usize, set.len);
            for (set, 0..) |name, i| idxs[i] = try input.lookup(name);
            idx_per_set[si] = idxs;
        }
        var row: usize = 0;
        while (row < input.len) : (row += 1) {
            try pollCancel();
            for (idx_per_set, 0..) |idxs, set_i| {
                const encoded = try encodeSetKey(allocator, input, row, set_i, idxs);
                if (groups.getPtr(encoded)) |g| {
                    try feedRow(g.states, input, query, row, allocator);
                    allocator.free(encoded);
                } else {
                    const states = try makeStates(allocator, query);
                    try feedRow(states, input, query, row, allocator);
                    try groups.put(allocator, encoded, .{ .first_row = row, .states = states, .set_i = set_i });
                }
            }
        }
    }

    const n_groups = groups.count();
    const first_rows = try allocator.alloc(usize, n_groups);
    for (groups.values(), 0..) |g, i| first_rows[i] = g.first_row;
    const blank_keys = input.len == 0 and n_groups > 0;

    const out_cols = try allocator.alloc(Column, aggOutLen(query));
    var col_i: usize = 0;
    if (query.hasWindow()) {
        for (query.group_by) |gname| {
            const src_i = try input.lookup(gname);
            if (blank_keys) {
                out_cols[col_i] = try nullsLike(allocator, input.columns[src_i], n_groups, gname);
            } else {
                var col = try copyKeyColumn(allocator, input.columns[src_i], first_rows, gname);
                for (groups.values(), 0..) |g, gi| {
                    if (!setHasName(query.grouping_sets[g.set_i], gname)) try markNull(&col, gi, allocator);
                }
                out_cols[col_i] = col;
            }
            col_i += 1;
        }
    }
    var agg_i: usize = 0;
    for (query.items) |item| {
        switch (item) {
            .star, .scalar, .literal, .case => return error.UnsupportedSql,
            .window => {},
            .expr => |ex| {
                if (blank_keys) {
                    const template = try evalGroupComputed(allocator, input, &.{}, ex, query);
                    const name = ex.alias orelse template.name;
                    out_cols[col_i] = try nullsLike(allocator, template, n_groups, name);
                } else {
                    var col = try evalGroupComputed(allocator, input, first_rows, ex, query);
                    for (groups.values(), 0..) |g, gi| {
                        if (!exprCoveredBySet(ex.expr, query.grouping_sets[g.set_i])) {
                            try markNull(&col, gi, allocator);
                        }
                    }
                    out_cols[col_i] = col;
                }
                col_i += 1;
            },
            .column => |c| {
                const key = if (c.qualifier) |q|
                    try std.fmt.allocPrint(allocator, "{s}.{s}", .{ q, c.name })
                else
                    c.name;
                const src_i = try input.lookup(key);
                const name = c.alias orelse key;
                if (blank_keys) {
                    out_cols[col_i] = try nullsLike(allocator, input.columns[src_i], n_groups, name);
                } else {
                    var col = try copyKeyColumn(allocator, input.columns[src_i], first_rows, name);
                    for (groups.values(), 0..) |g, gi| {
                        if (!setHasName(query.grouping_sets[g.set_i], key)) try markNull(&col, gi, allocator);
                    }
                    out_cols[col_i] = col;
                }
                col_i += 1;
            },
            .grouping => |g| {
                const bits = try allocator.alloc(u8, n_groups);
                if (blank_keys) {
                    @memset(bits, 1);
                } else {
                    for (groups.values(), 0..) |grp, gi| {
                        bits[gi] = if (setHasName(query.grouping_sets[grp.set_i], g.name)) 0 else 1;
                    }
                }
                out_cols[col_i] = try groupingColumn(allocator, g.alias orelse g.name, n_groups, bits);
                col_i += 1;
            },
            .agg => |agg| {
                const src = try aggColumn(input, agg);
                const name = try aggName(allocator, agg);
                var template = if (n_groups == 0)
                    AggState{ .kind = agg.kind }
                else
                    groups.values()[0].states[agg_i];
                if (n_groups > 0) for (groups.values()) |grp| widenIntegerSum(&template, grp.states[agg_i]);
                var col = try finalizeAgg(allocator, template, src, name, n_groups);
                if (n_groups > 0) {
                    for (groups.values(), 0..) |grp, gi| {
                        try writeAggCell(&col, grp.states[agg_i], gi, allocator);
                    }
                }
                out_cols[col_i] = col;
                col_i += 1;
                agg_i += 1;
            },
        }
    }
    return .{ .columns = out_cols, .len = n_groups };
}

fn aggregateBatch(allocator: std.mem.Allocator, input: Batch, query: sql.Query) !Batch {
    if (query.grouping_sets.len > 0) return aggregateGroupingSets(allocator, input, query);
    try validateAgg(query);

    const group_idxs = try allocator.alloc(usize, query.group_by.len);
    for (query.group_by, 0..) |name, i| {
        group_idxs[i] = try input.lookup(name);
    }

    var groups: std.StringArrayHashMapUnmanaged(Group) = .empty;

    var row: usize = 0;
    while (row < input.len) : (row += 1) {
        try pollCancel();
        if (group_idxs.len == 0) {
            if (groups.getPtr("")) |g| {
                try feedRow(g.states, input, query, row, allocator);
            } else {
                const states = try makeStates(allocator, query);
                try feedRow(states, input, query, row, allocator);
                try groups.put(allocator, "", .{ .first_row = row, .states = states });
            }
            continue;
        }

        const encoded = try encodeKey(allocator, input, row, group_idxs);
        if (groups.getPtr(encoded)) |g| {
            try feedRow(g.states, input, query, row, allocator);
            allocator.free(encoded);
        } else {
            const states = try makeStates(allocator, query);
            try feedRow(states, input, query, row, allocator);
            try groups.put(allocator, encoded, .{ .first_row = row, .states = states });
        }
    }

    const n_groups = groups.count();
    if (n_groups == 0 and query.group_by.len == 0 and query.hasAgg()) {
        const out_cols = try allocator.alloc(Column, aggOutLen(query));
        var col_i: usize = 0;
        for (query.items) |item| {
            switch (item) {
                .window => {},
                .agg => |agg| {
                    const src = try aggColumn(input, agg);
                    const name = try aggName(allocator, agg);
                    const empty_state = AggState{ .kind = agg.kind };
                    var col = try finalizeAgg(allocator, empty_state, src, name, 1);
                    try writeAggCell(&col, empty_state, 0, allocator);
                    out_cols[col_i] = col;
                    col_i += 1;
                },
                else => return error.UnsupportedSql,
            }
        }
        return .{ .columns = out_cols, .len = 1 };
    }

    const first_rows = try allocator.alloc(usize, n_groups);
    for (groups.values(), 0..) |g, i| first_rows[i] = g.first_row;

    const out_cols = try allocator.alloc(Column, aggOutLen(query));
    var col_i: usize = 0;
    if (query.hasWindow()) {
        for (query.group_by) |gname| {
            const src_i = try input.lookup(gname);
            out_cols[col_i] = try copyKeyColumn(allocator, input.columns[src_i], first_rows, gname);
            col_i += 1;
        }
    }
    var agg_i: usize = 0;
    for (query.items) |item| {
        switch (item) {
            .star, .scalar, .literal, .case => return error.UnsupportedSql,
            .expr => |ex| {
                out_cols[col_i] = try evalGroupComputed(allocator, input, first_rows, ex, query);
                col_i += 1;
            },
            .window => {},
            .column => |c| {
                const key = if (c.qualifier) |q|
                    try std.fmt.allocPrint(allocator, "{s}.{s}", .{ q, c.name })
                else
                    c.name;
                const src_i = try input.lookup(key);
                const name = c.alias orelse key;
                out_cols[col_i] = try copyKeyColumn(allocator, input.columns[src_i], first_rows, name);
                col_i += 1;
            },
            .grouping => |g| {
                out_cols[col_i] = try groupingColumn(allocator, g.alias orelse g.name, n_groups, &.{});
                col_i += 1;
            },
            .agg => |agg| {
                const src = try aggColumn(input, agg);
                const name = try aggName(allocator, agg);
                var template = if (n_groups == 0)
                    AggState{ .kind = agg.kind }
                else
                    groups.values()[0].states[agg_i];
                if (n_groups > 0) for (groups.values()) |g| widenIntegerSum(&template, g.states[agg_i]);
                var col = try finalizeAgg(allocator, template, src, name, n_groups);
                if (n_groups > 0) {
                    for (groups.values(), 0..) |g, gi| {
                        try writeAggCell(&col, g.states[agg_i], gi, allocator);
                    }
                }
                out_cols[col_i] = col;
                col_i += 1;
                agg_i += 1;
            },
        }
    }

    return .{ .columns = out_cols, .len = n_groups };
}

const SortCtx = struct {
    batch: Batch,
    keys: []const sql.OrderBy,

    fn lessThan(ctx: SortCtx, a: usize, b: usize) bool {
        for (ctx.keys) |ob| {
            const col_i = ctx.batch.lookup(ob.column) catch return false;
            const ord = compareCells(ctx.batch.columns[col_i], a, b);
            if (ord == .eq) continue;
            if (ob.desc) return ord == .gt;
            return ord == .lt;
        }
        return false;
    }
};

fn compareCells(col: Column, a: usize, b: usize) std.math.Order {
    const an = col.isNull(a);
    const bn = col.isNull(b);
    if (an and bn) return .eq;
    if (an) return .gt;
    if (bn) return .lt;
    return switch (col.data_type) {
        .boolean => std.math.order(col.bools[a], col.bools[b]),
        .int32 => std.math.order(col.i32s[a], col.i32s[b]),
        .int64, .timestamp, .timestamptz => std.math.order(col.i64s[a], col.i64s[b]),
        .float32 => std.math.order(col.f32s[a], col.f32s[b]),
        .float64 => std.math.order(col.f64s[a], col.f64s[b]),
        .utf8 => std.mem.order(u8, col.strAt(a), col.strAt(b)),
        .uuid => std.mem.order(u8, &col.uuids[a], &col.uuids[b]),
        .decimal128 => std.math.order(col.i128s[a], col.i128s[b]),
    };
}

fn topKBatch(allocator: std.mem.Allocator, input: Batch, keys: []const sql.OrderBy, keep: usize) !Batch {
    if (keep == 0 or input.len == 0) {
        const none: []const usize = &.{};
        return gatherRows(allocator, input, none);
    }
    if (keep >= input.len or keys.len == 0) return sortBatch(allocator, input, keys);
    for (keys) |ob| _ = try input.lookup(ob.column);
    const ctx = SortCtx{ .batch = input, .keys = keys };
    const heap = try allocator.alloc(usize, keep);
    defer allocator.free(heap);
    var n: usize = 0;
    var row: usize = 0;
    while (row < input.len) : (row += 1) {
        if ((row & 8191) == 0) try pollCancel();
        if (n < keep) {
            heap[n] = row;
            n += 1;
            siftUpWorst(ctx, heap[0..n], n - 1);
        } else if (ctx.lessThan(row, heap[0])) {
            heap[0] = row;
            siftDownWorst(ctx, heap[0..n], 0);
        }
    }
    try sortChecked(heap[0..n], ctx);
    return gatherRows(allocator, input, heap[0..n]);
}

fn siftUpWorst(ctx: SortCtx, heap: []usize, start: usize) void {
    var i = start;
    while (i > 0) {
        const parent = (i - 1) / 2;
        if (!ctx.lessThan(heap[parent], heap[i])) break;
        std.mem.swap(usize, &heap[parent], &heap[i]);
        i = parent;
    }
}

fn siftDownWorst(ctx: SortCtx, heap: []usize, start: usize) void {
    var i = start;
    while (true) {
        var worst = i;
        const left = i * 2 + 1;
        const right = left + 1;
        if (left < heap.len and ctx.lessThan(heap[worst], heap[left])) worst = left;
        if (right < heap.len and ctx.lessThan(heap[worst], heap[right])) worst = right;
        if (worst == i) break;
        std.mem.swap(usize, &heap[worst], &heap[i]);
        i = worst;
    }
}

fn sortBatch(allocator: std.mem.Allocator, input: Batch, keys: []const sql.OrderBy) !Batch {
    if (input.len <= 1 or keys.len == 0) return input;
    for (keys) |ob| {
        _ = try input.lookup(ob.column);
    }
    const idx = try allocator.alloc(usize, input.len);
    for (idx, 0..) |*slot, i| slot.* = i;
    try sortChecked(idx, SortCtx{ .batch = input, .keys = keys });
    return gatherRows(allocator, input, idx);
}

fn sortChecked(idx: []usize, ctx: SortCtx) !void {
    const chunk: usize = 1 << 18;
    if (idx.len <= chunk) {
        std.mem.sort(usize, idx, ctx, SortCtx.lessThan);
        try checkCancel();
        return;
    }
    var off: usize = 0;
    while (off < idx.len) {
        try checkCancel();
        const n = @min(chunk, idx.len - off);
        std.mem.sort(usize, idx[off..][0..n], ctx, SortCtx.lessThan);
        off += n;
    }
    const scratch = try std.heap.page_allocator.alloc(usize, idx.len);
    defer std.heap.page_allocator.free(scratch);
    var width = chunk;
    var from_idx = true;
    while (width < idx.len) {
        try checkCancel();
        const src = if (from_idx) idx else scratch;
        const dst = if (from_idx) scratch else idx;
        var i: usize = 0;
        while (i < idx.len) {
            try pollCancel();
            const a1 = @min(i + width, idx.len);
            const b1 = @min(a1 + width, idx.len);
            try mergeSortedIdx(dst[i..b1], src[i..a1], src[a1..b1], ctx);
            i = b1;
        }
        width *= 2;
        from_idx = !from_idx;
    }
    if (!from_idx) @memcpy(idx, scratch);
}

fn mergeSortedIdx(dst: []usize, left: []const usize, right: []const usize, ctx: SortCtx) !void {
    var i: usize = 0;
    var j: usize = 0;
    var o: usize = 0;
    while (i < left.len and j < right.len) {
        if (o & 16383 == 0) try pollCancel();
        if (SortCtx.lessThan(ctx, right[j], left[i])) {
            dst[o] = right[j];
            j += 1;
        } else {
            dst[o] = left[i];
            i += 1;
        }
        o += 1;
    }
    if (i < left.len) @memcpy(dst[o..][0 .. left.len - i], left[i..]);
    if (j < right.len) @memcpy(dst[o..][0 .. right.len - j], right[j..]);
}

fn distinctBatch(allocator: std.mem.Allocator, input: Batch) !Batch {
    if (input.len <= 1) return input;
    const col_idxs = try allocator.alloc(usize, input.columns.len);
    for (col_idxs, 0..) |*slot, i| slot.* = i;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    var keep: std.ArrayList(usize) = .empty;
    var row: usize = 0;
    while (row < input.len) : (row += 1) {
        try pollCancel();
        const key = try encodeKey(allocator, input, row, col_idxs);
        const gop = try seen.getOrPut(allocator, key);
        if (gop.found_existing) {
            allocator.free(key);
        } else {
            try keep.append(allocator, row);
        }
    }
    return gatherRows(allocator, input, keep.items);
}

fn scalarName(s: sql.Scalar) []const u8 {
    if (s.alias) |a| return a;
    return switch (s.kind) {
        .abs => "abs",
        .round => "round",
        .cast => "cast",
        .coalesce => "coalesce",
        .lower => "lower",
        .upper => "upper",
        .length => "length",
        .trim => "trim",
        .ltrim => "ltrim",
        .rtrim => "rtrim",
        .replace => "replace",
        .substr => "substr",
        .concat => "concat",
        .date_trunc => "date_trunc",
        .extract => "extract",
        .year => "year",
        .month => "month",
        .day => "day",
        .hour => "hour",
        .minute => "minute",
        .second => "second",
        .left => "left",
        .right => "right",
        .starts_with => "starts_with",
        .ends_with => "ends_with",
        .contains => "contains",
        .position => "strpos",
        .ceil => "ceil",
        .floor => "floor",
        .sign => "sign",
        .greatest => "greatest",
        .least => "least",
    };
}

fn evalScalar(allocator: std.mem.Allocator, input: Batch, s: sql.Scalar) !Column {
    const src_i = try input.lookup(s.arg);
    const src = input.columns[src_i];
    const name = scalarName(s);
    return switch (s.kind) {
        .abs => evalAbs(allocator, src, name),
        .round => evalRound(allocator, src, name),
        .cast => evalCast(allocator, src, s.cast_type orelse return error.InvalidSyntax, name),
        .coalesce => evalCoalesce(allocator, input, s),
        .lower, .upper, .length, .trim, .ltrim, .rtrim, .replace, .substr, .concat, .date_trunc, .extract, .year, .month, .day, .hour, .minute, .second, .left, .right, .starts_with, .ends_with, .contains, .position, .ceil, .floor, .sign, .greatest, .least => error.UnsupportedSql,
    };
}

fn absI64(v: i64) !i64 {
    if (v == std.math.minInt(i64)) return error.Overflow;
    if (v >= 0) return v;
    return -v;
}

fn evalAbs(allocator: std.mem.Allocator, src: Column, name: []const u8) !Column {
    var dst: Column = .{
        .name = name,
        .data_type = src.data_type,
        .len = src.len,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    switch (src.data_type) {
        .int32 => {
            dst.i32s = try allocator.alloc(i32, src.len);
            for (src.i32s, 0..) |v, i| {
                const wide: i64 = v;
                dst.i32s[i] = @intCast(if (wide < 0) -wide else wide);
            }
        },
        .int64 => {
            dst.i64s = try allocator.alloc(i64, src.len);
            for (src.i64s, 0..) |v, i| dst.i64s[i] = try absI64(v);
        },
        .float32 => {
            dst.f32s = try allocator.alloc(f32, src.len);
            for (src.f32s, 0..) |v, i| dst.f32s[i] = @abs(v);
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, src.len);
            for (src.f64s, 0..) |v, i| dst.f64s[i] = @abs(v);
        },
        .decimal128 => {
            dst.i128s = try allocator.alloc(i128, src.len);
            for (src.i128s, 0..) |v, i| dst.i128s[i] = if (v < 0) -v else v;
        },
        else => return error.TypeMismatch,
    }
    dst.valid = try dupeValid(allocator, src);
    return dst;
}

fn evalRound(allocator: std.mem.Allocator, src: Column, name: []const u8) !Column {
    var dst: Column = .{
        .name = name,
        .data_type = src.data_type,
        .len = src.len,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    switch (src.data_type) {
        .int32 => dst.i32s = src.i32s,
        .int64 => dst.i64s = src.i64s,
        .float32 => {
            dst.f32s = try allocator.alloc(f32, src.len);
            for (src.f32s, 0..) |v, i| dst.f32s[i] = @round(v);
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, src.len);
            for (src.f64s, 0..) |v, i| dst.f64s[i] = @round(v);
        },
        else => return error.TypeMismatch,
    }
    dst.valid = try dupeValid(allocator, src);
    return dst;
}

fn evalCoalesce(allocator: std.mem.Allocator, input: Batch, s: sql.Scalar) !Column {
    const src_i = try input.lookup(s.arg);
    const src = input.columns[src_i];
    const other: ?Column = if (s.coalesce_col) |n| input.columns[try input.lookup(n)] else null;
    if (other) |o| {
        if (o.data_type != src.data_type) return error.TypeMismatch;
    }
    const name = scalarName(s);
    const n = src.len;
    var dst: Column = .{
        .name = name,
        .data_type = src.data_type,
        .len = n,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    try allocTyped(allocator, &dst, n);

    const picks = try allocator.alloc(CoalescePick, n);
    var any_null = false;
    var i: usize = 0;
    while (i < n) : (i += 1) {
        if (src.isValid(i)) {
            picks[i] = .src;
        } else if (other) |o| {
            if (o.isValid(i)) {
                picks[i] = .other;
            } else if (s.coalesce_lit != null) {
                picks[i] = .lit;
            } else {
                picks[i] = .none;
                any_null = true;
            }
        } else if (s.coalesce_lit != null) {
            picks[i] = .lit;
        } else {
            picks[i] = .none;
            any_null = true;
        }
    }

    if (src.data_type == .utf8) {
        dst.utf8 = try coalesceUtf8(allocator, src, other, s.coalesce_lit, picks);
    } else {
        i = 0;
        while (i < n) : (i += 1) {
            switch (picks[i]) {
                .src => copyTypedCell(&dst, i, src, i),
                .other => copyTypedCell(&dst, i, other.?, i),
                .lit => try writeLitCell(&dst, i, s.coalesce_lit.?),
                .none => {},
            }
        }
    }
    if (any_null) {
        const valid = try allocator.alloc(u8, n);
        for (picks, valid) |p, *v| v.* = if (p == .none) 0 else 1;
        dst.valid = valid;
    }
    return dst;
}

fn evalCast(allocator: std.mem.Allocator, src: Column, to: sql.CastType, name: []const u8) !Column {
    const n = src.len;
    var dst: Column = .{
        .name = name,
        .data_type = switch (to) {
            .int64 => .int64,
            .float64 => .float64,
            .boolean => .boolean,
            .utf8 => .utf8,
        },
        .len = n,
    };
    switch (to) {
        .int64 => {
            dst.i64s = try allocator.alloc(i64, n);
            if (n > 0) @memset(dst.i64s, 0);
            var i: usize = 0;
            while (i < n) : (i += 1) {
                if (src.isNull(i)) continue;
                dst.i64s[i] = try cellAsI64(src, i);
            }
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, n);
            if (n > 0) @memset(dst.f64s, 0);
            var i: usize = 0;
            while (i < n) : (i += 1) {
                if (src.isNull(i)) continue;
                dst.f64s[i] = try cellAsF64(src, i);
            }
        },
        .boolean => {
            dst.bools = try allocator.alloc(u8, n);
            if (n > 0) @memset(dst.bools, 0);
            var i: usize = 0;
            while (i < n) : (i += 1) {
                if (src.isNull(i)) continue;
                dst.bools[i] = if (try cellAsI64(src, i) != 0) 1 else 0;
            }
        },
        .utf8 => dst.utf8 = try cellsAsUtf8(allocator, src),
    }
    dst.valid = try dupeValid(allocator, src);
    return dst;
}

fn cellAsI64(col: Column, row: usize) !i64 {
    return switch (col.data_type) {
        .boolean => @as(i64, col.bools[row]),
        .int32 => col.i32s[row],
        .int64, .timestamp, .timestamptz => col.i64s[row],
        .float32 => try i64FromRound(col.f32s[row]),
        .float64 => try i64FromRound(col.f64s[row]),
        .utf8 => std.fmt.parseInt(i64, col.strAt(row), 10) catch error.TypeMismatch,
        .decimal128 => std.math.cast(i64, @divTrunc(col.i128s[row], pow10i128(col.decimal_scale))) orelse return error.Overflow,
        .uuid => error.TypeMismatch,
    };
}

fn cellAsF64(col: Column, row: usize) !f64 {
    return switch (col.data_type) {
        .boolean => @floatFromInt(col.bools[row]),
        .int32 => @floatFromInt(col.i32s[row]),
        .int64, .timestamp, .timestamptz => @floatFromInt(col.i64s[row]),
        .float32 => col.f32s[row],
        .float64 => col.f64s[row],
        .utf8 => std.fmt.parseFloat(f64, col.strAt(row)) catch error.TypeMismatch,
        .decimal128 => @as(f64, @floatFromInt(col.i128s[row])) / @as(f64, @floatFromInt(pow10i128(col.decimal_scale))),
        .uuid => error.TypeMismatch,
    };
}

fn cellsAsUtf8(allocator: std.mem.Allocator, src: Column) !batch_mod.Utf8 {
    if (src.data_type == .utf8) return src.utf8;
    var nbytes: usize = 0;
    var row: usize = 0;
    var tmp: [80]u8 = undefined;
    while (row < src.len) : (row += 1) {
        nbytes += (try formatCell(src, row, &tmp)).len;
    }
    const bytes = try allocator.alloc(u8, nbytes);
    const offsets = try allocator.alloc(u32, src.len + 1);
    var off: u32 = 0;
    row = 0;
    while (row < src.len) : (row += 1) {
        offsets[row] = off;
        const s = try formatCell(src, row, &tmp);
        if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
        off += @intCast(s.len);
    }
    offsets[src.len] = off;
    return .{ .offsets = offsets, .bytes = bytes };
}

fn formatCell(col: Column, row: usize, buf: []u8) ![]const u8 {
    return switch (col.data_type) {
        .boolean => if (col.bools[row] != 0) "true" else "false",
        .int32 => std.fmt.bufPrint(buf, "{d}", .{col.i32s[row]}),
        .int64, .timestamp, .timestamptz => std.fmt.bufPrint(buf, "{d}", .{col.i64s[row]}),
        .float32 => std.fmt.bufPrint(buf, "{d}", .{col.f32s[row]}),
        .float64 => std.fmt.bufPrint(buf, "{d}", .{col.f64s[row]}),
        .utf8 => col.strAt(row),
        .uuid => formatUuid(col.uuids[row], buf),
        .decimal128 => formatDecimal(col.i128s[row], col.decimal_scale, buf),
    };
}

fn formatUuid(id: [16]u8, buf: []u8) ![]const u8 {
    const hex = std.fmt.bytesToHex(&id, .lower);
    return std.fmt.bufPrint(buf, "{s}-{s}-{s}-{s}-{s}", .{
        hex[0..8], hex[8..12], hex[12..16], hex[16..20], hex[20..32],
    });
}

fn formatDecimal(unscaled: i128, scale: i32, buf: []u8) ![]const u8 {
    if (scale <= 0) return std.fmt.bufPrint(buf, "{d}", .{unscaled});
    var digits_buf: [64]u8 = undefined;
    const digits = try std.fmt.bufPrint(&digits_buf, "{d}", .{unscaled});
    const neg = digits[0] == '-';
    const body = if (neg) digits[1..] else digits;
    const scale_usz: usize = @intCast(scale);
    var o: usize = 0;
    if (neg) {
        buf[o] = '-';
        o += 1;
    }
    if (body.len <= scale_usz) {
        buf[o] = '0';
        o += 1;
        buf[o] = '.';
        o += 1;
        var z: usize = 0;
        while (z < scale_usz - body.len) : (z += 1) {
            buf[o] = '0';
            o += 1;
        }
        @memcpy(buf[o..][0..body.len], body);
        o += body.len;
        return buf[0..o];
    }
    const split = body.len - scale_usz;
    @memcpy(buf[o..][0..split], body[0..split]);
    o += split;
    buf[o] = '.';
    o += 1;
    @memcpy(buf[o..][0..scale_usz], body[split..]);
    o += scale_usz;
    return buf[0..o];
}

fn takeRange(allocator: std.mem.Allocator, input: Batch, offset: u64, limit: ?u64) !Batch {
    const start: usize = @intCast(@min(offset, @as(u64, @intCast(input.len))));
    const remaining = input.len - start;
    const n: usize = if (limit) |lim| @intCast(@min(lim, @as(u64, @intCast(remaining)))) else remaining;
    if (start == 0 and n == input.len) return input;
    const idx = try allocator.alloc(usize, n);
    for (idx, 0..) |*slot, i| slot.* = start + i;
    return gatherRows(allocator, input, idx);
}

fn gatherRows(allocator: std.mem.Allocator, input: Batch, idx: []const usize) !Batch {
    const columns = try allocator.alloc(Column, input.columns.len);
    for (input.columns, 0..) |src, ci| {
        columns[ci] = try gatherColumn(allocator, src, idx);
    }
    return .{ .columns = columns, .len = idx.len };
}

fn gatherRowsMaybe(allocator: std.mem.Allocator, input: Batch, refs: []const JoinRef) !Batch {
    const columns = try allocator.alloc(Column, input.columns.len);
    for (input.columns, 0..) |src, ci| {
        columns[ci] = try gatherColumnMaybe(allocator, src, refs);
    }
    return .{ .columns = columns, .len = refs.len };
}

fn gatherColumnMaybe(allocator: std.mem.Allocator, src: Column, refs: []const JoinRef) !Column {
    var dst: Column = .{
        .name = src.name,
        .data_type = src.data_type,
        .len = refs.len,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    switch (src.data_type) {
        .boolean => {
            dst.bools = try allocator.alloc(u8, refs.len);
            for (refs, 0..) |ref, i| dst.bools[i] = if (ref.present) src.bools[ref.idx] else 0;
        },
        .int32 => {
            dst.i32s = try allocator.alloc(i32, refs.len);
            for (refs, 0..) |ref, i| dst.i32s[i] = if (ref.present) src.i32s[ref.idx] else 0;
        },
        .int64, .timestamp, .timestamptz => {
            dst.i64s = try allocator.alloc(i64, refs.len);
            for (refs, 0..) |ref, i| dst.i64s[i] = if (ref.present) src.i64s[ref.idx] else 0;
        },
        .float32 => {
            dst.f32s = try allocator.alloc(f32, refs.len);
            for (refs, 0..) |ref, i| dst.f32s[i] = if (ref.present) src.f32s[ref.idx] else 0;
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, refs.len);
            for (refs, 0..) |ref, i| dst.f64s[i] = if (ref.present) src.f64s[ref.idx] else 0;
        },
        .utf8 => {
            var nbytes: usize = 0;
            for (refs) |ref| {
                if (ref.present) nbytes += src.strAt(ref.idx).len;
            }
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, refs.len + 1);
            var off: u32 = 0;
            for (refs, 0..) |ref, i| {
                offsets[i] = off;
                if (ref.present) {
                    const s = src.strAt(ref.idx);
                    if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
                    off += @intCast(s.len);
                }
            }
            offsets[refs.len] = off;
            dst.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
        .uuid => {
            dst.uuids = try allocator.alloc([16]u8, refs.len);
            for (refs, 0..) |ref, i| {
                dst.uuids[i] = if (ref.present) src.uuids[ref.idx] else [_]u8{0} ** 16;
            }
        },
        .decimal128 => {
            dst.i128s = try allocator.alloc(i128, refs.len);
            for (refs, 0..) |ref, i| dst.i128s[i] = if (ref.present) src.i128s[ref.idx] else 0;
        },
    }
    dst.valid = try mapValidMaybe(allocator, src, refs);
    return dst;
}

fn gatherColumn(allocator: std.mem.Allocator, src: Column, idx: []const usize) !Column {
    var dst: Column = .{
        .name = src.name,
        .data_type = src.data_type,
        .len = idx.len,
        .decimal_precision = src.decimal_precision,
        .decimal_scale = src.decimal_scale,
        .logical_date = src.logical_date,
    };
    switch (src.data_type) {
        .boolean => {
            dst.bools = try allocator.alloc(u8, idx.len);
            for (idx, 0..) |row, i| dst.bools[i] = src.bools[row];
        },
        .int32 => {
            dst.i32s = try allocator.alloc(i32, idx.len);
            for (idx, 0..) |row, i| dst.i32s[i] = src.i32s[row];
        },
        .int64, .timestamp, .timestamptz => {
            dst.i64s = try allocator.alloc(i64, idx.len);
            for (idx, 0..) |row, i| dst.i64s[i] = src.i64s[row];
        },
        .float32 => {
            dst.f32s = try allocator.alloc(f32, idx.len);
            for (idx, 0..) |row, i| dst.f32s[i] = src.f32s[row];
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, idx.len);
            for (idx, 0..) |row, i| dst.f64s[i] = src.f64s[row];
        },
        .utf8 => {
            var nbytes: usize = 0;
            for (idx) |row| nbytes += src.strAt(row).len;
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, idx.len + 1);
            var off: u32 = 0;
            for (idx, 0..) |row, i| {
                offsets[i] = off;
                const s = src.strAt(row);
                if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
                off += @intCast(s.len);
            }
            offsets[idx.len] = off;
            dst.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
        .uuid => {
            dst.uuids = try allocator.alloc([16]u8, idx.len);
            for (idx, 0..) |row, i| dst.uuids[i] = src.uuids[row];
        },
        .decimal128 => {
            dst.i128s = try allocator.alloc(i128, idx.len);
            for (idx, 0..) |row, i| dst.i128s[i] = src.i128s[row];
        },
    }
    dst.valid = try mapValid(allocator, src, idx);
    return dst;
}

fn icebergType(f: iceberg.SchemaField) !DataType {
    const name = f.type_name;
    if (std.ascii.eqlIgnoreCase(name, "boolean")) return .boolean;
    if (std.ascii.eqlIgnoreCase(name, "int") or std.ascii.eqlIgnoreCase(name, "date")) return .int32;
    if (std.ascii.eqlIgnoreCase(name, "long")) return .int64;
    if (std.ascii.eqlIgnoreCase(name, "float")) return .float32;
    if (std.ascii.eqlIgnoreCase(name, "double")) return .float64;
    if (std.ascii.eqlIgnoreCase(name, "string") or std.ascii.eqlIgnoreCase(name, "binary") or
        std.ascii.eqlIgnoreCase(name, "list")) return .utf8;
    if (std.ascii.eqlIgnoreCase(name, "timestamp") or std.ascii.eqlIgnoreCase(name, "timestamp_ntz")) return .timestamp;
    if (std.ascii.eqlIgnoreCase(name, "timestamptz") or std.ascii.eqlIgnoreCase(name, "timestamp_tz")) return .timestamptz;
    if (std.ascii.eqlIgnoreCase(name, "uuid")) return .uuid;
    if (std.ascii.eqlIgnoreCase(name, "decimal")) return .decimal128;
    return error.UnsupportedType;
}

fn emptyFromSchema(allocator: std.mem.Allocator, fields: []const iceberg.SchemaField) !Batch {
    const columns = try allocator.alloc(Column, fields.len);
    for (fields, 0..) |f, i| {
        const dt = try icebergType(f);
        var col: Column = .{
            .name = f.name,
            .data_type = dt,
            .len = 0,
            .decimal_precision = f.decimal_precision,
            .decimal_scale = f.decimal_scale,
        };
        if (dt == .utf8) {
            col.utf8.offsets = try allocator.alloc(u32, 1);
            col.utf8.offsets[0] = 0;
        }
        columns[i] = col;
    }
    return .{ .columns = columns, .len = 0 };
}

fn concatBatches(allocator: std.mem.Allocator, parts: []const Batch) !Batch {
    const n_cols = parts[0].columns.len;
    var total: usize = 0;
    for (parts) |p| {
        if (p.columns.len != n_cols) return error.SchemaMismatch;
        for (p.columns, parts[0].columns) |col, tmpl| {
            if (col.data_type != tmpl.data_type) return error.SchemaMismatch;
        }
        total += p.len;
    }
    const columns = try allocator.alloc(Column, n_cols);
    for (parts[0].columns, 0..) |template, ci| {
        columns[ci] = try concatColumn(allocator, parts, ci, template, total);
    }
    return .{ .columns = columns, .len = total };
}

fn concatColumn(allocator: std.mem.Allocator, parts: []const Batch, ci: usize, template: Column, total: usize) !Column {
    var dst: Column = .{
        .name = try allocator.dupe(u8, template.name),
        .data_type = template.data_type,
        .len = total,
        .decimal_precision = template.decimal_precision,
        .decimal_scale = template.decimal_scale,
        .logical_date = template.logical_date,
    };
    switch (template.data_type) {
        .boolean => {
            dst.bools = try allocator.alloc(u8, total);
            var o: usize = 0;
            for (parts) |p| {
                @memcpy(dst.bools[o..][0..p.len], p.columns[ci].bools[0..p.len]);
                o += p.len;
            }
        },
        .int32 => {
            dst.i32s = try allocator.alloc(i32, total);
            var o: usize = 0;
            for (parts) |p| {
                @memcpy(dst.i32s[o..][0..p.len], p.columns[ci].i32s[0..p.len]);
                o += p.len;
            }
        },
        .int64, .timestamp, .timestamptz => {
            dst.i64s = try allocator.alloc(i64, total);
            var o: usize = 0;
            for (parts) |p| {
                @memcpy(dst.i64s[o..][0..p.len], p.columns[ci].i64s[0..p.len]);
                o += p.len;
            }
        },
        .float32 => {
            dst.f32s = try allocator.alloc(f32, total);
            var o: usize = 0;
            for (parts) |p| {
                @memcpy(dst.f32s[o..][0..p.len], p.columns[ci].f32s[0..p.len]);
                o += p.len;
            }
        },
        .float64 => {
            dst.f64s = try allocator.alloc(f64, total);
            var o: usize = 0;
            for (parts) |p| {
                @memcpy(dst.f64s[o..][0..p.len], p.columns[ci].f64s[0..p.len]);
                o += p.len;
            }
        },
        .utf8 => {
            var nbytes: usize = 0;
            for (parts) |p| nbytes += p.columns[ci].utf8.bytes.len;
            const bytes = try allocator.alloc(u8, nbytes);
            const offsets = try allocator.alloc(u32, total + 1);
            var off: u32 = 0;
            var row: usize = 0;
            for (parts) |p| {
                const src = p.columns[ci];
                var r: usize = 0;
                while (r < p.len) : (r += 1) {
                    offsets[row] = off;
                    const s = src.strAt(r);
                    if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
                    off += @intCast(s.len);
                    row += 1;
                }
            }
            offsets[total] = off;
            dst.utf8 = .{ .offsets = offsets, .bytes = bytes };
        },
        .uuid => {
            dst.uuids = try allocator.alloc([16]u8, total);
            var o: usize = 0;
            for (parts) |p| {
                @memcpy(dst.uuids[o..][0..p.len], p.columns[ci].uuids[0..p.len]);
                o += p.len;
            }
        },
        .decimal128 => {
            dst.i128s = try allocator.alloc(i128, total);
            var o: usize = 0;
            for (parts) |p| {
                @memcpy(dst.i128s[o..][0..p.len], p.columns[ci].i128s[0..p.len]);
                o += p.len;
            }
        },
    }
    dst.valid = try concatValid(allocator, parts, ci, total);
    return dst;
}

fn copyArrowValid(allocator: std.mem.Allocator, bitmap: ?[*]const u8, n: usize) ![]u8 {
    if (n == 0) return &.{};
    const p = bitmap orelse return &.{};
    const out = try allocator.alloc(u8, n);
    var any_null = false;
    var i: usize = 0;
    while (i < n) : (i += 1) {
        const bit: u8 = (p[i >> 3] >> @intCast(i & 7)) & 1;
        out[i] = bit;
        if (bit == 0) any_null = true;
    }
    if (!any_null) {
        allocator.free(out);
        return &.{};
    }
    return out;
}

fn dupeValid(allocator: std.mem.Allocator, src: Column) ![]u8 {
    if (src.valid.len == 0) return &.{};
    return allocator.dupe(u8, src.valid);
}

fn mapValid(allocator: std.mem.Allocator, src: Column, idx: []const usize) ![]u8 {
    if (src.valid.len == 0) return &.{};
    const out = try allocator.alloc(u8, idx.len);
    var any_null = false;
    for (idx, 0..) |row, i| {
        out[i] = src.valid[row];
        if (out[i] == 0) any_null = true;
    }
    if (!any_null) {
        allocator.free(out);
        return &.{};
    }
    return out;
}

fn mapValidMaybe(allocator: std.mem.Allocator, src: Column, refs: []const JoinRef) ![]u8 {
    var any_null = false;
    for (refs) |ref| {
        if (!ref.present or src.isNull(ref.idx)) {
            any_null = true;
            break;
        }
    }
    if (!any_null) return &.{};
    const out = try allocator.alloc(u8, refs.len);
    for (refs, 0..) |ref, i| {
        out[i] = if (!ref.present) 0 else if (src.valid.len == 0) 1 else src.valid[ref.idx];
    }
    return out;
}

fn compactValid(allocator: std.mem.Allocator, src: Column, keep: []const bool, n_keep: usize) ![]u8 {
    if (src.valid.len == 0) return &.{};
    const out = try allocator.alloc(u8, n_keep);
    var o: usize = 0;
    var any_null = false;
    for (keep, 0..) |k, i| {
        if (!k) continue;
        out[o] = src.valid[i];
        if (out[o] == 0) any_null = true;
        o += 1;
    }
    if (!any_null) {
        allocator.free(out);
        return &.{};
    }
    return out;
}

fn concatValid(allocator: std.mem.Allocator, parts: []const Batch, ci: usize, total: usize) ![]u8 {
    var need = false;
    for (parts) |p| {
        if (p.columns[ci].valid.len > 0) {
            need = true;
            break;
        }
    }
    if (!need) return &.{};
    const out = try allocator.alloc(u8, total);
    @memset(out, 1);
    var o: usize = 0;
    var any_null = false;
    for (parts) |p| {
        const src = p.columns[ci];
        if (src.valid.len > 0) {
            @memcpy(out[o..][0..p.len], src.valid[0..p.len]);
            for (src.valid[0..p.len]) |v| {
                if (v == 0) any_null = true;
            }
        }
        o += p.len;
    }
    if (!any_null) {
        allocator.free(out);
        return &.{};
    }
    return out;
}

fn markNull(col: *Column, row: usize, allocator: std.mem.Allocator) !void {
    if (col.valid.len == 0) {
        col.valid = try allocator.alloc(u8, col.len);
        @memset(col.valid, 1);
    }
    col.valid[row] = 0;
}

fn allocTyped(allocator: std.mem.Allocator, col: *Column, n: usize) !void {
    switch (col.data_type) {
        .boolean => {
            col.bools = try allocator.alloc(u8, n);
            if (n > 0) @memset(col.bools, 0);
        },
        .int32 => {
            col.i32s = try allocator.alloc(i32, n);
            if (n > 0) @memset(col.i32s, 0);
        },
        .int64, .timestamp, .timestamptz => {
            col.i64s = try allocator.alloc(i64, n);
            if (n > 0) @memset(col.i64s, 0);
        },
        .float32 => {
            col.f32s = try allocator.alloc(f32, n);
            if (n > 0) @memset(col.f32s, 0);
        },
        .float64 => {
            col.f64s = try allocator.alloc(f64, n);
            if (n > 0) @memset(col.f64s, 0);
        },
        .utf8 => {},
        .uuid => {
            col.uuids = try allocator.alloc([16]u8, n);
            if (n > 0) @memset(std.mem.sliceAsBytes(col.uuids), 0);
        },
        .decimal128 => {
            col.i128s = try allocator.alloc(i128, n);
            if (n > 0) @memset(col.i128s, 0);
        },
    }
}

fn copyTypedCell(dst: *Column, di: usize, src: Column, si: usize) void {
    switch (src.data_type) {
        .boolean => dst.bools[di] = src.bools[si],
        .int32 => dst.i32s[di] = src.i32s[si],
        .int64, .timestamp, .timestamptz => dst.i64s[di] = src.i64s[si],
        .float32 => dst.f32s[di] = src.f32s[si],
        .float64 => dst.f64s[di] = src.f64s[si],
        .utf8 => {},
        .uuid => dst.uuids[di] = src.uuids[si],
        .decimal128 => dst.i128s[di] = src.i128s[si],
    }
}

fn writeLitCell(dst: *Column, row: usize, lit: sql.Literal) !void {
    switch (dst.data_type) {
        .int32 => {
            const n: i64 = switch (lit) {
                .int => |v| v,
                .float => |v| try i64FromFloat(v),
                .string, .null => return error.TypeMismatch,
            };
            dst.i32s[row] = std.math.cast(i32, n) orelse return error.Overflow;
        },
        .int64, .timestamp, .timestamptz => dst.i64s[row] = switch (lit) {
            .int => |v| v,
            .float => |v| try i64FromFloat(v),
            .string, .null => return error.TypeMismatch,
        },
        .float32 => dst.f32s[row] = switch (lit) {
            .int => |v| @floatFromInt(v),
            .float => |v| @floatCast(v),
            .string, .null => return error.TypeMismatch,
        },
        .float64 => dst.f64s[row] = switch (lit) {
            .int => |v| @floatFromInt(v),
            .float => |v| v,
            .string, .null => return error.TypeMismatch,
        },
        else => return error.TypeMismatch,
    }
}

const CoalescePick = enum { src, other, lit, none };

fn coalesceUtf8(
    allocator: std.mem.Allocator,
    src: Column,
    other: ?Column,
    lit: ?sql.Literal,
    picks: []const CoalescePick,
) !batch_mod.Utf8 {
    const lit_s: []const u8 = if (lit) |l| switch (l) {
        .string => |s| s,
        .null => "",
        else => return error.TypeMismatch,
    } else "";
    var nbytes: usize = 0;
    for (picks, 0..) |p, i| {
        nbytes += switch (p) {
            .src => src.strAt(i).len,
            .other => other.?.strAt(i).len,
            .lit => lit_s.len,
            .none => 0,
        };
    }
    const bytes = try allocator.alloc(u8, nbytes);
    const offsets = try allocator.alloc(u32, picks.len + 1);
    var off: u32 = 0;
    for (picks, 0..) |p, i| {
        offsets[i] = off;
        const s = switch (p) {
            .src => src.strAt(i),
            .other => other.?.strAt(i),
            .lit => lit_s,
            .none => "",
        };
        if (s.len > 0) @memcpy(bytes[off..][0..s.len], s);
        off += @intCast(s.len);
    }
    offsets[picks.len] = off;
    return .{ .offsets = offsets, .bytes = bytes };
}
