# DataSet Write Lookup Reuse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Avoid redundant same-segment registry lookup and sparse overwrite decoding.

**Architecture:** Reuse an occupied data-segment registry entry for the common append route. In sparse exact upsert, reuse one mutable index segment and one validated old slot from lookup through publication, leaving miss and rollover handling where they are.

**Tech Stack:** Rust 2021, Cargo, mmap.

**Spec:** [DataSet 写入定位复用](../specs/2026-12-10-dataset-write-lookup-design.md).

## Global Constraints

- 不修改 API、磁盘布局或锁边界。
- Preserve failure ordering and payload-before-index publication. Keep the integrated read changes. Use `--test-threads=1` for filesystem tests. No commits.

## Review Focus

- Latest closed data segment may fail to open before creation is attempted; preserve this distinction.
- Capacity-selected new segment and actual `SegmentFull` rollover preserve sync/archive/create order.
- Exact sparse no-op `None` remains a no-op, not an index mutation.
- Existing custom bytes are retained for real-to-real `None`, not for filler resurrection; explicit bytes and padding keep their prior representation.
- Malformed slot or invalid replacement cannot be used as a trusted old entry or partially mutate an existing slot.

### Task 1: Reuse opened append segment

**Files:** `src/segment/mod.rs` only. Keep `append_with_archive_sink` and `lazy_open` signatures. Extract a private opener for an occupied `DataSegmentEntry<DS>` from `lazy_open` if useful, then reuse latest occupied entry for normal writes.

- [ ] Pin hot append to one registry lookup with scoped test-only evidence; characterize lazy reopen failure and archive sink ordering (reuse existing tests when applicable).
- [ ] Use `BTreeMap::last_entry` or equivalent occupied entry; isolate segment creation from normal selection without moving sync/archive or changing the lifecycle check. Do not cache a reference across calls, or rewrite the existing post-append `SegmentFull` path.
- [ ] Run `cargo test --lib segment:: -- --test-threads=1`, scoped fmt, report exact evidence.

### Task 2: Reuse validated sparse overwrite location

**Files:** `src/index/{mod,segment}.rs` only. Preserve current filtered scan edits. Keep existing generic `overwrite_entry_with_index_data`; add a segment-local sparse exact replacement API, e.g. `overwrite_sparse_entry_if_present(&mut self, new_entry: &IndexEntry, index_data: Option<&[u8]>) -> Result<Option<IndexEntry>>`.

- [ ] Pin exact overwrite, stable no-op, failure atomicity, corrupt-slot miss, explicit/preserved bytes and filler resurrection. Establish one old-entry decode on found path (scoped test-only evidence or audited reachable call chain).
- [ ] Use a single segment borrow in `upsert_sparse_entry_with_index_data` for lookup and write. Keep old decode reuse constrained to the same operation inside `IndexSegment`, not a generally callable unchecked decoded-entry API. Reuse mutation with the generic overwrite path where practical; preserve error priority and all miss routes.
- [ ] Run `cargo test --lib index:: -- --test-threads=1`, scoped fmt, report exact evidence.

### Task 3: Reconcile and measure

- [ ] Review each lane and the combined diff; run full single-thread Rust tests, fmt, Clippy, and `git diff --check`.
- [ ] On snapshots with identical read sources, compare baseline and final Release forward writes and repeated sparse exact overwrites (with and without custom data as practical) using identical prefill and workloads. Alternate runs, report medians and ranges separately from read results.
- [ ] Update repository design/plan/checklist docs and leave both passes uncommitted.

Execution and benchmark results: [repository checklist](../../plan/dataset-write-lookup.md).
