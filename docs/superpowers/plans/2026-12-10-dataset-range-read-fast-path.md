# DataSet Range Read Fast Path Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Reduce per-entry sparse range scan work without changing scan results or failure behavior.

**Architecture:** Keep range navigation in `TimeIndex` and validate a slot only once per filtered candidate in `IndexSegment`. Retain existing seek logic as the fallback where the cursor cannot prove the next position.

**Tech Stack:** Rust 2021, Cargo, mmap.

**Spec:** [DataSet 范围读取快路径](../specs/2026-12-10-dataset-range-read-fast-path-design.md).

## Global Constraints

- 不改公开 API、磁盘格式、锁边界、可见性、损坏检查和产品错误行为。
- Filesystem tests use `--test-threads=1`; no commits without user authorization.

## Review Focus

- A bound advanced beyond the cursor still seeks to the requested range.
- Reverse at the first slot follows the existing caller/cross-segment behavior, without introducing a rescan; check filtered and unfiltered separately.
- Sparse insertion or removal invalidating a cursor follows the existing path and does not drop eligible entries.
- An out-of-range or filler slot never reaches the predicate; a malformed candidate is still rejected before filtering.
- Continuous query behavior and access-time updates are unchanged.

### Task 1: Sparse cursor advancement

**Files:** `src/index/mod.rs`, embedded tests. Keep the four `next_{filtered_,}query_entry_at_or_{after,before}` signatures.

- [ ] Pin forward/reverse valid sparse cursor behavior, shifted bounds, first/last slot, missing segment, and existing reseek after insertion; include `i64` extremes. Add a test-only bound-search count or equivalently scoped evidence showing repeated seeks on a valid cursor before optimization.
- [ ] Use adjacent indices only when bounds are proven; still decode and check timestamp limits. For reverse scanning, preserve the lower-bound cutoff before full slot decoding unless the candidate is known in range; do not turn pre-existing out-of-range corruption into a new error. Leave continuous mode and ambiguous edge states on the original path.
- [ ] Run `cargo test --lib index:: -- --test-threads=1`.

### Task 2: Borrow custom bytes from a checked slot

**Files:** `src/index/segment.rs`, then filtered cursor call sites in `src/index/mod.rs` after Task 1.

- [ ] Characterize filtered results and error precedence for real, filler, out-of-range and malformed slots (including nonzero alignment padding). Verify predicates run only on eligible real entries.
- [ ] Add an internal `read_entry_and_index_data_at(&mut self, entry_index: usize) -> Result<(IndexEntry, &[u8])>` with one checked mmap slice, using the existing decoder and access-time update. Swap filtered forward/reverse call sites to it; retain ordinary caller semantics and remove any helper only if now unused.
- [ ] Run focused index and dataset tests with `--test-threads=1`.

### Task 3: Review and measure

- [ ] Review both changes, then run `cargo test -- --test-threads=1`, `cargo fmt -- --check`, `cargo clippy -- -D warnings`, and `git diff --check`.
- [ ] Use the same Release benchmark on clean `95939cb` and final code, pre-populate indexes, disable background and journal, and alternate versions. Measure sparse forward/reverse, filtered low/high selectivity, and a continuous control. Validate result counts and record medians and sample variation.
- [ ] Update `design.md`, `plan.md`, relevant design docs and checklist. After reconciling read-path evidence, scope and carry out the write-side follow-up separately: active data segment lookup and sparse overwrite repeated lookup/decode; verify error and rollover semantics before measuring writes.

Execution and benchmark results: [repository checklist](../../plan/dataset-range-read-fast-path.md).
