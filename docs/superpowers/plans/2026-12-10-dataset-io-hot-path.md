# DataSet I/O Hot Path Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Reduce redundant work on Rust DataSet read and write paths.

**Architecture:** Keep validation at the current operation boundaries and share only already-validated work. Keep index guards bound to their mapped segment and mmap payload borrows local to compression.

**Tech Stack:** Rust 2021, Cargo, mmap, existing compression codecs.

**Spec:** [DataSet I/O hot path design](../specs/2026-12-10-dataset-io-hot-path-design.md)

## Global Constraints

- 不改变公开 API、磁盘格式、锁边界、错误优先级或 payload → index 发布顺序。
- No new dependencies or commits. Run filesystem tests with `--test-threads=1`.

## Review Focus

- Empty or expired append must not create an index slot or notify/journal.
- Forward append still journals as append; correction fallback still replaces the old index only after payload publication.
- A failed same-timestamp payload append must leave custom bytes unchanged.
- Filler and missing index slots must remain distinct when preparing an update.
- Timestamp corruption must still be rejected on dataset point reads, including when index data is requested.

Execution results and measured Release comparison: [repository checklist](../../plan/dataset-io-hot-path.md).

### Task 1: Forward append and point reads

**Files:** `src/dataset.rs`; `src/index/{mod,segment}.rs` (point read lookup).

- [ ] Run existing tests for append/retention, journal append, deleted latest and record timestamp mismatch before changes. Pin any uncovered behavior with narrowly scoped regression tests; behavior-preserving tests should pass on baseline.
- [ ] Extract `DataSetInner::write_forward(&mut self, timestamp: i64, data: &[u8], index_data: Option<&[u8]>) -> Result<WriteOutcome>`. Lift common payload append and post-index actions out of the sparse/continuous branch. Call it from `write_with_cache_outcome_inner` and forward `append` after their current validation.
- [ ] At DataSet point-read call sites, rely on `DataSegment::record_at` for record timestamp validation; leave hot/iterator paths alone. Add a visible-only exact index lookup for index-data reads that decodes the slot once and copies custom bytes only for a real entry. Keep separate internal callers that intentionally inspect filler bytes working.
- [ ] Rerun focused append, journal and point-read tests; verify missing/deleted/expired semantics and corruption rejection.

### Task 2: Prepare same-timestamp index updates in one lookup

**Files:** `src/dataset.rs`, `src/index/mod.rs`, `src/index/segment.rs` (same writer as Task 1).

- [ ] Pin missing/filler/real behavior with `test_prepare_index_data_update_distinguishes_filler_and_missing` and assert failed payload append preserves previous custom bytes. Cover correction on a deleted latest timestamp and sealed-block fallback.
- [ ] Use a single exact slot lookup for explicit nonempty custom bytes. Provide the original entry via `IndexDataUpdateGuard::old_entry()` for real slots, and preserve the filler entry for correction fallback. Build the guard within `IndexSegment` from the already-validated slot, borrowing input custom bytes if feasible without enlarging scope. Keep plain/zero-sized custom paths on ordinary lookup, and keep `commit` after payload success. Drop the guard before correction fallback.
- [ ] Rerun the focused tests with `--test-threads=1`; verify no extra index data mutation on error.

### Task 3: Seal without copying the mmap input

**Files:** `src/segment/data.rs` only.

- [ ] Run the existing segment sealing/roundtrip tests before changing code.
- [ ] In `DataSegment::seal_pending_block(&mut self, compress_level: u8) -> Result<()>`, pass a borrowed mmap slice to `compress`; release the borrow before `ensure_data_capacity`. Leave flags, counters and write order unchanged.
- [ ] Rerun focused segment tests; preserve coverage for the case where compressed output requires more capacity than the raw input.

### Task 4: Reconcile and verify

- [ ] Compare the baseline and final tree with one identical Release microbenchmark harness, using repeated samples and medians (forward append; sealing workload; point read). Exclude setup from timing, and report workload/configuration and any material measurement limits.
- [ ] Update `design.md`, `docs/design/dataset-operations.md`, `docs/design/data-segment.md`, `plan.md`, and the relevant `docs/plan` checklist to record the optimization and its verification without changing any documented contracts.
- [ ] Review the final diff and run `cargo test -- --test-threads=1`, `cargo fmt -- --check`, `cargo clippy -- -D warnings`, and `git diff --check`. Report exact results and don't commit.
