# DataSet Write Allocations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove short-lived index slot buffers and repeat compression across same-segment growth retries.

**Architecture:** Validate index slot fields before mutating the mapped destination. Separate single-record payload preparation from its capacity check and write, leaving rollover in `DataSegmentSet`.

**Tech Stack:** Rust 2021, Cargo, mmap, zstd/deflate.

**Spec:** [DataSet 写入分配与扩容重试优化](../specs/2026-12-10-dataset-write-allocations-design.md)

## Global Constraints

- 不改公开 API、磁盘格式、段扩容倍增策略或 payload → index 发布顺序。
- Keep existing error precedence and segment lifecycle. Run Rust FS tests with `--test-threads=1`. Do not commit until requested.

## Review Focus

- An invalid offset or custom length leaves the original index slot and counts unchanged.
- Appending a filler with explicit custom bytes still validates length and persists zeros.
- A real overwrite without custom bytes leaves the region untouched, while filler → real without explicit bytes clears it.
- Maximum segment capacity and non-capacity failures retain their old classification; failed growth does not publish the new record.
- Pending block is sealed before the oversized record path, and persisted records still round-trip after remap/reopen.

### Task 1: Write index slots directly

**Files:** `src/index/segment.rs` (including its tests).

- [ ] Before implementation, pin real/filler slot bytes against existing `IndexEntry::to_bytes_for_disk`, custom and padding with a 3-byte custom region, and failed overwrite preserving the complete slot. A characterization test should pass on baseline.
- [ ] Extract shared `IndexEntry` validation/encoding of the fixed prefix (stack, 16 bytes). Reuse it from `to_bytes_for_disk` to preserve encoding compatibility. In `append_entry_with_index_data` and `overwrite_entry_with_index_data`, validate before copying the prepared prefix, then fill/copy/preserve the custom region, and zero padding. Keep existing length/offset validation priority and metadata order. Do not change sparse raw-slot insertion or prepared in-place index-data update.
- [ ] Run `cargo test --lib index:: -- --test-threads=1` and report relevant test counts and exit status.

### Task 2: Reuse oversized payload across same-segment capacity growth

**Files:** `src/segment/data.rs` (including its tests).

- [ ] Add focused tests covering deterministic incompressible data larger than 256 KiB from an initial segment small enough to need multiple doublings, `SegmentFull` at max, and persisted read-back; add a test-only way to assert one compression if it can be scoped to the fixture or segment, with no Release-path overhead.
- [ ] Factor an owned prepared single-record payload with raw logical/stored lengths and compressed length metadata. Keep `append_record` non-expanding; for `append_record_expanding`, classify record once, seal pending first, prepare once, then use existing `ensure_data_capacity` to grow before writing. Preserve ordinary-record path and all error classes; never transfer the compressed payload across rollover.
- [ ] Run `cargo test --lib segment:: -- --test-threads=1`; verify the existing `test_append_default_geometry_accepts_700kib_incompressible_record` and `test_ensure_data_capacity_propagates_io_errors` pass.

### Task 3: Reconcile and measure

- [ ] Review both diffs against existing behavior, then run `cargo test -- --test-threads=1`, `cargo fmt -- --check`, `cargo clippy -- -D warnings`, and `git diff --check`.
- [ ] Run repeatable identical Release workloads on baseline and final: small forward writes with 0 and 64 B custom index regions; real overwrites; incompressible records over `BLOCK_MAX_SIZE` with small versus already-large initial data segment. Alternate versions and report medians and sample variation.
- [ ] Update `design.md`, `docs/design/{time-index,data-segment}.md`, `plan.md` and the appropriate `docs/plan` checklist. Leave changes uncommitted.

Execution results, including a follow-up benchmark with pre-created segments: [repository checklist](../../plan/dataset-write-allocations.md).
