# DataSet Bitmap and Preflight Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate temporary index entries for bitmap queries and temporary slot buffers for write preflight.

**Architecture:** Reuse the existing range scan with a visitor for bitmap fills. Validate index preflight with the existing fixed-prefix encoder instead of serializing a full slot.

**Tech Stack:** Rust 2021, Cargo, mmap.

**Spec:** [DataSet 位图扫描与索引预检](../specs/2026-12-10-dataset-bitmap-and-preflight-design.md).

## Global Constraints

- Baseline `753fe04`; no changes to public API, lock boundaries, disk format, or payload → index publication order.
- Keep `query_exist_with_index_filter` and both continuous-mode preflight sites unchanged in behavior.
- No new dependencies, unsafe production code, or commits. Run filesystem tests with `--test-threads=1`.

## Review Focus

- A malformed in-range slot is skipped by the legacy bitmap scan, not converted into an error or a scan terminator.
- Filler, retention and segment boundaries leave the output origin unchanged; inverted, overflowing and over-limit ranges retain existing results/errors.
- Failed segment opens and index preflight failures retain existing error precedence.
- Real offset deltas and stride mismatches retain their exact checks; filler preflight still short-circuits.

### Task 1: Allocation-free index preflight

**Scope:** `src/index/{mod,segment}.rs`; no scan changes. Keep `preflight_against_base(&self, entry: &IndexEntry, base_block_offset: u64) -> Result<()>` and existing call sites.

- [ ] Pin successful and rejected preflight inputs against full-slot encoding (zero/nonzero custom width, below-base and over-limit deltas, filler and mismatched stride). Establish RED for discarded serialization via a narrow test hook or allocation evidence, without counting error-string allocations as slot buffers.
- [ ] Reuse the stride check and fixed-prefix encoder, without constructing custom bytes or a slot buffer. Keep full serialization for consumers that actually need the bytes.
- [ ] Run `cargo test --lib index:: -- --test-threads=1` and scoped fmt. Record commands, exits, and results. Parent reviews before Task 2 edits the shared index files.

### Task 2: Stream index entries into the existence bitmap

**Scope:** `src/index/{mod,segment}.rs`, `src/dataset.rs`, focused bitmap tests. Add crate-private `TimeIndex::for_each_entry_in_range(&mut self, start_ts: i64, end_ts: i64, visit: impl FnMut(IndexEntry)) -> Result<()>` and a segment-level visitor; keep public collecting method signatures.

- [ ] Characterize legacy behavior for sparse/cross-segment and filler-heavy continuous queries, retention bitmap origin, range boundaries, and malformed in-range padding followed by a valid slot. Establish evidence of intermediate allocation on the old bitmap path with the controlled Release workload or a narrow test hook.
- [ ] Share the existing per-segment walk with the visitor; use the old segment-key order, preserve open errors, end checks and invalid-slot skip. Use the visitor to fill `query_exist`; preserve bitmap length/origin and skip fillers. Do not route through query iterators.
- [ ] Run `cargo test --lib index:: -- --test-threads=1` and focused bitmap tests, plus scoped fmt. Record commands, exits, and results.

### Task 3: Verify and measure

- [ ] Review both incremental diffs; run `cargo test -- --test-threads=1`, `cargo fmt -- --check`, `cargo clippy -- -D warnings`, and `git diff --check` once on reconciled sources.
- [ ] Compare baseline and optimized versions with identical locked Release harnesses, no journal/background thread. Compare isolated preflight-only and bitmap-only snapshots against `753fe04`, using alternating rounds; validate results and count allocation calls/bytes separately from uninstrumented timing. Include sparse and continuous/filler-heavy bitmap cases and sparse/continuous forward writes with zero and nonzero index-data widths.
- [ ] Record limits and measured evidence in `docs/plan/`; update `design.md`, `plan.md`, and relevant design docs. Leave all changes uncommitted.

Execution and benchmark results: [repository checklist](../../plan/dataset-bitmap-and-preflight.md).
