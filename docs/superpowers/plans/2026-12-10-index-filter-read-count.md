# Index-Filtered Point Reads and Range Count Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add four filtered point reads and two index-only range count methods to Rust `DataSet`.

**Architecture:** Use one exact slot lookup and evaluate the borrowed mmap bytes before projecting a record. Count visible entries using the current range cursors without projecting records.

**Tech Stack:** Rust 2021, existing mmap-backed `TimeIndex` and `CompiledIndexFilter`.

**Spec:** [2026-12-10-index-filter-read-count-design.md](../specs/2026-12-10-index-filter-read-count-design.md)

## Global Constraints

- Do not change existing APIs, wrappers, disk format, Queue, Journal, or dependencies.
- Work on the current branch without committing before review.
- Run filesystem tests with `--test-threads=1`.

## Review Focus

- No match, deleted latest, or empty dataset: never search backward, and still reject a filter width mismatch.
- Missing data segment: existence and count still use the index; a matching payload read reports the read error.
- `-1` is exact and retention threshold is inclusive.
- Sparse, continuous, cross-segment, deleted/filler: count only visible hits.
- Wide or reversed interval: no bitmap bound; handle the highest legal timestamp without duplication or overflow.

### Task 1: Implement and validate the read APIs

**Files:** `src/dataset.rs` (facade and inner behavior), `src/index/mod.rs` (exact filtered index lookup), `tests/index_filter_read_count_test.rs` (public contract).

**Interfaces:** The six `DataSet` methods in the spec; internal `TimeIndex::find_entry_with_index_filter(&mut self, timestamp: i64, filter: &CompiledIndexFilter) -> Result<Option<IndexEntry>>`, called after dataset width validation.

- [x] Add tests for the review cases. Assert filtered existence and length equal `true` and `Some(0)` for a matching empty record, filtered latest returns `None` on a miss or deletion, and incompatible width returns `InvalidData` even on empty results. For healthy ranges assert each count equals the corresponding query length; for an unavailable payload assert the index-only results remain available.
- [x] Run `cargo test --test index_filter_read_count_test -- --test-threads=1`; expect missing-method compile errors before implementation.
- [x] Add the index lookup using the existing exact segment selection, `find_entry_index_and_entry_cs` and `matches_index_data_at`, skipping filler before evaluating the predicate. Route matched entries to the same payload/length behavior as unfiltered point reads. Implement the counts with a shared range-clipping helper loop that propagates index errors and never touches data segments.
- [x] Rerun the focused command; expect all tests to pass.
- [x] Run `cargo fmt -- --check`, `cargo clippy -- -D warnings`, and `cargo test -- --test-threads=1`; record exact outcomes and update the Phase 58 checklist. Leave changes uncommitted.
