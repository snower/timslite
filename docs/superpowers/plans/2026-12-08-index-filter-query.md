# Dataset Index Filter Query Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Precompile typed predicates and apply them in all six Rust index-filtered queries.

**Architecture:** Compile documents into an immutable short-circuit tree. Apply it within the time-index cursor over borrowed slot bytes before projecting matching records.

**Tech Stack:** Rust, existing mmap index and query iterators.

**Spec:** [Index filter query specification](../specs/2026-12-08-index-filter-query-design.md).

## Global Constraints

No disk, writes, wrapper, Queue, or Journal changes and no dependencies. Work on the current branch. One reconciled usable pass; preserve the unfiltered query path and do not expose physical entries publicly.

## Review Focus

- A logically dead branch still rejects malformed offsets or operands (compiler tests).
- Exact unsigned 64-bit constants and floating NaN/zero behavior are preserved (compiler tests).
- Slot matching survives cursor invalidation after sparse split and excludes filler (cursor tests).
- Retention does not move the bitmap origin and reverse skip counts matches only (query tests).
- Unmatched candidates and skipped matches must not trigger data-segment reads (query test or instrumentation).

### Task 1 — Compiler lane (`src/index_filter.rs`, `src/lib.rs`)

- [ ] Add unit tests first for all operator/type combinations and validation limits, including `Q == u64::MAX`, NaN comparisons, and an invalid branch after a tautology. Run `cargo test --lib index_filter -- --test-threads=1` and record the red failure.
- [ ] Implement and export the spec's document/value types and opaque program. Implement crate-private `compile`, `validate_size`, and `matches` per spec; use typed checks, immutable shared program, and short circuit. Run the same focused tests green.

### Task 2 — Cursor lane (`src/index/mod.rs`, `src/index/segment.rs`)

- [ ] Add focused index unit tests first for alternating matches, filler/delete, cross-segment forward/reverse, cursor recovery, and exhausted scans. Record the red failure.
- [ ] Keep old entry points. Add `next_filtered_query_entry_at_or_after` and `next_filtered_query_entry_at_or_before` taking `(start_ts: i64, end_ts: i64, cursor: Option<IndexEntryPosition>, filter: &CompiledIndexFilter) -> Result<Option<(IndexEntryPosition, IndexEntry)>>`. Match through the segment-local boolean helper; skip rejected slots locally, and enforce the exclusive bound even when a split invalidates the cursor. No extra lookup or copy. Run focused index tests green.

### Task 3 — Dataset and iterator lane (`src/dataset.rs`, `src/query/`, `tests/dataset_index_filter_test.rs`)

- [ ] Write red tests for all result projections using timestamps 100–103 with alternating matches; include retained bitmap origin, width mismatch for empty ranges, filtered reverse/skip, and proof of no data access for rejected candidates. Include crate-private coverage for the sixth index-entry method.
- [ ] Add `DataSet::compile_index_filter` and the six methods in the architecture. Consume Task 1 and Task 2 interfaces. Put the optional shared filter on `IndexQueryIterator`; count matches in both pending skip directions and instrument query projection attempts in tests (including cache paths). Preserve fast unfiltered paths and test both sparse and continuous layouts. Run focused tests green.

### Task 4 — Reconcile and validate

- [ ] Link design and phase tracking; reconcile source and tests from all lanes. Run `cargo fmt -- --check`, `cargo clippy -- -D warnings`, `cargo test -- --test-threads=1`, and `git diff --check` on the merged work. Gate with Oracle before handoff.
