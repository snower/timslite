# Sparse Index Backfill Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver sparse `write` backfill and preserve existing forward and continuous paths.

**Architecture:** Keep one ordered segment registry; preflight and prepare before mutating source segments. Treat position as a query optimization and timestamp bounds as the fallback.

**Tech Stack:** Rust, mmap, dataset TLV, Cargo.

**Spec:** [Sparse index design](../specs/2026-12-07-sparse-index-backfill-design.md) and [Phase 50 acceptance checklist](../../plan/phase-50-sparse-index-backfill.md).

## Global Constraints

Current branch; no automatic commit. No independent crash recovery. Existing meta defaults to zero reserve when field absent. Continuous layout unchanged. Tests run serially.

## Work and verification owners

- [x] Configuration lane (`src/config.rs`, `src/meta.rs`): builder validation and legacy TLV tests; expose getter, setter and persisted value to dataset. Preserve existing builder/API callers.
- [x] Index lane (`src/index/mod.rs`, `src/index/segment.rs`): tiny-segment tests for reserve, split, preparation errors, prelude and reopen; own timestamp-based cursor validation and actual index bounds. Keep public `TimeIndex` constructors stable; provide internal reserve setter and sparse upsert returning old entry or `None`.
- [x] Integration lane (`src/dataset.rs`, `src/store.rs`, `tests/sparse_index_backfill.rs`): wire persisted config and sparse upsert; exercise latest/append, reopen and live iterators. Cursor relocation is implemented in the shared `TimeIndex` query methods, not in public iterator types.
- [x] Parent: `cargo fmt -- --check`, `cargo clippy -- -D warnings`, `cargo test --quiet -- --test-threads=1`, C ABI `cargo check --all-targets` and serial tests passed. Oracle gate reproduced reverse split cursor omission; regression and recheck passed after global re-seek. Throughput unmeasured; crash behavior remains outside the design guarantee.
