# Segment Idle Close Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close cold mmap segments independently, even in a continuously active Dataset.

**Architecture:** Segment registries own in-memory clocks and the Open-to-Closed transition. Dataset API activity remains independent; the background executor invokes segment retirement under the Dataset mutex.

**Tech Stack:** Rust 2021, `Instant`, existing mmap registries and dirty flush queue.

**Spec:** [Segment idle-close design](../specs/2026-12-28-segment-idle-close-design.md).

## Global Constraints

- Current branch; no on-disk, Journal, wrapper API, or cache eviction changes.
- Reuse `StoreConfig.idle_timeout` and the existing 60-second executor wake interval; preserve explicit close.
- Background metadata and flush access are not foreground activity. No per-row clock call on batch paths.

## Review Focus

- A failed sync keeps the open registry entry and dirty state.
- A stale flush target cannot clear a dirty reopened segment without syncing it.
- A pending active tail resumes after being closed; historic data/index can reopen independently.
- Pure cache hit or maintenance activity does not give a cold data segment a new deadline.
- An empty or rejected foreground query counts as Dataset activity; iterator progression does not.

### Task 1: Data segments

**Files:** `src/segment/{mod,data}.rs`. **Produces:** `DataSegmentSet::idle_close_expired(now: Instant, timeout: Duration) -> Result<()>`.

- [x] Add targeted tests for selective close, pending append after reopen, and cache/maintenance activity; first establish a failing behavior on current code.
- [x] Add runtime segment clocks at real access boundaries; share one access timestamp across each batch. Close expired open entries without dropping them on sync failure.
- [x] Run `cargo test --locked --lib segment:: -- --test-threads=1`, or equivalent focused filters on the new tests.

### Task 2: Index segments

**Files:** `src/index/{mod,segment}.rs`. **Produces:** `TimeIndex::idle_close_expired(now: Instant, timeout: Duration, data_is_clean: bool) -> Result<()>`; when `data_is_clean` is false, only clean indexes can close.

- [x] Add a selective-close/reopen activity test that covers an index-only scan; first establish failing behavior.
- [x] Track actual foreground lookup and scan at segment boundaries, and implement the reversible registry transition, with no activity from flush/retention.
- [x] Run `cargo test --locked --lib index:: -- --test-threads=1`, or equivalent focused filters on the new tests.

### Task 3: Dataset and executor integration

**Files:** `src/dataset.rs`, `src/bg/mod.rs`, optionally `src/query/` if necessary. **Consumes:** both `idle_close_expired` methods above.

- [x] Add regression cases for Dataset API entry timing and executor closing cold segments of a recently used Dataset; update legacy whole-Dataset assertions only where the contract changes.
- [x] Mark foreground calls under their existing lock; remove inner per-record/activity refreshes. Route idle tick through a single Dataset lock, skipping closed handles, with one monotonic check time per Dataset and no registry lock across sync.
- [x] Verify selective closure, foreground reopen, dirty queue replay, and API timing with focused tests.

### Task 4: Gate

- [x] Inspect the settled diff and confirm docs match behavior. `cargo fmt -- --check`, `cargo clippy --locked --all-targets -- -D warnings`, `cargo test --locked -- --test-threads=1`, and `git diff --check` all passed; 1,295 passed, 0 failed, 2 ignored.
- [x] Review the settled pass for persistence, lock ordering, hot reads, and any uncovered foreground bypass. The final gate found no blocker.

### Follow-up: single atomic access clock per segment

- [x] Use the dataset's shared lazy monotonic baseline for data and index access clocks. Remove the data-segment mirror and the index-segment clock mutex; use relaxed stores without monotonic enforcement.
- [x] Verify foreground acquisition, same-segment reuse, pure cache hits, and maintenance behavior. Idle-close still rechecks under the segment write lock. Formatting, Clippy and diff checks passed; serial Rust suite: 1,438 passed, 0 failed, 2 ignored.
- [x] Remove the clock's midpoint encoding, clamp pre-baseline times to zero, and verify idle-close with representable test timestamps. Formatting, Clippy and diff checks passed; serial Rust suite: 1,438 passed, 0 failed, 2 ignored.
