# DataSet Index Data Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add six Rust `DataSet` methods for fixed-length index data.

**Architecture:** Store the bytes in the existing index slot; thread optional replacement bytes through shared index mutation paths. Read and update payload plus index under the existing dataset lock.

**Tech Stack:** Rust, mmap, Cargo tests.

**Spec:** [DataSet index data](../specs/2026-12-08-dataset-index-data-design.md)

## Global Constraints

- No format bump, wrapper, Journal codec, or query changes. No commits before user review.
- Explicit data must match creation-time `index_data_size`; old APIs zero new entries and preserve real entries on update. Filler/delete clears the extension.

## Review Focus

- Sparse split preserves existing slots with distinct custom bytes.
- In-place and relocated correction both replace bytes when explicitly supplied.
- Invalid length cannot change payload; zero-length append still validates and is otherwise a no-op.
- Failed append cannot update index data; deleted latest does not fall back.
- Nonaligned data survives flush/reopen without returning padding.

### Task 1: Index slot operations

**Files:** `src/index/segment.rs`, `src/index/mod.rs`.

- [ ] Add focused tests for appending, reading, overwriting, deleting and splitting slots with distinct 3-byte values; run `cargo test index:: -- --test-threads=1` and observe red.
- [ ] Add crate-private data-aware index helpers while retaining existing signatures where externally used. Feed `Option<&[u8]>` through add and upsert routes; use the existing slot codec, preserve full slots on moves, and offer a prepared, nonfallible extension update for in-place dataset mutations. Coordinate actual helper signatures with the dataset lane before it starts.
- [ ] Run the index tests again and report status and evidence.

### Task 2: Dataset integration

**Files:** `src/dataset.rs`, dataset integration tests as appropriate.

- [ ] Add tests for exact return tuples, zero and nonaligned data, wrong length before mutation, both correction branches, historical upsert, forward and same-timestamp append, failed/empty append, ordinary API preservation, expiry, deleted latest, and reopen. Run focused tests and observe red.
- [ ] Add the four public write/append methods from the spec with `&self`, `data: &[u8]`, `index_data: &[u8]`, `timestamp: i64` for non-`_now`, returning `Result<()>`. Reuse the existing write paths, time conversion, and side effects with optional index data. Add `read_with_index_data(&self, timestamp: i64)` and `read_latest_with_index_data(&self)` returning `Result<Option<(i64, Vec<u8>, Vec<u8>)>>`; share the point-read path and only copy extension data on request.
- [ ] Run focused tests again; report exact commands and status.

### Task 3: Reconcile and verify

- [ ] Verify changes against the spec and confirm no wrapper, query, or on-disk format changes.
- [ ] Run `cargo fmt -- --check`, `cargo test -- --test-threads=1`, and `cargo clippy -- -D warnings`; update the phase checklist based on evidence.
