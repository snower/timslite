# Query Iterator Data Segment Fast Path Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove access bookkeeping from lazy data reads that revisit the same mapped segment.

**Architecture:** Keep a last data segment offset per record/length iterator independently of `HotBlockCache`. Reuse the segment key computed for the hot-block probe; look up the registry each time an mmap is needed and take the untracked path only for the same open segment.

**Tech Stack:** Rust, existing mmap segment registry and iterator cache.

**Spec:** [Query iterator design](../../design/query-iterator.md).

## Global Constraints

No public API or disk format changes. Do not hold a mapping borrow across iterator calls. Keep point and batch query behavior unchanged. No commit before user review.

## Review Focus

- Raw blocks never populate the compressed cache: check same-segment tracking with raw reads.
- Idle close between calls: verify the same offset reopens and resumes the sequence.
- A segment switch or a fresh iterator: check that the access timestamp refreshes.
- A hot cache hit: avoid data registry lookup, including after the current mapping closes.
- A missing segment: retain the established error path; do not cache a failed lookup.

## Task 1: Separate lazy data routing from access refresh

**Files:** `src/query/{iter,length_iter}.rs`, `src/dataset.rs`, `src/segment/mod.rs`; update query/data idle design and the project checklist.

- [x] Add a deterministic regression through record and length iterators for initial access, same raw open segment, switch and same-offset reopen, plus existing hot-hit validation. The same-segment tests failed as expected before implementation.
- [x] Route lazy iterator misses using their computed segment key and last accessed data offset. Resolve the current registry entry under the existing Dataset lock. For the same `Open` entry return without touching clocks; for a new or closed entry keep the old refresh and errors.
- [x] Focused regressions, formatting, all-target Clippy, single-threaded Rust suite (1,301 passed, 2 ignored), and diff checks passed. In seven alternating Release runs against `d4f5657`, the median per-row raw record/length costs went from 56.04/45.44 ns to 41.69/31.66 ns. The 100,000-row mixed compressed/raw scan had changes of +0.6%/-1.5%, respectively; the raw case used 5,400 pending 32-byte records.

## Task 2: Apply the same routing to batch projections

**Files:** `src/dataset.rs`, `src/segment/mod.rs`, query/idle design and checklist.

- [x] Establish a failing regression through raw batch record and length projections (including filters): only the first data segment lookup should refresh a run on the same segment, and a switch to another segment should refresh it. The initial one-segment test observed three refreshes instead of one before the fix; the final two-segment test observes two refreshes across four rows for each API.
- [x] Pass a per-scan `Option<u64>` for the last mmap segment through the data projector, reusing the already computed key and keeping cache hits ahead of mapping access. Remove `DataSegmentSet::access_time_override` and `with_access_time`. Keep point reads and writes on their original refresh path.
- [x] Focused/full checks passed (1,302 passed, 2 ignored). In seven alternating Release runs against the iterator-only snapshot from Task 1, raw batch record/length medians changed from 32.15/21.67 ns per row to 31.14/20.04 ns; mixed batch medians changed from 21.60/9.12 ns to 22.21/9.28 ns. Raw iterator record/length medians rose 5.3%/1.5% versus that snapshot after keeping the dedicated iterator entry points.
