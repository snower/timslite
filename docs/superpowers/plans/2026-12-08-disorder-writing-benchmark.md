# Disorder Writing Benchmark Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement and run the seven-case sparse write benchmark.

**Architecture:** Register a standalone `harness = false` Cargo bench; prepare deterministic traces, measure one isolated sparse dataset at a time, and verify by ordered readback outside timing.

**Tech Stack:** Rust, existing `rand` and `tempfile` dev dependencies.

**Spec:** [Design](../specs/2026-12-08-disorder-writing-benchmark-design.md)

## Global Constraints

Default delay eligibility 100%; no production changes, new dependencies, or commit. Use the existing `TIMSLITE_BENCH_SCALE` convention and keep time span above 30 days even when scaled down. Print sampling seed and fixture settings. Allow `TIMSLITE_BENCH_DISORDER_PERCENT` in `0..=100`.

## Review Focus

Missing or repeated timestamp, arrival ties, bound violations, 0% behaving differently from baseline, or the 30-day window being clipped by fixture span.

### Task 1: Benchmark target and evidence

**Files:** `Cargo.toml`, `benchmarks/bench_disorder_writing.rs`; document the invocation and result meaning in the benchmark's module header.

- [x] Start with a trace self-check or focused generator test: same fixed seed reproduces the trace; all input timestamps occur exactly once; 0% emits sequential order; equal simulated arrivals have stable order; no observed regression exceeds the configured delay bound. The target was absent before registration.
- [x] Add the benchmark with 1,000,000 events spaced 4 seconds apart and 64-byte deterministic payloads by default. Scaled spans remain above 30 days. All seven cases report late fraction, maximum backstep, elapsed, writes/s and percent of baseline after successful readback.
- [x] Run scaled smokes at 100% and 0%; both produced seven verified rows and the 0% run had no late records or backsteps. Format and target Clippy passed. The unscaled Apple M4 run verified all seven datasets; 30 days was slowest at 50,924 writes/s (3.20% of sequential). Full core suite: 1004 passed, 0 failed, 2 ignored.
- [x] Extend the benchmark with 15 s, 30 s, 60 s, 180 s, 600 s and 1800 s. Rerun all 13 cases at full scale and 100% eligibility; all passed full readback. The six new windows retained 97.73%, 94.44%, 90.26%, 86.17%, 84.10% and 81.02% of sequential throughput respectively.
