# Wrapper Index Data Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expose all six index-data methods in the five shipped wrappers.

**Architecture:** Each binding calls the additive Rust API directly. C uses a pair of owned output buffers; Java and .NET generate bindings from UDL and map the new record to a public type.

**Tech Stack:** Rust, C, PyO3, napi-rs, UniFFI, Java, .NET.

**Spec:** [Wrapper index data](../specs/2026-12-08-wrapper-index-data-design.md)

## Global Constraints

- Disjoint wrapper directories; no core changes, dependency version changes, or commits. Update local API docs and declarations.
- Timestamp arguments are exact and `_now` follows the existing wrapper convention. Old APIs and `Record` types remain unchanged.

## Review Focus

- Two C buffers are owned and freed independently, with no partial delivery on invalid outputs; zero-size input follows existing NULL convention.
- Public byte representations and not-found values match each binding. Wrong lengths and empty append match core behavior.
- UDL and tracked generated bindings agree; smoke tests go through public wrappers.

### Tasks 1–5: Implement independent wrapper lanes

Each task owns only its named directory: **1** `wrapper/cffi`, **2** `wrapper/python`, **3** `wrapper/nodejs`, **4** `wrapper/java`, **5** `wrapper/dotnet`. C updates the checked-in header; Python checks package/stub exposure; Node updates the declarations; Java/.NET update UDL, Rust bridge, generated bindings, public wrapper and new `RecordWithIndexData` type. All consume the six public methods from `src/dataset.rs`.

- [ ] Add a public roundtrip test: write `b"a"` at `100` with `[1,2,3]`, append `b"b"` with `[4,5,6]`, and expect `(100, b"ab", [4,5,6])`; test missing/latest and invalid length without mutation. Exercise both `_now` methods using existing clock conventions. For C also check invalid output pointer handling and independent buffer freeing. Observe red before implementing.
- [ ] Add four write/append and two point-read methods using the signatures and ownership in the spec. Document behavior and update public declaration artifacts.
- [ ] Run focused tests and report exit codes. Check the native manifest for each wrapper (`wrapper/<lane>/Cargo.toml` or `wrapper/<lane>/native/Cargo.toml`); run language build/tests where toolchains are available. Verify generated files match the native declarations.

### Task 6: Reconcile

- [ ] Inspect source, generated declarations and C ownership paths, and run final integrated checks on reconciled files. Update design and phase tracking, and report unavailable toolchains explicitly.
