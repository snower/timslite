# Wrapper Period Counts and Bitwise Filters Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expose both Rust period counts and verify bitwise index filters in every supported wrapper.

**Architecture:** Disjoint language lanes forward to the Rust core and translate only row representation, exception and ownership conventions. Track generated bindings with the wrapper that owns the native bridge.

**Tech Stack:** C ABI, PyO3, Node-API/TypeScript, UniFFI/Java and UniFFI/.NET.

**Spec:** [Wrapper period counts and bitwise filters](../specs/2027-01-01-wrapper-period-count-bitwise-design.md)

## Global Constraints

- No wrapper-specific predicate implementations, new filter types, core changes, or release/version changes. No commit until requested.
- Shared docs/checklists belong to the orchestrator. Each language lane edits only its own wrapper directory, including its tests and declarations.

## Review Focus

- Negative timestamps and inclusive end, a gap omitted from the result, and ordered rows.
- Bitwise filtering with an upper bit in an unsigned field and an empty filtered result.
- Invalid period and filter-width mismatch remain errors, even for a reversed range.
- C result ownership and untouched outputs; no lossy Node or Java count conversion.
- Regenerated signature consistency for Java and .NET.

### Tasks 1–5: C, Python, Node.js, Java, .NET (independent)

- [x] In each wrapper's filter/count tests, cover zero-aligned negative timestamps, inclusive end, omitted gaps, empty results, invalid periods, and filtered results. Exercise all four operators and the high bit of a `Q` field. Observe the new-method RED.
- [x] Implement both signatures using the specified row types, checked count conversions, and direct Rust forwarding. Update public declarations and regenerate bindings. For C, validate required slots and test output preservation and deallocation.
- [x] Run focused language tests.

### Task 6: Integrate

- [x] Reconcile all five wrapper diffs and update shared and wrapper documentation.
- [x] Run `cargo check --all-targets` for each wrapper, all five wrapper test suites, and a linked C smoke test on macOS arm64.

Verification: C ABI 50 Rust tests and the linked C smoke test; Python 217; Node.js 173 and a TypeScript declaration check; Java 151; .NET 168 managed and 34 native; shared JSON parser 9; Rust public index filter/count integration 14. All passed. Java used JDK 17 and the checked-in regenerated binding; .NET used SDK 8 and the rebuilt dylib. Other platforms were not exercised locally.
