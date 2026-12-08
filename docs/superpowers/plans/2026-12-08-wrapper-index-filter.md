# Wrapper Index Filter Implementation Plan

> **For agentic workers:** Use subagent-driven implementation. Steps use checkboxes for tracking.

**Goal:** Expose compiled index filtering in all five wrappers.

**Architecture:** Native-object conversion or shared JSON parsing feeds the existing core compiler; new queries reuse opaque compiled values and existing projection/iterator types.

**Tech Stack:** Rust, PyO3, napi-rs, C, Java / .NET UniFFI.

**Spec:** [Wrapper index filter](../specs/2026-12-08-wrapper-index-filter-design.md).

## Constraints and review focus

- Additive API, no core, workflow, or version changes. Keep each writer inside its own wrapper directory.
- Verify exact `u64::MAX`, invalid operands and cycles, empty-range width mismatches, iterator filter ownership, and unchanged result shapes.

## Shared JSON lane

- [x] In `wrapper/index-filter-json`, test duplicate keys, `u64::MAX`, oversized integers, non-finite exponent values, malformed payloads and depth. Introduce an unpublished path crate `timslite-index-filter-json` with `pub fn parse_index_filter(json: &str) -> timslite::Result<timslite::IndexFilter>`; preserve token types and use one parser. Run focused tests.

## Five independent wrapper lanes

- [x] Test every wrapper with a `u64::MAX` index field, reusable filters, matching projections, invalid input and cross-width reuse. Cover iterator skip and lifetime with the existing test facilities.
- [x] Implement the corresponding additive methods from the spec. C, Java and .NET depend on `timslite-index-filter-json` (`../index-filter-json` from C, `../../index-filter-json` from UniFFI native crates). Python and Node convert directly to Rust's document. Java/.NET regenerate tracked bindings; C updates header; Node updates declarations. Update local API docs.
- [x] Run focused native checks and language tests; C additionally runs a real linked C smoke test.

## Integration

- [x] Check the shared path crate's package file list, precision and lifecycle, then run all five wrapper suites with bounded commands after reconciliation. Update phase and design docs. No commit without request. Cross-platform release packaging was not run.
