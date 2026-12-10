# Internal Cleanup Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove demonstrably unused internal helpers and duplicate tests without losing coverage.

**Architecture:** Rust and binding changes are independent. Delete only proven private, zero-caller functions and retain every distinct regression assertion.

**Tech Stack:** Rust/Cargo, Java/Maven, .NET/xUnit, Python/pytest.

**Spec:** [内部冗余清理](../specs/2026-12-10-internal-cleanup-design.md)

## Global Constraints

- 不改变公开 API、ABI、运行行为或磁盘格式。
- 发布流程、兼容逻辑和 C 链接测试保持不变；不修改队列重试实现。
- No commit until user review.

## Review Focus

- Missing-record delete must still report an error and preserve the original payload.
- Empty append must still preserve both the payload and latest timestamp.
- Java and .NET must still call the native version function in packaging tests; Java length queries must retain inclusive endpoint coverage; Python must retain partial constructor overrides.
- Java must still generate and compile main Kotlin bindings.

### Task 1: Rust internals and assertion overlap

- [x] In `src/{index/mod,index/segment,cache,dataset,segment/mod,queue/mod}.rs`, remove only the audited zero-caller method wrappers. Keep test-only helpers, write-only fields, global lint policy and queue retry as-is.
- [x] In `tests/negative_test.rs`, assert the original payload equals `b"hello"` after a failed delete in addition to the existing error checks; remove its supplemental duplicate and the empty-append duplicate from `tests/coverage_supplement_test.rs`. Keep `t32_3_append_empty_data`.
- [x] Run the three touched/covering test targets single-threaded. Final integration: Rust full single-threaded suite, fmt, Clippy, forced dead-code comparison.

### Task 2: Binding tests and Java build config

- [x] Delete standalone Java and .NET version smoke test files, the duplicate Java lifecycle `deleteRecord` and `queryLength` cases, the Python `StoreConfig.default()` duplicate, and the .NET fallback test which never sets an override. Retain corresponding packaging/IO/query/default tests and distinct assertions; use exact range endpoints in the retained Java length query.
- [x] Remove the unused `test-compile-kotlin` execution from `wrapper/java/pom.xml`, retaining main Kotlin compilation.
- [x] Run focused and full binding suites: Java 143, .NET 157, Python 191 (debug native). Local macOS rejected the Python release artifact's misaligned LINKEDIT string table; release loading was not validated.
