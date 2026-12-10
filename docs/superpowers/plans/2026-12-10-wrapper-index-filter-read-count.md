# Wrapper Filtered Point Reads and Range Counts Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expose the six existing Rust methods across the supported wrappers.

**Architecture:** Independent wrapper lanes call the core directly; declarations, generated bindings, and tests stay with the consuming wrapper.

**Tech Stack:** Rust, C ABI, PyO3, Node-API, UniFFI/Kotlin and UniFFI/C#.

**Spec:** [Wrapper API design](../specs/2026-12-10-wrapper-index-filter-read-count-design.md).

## Global Constraints

- Preserve existing APIs and disk behavior. Do not modify core, release versions, or unrelated files.
- Use existing compiled filter handles and test serial execution where the repository requires it. No commits until requested.

## Review Focus

- A latest predicate miss does not fall back to an older matching record.
- Width mismatch remains an error on a reversed range or missing point.
- A stored empty record yields length zero, not a miss; existence is true.
- A reversed count returns zero; negative timestamps remain exact.
- C must preserve output on failure; Node must return a `number` and guard its exact integer boundary; Java's signed conversion must be checked.

### Tasks 1–5: Implement each wrapper in a disjoint lane

| Task | Files (within lane) | Focused verification |
|---|---|---|
| 1: C | `wrapper/cffi/src/lib.rs`, `include/timslite.h`, C/Rust smoke tests | C build/link/run; focused ABI tests |
| 2: Python | `wrapper/python/src/dataset.rs`, Python public stubs if present, `tests/test_index_filter.py` | rebuild extension; focused pytest |
| 3: Node.js | `wrapper/nodejs/src/dataset.rs`, `index.d.ts`, `tests/index-filter.test.ts` | rebuild addon; focused Node tests, type smoke |
| 4: Java | `wrapper/java/native/src/bridge.rs`, `Dataset.java`, generated Kotlin and Java tests | repository Maven build and focused Java tests |
| 5: .NET | `wrapper/dotnet/native/src/bridge.rs`, `Dataset.cs`, generated C# and .NET tests | native/binding rebuild and focused dotnet tests |

For each task:

- [x] Write tests first for matched value, mismatch, no latest fallback, compilable public return type, inclusive count, zero count, and absent/wrong-width semantics. Record the focused RED, which may be a missing-method build error.
- [x] Add the six public methods using the exact types in the spec and the corresponding existing read contracts, update declarations or regenerate bindings, then record focused GREEN.
- [x] Report changed files, commands and exit codes, and environment limitations. Do not commit or run unrelated suites.

### Task 6: Integrate

- [x] Synchronize shared and wrapper design docs; compare all six public interfaces with the spec and inspect generated diffs.
- [x] Run the wrapper checks and language suites supported by the environment, including C ABI `cargo check --all-targets` and single-thread `cargo test`. Record blockers distinctly from failures.

Language-suite evidence: C ABI 46 passed, `cargo check --all-targets` passed, and the C smoke program compiled with `-Werror`, linked and passed. Python 192 passed; Node.js 164 passed and two native safe-integer tests passed; Java 146 passed; .NET 159 passed and 32 native bridge tests passed. Maven regenerated Kotlin without `ktlint` available; generation-only whitespace was removed without changing binding tokens. The installed NAPI CLI does not accept the existing `build:debug` script's `--mode=debug`; a direct `npx napi build --platform --no-js --dts auto-generated.d.ts` succeeded and the built addon passed `npm test`.
