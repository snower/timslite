# Wrapper Index-Only I/O Implementation Plan

> **For agentic workers:** Use test-driven development and keep each wrapper lane scoped to its own directory.

**Goal:** Expose the Rust index-only read and patch APIs in C ABI, Python, Node.js, Java and .NET.

**Architecture:** Each wrapper forwards directly to Rust using its existing handle, timestamp, byte-buffer and error conventions. Java and .NET extend their own UniFFI boundary. Existing raw Journal APIs and release metadata stay unchanged.

**Spec:** [Wrapper index-only I/O](../specs/2026-12-22-wrapper-index-data-io-design.md), using the [Rust index data architecture](../../design/dataset-index-data.md).

## Global constraints

- Exact and latest reads return timestamp plus index bytes only. Missing maps to the existing absence representation; an existing zero-width slot returns a present empty value. Latest does not fall back.
- Patch takes a signed 32-bit byte offset, validates the existing record even for an empty patch, and leaves the business payload untouched. Delegate validation and journaling to the Rust core.
- Preserve existing exported layouts and methods; add new methods/symbols only. No version changes, structured Journal parser, or commit in this pass.

## Tasks

- [x] C ABI: extend header, Rust exports, API docs and C ABI integration tests. Follow existing status, output initialization and buffer ownership conventions.
- [x] Python: update the PyO3 Dataset, tests and docs with `read_index_data`, `read_latest_index_data` and `write_index_data`.
- [x] Node.js: update N-API Dataset, public JS/TS surfaces, tests and docs with `readIndexData`, `readLatestIndexData` and `writeIndexData`.
- [x] Java: update native bridge/UDL, public API, tests and docs with `readIndexData`, `readLatestIndexData` and `writeIndexData`.
- [x] .NET: update native bridge/UDL, public API, tests and docs with `ReadIndexData`, `ReadLatestIndexData` and `WriteIndexData`.
- [x] For each lane, test the three APIs with `[1,2,3,4]` patched at offset `1` with `[9,8]`; cover absence, zero width, invalid offset and unchanged body.

## Verification

- C ABI: all-targets compile check, 48 Rust tests, and a C11 header/link smoke check for the three new symbols.
- Python: all-targets compile check and 196 pytest tests with a debug extension. The locally stripped release extension could not be imported on macOS (`LINKEDIT` alignment error).
- Node.js: addon build, all-targets compile check, 170 Node.js tests and four Rust tests (including signed offset conversion).
- Java: 145 Maven tests, native all-targets compile check and five native tests. The managed tests used the installed JDK with the project's Java 8 compilation target, not a Java 8 runtime.
- .NET: 162 managed tests on .NET 8, native all-targets compile check and 33 native bridge tests.
