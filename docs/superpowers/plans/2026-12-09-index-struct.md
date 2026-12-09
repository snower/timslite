# Compiled Index Struct Implementation Plan

> **For agentic workers:** Implement the Rust pass with focused red/green checks before the final serial suite. Do not commit from specialist lanes.

**Goal:** Encode and decode typed records for fixed-length dataset index data, and prove compatibility with existing index filters.

**Architecture:** Compile format, offsets, and width into a detached immutable codec. Keep the type-code table and endian reads shared with index filters without sharing query operand coercion or predicate evaluation.

**Tech Stack:** Rust 2021, no new dependencies.

**Spec:** [Compiled Index Struct](../specs/2026-12-09-index-struct-design.md).

**Outcome:** Pass 1 is complete. See the [Phase 57 checklist and verification results](../../plan/phase-57-index-struct.md). Changes are uncommitted pending review.

**Module layout follow-up:** Consolidate the three internal modules under `src/index/` as `field.rs`, `filter.rs`, and `codec.rs`. Keep root exports and query iterator placement unchanged. Verify all targets compile, then run the existing serial Rust suite to check the move did not affect filter or codec behavior.

## Pass 1: Rust codec and public integration

- [ ] Add public integration tests in `tests/dataset_index_struct_test.rs`, then run `cargo test --test dataset_index_struct_test -- --test-threads=1` to observe the missing API. Use width 10 with `HBI` and `[I32(42), I32(7), U64(1000)]`; assert `[0, 42, 7, 0, 0, 3, 232, 0, 0, 0]`, exact decoded variants, nonzero-tail tolerance, and filter `H0/B2/I3` matching the stored bytes. Test little-endian format, mismatched count/width, empty/prefix-only and invalid formats (including `T`), and use after dataset closes.
- [ ] Implement `CompiledIndexStruct`/`IndexStructValue` in `src/index_struct.rs` plus private shared primitives in `src/index_field.rs`; use the same primitive table/read path in `src/index_filter.rs`, leaving timestamp matching and existing coercion alone. Re-export in `src/lib.rs`; add `DataSet::compile_index_struct` beside current filter compiler in `src/dataset.rs`.
- [ ] Pin lossless numeric behavior with tests: all type codes and aliases, integer boundaries (`I64::MIN`, `U64::MAX`, signed/unsigned overflow), `F32`/`F64` exact conversion, reject `F64(0.1)` for `f`, overflow/underflow, no integer-float conversion, `to_bits()` parity for negative zero, infinities, subnormals and same-width NaNs; reject cross-width NaN.
- [ ] Focused green: `cargo test --test dataset_index_struct_test -- --test-threads=1` and `cargo test --lib index_filter::tests -- --test-threads=1`. Final gate: `cargo fmt -- --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test -- --test-threads=1`, `git diff --check`, and Oracle review of format/coercion/byte parity.
- [ ] Link architecture in `design.md` and dataset design, add the phase to `plan.md` and `docs/plan`, record final evidence and limitations. No wrapper implementation in this pass.
