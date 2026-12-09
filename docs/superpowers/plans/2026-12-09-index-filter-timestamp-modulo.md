# Index Filter Timestamp Modulo Implementation Plan

> **For agentic workers:** Use subagent-driven development for the compiler/scan changes. Follow the checklist; do not commit without a separate request.

**Goal:** Allow omitted byte order on custom fields and filter records by the nonnegative remainder of their timestamp.

**Architecture:** Extend the existing compiled field predicate to read either an index-data byte range or a timestamp remainder. Both filtered scan directions already decode the candidate timestamp and can pass it to the evaluator without another lookup.

**Tech Stack:** Rust core; existing wrapper APIs and filter documents.

**Contract:** Custom field keys use `[<>]?[bBhHiIlLqQfd][0-9]+`, defaulting to big-endian. `T[0-9]+` accepts a modulus in `1..=i64::MAX` and computes `timestamp.rem_euclid(modulus)`, including for `i64::MIN`. No byte-order prefix on `T`. Timestamp-only filters work with `index_data_size = 0`. `T` uses existing integer operators and accepts operands representable as `i64`; a comparison outside the attainable remainder range is valid and follows ordinary integer comparison. The compiled filter still carries the dataset's index-data width. No public method signature, disk format, or wrapper binding changes.

## Core and tests

- [x] Add compiler tests in `src/index_filter.rs`: `H0` and `>H0` match `[0, 2]`; `<H0` does not match 2 on those bytes. Reject `T`, `T0`, `T-100`, `<T100`, `>T100`, and `T9223372036854775808`; accept `T1` and `T9223372036854775807`. Include a malformed non-ASCII key so validation cannot panic on a UTF-8 slice boundary.
- [x] Add public query tests in `tests/dataset_index_filter_test.rs`: with width zero, `T100 == 99` selects `-1` and `99` but not `0`, for forward, reverse, and existence projections; verify `i64::MIN` with modulus 100 yields 92. On width 2, combine `T100 == 99` and `H0 == 2` to distinguish a timestamp match with the wrong custom bytes from a custom-byte match with the wrong timestamp. Preserve cross-width rejection.
- [x] Run those focused tests before implementation; expect the new field keys to fail compilation against the old grammar.
- [x] Update `src/index_filter.rs` to compile byte-backed or timestamp-backed fields, reusing existing typed integer comparisons and logical evaluation. Pass the candidate timestamp through the private matcher in `src/index/mod.rs` and `src/index/segment.rs`. Keep reads of record lengths and bodies after the filter, and do not change the cursor or bitmap contracts.
- [x] Rerun focused tests, then run `cargo test -- --test-threads=1`, `cargo fmt -- --check`, `cargo clippy --all-targets -- -D warnings`, and `git diff --check`. Run one existing wrapper's public runtime with `T100` on a width-zero dataset to verify the unchanged binding can pass the key through.

## Documentation

- [x] Document the target contract in the design and phase tracking and add examples in the user guide.
- [x] Verify the examples against the updated library and remove the pending-support notice once implementation passes validation.
