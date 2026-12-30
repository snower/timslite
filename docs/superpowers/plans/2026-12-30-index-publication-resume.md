# Index Publication Resume Implementation Plan

> **For agentic workers:** Use test-first checks for each lane, then run the settled full suite once.

**Goal:** Keep the dataset writable after a failed index publication and admit each record mutation only once.

**Architecture:** Published segment slots are bounded by `wrote_count`; the committed timestamp remains the business watermark. `close()` waits for the writer locks before releasing mappings.

**Tech Stack:** Rust, mmap-backed index segments, serial Cargo tests.

**Spec:** `docs/design/dataset-fine-grained-locking.md`.

## Constraints and review focus

- No format changes, new dependencies, or crash-atomicity guarantee.
- Check resumed writes at both segment boundaries, writes into previously published fillers, and real slots that must not be overwritten.
- Exercise both sides of the forward-write handoff when close begins, and reject new writes on the closed instance.

## Index segment publication — `src/index/mod.rs`

- [x] Prove that partially published filler ranges can resume in the same segment and across segments, including a real write into a previously published filler.
- [x] Resume from each applicable segment's first unwritten slot, preserve absent middle segments, and remove the index writer's failure flag. Preserve index ordering, mapping, and bounds checks.
- [x] Run focused continuous-index and forward-publication regressions.

## Dataset admission and recovery — `src/dataset.rs`

- [x] Prove that a later write succeeds after a publication error and that a write already admitted when close starts survives reopening.
- [x] Keep `begin_read()` once under the data writer lock in `mutate_record_with`. Remove the dataset publication failure flag and all fence checks.
- [x] Run focused Dataset publication and close regressions.

## Reconciliation

- [x] Update current designs and the project checklist; verify formatting, Clippy, `git diff --check`, and `cargo test -- --test-threads=1`. Leave changes uncommitted. Full Rust suite: 1,431 passed, 0 failed, 2 ignored.

## Follow-up: Windows resize failure

**Design:** [TimeIndex publication failure](../../design/time-index.md). Reuse `Closed` and the normal cold-open path. Do not change the dataset watermark, filler semantics, or the file format.

- [x] Inject a resize failure after unmapping a published segment. Verify the original error, normal reads and retries within the same dataset, and preservation of the published prefix. Also exercise failure with the old mapping retained.
- [x] Transition only the current open handle under segment-to-directory lock order. Capture metadata locally before unmapping on actual resize; no persistent snapshots or generic write wrappers. Formatting, Clippy, and diff checks passed; serial Rust suite: 1,436 passed, 0 failed, 2 ignored. The Windows mapping-loss branch was simulated by fault injection on macOS; no native Windows run. Leave changes uncommitted.
