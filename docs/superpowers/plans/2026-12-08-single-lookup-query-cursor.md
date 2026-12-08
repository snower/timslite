# Single-lookup query cursor implementation plan

**Goal:** Avoid repeated index-segment lookup on normal sparse iterator advances without changing cursor state or lifecycle semantics.

**Design:** [Query iterator §7](../../design/query-iterator.md#七稀疏索引结构变更). Keep the cursor timestamp, key, and slot. Under the dataset mutex, use one segment-map access to validate the cursor and read from the same segment. Defer neighboring-key lookup until needed; a missing segment or mismatched slot reseeks by the remaining timestamp range. No version counter, handle redesign, or change to idle-close tracking.

- [x] Add a focused test demonstrating excess segment opens/lookups on the current same-segment hot path. Both directions failed at two calls before the change.
- [x] Consolidate segment access in `src/index/mod.rs`, preserving error handling, continuous mode and live reads. Both directional lookup tests and all three sparse backfill regressions passed.
- [x] Run root formatting, clippy and serial tests.
- [x] Compare release throughput with `ccc34f4` and `c09b5aa`. All scan checksums matched; throughput versus `ccc34f4` improved 22–29% (single sparse segment) and 38–46% (multiple sparse segments), restoring the pre-backfill baseline. No commit.
