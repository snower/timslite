# Sparse Backfill Growth Implementation Plan

**Goal:** Replace sparse full-segment splits with on-demand growth. **Design:** [Time Index §7.9](../design/time-index.md#79-稀疏索引乱序补点).

- [x] Test repeated growth at explicit zero/positive reserve, exact stride increments, no new index key, forward roll after tail growth, live forward/reverse cursor movement, custom payload and reopen (writable/read-only), continuous strictness and retention.
- [x] Separate physical capacity from the immutable nominal cap; audit inspection, reopen, idle close, reclaim and ordinary append. Preserve valid slots and counts on growth failure, reusing any physical extension on retry. Remove split-only code and update affected tests.
- [x] Run the full serial Rust suite (1076 passed, 2 ignored), formatting, strict Clippy and the Python suite (151 passed). Windows-specific remapping was not tested on the macOS host.
- [x] Run the 13-case benchmark on the previous split implementation and the new growth implementation. All cases passed full readback on both. In this single run, the 30 s–4 h cases improved by 2.3–7.4%; 7 d and 30 d decreased by 0.9% and 1.5%, respectively. The benchmark does not isolate the latency of the first write that fills the reserve.
