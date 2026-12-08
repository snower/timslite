# Wrapper sparse index backfill implementation plan

**Goal:** Carry the sparse backfill configuration and behavior from `ccc34f4` and the core scan optimization from `9e7271c` through all five wrappers.

**Design:** [Time index §7.9](../../design/time-index.md#79-稀疏索引乱序补点) and [Query iterator §7](../../design/query-iterator.md#七稀疏索引结构变更). The wrappers delegate writes and scans to the core; preserve existing language-facing iterator and snapshot contracts.

**Constraints:** Unset reserve uses the core defaults (1024 sparse, 0 continuous); explicit zero disables reserve; nonzero continuous reserve is rejected. Preserve old C ABI struct sizes and symbols by adding an opt-in creation entry point. No core changes, version bump, or commit.

- [x] C ABI: add opt-in creation with explicit `uint64_t` reserve alongside the existing creation functions; cover old/default and explicit settings plus sparse backfill query results.
- [x] Python, Node.js, Java, .NET: add optional reserve bytes to the existing dataset create configuration, follow local naming and generation conventions, maintain unchanged behavior when unspecified, and cover explicit zero, invalid continuous reserve, and sparse backfill results from data and length queries.
- [x] Reconcile wrapper API docs and verify: core 1004 tests; C ABI 19 tests plus C compile/link/call smoke; Python 129, Node.js 114, Java 114, and .NET 111 language tests passed. Existing wrapper-only formatting drift was left untouched.
