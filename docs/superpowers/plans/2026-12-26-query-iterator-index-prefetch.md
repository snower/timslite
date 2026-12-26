# Index Prefetch Implementation Plan

> **For agentic workers:** Use test-first implementation; track the steps below.

**Goal:** 以最多 64 个索引候选摊销惰性查询的段定位。

**Architecture:** `IndexQueryIterator` 持有预取窗口；`TimeIndex` 复用一段的顺序槽位读取。消费和 payload 读取继续在 Dataset 锁内。

**Tech Stack:** Rust、mmap 索引、Cargo release benchmark。

**Spec:** [惰性查询的 64 条索引窗口](../specs/2026-12-26-query-iterator-index-prefetch-design.md)

## Global Constraints

不缓存 payload，不加版本检查，不改变批量 `query`、公开 API 或磁盘格式；当前分支，不提交。

## Review Focus

同段超过 64 条、切段、改变方向或跳过、过滤拒绝、预取后关闭、索引错误不早于已读候选。

## 实施与验证

- [x] 测试先行：在 `src/query/index_iter.rs` 用真实索引验证同段超过 64 条只在补充窗口时定位、顺序与完整性正确，并覆盖部分消费后 `reverse()` / `skip()`；运行定向测试确认定位计数断言在基线上失败。
- [x] 修改 `src/query/index_iter.rs`、`src/index/mod.rs` 及所需的 `src/dataset.rs` 内部转发，按 spec 实现有限窗口并保持原错误边界；定向测试覆盖正反向、过滤与关闭。
- [x] 在已整合状态运行 `cargo test --locked -- --test-threads=1`、`cargo fmt -- --check`、`cargo clippy --locked --all-targets -- -D warnings` 与 `git diff --check`。
- [x] 同机交替运行 Release 基线与候选，记录 `query` 和 `query_iter().collect_all()` 每次全扫耗时、中位数及变化，在 `docs/plan/query-iterator-index-prefetch.md` 写入验证记录。
