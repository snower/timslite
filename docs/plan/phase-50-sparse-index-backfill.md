# Phase 50: 稀疏索引乱序补点实施计划

> 本文记录初版设计。满段均分已由[原地扩容后续计划](phase-50-sparse-backfill-growth.md)替代；当前契约以[时间索引 §7.9](../design/time-index.md#79-稀疏索引乱序补点)为准。

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让稀疏 dataset 插入未建索引的历史点，降低尾部迟到引起的建段频率。

**Architecture:** 段内有空槽就移动完整槽位，满段均分，首段之前按半容量跨度创建前置段。索引位置作为迭代快路径，时间边界用于重定位。

**Tech Stack:** Rust、mmap、dataset meta TLV、`BTreeMap`。

**Spec:** [时间索引 §7.9](../design/time-index.md#79-稀疏索引乱序补点)、[查询迭代器 §七](../design/query-iterator.md#七稀疏索引结构变更)。

## 全局约束

- 稀疏默认预留 1024 字节，连续默认 0，已有 meta 缺字段按 0；不改变连续布局或 `append()`。
- 旧段不缩文件，只清零退出有效范围的完整槽；无独立索引恢复记录，不承诺分裂中途崩溃可恢复。普通准备阶段 I/O 失败不得破坏旧索引。
- 分裂的右段沿用旧 base；前置段以本次条目的 block offset 为 base，不预填占位。后续实现审核确认前不提交。

## 实施及验收

每项先加聚焦测试确认失败，再实现并重跑同一测试。

- [ ] **配置与滚段** — `src/config.rs`、`src/meta.rs`、`src/dataset.rs`、`src/index/mod.rs`：增加 `DataSetConfig::index_reserved_size(&self) -> u64` 及同名 builder setter（`size: u64`）。测试默认值、连续非零拒绝、旧 meta 缺字段、显式 `0`、扩展 stride 与一槽容量；验证正序滚段留出的槽已在旧段文件长度内。配置对外暴露时同步检查 C ABI 与各语言 wrapper 的配置入口及兼容性。
- [ ] **段内插入与满段分裂** — `src/index/segment.rs`、`src/index/mod.rs`、`src/dataset.rs`：保留现有覆盖入口，缺失点走稀疏插入。用小段写满预留，并在下一次补点触发均分。断言严格顺序、迁移后绝对 offset/扩展数据及删除标记不变、旧长度不变且退出范围清零、右段创建失败时旧范围和旧条目不变；断言补点不推进 latest、不使未修改的旧 payload 失效，启用 Journal 时只发一次变更。
- [ ] **前置段及时间范围** — `src/index/mod.rs`、`src/index/segment.rs`、`src/dataset.rs`：分开路由下界与首条索引的实际时间戳。覆盖 `旧首段=100, C=64, ts=85 → 起点=68`，随后补写 `70` 复用前置段；另测第一次补写 `60`、接近 `i64::MIN` 的饱和下界、重开、跨段范围查询和 archived 实际下界。保留对段内乱序、跨段重叠、首条早于下界的拒绝。
- [ ] **游标失效与重定位** — `src/query/index_iter.rs`、`src/index/mod.rs`：为 `IndexEntryPosition` 增加 `timestamp: i64`；双向测试两次推进之间插入、分裂迁走当前槽以及原段被回收的情况，验证尚未越过的范围不漏读、已返回条目不重复。覆盖 `query_length_iter`、`skip()` 和方向切换。
- [ ] **最终验证** — 执行 `cargo fmt -- --check`、`cargo clippy -- -D warnings`、`cargo test -- --test-threads=1`；如改 wrapper，补相应 C ABI 与语言侧检查。记录滚段后补点命中预留比例、搬移量和分裂次数；不把尚未测量的性能写成结果。
