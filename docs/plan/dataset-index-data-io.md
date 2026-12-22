# 索引数据读写与 Journal 扩展 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 新增三个 Rust `DataSet` 索引专用 API；让启用 Journal 的显式索引写携带本次提交字节。

**Architecture:** 在 dataset mutex 下复用索引定位和 mmap 更新 guard。扩展 Journal 事件 codec，保留无扩展记录及段格式，主操作提交后才写事件。

**Tech Stack:** Rust、mmap、现有 Journal TV codec 和队列。

**Spec:** [索引数据读写架构](../design/dataset-index-data.md)、[Journal 编码](../design/journal.md#索引写事件与兼容性)。

## Global Constraints

- 核心阶段不改变磁盘段格式、普通写入语义或 wrapper API；绑定由[独立实施清单](../superpowers/plans/2026-12-22-wrapper-index-data-io.md)追踪。没有审核确认不提交 Git。
- 文件系统测试以 `--test-threads=1` 运行。三个公开方法必须使用架构文档中的签名。

## Review Focus

- 零宽命中区别于缺失；空 patch 仍验证目标；latest 不回退：任务 1。
- 未携带字段的旧事件保持字节级兼容，非法尾字段不被宽松跳过：任务 2。
- Journal 大小预检失败不修改主数据，而提交后的追加失败不回滚：任务 3。

## 任务 1：索引专用 API

- [x] 在 `src/dataset.rs` 的测试中增加 `index_data_only_io_*`：两种索引模式下，把 `[1, 2, 3, 4]` 在偏移 `1` 覆盖为 `[9, 8]`，断言索引为 `[1, 9, 8, 4]`、正文不变；同时覆盖上列任务 1 的边界以及历史段 flush/reopen 和过滤匹配。
- [x] 运行 `cargo test --lib index_data_only_io -- --test-threads=1`，确认新增测试先因 API 缺失失败。
- [x] 在 `src/dataset.rs` 实现三个公开入口；在 `src/index/mod.rs` 与 `src/index/segment.rs` 复用定位并扩展 guard，使 `TimeIndex` 可准备部分覆盖、完整替换入口保持等宽校验。只提交索引，不改 Journal hook。
- [x] 重跑 `cargo test --lib index_data_only_io -- --test-threads=1`，11 个索引专用用例通过。

## 任务 2：Journal 事件 codec

- [x] 在 `src/journal/record.rs` 增加 `journal_index_data_codec`：断言旧 `0x11` / `0x13` 编码不变；完整值 `[0, 0]` 与缺字段不同；`0x14` 以 timestamp `-1`、offset `1` 和 patch `[9, 8]` round-trip；拒绝零长度、截断、重复及尾随字段。
- [x] 运行 `cargo test --lib journal_index_data_codec -- --test-threads=1`，确认新格式未实现时失败。
- [x] 新增 `JournalRecordKind::IndexDataWrite`；结构化记录区分可选完整索引值与 `0x14` 的 timestamp/offset，字段按 Journal 设计编码。保留原无扩展固定布局快路径，提供带字节事件的 checked 大小计算给任务 3。
- [x] 运行 `cargo test --lib journal::record -- --test-threads=1`，确认新旧 codec 用例通过。

## 任务 3：接入 hook 与验收

- [x] 在 `tests/journal_test.rs` 增加 `journal_index_data_events` 集成测试：普通写无字段、显式非空组合写分别产生一条 `0x11` / `0x13`、独立覆盖产生一条 `0x14`，之后重写索引不改变旧事件。覆盖双开关、空操作和 JournalQueue 投递；另用小段容量及实际压缩后无法容纳的输入验证预检失败与追加失败的不同结果。
- [x] 运行 `cargo test --test journal_test journal_index_data_events -- --test-threads=1`，确认新事件断言先失败。
- [x] 将 `src/dataset.rs` 的 `record_write` / `record_append` 加入 `Option<&[u8]>`，新增 `record_index_data_write(identifier: u64, timestamp: i64, index_data_offset: u32, index_data: &[u8]) -> Result<()>`；在 `src/journal/mod.rs` 复用 manager append/notify 路径。新增预检在主操作前，hook 在提交后，不增加普通队列通知。
- [x] 运行 `cargo test -- --test-threads=1`，覆盖索引与 Journal：1273 通过、0 失败、2 忽略。`cargo fmt -- --check`、`cargo clippy -- -D warnings`、`cargo check --manifest-path wrapper/cffi/Cargo.toml --all-targets` 均退出 `0`（C ABI 测试目标仍报告已有警告）。
