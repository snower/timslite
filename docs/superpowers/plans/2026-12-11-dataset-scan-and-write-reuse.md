# DataSet Scan and Write Reuse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 消除批量扫描和写入中的重复工作，不改变存储语义。

**Architecture:** 从 `c96a0d2` 按五项局部分离实现与独立 Release 对照；同文件的写入任务依次执行。

**Tech Stack:** Rust 2021、Cargo、现有 mmap、单线程文件测试。

**Spec:** [设计](../specs/2026-12-11-dataset-scan-and-write-reuse-design.md)

## 全局约束与 Review Focus

不改变公开 API、磁盘字节、锁边界、原错误顺序或发布顺序。不提交。每项用现有计数器或窄范围测试证据先记录旧路径，再验新路径；各负载使用相同依赖和基准。复审重点：坏记录、旧段重开、尾部覆盖回退、补点部分成功、日志校验失败不消耗 sequence。

## Task 1：扫描（`src/dataset.rs`、`src/cache.rs`、`src/segment/{mod,data}.rs`）

- [ ] 给记录和长度批量扫描加定向计数：缺失、禁用或过小的全局缓存下，同一已解压块的后续条目不再定位数据段或解析块头；覆盖跨块及过滤查询。
- [ ] 在批量投影的段定位前复用 `ScanBlockCache`，用冷路径记录校验验证时间戳、坏长度、超限和结果顺序；lazy 与全局热命中行为不变。运行 `cargo test --lib dataset:: -- --test-threads=1` 和 `cargo test --lib query:: -- --test-threads=1`。

## Task 2：稀疏追加（`src/index/mod.rs`）

- [ ] 用定位计数覆盖已打开且未满的段，将同段定位从三次降为一次；另测空表、惰性重开、扩容、达保留边界和预检失败，确认错误和部分更新与原先一致。
- [ ] 在 `append_noncontinuous_entry_to_disk` 内复用首次准备的段；慢路径继续承担换段和重试。保留全段最大值与旧段范围异常回归。运行单线程 `index::` 定向测试。

## Task 3：尾部修改（`src/segment/data.rs`）

- [ ] 在 Task 1 完成并冻结差异后，刻画跨对齐边界的追加、同跨度追加、已封块覆盖失败与回退；验证 reopen 后的 pending/core 头字节。
- [ ] 从 `validate_mutable_tail_record` 返回已验证的旧跨度并复用；删除 `overwrite_in_last_block` 不可达的 core-only 分支。不合并两套验证逻辑。运行单线程 `segment::data::` 定向测试。

## Task 4：连续补点（`src/index/mod.rs`）

- [ ] 在 Task 2 后刻画空 gap、同段、多段、近 `i64` 边界、扩容及中途失败；对照已发布前缀、filler 字节和归档顺序。
- [ ] 用 `push_filler_range` 的单段前提复用定位，逐槽保留基址、槽序和发布检查；若任一调用不能证明单段，保留原路径。运行单线程 `index::` 定向测试。

## Task 5：Journal（`src/journal/{record,mod}.rs`）

- [ ] 为三种固定布局测试基线黄金字节、字段缺失与校验顺序、连续 sequence/通知；保留 create/drop 测试。
- [ ] 添加 crate-private 固定编码器，公开 `encode` 和内部日志发布共用字节布局；内部路径借用栈切片。运行单线程 `journal::` 定向测试。

## Task 6：整合与实测

- [ ] 各项相对 `c96a0d2` 独立跑锁定 Release；分别测正常/禁用/过小缓存批量查询、少段/多段及换段的稀疏写、尾追加/覆盖、连续 gap、开启 journal 的写入。计时和分配计数分开；未确认的收益明确标注。
- [ ] 各 lane 复审后运行 `cargo test --locked -- --test-threads=1`、`cargo fmt -- --check`、`cargo clippy --locked --all-targets -- -D warnings` 和 `git diff --check`。
- [ ] 同步 `design.md`、`plan.md`、对应 `docs/design/` 和 `docs/plan/`，记录未采用项与测量限制。

## 执行结果

五项均已实施、复审并通过整合验证。各项独立 Release 结果、样本限制及回归记录见[验证记录](../../plan/dataset-scan-and-write-reuse.md)。
