# Internal Block Copy Reduction Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 消除 Journal 的整块 raw 临时复制和逐记录重复解压，并降低 dataset Zstd 读写中间缓冲成本。

**Architecture:** Journal 按 block 扫描并短借用 mmap；dataset 仅在现行校验与写回流程内调整 Zstd 输入/输出缓冲。

**Tech Stack:** Rust、mmap、现有 zstd 与 miniz_oxide。

**Spec:** [设计](../specs/2026-12-28-internal-block-copy-reduction-design.md)

## Global Constraints

公开 API、磁盘格式、返回值所有权、锁边界和依赖保持不变。使用当前分支，审核前不提交。

## Review Focus

- 区间交集跨 sealed/pending 与多个段，不漏读、重读。
- 不解压不相交块；已恢复可见前缀不扩大；损坏命中块报错。
- 预分配不削弱短、长或 checksum 破损输入的拒绝。
- 大记录尾部对齐、两种 codec 与扩容结果仍正确。

### Task 1: Journal raw 与按 block 查询

**Files:** `src/journal/segment.rs`, `src/journal/log.rs`（含单元测试）。不依赖 Task 2 的新接口。

- [x] 添加 raw payload 借用与跨段查询的回归测试；记录目标压缩块解压次数，断言同块多条返回记录仅解压一次。先跑对应测试观察红灯。
- [x] 将 `JournalSegment::block_payload<'a>(...) -> Result<Cow<'a, [u8]>>` 的 raw 分支改为借用；恢复和 seal 同样借用。新增 `JournalSegment::query_into(&mut self, start: i64, end: i64, rows: &mut Vec<(i64, Vec<u8>)>) -> Result<()>`；`JournalLog::query` 按候选 segment 调用。
- [x] 运行 `cargo test journal -- --test-threads=1`。确认顺序、范围、解压次数、损坏和恢复测试通过。

实现须按 spec 的存储边界：候选段路由一致、checked visible bounds、命中块 bounded decode，seal 扩容先于写回；添加不能容纳膨胀结果的回归，确认已可见 pending 仍可重开且 sequence 无误。

### Task 2: Dataset Zstd 读写缓冲

**Files:** `src/compress.rs`, `src/segment/data.rs`（含单元测试）。不修改 Journal codec 调用。

- [x] 添加 multipart 输入与有界输出回归：编码后字节顺序（含 padding）与 checksum、解码超限/坏 checksum、两种 codec 和独占块扩容；先观察红灯。
- [x] 新建 `zstd_compress_parts(parts: &[&[u8]], level: u8) -> Result<Vec<u8>>`（crate 内部）；普通单记录块使用，Deflate 保留连续输入。新增 dataset 专用有界解压入口，复用现有 decoder 并传经校验的长度作为容量提示；通用入口保留现有初始容量行为。
- [x] 运行 `cargo test compress -- --test-threads=1` 与 `cargo test segment::data:: -- --test-threads=1`。

### Final gate

- [x] 核对两路实际 diff 和证据。`cargo fmt -- --check`、`cargo clippy -- -D warnings`、`cargo test -- --test-threads=1` 与 `git diff --check` 均通过，全量测试 1,322 项通过、2 项忽略。Oracle 最终审查无阻塞；改动保留未提交。
