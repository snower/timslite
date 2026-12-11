# Query Record Segment Scan Implementation Plan

> **For agentic workers:** Use superpowers:subagent-driven-development; track steps below.

**Goal:** 将批量记录查询的索引段定位从逐条降到逐段。

**Architecture:** 复用 `TimeIndex` 的可失败段内访问器，并逐条调用既有的 payload 投影和缓存逻辑。

**Tech Stack:** Rust、Cargo、mmap。

**Spec:** [批量记录查询按段扫描](../specs/2026-12-11-query-record-segment-scan-design.md)

## Global Constraints

保留公开 API、磁盘格式、锁边界、retention、过滤、错误优先级、访问记账和缓存所有权。不改 lazy iterator、长度查询、计数、压缩或写入。不自动提交。

## Review Focus

- 当前记录错误必须先于后续坏索引；过滤拒绝条目不能读取 payload。
- filler、重叠段与最大时间戳保持旧游标行为。
- 全局缓存的强弱所有权、禁用缓存时的锁内解压缓冲不变。
- 1–4 条短查询单独验证，不能让长查询结果掩盖常用路径回退。

### Task 1: 接入记录投影

- [x] 在 `src/dataset.rs` 写段定位 RED、旧游标差分和错误顺序用例。
- [x] 使用 `for_each_visible_entry_in_range` / `for_each_visible_filtered_entry_in_range` 接入非精确区间的批量记录投影，保留缓存、访问记账与错误行为。retention 裁剪后的精确区间保留原游标。
- [x] 单线程运行 `cargo test --locked --lib dataset:: -- --test-threads=1` 并独立复审。

### Task 2: 独立 Release 对照与收尾

- [x] 冻结独立基线与候选，用相同的 harness 比较时间及分配。
- [x] 保留精确时间戳走原游标的版本，记录[对照证据](../../plan/query-record-segment-scan.md)；全量单线程 Rust 回归、fmt、Clippy 和 diff 检查通过。不提交。
