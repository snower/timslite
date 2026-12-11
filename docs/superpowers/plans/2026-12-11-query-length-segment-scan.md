# Query Length Segment Scan Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 批量长度查询从逐条定位索引段降为逐段定位。

**Architecture:** 段内扫描及长度读取交错，不物化中间索引列表。复用计数的遍历规则及既有的长度读取缓存逻辑。

**Tech Stack:** Rust 2021、Cargo、mmap。

**Spec:** [批量长度查询按段扫描](../specs/2026-12-11-query-length-segment-scan-design.md)

## Global Constraints

保留公开 API、磁盘格式、锁边界、retention、过滤、坏槽位与数据读取错误的优先级、缓存所有权及访问记账。`query`、lazy iterator、位图、压缩和写入不变。不提交。

## Review Focus

坏数据在坏索引之前时仍优先报告数据错误；实际重叠索引段不得重复返回；过滤拒绝和 filler 不读取数据；保留最大时间戳与 retention 边界；全局缓存关闭时仍锁内复用同块缓冲。

### Task 1: 实现与查验

- [x] 在 `src/dataset.rs` / `src/index/mod.rs` 新增定向测试，先证明现有路径逐条定位，再实现内部可失败扫描与投影。与旧循环差分，覆盖上述边界、连续和稀疏模式。
- [x] 定向运行 `cargo test --locked --lib dataset:: -- --test-threads=1` 及 `cargo test --locked --lib index:: -- --test-threads=1`，复审生产 diff：129 项 dataset、180 项 index 通过，复审无行为阻塞项。

### Task 2: 独立对照与收尾

- [x] Release 基线和候选使用相同依赖与 harness；比较暖缓存短区间/多段、稀疏/连续、过滤/无过滤，校验返回结果，比较计时与分配。
- [x] 根据证据保留，更新[设计与验证记录](../../plan/query-length-segment-scan.md)；全量串行测试、fmt、Clippy 与 diff 检查通过，不提交。
