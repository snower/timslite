# DataSet Index Data I/O Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在当前分支交付索引专用读写及 Journal 扩展。

**Architecture:** 独立实现索引槽读写与事件 codec，之后接入同一 dataset mutex 下的 Journal 预检及提交后 hook。

**Tech Stack:** Rust、mmap、Journal TV。

**Spec:** [索引专用读写 Spec](../specs/2026-12-22-dataset-index-data-io-design.md)

## Global Constraints

当前分支；未经审核不提交；测试使用 `--test-threads=1`；不更改现有磁盘段格式和 wrapper API。

## Tasks and Review Focus

以 [仓库实施清单](../../plan/dataset-index-data-io.md) 为逐任务追踪来源；此处定义依赖顺序与交付门槛，不重复维护任务级状态。

- [x] 索引读写与 codec 按[实施清单](../../plan/dataset-index-data-io.md)任务 1、2 各自测红再实现；检查零宽、filler、未知或重复字段及旧编码。
- [x] 接入任务 3：验证 Journal 预检失败不修改主数据、追加失败不回滚、普通队列不补投。
- [x] 核对所有改动并运行根 crate 全套测试、fmt、clippy；检查 C ABI wrapper 编译兼容性。
