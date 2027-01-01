# DataSet Count by Period Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 Rust `DataSet` 上提供纯索引周期计数和过滤版。

**Architecture:** 复用 `IndexReader::for_each_visible`，两个入口共用一个 helper，在扫描回调中更新结果尾项。

**Tech Stack:** Rust、Cargo、现有集成测试夹具。

**Spec:** [DataSet 按周期计数设计](../specs/2027-01-01-dataset-count-by-period-design.md)

## Global Constraints

- 只扩展 Rust `DataSet`；不变更已有 API、磁盘格式、依赖或 wrapper。
- 当前分支直接修改，不提交。

## Review Focus

- 跨索引段的同周期只产生一项，同时排除删除记录和空洞。
- 负时间戳按零对齐向下取整；大范围不枚举空周期。
- retention 只裁剪记录范围，不重新对齐周期。
- 空范围仍校验过滤器和周期，只有匹配记录才能引发周期起点溢出。
- 缺失业务数据文件后两个 API 仍能按索引返回。

### Task 1：按周期计数

**Files:** `src/dataset.rs`（公开入口与私有聚合）、`tests/index_filter_read_count_test.rs`（公开契约测试）。

- [x] 为现有夹具补断言：跨段 `0..=39` 周期 `20` 得 `[(0, 18), (20, 20)]`，过滤奇数得 `[(0, 8), (20, 10)]`；retention 起点 `101`、周期 `10` 得 `[(100, 3)]`；缺失数据段后周期 `2` 得 `[(100, 2), (102, 2), (104, 1)]`，过滤版各项为 `1`；宽度错误和关闭检查继续生效。
- [x] 补独立测试：`[-1, 0, 99]` 按周期 `10` 得 `[(-10, 1), (0, 1), (90, 1)]`，过滤后只剩 `(-10, 1)` 和 `(90, 1)`；验证反向和未命中、周期 `0` 与负周期、最高时间戳以及 `i64::MIN + 1` 对齐下溢（过滤排除后为空）。
- [x] 运行 `cargo test --test index_filter_read_count_test -- --test-threads=1`，确认新增方法尚未定义。
- [x] 按 spec 签名添加两个公开方法；委托给 `count_visible_by_period(&self, start: i64, end: i64, period: i64, filter: Option<&CompiledIndexFilter>) -> Result<Vec<(i64, usize)>>`。沿用 `count_visible` 的读初始化、retention 和关闭复查，用 `for_each_visible` 逐段聚合。
- [x] 重跑同一集成测试；核对聚合只检查尾项、不进入数据读取路径，再运行 `cargo fmt -- --check`、`cargo clippy -- -D warnings` 和 `cargo test -- --test-threads=1`。通过后更新 Phase 59 checklist。
