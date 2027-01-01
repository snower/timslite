# Index Filter Bitwise Operators Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让已有过滤接口接受四个位操作符，支持整数掩码和位位置数组。

**Architecture:** 由 `Compiler::compile_field_ops` 绑定掩码；`IntCheck::matches` 复用已解码无符号值，按位与后短路比较。

**Tech Stack:** Rust、Cargo、现有索引过滤单测和集成测试。

**Spec:** [索引字段位过滤设计](../specs/2027-01-01-index-filter-bitwise-design.md)

## Global Constraints

- 仅支持无符号 `B` / `H` / `I` / `Q`（以及 `I` 的现有同义码 `L`），不支持带符号字段、浮点字段、`T` 或任意长度原始字节区间。
- 不改变既有操作符、公开 API、磁盘格式、依赖或 wrapper 转换协议。当前分支修改，不提交。

## Review Focus

- 掩码 `9` 对值 `0, 1, 9` 区分四种谓词，`[0, 3, 0]` 等价于 `9`；零掩码及空数组维持全称 / 存在语义。
- 测试每种宽度的最高位、`u64::MAX` 掩码和相同字节在默认大端 / 显式小端中的不同结果。
- 编译拒绝负值、浮点、数组中非法成员、超宽掩码及位位置，带路径；拒绝签名不在范围内的字段类型。
- 重复位置仍计入总预算，`$in` 与位位置数组合计 65536 个允许、第 65537 个拒绝。
- 比较操作、字段 `$not` 可和位操作符混用；验证过滤点读、总计数与周期计数共享匹配方式。

### Task 1：编译及匹配位谓词

**Files:** `src/index/filter.rs`（实现与单测），`tests/index_filter_read_count_test.rs`（公开 API 集成）。

- [x] 添加 `bitwise_` 开头的单测，覆盖 Review Focus 前四项和字段组合。集成测试写入 `10..=14`、标志值 `[0, 1, 9, 8, 0]`，`$bitsAnySet: [0]` 命中 `11, 12`，总计数 `2`、周期 `2` 结果 `[(10, 1), (12, 1)]`。
- [x] 运行 `cargo test --lib bitwise_ -- --test-threads=1`，确认合法操作符尚未被识别。
- [x] 为 `IntCheck` 增加掩码谓词，扩展 `Compiler::compile_field_ops`。标量掩码复用 `convert_int` 校验；数组先预扣现有 `add_membership` 上限，再逐项检查并归并到 `u64`，用条件路径定位错误。每条检查按 spec 中的真值判断，保持字段只解码一次。
- [x] 重跑单测，加跑 `cargo test --test index_filter_read_count_test -- --test-threads=1`；核对类型、组合条件、限制及公共行为，再跑 `cargo fmt -- --check`、`cargo clippy -- -D warnings` 和 `cargo test -- --test-threads=1`。通过后更新 Phase 60 checklist。
