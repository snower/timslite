# Phase 57: 定长索引数据编解码

- [x] 确定公开 API、格式语法、精确转换与尾部规则。
- [x] 实现 Rust 布局编译器及编解码，并复用索引过滤字段定义。
- [x] 验证字段边界、浮点位模式，以及公开写入、过滤、读取与解码流程。
- [x] 串行全量验证与架构复核。

`cargo test -- --test-threads=1`：1121 项通过，0 失败，2 项忽略。格式检查、全目标 Clippy 和最终复审均通过。各语言 wrapper 不在本阶段范围内。

[架构](../design/index-struct.md) · [Spec](../superpowers/specs/2026-12-09-index-struct-design.md) · [Plan](../superpowers/plans/2026-12-09-index-struct.md)
