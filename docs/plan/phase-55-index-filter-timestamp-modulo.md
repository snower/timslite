# Phase 55: 过滤字段默认大端与时间戳取模

- [x] 确定省略字节序默认大端、`T` 字段使用非负余数、零宽度 dataset 可用纯时间戳谓词。
- [x] 同步设计和用户指南，记录字段规则和使用示例。
- [x] 增加语法和查询回归用例，更新 Rust 编译器与双向索引扫描。
- [x] 验证端序等价、负时间戳、零宽度和混合谓词。串行全量测试 1084 项通过、0 失败、2 跳过；格式检查及 Clippy 通过。重建 Python wrapper 后，两个新增查询示例通过。
- [x] 在验证后移除指南中的待实现说明。

[设计](../design/index-filter-query.md) · [实施计划](../superpowers/plans/2026-12-09-index-filter-timestamp-modulo.md)
