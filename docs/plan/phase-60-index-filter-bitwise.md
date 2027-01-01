# Phase 60：索引字段位过滤

- [x] 更新索引过滤设计，明确掩码、位位置、字段类型和错误边界。
- [x] 编译四个位操作符，匹配时复用字段解码和现有短路检查。
- [x] 验证所有操作符、端序和位宽、非法操作数、组合条件及周期计数集成。

参见 [Spec](../superpowers/specs/2027-01-01-index-filter-bitwise-design.md) 和[实施计划](../superpowers/plans/2027-01-01-index-filter-bitwise.md)。

验证：`cargo fmt -- --check`、`cargo clippy -- -D warnings`、`cargo test -- --test-threads=1` 均通过；全量 1494 个通过、2 个忽略。
