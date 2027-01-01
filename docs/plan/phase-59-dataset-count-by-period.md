# Phase 59：Rust DataSet 按周期计数

- [x] 更新读操作、索引扫描与索引过滤设计。
- [x] 实现两个 Rust `DataSet` 按周期计数 API，复用可见索引扫描，不访问数据段。
- [x] 验证闭区间、负时间戳、跨段合并、过滤与 retention、错误边界及索引专用读取。

参见 [Spec](../superpowers/specs/2027-01-01-dataset-count-by-period-design.md) 和[实施计划](../superpowers/plans/2027-01-01-dataset-count-by-period.md)。

验证：`cargo fmt -- --check`、`cargo clippy -- -D warnings`、`cargo test -- --test-threads=1` 均通过；全量 1488 个通过、2 个忽略。
