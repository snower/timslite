# Phase 58：过滤点读与纯索引计数

- [x] 同步读操作及索引过滤设计。
- [x] 实现四个带已编译索引过滤器的点读 API。
- [x] 实现 `count` 与 `count_with_index_filter`，不读取数据段。
- [x] 验证宽度错误、latest 不回退、删除 / filler、retention、跨段及时间戳边界。

验证：`cargo fmt -- --check`、`cargo clippy -- -D warnings`、`cargo test -- --test-threads=1` 均通过；全量 1132 个通过、2 个忽略，其中 11 个为本阶段新增用例。

Wrapper 跟进：见[接口契约](../superpowers/specs/2026-12-10-wrapper-index-filter-read-count-design.md)和[实现计划](../superpowers/plans/2026-12-10-wrapper-index-filter-read-count.md)。
