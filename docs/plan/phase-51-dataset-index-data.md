# Phase 51: DataSet 固定长度索引数据

- [x] 确定现有 slot 布局与 Rust DataSet API 契约。
- [x] 索引层支持读写扩展区，验证稀疏插入、移动和分裂保留原数据。
- [x] 新增六个 DataSet API 并保持旧 API 的填零与保留语义。
- [x] 验证持久化、错误长度无副作用、删除与过期语义。

验证：`cargo test -- --test-threads=1`（1025 通过，0 失败，2 跳过）、`cargo fmt -- --check` 和 `cargo clippy -- -D warnings` 均通过。

[设计](../superpowers/specs/2026-12-08-dataset-index-data-design.md) · [实施计划](../superpowers/plans/2026-12-08-dataset-index-data.md)
