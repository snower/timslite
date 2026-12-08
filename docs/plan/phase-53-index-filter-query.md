# Phase 53: 索引过滤查询

- [x] 确定过滤文档、编译契约以及统一的显式编译参数。
- [x] 编译器与定长数值谓词执行。
- [x] 双向索引游标过滤，保留无过滤路径。
- [x] 六个 Dataset 查询入口及迭代器语义。
- [x] 串行全量验证与架构复核：1069 项通过、0 失败、2 跳过；格式检查和 Clippy 通过。

后续：若基准显示索引扫描开销显著，再考察合并槽头解码与自定义字节访问；各语言 wrapper 不在本期范围内。

[架构](../design/index-filter-query.md) · [Spec](../superpowers/specs/2026-12-08-index-filter-query-design.md) · [Plan](../superpowers/plans/2026-12-08-index-filter-query.md)
