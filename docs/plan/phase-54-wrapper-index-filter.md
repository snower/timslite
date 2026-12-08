# Phase 54: 索引过滤查询 wrapper

- [x] 确定原生对象和 C UTF-8 JSON 的编译入口。
- [x] 共用 JSON 解析器及精确数值转换。
- [x] 五个 wrapper 的编译、查询、公开声明与运行测试。
- [x] 本地跨语言验证：C ABI 22 项及 C 链接测试、Python 151 项、Node.js 132 项、Java 123 项、.NET 129 项、共用解析器 9 项，均通过。

共用 JSON 解析器是供仓库内构建使用的不可发布 path crate。已检查其包文件清单；未执行各平台发布包或发布流程。

[Spec](../superpowers/specs/2026-12-08-wrapper-index-filter-design.md) · [Plan](../superpowers/plans/2026-12-08-wrapper-index-filter.md)
