# Phase 52: 固定长度索引数据 wrapper

- [x] 确定各 wrapper 的新增接口形状，不修改已有方法或记录类型。
- [x] C ABI：头文件、双缓冲区输出所有权、测试。
- [x] Python：Dataset 方法、公开 API 文档、测试（无独立 `.pyi` 文件）。
- [x] Node.js：Dataset 方法、TypeScript 类型声明、测试。
- [x] Java：UniFFI 与 Java API、重新生成绑定、测试。
- [x] .NET：UniFFI 与 .NET API、重新生成绑定、测试。

验证：C ABI 20 项及 C11 编译链接冒烟测试；Python 135 项；Node.js 122 项；Java 118 项；.NET 119 项，均无失败。

[设计](../superpowers/specs/2026-12-08-wrapper-index-data-design.md) · [实施计划](../superpowers/plans/2026-12-08-wrapper-index-data.md)
