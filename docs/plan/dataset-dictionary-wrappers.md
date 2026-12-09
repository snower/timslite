# Dataset Dictionary Wrapper Implementation Plan

**Goal:** 在 C ABI、Python、Node.js、Java 和 .NET 中公开 Rust dataset 字典。

**Spec:** [Dataset Dictionary](../design/dataset-dictionary.md)。封装只转换类型、所有权和错误，不维护映射或分配状态，不改 Rust 磁盘格式。已关闭的 dataset 使其字典句柄失效；释放单个字典封装句柄不关闭 dataset。

## 并行工作与功能验证

- [x] `wrapper/cffi`：公开 opaque 字典句柄、`uint32_t` ID、按 ID 顺序的长度明确的 UTF-8 key 和释放接口；crate 检查、26 项测试以及字典和索引过滤的 C 链接测试通过。
- [x] `wrapper/python`：PyO3 `DatasetDictionary`、`open_dictionary` / `key_identifier` / `list_keys`，更新公开导出；cargo 检查和 Python 全量 164 项测试通过（本机用未 strip 的扩展运行）。
- [x] `wrapper/nodejs`：Node-API `DatasetDictionary`、`openDictionary` / `keyIdentifier` / `listKeys`，更新公开导出与类型；cargo 检查、npm 构建和全量 139 项测试通过。
- [x] `wrapper/java`：UniFFI 与 Java facade，`openDictionary` / `keyIdentifier` / `listKeys`，以 `long` 无损表示 `u32`，字典提供 `AutoCloseable`；native 检查和测试、Maven 全量 130 项测试通过。
- [x] `wrapper/dotnet`：UniFFI 与 C# facade，`OpenDictionary` / `KeyIdentifier` / `ListKeys`，以 `uint` 表示 ID，字典提供 `IDisposable`；native cargo 检查和 .NET 全量 139 项测试通过。
- [x] 验证 Store 关闭或释放后持有的旧字典句柄不能继续访问；尤其不能在另一个 Store 取得写锁以后再分配 ID。
- [x] 整体验证：检查各公开入口和生命周期；Rust 全量单线程测试 1106 项通过、2 项忽略；根 crate 格式、Clippy 和 `git diff --check` 通过，不自动提交。

## 回归重点

- 重开后稳定的 ID、按 ID 的列举顺序和错误映射。
- 非 ASCII、空格及 core 允许的内嵌 NUL 不在语言边界被截断或更改。
- 只读可查询，不创建或分配；关闭 dataset 后仍被用户持有的字典句柄必须报错。
