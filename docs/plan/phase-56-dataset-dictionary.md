# Dataset Dictionary Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 为 dataset type 内的命名字典提供持久、稳定的 `u32` 业务 key ID。

**Architecture:** `DataSetInner` 的 registry 只负责打开、复用和关闭；每个 `DatasetDictionary` 直接持有带独立 `RwLock` 的共享状态。首次打开加载追加文件，新映射在持久化后发布。

**Tech Stack:** Rust 2021、标准库 `HashMap` 和文件 I/O、现有 Store 与 dataset 生命周期。

**Spec:** [Dataset Dictionary](../design/dataset-dictionary.md)

## Global Constraints

首版仅 Rust API，不加依赖、字典文件锁、反向常驻数组、wrapper 或 journal 事件；复用现有 Store 写入排他。使用当前分支，审核前不提交。

## Review Focus

- 大小写不同的文件名不能变成两个内存状态指向同一文件。
- 写入或同步出错后，不用旧映射分配下一 ID。
- 重新加载的完整行和损坏半行不能用相同方式处理。
- 只读模式不创建任何缺失字典，已加载快照不实时刷新。
- dataset close、rename、drop 后，旧句柄不能写入原路径或重建路径；重复关闭旧实例不能使新实例从 Store registry 脱离。

## Rust 核心与验证

- [x] 在 `tests/dataset_dictionary_test.rs` 先覆盖分配顺序、重开、别名、并发、快照、坏文件和 stale handle；运行 `cargo test --test dataset_dictionary_test -- --test-threads=1`，确认缺少 API 时为红。
- [x] 在 `src/dictionary.rs` 实现 `DatasetDictionary::key_identifier(&self, key: &str) -> Result<u32>` 和 `list_keys(&self) -> Result<Vec<String>>`；覆盖写结果不确定、恢复完整行与拒绝半行。
- [x] 在 `src/dataset.rs` 实现 `DataSet::open_dictionary(&self, dictionary_name: &str) -> Result<DatasetDictionary>`，挂接共享 registry；从 `src/lib.rs` 导出 `DatasetDictionary`。
- [x] 回归高频查询：占用 dataset mutex 时，已经打开的字典仍能读取已有 key；将字典路径、读写锁和失效状态放入字典共享 `Inner`，关闭 dataset 时经字典写锁同步失效。
- [x] 运行字典集成测试及写入失败的模块测试；再运行 `cargo test -- --test-threads=1`、`cargo fmt -- --check`、`cargo clippy -- -D warnings` 和 `git diff --check`。
- [x] 更新设计及计划状态；审核前不提交。

macOS 验证：全量测试 1105 通过、2 忽略；格式、Clippy 和 diff 检查通过。写入故障测试覆盖半行和同步失败后的完整行，不模拟物理掉电。非 Unix 环境不承诺新建目录项的掉电持久性。
