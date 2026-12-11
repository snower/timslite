# DataSet Index Work Reuse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 消除索引遍历、乱序插入和覆盖回退的重复工作。

**Architecture:** 四项可独立测试的局部改动，共享源码的任务串行交接。独立 Release 快照只应用各自任务的增量。

**Tech Stack:** Rust 2021、Cargo、现有 mmap 与单线程测试。

**Spec:** [DataSet 索引读写复用](../specs/2026-12-11-dataset-index-work-reuse-design.md)

## Global Constraints

保持公开 API、磁盘格式、锁边界、retention、错误顺序、payload → index 发布顺序及旧记录与缓存失效行为。不提交、不推送。

## Review Focus

- 计数跨段时严格递增下界；验证较早段范围与下一段重叠、坏槽位先于过滤、`i64::MAX`。
- 稀疏插入编码失败不得移动槽位、增长文件或通知；验证已有槽字节和 padding。
- 稀疏 upsert 候选旧段重开可能改变全段最大值；必须在重开及探测后取值。
- 覆盖失败后仍只写一次 payload，保留隐式扩展区、显式替换和旧条目失效；保留写入后索引失败的既有行为。
- 不使用回退路径的正常正序写入与原地覆盖均作为 Release 对照组。

### Task 1: 按段计数

`src/dataset.rs`、`src/index/mod.rs`，如需要修改 `src/index/segment.rs` 的内部读取辅助。

- [x] 用真实段构造计数等价用例，覆盖稀疏/连续、过滤、删除、最大值、重叠范围及损坏索引。用段定位计数证明一段内多个条目不再逐条定位。
- [x] 保留 `count_visible_index_entries` 的入参和语义，调用 `TimeIndex` 新的 crate-private 逐段计数入口；保留扫描的可失败槽位解码，不触及位图或 lazy cursor。
- [x] 运行 `cargo test --locked --lib dataset:: -- --test-threads=1` 和 `cargo test --locked --lib index:: -- --test-threads=1`。

### Task 2: 稀疏乱序插入去分配

`src/index/{mod,segment}.rs`，在 Task 1 冻结后实施。

- [x] 对隐式/显式扩展区验证确切槽字节与零 padding，断言临时分配路径和验证失败时的文件、槽序、计数不变。
- [x] 让内部稀疏插入不为隐式零值单独分配；已完成全部前置校验且等价时，以固定前缀及借用扩展数据直接写槽。保留已有低层接口和 prelude 创建/同步语义，不为强行直写改变扩容路径。
- [x] 运行单线程 `index::` 定向测试。

### Task 3: 重用 upsert 全段最大值

`src/index/mod.rs`，在 Task 2 冻结后实施。

- [x] 验证正序 upsert 的全段最大值调用从两次降为一次，对候选打开失败和重开后不同范围保留原结果。
- [x] 将稀疏追加的最大值检查与准备写入的内部步骤分离；正常正序写仍检查，upsert 调用已验证步骤。保留真实时间戳和相同错误文本。
- [x] 运行单线程 `index::` 定向测试。

### Task 4: 覆盖回退复用

`src/dataset.rs`、`src/index/{mod,segment}.rs`，在 Task 3 冻结后实施。

此项完成验证但未保留；Release 对照发现原地变长覆盖退化，回退未证实稳定提速。详见[验证记录](../../plan/dataset-index-work-reuse.md)。

- [x] 测真实目标定位次数、普通与自定义索引、稀疏/连续、封块与非尾记录及 filler 回退。检查旧记录失效次数和重开读回结果。
- [x] `correct_write` 仅为等价的已定位真实槽复用位置；保留覆盖失败原分支优先级，不改变校验/失败相对 payload 发布的时机。不安全的子路径按原流程运行。
- [x] 运行单线程 `dataset::`、`index::` 定向测试。

### Task 5: 实测及收尾

- [x] 锁定同一 harness，以 `c8199d3` 为起点独立测四项；计数多段有/无过滤、乱序插入隐式/显式扩展区、稀疏正序 upsert 短/长历史、覆盖回退及原地对照；独立统计时间与分配。记录未确认或未采用的方案。
- [x] 复审单项和合并源码；撤回覆盖回退候选后运行 `cargo test --locked -- --test-threads=1`、`cargo fmt -- --check`、`cargo clippy --locked --all-targets -- -D warnings`、`git diff --check`。
- [x] 更新 `design.md`、`plan.md`、专题设计与验证记录，不提交。
