# DataSet 读写热路径实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 消除 DataSet 点查、扫描和写入中的已确认重复操作。

**Architecture:** 按索引、数据段头、压缩块扫描三条代码线拆分；基准按优化项单独构建快照。公开 API 和磁盘格式不变。

**Tech Stack:** Rust 2021、mmap、现有 Cargo 测试与独立 Release 对照。

**Spec:** [设计](../specs/2026-12-10-dataset-read-write-hot-path-design.md)

## 全局约束

- 保留错误分类、坏槽位处理、retention、索引发布顺序和锁边界；不新增依赖，不提交。
- 各任务先刻画语义并用定向计数或基准记录现状，再写实现；文件测试单线程运行。

## Review Focus

- 畸形槽位或 filler 不被过滤点查返回；惰性重开继续标脏。
- 稀疏空尾段不遮盖更早的物化时间戳；乱序写、回收和重载不破坏段范围约束。
- pending 头截短时不写入任何字段；仅 core 更新继续接受原先允许的头长度。
- 全局缓存拒收单个块、禁用或不存在时，锁内扫描仍只解压同一块一次；可变尾块不命中局部缓存。
- lazy iterator 遇到回收、纠正或段重用时不读陈旧缓存；热缓存 miss 不跳过全局缓存。

## Task 1：索引段与点查（`src/index/{mod,segment}.rs`）

- [ ] 刻画 `find_entry_with_index_filter` 的 match/miss、filler、坏槽位，以及 open/closed/absent 三种段状态，确认重开后有 dirty 通知。
- [ ] 在 `IndexSegment` 增加 crate-private 精确过滤查找，直接从已校验的槽位借用扩展区；在 `open_occupied_index_segment` 改为借用 sink，只在重开成功后克隆。
- [ ] 以旧的全段 max 作为测试 oracle 验证 `latest_materialized_timestamp`：空尾、单段、多段、乱序插入、回收与重载。验证顺序不变量后改反向查找，计数验证正常尾段只检查一个范围。
- [ ] 运行 `cargo test --lib index:: -- --test-threads=1`；分别测过滤命中/不命中、Store 已开段点查/写入、少段/多段稀疏正序写入。

## Task 2：段头（`src/header.rs`、`src/segment/data.rs` 的 pending 更新）

- [ ] 对最小合法 pending 头、只够 core 的头、截断头，比较合并前后错误及输出字节；失败时断言 mmap 未改变。
- [ ] 用单次字段布局校验执行 pending 及 core 写入，保留原字段顺序和标脏时机。独立 `update_file_wrote_position` 不提高最低长度。
- [ ] 运行 `cargo test --lib header:: -- --test-threads=1` 和 `cargo test --lib segment::data:: -- --test-threads=1`；以小 payload pending 追加为独立 Release 对照。

## Task 3：扫描与热缓存（`src/{cache,dataset}.rs`、`src/segment/{mod,data}.rs`、`src/query/`）

- [ ] 先列出局部缓存的生命周期、所有失效路径和调用者；与 Task 2 串行修改 `data.rs`，不调整段头逻辑。
- [ ] 增加解压与探测计数：全局缓存正常、0、无 cache、拒收大块，以及 raw 尾和压缩块边界；同时测 record 与 length 投影。锁内相同块只解压一次；miss 只探测局部热缓存一次。
- [ ] 保持全局命中路径使用弱引用，为锁内扫描增加单块局部所有权；简单点查绕过禁用缓存。若允许跨 `next` 所有权，增加写入、回收和重用的失效测试；不能证明等价就保留原跨调用弱引用行为。
- [ ] 运行 `cargo test --lib query:: -- --test-threads=1`、`cargo test --lib dataset:: -- --test-threads=1` 与相关 segment 测试；分别测全量/长度扫描、缓存正常及禁用/过小、raw 尾和 lazy iterator。

## Task 4：合并验证

- [ ] 审查各任务的增量差异与独立对照；同一锁定 Release harness 交替测量，记录分配次数、累计字节和未插桩耗时范围。
- [ ] 跑 `cargo test -- --test-threads=1`、`cargo fmt -- --check`、`cargo clippy --all-targets -- -D warnings`、`git diff --check`。
- [ ] 更新 `design.md`、`plan.md`、`docs/design/` 对应章节和 `docs/plan/` 验证记录；不提交。

## 执行结果

已执行安全边界内的五项优化；稀疏尾查因无法保证与全段最大值等价而撤回，原逻辑保留并新增回归用例。验证、独立 Release 数据和未覆盖项见[验证记录](../../plan/dataset-read-write-hot-path.md)。
