# Dataset Segment Handle Fast Path Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 同段查询直接复用现有段句柄；关闭映射直接报错，不自动重开或重复定位；点读与扫描投影不做第二次索引引用或过滤复核。

**Architecture:** 目录 `RwLock` 统管段的打开、关闭和换代；读取使用拥有型段句柄及短持有的段读锁。读取入口只查一次 dataset 状态，点读在第一次索引段读锁内捕获引用、过滤结果和自定义索引数据，扫描投影直接消费已选条目；与写者无关的独立状态优先用原子。

**Tech Stack:** Rust 2021、`Arc`、`RwLock`、原子状态、现有 mmap 和可控交错测试。

**Spec:** [Dataset 段句柄快路径](../specs/2026-12-30-dataset-segment-handle-fast-path-design.md)。

**Follow-up — 索引退休：**

- [x] 删除纯选段、空范围和包装层的退休检查；在读映射、冷开、发布和实际变更状态时保留检查。公开 Dataset 关闭行为不变。
- [x] 验证退休后空路径正常返回，但旧映射不得读取、冷开不得安装；串行 Rust 测试 1,441 通过、0 失败、2 忽略，格式和 Clippy 检查通过。

**Follow-up — 本地热块：**

- [x] 索引选条并通过过期检查后先探测本地热块；命中不查目录、不加数据段锁、不刷新。缓存未命中仍校验数据映射，首次取得有效段读锁时刷新，同段复用不刷新。
- [x] 验证记录和长度迭代器热块命中时数据映射保持关闭，未命中时旧句柄仍报错；串行 Rust 测试 1,443 通过、0 失败、2 忽略，格式和 Clippy 检查通过。

**Follow-up — 查询入口：**

- [x] 批量查询在入口、惰性查询在创建时裁剪一次 retention 范围；验证后续写入抬升下界不会缩小已开始的扫描。
- [x] 已创建迭代器不检查 Dataset 关闭标记；关闭后的空路径正常结束，已退休段仍拒绝访问。串行 Rust 测试 1,448 通过、0 失败、2 忽略，格式与 Clippy 检查通过。

## Global Constraints

- 当前分支直接修改，不创建 worktree；没有审核确认前不提交。
- 不改公开 API 签名、磁盘格式、forward 写者交接或回调顺序；不添加依赖。
- 不在持目录锁时等待已公开段的锁；复合读锁按索引段 → 数据段。游标不持跨调用 guard 或 mmap 借用。
- 不作全程快照，不透明重试已关闭映射；并发替换、删除或过滤变化不做第二次校验、不触发读取冲突或重试。真实 I/O/格式错误原样暴露，已知 retention 过期仍按未命中处理。

## Files and Review Focus

| 所有者 | 文件与职责 | 必验边界 |
| --- | --- | --- |
| 任务 1 | `src/index/mod.rs`、`src/segment/mod.rs`：目录生命周期与段句柄 | close 以后旧句柄不会复活；sync 失败仍可重试 |
| 任务 2 | `src/index/mod.rs`、`src/query/index_iter.rs`：索引游标与推进 | 同段无目录 lookup；稀疏槽移动不越过未读记录；正反向/连续 filler |
| 任务 3 | `src/dataset.rs`、`src/cache.rs`、`src/query/{iter,length_iter}.rs`：数据句柄、热块和点读 | 热块不能绕过 idle-close；引用在打开数据段时改写返回错误；纯索引无 data lookup |
| 任务 4 | `src/dataset.rs`、设计文档和集成测试 | 活动原子时间不倒退，最后写入 timestamp 完整保留；关闭、retention 和性能验证 |

### Task 1: 唯一的段打开/关闭路径

**Interfaces:** 保留 `IndexReader` / `DataSegmentReader` 作为目录访问入口；为读路径提供 `DataSegmentReader::open_read_segment(&self, absolute_offset: u64) -> Result<OpenDataSegmentReader>`，及 `OpenDataSegmentReader::lock_read(&self) -> Result<SegmentReadGuard<'_>>`、`contains_offset(&self, absolute_offset: u64) -> bool`。`IndexSegmentReader` 使用同样的旧 mmap 失效规则。

- [x] 写聚焦测试：同 key 并发冷开只安装一次；保留索引/数据句柄后 idle-close，旧句柄访问返回 `MmapError`；通过目录再次打开得到可读新句柄，旧句柄仍报错；模拟 sync 失败则旧句柄仍可读。
- [x] 跑 `cargo test --lib idle_close -- --test-threads=1`，记录仍期望自动重开而失败的旧断言。
- [x] 统一同目录 open/install/close/reclaim 的写锁路径。关闭验证当前 generation；未发布的 mmap 不产生第二个可见句柄。删除生产读路径中替代后的 per-entry 重试机制。不把数据 writer 在同一复合操作内已经持有的段锁再次上锁。
- [x] `cargo test --lib index:: -- --test-threads=1`（229 通过）与 `cargo test --lib segment:: -- --test-threads=1`（152 通过），覆盖 cold-open、reclaim、sync 失败和新串行化契约。

### Task 2: 索引游标复用段句柄

**Interfaces:** `IndexEntryPosition` 持有 `IndexSegmentReader`，不再是 `Copy`。普通推进接受 `Option<&IndexEntryPosition>`，返回 `Result<Option<IndexCursorEntry>>`；保存可读位置后从该段按 timestamp 界限继续。批量入口仍接受 bounded `limit`。

- [x] 正反向通过测试计数器验证同段不重新打开、跨段正常定位；已关闭的索引句柄返回 `MmapError`。保留 sparse 槽位移动、continuous filler、过滤和 `i64` 极值覆盖。
- [x] 记录旧断言期望自动重开而失败、逐条游标原先预期每条查目录的差异；另为已启动游标反转方向后不重开旧映射取得独立的 red/green 证据。
- [x] `IndexQueryIterator::next_with` 和 eager 批次共用持句柄的推进路径；从当前段直接 seek，只有读完该段或首次定位才进入目录。用 timestamp 范围约束槽号提示；同方向 `skip` 复用句柄，反方向从另一端剪裁范围并保留普通推进位置。
- [x] `cargo test --lib query:: -- --test-threads=1`（25 通过）、`cargo test --lib index:: -- --test-threads=1`（229 通过），0 失败。

### Task 3: 数据投影与点读只做一次索引选择

**Interfaces:** 消费任务 1 的 `OpenDataSegmentReader`；查询上下文与 `HotBlockCache` 一起保存 `Option<OpenDataSegmentReader>`，取代旧的 `Option<u64>` 最后数据段偏移。缓存结构仍只保存不可变热块，不让全局缓存拥有 mmap 句柄。

- [x] 验证同段及热块命中不再次查数据目录，跨段才定位，纯索引查询不取数据段。并发改写引用不触发冲突，投影消费已选条目，可能返回旧引用或选条时捕获的元数据与较新的完整原地 payload。热块与关闭映射的交互见上方 follow-up。
- [x] 跑上述定向测试，记录旧路径的目录查找、重开或返回新记录的差异。
- [x] 同段从缓存句柄取得段读锁，不再逐条 pin；仅在首次访问或换段时解析数据目录。删除循环重开和重复 dataset 开启检查。点读在第一次索引段读锁内捕获引用、过滤结果和自定义索引数据后释放该锁；扫描数据/长度投影直接消费已选条目，不再复核游标、索引条目或过滤条件。稳定不存在或过期继续返回未命中，旧数据映射不可用返回实际错误，不吞成冲突。
- [x] 变更前实现测试：`cargo test --lib dataset::tests -- --test-threads=1`（183 通过）、`cargo test --test read_operations -- --test-threads=1`（38 通过）、`cargo test --test dataset_lock_boundary_test -- --test-threads=1`（4 通过），0 失败。

### Task 4: 原子活动时间、文档与整体验证

**Interfaces:** 共享状态仍返回 `last_used_at(&self) -> Instant`，公开 getter 不变。所有 Dataset 共享一个懒初始化的时钟基准。创建和 `touch(&self)` 都记录相对基准的无符号纳秒偏移，活动时间的原子读写使用 `Relaxed`，不比较已有值。独立的可替换 cache 引用用 `RwLock<Option<Arc<BlockCache>>>`，不更改全局缓存协议。

- [x] 验证新 Dataset 从共享基准记录创建时间，且 `touch()` 以当前时间覆盖较新的值；保留 `latest_timestamp_does_not_wait_for_dataset_inner`、idle-close 计时和 retention 交错回归。
- [x] 以 `DatasetSharedState` 表达共享所有权，原子记录 API 活动时间，缓存句柄使用 `RwLock`。同步设计文档和本计划。
- [x] 变更前实现验证：`cargo fmt -- --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test -- --test-threads=1`、`git diff --check` 均退出 0；全套 1,424 通过、0 失败、2 忽略。
- [x] 使用两套 `CARGO_TARGET_DIR` 与同一 `bench_dataset_locking`，最终版本与本轮修改前的工作树快照按均衡顺序跑 12 对，24 次均退出 0。

## 第二轮基准结果（变更前）

> **历史数据说明**：Task 4 的全套测试计数与本节第二轮基准均在移除第二次引用/过滤复核之前采集；下面的数字仅保留为变更前历史对照，不代表当前实现。

Apple M4，Rust 1.96.0，release，默认 `scale=1`。基线是已完成第一轮细粒度锁改动的工作树快照，不是 Git HEAD。表中是各自 12 次独立运行的中位数：先跑基线与先跑当前各 6 对。P99 是单次运行 P99 的中位数；四线程点读和历史扫描不采集 P99。

| 负载 | 基线吞吐 | 当前吞吐 | 吞吐变化 | P99 基线 → 当前 |
| --- | ---: | ---: | ---: | ---: |
| 四线程点读 | 1.918 M/s | 2.261 M/s | +17.9% | — |
| 单线程点读 | 3.230 M/s | 3.331 M/s | +3.1% | 0.40 → 0.30 µs |
| 并发写入时的历史扫描 | 18.331 M 条/s | 18.683 M 条/s | +1.9% | — |
| 历史扫描并发尾写 | 474 k/s | 606 k/s | +27.9% | 24.60 → 5.95 µs |
| 单线程写入 | 769 k/s | 825 k/s | +7.2% | 1.00 → 0.50 µs |
| 单生产者 queue push | 719 k/s | 878 k/s | +22.1% | 1.00 → 0.40 µs |
| 四生产者 queue push | 442 k/s | 397 k/s | −10.3% | 55.60 → 57.00 µs |

两种运行顺序下，四线程点读均提升（+26.6% / +15.8%），尾写 P99 均降低（24.60 → 5.95 µs 为合并中位数），历史扫描吞吐基本持平。尾写吞吐、单线程写入和队列吞吐随运行顺序反转；例如四生产者 queue push 为 +9.2% / −16.8%，因此不把合并中位数解释为稳定回退。同样也不把单生产者的合并中位数解释为稳定加速。上述结果对应仍保留选条到投影之间唯一一次锁下复核的变更前实现（用于捕获并发改写，包括原地 custom index patch）；后续已移除该复核，改为选条后直接消费已选引用与已捕获元数据，不再因替换、删除或过滤变化返回读取冲突或重试。
