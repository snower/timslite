# Dataset 细粒度锁 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 同 dataset 的读取与 forward 写入通过段锁重叠，且不损失索引、关闭和刷盘正确性。

**Architecture:** 先把公开提交水位迁出全局互斥边界，再建立独立目录与 mmap 锁，最后将写路径交接到两个 dataset 写者锁。各阶段保留未迁移路径的旧同步，不能形成既不受旧锁也不受新锁保护的路径。

**Tech Stack:** Rust 2021、`Arc`、原子状态、`Mutex` / `RwLock`、当前 mmap 实现、Rust 测试。

**Spec:** [重构规格](../specs/2026-12-29-dataset-fine-grained-locking-design.md)；[完整架构](../../design/dataset-fine-grained-locking.md)。

## Global Constraints

- 当前分支直接修改；按仓库规则不在审核确认前提交。无 public API 或磁盘格式迁移，不引入新依赖或 WAL。
- 同步操作必须先处理 data 再处理依赖它的 index；关闭不能重新开放已撤销的句柄。
- 现有可见性契约、错误处理及恢复入口通过全套 `cargo test -- --test-threads=1` 验证。实现者只跑本任务的聚焦测试；集成者在阶段收敛后跑全套。`cargo fmt -- --check`、`cargo clippy -- -D warnings` 与 `git diff --check` 作为阶段门槛。

## Review Focus

| 风险 | 验证 |
| --- | --- |
| 空水位或 `i64::MIN` 被误当作哨兵 | Task 1：空值、极值、删除和重开。 |
| 读旧索引与可变 payload 拼接 | Task 2：暂停索引解析，交错 correction、delete、cache hit 后继续查。 |
| 旧句柄在 idle-close、retention 或 close 后重开 | Task 2/3：暂停取得句柄后的 mmap 访问；区分可重开与永久关闭。 |
| 两个 queue push 分配同一 timestamp 或索引发布倒序 | Task 3：并发 push 与手动 timestamp；用测试挂点控制准备与发布顺序。 |
| flush 把引用发到磁盘，但数据仍未同步 | Task 3：在首次数据同步和索引同步之间制造写入，断言 flush 不对后提交引用先同步。 |

### Task 1: 原子提交水位

**Files:** `src/dataset.rs`；`docs/design/dataset-fine-grained-locking.md`；实施状态汇总 `design.md`、`plan.md`。

**Interfaces:** 保留 `DataSet::latest_written_timestamp(&self) -> Option<i64>`。内部使用由同一 dataset 实例共享的 `CommittedTimestamp::load(&self) -> Option<i64>` / `publish(&self, timestamp: i64)`；在旧锁仍串行写入的阶段不新增准备水位。

- [x] 测试 `latest_timestamp_does_not_wait_for_dataset_inner`：在主线程持旧 dataset guard 时，clone 的 getter 通过有界 channel 返回期望值。解除 guard 后 join。覆盖空值、首次写 `i64::MIN`、推进到 `-1`、删除最新记录；复用已有的 reopen 恢复测试。
- [x] 运行精确测试并确认旧实现因 getter 被阻塞失败：`cargo test --lib dataset::tests::latest_timestamp_does_not_wait_for_dataset_inner -- --exact --test-threads=1` → exit 101 (`Err(Timeout)`)。
- [x] 以原子状态共享已提交水位；创建和打开初始化同一份状态，索引成功后、queue 和 journal 之前发布。旧的读、写、关闭同步和 `read_latest*` 一致性保持不变。
- [x] `cargo test --lib latest -- --test-threads=1` → 21 passed；全套 `cargo test -- --test-threads=1`、`cargo fmt -- --check`、`cargo clippy -- -D warnings`、`git diff --check` → exit 0。此阶段仅迁移水位，不是 read/query 锁迁移。

### Task 2: 段句柄、目录与读路径

**Files:** `src/index/{mod,segment}.rs`、`src/segment/{mod,data}.rs`、`src/dataset.rs`、`src/query/iter.rs` 及读路径相关模块；同步 `docs/design/{memory-and-concurrency,dataset-operations,query-iterator,background-and-cache}.md` 的已落地行为。

**Interfaces:** 管理器按段键解析拥有型 `Arc` 句柄，目录不返回 mmap 借用；读 API 仍返回原来的拥有型数据。跨段读验证使用 `index → data` 的锁顺序，或证明等效的版本验证；此任务确定具体私人接口后，才能把依赖交给流水线。

- [x] 第一个纵向切片：将 DataSegmentSet 的打开项改为 `Arc<RwLock<DataSegment>>`。`DataSet::read` 在旧 mutex 下做入口检查和索引查找，取得 data 段读锁后释放 dataset mutex，再读取 payload。`historical_point_read_does_not_block_tail_write` 在基线超时、改动后通过；`cargo test --test dataset_lock_boundary_test -- --test-threads=1` → 2 passed；集成全套 → 1327 passed，2 ignored。其余 API 继续持旧锁。过渡限制：访问同一历史段并刷新活动时间的读者可能间接阻塞其他段写入。
- [x] `historical_queries_do_not_wait_for_either_writer`、`point_read_relocates_replaced_entry_and_hides_deleted_entry` 和 `range_projection_rechecks_stale_slots_after_idle_close` 覆盖写者不阻塞读侧、引用变更、idle 重开和永久关闭。
- [x] `reclaim_between_index_lookup_and_data_pin_returns_an_expired_miss` 在读到索引后推进 retention 并删除旧数据文件；点读返回未命中，已创建的迭代器跳过过期记录。数据 pin 错误在重新确认索引和 retention 后才可能对外返回，不按错误文本吞掉真实 I/O 错误。
- [x] 建立稳定段标识、段内状态锁、可重开与永久关闭/退休的状态。同一 mmap 通过同一段句柄协调读写。
- [x] 已映射数据段刷新访问时间无需 mmap 写锁。`test_open_segment_access_refresh_does_not_need_write_guard` 在旧实现超时、修正后通过；idle-close 在段写锁内重新判断是否到期。
- [x] `DataSegmentSet` 目录与段锁分开；`pin_point_read(&self)` 用拥有型段句柄，打开已关闭段时按同一目录项协调，安装时复核身份。数据段聚焦测试 81 passed，覆盖同段冷打开、共享查找和回收后旧句柄不重开。
- [x] `DataSegmentReader` 持有真实共享目录并可独立于 data 写者使用；聚焦测试 84 passed，新增历史段冷打开与 tail 写入重叠、撤销时拒绝冷打开发布及后续查找。永久撤销尚未接入 Dataset API。
- [x] `PinnedPointRead` 取得段读锁后区分 idle-close 失效（可重试）与永久撤销（拒绝访问），不在段锁内重开映射。数据段聚焦测试 86 passed。
- [x] 活动时间、有效 retention 和永久关闭标记由 facade 和写者共享；`last_used_at_and_retention_window_do_not_wait_for_dataset_inner` 及 `closed_read_rejects_without_waiting_for_dataset_inner` 记录了旧实现超时与修正后的通过。关闭清理和写锁边界尚未改变。
- [x] `DataSet` 持有两个共享读目录，点读与范围读不取得写者锁；payload 投影复核索引引用。
- [x] `read`、`read_latest` 和 `read_exist` 已使用 detached 目录。点读不等待旧锁（旧实现超时，修正后通过），并在索引被移动或删除时重新定位；永久 close 撤销数据/索引读句柄，失败后清理可重试，Store 只在成功后收到一次通知。
- [x] `IndexSegment` 槽位读使用共享引用，不再自行打开关闭的映射。`slot_reads_do_not_reopen_a_closed_mapping` 在基线失败，修正后独立索引模块测试 187 passed。`TimeIndex` 仍负责懒打开。
- [x] `TimeIndex` 目录打开项持有 `Arc<RwLock<IndexSegment>>`；仍在旧 Dataset mutex 内访问目录。`segment_handle_blocks_concurrent_write_and_stale_handle_fails_after_idle_close` 通过，验证同段写锁等待读锁、旧句柄不能访问已关闭映射、目录可重开并获得有效映射。
- [x] `PreparedIndexDataUpdate<'_>` 只在段写锁保护的 scoped callback 内存在，`correct_write` 回退在回调与 guard 退出后执行。数据段、索引段和队列合并后的全套验证：1331 passed、2 ignored；fmt、Clippy、diff check 通过。
- [x] 已映射索引段刷新访问时间不再请求段写锁。`access_refresh_does_not_wait_for_index_segment_readers` 旧实现超时（exit 101），修正后通过；索引聚焦测试 189 passed。
- [x] `TimeIndex` 独立目录锁及按条目协调冷打开已落地；点查可使用共享引用并返回拥有型 `PinnedIndexEntry`。索引聚焦测试 191 passed，覆盖同段冷打开只映射一次且不阻塞其他段，及旧 reader 遇到 idle-close 时失败。此阶段尚无独立于写者的持久目录读句柄。
- [x] 独立读路径辨别可重开的映射、已摘除条目和真实格式错误；索引 idle-close 在段写锁内复核活动与 dirty 状态。
- [x] 点读、缓存命中、批量查询与惰性 iterator 均复核索引引用；保留精确 timestamp、过滤、filler 和 retention，纯索引统计不读 payload。

### Task 3: 两阶段写入、后台与关闭

**Files:** `src/dataset.rs`、`src/queue/mod.rs`、相关管理器与 Store 后台调用，`docs/design/{dataset-operations,background-and-cache,journal}.md`，阶段汇总。

**Interfaces:** 复用 Task 1 提交水位和 Task 2 段句柄。两个写者锁的唯一交接顺序与 spec 第 4 条一致；没有 `index writer → data writer` 的入口。`close` 在资源边界拒绝对旧实例的继续访问。

- [x] 队列溢出先独立保护：`queue_push_rejects_timestamp_overflow_without_overwriting_latest` 在 HEAD 基线返回 `Ok(i64::MAX)`，测试 exit 101；原有互斥边界内改为 checked allocation 后通过。`queue_push_allocates_distinct_timestamps_under_contention` 在基线和当前实现均通过；接入流水线后须复验并增加确定性交错覆盖。
- [x] 拆开有序的 queue waiter 唤醒与外部 callback；`queue_callbacks_do_not_hold_dataset_writer_locks` 覆盖普通 queue 和 Journal 回调重入。

- [x] `forward_pipeline_overlaps_payload_and_orders_index_before_latest` 验证可重叠的准备及发布顺序；并发 push、 retained iterator 关闭及 data flush 失败后不得先完成 index 的验证分别见集成、生命周期和 flush 测试。
- [x] 普通递增写入流水线在取得索引写者锁后读取连续 filler 的提交基准。稀疏/连续安全失败留下不可见空洞；commit 顺序与 waiter/Journal 顺序保持一致。**（历史证据：连续 filler 续填基准已改为触达边界分段实际已发布 `wrote_count`；提交水位仅作业务水位与有序发布。）**
- [x] 选用保守策略：进入索引变更阶段后失败则拒绝后续写入，不尝试继续部分 filler；`forward_writer_poisons_instance_after_uncertain_publish_error` 与 `uncertain_index_publication_failure_fences_slow_and_forward_mutations` 覆盖该边界。重开仍沿用原格式和索引尾部恢复，不提供严格崩溃事务。**（历史证据：该保守 fence 已被 [2026-12-30 索引发布恢复](2026-12-30-index-publication-resume.md) 取代；当前设计不再拒绝后续写入或要求重开。）**
- [x] 数据与索引归档 sink 共用短持有的 state 锁，轮换保持原有 state 同步协议。
- [x] 仍在旧串行边界内时，数据与索引归档 sink 共用独立同步的 state 句柄。`shared_state_data_and_index_archive_sinks_persist_both_domains` 和 `write_rollover_persists_data_and_index_archive_state_on_reopen` 覆盖 state 文件及真实数据/索引换段后的持久化。
- [x] 仅排队的 queue ACK flush 使用独立的 flush sink，不进入 Dataset mutex。`enqueue_queue_state_flush_does_not_wait_for_dataset_inner` 基线超时（exit 101），修正后通过；flush 聚焦测试 21 passed。
- [x] 同步 drain、错误重排队及 data→index 顺序放在两个写者锁定义的稳定边界内；`flush_retains_failed_and_unattempted_targets_for_retry` 覆盖队列重排及失败回排。
- [x] 接入段关闭、目录撤销、缓存和后台同步；`close_during_forward_handoff_preserves_only_published_indexes` 覆盖发布前后关闭与重开，清理失败后旧句柄仍被撤销。
- [x] 集成者运行全套验证，复核写者交接、关闭、刷盘和回调边界，并使用隔离构建比对相同负载。结果见下文。

### Task 2A: 索引独立读句柄、共享 base 与退休竞态

**Files:** `src/index/mod.rs`、`src/index/segment.rs`；同步 `docs/superpowers/specs/2026-12-29-dataset-fine-grained-locking-design.md` 本切片规格。

**Interfaces:** `TimeIndex::reader() -> IndexReader`；`IndexReader` clone 共享 `IndexDirectory`、连续模式 `base_timestamp` 和退休状态；`IndexReader::pin_entry` / `with_checked_entry`，`IndexSegmentReader::lock_checked_entry` 在索引段读锁内重读精确条目并执行 callback；`IndexReader::retire` 为内部永久撤销入口。不改变 Dataset API。

- [x] 连续模式 `base_timestamp` 迁入共享目录状态；`TimeIndex` 兼容字段只作镜像，查找统一读取共享事实源；覆盖初始 `None`、首次写入设置、`i64::MIN` 和 clone 可见性。
- [x] 抽出目录级 cold-open 协调供读写路径共用；现有 Open 句柄映射缺失时不再 `ensure_open` 重映射，而是重新解析目录；覆盖 writer/reader 同 key 并发只产生一份映射及旧句柄不重映射。
- [x] 新增 `IndexReader`/`IndexSegmentReader` checked guard 接口；callback 只在索引段读锁内执行且不持有目录锁，映射缺失、锁毒化、退休返回 `Result` 错误。
- [x] 目录退休原子拒绝新 lookup/install 并废弃未完成 cold-open claim；测试覆盖退休后查找、创建安装及 paused cold-open 安装被拒。
- [x] 修复 `reclaim_expired_segments`：目录写锁内按原 closed gate 身份核验并摘除 generation，再删除文件；测试覆盖重开为 Open 时保留、paused cold-open 被协调放弃、旧句柄不重开。
- [x] 仅运行聚焦 `cargo check --all-targets`、`cargo test --lib index:: -- --test-threads=1`（200 passed）、`cargo fmt -- --check`、`git diff --check`；不跑全套、不提交。

## 集成验证与基准

`cargo fmt -- --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test -- --test-threads=1`、`git diff --check` 均 exit 0；Rust 测试 1413 通过、0 失败、2 忽略。

对照 `10dfa26d77b9c415a86084de16c02455e6e5a88f`。两份源码使用相同的 benchmark harness、不同的 `CARGO_TARGET_DIR`，交替运行 `cargo bench --bench bench_dataset_locking` 各三次。下表为各次报告值的中位数；默认规模、128 B payload、稀疏索引、不触发受测 tail 换段，关闭 journal 和后台线程。不能代表 wrapper、换段或其他负载。

| 场景 | 基线 | 重构后 | 变化 |
| --- | ---: | ---: | ---: |
| 单线程写入（ops/s） | 728,199 | 917,043 | +25.9% |
| 单线程点读（ops/s） | 5,910,037 | 3,117,442 | −47.3% |
| 四线程点读（ops/s） | 1,520,927 | 2,029,452 | +33.4% |
| 并发历史扫描（records/s） | 31,599,656 | 17,621,714 | −44.2% |
| 同时进行的 tail 写入（ops/s） | 434,295 | 516,102 | +18.8% |
| 同时进行的 tail 写入 P99（µs） | 1.4 | 20.2 | 变高 |
| 单线程 queue push（ops/s） | 755,155 | 942,096 | +24.8% |
| 四生产者 queue push（ops/s） | 761,562 | 368,961 | −51.6% |
| 四生产者 queue push P99（µs） | 46.0 | 59.8 | 变高 |

并行点读与扫描并发时的 tail 写入吞吐获益；单线程点读、历史扫描吞吐和多生产者 queue 退化。此重构解除 dataset 级读写串行，不是所有负载的无回退优化。
