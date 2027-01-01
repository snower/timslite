# timslite 开发计划

> 基于 design.md 详细设计  
> 目标: 完成标准 Rust 时序数据存储库; C ABI 由独立 `wrapper/cffi` (`timslitecffi`) 提供

---

## 计划状态总览

| Phase | 描述 | 状态 | 详情 |
|-------|------|------|------|
| 1 | 项目骨架 + 基础工具 | ✅ 完成 | [phase-01-skeleton.md](docs/plan/phase-01-skeleton.md) |
| 2 | 文件头 + Block 核心 | ✅ 完成 | [phase-02-header-block.md](docs/plan/phase-02-header-block.md) |
| 3 | DataSegment 写入/读取 | ✅ 完成 | [phase-03-datasegment.md](docs/plan/phase-03-datasegment.md) |
| 4 | 时间索引系统 | ✅ 完成 | [phase-04-time-index.md](docs/plan/phase-04-time-index.md) |
| 5 | DataSegmentSet + DataSet | ✅ 完成 | [phase-05-dataset.md](docs/plan/phase-05-dataset.md) |
| 6 | Store 门面 + 后台任务 | ✅ 完成 | [phase-06-store-bg.md](docs/plan/phase-06-store-bg.md) |
| 7 | FFI 接口 | ✅ 完成 | [phase-07-ffi.md](docs/plan/phase-07-ffi.md) |
| 8 | 集成测试 + 性能调优 | ⚠️ 核心完成, 待benchmarks | [phase-08-tests-perf.md](docs/plan/phase-08-tests-perf.md) |
| 9 | 读缓存池 (BlockCache) | ✅ 完成 | [phase-09-blockcache.md](docs/plan/phase-09-blockcache.md) |
| 10 | 索引连续存储 | ✅ 完成 | [phase-10-continuous-storage.md](docs/plan/phase-10-continuous-storage.md) |
| 11 | 连续模式 O(1) 查询优化 | ✅ 完成 | [phase-11-o1-optimization.md](docs/plan/phase-11-o1-optimization.md) |
| 12 | 分段懒分配 + 倍率扩容 | ✅ 完成 (含4项集成测试) | [phase-12-lazy-allocation.md](docs/plan/phase-12-lazy-allocation.md) |
| 13 | 查询迭代器 + HotBlockCache | ✅ 完成 | [phase-13-query-iterator.md](docs/plan/phase-13-query-iterator.md) |
| 14 | create_dataset Builder 优化 | ✅ 完成 | [phase-14-dataset-config-builder.md](docs/plan/phase-14-dataset-config-builder.md) |
| 15 | Header State 分化 | ✅ 完成 | [phase-15-header-state-split.md](docs/plan/phase-15-header-state-split.md) |
| 16 | 数据保留 (Retention) | ✅ 完成 | [phase-16-data-retention.md](docs/plan/phase-16-data-retention.md) |
| 17 | 纠正写入 (Correction Write) | ✅ 完成 | [phase-17-correction-write.md](docs/plan/phase-17-correction-write.md) |
| 18 | 乱序写入与删除 (Out-of-Order Write & Delete) | ✅ 完成 | [phase-18-out-of-order-write-and-delete.md](docs/plan/phase-18-out-of-order-write-and-delete.md) |
| 19 | 单时间戳读取 (Single Timestamp Read) | ✅ 完成 | [phase-19-single-timestamp-read.md](docs/plan/phase-19-single-timestamp-read.md) |
| 20 | 最新时间戳读取 (Latest Timestamp Read) | ✅ 完成 | [phase-20-latest-timestamp-read.md](docs/plan/phase-20-latest-timestamp-read.md) |
| 21 | 后台任务手动执行 (Manual Background Execution) | ✅ 完成 | [phase-21-manual-bg-execution.md](docs/plan/phase-21-manual-bg-execution.md) |
| 22 | Manual Background Python Wrapper | ✅ 完成 | [phase-22-manual-bg-python-wrapper.md](docs/plan/phase-22-manual-bg-python-wrapper.md) |
| 23 | Record 长度编码升级为 u32 | ✅ 完成 | [phase-23-record-length-u32.md](docs/plan/phase-23-record-length-u32.md) |
| 24 | 连续索引稀疏 filler 分段 | ✅ 完成 | [phase-24-sparse-continuous-index.md](docs/plan/phase-24-sparse-continuous-index.md) |
| 25 | Header 可变长度 (P0-3 修复) | ✅ 完成 | [phase-25-header-variable-length.md](docs/plan/phase-25-header-variable-length.md) |
| 26 | GitHub Actions CI/CD | ✅ 完成 | [phase-26-github-actions-ci.md](docs/plan/phase-26-github-actions-ci.md) |
| 27 | Queue 模块 (DatasetQueue + Consumer) | ✅ 完成 (含完整测试) | [phase-27-queue-module.md](docs/plan/phase-27-queue-module.md) |
| 28 | Journal 变更日志 (`.journal/logs`) | ✅ 完成 | [phase-28-journal.md](docs/plan/phase-28-journal.md) |
| 29 | Dataset Append API + Journal `0x13` | ✅ 完成 | [phase-29-dataset-append.md](docs/plan/phase-29-dataset-append.md) |
| 30 | Dataset 读操作优化 | ✅ 完成 | [phase-30-dataset-read-operations.md](docs/plan/phase-30-dataset-read-operations.md) |
| 31 | Store API - Dataset 枚举 | ✅ 完成 | [phase-31-store-api-listing.md](docs/plan/phase-31-store-api-listing.md) |
| 32 | Dataset Inspect API | ✅ 完成 | [phase-32-dataset-inspect.md](docs/plan/phase-32-dataset-inspect.md) |
| 33 | Dirty Segment Flush Queue | ✅ 完成 | [phase-33-dirty-flush-queue.md](docs/plan/phase-33-dirty-flush-queue.md) |
| 34 | Ordered Segment Registry | ✅ 完成 | [phase-34-ordered-segment-registry.md](docs/plan/phase-34-ordered-segment-registry.md) |
| 35 | Dataset Identifier | ✅ 完成 | [phase-35-dataset-identifier.md](docs/plan/phase-35-dataset-identifier.md) |
| 36 | Journal 专用无索引存储 | ✅ 完成 | [phase-36-journal-dedicated-storage.md](docs/plan/phase-36-journal-dedicated-storage.md) |
| 37 | Journal Record TV Format | ✅ 完成 | [phase-37-journal-record-tv-format.md](docs/plan/phase-37-journal-record-tv-format.md) |
| 38 | zstd Frame Checksum | ✅ 完成 | [phase-38-zstd-frame-checksum.md](docs/plan/phase-38-zstd-frame-checksum.md) |
| 39 | Dataset Journal Toggle | ✅ 完成 | [phase-39-dataset-journal-toggle.md](docs/plan/phase-39-dataset-journal-toggle.md) |
| 40 | Dataset Inspect State Cache | ✅ 完成 | [phase-40-dataset-inspect-state.md](docs/plan/phase-40-dataset-inspect-state.md) |
| 41 | Queue Consumer Retry / Visibility Timeout | ✅ 完成 | [phase-41-queue-consumer-retry.md](docs/plan/phase-41-queue-consumer-retry.md) |
| 42 | Rust Public API Boundary | ✅ 完成 | [phase-42-rust-public-api-boundary.md](docs/plan/phase-42-rust-public-api-boundary.md) |
| 43 | Index Entry Timestamp Delta | ✅ 完成 | [phase-43-index-entry-delta.md](docs/plan/phase-43-index-entry-delta.md) |
| 44 | Queue Poll Callback | ✅ 完成 | [phase-44-queue-poll-callback.md](docs/plan/phase-44-queue-poll-callback.md) |
| 45 | Store Read-only Lock | ✅ 完成 | [phase-45-store-read-only-lock.md](docs/plan/phase-45-store-read-only-lock.md) |
| 46 | Rust API 简化与 C ABI Wrapper 拆分 | ✅ 完成 | [phase-46-rust-api-simplify-cffi-split.md](docs/plan/phase-46-rust-api-simplify-cffi-split.md) |
| 47 | 不兼容存储格式重设计 | ⏳ 待实现 | [phase-47-storage-format-redesign.md](docs/plan/phase-47-storage-format-redesign.md) |
| 48 | Wall-clock Retention Timestamp Units | ⏳ 待实现 | `timestamp_units_per_seconds` 配置、持久化、retention 与 wrapper 同步 |
| 49 | Compact Index | ✅ 完成 | [phase-49-compact-index.md](docs/plan/phase-49-compact-index.md) |
| 50 | 稀疏索引乱序补点 | ✅ 核心已实现 | [phase-50-sparse-index-backfill.md](docs/plan/phase-50-sparse-index-backfill.md) |
| 50 后续 | 稀疏满段补点扩容替代分裂 | ✅ 已实现 | [phase-50-sparse-backfill-growth.md](docs/plan/phase-50-sparse-backfill-growth.md) |
| 51 | DataSet 固定长度索引数据 | ✅ 完成 | [phase-51-dataset-index-data.md](docs/plan/phase-51-dataset-index-data.md) |
| 52 | 固定长度索引数据 wrapper | ✅ 完成 | [phase-52-wrapper-index-data.md](docs/plan/phase-52-wrapper-index-data.md) |
| 53 | 索引过滤查询 | ✅ 完成 | [phase-53-index-filter-query.md](docs/plan/phase-53-index-filter-query.md) |
| 54 | 索引过滤查询 wrapper | ✅ 完成 | [phase-54-wrapper-index-filter.md](docs/plan/phase-54-wrapper-index-filter.md) |
| 55 | 过滤字段默认大端与时间戳取模 | ✅ 完成 | [phase-55-index-filter-timestamp-modulo.md](docs/plan/phase-55-index-filter-timestamp-modulo.md) |
| 56 | Dataset Dictionary | ✅ Rust 核心完成 | [phase-56-dataset-dictionary.md](docs/plan/phase-56-dataset-dictionary.md) |
| 57 | 定长索引数据编解码 | ✅ 核心与各语言 wrapper 完成 | [phase-57-index-struct.md](docs/plan/phase-57-index-struct.md) |
| 58 | Rust 过滤点读与范围计数 | ✅ 完成 | [phase-58-index-filter-read-count.md](docs/plan/phase-58-index-filter-read-count.md) |
| 58 后续 | 各语言 wrapper 过滤点读与范围计数 | ✅ 完成 | [wrapper 实现计划](docs/superpowers/plans/2026-12-10-wrapper-index-filter-read-count.md) |
| 59 | Rust DataSet 按周期计数 | ✅ 完成 | [phase-59-dataset-count-by-period.md](docs/plan/phase-59-dataset-count-by-period.md) |
| 60 | 索引字段位过滤 | ✅ 完成 | [phase-60-index-filter-bitwise.md](docs/plan/phase-60-index-filter-bitwise.md) |
| 59–60 后续 | 各语言 wrapper 周期计数与位过滤 | ✅ 完成 | [实施计划](docs/superpowers/plans/2027-01-01-wrapper-period-count-bitwise.md) |
| 51 后续 | Rust 索引专用读写与 Journal 扩展 | ✅ 已实现 | [实施 checklist](docs/plan/dataset-index-data-io.md) |
| 52 后续 | 各语言 wrapper 索引专用读写 | ✅ 已实现 | [实施 checklist](docs/superpowers/plans/2026-12-22-wrapper-index-data-io.md) |
| 56 后续 | Dataset Dictionary 语言封装 | ✅ 完成 | [dataset-dictionary-wrappers.md](docs/plan/dataset-dictionary-wrappers.md) |
| PY | Python Package (PyO3) | ✅ 完成 | [wrapper/python/plan.md](wrapper/python/plan.md) |
| NODE | Node.js Package (Node-API) | ✅ 完成 | [wrapper/nodejs/plan.md](wrapper/nodejs/plan.md) |
| JAVA | Java Package (UniFFI) | ✅ 完成 | [wrapper/java/plan.md](wrapper/java/plan.md) |
| DOTNET | .NET Package (UniFFI) | ✅ 完成 | [wrapper/dotnet/plan.md](wrapper/dotnet/plan.md) |

---

## 待完成事项

### 存储加固与性能调整

- [x] Dataset 细粒度锁：独立读路径、双写者锁流水线和可撤销的关闭协议。见[设计](docs/design/dataset-fine-grained-locking.md)、[规格](docs/superpowers/specs/2026-12-29-dataset-fine-grained-locking-design.md)及[实施计划与基准](docs/superpowers/plans/2026-12-29-dataset-fine-grained-locking.md)。
- [x] Dataset 段句柄快路径：同段复用句柄，关闭映射直接报错且不自动重开；点读与扫描投影在选条后不再做第二次索引引用或过滤复核，并发替换、删除或过滤变化不触发读取冲突或重试。见[规格](docs/superpowers/specs/2026-12-30-dataset-segment-handle-fast-path-design.md)及[实施计划与基准](docs/superpowers/plans/2026-12-30-dataset-segment-handle-fast-path.md)。
- [x] 将索引退休检查收敛到映射访问和状态变更的边界，保留未命中及空结果路径的正常返回。
- [x] 查询先探测本地不可变热块，命中不访问数据 mmap；未命中时保留旧映射错误和同段复用规则。
- [x] 范围查询在入口固定 retention 下界；已创建迭代器仅在段访问时检查退休，关闭后的空路径可正常结束。
- [x] Dataset 索引发布恢复：移除发布失败标记与重开要求；`mutate_record_with` 只在数据写者锁下通过 `begin_read` 检查关闭，`close()` 等待写者锁后解除映射；连续补填从边界分段的 `wrote_count` 续填，提交水位保持业务水位与有序发布。见[设计](docs/design/dataset-fine-grained-locking.md)及[实施计划](docs/superpowers/plans/2026-12-30-index-publication-resume.md)。
- [x] Windows 索引扩容恢复：失去映射的段转为 `Closed`，后续按需重开该段。见[时间索引验收](docs/plan/phase-04-time-index.md#验收标准)。
- [x] Dataset 活动时间改为相对共享时钟基准的无符号原子偏移，直接赋值并允许覆盖较新的时间；不改变段级空闲关闭。

Journal raw block、范围扫描与普通 dataset 压缩读写的内部减拷贝见[实施 checklist](docs/plan/internal-block-copy-reduction.md)。

- [x] Dataset 提交水位简化为单个 `AtomicI64`；保留 getter 签名，空库返回 `Some(i64::MIN)`，保留最小时间戳的写入和重开行为。见[数据集操作](docs/design/dataset-operations.md#104-latest_written_timestamp)。

DataSet 读写热路径专项的实现与验证见 [实施 checklist](docs/plan/dataset-io-hot-path.md)。

索引写入分配与大记录同段扩容专项见 [实施 checklist](docs/plan/dataset-write-allocations.md)。

稀疏范围扫描与过滤槽位复用见 [实施 checklist](docs/plan/dataset-range-read-fast-path.md)。

最新数据段选择及稀疏覆盖定位复用见 [实施 checklist](docs/plan/dataset-write-lookup.md)。

存在位图扫描和索引写入预检见 [实施 checklist](docs/plan/dataset-bitmap-and-preflight.md)。

后续 DataSet 读写热路径优化见[验证记录](docs/plan/dataset-read-write-hot-path.md)。

Dataset 点读、惰性扫描和前向发布去重见[实施清单](docs/plan/dataset-hotpath-dedup.md)。

后续稀疏正序发布与乱序补点、filler 解码、压缩缓存命中及惰性索引游标复用见[实施与验证](docs/plan/dataset-hotpath-followup.md)。

DataSet 扫描与写入复用见[验证记录](docs/plan/dataset-scan-and-write-reuse.md)。

DataSet 索引读写复用见[验证记录](docs/plan/dataset-index-work-reuse.md)。

批量长度查询按段扫描见[验证记录](docs/plan/query-length-segment-scan.md)。

批量记录查询按段扫描及精确时间戳对照见[验证记录](docs/plan/query-record-segment-scan.md)。

反向记录迭代器的批量收集见[实施及验证记录](docs/plan/query-reverse-batch.md)。

- [x] 移除索引段、数据段、Journal 段和数据段集合的未使用访问计时；保留 Dataset 空闲关闭和块缓存淘汰计时，不改变磁盘格式。见[后台设计](docs/design/background-and-cache.md)。
- [x] 合并批量查询活动计时，跳过惰性迭代器局部热块命中的活动计时。验证热命中、空结果及部分读取后遇错的行为，见[查询设计](docs/design/query-iterator.md)。
- [x] 普通 Dataset 改为逐段空闲关闭；保留独立的 Dataset API 活动时间，验证持续写入时冷段回收、按需重开与 pending tail，见[后台设计](docs/design/background-and-cache.md)及[实施计划](docs/superpowers/plans/2026-12-28-segment-idle-close.md)。
- [x] 数据段和索引段改为单一 relaxed 原子访问时间，复用 Dataset 活动时钟基准；保留前台刷新、缓存复用跳过和段写锁下超时复查。见[逐段空闲关闭计划](docs/superpowers/plans/2026-12-28-segment-idle-close.md)。
- [x] 简化访问时间编码，直接记录基准后的纳秒偏移，早于基准的时间按零处理。
- [x] 惰性索引游标只在选段或重开时刷新分段计时，已验证同段快路径、跨段和超时续读，见[查询设计](docs/design/query-iterator.md)。
- [x] 惰性记录和长度迭代器复用数据段偏移，同一打开段的读取跳过计时，见[实施计划](docs/superpowers/plans/2026-12-28-query-iterator-data-segment.md)。
- [x] 批量记录与长度查询（含过滤）使用扫描局部的数据段偏移，移除段集合上的临时时间覆盖。

本轮跨模块修复与性能验证已完成，见 [实施 checklist](docs/plan/storage-hardening-performance.md) 与 [验收及性能对照](docs/review/storage-hardening-performance.md)：队列锁序与领取原子性、flush 失败重试、分段扩容、损坏读取/有界解压、raw 读取拷贝、缓存及查询热点优化。压缩缓存完整 read 路径仍有性能退化，后续需 profile。改动保留供审核，不自动提交。

> 已完成 Phase 的任务详情已合并到对应 `docs/plan/phase-XX-*.md` 文件, 如需查看请参考各 Phase 文档。

### Phase 46: C ABI Wrapper
- [ ] C 链接测试 — 独立 C 程序链接 `timslitecffi` 并调用 C ABI 完整流程验证

### Phase 8: 集成测试 + 性能调优
- [ ] 性能基准测试 (`benches/`) — criterion 已配置, 目录已创建但无文件
- [ ] 内存安全验证 — Windows 未 valgrind, 需 Linux/Valgrind 环境

### Phase 48: Wall-clock Retention Timestamp Units
- [ ] 为 `DataSetConfig` 和持久化 metadata 增加不可变 `timestamp_units_per_seconds: u64` 配置
- [ ] 保持默认 `0` 的 legacy retention, 非零值按 Unix 秒缩放后启用 wall-clock retention
- [ ] 同步 Rust、C ABI、Python、Node.js、Java 和 .NET 的配置 API、测试与文档

---

## 文档结构

详细计划内容已拆分到 `docs/plan/` 目录, 每个 Phase 独立文档:

```
plan.md                              ← 本文件: 状态总览 + 待完成清单
docs/plan/
├── overview.md                      ← 总体里程碑 + 依赖图 + 风险表 + 开发规范
├── phase-01-skeleton.md             ← Phase 1: 项目骨架
├── phase-02-header-block.md         ← Phase 2: 文件头 + Block
├── phase-03-datasegment.md          ← Phase 3: DataSegment
├── phase-04-time-index.md           ← Phase 4: 时间索引
├── phase-05-dataset.md              ← Phase 5: DataSet
├── phase-06-store-bg.md             ← Phase 6: Store + 后台任务
├── phase-07-ffi.md                  ← Phase 7: FFI 接口
├── phase-08-tests-perf.md           ← Phase 8: 测试 + 性能
├── phase-09-blockcache.md           ← Phase 9: 读缓存池
├── phase-10-continuous-storage.md   ← Phase 10: 连续存储
├── phase-11-o1-optimization.md      ← Phase 11: O(1) 查询优化
├── phase-12-lazy-allocation.md      ← Phase 12: 懒分配 + 扩容
├── phase-13-query-iterator.md       ← Phase 13: 查询迭代器 + HotBlockCache
├── phase-14-dataset-config-builder.md ← Phase 14: Builder 优化
├── phase-15-header-state-split.md   ← Phase 15: Header State 分化
├── phase-16-data-retention.md       ← Phase 16: 数据保留 (Retention)
├── phase-17-correction-write.md     ← Phase 17: 纠正写入
├── phase-18-out-of-order-write-and-delete.md ← Phase 18: 乱序写入与删除
├── phase-19-single-timestamp-read.md ← Phase 19: 单时间戳读取
├── phase-20-latest-timestamp-read.md ← Phase 20: 最新时间戳读取
├── phase-21-manual-bg-execution.md  ← Phase 21: 后台任务手动执行
├── phase-22-manual-bg-python-wrapper.md ← Phase 22: Manual BG Python Wrapper
├── phase-23-record-length-u32.md    ← Phase 23: Record 长度编码升级为 u32
├── phase-24-sparse-continuous-index.md ← Phase 24: 连续索引稀疏 filler 分段
├── phase-25-header-variable-length.md ← Phase 25: Header 可变长度 (P0-3)
├── phase-26-github-actions-ci.md    ← Phase 26: GitHub Actions CI/CD
├── phase-27-queue-module.md         ← Phase 27: Queue 模块 (DatasetQueue + Consumer)
├── phase-28-journal.md              ← Phase 28: Journal 变更日志 (.journal/logs)
├── phase-29-dataset-append.md       ← Phase 29: Dataset Append API + Journal 0x13
├── phase-30-dataset-read-operations.md ← Phase 30: Dataset 读操作优化
├── phase-31-store-api-listing.md    ← Phase 31: Store API - Dataset 枚举
├── phase-32-dataset-inspect.md      ← Phase 32: Dataset Inspect API
├── phase-33-dirty-flush-queue.md    ← Phase 33: Dirty Segment Flush Queue
├── phase-34-ordered-segment-registry.md ← Phase 34: Ordered Segment Registry
├── phase-35-dataset-identifier.md   ← Phase 35: Dataset Identifier
├── phase-36-journal-dedicated-storage.md ← Phase 36: Journal 专用无索引存储
├── phase-37-journal-record-tv-format.md ← Phase 37: Journal Record TV Format
├── phase-38-zstd-frame-checksum.md  ← Phase 38: zstd Frame Checksum
├── phase-39-dataset-journal-toggle.md ← Phase 39: Dataset Journal Toggle
├── phase-40-dataset-inspect-state.md ← Phase 40: Dataset Inspect State Cache
├── phase-41-queue-consumer-retry.md  ← Phase 41: Queue Consumer Retry / Visibility Timeout
├── phase-42-rust-public-api-boundary.md ← Phase 42: Rust Public API Boundary
├── phase-43-index-entry-delta.md ← Phase 43: Index Entry Timestamp Delta
├── phase-44-queue-poll-callback.md ← Phase 44: Queue Poll Callback
├── phase-45-store-read-only-lock.md ← Phase 45: Store Read-only Lock
├── phase-46-rust-api-simplify-cffi-split.md ← Phase 46: Rust API 简化与 C ABI Wrapper 拆分
├── wrapper/nodejs/plan.md ← NODE: Node.js Package (Node-API)
├── wrapper/java/plan.md   ← JAVA: Java Package (UniFFI)
└── wrapper/dotnet/plan.md ← DOTNET: .NET Package (UniFFI)
```

**概览文档** ([docs/plan/overview.md](docs/plan/overview.md)) 包含:
- 总体里程碑列表
- 目录结构变更 (旧 → 新)
- Phase 依赖关系图
- 风险与应对表
- 开发规范

---

**维护指南**:
- 新增 Phase 时, 同步更新上方状态表和下方目录树
- Phase 全部完成后, 将实现细节写入 `docs/plan/phase-XX-*.md`
- 将 `⚠️` 状态项的待完成勾选后更新为 `✅ 完成`
