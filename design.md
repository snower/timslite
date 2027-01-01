# timslite - Rust 时序数据存储库详细设计

> 目标: 标准 Rust library；C ABI 由独立 `wrapper/cffi` crate (`timslitecffi`) 提供
> 核心: 按数据集名称+类型分段 + 内存映射(mmap) + 时间索引 + Block 延迟压缩 + 懒加载生命周期

---

## 设计文档索引

本设计已拆解为多个专题文档, 位于 [`docs/design/`](docs/design/) 目录, 支持渐进式阅读:

| # | 文档 | 核心内容 | 阅读场景 |
|---|------|---------|---------|
| 1 | [架构概览](docs/design/architecture.md) | 整体架构、目录结构、命名规则、隔离保证、模块结构 | **入口文档**, 了解全局 |
| 2 | [元数据格式](docs/design/meta-format.md) | DataSetMeta TLV 格式、字段定义、序列化/反序列化、向前兼容 | 新增 meta 字段时 |
| 3 | [数据模型](docs/design/data-model.md) | Record(`u32 data_len`)/Block/IndexEntry 结构、可变长度 FileMetadata 布局、类型定义 | 理解存储格式 |
| 4 | [数据段管理](docs/design/data-segment.md) | DataSegmentSet 路由、DataSegment Block 生命周期、Pending 恢复 | 数据写入/读取相关 |
| 5 | [时间索引](docs/design/time-index.md) | TimeIndex 生命周期与扩容失败后的段重开、IndexSegment 二分查找、16 字节核心 + 对齐扩展区、u48 block offset delta | 索引查询优化 |
| 6 | [数据集操作](docs/design/dataset-operations.md) | DataSet create/open/close 生命周期、写入/读取/流程详解 | 数据集 API 行为 |
| 6.1 | [索引数据读写架构](docs/design/dataset-index-data.md) | 固定扩展区、索引专用点读与部分写入、Journal 完整值与 patch | 索引字段更新与消费 |
| 7 | [Store 与 C ABI Wrapper](docs/design/store-and-ffi.md) | Store/DataSet 公开 API、独立 `wrapper/cffi` C ABI 边界、C 侧调用示例 | Rust API/跨语言调用 |
| 8 | [后台任务与缓存](docs/design/background-and-cache.md) | 统一执行器 (线程/手动双路径)、Flush/Idle-Close/Retention、外部手动 Execute、BlockCache LRU+Idle 回收 | 性能调优/后台行为/外部事件循环集成 |
| 9 | [内存与并发](docs/design/memory-and-concurrency.md) | mmap 生命周期、并发控制、Crash 安全、Pending 恢复 | 稳定性保障 |
| 10 | [压缩策略](docs/design/compression.md) | Block 级延迟压缩、selected compression algorithm (zstd default, deflate supported)、flags 设计 | 压缩相关优化 |
| 11 | [设计决策](docs/design/design-decisions.md) | 关键决策对比表、与 TimeStore(Java) 的差异 | 架构评审/迁移 |
| 12 | [索引连续存储](docs/design/index-continuous.md) | 稀疏 filler 分段、逻辑空洞、base timestamp、O(1) 直接计算优化 | 连续模式需求 |
| 13 | [懒分配与扩容](docs/design/lazy-allocation.md) | 初始分配、2 倍扩容、header 元数据不随扩容变更、磁盘节省分析 | 空间优化需求 |
| 14 | [构建配置](docs/design/cargo-and-config.md) | Cargo.toml 依赖、构建/测试/基准命令、GitHub Actions CI | 项目构建 |
| 15 | [查询迭代器](docs/design/query-iterator.md) | Virtual Iterator 惰性查询、HotBlockCache 读取循环级缓存、FFI 迭代器重构 | 查询性能优化 |
| 16 | [Queue 架构与 API](docs/design/queue-overview.md) | DatasetQueue/Consumer 类型、consumer retry 配置、API 设计、生命周期、并发控制、Dataset 集成 | 队列功能开发 |
| 17 | [Queue 状态文件](docs/design/queue-state-file.md) | 消费组 4KB mmap QSTF v1 状态文件、18B Pending Entry、retry_count、Crash 恢复、同步策略 | 队列持久化/恢复 |
| 18 | [Journal 变更日志](docs/design/journal.md) | 专用 `.journal/logs` append log、操作日志格式、Store/DataSet hook、专用 read/query/queue API、热迁移/恢复边界 | 变更日志/热迁移/恢复工具 |
| 18.1 | [Journal 专用存储](docs/design/journal-storage.md) | sequence 路由、raw mmap 借用、按 block 扫描、crash 可见边界 | Journal 存储优化 |
| 19 | [数据集读操作](docs/design/dataset-read-operations.md) | read/query/query_iter 及新增 read_exist/query_exist/read_length/query_length/query_length_iter 统一描述 | 读操作 API 设计/选型 |
| 20 | [数据集 Inspect](docs/design/dataset-inspect.md) | DataSetInfo (不变配置) + DataSetState (可变状态)、dataset state 文件、Rust/FFI/Python API | 数据集状态监控/运维 |
| 21 | [Dataset Identifier](docs/design/dataset-identifier.md) | Store 级 `max_identifier`、dataset 级 `identifier` 文件、按 id 打开/重命名 dataset API、crash 边界 | 外部系统需要稳定数字 dataset id |
| 22 | [Dataset Dictionary](docs/design/dataset-dictionary.md) | dataset type 内的命名字典、稳定 key ID、追加文件、只读快照 | 为有限的业务 key 分配固定 ID |
| W-NODE | [Node.js Wrapper](wrapper/nodejs/design.md) | Node 官方 Node-API 原生包装、TypeScript API、bigint/Buffer 映射、queue/journal 异步 poll | Node.js 集成 |
| W-DOTNET | [\.NET Wrapper](wrapper/dotnet/design.md) | UniFFI C# binding、C# facade、.NET 8+、NuGet 包装、queue/journal 支持 | .NET 集成 |

---

## 快速导航

- **Dataset 并发**：[细粒度锁与写入流水线](docs/design/dataset-fine-grained-locking.md)、[段句柄快路径](docs/superpowers/specs/2026-12-30-dataset-segment-handle-fast-path-design.md)，以及[内存与并发](docs/design/memory-and-concurrency.md)中的 mmap 生命周期和锁约束。读路径在首次索引选择后不再做第二次引用或过滤复核，不承诺并发快照。索引退休检查只在映射访问和状态变更的边界执行，不拦截纯选段或空结果。写入准入仅为数据写者锁下的 `begin_read`，`close()` 等待数据/索引写者锁后解除映射，已准入写入可在关闭标记后完成；索引发布失败不设置实例级 fence，连续补填按触达边界分段实际已发布 `wrote_count` 续填，提交水位仅作业务水位与有序发布。

**存储加固与性能调整**: 当前实施边界与验证要求见 [storage-hardening-performance.md](docs/plan/storage-hardening-performance.md)。保持公开 API 和磁盘格式兼容；不自动截断不一致的 pending tail。

**DataSet 读写热路径**: [局部优化设计](docs/superpowers/specs/2026-12-10-dataset-io-hot-path-design.md)覆盖正序写入、点读和 pending block 密封，不改变存储契约。

**DataSet 写入分配与扩容**: [专项设计](docs/superpowers/specs/2026-12-10-dataset-write-allocations-design.md)说明索引槽位直接写入 mmap 及大记录同段扩容时复用压缩结果的约束。

**DataSet 范围读取**: [专项设计](docs/superpowers/specs/2026-12-10-dataset-range-read-fast-path-design.md)说明稀疏游标边界搜索和过滤槽位借用。

**惰性索引游标**：同段推进复用段句柄，不跨调用持锁。反向全量收集可在一次段访问内选取多条索引。见[查询迭代器设计](docs/design/query-iterator.md)。

**DataSet 写入定位**: [专项设计](docs/superpowers/specs/2026-12-10-dataset-write-lookup-design.md)说明最新数据段定位及稀疏乱序覆盖的复用。

**DataSet 位图与索引预检**: [专项设计](docs/superpowers/specs/2026-12-10-dataset-bitmap-and-preflight-design.md)说明存在位图直填和无临时槽位分配的写入校验。

**DataSet 读写热路径**: [专项设计](docs/superpowers/specs/2026-12-10-dataset-read-write-hot-path-design.md)说明过滤点查、索引段重开、pending 段头及压缩块扫描的优化边界。

**DataSet 热路径去重**：在不改变发布和映射生命周期的前提下，复用稀疏写入已检查的索引顺序、点读的已验证槽位和热尾段句柄；惰性扫描在索引侧跳过 filler。见[实施与验证](docs/plan/dataset-hotpath-dedup.md)。

**DataSet 热路径第二轮**：独占写入下，稀疏正序发布直接以提交水位检查顺序；稀疏补点在候选段内即可确认插入时也跳过目录扫描。按 filler 密度和压缩块共享方式分别验证读路径改动。见[设计边界与对照](docs/plan/dataset-hotpath-followup.md)。

**DataSet 扫描与写入复用**: [专项设计](docs/superpowers/specs/2026-12-11-dataset-scan-and-write-reuse-design.md)说明扫描局部缓冲、索引段定位、尾部修改及 journal 编码的复用边界。

**DataSet 索引读写复用**: [专项设计](docs/superpowers/specs/2026-12-11-dataset-index-work-reuse-design.md)说明计数、稀疏插入、全段最大值检查及覆盖回退的优化边界。

**批量长度查询**: [`query_length` 按段扫描](docs/superpowers/specs/2026-12-11-query-length-segment-scan-design.md)，逐条交错执行索引解码和长度读取。

**批量与惰性查询**: [查询入口裁剪一次 retention 范围](docs/design/query-iterator.md)，惰性迭代后续推进由实际段访问检查退休。索引选条后，本地不可变热块命中无需访问数据 mmap。

**分段空闲关闭**: [后台任务](docs/design/background-and-cache.md)按普通 Dataset 的每个数据段、索引段独立回收空闲 mmap，不影响 Dataset handle。段访问时间与 [API 活动时间](docs/design/query-iterator.md)共用时钟基准，各自以非负原子偏移记录；段回收不使用 API 活动时间，惰性查询在同一已打开的索引段或数据段内继续读取时不刷新。Journal 不参与此策略。

### 按功能查找
- **写入数据**: [数据段管理](docs/design/data-segment.md) → [数据集操作·写入流程](docs/design/dataset-operations.md#九写入流程详解) → [压缩策略](docs/design/compression.md)
- **Record 编码**: [数据模型·Block Payload 内部结构](docs/design/data-model.md#block-payload-内部结构-record-编码)
- **纠正写入**: [数据集操作·§9.1 时间戳验证与写入分支](docs/design/dataset-operations.md#91-时间戳验证与写入分支) → [索引连续存储·§23.4](docs/design/index-continuous.md#234-写入行为)
- **乱序写入**: [数据集操作·§9.1 乱序写入机制](docs/design/dataset-operations.md#91-时间戳验证与写入分支) → [索引连续存储·§23.4 情况B](docs/design/index-continuous.md#234-写入行为)
- **稀疏索引乱序补点**: [段尾预留、满段按需扩容与前置段](docs/design/time-index.md#79-稀疏索引乱序补点) → [查询游标重定位](docs/design/query-iterator.md#七稀疏索引结构变更)
- **删除记录**: [数据集操作·§9.3 删除操作](docs/design/dataset-operations.md#93-删除操作-datasetdelete) → [索引连续存储·§23.5 哨兵值设计](docs/design/index-continuous.md#235-哨兵值设计)
- **读取数据**: [时间索引](docs/design/time-index.md) → [数据集操作·读取流程](docs/design/dataset-operations.md#十读取流程详解) → [数据集读操作](docs/design/dataset-read-operations.md) → [查询迭代器](docs/design/query-iterator.md) → [后台任务与缓存](docs/design/background-and-cache.md)
- **固定长度索引数据**: [DataSet API 契约](docs/design/dataset-operations.md#固定长度索引数据)与[各语言 wrapper 设计](docs/superpowers/specs/2026-12-08-wrapper-index-data-design.md)。
- **索引专用读写**: [核心与 Journal 契约](docs/design/dataset-index-data.md)、[各语言绑定设计](docs/superpowers/specs/2026-12-22-wrapper-index-data-io-design.md)。
- **定长索引数据编解码**: [编译布局、无损编码和类型化解码](docs/design/index-struct.md)。Rust API 复用已有索引字节布局，不改变存储格式。
- **索引过滤读取与查询**: [显式编译与执行架构](docs/design/index-filter-query.md)、[各语言 wrapper 设计](docs/superpowers/specs/2026-12-08-wrapper-index-filter-design.md)。Phase 55 定义默认大端和时间戳余数字段；Phase 58 新增 Rust 过滤点读与纯索引范围计数，并[同步至各 wrapper](docs/superpowers/specs/2026-12-10-wrapper-index-filter-read-count-design.md)，不改变旧 API 行为。
- **索引位过滤**: 固定宽度无符号字段支持[位掩码与位位置谓词](docs/design/index-filter-query.md#位操作符)，在索引匹配时执行，不改变存储格式。
- **按周期计数**: Rust `DataSet` 在闭区间内逐段扫描可见索引，支持已编译过滤器，仅返回非空周期，不读数据段。见[读操作契约](docs/design/dataset-read-operations.md#按周期计数)。
- **Wrapper 周期计数与位过滤**: C、Python、Node.js、Java 和 .NET 沿用现有过滤文档与计数类型，直接调用 Rust 索引层；见[语言接口契约](docs/superpowers/specs/2027-01-01-wrapper-period-count-bitwise-design.md)。
- **数据保留回收**: `retention_window == 0` 时禁用。`timestamp_units_per_seconds == 0` 保持基于提交水位的 legacy 阈值（空库水位为 `i64::MIN`）；非零值使用当前 Unix seconds × units 的 wall-clock 阈值、严格过期边界和持久化单调 floor。详见 [数据集操作·§11](docs/design/dataset-operations.md#十一数据保留-retention-与回收) → [后台任务·§17.8](docs/design/background-and-cache.md#178-retention-reclaim-数据保留回收)。
- **C ABI 集成**: [Store 与 C ABI Wrapper](docs/design/store-and-ffi.md)
- **崩溃安全**: [内存与并发](docs/design/memory-and-concurrency.md#崩溃安全)
- **磁盘优化**: [懒分配与扩容](docs/design/lazy-allocation.md)
- **连续时间索引**: [索引连续存储](docs/design/index-continuous.md) (稀疏 filler + 逻辑空洞)
- **队列消费 / 轻量唤醒回调**: [Queue 架构与 API](docs/design/queue-overview.md) → [Queue 状态文件](docs/design/queue-state-file.md)
- **变更日志/热迁移**: [Journal 变更日志](docs/design/journal.md) → [Journal 专用存储](docs/design/journal-storage.md)

### 按模块查找
| 模块 | 对应文档 |
|------|---------|
| `Store` + `create_dataset` + `open_dataset` + `rename_dataset` | [Store 与 C ABI Wrapper](docs/design/store-and-ffi.md) |
| `StoreConfig.read_only` + `.lock` | [Store 与 C ABI Wrapper](docs/design/store-and-ffi.md#1121-store-read-only-and-lock-contract) |
| Rust public API boundary | [Store 与 C ABI Wrapper](docs/design/store-and-ffi.md#111-rust-public-api-boundary) |
| `DataSet` | [数据集操作](docs/design/dataset-operations.md) |
| `DataSetMeta` (meta.rs) | [元数据格式](docs/design/meta-format.md) |
| Dataset Identifier | [Dataset Identifier](docs/design/dataset-identifier.md) |
| `DatasetDictionary` | [Dataset Dictionary](docs/design/dataset-dictionary.md) |
| `DataSegmentSet` + `DataSegment` | [数据段管理](docs/design/data-segment.md) |
| `TimeIndex` + `IndexSegment` | [时间索引](docs/design/time-index.md) |
| `FileMetadata` + `BlockHeader` | [数据模型](docs/design/data-model.md) |
| `QueryIterator` + `HotBlockCache` | [查询迭代器](docs/design/query-iterator.md) |
| `QueryLengthIterator` | [数据集读操作](docs/design/dataset-read-operations.md) |
| `BlockCache` | [后台任务与缓存](docs/design/background-and-cache.md) |
| `BackgroundTasks` | [后台任务与缓存](docs/design/background-and-cache.md#十七后台任务) |
| `DatasetQueue` + `DatasetQueueConsumer` | [Queue 架构与 API](docs/design/queue-overview.md) |
| `ConsumerStateFile` + `PendingEntry` | [Queue 状态文件](docs/design/queue-state-file.md) |
| `JournalManager` + `JournalLog` + `JournalQueue` | [Journal 变更日志](docs/design/journal.md) / [Journal 专用存储](docs/design/journal-storage.md) |
| `wrapper/nodejs` | [Node.js Wrapper](wrapper/nodejs/design.md) |
| `wrapper/java` | [Java Wrapper](wrapper/java/design.md) |
| `wrapper/dotnet` | [.NET Wrapper](wrapper/dotnet/design.md) |

---

## 原始章节映射

原 design.md 包含 24 个章节 (3018 行), 已按主题拆解如下:

| 原章节 | 归属文档 |
|--------|---------|
| 一、整体架构 | [架构概览](docs/design/architecture.md#一整体架构) |
| 二、目录结构 | [架构概览](docs/design/architecture.md#二目录结构) |
| 二点五、DataSetMeta | [元数据格式](docs/design/meta-format.md) |
| 三、核心数据模型 | [数据模型](docs/design/data-model.md) |
| 四、核心类型定义 | [数据模型](docs/design/data-model.md#四核心类型定义) |
| 五、DataSegmentSet | [数据段管理](docs/design/data-segment.md#五datasegmentset-数据段集合) |
| 六、DataSegment | [数据段管理](docs/design/data-segment.md#六datasegment-单个数据段) |
| 七、TimeIndex | [时间索引](docs/design/time-index.md) |
| 八、DataSet | [数据集操作](docs/design/dataset-operations.md#八dataset-数据集) |
| 九、写入流程 | [数据集操作](docs/design/dataset-operations.md#九写入流程详解) |
| 十、读取流程 | [数据集操作](docs/design/dataset-operations.md#十读取流程详解) |
| 十一、Store | [Store 与 FFI](docs/design/store-and-ffi.md#十一store-存储门面) |
| 十二、FFI API | [Store 与 FFI](docs/design/store-and-ffi.md#十二ffi-api) |
| 十三、C 侧示例 | [Store 与 FFI](docs/design/store-and-ffi.md#十三c-侧调用示例) |
| 十四、内存管理 | [内存与并发](docs/design/memory-and-concurrency.md#十四内存管理) |
| 十五、并发控制 | [内存与并发](docs/design/memory-and-concurrency.md#十五并发控制) |
| 十六、压缩 | [压缩策略](docs/design/compression.md) |
| 十七、后台任务 | [后台任务与缓存](docs/design/background-and-cache.md#十七后台任务) |
| 十八、读缓存池 | [后台任务与缓存](docs/design/background-and-cache.md#十八读缓存池) |
| 十九、Cargo.toml | [构建配置](docs/design/cargo-and-config.md) |
| 二十、与 TimeStore 差异 | [设计决策](docs/design/design-decisions.md#二十与-timestore-的差异) |
| 二十一、模块结构 | [架构概览](docs/design/architecture.md#二十一模块结构) |
| 二十二、关键设计决策 | [设计决策](docs/design/design-decisions.md#二十二关键设计决策) |
| 二十三、索引连续存储 | [索引连续存储](docs/design/index-continuous.md) |
| 二十四、懒分配与扩容 | [懒分配与扩容](docs/design/lazy-allocation.md) |

---

> **维护说明**: 新增设计内容时, 优先在对应的 `docs/design/*.md` 文件中追加, 保持各文档职责单一。仅在涉及多个文档的交叉设计时, 在本文档中增加索引条目。
