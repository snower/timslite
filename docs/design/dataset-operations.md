# 数据集操作 - DataSet 生命周期 + 写入/读取流程

## 八、DataSet: 数据集

### 8.1 生命周期: create / open / close / drop

### 8.1.1 Public Rust boundary

`DataSet` is a public Store-managed operation view, not a public constructor or raw lock container. External Rust callers use `Store::create_dataset*`, `Store::open_dataset*`, and `Store::drop_dataset*` for dataset lifecycle; record operations and ordinary queue open/close live directly on the returned `DataSet`. Direct `DataSet::create`, `DataSet::open`, `DataSet::drop_dataset`, raw `DataSet::lock`, raw queue construction, and physical index-entry read helpers are crate-internal only.

Public methods enter through `DataSet`, check lifecycle as applicable, honor read-only mode, and use Store-injected runtime hooks. Point and range readers use shared directories and segment locks; mutations coordinate through the data and index writer locks. See [Dataset locking](dataset-fine-grained-locking.md).

When a `Store` is opened in read-only mode, ordinary datasets are opened with a read-only runtime context. That context does not install a journal sink or dirty flush queue, and dataset state files are read if present but are not created or written. The view only needs to include data already persisted when the read-only Store opens; it is not a live reader over another writer's in-memory state.

> **核心原则**: 创建和打开分离。参数仅在创建时传入, 打开时从 meta 文件读取, 不可修改。

```rust
struct DataSet {
    id: DataSetKey,
    base_dir: PathBuf,
    config: DataSetConfig,     // 从 meta 文件读取 (创建时写入, 之后不可变)
    retention_window: u64,     // 数据保留窗口 (timestamp unit, 0=不限)
    timestamp_units_per_seconds: u64, // 不可变 wall-clock scale, 0=legacy retention
    segments: DataSegmentSet,
    time_index: TimeIndex,
    runtime_context: DataSetRuntimeContext, // Store 注入的 BlockCache + JournalSink
    last_used_at: Instant,
    latest_written_timestamp: Option<i64>,  // 写入过的最大 timestamp, 不是最新有效 record
    persisted_retention_floor: i64, // 非零 scale 的持久化单调过期 floor
}

struct DataSetRuntimeContext {
    block_cache: Option<Arc<BlockCache>>,
    journal: Option<Arc<dyn DataSetJournalSink>>,
    read_only: bool,
}

impl DataSet {
    /// 创建新数据集 (显式创建, 已存在返回错误)
    fn create(
        id: DataSetKey, base_dir: PathBuf,
        data_segment_size: u64, index_segment_size: u64,
        compress_level: u8,
        index_continuous: u8,
        initial_data_segment_size: u64, initial_index_segment_size: u64,
        retention_window: u64,
        timestamp_units_per_seconds: u64,
    ) -> io::Result<Self>;

    /// 打开已有数据集 (参数从 meta 文件读取, 不能设置)
    fn open(id: DataSetKey, base_dir: PathBuf) -> io::Result<Self>;

    /// 关闭数据集 (flush + 关闭所有 segment)
    fn close(&mut self) -> io::Result<()>;

    /// 删除整个数据集 (删除目录及所有文件)
    fn drop_dataset(base_dir: &Path) -> io::Result<()>;

    fn write(&mut self, timestamp: i64, data: &[u8]) -> io::Result<()>;
    /// 使用当前 Unix 秒级时间戳写入; 时间戳必须在 DataSet 内部 mutex 获取后采样。
    fn write_now(&self, data: &[u8]) -> io::Result<()>;
    fn read(&mut self, timestamp: i64) -> io::Result<Option<(i64, Vec<u8>)>>;
    fn read_latest(&mut self) -> io::Result<Option<(i64, Vec<u8>)>>;
    fn query(&mut self, start_ts: i64, end_ts: i64) -> io::Result<Vec<(i64, Vec<u8>)>>;
    fn query_iter(&mut self, start_ts: i64, end_ts: i64) -> io::Result<QueryIterator<'_>>;

    // 轻量级读操作 (仅索引或 record header)
    /// 检查精确 timestamp 当前是否存在可见数据。
    /// 不读取数据段；过期 timestamp 与 filler/deleted entry 返回 false。
    fn read_exist(&self, timestamp: i64) -> io::Result<bool>;

    /// 范围数据存在性快速检查，返回位图。位 i 代表 (start_ts + i) 当前是否存在可见数据。
    /// 不读取数据段；过期 timestamp 与 filler/deleted entry 位为 0；bitmap 最大 4MiB。
    fn query_exist(&self, start_ts: i64, end_ts: i64) -> io::Result<Vec<u8>>;

    /// 读取精确 timestamp 对应记录的逻辑数据长度。
    /// 跳过 filler 和过期记录，仅读取 record header (12 bytes)。
    fn read_length(&self, timestamp: i64) -> io::Result<Option<u32>>;

    /// 范围查询数据长度，返回有效记录列表。跳过 filler 和过期记录。
    /// 每个元素为 (timestamp, data_len)，按时间戳排序。
    fn query_length(&self, start_ts: i64, end_ts: i64) -> io::Result<Vec<(i64, u32)>>;

    /// 惰性范围数据长度迭代器。支持 HotBlockCache，按需读取 record header。
    fn query_length_iter(&self, start_ts: i64, end_ts: i64) -> io::Result<QueryLengthIterator>;

    fn flush(&mut self) -> io::Result<()>;
    fn config(&self) -> &DataSetConfig;

    /// 写入过的最大时间戳 (None = 数据集为空)
    /// open 时从最后一个索引分段文件的最后一条 entry 恢复; 写入时在内存中维护
    fn latest_written_timestamp(&self) -> Option<i64>;

    /// 删除指定时间戳的记录 (索引标记为哨兵, 数据段 invalid_record_count++)
    fn delete(&mut self, timestamp: i64) -> io::Result<()>;

    /// 向记录追加数据: 不存在则按正序写入创建; 仅允许追加到最新未压缩末尾记录
    fn append(&mut self, timestamp: i64, data: &[u8]) -> io::Result<()>;
    /// 使用当前 Unix 秒级时间戳追加; 时间戳必须在 DataSet 内部 mutex 获取后采样。
    fn append_now(&self, data: &[u8]) -> io::Result<()>;

    /// 回收超过有效期的分段文件 (需先 close)
    /// retention_window=0 时跳过; 否则计算有效过期 floor 并删除过期分段
    fn reclaim_expired_segments(&mut self) -> io::Result<usize>;

    /// 获取 retention_window 配置
    fn retention_window(&self) -> u64;
}
```

`DataSet::create/open` 是 crate-internal 低层构造路径, 只供 Store 和 crate 内部恢复/测试使用。由 `Store` 创建、打开或扫描加载的普通业务实例必须在放入 registry 前注入 `DataSetRuntimeContext`, 因此外部通过 `Store::create_dataset*` / `Store::open_dataset*` 取得 `DataSet` 后调用 `write/write_now/append/append_now/delete/read/query/open_queue` 时, 仍由 `DataSet` 内部 mutex 提供同步, 并获得 Store-managed cache/journal/dirty-flush/lifecycle 行为。`.journal/logs` 不再作为普通 `DataSet` 暴露, 由 `JournalManager` 管理专用 `JournalLog`。`*_with_cache`、`*_with_cache_outcome`、`query_index_entries`、`read_entry_at_index` 等只作为 crate 内部辅助接口存在, 不属于 public 边界。

## 九、写入流程详解 (Block 聚合 + 延迟压缩)

正序 `write` 和非空前向 `append` 在各自完成长度、保留期和顺序校验后进入同一个正序写入路径。只有索引写入成功才推进 latest 并通知队列；journal 仍按调用记录为 write 或 append。

普通写入、追加和流水线准备共享只读检查与 journal 写前校验。前置校验仍在各自原有锁边界内执行；空 append 跳过 journal 预检，但不跳过保留期和顺序检查。

同时间戳 append 和 correction 显式替换非空索引字节时，单次索引定位同时得到数据位置和可提交的更新。索引字节只在 payload 原地更新成功后写入；correction 需要回退时放弃该更新，由乱序写入分支处理索引。

```
写入 record(timestamp, data)
    │
    ├─ record_stored_span = align_up(4 + 8 + data.len(), 4)
    │
    ├─ record_stored_span > 256KiB? ──Yes──→ 独占 Block
    │    │                            1. 密封当前 pending (如果有)
    │    │                            2. 使用 selected algorithm 压缩 record payload
    │    │                            3. 写入 BlockHeader(flags=SEALED|COMPRESSED|SINGLE_RECORD)
    │    │                            4. 返回
    │
    No
    │
    ├─ 有 pending Block? ──No───→ 创建新 pending Block
    │    │                           flags=0, 不压缩
    │    │                           写入 record (raw)
    │    │                           设置 pending 状态
    │    │                           返回
    │
    Yes
    │
    ├─ pending_size + record_stored_span > 256KiB? ──Yes──→ 强制压缩并密封 pending Block
    │    │                                             1. 读取 raw payload
    │    │                                             2. selected algorithm 压缩
    │    │                                             3. 写回 compressed payload
    │    │                                             4. flags = SEALED|COMPRESSED
    │    │                                             5. 清除 pending
    │    │                                             6. 创建新 pending, 追加 record
    │    │                                             7. 返回
    │
    No
    │
    └─ 追加 record 到 pending (raw, 不压缩)
       更新 BlockHeader
       返回
```

**append 可见性边界**:

append record 必须遵守“payload → block header/state → index”的发布顺序。原因是查询只能从 `TimeIndex` 获得 `(block_offset, in_block_offset)` 后才会访问 data segment:

1. 若 payload 或 block header/state 写入失败, 不写 index, 该 record 对查询不可见。
2. 若 index 已写入, 正常运行期间写入侧按 payload/header → index 的发布顺序与段锁保证查询不会读到尚未初始化的 offset；读路径选定索引条目后不再做第二次引用/过滤复核，并发替换、删除或过滤变化不触发读取冲突或重试，可能返回旧引用或选条时捕获的元数据与较新的完整原地 payload。
3. crash/reopen 后不保证 data/index mmap 文件的落盘顺序; 因此通过 index 读取时必须校验 block 边界和 record 内嵌 timestamp, 校验失败时按缺失/损坏处理, 不能返回旧数据或错误数据。

读取校验使用 checked offset/length 运算，并在切片前验证完整 block header、payload 和 record 范围；损坏数据返回可控错误，不能依赖越界 panic。raw payload 可在 dataset/segment 的受保护生命周期内直接解析，仅复制最终返回的 record，借用不得跨越 remap、close 或公开 API。损坏读取不触发自动尾部截断。

点读在数据段解析 record 时核对内嵌 timestamp，无需在 DataSet 层再次核对。请求返回索引字节的点读只复制可见条目的字节，filler 直接按缺失处理。

压缩读取还需在分配输出前限制解压大小：普通聚合 block 不超过 `BLOCK_MAX_SIZE`，single-record block 不超过 record 上限加 record header/对齐空间。解压过程受已校验的 `uncompressed_size` 约束，不能先无界分配后才验证长度。

本设计不引入事务、WAL 或二次提交状态。最近写入可以丢失, 但索引不得先于 payload/header 发布。

**block offset 坐标约定**:

`TimeIndex` 中的 `IndexEntry.block_offset` 是 Block 在数据流中的逻辑全局偏移, 相对各数据段数据区起点, 不包含 header。`DataSegmentSet` 路由时转换为:

```text
segment.file_offset = (block_offset / data_segment_size) * data_segment_size
block_segment_offset = block_offset - segment.file_offset
physical_file_offset = segment.header_len + block_segment_offset
```

`DataSegment` 内部读写只使用 `block_segment_offset`; 任何物理文件 seek/mmap 位置必须加 `header_len`。

**meta 真源与固定 block 上限**:

`DataSet::open()` 只从 `{dataset}/meta` 读取创建参数, 不接收也不比较当前 `StoreConfig` 的 dataset 默认值。`block_max_size` 不是 dataset 参数, 普通聚合 Block 未压缩 payload 上限固定为 `BLOCK_MAX_SIZE=256KiB`; 超过该上限的单条 record stored span 使用独占 block。该上限不要求 Block 在磁盘上固定预分配 256KiB。

### 9.1 时间戳验证与写入分支

```
DataSet::write(timestamp, data):
    │
    ├─ if retention_window > 0 && timestamp < retention_threshold:
    │      ├─ latest_written_timestamp = Some(latest) 且 timestamp < latest → Error("timestamp expired")
    │      └─ 其它情况不可达 (threshold 基于 latest 计算, 正序写入不会小于 threshold)
    │
    ├─ if latest_written_timestamp == Some(timestamp) (纠正写入, 两种模式通用):
    │    │
    │    ├─ 1. time_index.find_entry(timestamp)
    │    │      → 获取 (block_offset, in_block_offset)
    │    │
    │    ├─ 2. 尝试验证该 record 是"最新数据段的最后一个 pending raw block 的最后一条 record"
    │    │      ├─ 必须是最后一段 + block 为该段最后一个 block
    │    │      ├─ block.flags 必须等于 0 (不能含 SEALED 或 COMPRESSED)
    │    │      └─ record 必须是 block 内最后一条 (in_block_offset + RECORD_HEADER_SIZE + old_data_len == payload_size)
    │    │
    │    ├─ 3. segments.overwrite_in_last_block(block_offset, in_block_offset, timestamp, new_data)
    │    │      ├─ 成功 → 返回 Ok(())
    │    │      │        (支持改变 data 长度, 更新 5 个字段, 索引条目不变)
    │    │      └─ 失败 → 目标 block 无法原地修改 (已 sealed/compressed 或非法位置)
    │    │           └─ **回退到乱序写入**: append 到最新段 + update_entry + invalid_record_count++ + invalidate 旧缓存 key
    │    │
    │    └─ 索引条目不变 (仅当原地覆盖成功时), latest_written_timestamp 不变
    │
    ├─ if latest_written_timestamp = Some(latest) 且 timestamp < latest (乱序写入, 两种模式通用):
    │    │
    │    ├─ 1. 新数据 append 到最新数据段 → (segment.file_offset, block_segment_offset, in_block_offset)
    │    │
    │    ├─ 2. time_index.update_entry / upsert_sparse_continuous_entry
    │    │      → 返回 old_entry: Option<IndexEntry> (用于判断是否需要 invalid_record_count++)
    │    │
    │    ├─ 3. 根据索引更新结果:
    │    │      ├─ 条目存在且引用数据 (block_offset ≠ FILLER):
    │    │      │    ├─ 原地覆盖索引条目 (block_offset + in_block_offset)
    │    │      │    ├─ 定位旧数据所在数据段 (block_offset → segment)
    │    │      │    ├─ invalidate 旧索引对应的全局 BlockCache key
    │    │      │    └─ 该段 invalid_record_count += 1
    │    │      │
    │    │      ├─ 条目存在且为 filler/delete 标记（稀疏模式也有删除标记）:
    │    │      │    └─ 原地覆盖为真实条目 (invalid_record_count 不变)
    │    │      │
    │    │      ├─ 连续模式逻辑空洞:
    │    │      │    └─ 按需创建/扩展目标 index segment, 物化前缀 filler 后写入真实条目
    │    │      │
    │    │      └─ 非连续模式条目不存在:
    │    │           └─ 插入索引（见下方「稀疏索引补点」）
    │    │
    │    └─ 成功 → return Ok(())
    │       (latest_written_timestamp 不变)
    │
    ├─ latest_written_timestamp 为 None 或 timestamp > latest (正序写入):
    │    │
    │    ├─ 非连续模式: 正常写入 + 追加索引
    │    └─ 连续模式: 稀疏 filler 写入 + 正常写入
    │
    └─ latest_written_timestamp = Some(timestamp) (仅正序写入时更新)
```

> **Journal hook**: 成功写入需要返回最终 `IndexEntry(timestamp, block_offset, in_block_offset)`。`DataSet::write` 在主写入和 index 发布成功后通过自身 `DataSetRuntimeContext.journal` 向 `JournalManager` 写入 `0x11` 日志; Store 门面只负责调用 DataSet public API, 不再重复追加 journal。若该 DataSet 是独立创建且未注入 journal sink, hook 为 no-op。

**单条 record 上限**: `DataSet::write` 必须拒绝 `data.len() > 4MiB`。该限制适用于普通聚合 block 和 exclusive/single-record block, 与 `data_len:u32` 的磁盘编码能力无关。

**public timestamp 契约**: 所有普通 record API 的 `timestamp` 都是 signed `i64` 业务时间戳，`0` 和负数都是合法值。`read(-1)`、`read_exist(-1)`、`query(-3, -1)` 等调用均按精确 timestamp 处理；读取 latest 使用显式 `read_latest()` / `latest_written_timestamp()` API。

**current-time 写入辅助 API**: `write_now(data)` 和 `append_now(data)` 是公开 Rust convenience API, 采样 `SystemTime::now()` 的 Unix 秒级时间戳后分别复用普通 `write(timestamp, data)` / `append(timestamp, data)` 语义。采样必须发生在外层 `DataSet` 已获取内部 mutex 之后, 调用方不得在锁外预先取时间再传入, 否则线程调度延迟可能让并发 now 写入以错误顺序进入 timestamp 检查。这两个 helper 不引入单调计数器; 同一秒内的调用仍遵循既有 correction / append 规则。

**纠正写入**: 当 `latest_written_timestamp == Some(timestamp)` 时, 允许覆盖之前写入的同时间戳数据 (数据纠正场景)。

**乱序写入**: 当 `latest_written_timestamp = Some(latest)` 且 `timestamp < latest` 时，数据追加到最新数据段。稀疏模式可覆盖已有条目（包括复活删除条目），也可插入从未建立索引的时间点。连续模式允许覆盖真实条目、替换已物化 filler 或回填逻辑空洞；回填只物化目标段内必要的前缀 filler。

**retention 写入约束**: 当 `retention_window > 0` 时, `timestamp < effective expiration threshold` 的乱序写入被视为过期写入, 不允许回填、替换 filler 或覆盖旧 entry, 返回 `Expired` 错误。scale 为 `0` 的 legacy threshold 由 `latest.saturating_sub(retention_window as i64)` 计算; 非零 scale 使用 wall-clock monotonic floor。`retention_window` 在 builder、FFI、create/open/meta decode 阶段必须已校验为 `0..=i64::MAX`, 因此该 cast 不允许发生 wrap。正序写入仍允许推进 `latest_written_timestamp`。

**连续模式稀疏 filler 规则**:

1. 第一次真实写入: `TimeIndex` 初始化内存态 `base_timestamp = timestamp`, 不补任何 filler; flush 后首个 index segment 文件名承载该基准。
2. 同一 index segment 内正序写入: 从该段实际已发布的 `wrote_count` 对应位置物化 filler 到当前 timestamp - 1（正常无失败时即上一个已发布 timestamp + 1）。
3. 跨 index segment 正序写入: 只物化触达边界分段尚未发布的部分（各自从实际已发布 `wrote_count` 续填）; 中间完整分段保持缺失、不创建。
4. 回填逻辑空洞: 只创建目标 timestamp 所属分段, 并从该段实际已发布 `wrote_count` 起物化到 timestamp - 1 的必要前缀。
5. `time_step` 固定为 1 个 timestamp 单位; 调用方通常以秒为单位写入时, filler 即按秒递增。
6. 续填不重放或覆盖已发布槽位；此前失败遗留的已发布 filler 可被后续真实写入替换，补齐路径不覆盖真实槽位。提交水位只表示业务水位与有序发布，不是 filler 续填游标；本路径不承诺事务或崩溃一致性。

**flush queue 入队规则**: `DataSetRuntimeContext` 为 `DataSegmentSet` / `TimeIndex` 安装 Store 级 dirty sink。实际触达 data/index segment 的 mmap 写入路径将该 segment 首次 dirty transition 直接入队, 不由 `DataSet` 在 `write` / `append` 成功后统一补 enqueue, 也不遍历所有 open data/index segment。data target 使用 `DataSegment.file_offset`; index target 使用 `IndexSegment.start_timestamp`。同时间戳 append 只修改 data segment, 因此不产生 index target。连续模式跨分段正序写入时, 上一个 edge index segment 在填充尾部 filler 后直接 `sync()`, 当前 timestamp 所在 index segment 在写入时作为 dirty target 入队。

**dataset state 归档规则**: `DataSet` 只把 dataset state 作为窄 sink 传给 `DataSegmentSet` / `TimeIndex`。`DataSegmentSet` 在创建下一 data segment 前归档旧 active tail 统计; `TimeIndex` 在创建下一 index segment 前刷新已归档 timestamp range。`write` / `append` 成功路径不再统一执行 archive/refresh 检查。

**原地覆盖策略 (In-Place Overwrite, 支持变长)**:

1. **前提**: 最新写入的记录必须仍位于 **最新数据段** 的 **最后一个 pending raw block (`flags=0`)** 的最后一条位置。
2. **回退 (非错误)**: 如果最后一个 block 已经 `SEALED|COMPRESSED`、record 不是最后一条, 或最新数据段无打开的映射 — 无法原地修改时, 自动回退为**乱序写入**: 新数据追加到最新数据段 (新的 pending block), 索引条目原地更新为新的 (block_offset, in_block_offset), 同时旧数据所在段的 `invalid_record_count += 1`, 并 invalidate 旧索引对应的全局缓存 key
3. **支持 tail-only 变 size**: 新 data 可以比原 data 大或小, 但仅限 record 已经是 block payload 的最后一段字节; 不移动任何后续 block/record 字节。若校验发现 record 后仍有字节, 原地覆盖返回错误并由 correction 路径回退为乱序写入。
4. **索引不变**: block_offset + in_block_offset 仍指向同一 record 起始位置, data_len (u32) 更新为新长度
5. **索引核心不变**: 原地纠正无需修改定位字段；显式传入的索引数据仍替换扩展区。
6. **latest_written_timestamp**: 不变

**需要更新的 5 个字段**:

| 字段 | 层级 | 变化量 |
|------|------|--------|
| BlockHeader.payload_size (u32) | block header | `+ delta` (block 内 payload 长度变化) |
| BlockHeader.uncompressed_size (u32) | block header | `+ delta` (block 内原始数据长度变化) |
| DataSegment.pending_wrote_position (u64) | 段状态 | `+ delta` |
| DataSegment.total_uncompressed_size (u64) | 段状态 | `+ delta` |
| DataSegment.data_wrote_position (u64, runtime) / header `wrote_position` (u64, on-disk) | 段状态 | runtime `+ delta`; header 保存 `header_len + data_wrote_position` |

其中 `delta = new_record_bytes - old_record_bytes = new_data.len() - old_data_len` (record_overhead 固定为 12)

**overwrite_in_last_block 实现逻辑**:
```rust
// DataSegmentSet::overwrite_in_last_block(block_offset, in_block_offset, new_data):
//   1. 定位到最新数据段 (seg = self.segments.last_mut())
//      验证 block_offset 落在该段且为段内最后一个 block
//      block_segment_offset = block_offset - seg.file_offset
//      block.start = seg.header_len + block_segment_offset
//   2. 读取 block header (16B at block.start)
//      - 检查 flags == 0 (若含 SEALED 或 COMPRESSED → 返回错误, 由 correct_write 捕获并回退到乱序写入)
//      - 计算 record 在 payload 中的位置
//      - 验证 record 是 block 内最后一条:
//        in_block_offset + 12 + old_data_len == payload_size
//      - 若否, 返回错误 (只支持最新 block 的最末 record)
//   3. 计算 delta = new_data.len() - old_data_len (i32)
//   4. 更新 mmap 中 record 的 data_len (u32) 和 data 字节
//   5. 更新 block header: payload_size += delta, uncompressed_size += delta
//   6. 更新段内计数字段:
//      - data_wrote_position += delta
//      - total_uncompressed_size += delta
//      - pending_wrote_position += delta; 更新 file header 中 pending_wrote_position
//   7. 更新 file header 中 wrote_position = header_len + data_wrote_position
```

**乱序写入机制 (Out-of-Order Write)**:

当 `latest_written_timestamp = Some(latest)` 且 `timestamp < latest` 时，数据**追加到最新数据段**，再覆盖已有索引或插入缺失时间点：

```
// DataSegmentSet::append_record + TimeIndex::update_entry / upsert_sparse_continuous_entry:
//   1. 新数据追加到最新数据段 (正常写入到 pending block 或创建新 block)
//      → (segment.file_offset, block_segment_offset, in_block_offset)
//   2. 更新索引:
//      → 非连续模式: 查找现有索引条目, 原地更新 16 字节核心的 (block_offset_delta, in_block_offset_units)，保留扩展区
//      → 连续模式: 目标可为真实 entry / filler / 逻辑空洞; 逻辑空洞按需创建 segment
//      → 返回 old_entry: Option<IndexEntry>
//   3. if old_entry 存在且 block_offset ≠ FILLER (旧索引引用了实际数据):
//        cache.invalidate(cache_key(old_entry.block_offset))
//        old_segment = segments.locate_segment(old_entry.block_offset)
//        old_segment.invalid_record_count += 1
//      else if old_entry 存在且为 filler/delete 标记:
//        // 无实际数据被替代, invalid_record_count 不变
//      else (连续模式逻辑空洞):
//        // 无旧索引和旧数据, invalid_record_count 不变
```

> **索引原地更新**: 索引条目 16 字节核心通过 mmap 更新，不改变条目总数。普通写入保留已有真实条目的扩展区，显式写入替换它，delete 清零。

#### 固定长度索引数据

应用如需按数值布局构建或读取索引字节，见[定长索引数据编解码架构](index-struct.md)。

Rust `DataSet` 提供 `write_with_index_data(ts, data, index_data)`、`write_now_with_index_data(data, index_data)`、`append_with_index_data(ts, data, index_data)`、`append_now_with_index_data(data, index_data)`，返回 `Result<()>`。`index_data: &[u8]` 必须恰好为创建 dataset 时配置的 `index_data_size` 字节；长度错误在修改数据前返回 `InvalidData`。配置为零时只接受空切片。

显式写入和非空追加会替换整个扩展区，不拼接索引数据。空追加仍是 no-op，但显式 API 仍校验索引数据长度。普通 API 新建时填零，更新已有记录时保留扩展区。delete 清零；删除后重写视为新建。启用 Journal 时，显式写入非零宽度扩展区的完整字节放在同一条 [`0x11` / `0x13` 事件](journal.md#索引写事件与兼容性)中，不额外发 `0x14`。

`DataSet::write_index_data(timestamp: i64, index_data_offset: i32, index_data: &[u8]) -> Result<()>` 只原地更新已存在、未过期记录的扩展区，不新建或复活记录。偏移从扩展区首字节开始，写入不越过 `index_data_size`。非空更新走索引段 dirty/flush，可写独立的 `0x14` Journal 事件，但不改变 latest、不通知普通 dataset queue、不失效业务数据缓存。详见[索引数据读写架构](dataset-index-data.md#索引专用部分写入)。
> - **连续模式**: 先用 `base_timestamp` 计算逻辑 `seg_start_ts` 和 `entry_index`; 如果 segment 不存在或 `entry_index >= wrote_count`, 该位置是逻辑空洞
> - **非连续模式**: 段内二分查找，命中才原地覆盖；未命中时的插入行为见下方「稀疏索引补点」。
> - **崩溃边界**: 真实槽位的固定前缀与自定义数据在段写位置推进前完整写入，但索引条目仍不是原子事务写入，本库不承诺事务或崩溃一致性。不保证 crash 后保留该次更新; reopen/query 必须依靠 entry 边界、padding zero 校验、filler sentinel 和 record timestamp 校验避免返回错位数据。
>
> **invalid_record_count 更新**: 通过 `block_offset` 计算旧数据所在数据段 (段路由: `segment.file_offset = (block_offset / segment_size) × segment_size`), 再对该段 `invalid_record_count` 字段 +1。段可能已关闭, 需通过 `lazy_open` 临时打开以更新 mmap state 字段。
>
> **缓存一致性**: 全局 `BlockCache` 只允许缓存 `SEALED|COMPRESSED` block 的解压结果。乱序写入覆盖旧索引、纠正写回退到乱序写入、删除记录时, 都必须根据旧 `block_offset` 换算出 `(segment.file_offset, block_offset - segment.file_offset)` 后调用 `BlockCache::invalidate`。pending raw block 正常不会存在于全局缓存, 但 invalidate 是幂等操作, 可作为防御性清理。

#### 稀疏索引补点

`write(ts, data)` 在 `ts < latest_written_timestamp` 且目标从未建索引时，允许按[稀疏索引补点设计](time-index.md#79-稀疏索引乱序补点)插入。payload 仍写 data tail；原有历史点覆盖、删除后复活、只读和 retention 校验不变。仅替换实际旧记录时才递增失效计数并失效旧 cache；新插入和其他索引槽搬移不产生数据失效。成功补点不推进 `latest_written_timestamp`，不补投普通 dataset queue，启用 Journal 时仍记录一次 dataset write。索引发布失败可能留下不可见的孤儿 payload 或已发布的 filler 前缀，不写成功 Journal；该失败不设置实例级 fence，dataset 仍可继续写入，连续补填按实际已发布 `wrote_count` 续填且不重放或覆盖已发布槽位。`append()` 仍拒绝比 latest 更早的时间戳。

### 9.2 Flush 行为 (mmap sync only)

```
flush (配置化，默认 15 秒):
  for each dataset:
    for each open segment (data + index):
      1. mmap.flush() (msync / MS_SYNC)
      2. 不密封 pending block
      3. 不压缩任何数据
  注: flush 仅确保数据持久化到磁盘，不改变 block 状态
      pending block 继续保持 raw 状态留在 mmap 中
```

> **关键区别**: flush ≠ seal。flush 和 idle-close 都不改变 block 状态；密封/压缩只发生在 next write 导致 pending overflow 或 exclusive/single-record block 创建时。

### 9.3 追加操作 (DataSet::append)

**目标**: append 是独立于 correction write 的 API。它不覆盖现有 record, 而是在逻辑 record 的 data 尾部追加新 bytes。若 dataset 为空或该 timestamp 大于 `latest_written_timestamp.unwrap()`, append 创建一条新 record; 若 timestamp 已存在, 只允许追加到当前最大时间戳对应的最新末尾 record。

```
DataSet::append(timestamp, data):
    │
    ├─ if latest_written_timestamp = Some(latest) 且 timestamp < latest
    │      └─ Error("append timestamp is older than latest")
    │
    ├─ if retention_window > 0 && timestamp < retention_threshold
    │      └─ Error("timestamp expired")
    │
    ├─ if data.len() == 0 → Ok(())
    │      (合法空 append 不写数据、不写 journal; timestamp 顺序/retention 校验必须先执行)
    │
    ├─ if latest_written_timestamp is None or timestamp > latest_written_timestamp.unwrap()
    │      ├─ 校验 data.len() <= 4MiB
    │      ├─ 复用正常正序 write 路径创建新 record
    │      ├─ latest_written_timestamp = Some(timestamp)
    │      └─ 返回 AppendOutcome(index_entry, data_offset=0, data_len=data.len())
    │
    └─ latest_written_timestamp == Some(timestamp)
           │
           ├─ time_index.find_entry(timestamp)
           │      ├─ 不存在 / filler / deleted → Error("latest record not found")
           │      └─ 获取 latest index entry
           │
           ├─ 根据 block_offset 打开所属数据段并读取目标 block header
           │
           ├─ if block 已 SEALED|COMPRESSED 或 BLOCK_FLAG_COMPRESSED=1
           │      └─ Error("cannot append to compressed block")
           │
           ├─ 校验目标 record 是 block payload 中最后一条 record
           │   且 record 末尾等于当前数据段运行时 data_wrote_position
           │      └─ 否则 Error("latest record is not at segment tail")
           │
           ├─ final_data_len = old_data_len + data.len()
           │   if final_data_len > 4MiB → Error("record too large")
           │
           ├─ if 12 + final_data_len > BLOCK_MAX_SIZE
           │      └─ Error("record too large for pending block")
           │
           └─ 原地追加:
                  ├─ old record.data_len += data.len()
                  ├─ 在 old data 后复制 append bytes
                  ├─ block_payload_size += data.len()
                  ├─ block.uncompressed_size += data.len()
                  ├─ segment.pending_wrote_position += data.len()
                  ├─ segment.total_uncompressed_size += data.len()
                  ├─ segment.data_wrote_position += data.len()
                  ├─ record_count / min_timestamp / max_timestamp / index entry 不变
                  └─ 返回 AppendOutcome(old_index_entry, data_offset=old_data_len,
                                      data_len=data.len())
```

约束与说明:

1. `timestamp < latest_written_timestamp.unwrap()` 不回退为乱序写入。append 的语义是“尾部追加”, 旧 timestamp 的 record 可能位于 compressed block、历史段或中间位置, 不具备稳定追加边界。
2. `latest_written_timestamp == Some(timestamp)` 时, compressed block 一律返回错误。append 修改已有 latest record 只允许在未压缩且可验证的末尾 record 上原地增长, 不再触发比例阈值迁移; dataset 为空或 `timestamp > latest_written_timestamp.unwrap()` 创建新 record 的 append 复用 normal write 路径。
3. “record 在分段文件最末尾位置”定义为: `(block_offset - segment.file_offset) + BLOCK_HEADER_SIZE + in_block_offset + 12 + old_data_len == segment.data_wrote_position`。这里使用运行时数据区相对坐标; header state 中持久化的 `wrote_position` 必须保存为 `segment.header_len + segment.data_wrote_position`。实现需要同时校验它是 block 内最后一条 record, 防止 block 内部还有后续 record。
4. 原地追加不修改索引, 因为 `block_offset` 和 `in_block_offset` 仍指向同一 record 起点。
5. 全局 `BlockCache` 只缓存 compressed block。原地 append 目标是 pending raw block, 正常不会在全局缓存中。
6. 普通 DatasetQueue 只按 timestamp 递增投递。`timestamp > latest` 创建新 record 的 append 必须 notify, 与 normal write 等价; `timestamp == latest` 修改已有 latest record 不重新投递、不 notify。
7. `DataSet::append` 成功后通过自身 `DataSetRuntimeContext.journal` 写 journal `0x13`。`timestamp > latest` 创建新 record 的 append 也写 `0x13`, 其中 `data_offset=0`。JournalQueue 使用独立递增 journal sequence, 因此每条 `0x13` 都会投递给 journal queue consumer。

建议新增内部返回值:

```rust
pub(crate) struct AppendOutcome {
    pub index_entry: IndexEntry,
    pub data_offset: u32,
    pub data_len: u32,
}
```

### 9.4 删除操作 (DataSet::delete)

**语义**: 将指定时间戳对应的记录从索引中移除 (标记为哨兵), 数据段中的物理数据保留但 `invalid_record_count` 递增, 表示该 record 不再有效。

```
DataSet::delete(timestamp):
    │
    ├─ if latest_written_timestamp is None → Error("no data")
    │
    ├─ if retention_window > 0 && timestamp < retention_threshold
    │      └─ Error("timestamp expired")
    │
    ├─ time_index.find_and_delete_entry(timestamp)
    │    │
    │    ├─ 查找索引条目 (segment registry: open/closed IndexSegment):
    │    │    ├─ 连续模式: O(1) 直接计算位置
    │    │    └─ 非连续模式: 二分查找
    │    │
    │    ├─ 条目存在且引用真实数据 (block_offset ≠ FILLER):
    │    │    ├─ 将索引条目覆盖为哨兵: block_offset = 0xFFFFFFFFFFFFFFFF, in_block_offset = 0xFFFF
    │    │    │   (timestamp 字段保持不变, 查询路径跳过 sentinel 条目)
    │    │    ├─ invalidate 旧索引对应的全局 BlockCache key
    │    │    ├─ 定位旧数据所在数据段: segment = locate_segment(old_block_offset)
    │    │    ├─ segment.invalid_record_count += 1
    │    │    └─ 更新段 file header state
    │    │
    │    └─ 条目不存在 / 条目为 filler / 连续模式逻辑空洞:
    │         └─ Error("not found") — 无可删除的记录
    │
    └─ return Ok(())
```

> **Journal hook**: 成功删除需要返回删除前的真实 `IndexEntry`。`DataSet::delete` 在索引标记为 filler 且 cache 失效完成后通过自身 `DataSetRuntimeContext.journal` 向 `JournalManager` 写入 `0x12` 日志。不存在、已删除 filler 或过期不可操作的删除失败路径不写 journal。

> **查询影响**: 删除后, 查询路径自动跳过 `block_offset == 0xFFFFFFFFFFFFFFFF` 的哨兵条目, 被删除的记录不会出现在查询结果中。无需修改查询逻辑。
>
> **retention 约束**: 过期 timestamp 不允许 delete, 即使旧索引条目或旧数据段尚未被物理回收。调用方应将该错误视为“已超出可操作窗口”, 而不是继续打开旧 segment 查找。
>
> **物理数据保留**: 被删除的 record 物理上仍存在于数据段 block 中, 不影响后续 block 的读写。当前版本只通过 retention reclaim 按整个过期分段删除文件; 不支持基于 `invalid_record_count` 的 compaction 或部分空间回收。
>
> **缓存一致性**: delete 使旧 record 对查询不可见, 必须 invalidate 旧索引指向的全局缓存 key。若旧 block 未压缩或未进入缓存, invalidate 为无副作用 no-op。
>
> **崩溃边界**: 与写入操作一致, delete 的索引覆盖和 `invalid_record_count` 递增不是事务。crash 后可能丢失本次 delete 或只持久化部分状态; 查询路径以索引 sentinel 为可见性边界, 不承诺事务级删除持久性。
>
> **与 `invalid_record_count` 的关系**: 每次 delete 操作使旧数据段的 `invalid_record_count += 1`。该计数器可用于:
> - 诊断: 监控段内无效记录占比 (`invalid_record_count / record_count`)
> - 统计: 评估 correction/out-of-order/delete 造成的无效记录规模
>
> 当前版本不定义 compaction 触发阈值、目标段写入、索引重写、并发隔离或 crash recovery 协议, 因此 `invalid_record_count` 不能触发物理回收。compaction 作为后续文件格式/并发协议版本再设计。

## 十、读取流程详解 (含缓存)

### 10.1 旧版流程 (全量加载, 已弃用)

```
查询 [start_ts, end_ts]
    │
    ├─ 1. TimeIndex.query()
    │      → Vec<IndexEntry(ts, block_offset, in_block_offset)>
    │
    ├─ 2. 对每个 entry:
    │      ├─ 通过 block_offset 定位 data segment
    │      ├─ 读 BlockHeader, 检查 compressed flag
    │      ├─ compressed:
    │      │   ├─ 计算 cache_key = (segment.file_offset, block_offset - segment.file_offset)
    │      │   ├─ 检查全局缓存池
    │      │   └─ Miss → 解压 entire block payload → 存入缓存池
    │      ├─ pending raw → 读取 raw block payload, 不进入全局缓存
    │      ├─ in_block_offset → 定位到 [data_len:4]
    │      ├─ 读 data_len, timestamp, data
    │      └─ 返回
    │
    └─ 3. 按 timestamp 排序返回
```

### 10.2 当前实现流程 (QueryIterator: 数据惰性 + dataset-managed timestamp cursor)

```
查询 [start_ts, end_ts] → QueryIterator (惰性)
    │
    ├─ 1. QueryIterator::new(dataset Arc, start_ts, end_ts)
    │      → 持有 dataset、range bounds、direction、pending skip、HotBlockCache
    │
    ├─ 可选链式控制:
    │      ├─ reverse() 切换为从高 timestamp 向低 timestamp 推进
    │      ├─ skip(n) 在索引层跳过 n 条非 filler entry, 不读取 data segment
    │      └─ collect_take(n) 最多读取 n 条实际结果
    │
    └─ 调用 next() 时:
├─ 2. DataSet::seek_query_index_entry(...)
           │      ├─ 通过当前 TimeIndex 查找下一条可见 IndexEntry
           │      ├─ 正向时推进到 entry.timestamp + 1, 反向时推进到 entry.timestamp - 1
           │      └─ filler/deleted entries (block_offset == 0xFFFFFFFFFFFFFFFF) 不作为 skip 计数, 读取阶段继续跳过
           │
           ├─ 3. 检查 HotBlockCache (无锁, 查询级局部缓存)
           │      ├─ Hit (同一个 data segment 且同一个段内 block offset)
           │      │   └─ 直接从 hot_block.extract_record() → return
           │      └─ Miss → 继续 ↓
           │
           ├─ 4. mmap 读取 BlockHeader, 校验 SEALED/COMPRESSED 状态
           │
           ├─ 5. SEALED|COMPRESSED block 才检查全局 BlockCache (RwLock<HashMap>)
           │      ├─ Hit → 放入 HotBlockCache → extract_record → return
           │      └─ Miss → 继续 ↓
           │
           ├─ 6. mmap 读取 payload + 解码
           │      ├─ compressed → 按 segment header compress_type 解压 → 写入全局 BlockCache
           │      └─ pending raw → payload.to_vec(), 不进入全局 BlockCache
           │
           ├─ 7. 更新 HotBlockCache
           │      └─ hot_block = HotBlockCache::new(key, decoded_payload)
           │
           └─ 8. 定位 record 并返回 (timestamp, data)
```

> **关键改进**:
> - **索引 timestamp cursor**: iterator 不持有 segment source 列表; 每次推进都通过 dataset 当前 `TimeIndex` 查下一条可见 `IndexEntry`
> - **方向与跳过**: `reverse()` 只调整 `IndexQueryIterator` 推进方向; `skip()` 避免被跳过记录的数据段读取, 但仍扫描 index entry 以过滤 filler/deleted entry
> - **数据惰性化**: `DataSet::query_iter()` 与 FFI iterator 按需读取 record; `DataSet::query()` 作为兼容便利方法仍会 collect 成 `Vec`
> - **HotBlockCache**: 读取循环中保持最后解压的 Block, 同 Block 内连续读取跳过 mmap+解压
> - **无锁热点**: HotBlockCache 属于单个 QueryIterator 实例, 不涉及全局锁竞争
> - **全局缓存不可变性**: 只有 compressed block 的解压 payload 可进入全局 BlockCache; HotBlockCache 为查询局部缓存, 可持有本次读取的 raw payload, 但不跨越写入操作
> - **内存边界**: 当前 Rust QueryIterator 主要持有 dataset handle、timestamp cursor、当前 hot block 和当前 record; FFI `tmsl_iter_next` 仍按条 `malloc` 返回数据。严格 256KB 级常量内存属于后续零拷贝/buffer API 目标, 不能作为当前 FFI 性能承诺
>
> **旧 API 兼容**: `DataSet::query()` 方法保留, 内部改为 `query_iter().collect()`

### 10.3 单时间戳读取 (`read`)

```
read(timestamp) → Option<(i64, Vec<u8>)>
    │
    ├─ 1. 将输入 timestamp 作为精确业务 timestamp
    │
    ├─ 2. if retention_window > 0 && timestamp < retention_threshold
    │      → return Ok(None)
    │
    ├─ 3. TimeIndex.find_entry(timestamp)
    │      → segment registry: open/closed IndexSegment
    │      → 返回 None: 时间戳不存在或连续模式逻辑空洞, 直接返回 Ok(None)
    │
    ├─ 4. 检查 entry.block_offset
    │      └─ == BLOCK_OFFSET_FILLER (0xFFFFFFFFFFFFFFFF)
    │         → 已删除或未写入 (连续模式已物化 filler), 返回 Ok(None)
    │
    └─ 5. segments.read_at_index(entry, cache)
           → 定位数据段, 读 Block + 解压 (如需), 定位 record, 返回 (ts, data)
```

> **并发读取边界**: 点读在第一次索引段读锁内捕获索引引用、过滤结果和自定义索引数据后释放该锁，之后不再做第二次引用或过滤复核。并发替换、删除或过滤变化不触发读取冲突或重试；可能返回旧引用或选条时捕获的元数据与较新的完整原地 payload。旧数据映射不可用返回实际错误，已判定过期或已知 retention 回收仍按未命中处理。范围查询与 iterator 的对应规则见[细粒度锁设计](dataset-fine-grained-locking.md#5-读查询与跨段一致性)和[查询迭代器](query-iterator.md)。
>
> **与 `query` 的区别**:
> - `read` 查找单个时间戳, 不构建迭代器, 开销更小
> - `read` 返回 `Option`, 未找到时不报错 (区别于 `delete` 的 `NotFound` 错误)
> - `read` 复用 `TimeIndex.find_entry()` (三级搜索), 与 correction-write 路径一致
> - FFI 层 `tmsl_dataset_read` 返回码: 0=成功, 1=未找到, -1=错误
> - `out_data` 由 `libc::malloc` 分配, C 侧通过 `tmsl_data_free` 释放; `tmsl_iter_free_data` 仅作为兼容别名保留
>
> **latest 读取**:
> - `read_latest()` 点读内存提交水位对应的精确时间戳；空库水位为 `i64::MIN`，因无对应记录仍返回 `None`。
> - 如果最大已写时间戳对应的 index entry 已被 delete 标记为 filler, `read_latest()` 仍返回 `None` (不会回退到更早的有效记录)
> - FFI 保留独立的 `tmsl_dataset_read_latest` API; `tmsl_dataset_read(dataset, -1, ...)` 读取精确 timestamp `-1`
>
> **retention 语义**: `retention_window == 0` 时不产生 threshold。scale 为 `0` 时，legacy 数据集以 `latest.saturating_sub(retention_window as i64)` 为可见性下界；空库得到 `i64::MIN`，不会排除合法时间戳。非零 scale 的数据集以持久化单调 floor 和 current wall-clock candidate 的最大值为下界。`retention_window` 在进入计算前必须已校验为 `0..=i64::MAX`。`read(ts)` 仅在 `ts < threshold` 时返回 `Ok(None)`; `query/query_iter/query_index_entries` 将 start 钳制到 threshold。`read_entry_at_index(entry)` 是 crate 内部低层读取 helper, 调用方必须先通过 public 入口或已钳制的 index 查询确定 entry 可见。

### 10.4 `latest_written_timestamp`

数据集实例维护的最高已写时间戳:
- `DataSet::create` 后原子水位初始化为 `i64::MIN`。公开 getter 保留 `Option<i64>` 签名，空库与写入了 `i64::MIN` 都返回 `Some(i64::MIN)`；不能用 getter 判断空库。`inspect` 的可选字段仍以索引范围区分空库。
- 每次正常写入（首次写入或 `timestamp > latest`）发布新水位；遇到 `i64::MIN` 时写侧依据实际索引槽判断是否为首次写入，而不是把该值当作保留哨兵。
- 纠正写 (`latest_written_timestamp == Some(timestamp)`) / 乱序写 (`timestamp < latest`) / `delete(latest)` 不改变
- `open` 时通过 `recover_latest_timestamp` 从最新索引分段文件的最后一条 entry 恢复; 若该 entry 是 delete/filler 哨兵, 其 timestamp 仍然是 `latest_written_timestamp`
- 索引 entry 在写入路径中直接追加到 mmap-backed IndexSegment; `open` 恢复只需要读取最新非空 index segment 文件的最后一条 entry
- 用于:
  - `read_latest()` 解析到最大已写 timestamp; 若该 entry 不存在、已删除或已过期, 返回 `None`, 不反向搜索更早有效记录
  - legacy 数据保留阈值计算 (`latest.saturating_sub(retention_window as i64)`, 仅 scale 为 `0`)
- 提交水位不是连续模式稀疏 filler 的续填游标；续填从触达边界分段实际已发布的 `wrote_count` 开始，提交水位仅保持业务水位与有序发布语义。

> **读操作接口总览**: 完整的读操作接口文档（含新增的 read_exist/query_exist/read_length/query_length/query_length_iter）见 [数据集读操作](dataset-read-operations.md)。

## 十一、数据保留 (Retention) 与回收

### 11.1 retention_window 配置

`retention_window` 与 `timestamp_units_per_seconds: u64` 都是数据集级不可变配置, 存储在 `meta` 文件中。`retention_window` 的单位必须与业务 timestamp 完全相同, 不绑定固定秒或毫秒。`timestamp_units_per_seconds` 定义该业务 timestamp 与 wall clock 的换算比例。

| 值 | 含义 |
|---|------|
| `0` | 不限数据有效期, 不触发回收 (默认) |
| `> 0` | 数据保留窗口, 单位必须与业务 timestamp 完全相同 |

> **单位说明**: `retention_window` 不表示固定毫秒。其值必须使用 timestamp unit: 如果业务 timestamp 按秒递增, retention 也按秒; 如果业务 timestamp 按其它单位递增, retention 也按同一单位。调用方需确保二者单位一致。
> **范围说明**: `retention_window` 的磁盘和 FFI 类型是 `u64`, 但有效范围固定为 `0..=i64::MAX`。builder、DataSetMeta 解析、dataset create/open 和 FFI config decode 都必须拒绝超过 `i64::MAX` 的值, 因为过期阈值与 signed `i64` timestamp 同域计算。

| `timestamp_units_per_seconds` | retention 基准 |
|---|---|
| `0` | legacy 行为, `latest_written_timestamp.saturating_sub(retention_window as i64)`; 不读取 wall clock |
| `> 0` | wall-clock 行为, 每秒对应的业务 timestamp units; 以当前 Unix seconds 计算阈值 |

`timestamp_units_per_seconds` 为非零时, `write_now` 和 `append_now` 也使用相同 scale 生成业务 timestamp。这样这些 API 写入的 timestamp 与 wall-clock retention 处于同一时间域。

### 11.2 过期阈值计算

`retention_window == 0` 时 retention 完全禁用, 不计算 threshold、不推进 floor、不回收任何分段。

`timestamp_units_per_seconds == 0` 保持 legacy 行为:

```
expiration_threshold = committed_timestamp.saturating_sub(retention_window as i64)
```

- 空库的 legacy 阈值为 `i64::MIN`，没有时间戳会过期，也不执行物理回收。
- `saturating_sub` 防止下溢; `retention_window as i64` 已在进入计算前校验
- legacy 数据集不读取 wall clock, 也不使用或推进持久化 floor

`timestamp_units_per_seconds != 0` 时使用 wall-clock 行为。先读取当前 Unix seconds, 再以 checked `i128` arithmetic 计算 `now_units = unix_seconds * timestamp_units_per_seconds`; 只有结果可表示为 `i64` 才能继续。Unix epoch 之前的系统时间或乘法、转换溢出均返回 `TmslError::InvalidData`。随后计算:

```
candidate_floor = now_units.saturating_sub(retention_window as i64)
expiration_threshold = max(persisted_retention_floor, candidate_floor)
```

`persisted_retention_floor` 是 wall-clock retention 的单调下界。时钟回拨、进程重启和失败的物理回收都不得降低 effective floor。

### 11.3 回收流程

```
DataSet::reclaim_expired_segments():
  1. if retention_window == 0 → return Ok(0)
   2. scale == 0:
      if no materialized write → return Ok(0)
      threshold = committed_timestamp.saturating_sub(retention_window as i64)
      scale != 0:
      checked i128 计算 current Unix seconds * scale, 得到 candidate_floor
      threshold = max(persisted_retention_floor, candidate_floor)
      若 threshold 推进, 先写入并 flush mmap state 中的 persisted_retention_floor
  3. self.flush()  -- 确保 dirty mmap segment 同步，不更新活动时间
  4. self.time_index.idle_close_all()
     self.segments.idle_close_all()
     确保所有打开分段完成 sync + unmap, 但分段注册表仍保留统一 BTreeMap 条目
     不调用 public lifecycle DataSet::close(), 不关闭 queue, 不移除 Store registry, 不使 handle 失效
  5. self.time_index.reclaim_expired_segments(threshold, index_segment_size)
     逐个检查索引段 last_entry_timestamp() < threshold → 删除
  6. self.segments.reclaim_expired_segments(threshold)
     逐个检查 data segment meta 中的 max_timestamp < threshold → 删除
     删除已归档 data/index segment 时同步扣减或更新 dataset state 文件
  7. return Ok(已删除总数)
```

### 11.4 读取与写入约束

当 `retention_window > 0` 时, 所有读路径共享同一个 effective expiration threshold。legacy 数据集使用 latest-based threshold; wall-clock 数据集使用持久化单调 floor 与 current candidate 的最大值。

| 操作 | `timestamp < expiration_threshold` 行为 |
|------|----------------------------------------|
| `read(ts)` | 直接返回 `Ok(None)` |
| `read_latest()` | 解析为 latest, 不回退到更早有效记录 |
| `query/query_iter` | `start_ts = max(start_ts, threshold)`; 若范围完全过期则返回空 |
| `read_exist(ts)` | 返回 `Ok(false)` |
| `query_exist(start, end)` | 返回与原请求范围对齐的 bitmap, 过期 bit 为 0; 超过 4MiB bitmap 返回错误 |
| `query_index_entries` | 与 query 使用相同钳制, 不暴露过期 entry |
| `read_entry_at_index(entry)` | crate 内部低层读取 helper, 不重复判断 retention; 调用方必须传入已通过入口过滤的可见 entry |
| `delete(ts)` | 返回 `Expired` 错误, 不打开旧索引/旧数据段 |
| `write(ts)` 且 `ts < latest` | 作为过期乱序写入返回 `Expired` 错误 |
| `write(ts)` 且 `ts > latest` | 正序写入允许, 并推进 latest/threshold |
| `append(ts)` 且 `ts < latest` | 返回 append 顺序错误; 若同时过期, 可返回 `Expired` |
| `append(ts)` 且 `ts == latest` | 仅当 latest record 仍是未压缩末尾 record 时可追加; 追加后 latest 不变 |
| `append(ts)` 且 `ts > latest` | 按 append 创建新 record, 推进 latest/threshold |

**严格边界**: `timestamp < expiration_threshold` 才过期, `timestamp == expiration_threshold` 仍有效。

**效果**: 过期数据即使索引或数据物理文件尚未回收, 也不再通过读路径可见, 且不能被 delete 或 out-of-order rewrite 修改。

### 11.5 约束

- 回收前必须先 `flush()` + `idle_close_all()` 使所有分段进入 closed 集合
- 这里的 closed 指分段 entry 已 sync + unmap, 不是 public lifecycle `DataSet::close()`; retention reclaim 不关闭 queue, 不移除 Store registry, 不使 handle 失效
- 回收操作是**破坏性**的 (物理删除文件), 不可恢复
- 回收过程中打开的文件必须**检查完成后立即释放**, 不依赖 idle-close
- 数据段和索引段分别按各自分段的时间范围独立回收: 数据段要求 `max_timestamp < threshold`, 索引段要求最后 entry timestamp `< threshold`
- 混合分段 (分段内同时包含过期和未过期 timestamp) 必须保留, 不做部分删除
- 回收不追踪“已回收数据是否仍被索引引用”或“已回收索引是否仍关联数据”; 只保证整个分段全部过期才删除, 查询路径通过 retention 钳制和边界校验避免异常
- 连续模式下, 回收老 index segment 后, 已删除时间范围不可回填; reopen 时以剩余最小分段文件名作为可恢复基准

### 11.6 Compaction 状态

当前版本不支持 compaction。`invalid_record_count` 只作为持久统计字段, 用于诊断无效记录规模, 不参与自动回收、后台任务调度或写入路径决策。过期数据的物理删除仅由 retention reclaim 按整段文件完成; 非过期段内的无效 record 会继续占用磁盘空间, 直到未来版本引入完整的 compaction 设计。

---

**相关**: [架构概览](architecture.md) | [数据模型](data-model.md) | [查询迭代器](query-iterator.md) | [Store 与 FFI](store-and-ffi.md)
