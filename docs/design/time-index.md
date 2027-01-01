# 时间索引 - TimeIndex + IndexSegment

## 七、TimeIndex: 时间索引

在同一目录只有一个有效写入者的前提下，Dataset 稀疏正序发布在索引写者锁内用提交水位检查新时间戳，不扫描全目录。稀疏正序槽位发布成功后在同一把锁内推进水位；历史补写、删除和回收不会让已物化最大值超过水位。Dataset 流水线将入口已校验的自定义索引字节传递给发布路径。独立索引写入口和稀疏 upsert 仍检查已物化最大值：空目录和单段目录不分配目录快照，多段目录仍逐段取最大值，不用最后一个段键代替。

Dataset 重开使用索引加载时已校验的段范围恢复提交水位，不再重读尾文件。稀疏追加打开目标尾段后，复用容量预检所用的段句柄确认实际尾时间戳。此检查不改变 Store 写入所有权、`retired` 或旧句柄的生命周期，也不保证隐式释放 Store 后旧句柄与新写入者并用时的水位一致性。

### 7.1 结构

```rust
struct TimeIndex {
    base_dir: PathBuf,
    segment_size: u64,
    initial_segment_size: u64,    // 初始分配大小
    index_segments: BTreeMap<i64, IndexSegmentEntry>, // key = index segment start_timestamp
    index_continuous: bool,                         // 连续存储模式
    base_timestamp: Option<i64>,                    // 连续模式第一条真实写入 timestamp
    time_step: i64,                                 // 连续模式固定为 1 个 timestamp 单位
}

struct IndexSegmentMeta {
    path: PathBuf,
    start_timestamp: i64,   // 连续：网格起点；稀疏：路由下界（允许早于首条索引）
    entries_capacity: usize,
    wrote_count: usize,     // 已物化 entry 数; 后续位置可为逻辑空洞
}
```

### 7.2 生命周期管理

```rust
impl TimeIndex {
    /// sync 所有打开的 index segment
    pub fn sync_all(&mut self) -> io::Result<()>;

    /// idle-close 所有 index segment
pub fn idle_close_all(&mut self) -> Result<()>;
/// 后台只关闭到期的 index segment；数据尚未同步时跳过脏索引段
pub fn idle_close_expired(&mut self, now: Instant, timeout: Duration, data_is_clean: bool) -> Result<()>;

    /// 按需打开已关闭的 index segment
    fn ensure_segment_open(&mut self, start_ts: i64) -> Result<&mut IndexSegment>;

    /// 兼容查询: 收集时间范围 [start_ts, end_ts] 内的所有 entries
    pub fn query(&mut self, start_ts: i64, end_ts: i64) -> io::Result<Vec<IndexEntry>>;

    /// 从磁盘加载已有 index segments
    pub fn load_existing(base_dir: &Path, segment_size: u64) -> io::Result<Self>;

    /// 连续模式: 从首个数值分段文件名恢复, 或在首次真实写入时初始化内存 base_timestamp
    fn set_or_load_base_timestamp(&mut self, first_ts: i64) -> Result<i64>;

    /// 连续模式: 由 base_timestamp + segment capacity 计算逻辑分段起点
    fn segment_start_for(&self, timestamp: i64) -> Result<i64>;

    /// 连续模式正序写: 只物化上段尾部与当前段前缀, 中间完整分段保持逻辑空洞
    fn append_sparse_continuous_entry(
        &mut self,
        prev_latest: i64,
        timestamp: i64,
        entry: IndexEntry,
    ) -> Result<()>;

    /// 连续模式回填: 目标可能是真实 entry、filler 或逻辑空洞
    fn upsert_sparse_continuous_entry(&mut self, timestamp: i64, entry: IndexEntry) -> Result<Option<IndexEntry>>;
}
```

### 7.3 IndexEntry 序列化 (16 字节核心 + 固定扩展区)

每个 dataset 创建时指定不可变 `index_data_size: u32`，默认 0；dataset meta 和每个 index segment immutable meta 均持久化该值。每条索引的步长为 `align_up(16 + index_data_size, 8)`，所有容量、定位、扩容、恢复和连续时间网格计算使用该步长。

```text
0..8    timestamp: i64 LE
8..14   block_offset_delta: u48 LE
14..16  in_block_offset_units: u16 LE (4-byte units)
16..16+N  自定义数据预留区
剩余至 entry_stride  对齐 padding，必须为零
```

内存 `IndexEntry.block_offset` 仍为绝对 u64 逻辑偏移，指向 BlockHeader，不含数据段 header。磁盘解码为 `base_block_offset + delta`，使用 checked arithmetic。真实 delta 范围为 `0..=0xFFFFFFFFFFFE`；全 1 delta 与 `in_block_offset_units=0xFFFF` 组成 filler/delete 编码，解析时恢复既有内存哨兵，不对 filler 做 base 加法。真实 entry 禁止使用任一哨兵字段。

每段 immutable meta 新增 `base_block_offset: u64`。取触发创建的真实 entry 的绝对 block 起点，不取追加后的写游标；为补 filler 而创建的段，也接收本次真实写入的 block 起点。base 创建后不变。历史更新指向新 tail 时仍必须校验范围，负差值或超限显式报错，禁止截断或自动换段。

自定义数据可通过 Rust `DataSet` 的 `*_with_index_data` API 读写。显式写入恰好 `N` 字节；普通写入新建 entry 时填零，更新已有真实 entry 时保留扩展区。filler 和 delete 清零，删除后重写按新建处理。稀疏索引移动必须保留其他有效 slot 的扩展区；对齐 padding 始终为零。启用这些 API 不改变现有索引格式版本。

[索引专用读写](dataset-index-data.md)复用同一布局：精确读取完整扩展区，或只修改已存在真实槽中的扩展区切片。`index_data_size` 是每槽字节上限；`index_reserved_size` 是稀疏段补点容量，两者无关。该 API 不改变槽位格式或版本。Journal 的索引数据位于独立字段中，不改变 `JournalIndexInfo` 的 18 字节编码。

稀疏乱序覆盖命中时，在同一次索引段独占借用中复用完整解码的旧条目。未命中仍走既有追加或插入路径；同条目且未提供新扩展数据时不写槽位。

索引写入预检只验证 stride 和固定前缀编码，不构造完整槽位或临时扩展区。连续写入在填补 filler 前以及按目标段实际基址准备追加时仍分别校验。

过滤点查复用同一已解码槽位的扩展区；坏槽位及 filler 不进入过滤谓词。已打开索引段继续复用现有 dirty sink，只有成功惰性重开时才克隆并安装 sink。稀疏写入的物化时间戳上界仍取所有有效段的最大值，不依赖段键顺序。

稀疏正序追加在目标段有容量时复用预检取得的段；预检仍使用该段的实际基址。需要换段时保留原有归档、创建和重试流程。

连续索引补齐 filler 时，可在范围确定属于同一索引段的前提下复用段定位。续填起点取该触达边界段实际已发布的 `wrote_count`，不重放或覆盖已发布槽位；每个 filler 仍单独检查槽序、按需扩容并发布写位置，真实槽位前缀与自定义数据在写位置推进前完整写入。失败时已发布前缀保留，不承诺事务或崩溃一致性；跨段或无法证明同段时仍按原方式逐槽定位。后续真实写入可以替换此前失败遗留的已发布 filler，续填不会覆盖已有真实槽位；完整缺失的中间分段保持逻辑空洞。

`count`、`count_with_index_filter` 和按周期计数通过 `IndexReader` 逐段扫描，仅在当前段内持索引段读锁，不持有 dataset 写者锁。计数仍传播槽位解码错误，并维持严格递增扫描下界；不会像存在位图扫描那样跳过坏槽位。按周期计数复用可见条目回调，只对比结果尾项，同周期跨段继续累加，不建哈希表或枚举空周期。

`query_length` 和 `query_length_with_index_filter` 同样在一次持锁内逐段扫描。每个可见条目解码并通过过滤后立即读取其记录长度，不先收集索引列表，因此当前记录的读取错误仍先于后续索引错误返回。查询仍复用锁内的解压缓冲；lazy iterator 不变。

`query` 和 `query_with_index_filter` 的非精确区间也使用同一逐段扫描器，并在解码每个可见条目后立即读取并复制 payload。按 retention 裁剪后起止时间戳相等时，保留原游标和投影循环，避免单条查询的扫描准备开销。

稀疏乱序插入在校验槽位布局、前缀、插入位置以及完成必要扩容后，移动已有槽位并直接写入新槽。隐式扩展区和 padding 直接清零，不创建临时缓冲；显式扩展区直接复制调用方字节。段写位置仍在槽位写入后更新。

稀疏 upsert 在候选段打开并确认没有可覆盖条目之后，如果该段实际尾时间戳大于待补写时间戳，就直接走段内插入。对段间空档，如果紧邻后继段已经物化更晚的槽位，也能排除正序追加，不需要全目录扫描；只看段键不够，后继段为空或实际范围不明确时仍检查全局最大值。此判断不打开后继段文件，也不省略历史段边界变化后的归档范围刷新。通用索引正序入口仍保留全局检查；持索引写者锁的 Dataset 稀疏正序发布使用自己的提交水位。

索引新增和覆盖先验证编码条件，在栈上构建 16 字节前缀，再写入 mmap 槽位，不分配临时完整槽位。新增先校验 header 写入位置字段，再写槽位前缀及自定义数据，完整写入后才发布写位置；覆盖仍先校验旧槽位。真实条目更新且未传扩展数据时，保留原位字节，不读出再写回。稀疏插入移动的路径不变。

本次为不兼容格式调整：索引版本升级，旧版本拒绝打开，不提供迁移、兼容读取或自动升级。新 dataset meta 必须包含 index_data_size；segment meta 的该值必须与 dataset 一致。JournalIndexInfo 保持独立 18 字节绝对定位编码，不记录扩展数据。

索引编码与边界校验必须在写 mmap 前完成。若 data 已追加但 index 范围校验失败，可留下不可见孤儿 payload；不得发布新索引、标记旧数据失效、发送成功通知或写成功 journal。发布失败不设置 dataset 实例级 fence，后续写入可继续，连续补填按实际已发布 `wrote_count` 续填；此边界不是事务或 WAL，不承诺崩溃一致性。

Windows 扩容必须先释放旧映射。只在实际扩容即将解除映射时临时采集 `Closed` 元数据，成功则丢弃；若随后扩容或重映射失败，在段写锁下用该元数据将目录中的同一 `Open` 句柄转为 `Closed`，保留已发布的槽位和 `wrote_count`，并返回本次错误。后续访问按正常的 `Closed` 路径重开该段，按文件实际容量决定是否还需扩容。失败但旧映射仍可用时保持 `Open`。普通写入不采集该快照，段对象也不保留恢复状态。

### 7.4 IndexSegment

```rust
struct IndexSegment {
    path: PathBuf,
    start_timestamp: i64,       // 连续模式下为逻辑分段起点
    entries_capacity: usize,
    wrote_count: usize,          // 已物化 entry 数; wrote_count 之后为逻辑空洞
    mmap: Option<MmapMut>,       // None = closed/unmapped
    sealed: bool,
    is_flushed: bool,             // 内存态: 当前 mmap 内容是否已 MS_SYNC
    queued_for_flush: bool,       // 内存态: dirty 后是否已进入 runtime flush 队列
    current_file_size: u64,      // 运行时文件实际大小 (随扩容增长)
    max_file_size: u64,          // 不可变名义段大小；稀疏补点可超过，连续模式为硬上限
}

impl IndexSegment {
    fn append_entry(&mut self, entry: &IndexEntry) -> io::Result<()>;
    fn lower_bound(&self, target_ts: i64) -> usize;
    fn find_exact(&self, target_ts: i64) -> Option<IndexEntry>;
    fn query_range(&self, start_ts: i64, end_ts: i64) -> Vec<IndexEntry>;

    /// 连续模式 O(1) 查找变体
    fn lower_bound_cs(&self, target_ts: i64, index_continuous: bool) -> usize;
    fn find_exact_cs(&self, target_ts: i64, index_continuous: bool) -> Option<IndexEntry>;
    fn find_entry_index_cs(&self, target_ts: i64, index_continuous: bool) -> Option<usize>;
    fn direct_lookup(&self, target_ts: i64) -> Option<IndexEntry>;

    /// 连续模式: 物化到 target_ts 之前的位置, 缺失项写入 filler
    fn materialize_until(&mut self, target_ts: i64) -> Result<()>;

    /// 读取段内最后一条索引条目的 timestamp (用于回收和 latest 恢复, 无需完全 open)
    fn last_entry_timestamp(path: &Path) -> Result<Option<i64>>;

    /// 生命周期
    pub fn ensure_open(&mut self) -> Result<()>;
    pub fn idle_close(&mut self) -> Result<()>;
    pub fn sync(&mut self) -> Result<()>;

    /// 创建/打开/扩容
    pub fn create(base_dir: &Path, start_timestamp: i64, initial_size: u64, max_size: u64) -> Result<Self>;
    pub fn open(path: &Path, start_timestamp: i64, max_file_size: u64) -> Result<Self>;
    pub fn expand(&mut self) -> Result<()>;
}
```

索引分段的 flush 语义与 data segment 一致:

- 创建、打开、成功 `sync()` 后 `is_flushed=true`。
- `append_entry()` / `overwrite_entry()` 写 mmap 后置 `is_flushed=false`。
- `TimeIndex` 安装 Store 级 dirty sink 后, dirty 状态首次从 true 变 false 时, `IndexSegment` 用自身 `start_timestamp` 将精确 `{ dataset_key, Index { start_timestamp } }` target 加入 Store 级共享 `flush_queue`; 写路径不遍历所有 open index segment。
- `TimeIndex::add_entry()` / `update_entry()` 直接写 mmap-backed index segment, 不再维护 in-memory index buffer; 写入、更新和 flush 路径均不执行 pure-filler cleanup, 现阶段保留已有 pure-filler segment。
- 正序滚段前，对前一个已经完结或跨 grid 的 index segment 直接 `sync()`。稀疏前置段与历史补点不属于正序滚段，见 §7.9。
- 正序滚段前，`TimeIndex` 通过窄 state sink 将当前已有 index segment 的 timestamp 范围同步到 dataset state；这等价于创建后排除新 active segment 的 archived timestamp range。稀疏前置段与历史补点则按最终布局刷新范围。

### 7.5 索引文件布局

```
┌──────────────────────────────────────────────┐
│ IndexFileHeader reserved area (fixed 128B)   │
│ - 固定前缀(9B): magic(4)+version(2)+         │
│   fileType(1)+meta_length(2)                 │
│ - Meta TLV: created_at, file_offset,         │
│   file_size, compress_level, compress_type   │
│ - state_length(2B): 8                        │
│ - State(8B): wrote_position (1×8B)          │
│ - Reserved padding to byte 128               │
├──────────────────────────────────────────────┤
│ Index Area (starts at absolute offset 128)     │
│ timestamp:8 + delta:6 + in_block_units:2        │
│ index_data_size bytes + zero alignment padding│
└──────────────────────────────────────────────┘
```

索引段 state 仅保存 wrote_position；entry count 为 `(wrote_position - 128) / entry_stride`。新增 immutable TLV 仍位于固定 128B header 保留区内，header 内容不得越界。initial/max index segment 必须至少容纳一条 entry。
创建时最大文件大小归一化为 `128 + floor((configured_max - 128) / entry_stride) * entry_stride`；加载时必须与持久化最大大小一致。连续模式加载验证每条 slot 的 timestamp 等于 segment_start + slot，并验证分段起点处于最大容量网格。非连续模式验证段内严格递增及跨段不重叠；损坏文件导致 open 失败，不按空段处理。

**发布边界**: `IndexEntry` 是 record 对查询可见的发布点。Data segment append 必须先写 payload 与 block/header state, 最后才追加或覆盖 index entry；索引段真实槽位前缀和自定义数据在写位置推进前完整写入。若 crash 发生在 index 写入前, data segment 中的孤儿 payload 不可见并按丢失处理。若 crash/reopen 后出现已持久化 index 指向不完整 data 的情况, 读取路径必须通过 block 边界和 record timestamp 校验拒绝返回错误数据; 本库不通过索引事务恢复该写入，运行期发布失败也不阻断后续写入，但不承诺事务或崩溃一致性。

### 7.6 查找算法

| 操作 | 非连续模式 | 连续模式 |
|------|-----------|---------|
| `lower_bound` | 二分查找 O(log n) | 直接计算 O(1) |
| `find_exact` | 二分查找 O(log n) | 直接计算 O(1) |
| `find_entry_index` | 二分查找 O(log n) | 直接计算 O(1) |
| `query_range` | O(log n + k) | O(1 + k) |
| `next_query_entry_at_or_after` | O(log n + 扫描到下一 entry) | O(1 + 扫描到下一 entry) |
| `next_query_entry_at_or_before` | O(log n + 扫描到上一 entry) | O(1 + 扫描到上一 entry) |

其中 `k` = 查询范围内条目数, `n` = 段内总条目数。

`IndexQueryIterator::skip(n)` 复用上述单步推进函数在索引层跳过非 filler entry。它不会读取 data segment, 但为了忽略 filler/deleted entry 仍需要扫描 index entry; 当前 index segment 不维护真实 entry 前缀计数, 因此 skip 的性能收益来自避免被跳过记录的 data segment 读取、block 解压和重复 dataset read 流程, 而不是完全跳过索引扫描。

反向查询使用 `BTreeMap` 的有序 segment registry 从高 timestamp 侧定位候选 segment: 首个候选为 `range(..=end_ts).next_back()`, 后续通过前一个 segment key 向前推进。segment 内使用 `upper_bound_cs(end_ts) - 1` 作为反向起点, 并按 entry index 递减读取到 `start_ts` 边界。

### 7.6.1 TimeIndex 分段注册表与定位

`TimeIndex` 使用单个 `BTreeMap<i64, IndexSegmentEntry>` 保存所有 index segment, key 为 `start_timestamp`:

- `IndexSegmentEntry::Open(...)`: 当前已打开的索引段句柄。
- `IndexSegmentEntry::Closed(IndexSegmentMeta)`: 已 idle-close 或 load-existing 后尚未打开的索引分段元数据。

该注册表天然按 `start_timestamp` 升序维护。load-existing、新建 segment、lazy-open、idle-close、remove pure filler segment 与 retention reclaim 都只更新同一个 map 中的 entry 状态或删除 key。写入路径可以通过 `BTreeMap::last_key_value()` 获取最新段, 不再维护 open/closed 两个列表。

冷打开和关闭在目录写侧串行化；等待已发布段的写锁时不持目录锁。后台只关闭达到空闲超时的打开段，显式关闭可关闭全部段。索引游标只在选段时查目录并刷新计时，同段推进直接复用句柄。对已关闭的旧句柄访问报错；新的查询可取得一个新句柄。访问时间不写入关闭段的元数据或磁盘。

单点查找/更新/删除的 segment 定位规则:

- continuous mode: 通过 `segment_start_for(timestamp)` 直接计算目标 `start_timestamp`, 然后从 `BTreeMap` 中 O(log n) 命中。最多打开一个 closed segment。
- non-continuous mode: 通过 `range(..=timestamp).next_back()` 找 `start_timestamp <= timestamp` 的最后一个候选 segment。若候选段内不存在目标 timestamp, 该 timestamp 不存在; 不逐个打开全部 closed index segment。

范围查询仍需要访问与 `[start_ts, end_ts]` 有交集的多个 segment, 但应利用 `BTreeMap::range` 跳过明显在范围外的前缀/后缀。对于 closed segment, 只打开候选范围内的 segment。

### 7.7 连续模式稀疏分段

连续模式仍保持 O(1) 定位, 但不再要求所有缺失 timestamp 都落盘为 filler。它使用固定逻辑网格:

```text
segment_capacity = floor((index_segment_size - 128) / entry_stride)
time_step        = 1
base_timestamp   = first real write timestamp
segment_ordinal  = floor((ts - base_timestamp) / segment_capacity)
segment_start    = base_timestamp + segment_ordinal * segment_capacity
entry_index      = ts - segment_start
```

**关键约束**:
- 第一次真实写入只初始化 `base_timestamp` 并写入真实 entry, 不从 0、Unix epoch 或其它固定起点补 filler。
- 不新增单独的 `base_timestamp` 文件; 第一次 flush 创建的首个数值 index segment 文件名即为可恢复基准。
- 跨大 gap 正序写入时, 只补目标段与其最近的已存在前驱段（各自从实际已发布 `wrote_count` 续填）; 缺失的中间分段不创建、不写 filler。
- 已创建分段内 `entry_index >= wrote_count` 的位置视为逻辑空洞, `read/query/delete` 行为等价于不存在真实数据。
- 后续回填落在逻辑空洞时, 按需创建目标分段, 只物化该分段起点到目标 timestamp 前一位的 filler, 再写入真实 entry。
- 连续正序写入和回填的 gap fill 不重放或覆盖已发布槽位；此前失败遗留的已发布 filler 可被后续真实写入替换，续填不覆盖真实槽位。提交水位只表示业务水位与有序发布，不充当 filler 续填游标；完整缺失的中间分段保持逻辑空洞。

因此一次正序写入的最坏 filler 访问量小于两个索引分段容量之和减 2, 不随真实 timestamp 跨度增长。

### 7.8 索引保留回收

**职责**: 删除超过数据有效期的索引段文件, 与数据段回收配对进行。

**回收规则 (TimeIndex)**:
```
reclaim_expired_segments(expiration_threshold: i64):
  前置条件: 调用方已 flush() 并对 index segment 执行 idle_close_all();
           所有 index segment entry 均已 sync + unmap, 处于 closed/unmapped 状态
  for (start_timestamp, entry) in index_segments:
    if entry is not Closed(meta):
      continue
    last_ts = IndexSegment::last_entry_timestamp(meta.path)
    if last_ts < expiration_threshold:
      fs::remove_file(meta.path)
      index_segments.remove(start_timestamp)
```

**`last_entry_timestamp` 实现**:
- 仅打开文件一次 (read-only mmap, 不使用 `MmapMut::map_mut` 避免 Windows 锁定)
- 从文件 header 的 `wrote_position` 推算最后条目位置: `128 + (wrote_count - 1) * entry_stride`
- 立即 drop(mmap) + drop(file), 检查完成后不保持打开状态
- 返回 `Ok(Some(last_ts))`, `Ok(None)` 或 `Err`; 空段/`wrote_count==0` 返回 `Ok(None)`
- `DataSet::open` 恢复 `latest_written_timestamp` 时，只需要读取最新非空 index segment 文件的最后一条 entry；delete/filler entry 的 timestamp 仍计入 latest，因此 `read_latest()` 不会回退到更早有效记录。没有任何 entry 时，提交水位默认 `i64::MIN`，公开 getter 返回 `Some(i64::MIN)`。

**关键约束**:
- 回收期间打开的索引段文件必须**检查完成后立即释放** (不用 idle-close)
- 如果 index segment 同时包含过期和未过期 timestamp, 该混合分段必须保留, 不做部分裁剪
- 索引回收不检查 entry 指向的数据段是否仍存在; 查询入口会先按 retention threshold 钳制, 再通过 data segment 边界校验避免读取异常
- 索引回收不调用 public lifecycle `DataSet::close()`, 不关闭 queue, 不移除 Store registry 中的 dataset, 也不使现有 handle 失效
- 数据段和索引段按各自分段时间范围独立回收, 不要求成对删除同一时间窗口

### 7.9 稀疏索引乱序补点

目标是让 `index_continuous == 0` 的 `write(ts, data)` 能插入从未写过的历史时间点，主要服务于尾部附近偶发迟到。沿用有序分段和段内二分查找：不移动业务 payload，不增加旁路索引，不把溢出项逐段向后推。连续模式的固定网格、filler 和 `append()` 契约不变。

#### 段尾预留

- `DataSetConfig.index_reserved_size: u64` 以字节为单位，创建时按最终索引模式解析默认值：稀疏 `1024`，连续 `0`；连续模式拒绝显式非零值。配置存入 dataset meta；当前格式的旧 meta 缺字段时按 `0` 读取，保持已有 dataset 的滚段策略。`0` 只关闭预留，不关闭补点。
- 设 `C` 为归一化的正序索引段容量（扣除 header 后按实际 `entry_stride` 计算）；预留槽数 `R = min(index_reserved_size / entry_stride, C - 1)`。正序追加到 `C - R` 条即停止向该段追加；滚段前确保预留槽已在旧段文件长度内。补点可使用全部 `C` 个槽，满后可以继续增长实际文件。默认 16 字节一槽且容量足够时，预留 64 槽。

#### 段内插入与按需扩容

1. 先校验写权限、record 长度、retention 和索引编码；历史点命中时覆盖或复活原槽，未命中才插入。业务 payload 仍追加到 data tail。
2. 补点可使用全部 `C` 个槽（普通物理扩容规则不变）。需要超过 `C` 且物理槽位耗尽时，每次按 `max(16, floor(index_reserved_size / entry_stride))` 个完整槽位增长，不分裂，不设额外业务上限。预留为 0 仍不在滚段时预留，但满段补点会扩 16 槽。正序阈值 `C - R` 与连续模式硬上限不变。
3. 稀疏段 header 的 `file_size` 仍记录归一化正序段大小；实际文件长度可以更大。重开、只读打开、inspect 和回收应接受对齐的超额物理长度，仍校验配置一致性、`wrote_position` 和段间范围。旧版不能打开越过原上限的文件。整数、mmap、文件系统以及 u48 相对偏移限制不变。
4. 在 dataset 锁内先完成必要扩容和 remap，再移动完整槽位（含扩展区和 padding）、写入条目并发布计数。扩容失败不改已写槽位或计数；原地移动不承诺崩溃原子性。段键、路由区间与 `base_block_offset` 不变，归档时间范围按最终布局刷新。
5. 回收仍按段内最后一条时间戳；补点不跨后继段起点。取消分裂后整个段过期才能释放文件，不能先单独回收原本可能拆出的左半段。

#### 前置段与范围语义

当 `ts < 旧首段起点` 时，创建一个前置段，不重命名原首段：

```text
span = max(1, C / 2)
前置段起点 = min(ts, 旧首段起点.saturating_sub(span))
```

减法按 `i64` 时间戳范围饱和，容量转为跨度时不得截断溢出。容量的一半只是一项时间跨度启发式，不是采样率或容量保证。新段以该下界作为文件名和文件头起点，以本次真实 entry 的 block offset 为 base，首次只写本次条目；**不预填 `timestamp = 0` 或其他占位项**。后续落在该下界与下一段起点之间的补点复用它。若继续写到该下界之前，可再建前置段。

稀疏段统一以起点作为路由下界：重开校验文件名与文件头一致、`段起点 ≤ 首条已写时间戳`、段内严格递增以及 `末条时间戳 < 下一段起点`；连续模式保持原校验。旧格式的合法稀疏段仍可读，但旧程序不能打开首条时间戳大于段起点的文件，不承诺向下兼容。点读和范围路由继续用段起点；实际写入时间范围（含 archived 范围）用首末已物化条目，不用人工下界；历史段创建/扩容后的状态按最终布局刷新，不沿用正序滚段的归档快照假设。

相关变更：[写入行为](dataset-operations.md#稀疏索引补点)、[查询游标](query-iterator.md#七稀疏索引结构变更)、[实施清单](../plan/phase-50-sparse-index-backfill.md)。

---

**相关**: [架构概览](architecture.md) | [数据模型](data-model.md) | [索引连续存储](index-continuous.md)
