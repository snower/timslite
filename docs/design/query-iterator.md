# 查询迭代器 - 当前实现边界

> 目标: 范围查询不一次性加载 record payload。public Rust iterator 持有 Store-managed dataset, 每次推进时重新通过 dataset 的正常 read 流程读取当前可见的 index entry 和 record。

## 一、状态分层

| 层级 | 当前状态 | 说明 |
|------|---------|------|
| `DataSet::query()` | 兼容便利 API | 单次 dataset 锁内按索引 cursor 读取，最终仍返回 `Vec<(i64, Vec<u8>)>`，不物化完整中间索引列表 |
| `DataSet::query_iter()` | dataset-managed lazy iterator | `QueryIterator` 持有 `Arc<Mutex<DataSetInner>>`, `IndexQueryIterator`, `HotBlockCache` |
| `DataSet::query_length_iter()` | dataset-managed lazy length iterator | `QueryLengthIterator` 复用 `IndexQueryIterator` 推进, 只读取 record header/data_len |
| `TimeIndex` | mmap-backed index segments | `add_entry()` 直接写入 index segment; 不维护额外的待刷索引列表 |
| `HotBlockCache` | Rust 查询局部缓存 | 单次 iterator 内复用最近命中的 immutable compressed block |
| C ABI iterator | snapshot wrapper | `wrapper/cffi` 通过 public API 收集结果或 length snapshot, 不暴露 crate-private iterator 内部 |

## 二、当前流程

Vec 查询在一次 dataset 锁内完成，保留调用期间的一致性边界。lazy iterator 创建时固定有效查询范围，每次推进在一次 dataset 锁内完成索引定位和 record 读取；两次推进之间允许并发修改，不承诺创建时的完整数据快照。cursor 不保存 mmap 借用。`query_length` 返回每条可见 record 的长度，不等同于索引条数统计。

前台查询 API（包括创建惰性迭代器）在取得 Dataset 锁并确认 handle 可用后刷新一次 `DataSet.last_used_at`；空结果、未命中和执行中报错也计入。查询执行过程及迭代器推进不刷新 Dataset 计时。实际访问的索引段和数据段则独立计时；批量路径不逐槽取时，命中解压热块且未访问数据映射时不刷新数据段。

索引游标在初次选段、跨段或游标失效后重新选段时，取得可用映射后刷新该段的空闲计时。连续使用已有游标推进同一打开段时不取时；如果该段已被后台关闭，下一次推进按需重开、初始化段计时，并沿用原有的游标校验与重新定位规则。此规则同时适用于正向、反向和带过滤的游标；批量段扫描仍按段记录访问。

惰性记录和长度迭代器分别记录最近一次定位的数据段文件起始偏移，不保存映射引用。`query()`、`query_length()` 及其过滤版本也在单次扫描的局部变量中维护这个偏移，不在段集合上安装共享计时状态。热块或局部解压缓冲命中时直接返回；未命中时复用探测时算出的段偏移。首次访问或切换段时刷新计时，继续访问同一段且映射仍可用时不执行活动计时逻辑；若两次迭代推进间段已关闭，重新映射并初始化计时。点读的计时不变。

`query_exist` 逐段扫描索引并直接设置位图，不物化中间索引条目列表。它保留原扫描的行为：打开索引段失败时返回错误，无法解码的槽位与 filler 不设置位；retention 只移动扫描起点，不改变位图的起始时间戳。带索引过滤的位图查询仍走过滤游标。

批量记录和长度查询在同一次 dataset 锁持有期内，可复用一个全局缓存未接收的已解压压缩块；局部缓冲区在查询返回前释放。lazy iterator 跨 `next()` 仍只保留对全局缓存块的弱引用。局部热缓存未命中后仍查全局缓存，但不重复做同一次弱引用探测。可变的 raw/pending 块不参与缓存。

批量查询在定位数据段前探测局部解压缓冲。命中时不再解析 mmap 块头，仍用冷路径的记录校验检查记录边界、长度和时间戳；首次填充缓冲前仍校验块头。全局缓存命中的点读行为不变。

```text
DataSet::query_iter(start_ts, end_ts)
    -> clamp retention query range
    -> QueryIterator::new(dataset Arc, start_ts, end_ts)

QueryIterator::next_entry()
    -> lock dataset
    -> IndexQueryIterator 通过 DataSetInner/TimeIndex 按当前 segment position 查下一条 index entry
    -> update cursor and next_ts to entry.timestamp + 1
    -> lock dataset
    -> DataSetInner::read_entry_with_hot_cache(entry, hot_block)
    -> skip filler/deleted/expired entries
    -> return (timestamp, Vec<u8>)
```

`QueryLengthIterator` 使用相同推进模型, 但最终调用 `read_entry_data_len_with_hot_cache()` 只读取 record length。

## 三、链式控制 API

`QueryIterator` 和 `QueryLengthIterator` 提供与标准 iterator 风格一致的链式方法:

```rust
dataset.query_iter(start_ts, end_ts)?
    .reverse()
    .skip(100)
    .collect_take(20)?;
```

- `reverse(self) -> Self`: 切换为从大 timestamp 到小 timestamp 推进; 不创建 index snapshot。
- `skip(self, n: usize) -> Self`: 当 receiver 仍是原始 `QueryIterator` / `QueryLengthIterator` 时, 使用 `IndexQueryIterator` 在索引层跳过 `n` 条非 filler entry, 不读取 data segment。若调用方先使用 `filter`、`map` 等标准 iterator adapter, receiver 已变为标准 adapter 类型, 后续 `.skip()` 走标准库 `Iterator::skip()` 语义。
- `collect_take(self, n: usize) -> Result<Vec<_>>`: 最多读取并返回 `n` 条实际结果, 不先 `collect_all()` 再截断。

`skip()` 的计数口径是索引中 `!entry.is_filler()` 的条目。它不会为了确认 data segment 是否存在、record 是否仍可读取而访问 data segment; 后续 `next()` / `collect_take()` 仍按现有读取路径处理 data segment 缺失、过期或校验错误。

`skip()` 是惰性的: 方法调用只记录跳过意图, 第一次真正读取时才通过 dataset/TimeIndex 扫描索引并推进范围边界。`skip().reverse()` 与 `reverse().skip()` 的边界不同:

- `skip(n).reverse()` 先从低 timestamp 侧跳过 `n` 条真实 index entry, 再倒序读取剩余范围。
- `reverse().skip(n)` 先切换到高 timestamp 侧, 再从高 timestamp 侧跳过 `n` 条真实 index entry。

## 四、HotBlockCache

`HotBlockCache` 属于单个 iterator。它不保存可变 raw block, 也不拥有全局 cache entry payload; 对 immutable compressed block, hot cache 只保留全局 `BlockCache` entry data 的 weak reference。全局 cache invalidate 或 dataset close 清理 scope 后, hot cache 命中自然失效。

## 五、边界声明

- Rust public iterator 生命周期受 dataset 管理; dataset 关闭后 iterator 继续读取会返回 dataset closed 类错误。
- iterator 可保存当前 index segment `start_timestamp` 与 entry offset 作为推进提示, 但不持有 `IndexSegment`、mmap 或文件句柄; 每次推进仍通过 dataset 当前 `TimeIndex` 校验 dataset/segment 状态并读取下一条 index entry。
- 后续 delete/out-of-order/correction 可能影响 iterator 之后的读取结果; iterator 不提供创建时 index snapshot 语义。
- FFI iterator 仍以 wrapper 侧 public API 结果为边界, 不暴露 `IndexEntry`、`QueryIterator` 或 `HotBlockCache` 内部类型。

## 六、内存与性能口径

| 场景 | 当前实现口径 |
|------|-------------|
| `DataSet::query()` | collect 全部结果到 `Vec`, 内存随结果集增长 |
| `DataSet::query_iter()` | 持有 dataset handle、index position cursor、当前 hot block 和当前 record |
| `DataSet::query_length_iter()` | 持有 dataset handle、index position cursor 和当前 hot block, 不读取 payload |
| C ABI iterator | wrapper snapshot 语义, 内存上界由 wrapper 收集结果决定 |

`skip()` 可避免被跳过记录的数据段读取、block 解压和重复 record materialization, 但仍需要扫描 index entry 来跳过 filler/deleted 条目。当前 index segment 不维护真实 entry prefix count, 因此 skip 不是无代价跳过所有 filler 的 O(1) 操作。

禁止表述:

- 不得把 `DataSet::query()` 描述为流式返回。
- 不得再声明 Rust iterator 使用旧的 source-list 查询模型。
- 不得把 FFI 当前实现描述为 zero-copy 或严格常量内存。

## 七、稀疏索引结构变更

正常同段推进只按段键访问一次段注册表；旧槽位校验与后续读取复用该段。扫完当前段才查相邻段。游标不保存结构版本，段访问时间更新与空闲关闭语义不变。

同段稀疏游标仍有效且相邻槽位的时间戳足以证明范围边界时，正向跳过下界二分搜索，反向跳过上界二分搜索。反向保留下界截止，避免解码范围外槽位。过滤扫描从同一个已校验槽位读取 entry 并借用扩展区，先排除 filler、匹配过滤条件，再访问数据段。

稀疏补点可能在原段内移动当前槽位；扩容本身不变更段键。`IndexEntryPosition` 增加槽位当时的 `timestamp: i64`，保留 `segment_start_timestamp` 和 `entry_index`。正反向推进都在持有 dataset 锁期间校验：原段存在、槽位仍有效且该槽时间戳等于游标记录时，沿用原位置；否则丢弃物理游标，按当前 `[start_ts, end_ts]` 从全局段注册表重新定位，不要求原条目仍存在。

现有时间边界已经排除越过的时间戳（正向 `checked_add(1)`、反向 `checked_sub(1)`）；重定位不回头、不重复返回已越过的条目。迭代仍非快照，尚未越过的补点可以被读到；`reverse()`、`skip()` 原有的游标重置行为不变。连续模式无需新增槽位校验成本。

---

**相关**: [数据集操作](dataset-operations.md) | [时间索引](time-index.md) | [后台任务与缓存](background-and-cache.md)
