# 查询迭代器 - 当前实现边界

> 目标: 范围查询不一次性加载 record payload。public Rust iterator 持有 Store-managed dataset, 每次推进时重新通过 dataset 的正常 read 流程读取当前可见的 index entry 和 record。

## 一、状态分层

| 层级 | 当前状态 | 说明 |
|------|---------|------|
| `DataSet::query()` | 兼容便利 API | 以有界索引批次推进，最终仍返回 `Vec<(i64, Vec<u8>)>`，不物化完整中间索引列表 |
| `DataSet::query_iter()` | dataset-managed lazy iterator | 持有 `DataSet`、`IndexQueryIterator`、当前数据段句柄和 `HotBlockCache` |
| `DataSet::query_length_iter()` | dataset-managed lazy length iterator | `QueryLengthIterator` 复用 `IndexQueryIterator` 推进, 只读取 record header/data_len |
| `TimeIndex` | mmap-backed index segments | `add_entry()` 直接写入 index segment; 不维护额外的待刷索引列表 |
| `HotBlockCache` | Rust 查询局部缓存 | 单次 iterator 内复用最近命中的 immutable compressed block |
| C ABI iterator | snapshot wrapper | `wrapper/cffi` 通过 public API 收集结果或 length snapshot, 不暴露 crate-private iterator 内部 |

## 二、当前流程

Vec 查询和惰性迭代都不持有 dataset 写者锁，不提供数据快照。批量查询在入口、惰性迭代在创建时按当时的 retention 下界裁剪一次起点；后续批次、推进、跳过和投影不再重算。游标保留当前索引段句柄和槽位提示，不保存 mmap 借用或跨调用的读锁。过滤只在选条时评估，投影直接使用已选条目，可能将选条时捕获的索引元数据与较新的完整原地 payload 配对。并发回收仍可能使段不可访问；访问失败时返回实际错误，不重新判断过期来跳过。`query_length` 返回每条可见 record 的长度，不等同于索引条数统计。

前台查询 API（包括创建惰性迭代器）在确认 handle 可用后刷新一次 `DataSet.last_used_at`；空结果、未命中和执行中报错也计入。查询执行过程及迭代器推进不刷新 Dataset 计时。实际访问的索引段和数据段独立计时；命中解压热块且未访问数据映射时不刷新数据段。

索引游标在初次选段和跨段时查目录并刷新段级空闲计时。同一段内借用现有句柄，只更新槽号和时间戳，不克隆目录或段读取器，不查目录、不续期。跨段时把新段读取器移入游标；单步选条或批量选条结束后释放读锁，再读 payload。持有的段已被关闭时，下一次访问该句柄返回 `MmapError`；新查询可开启新的段句柄。此规则适用于正向、反向和带过滤的游标。

惰性记录和长度迭代器与批量记录扫描，在热块旁保存最近定位的拥有型数据段句柄。索引选条后，本地不可变热块命中直接解码并核对时间戳，不查数据目录、不加数据段锁，也不刷新段活动时间；数据 mmap 已空闲关闭不影响命中。未命中才访问数据段：首次访问或切换段查目录并在取得有效读锁后刷新，同段复用不刷新。局部解压缓冲仍走段读锁；需要数据映射时，旧句柄不会自动重新打开。

`query_exist` 逐段扫描索引并直接设置位图，不物化中间索引条目列表。它保留原扫描的行为：打开索引段失败时返回错误，无法解码的槽位与 filler 不设置位；retention 只移动扫描起点，不改变位图的起始时间戳。带索引过滤的位图查询仍走过滤游标。

批量记录和长度查询可复用一个全局缓存未接收的已解压压缩块；局部缓冲区在查询返回前释放。lazy iterator 跨 `next()` 仍只保留对全局缓存块的弱引用。局部热缓存未命中后仍查全局缓存，但不重复做同一次弱引用探测。可变的 raw/pending 块不参与缓存。

批量查询在取得数据段读锁并确认映射可用后探测局部解压缓冲。命中时不再解析 mmap 块头，仍检查记录边界、长度和时间戳；首次填充缓冲前仍校验块头。

```text
DataSet::query_iter(start_ts, end_ts)
    -> clamp retention query range
    -> QueryIterator::new(dataset Arc, start_ts, end_ts)

QueryIterator::next_entry()
    -> advance within the clamped range (check retirement and mapping on index resource access)
    -> skip filler entries; evaluate filter once during selection
    -> project from the local hot block, or resolve and lock the data segment on a miss
    -> return (timestamp, Vec<u8>)
```

`QueryLengthIterator` 使用相同推进模型，但最终只读取 record length，不复制 payload。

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
- 反向 `collect_all(self)` 在一次段读锁内按槽位递减选取最多 256 条，摊薄稀疏索引的范围定位，再释放索引锁并逐条读取 payload。批次不跨公开调用保存，不改变 `next()` 或 `collect_take()` 的惰性推进规则，也不提供快照。

`skip()` 的计数口径是索引中 `!entry.is_filler()` 的条目。它不会为了确认 data segment 是否存在、record 是否仍可读取而访问 data segment; 后续 `next()` / `collect_take()` 仍按现有读取路径处理 data segment 缺失、过期或校验错误。

`skip()` 是惰性的: 方法调用只记录跳过意图, 第一次真正读取时才通过 dataset/TimeIndex 扫描索引并推进范围边界。`skip().reverse()` 与 `reverse().skip()` 的边界不同:

- `skip(n).reverse()` 先从低 timestamp 侧跳过 `n` 条真实 index entry, 再倒序读取剩余范围。
- `reverse().skip(n)` 先切换到高 timestamp 侧, 再从高 timestamp 侧跳过 `n` 条真实 index entry。

## 四、HotBlockCache

`HotBlockCache` 属于单个 iterator。它不保存可变 raw block, 也不拥有全局 cache entry payload; 对 immutable compressed block, hot cache 只保留全局 `BlockCache` entry data 的 weak reference。全局 cache invalidate 或 dataset close 清理 scope 后, hot cache 命中自然失效。

## 五、边界声明

- 创建 Rust public iterator 时检查 Dataset 是否关闭；已创建的 iterator 推进不再检查 Dataset 标记。关闭后，空范围或未命中可以正常结束，需要访问已退休索引段时由段访问返回错误。
- iterator 持有当前索引段和数据段的打开句柄，但不跨调用持锁或借用 mmap。正在使用的旧映射失效时，返回读取错误而非换代重试。
- 后续 delete/out-of-order/correction 或索引数据/过滤变化可能影响 iterator 之后的读取结果; 已选条目不会二次复核，可能返回旧引用或选条时捕获的索引元数据与较新的完整原地 payload; iterator 不提供创建时 index snapshot 语义。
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

公开惰性迭代在一次索引段访问中跳过连续的 filler，不把其交给 payload 或长度投影；连续索引的同段推进按固定时间戳网格定位，稀疏索引仍用槽位提示和下述复核规则。不跨 `next()` 持锁或预取条目。

正反向惰性选择先沿用普通解码，只有遇到可跳过的 filler 才在该次 seek 的余下槽位启用快判。快判必须通过槽位范围、stride、成对哨兵及对齐填充验证；疑似损坏的槽回到原解码路径。快判结果仍按原时间戳边界决定停止或跳过；原始槽位遍历和批量扫描不改。

正常同段推进不访问段注册表；旧槽位校验与后续读取复用该段。扫完当前段才查相邻段。游标不保存结构版本。

同段稀疏游标仍有效且相邻槽位的时间戳足以证明范围边界时，正向跳过下界二分搜索，反向跳过上界二分搜索。反向保留下界截止，避免解码范围外槽位。过滤扫描从同一个已校验槽位读取 entry 并借用扩展区，先排除 filler、匹配过滤条件并选定条目，再访问数据段；选定后的投影不再复核过滤条件。

稀疏补点可能在原段内移动当前槽位；扩容本身不变更段键。`IndexEntryPosition` 保存索引段句柄、槽位和时间戳。正反向推进都在段读锁内校验：原段槽位仍有效且时间戳相符时沿用原位置；否则在同一段按当前 `[start_ts, end_ts]` 重新定位，不要求原条目仍存在。

现有时间边界已经排除越过的时间戳（正向 `checked_add(1)`、反向 `checked_sub(1)`）；同段定位不回头、不重复返回已越过的条目。迭代仍非快照，尚未越过的补点可以被读到。连续模式无需新增槽位校验成本。

---

**相关**: [数据集操作](dataset-operations.md) | [时间索引](time-index.md) | [后台任务与缓存](background-and-cache.md)
