# Rust 过滤点读与范围计数

## 目标与范围

给 Rust `DataSet` 增加单时间戳过滤和不读取数据段的范围计数。不改变已有 API、wrapper、磁盘格式、Queue 或 Journal，不引入计数元数据或二级索引。

## API

所有方法均以 `&self` 调用。令 `filter: &CompiledIndexFilter`，时间戳参数均为 `i64`。

| 方法 | 返回值 |
|---|---|
| `read_with_index_filter(timestamp, filter)` | `Result<Option<(i64, Vec<u8>)>>` |
| `read_latest_with_index_filter(filter)` | `Result<Option<(i64, Vec<u8>)>>` |
| `read_exist_with_index_filter(timestamp, filter)` | `Result<bool>` |
| `read_length_with_index_filter(timestamp, filter)` | `Result<Option<u32>>` |
| `count(start_ts, end_ts)` | `Result<usize>` |
| `count_with_index_filter(start_ts, end_ts, filter)` | `Result<usize>` |

过滤入口在 dataset 打开状态检查后、空结果之前验证 `index_data_size`，不符返回 `InvalidData`。点读用精确时间戳（包括 `-1`）；缺失、过期、删除、filler 或不匹配返回 `None`／`false`。Latest 只查最大已写时间戳，绝不回退。

计数使用对应 `query` 的闭区间、retention 和可见索引项口径，空范围为 `0`。正常数据下结果等于对应 `query` 的 `.len()`；计数不验证正文可读性。不能因范围很宽而分配位图，也不能吞掉索引扫描错误。每次调用持有一次 dataset 锁。

## 方案选择

- **采用**精确查找槽位后直接匹配 mmap 索引字节。复用现有正文或长度读取；存在性和未命中项不触碰数据段。相比复用单点区间查询，避免区间游标和结果分配；相比 `read_with_index_data`，避免复制索引字节及过早读取正文。
- **采用**现有索引游标计数，扫描状态不随结果增长。不用 `query(...).len()`、`query_exist` 位图或索引列表，避免正文读取或结果物化。段级计数优化留待基准证明需要时再做。
