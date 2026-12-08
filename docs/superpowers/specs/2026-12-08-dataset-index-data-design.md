# DataSet 固定长度索引数据

## 目标与范围

让调用方为记录写入固定长度的自定义索引数据，为以后 `query` 在解压正文前筛选记录提供数据。本期只新增 Rust `DataSet` API，不改变 `query`、wrapper、队列或 Journal 契约。扩展点读接口不做过滤，仍读取正文。

## 方案选择

- **采用：复用现有索引 slot 的扩展区。** 自定义数据与 timestamp 和正文定位一起存储，将来遍历索引即可读取，无需查找第二份文件。空间按槽固定占用，连续索引的 filler 也占相同步长。
- **不采用：按 timestamp 单独维护 sidecar。** 可独立组织数据，但需要额外查找、同步写入和回收；现有 slot 已预留所需空间。

## API 契约

- 新增 `write_with_index_data(timestamp, data, index_data)`、`write_now_with_index_data(data, index_data)`、`append_with_index_data(timestamp, data, index_data)`、`append_now_with_index_data(data, index_data)`。`index_data` 为 `&[u8]`，返回 `Result<()>`；`_now` 沿用现有取时逻辑。
- 显式 API 在修改数据前验证 `index_data.len() == index_data_size`；不匹配返回 `InvalidData`，`N = 0` 时只接受空切片。`index_data_size` 仍只在创建 dataset 时设置。
- 显式写入（含原地纠正、纠正回退和乱序写）及成功的非空追加整块替换索引数据。向同 timestamp 的已有 tail 追加只替换、不拼接索引数据；空正文沿用现有 no-op 规则，不更新索引，但显式 API 仍要求索引数据长度合法。
- 普通 `write` / `append` 新建记录时填 `N` 个零字节，修改已有记录时保留原值。删除清零；filler 变成真实记录时按新建处理。全零是合法字节值，不表示独立的缺失状态。
- `read_with_index_data(timestamp)`、`read_latest_with_index_data()` 返回 `Result<Option<(i64, Vec<u8>, Vec<u8>)>>`。第三项恰好 `N` 字节，不含对齐填充。不存在、已删除、过期均返回 `None`；latest 不回退。当前格式下原本为零的扩展区读作 `N` 个零字节。

## 内部实现约束

- 保持 `[16 字节核心 | N 字节自定义数据 | 零对齐填充]` 和当前格式版本不变。`IndexSegment` 提供按槽访问扩展区的内部能力；`IndexEntry` 仍只持有核心定位字段。稀疏索引插入、移动、分裂必须保留其他记录的扩展区。
- `TimeIndex` 的内部写入区分显式替换和默认行为；点读由一次索引定位取得核心字段及按需复制的扩展区。普通点读和查询不复制扩展数据。未来查询可先借用索引字节筛选，再读取匹配记录的正文，本期不引入查询语法。
- 正文与索引更新使用同一 dataset 锁；原地修改路径先准备目标索引槽并完成可预先执行的校验，再修改正文并更新该槽。沿用现有持久化和故障边界，不承诺跨文件崩溃原子性。正常缓存失效、队列通知与 Journal 语义不变；Journal 不携带这段字节。

## 验收重点

覆盖稀疏和连续索引、`N = 0` 和非对齐长度、错误长度无副作用、原地纠正及回退、乱序插入和分裂、同 timestamp 追加及空追加、旧 API 保留、删除后重写、flush/关闭后重开以及 latest 的精确读取语义。
