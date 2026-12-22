# DataSet 索引数据读写架构

本设计定义 Rust `DataSet`、索引层和 Journal 事件的契约。C ABI、Python、Node.js、Java 和 .NET 绑定沿用同一契约；各语言的接口与返回值见 [Store 与 FFI](store-and-ffi.md)。无需迁移已有记录，dataset 槽位和 Journal 段存储格式不变。

## 数据模型与操作语义

`N = index_data_size` 在 dataset 创建时确定。每个真实索引槽包含 16 字节定位头、`N` 字节自定义数据和零对齐填充。用户偏移从自定义区的首字节开始；既不能修改定位头，也不能访问对齐区。`index_reserved_size` 只控制稀疏段的补点容量，与此上限无关。详细布局见[时间索引](time-index.md)的 IndexEntry 序列化一节。

| 操作 | 自定义区语义 | 启用 Journal 时 |
|---|---|---|
| 普通 `write` / 非空 `append`（含 `*_now`） | 新建或复活时清零；更新已有记录时保留 | `0x11` / `0x13`，不带索引数据字段 |
| 显式 `write_with_index_data` / 非空 `append_with_index_data`（含 `*_now_with_index_data`） | 输入必须恰好 `N` 字节，完整替换，不拼接 | 同一条 `0x11` / `0x13` 携带非零宽度完整值，全零值也携带；零宽省略字段 |
| 空业务 `append*` | 保留现有校验和 no-op 语义，不改索引 | 无事件 |
| `write_index_data` | 仅覆盖真实槽的指定区间，空切片校验后 no-op | 非空提交发一条 `0x14`，不发 `0x11` / `0x13` |
| `delete` | 槽变为 filler，自定义区清零 | 现有 `0x12` 不变 |

## Rust API

```rust
pub fn read_index_data(&self, timestamp: i64) -> Result<Option<(i64, Vec<u8>)>>;
pub fn read_latest_index_data(&self) -> Result<Option<(i64, Vec<u8>)>>;
pub fn write_index_data(
    &self,
    timestamp: i64,
    index_data_offset: i32,
    index_data: &[u8],
) -> Result<()>;
```

### 索引专用点读

`timestamp` 为精确业务时间戳，`-1` 不代表 latest。dataset 为空、目标缺失、已删除、连续索引空洞或过期时返回 `Ok(None)`。latest 在同一把 dataset 锁下读取 `latest_written_timestamp` 并精确查询，命中失败不回退。命中返回实际槽的时间戳及完整 `N` 字节副本；`N == 0` 时返回 `Some((ts, vec![]))`。只读 dataset 支持这两种读取，关闭的 handle 沿用现有打开状态错误。

`DataSet::with_open_inner` → `DataSetInner` retention 检查 → `TimeIndex::find_visible_entry_with_index_data` → 对应 `IndexSegment`。成功命中刷新 dataset 访问时间。不获取业务块缓存，不打开业务数据段，不读正文或校验其时间戳；索引命中不证明正文可读。原有 `read_with_index_data` 仍读取并校验正文。

### 索引专用部分写入

1. 在 `with_open_inner` 中拒绝只读写入。将 `i32` 偏移 checked 转换为 `usize`，以 `checked_add(index_data.len())` 计算末端；负偏移、溢出或末端大于 `N` 返回 `InvalidData`。偏移等于 `N` 仅允许空切片。
2. 沿用 `ensure_not_expired`（`Expired`）。按时间戳精确定位真实槽；缺失、已删除以及物理 filler / 逻辑空洞均返回 `NotFound`。不创建或扩展索引段，不补点、不复活，不要求目标是 latest。空切片仍须通过权限、范围、retention 和目标校验；无 mmap 修改、dirty 标记或 Journal 事件。
3. `TimeIndex` 复用 `prepare_index_data_update` 的连续/稀疏定位和 `Real / Filler / Missing` 分流。在 `IndexSegment` 构造 guard 时校验整槽边界及子区间；guard 保存已校验的起点和借用的输入，独占持有 segment 至提交，避免 mmap 重新映射。`commit` 原地复制到 `entry_pos + CUSTOM_OFFSET + offset`，刷新访问时间并走现有索引段 dirty/flush。原有完整替换入口仍要求输入宽度恰好 `N`，以零偏移复用底层路径。

不读写业务数据段，不修改索引头、填充或相邻槽，不改变 latest、记录数或失效计数，不通知普通 dataset queue，不失效业务块缓存。后续点读和索引过滤可看到已提交字节；持久化复用已有 flush，原地更新不提供崩溃原子性。

直接写子区间优于“读取完整索引区、改副本、回写全区”：两者都可在锁内保证进程内串行，但前者只复制本次修改的字节。

## Journal 集成与失败边界

事件编码以 [Journal 设计](journal.md#索引写事件与兼容性) 为准。`0x11` / `0x13` 内联显式完整值，`0x14` 内联 patch。不要用只含偏移和长度的通知替代字节：消费者延迟读取源 dataset 时，可能只看得到下一次修改后的值。也不要给组合写另发一条 `0x14`，否则一次调用可能只留下两条事件中的一条。

- **预检**：仅在安装 Journal sink 且有索引字节要记时做新增预检。在业务正文或索引 mmap 改动前，检查 `u32` 字段长度、完整事件 payload 及加上 Journal record header 的 raw block 长度；使用 checked 算术，不引入 metadata 的 `u16` 上限。根据 Journal 配置拒绝已能判定连空段都装不下的事件；实际压缩大小或 I/O 等只有 append 时才知道的失败仍可能发生。空业务 append 和空 patch 不承担新增事件的预检。
- **提交**：`write_inner` / `append_inner` 复用本次调用的 `Option<&[u8]>`，带上主操作返回的最终定位信息和业务 append 范围，不回读 mmap。`write_index_data` 提交 guard 后传原 timestamp、offset 和 patch。不带扩展的 `0x11` / `0x13` 保留现有栈编码路径，带字节的事件走变长编码。
- **追加与通知**：在 dataset mutex 内按“主操作提交 → Journal append”执行，沿用现有 dataset → Journal 锁顺序及 Store/dataset 双开关。日志追加成功才推进 sequence 并通知 JournalQueue。容量失败允许封存已有 pending block，但不应产生新记录。已提交的主操作不因 Journal append 或后续 flush 失败而回滚；错误不等于主操作未生效。
- **消费**：`0x11` / `0x13` 仍用原 `index_info` 读取源业务正文，若带 `INDEX_DATA` 则用它作为本次完整替换值。`0x14` 按 dataset ID、时间戳及偏移解释 patch，不走 `read_journal_source_record`。缺字段的旧事件不能补出历史索引值；旧 decoder 不能识别扩展事件。先升级结构化消费者，再启用新生产者。本设计不提供 WAL、历史补录或源数据缺失时的完整恢复。

## 验证边界

- 稀疏和连续模式：精确时间戳、负时间戳、latest 不回退、filler/缺段、retention、只读、关闭和零宽索引；索引专用读不依赖正文。
- 部分覆盖：边界 offset、负偏移、越界和空切片；历史段重开后 patch、flush/reopen 后仍可读、正文和相邻字节不变、过滤立即使用新值。
- Journal：旧 golden bytes、新格式 round-trip 和畸形输入；正序、纠正、乱序、前向/同时间戳追加、独立 patch、双开关和空操作；已预判错误不修改数据，提交后的追加失败不回滚；JournalQueue 收到 `0x14` 而普通队列不补投。
