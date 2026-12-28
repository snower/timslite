# 内部 Block 减拷贝设计

优化 Journal raw 读、恢复、seal 和范围扫描，以及普通 dataset 的大记录写入与压缩冷读。仅改变内部缓冲和遍历方式。公开 API、磁盘格式、返回值所有权、锁边界和依赖保持不变。

## 方案与边界

- Journal：使用短生命周期的 `Cow<[u8]>` 表达 mmap raw 切片或解压结果。恢复沿用完整前缀判定；seal 在写入 mmap 前释放输入借用。范围查询持现有 JournalLog 锁，按注册 segment 和 block 顺序处理，跳过不相交 block，交集内只解压一次且仅复制结果记录。保留区间裁剪、可见边界、只读重开及损坏报错；不缓存 mmap 或解压块到下次调用。
- Dataset：Zstd 单记录块分段编码头、payload 和 padding，使用统一 encoder/checksum 设置，保留压缩输出暂存以按实际大小扩容与写回。Deflate 保留连续输入。冷读将已验证的块长度作为 Zstd 输出初始容量；任何仍直接使用通用有界解压 helper 的调用方不得因其宽泛上限而提前分配大缓冲。保留窗口限制、完整解码/校验 checksum、超限拒绝以及最终精确长度检查。
- 不采用跨调用强缓存（生命周期/失效成本更高）、公开借用式 API、直接覆盖 mmap 输入的压缩输出或改变块格式。

### 存储边界

- Journal seal 先从短期 mmap 借用中产出 owned 压缩结果；检查目标物理位置，结束借用后再扩容和写回。若压缩结果超过段上限，在任何写回之前返回 `SegmentFull`，现有 rollover 只重试尚未提交的新 sequence，旧段保留原 pending raw block。不引入 sealed raw 写入格式。
- Journal 扫描以恢复后的 `wrote_position`、`record_count` 和映射长度为共同上限，使用 checked arithmetic。查询裁剪到 `[1, next_sequence-1]`，按已存在 segment 返回升序结果，保留无 segment 或段间 gap 不产出记录的行为；重叠时以较新 base 为准，与点读路由一致。跳过不相交 payload；命中块的记录边界或连续 sequence 损坏时报错，不扩大可见前缀。恢复仍将坏尾部视为不可见。沿用当前可读 flags，不添加兼容性破坏的格式限制。
- Journal 相交块解压限制为声明输出长度，并验证实际长度。聚合块另受 `BLOCK_MAX_SIZE` 限制；独占 Journal 记录可携带 u32 长度的索引字节，不套用业务 payload 的 4 MiB 上限，不直接按声明长度预分配。使用现有通用有界解压入口。
- Dataset 只在按块类型验证 `uncompressed_size` 后预分配；准确长度时仍消费至 decoder EOF 以检查 checksum。Zstd multipart 包括 0–3 个零 padding，沿用现有 level、checksum、记录大小和跨度检查。

## 验收

Journal 验证 raw 借用及单块解压次数、跨块/跨段范围与点读等价、半写恢复与损坏边界。Dataset 验证 multipart 编码后内容、padding、checksum、Deflate roundtrip、冷读的短/超限/坏 checksum 拒绝和原有扩容路径。源码和确定性测试用于确认减少搬运，不把它当作吞吐或延迟测量。
