# Dataset 细粒度锁重构规格

2026-12-29 · 目标架构：[Dataset 细粒度锁与写入流水线](../../design/dataset-fine-grained-locking.md)。该文档定义具体锁顺序、关闭行为及失败处理；本规格定义可验证的交付边界。

## 不变量

1. 不改变磁盘数据、索引、state 和 journal 格式，不引入 WAL 或事务，不改变 public API 签名。不替换现有 Rust 存储引擎或语言 wrapper 的生命周期约定。
2. `latest_written_timestamp` 是成功发布索引的最大 timestamp，不是准备水位、连续前缀或刷盘位置。公开读取不拿 dataset 锁；完整保留 `Option<i64>`，包括合法的 `i64::MIN` 和 `-1`。`read_latest*` 固定一次读取的时间戳，不回退。
3. 读不拿 dataset 写者锁；目录只管理 `Arc` 句柄和布局，段读写锁保护 mmap。跨 index/data 读取必须能发现失效引用，不能返回不一致的索引与 payload。批量查询迁移后不是并发快照。
4. 递增写入的耗时阶段可重叠：持数据写者锁写 data 并推进准备水位，拿到索引写者锁再放数据写者锁；释放真实条目的段写锁后推进提交水位，再释放索引写者锁。点读可以短暂领先于 latest。其他写路径先按固定顺序获取两把锁再重新判定；自动 queue timestamp 在数据写者锁内分配。
5. close 拒绝新操作，不引入 `Closing` 或等待整批 API 的生命周期锁；段 mmap 按资源锁关闭，旧句柄不能重新打开已撤销资源。读缓存、未命中与空查询也要检查关闭。可恢复的 idle-close 与永久关闭分开。
6. 无索引的 payload 不可被普通读取；不破坏索引结构时允许后续较大 timestamp 提交。同步仍然保持数据先于引用它的索引，queue 和 journal 保留发布顺序。

## 分阶段交付

- **水位边界**：先使公开水位摆脱 `DataSetInner` 锁。在目录、mmap 与关闭迁移前不降低原有同步级别，也不宣称已经实现并行读写。提供可确定复现的锁独立性测试。
- **段读边界**：建立段句柄、目录生命周期和跨段引用校验；读/查询/缓存依次迁移，慢路径和后台写操作始终保留可验证的一致性边界。若某类读尚未迁移，明确保留旧边界，不另起绕过 mmap 同步的读路径。
- **写者流水线与关闭**：在读路径和资源同步可独立工作后，打通正常 forward 写的交接以及 queue、journal、flush、close；旧 mutex 不再是 record I/O 的全局串行点。

验收必须用可控交错证明并发顺序，不以线程数量或没有报错替代证据。性能结论须有 history-query/tail-write、同 tail 多写者和单线程基线的实际对比。

## Index 共享读句柄与退休切片

该切片先独立交付索引目录的点读句柄和生命周期边界；后续阶段将共享目录接入 Dataset 点读、范围查询和写入流水线。

- `IndexReader` 是 `TimeIndex` 索引目录的内部拥有型读句柄，clone 之间共享同一目录、连续模式 base 与退休状态，不复制目录元数据。
- 连续模式 `base_timestamp` 由共享目录状态作为唯一查找事实源；初始为空，首次设置后保持不变，`i64::MIN` 是合法 base，不充当空值哨兵。
- 独立点读先解析段句柄，再在索引段读锁内重读精确条目并执行 guarded callback。callback 期间不持有索引目录锁，锁顺序为索引段读锁 → 数据段读锁；映射缺失、锁毒化和已退休路径返回错误，不 panic。
- 读路径与写路径对同一 closed 段 key 共用 cold-open coordinator；同一 key 最多产生一份映射，旧句柄在 idle-close、retirement 或 segment 摘除后不得自行重映射。
- 目录 retirement 是永久状态：撤销后拒绝新的查找和 install，唤醒并废弃未完成的 cold-open claim；当前只暴露 crate 内部入口与测试，不改变 Dataset API。
- `reclaim_expired_segments` 不能在目录快照后直接 unlink。先按原 closed generation 身份（同一 cold-open gate）在目录写锁内核验并摘除，再删除文件；若目录项已重开为 Open 或变为新 generation，则保留目录项与文件。正在进行的 cold-open 在安装时复核身份，失败后丢弃本地映射并重新解析。
