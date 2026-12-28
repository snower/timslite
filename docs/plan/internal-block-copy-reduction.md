# 内部 Block 减拷贝 checklist

- [x] Journal raw 点读、恢复、seal 不复制整个 raw block。
- [x] Journal 范围查询按 block 顺序读取，每个相交压缩块只解压一次。
- [x] 普通 dataset Zstd 单记录块不拼接完整 raw payload。
- [x] 普通 dataset Zstd 冷读按已校验长度预留容量，保留边界校验。
- [x] 验证磁盘格式、公开 API、读取与恢复行为兼容。

回归用例中，同一压缩块查询 130 条记录时从解压 130 次降为 1 次；另覆盖跨段区间、压缩膨胀换段、只读截断恢复、Zstd checksum、边界和 Deflate 回读。不将操作次数等同于吞吐提升；未运行性能基准。
