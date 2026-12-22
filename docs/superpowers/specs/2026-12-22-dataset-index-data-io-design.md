# DataSet 索引专用读写与 Journal 扩展 Spec

以 [索引数据读写架构](../../design/dataset-index-data.md) 为 API、锁和行为规范，以 [Journal 设计](../../design/journal.md#索引写事件与兼容性) 为线格式规范。

验收：Rust 索引专用点读及原地部分写入覆盖稀疏和连续索引；Journal `0x11`、`0x13` 可携带完整显式值，`0x14` 携带非空补丁，旧编码不变。预检拒绝可确定的容量错误；提交后日志失败不回滚。普通队列及 wrapper API 不变。旧结构化消费者须先升级。
