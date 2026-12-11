# 批量长度查询按段扫描

以 `03f2b5f` 为基线，仅优化 Rust `query_length` / `query_length_with_index_filter`。优先复用按段计数的遍历规则，而非先收集索引列表或修改 lazy cursor。遍历和长度读取须逐条交错；保留公开 API、磁盘格式、锁边界、retention、过滤、坏槽位与数据读取错误的优先级、缓存所有权及访问记账。`query`、lazy iterator、位图、压缩和写入不变。

使用索引定位计数与差分测试确认等价性；以独立 Release 测量短区间与多段查询、过滤与无过滤，收益不足或正常短查询明显退化时不保留。未获再次明确确认不提交。
