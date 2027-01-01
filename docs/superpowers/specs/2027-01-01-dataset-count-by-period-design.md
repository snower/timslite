# DataSet 按周期计数设计

调用方可按固定周期统计一个时间范围内当前可见的记录，而不读取业务正文。

```rust
pub fn count_by_period(&self, start_ts: i64, end_ts: i64, period: i64)
    -> Result<Vec<(i64, usize)>>;
pub fn count_by_period_with_index_filter(
    &self, start_ts: i64, end_ts: i64, period: i64, index_filter: &CompiledIndexFilter,
) -> Result<Vec<(i64, usize)>>;
```

- 只扩展 Rust `DataSet`；不变更已有 API、磁盘格式、依赖或 wrapper。
- 范围 `[start_ts, end_ts]` 含两端，起点按 retention 下界裁剪一次；沿用 `count` 的关闭检查、可见性和扫描错误传播，不提供快照。
- 过滤器宽度必须与 dataset 一致；过滤在聚合之前执行。有效参数下，反向区间或无匹配返回空向量。
- 周期单位与时间戳相同，以 `0` 对齐。使用 `ts.checked_sub(ts.rem_euclid(period))` 计算起点，只对实际选中的记录计算。`period <= 0`（即使无记录）或周期起点不可表示为 `i64` 时返回 `InvalidData`。
- 返回 `(周期起点, 记录数)`，按周期起点升序，只返回非空周期。比如周期为 `10` 时，闭区间 `[-1, 1]` 内的记录 `-1, 0, 1` 得到 `[(-10, 1), (0, 2)]`。

## 方案选择

复用 `IndexReader::for_each_visible`，在同一个回调中跨段累加：只比较最后一项，同周期递增，否则追加。扫描成本随检查的索引槽位增长，聚合不建哈希表、不枚举空周期、不物化中间结果。直接使用普通记录迭代器会额外读取正文；按周期重复调用 `count` 会重复定位范围并枚举空周期，两者都不采用。

长期契约见[读操作设计](../../design/dataset-read-operations.md#按周期计数)。
