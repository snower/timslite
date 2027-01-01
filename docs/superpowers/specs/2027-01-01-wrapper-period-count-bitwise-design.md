# Wrapper period counts and bitwise filters

Expose `DataSet::count_by_period` and `count_by_period_with_index_filter` in C, Python, Node.js, Java and .NET. Delegate to the Rust methods rather than collecting records or rebuilding buckets. Arguments are the inclusive start/end, signed `period` and, where applicable, the existing compiled-filter handle. Preserve ascending nonempty buckets, zero alignment for negative timestamps, retention, and the existing wrapper error conventions.

| Wrapper | Public names | Result |
|---|---|---|
| C | `tmsl_dataset_count_by_period`, `tmsl_dataset_count_by_period_with_index_filter` | Status and owned array of `TmslPeriodCount { int64_t period_start; size_t count; }`, length in elements; free with `tmsl_data_free`. Empty success writes NULL and zero; failure leaves required, aligned output slots unchanged. The slots must be disjoint from each other and from the error buffer. |
| Python | `count_by_period`, `count_by_period_with_index_filter` | `list[tuple[int, int]]` |
| Node.js | `countByPeriod`, `countByPeriodWithIndexFilter` | `[bigint, number][]`; all three timestamp arguments are `bigint`, counts use existing safe-integer validation |
| Java | `countByPeriod`, `countByPeriodWithIndexFilter` | `List<PeriodCount>` with `long getPeriodStart()` and `long getCount()`; native checked conversion to signed `i64` |
| .NET | `CountByPeriod`, `CountByPeriodWithIndexFilter` | `IReadOnlyList<PeriodCount>` with `long PeriodStart` and `ulong Count` |

The four bitwise operators are accepted in each wrapper's existing index-filter document. Reuse its current conversion of integers, arrays and nested objects, and let the Rust compiler validate field types, width and operator semantics. Test a 64-bit high mask without rounding (JS can use `bigint` or a bit-position array). No wrapper-specific predicate implementations, new filter types, core changes, or release/version changes. Regenerate tracked UniFFI bindings from their native definitions.

Alternatives considered: wrapper-side bucketing would touch record data and drift from core errors; returning maps would discard the existing ordered row convention. Direct forwarding with typed rows keeps both behavior and integer precision.
