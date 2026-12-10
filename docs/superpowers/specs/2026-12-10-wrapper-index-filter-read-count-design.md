# Wrapper filtered point reads and range counts

Expose the Rust `DataSet` filtered point reads (`read`, `read_latest`, `read_exist`, `read_length` plus `_with_index_filter`) and `count` / `count_with_index_filter` in C, Python, Node.js, Java and .NET. Follow each wrapper's existing naming, point result shape, miss/error convention and compiled-filter lifetime. Append the compiled filter to business arguments (before output arguments in C); do not parse or compile on use. Directly delegate to the six Rust methods. Preserve all existing API and disk contracts.

The latest filtered read only checks the latest written timestamp. A filter width mismatch is an error even with no candidate; the closed-handle convention is unchanged. Counts cover the inclusive query range and count only visible index entries, without inspecting data segments. Distinguish zero matches from an error.

| Wrapper | Count convention |
|---|---|
| C | status return, required `size_t* out_count`; leave output unchanged on failure |
| Python | `int`, including zero |
| Node.js | ordinary `number`; reject values above `Number.MAX_SAFE_INTEGER` (`9_007_199_254_740_991`) rather than rounding; timestamps remain `bigint` |
| Java | nonnegative `long`, checked conversion to `i64` in the native bridge |
| .NET | `ulong`, carried as UniFFI `u64` |

Direct delegation is preferred over convenience composition (`query().length`) because the latter allocates results, reads data segments, and changes error semantics. Generated interfaces must match the bridge and use the repository's generation scripts. No releases or manifest version changes.
