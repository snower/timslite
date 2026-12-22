# Wrapper index-only I/O

Expose the three [Rust index-only operations](../../design/dataset-index-data.md) in C ABI, Python, Node.js, Java and .NET. Add methods and, where needed, result types without changing existing record types or signatures. Each binding uses its existing native byte representation, handle lifecycle, timestamp type and error mapping.

- `read_index_data(timestamp)` looks up an exact timestamp, including negative timestamps; `read_latest_index_data()` looks up the greatest timestamp successfully written, with no fallback. A hit returns only the timestamp and fixed-width index bytes. Missing is distinct from a present empty index. Neither read touches the business payload.
- `write_index_data(timestamp, index_data_offset, index_data)` patches a byte range of an existing slot. The signed offset must be nonnegative, and the range must fit the reserved index width. Empty patches still validate the target and range. The core owns validation, persistence and Journal delivery.
- C ABI point reads use the current status and buffer ownership conventions; failures and misses never transfer buffer ownership. Python and Node.js follow their current point-read tuple and absence conventions. Java and .NET expose a named two-field result and the existing nullable point-read convention.
- No new structured Journal decoding API, disk format change, version bump, or release changes. The current raw Journal APIs surface the new event bytes without transformation.
