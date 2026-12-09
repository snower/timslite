# Compiled Index Struct Specification

[Architecture](../../design/index-struct.md) defines the public contract. This feature adds a Rust-only codec for existing fixed-length `index_data`; it neither writes to a dataset nor changes disk layout, queries, or bindings.

## Interface and format

Export `CompiledIndexStruct` and `IndexStructValue` at the crate root. `DataSet::compile_index_struct(&self, format: &str) -> Result<CompiledIndexStruct>` captures the configured width, including from a closed handle, like `compile_index_filter`. The opaque immutable result owns only its validated layout and width; `encode(&self, values: &[IndexStructValue]) -> Result<Vec<u8>>` and `decode(&self, index_data: &[u8]) -> Result<Vec<IndexStructValue>>` work after that dataset closes.

Accept ASCII `^[<>]?[bBhHiIlLqQfd]+$` or the empty string. Default to big-endian; the optional initial prefix applies to all fields. No alignment, repetition counts, explicit padding, whitespace, offsets, per-field byte order, or timestamp `T` fields. Compile offsets with checked arithmetic; reject layouts larger than the dataset width. Empty layouts are valid at every width; prefix-only formats are invalid.

Decode to the exact stored variant: `I8/U8`, `I16/U16`, `I32/U32`, `I64/U64`, `F32/F64`. `i/l` and `I/L` are aliases. Encoding requires the declared number of values. All integer variants may convert to an integer target if in range. Floats may convert across widths only when exact and not NaN, preserving signed zero and infinities. Same-width floats preserve every bit pattern, including NaN. No integer/float conversion. Invalid input returns `InvalidData` with field position or format offset when relevant, and does not expose partial output.

Encoding returns exactly `index_data_size` bytes with zero-filled undeclared tail. Decoding requires that exact width and ignores the tail, even when nonzero. No read-modify-write or format persistence. Keep existing filter constant coercion unchanged; reuse only primitive field kind/width, byte-order parsing and byte access where useful.
