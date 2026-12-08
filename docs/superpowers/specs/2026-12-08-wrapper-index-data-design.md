# Wrapper support for fixed-length index data

Expose the six Rust `DataSet` index-data operations in C ABI, Python, Node.js, Java and .NET. The approved approach is additive (new methods and result types) rather than changing existing methods or record types. Use each wrapper's current naming, byte representation, lifecycle and error conventions; delegate all storage semantics to Rust.

- Python and Node.js extend point reads through a new triple `(timestamp, data, index_data)` and keep the existing absence representation. Publish corresponding type declarations where applicable.
- Java and .NET add `RecordWithIndexData` containing timestamp, data and index data, without changing `Record`; generate the bindings from the native interfaces.
- C ABI adds standalone `tmsl_dataset_*_with_index_data` symbols. Writes add `index_data` and `index_data_len`; reads add `out_index_data` and `out_index_data_len`, using the same byte allocation and release convention as `out_data`. Validate all output pointers before publishing any result; absence and errors must not transfer partial ownership.
- All wrappers preserve length validation (including empty append), ordinary API preservation of existing bytes, and exact latest behavior. No changes to core, query, queue, Journal, storage version, or dependency versions.
