# Encode and decode fixed-length index data

Compile a layout once, then pass the encoded bytes to the SDK's existing write-with-index-data methods. Decode the index bytes returned by the corresponding read methods, not the record body. The compiled layout remains usable after the dataset closes.

With a dataset configured for 10 index bytes, `>HBI` stores an unsigned 16-bit integer, an unsigned byte, and an unsigned 32-bit integer. `[42, 7, 1000]` encodes to `00 2a 07 00 00 03 e8 00 00 00`. The last three bytes are zero on encode and ignored on decode. Use `H0`, `B2`, and `I3` as the corresponding index-filter keys.

```python
codec = dataset.compile_index_struct(">HBI")
index_data = codec.encode([42, 7, 1000])
values = codec.decode(index_data)  # [42, 7, 1000]
```

```ts
const codec = dataset.compileIndexStruct(">HBI");
const indexData = codec.encode([42, 7, 1000]);
const values = codec.decode(indexData); // [42, 7, 1000]
```

```java
try (CompiledIndexStruct codec = dataset.compileIndexStruct(">HBI")) {
    byte[] indexData = codec.encode(Arrays.asList(42, 7, 1000));
    List<Number> values = codec.decode(indexData);
}
```

```csharp
using var codec = dataset.CompileIndexStruct(">HBI");
byte[] indexData = codec.Encode(new object[] { 42, 7, 1000 });
object[] values = codec.Decode(indexData);
```

The default byte order is big-endian; use `<` for little-endian. Layouts are tightly packed and contain no timestamp fields, so `T` is invalid. Integers must fit the target field. Use `bigint` in Node.js for values outside the safe integer range; `q/Q` always decode to `bigint`. Java `Q` decodes to `BigInteger`, and .NET `Q` decodes to `ulong`. Python returns `int` regardless of integer field width. For `f`, a double-precision input must be exactly representable as `float32` (`1.5` succeeds and `0.1` is rejected). High-level wrappers do not guarantee preservation of NaN payload bits.

Encoding constructs the entire fixed-width byte buffer. Writing a buffer created from a shorter layout **clears** any previous trailing bytes; it does not patch the existing index data.

C callers use `TmslIndexStructValue` arrays and the `tmsl_compiled_index_struct_*` functions declared in `timslite.h`. Release encoded bytes with `tmsl_data_free`, decoded values with `tmsl_index_struct_values_free`, and the codec with `tmsl_compiled_index_struct_free`.

See the [Rust layout contract](../../docs/design/index-struct.md) for the complete type-code table.
