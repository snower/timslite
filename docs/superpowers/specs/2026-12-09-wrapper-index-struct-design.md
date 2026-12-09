# Wrapper index struct specification

[Rust architecture](../../design/index-struct.md). Expose compiled layouts through all five existing bindings. Keep formats, buffer sizes, padding, exact numeric conversion, and error decisions in Rust. No new storage methods, on-disk changes, JSON boundary, or changes to existing APIs. Typed values remain an internal bridge detail, except in C where an explicitly tagged array is necessary.

## API and native values

| Wrapper | Compile | Encode input → bytes | Decode output |
|---|---|---|---|
| Python | `Dataset.compile_index_struct(format)` | `list` or `tuple` of `int` or `float` → `bytes` | `list` of `int` or `float` |
| Node.js | `Dataset.compileIndexStruct(format)` | `readonly (number \| bigint)[]` → `Buffer` | `(number \| bigint)[]`; `q/Q` always `bigint`, other fields `number` |
| Java | `Dataset.compileIndexStruct(String)` | `List<? extends Number>` → `byte[]` | `List<Number>` |
| .NET | `Dataset.CompileIndexStruct(string)` | `IReadOnlyList<object>` → `byte[]` | `object[]` |
| C | `tmsl_dataset_compile_index_struct` | Tagged values/count → owned byte buffer/length | Owned tagged values/count |

High-level wrappers expose `CompiledIndexStruct` with `encode/decode` (`Encode/Decode` in .NET) and use existing exception conventions. No typed decode API. Detached codec works after the dataset closes; Java implements `AutoCloseable`, .NET `IDisposable`, and Python/Node use GC. Preserve the full domain of `i64/u64` in all wrappers. Reject booleans, null/undefined (including holes), nonnumeric values, and out-of-range bridge inputs; do not coerce strings. Reject wrong counts and buffer lengths. Never return partial output on errors.

- Python: integers map to `I64` or `U64` without going through float, native `float` to `F64`. Core checks exactness when narrowing to `f`. Decode returns native `float` for both float kinds.
- Node: `bigint` is integer-only and must fit the signed/unsigned 64-bit union. `number` in an integer field must be a safe integer; in a float field it is `F64` even when integral, including `-0`. Cache integer/float field categories once from the already Rust-validated format (`f/d` vs all other codes); do not parse independently or on each call. Wrong argument counts are rejected before classification. No numeric coercion from objects.
- Java: accept `Byte`, `Short`, `Integer`, `Long`, `BigInteger` (within the union), `Float` and `Double`. Decode signed integers as the corresponding primitive box; `u8/u16/u32/u64` as `Short`/`Integer`/`Long`/`BigInteger`; floats as `Float`/`Double`. Keep Java 8 compatibility.
- .NET: accept the eight integral CLR primitives and `float`/`double`; reject `bool`, `decimal`, enums and arbitrary objects. Decode to the corresponding primitive, e.g. `sbyte`, `byte`, `ulong`, `float`.
- Java/.NET use a private UniFFI enum with primitive fields (floating bits may be transported as `u32/u64`, not JSON). High-level wrappers don't promise NaN-payload preservation. Core still rejects cross-width NaN (`float`/`number` to `f` in Python/Node); no implicit integer↔float conversion except Node's layout-aware interpretation of an untagged `number`.

## C ownership and layout

Add `tmsl_compiled_index_struct_encode`, `tmsl_compiled_index_struct_decode`, `tmsl_compiled_index_struct_free`, and `tmsl_index_struct_values_free`. Compile takes a dataset handle and explicit format pointer/length and uses the existing error buffer. Encode/decode use status + output pointer/length following existing C conventions. `TmslIndexStructValue` uses an explicit `uint32_t` tag and C-compatible union of all ten exact-width primitive values; validate tags before reading the union, never accept a Rust enum discriminant from C. Allow null input only with count/length zero, validate output slots before publishing results, and provide matched deallocation (`tmsl_data_free` for bytes). No ownership transfer on error. A compiled handle is independent of the dataset handle.

Reject unaligned typed input before constructing a Rust slice and reject lengths or counts whose byte extent exceeds `isize::MAX`. Callers still own the validity and lifetime of each provided buffer and output slot; pointer provenance cannot be checked by the ABI.
