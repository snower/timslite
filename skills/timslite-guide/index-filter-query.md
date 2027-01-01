# Index Filter Queries

Index filters select records in a timestamp range by numeric fields in their fixed-length `index_data`, not by fields in their payload. Choose a byte layout, write records with index data in that layout, then compile a filter once and reuse it with the filtered query APIs.

**API reference:** [Rust](rust/api-reference.md#compiled-index-filters) · [Python](python/api-reference.md#compiled-index-filters) · [Node.js](nodejs/api-reference.md#compiled-index-filters) · [Java](java/api-reference.md#compiled-index-filters) · [.NET](dotnet/api-reference.md#compiled-index-filters) · [C ABI](api-reference.md#c-abi-compiled-index-filters)

## Point reads and counts

Reuse the compiled filter with `read_with_index_filter`, `read_latest_with_index_filter`, `read_exist_with_index_filter`, or `read_length_with_index_filter` (see the language references for naming). A point timestamp is exact: `-1` does not mean latest. Filtered latest checks only the latest written timestamp; it does not fall back when that record is deleted, expired, or does not match. A stored empty record can match: existence is true and length is zero. A filter compiled for a different index width is an error even if no candidate exists.

Use `count(start, end)` or `count_with_index_filter(start, end, filter)` for a total, not `query(...).len()` or a bitmap. Counts scan visible index entries in the **inclusive** range, excluding missing, deleted, expired, or nonmatching records. Empty or reversed ranges return zero; invalid filter widths still error. Counts do not materialize records or read, decompress, or validate data segments. Node.js returns a `number` count and rejects counts above `Number.MAX_SAFE_INTEGER`.

### Counts by period

Use `count_by_period(start, end, period)` or `count_by_period_with_index_filter(start, end, period, filter)` for the same index-only scan grouped into `(period_start, count)` rows. Rows are sorted by period start and omit empty periods. The positive `period` uses the dataset's timestamp units. Buckets are aligned to zero, not to the query start: with period `10`, timestamp `-1` falls in the bucket starting at `-10`, even if the query starts at `-1`. Only records within the inclusive query range contribute to a bucket.

An empty or reversed range returns no rows. A nonpositive period or mismatched filter width is still an error on an empty range. A matching timestamp whose bucket start falls outside signed 64-bit range is also an error. In Node.js, use `bigint` for both bounds and the period; rows are `[bigint, number]` pairs with the same safe-integer check on each count.

## Field keys

### Custom index fields

Custom fields use `[<>]?[bBhHiIlLqQfd][0-9]+`: an optional byte-order prefix (`<` little-endian or `>` big-endian), one type code, and a zero-based decimal **byte offset** from the start of `index_data`. Omit the prefix for big-endian fields: `H8` is equivalent to `>H8`. Keep the `<` prefix for little-endian bytes. This default changes how the query interprets bytes, not how they are stored. Types use standard Python `struct` sizes, without native alignment or padding.

| Signed | Unsigned | Width | Meaning |
|---|---|---:|---|
| `b` | `B` | 1 byte | Integer |
| `h` | `H` | 2 bytes | Integer |
| `i`, `l` | `I`, `L` | 4 bytes | Integer |
| `q` | `Q` | 8 bytes | Integer |
| `f` | — | 4 bytes | IEEE 754 single precision |
| `d` | — | 8 bytes | IEEE 754 double precision |

For example, `<Q0` reads a little-endian unsigned 64-bit integer at byte 0; `>H8` reads a big-endian unsigned 16-bit integer at byte 8. Fields can be unaligned or overlap, but must fit within `index_data_size` (`offset + width <= index_data_size`). Zero-filled index bytes represent real zeros, not missing fields.

### Timestamp remainder fields

Use `T` followed by a positive decimal modulus to test a record's timestamp remainder, not its custom index bytes. `T100` produces the nonnegative remainder of the timestamp modulo `100`: both `-1` and `99` produce `99`. The modulus must be between `1` and `9223372036854775807`; `T0`, `T-100`, `<T100`, and `>T100` are invalid. No time unit conversion is performed.

```json
{"T100": 99}
```

This matches timestamps such as `-1`, `99`, and `199` when they are in the requested range. A timestamp-only filter works with `index_data_size = 0`. `T` uses the same operators as integer fields; operands must fit in a signed 64-bit integer. Comparisons to values outside the possible remainder range are valid: `{"T100": {"$ne": -1}}` matches every visible record in the range.

```json
{"T100": {"$in": [0, 25]}, "H8": 2}
```

This matches records whose timestamp remainder is `0` or `25` and whose big-endian status field at byte 8 equals `2`. This mixed filter requires at least 10 index bytes. `T` filters within the requested range; it does not seek directly to matching timestamps. Keep using the query's start and end arguments to restrict the range. Compiled filters still require the same `index_data_size` when reused on another dataset.

## Filter documents

The root is an object whose keys are field keys or logical operators. Conditions in the same object are implicitly ANDed. `{}` matches all visible records, including on a dataset with `index_data_size = 0`. Duplicate keys are invalid; use multiple operators in one field object or separate clauses under `$and`.

| Where | Form | Meaning |
|---|---|---|
| Field | A number or `{"$eq": number}` | Equal |
| Field | `$ne`, `$gt`, `$gte`, `$lt`, `$lte` with one number | Not equal, greater, greater or equal, less, less or equal |
| Field | `$in`, `$nin` with an array of numbers | In / not in the set; empty arrays are always false / always true, respectively |
| Field | `$not` with a nonempty field-operator object | Negate the entire field condition |
| Query object | `$and`, `$or`, `$nor` with a nonempty array of query objects | All / any / none of the clauses match |
| Query object | `$not` with one query object | Negate the entire subquery |

A field-operator object cannot be empty. Multiple operators on one field are ANDed. See [Bitwise predicates](#bitwise-predicates) for unsigned fields. This is a Mongo-style subset: there are no named payload fields, field paths, missing-field operators, or string, boolean, or null operands.

```json
{
  "<Q0": {"$gte": 1000, "$lt": 2000},
  "$or": [
    {">H8": {"$in": [1, 2]}},
    {">H8": 3, "<B10": {"$not": {"$eq": 0}}}
  ]
}
```

This matches IDs in `[1000, 2000)` that either have status 1 or 2, or have status 3 and a nonzero flag. The layout needs at least 11 bytes. JSON illustrates the document shape; only C takes JSON text. The other bindings take native objects, and Rust uses typed `IndexFilterValue` nodes.

### Bitwise predicates

Use these operators on unsigned `B`, `H`, `I` (or `L`), and `Q` fields only. Each operand is a nonnegative integer mask or an array of zero-based bit positions counted from the least significant bit. Bits refer to the decoded integer in the field's declared byte order. Masks and positions must fit the field width; signed, floating-point, and timestamp remainder (`T`) fields do not support these operators.

| Operator | Matches when the mask selects… |
|---|---|
| `$bitsAllClear` | Only clear bits |
| `$bitsAllSet` | Only set bits |
| `$bitsAnyClear` | At least one clear bit |
| `$bitsAnySet` | At least one set bit |

For example, `{"<Q0":{"$bitsAllSet":[63,0]}}` requires both the top and bottom bits of a little-endian `Q` field to be set. A zero mask and an empty array are equivalent: the two `All` predicates match and the two `Any` predicates do not. Duplicate positions do not change the mask, but each element counts toward the shared array-operand limit.

### Numeric operands and validation

- Integer fields require integer operands within the field's signed or unsigned range. They do not truncate, wrap, or convert floating-point operands. In JSON, use `42`, not `42.0` or `4.2e1`, for an integer field.
- Floating-point fields accept finite floats and integers. Operands are rounded to field precision; overflow to infinity is rejected. Stored `-0.0` and `0.0` compare equal. A stored NaN fails `$eq`, ordered comparisons, and `$in`, but matches `$ne` and `$nin`. For NaN, `$not: {"$gt": 0}` is not equivalent to `$lte: 0`.
- Preserve exact 64-bit integers: use Python `int`, Java `BigInteger` above `Long.MAX_VALUE`, .NET `ulong` for unsigned 64-bit values, and Node.js `bigint` outside the safe integer range of `number`. Node.js treats safe integral `number` values as integers. C callers can write the exact decimal integer into the UTF-8 JSON bytes.

Compilation rejects invalid syntax, unknown operators, bad operand types or values, and out-of-bounds fields, even in dead branches. The core limits query nesting to 32 levels, expression nodes/conditions to 4096, and total membership and bit-position array elements to 65,536. Bindings can also reject invalid input before compiling.

## Example: write, compile, and reuse (Python)

Store a little-endian `u64` device ID followed by a big-endian `u16` status. Both records have status 2; only the first has the requested device ID.

```python
import struct
import tempfile

import timslite

device = (1 << 64) - 1

def index_bytes(device_id, status):
    return struct.pack("<Q", device_id) + struct.pack(">H", status)

with tempfile.TemporaryDirectory() as directory:
    store = timslite.Store.open(directory)
    try:
        store.create_dataset("devices", "events", index_data_size=10)
        ds = store.open_dataset("devices", "events")
        ds.write_with_index_data(100, b"alarm", index_bytes(device, 2))
        ds.write_with_index_data(101, b"other", index_bytes(7, 2))

        compiled = ds.compile_index_filter({"<Q0": device, ">H8": {"$in": [2, 3]}})
        assert list(ds.query_with_index_filter(100, 101, compiled)) == [(100, b"alarm")]
        assert ds.query_length_all_with_index_filter(100, 101, compiled) == [(100, 5)]
        assert bytes(ds.query_exist_with_index_filter(100, 101, compiled)) == b"\x01"
        assert ds.read_with_index_filter(100, compiled) == (100, b"alarm")
        assert ds.read_latest_with_index_filter(compiled) is None  # 101 does not match
        assert ds.count(100, 101) == 2
        assert ds.count_with_index_filter(100, 101, compiled) == 1
        assert ds.count_by_period(100, 101, 10) == [(100, 2)]
        high_bit = ds.compile_index_filter({"<Q0": {"$bitsAllSet": [63]}})
        assert ds.count_by_period_with_index_filter(100, 101, 10, high_bit) == [(100, 1)]
    finally:
        store.close()
```

## Query behavior and common mistakes

- Both timestamps are inclusive. Missing, deleted, expired, and nonmatching records are excluded. In an existence bitmap, bit `i` (least significant bit first per byte) represents `start + i` from the **original** requested start, even when retention excludes earlier records.
- Reuse the compiled filter on another dataset only if its `index_data_size` and layout agree. The API checks size, not layout. Different sizes are rejected even on an empty range.
- Iterators retain the compiled filter after the caller drops or releases it. Follow the iterator and dataset lifetime rules of your binding. `skip(n)` counts matches in the current direction; reversing before skipping can give a different result than reversing afterward.
- Filtering scans the timestamp range; it does not provide direct lookup by a filter field. Nonmatches do not trigger record reads, but a compressed block shared with a match may still be decompressed as a whole. Use the existence query if you only need a bitmap.
- Use index-data writes to populate fields. A normal write that zero-fills the index data can match a comparison to zero. Ordinary range queries and point reads do not apply compiled filters.
