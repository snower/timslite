# Timslite .NET

[![.NET Release](https://github.com/snower/timslite/actions/workflows/dotnet-release.yml/badge.svg)](https://github.com/snower/timslite/actions/workflows/dotnet-release.yml)

.NET bindings for the [timslite](https://github.com/snower/timslite) time-series storage engine, built with [UniFFI](https://mozilla.github.io/uniffi-rs/).

## Installation

```shell
dotnet add package Timslite
```

## Quick Start

```csharp
using Timslite;

// Open or create a store.
using var store = Store.Open("/path/to/data");

// Create a dataset.
var config = new DatasetConfig();
store.CreateDataset("metrics", "gauge", config);

// Write a record.
var ds = store.OpenDataset("metrics", "gauge");
ds.Write(1700000000, new byte[] { 0x01, 0x02 });

// Read it back.
var record = ds.Read(1700000000);
Console.WriteLine($"Timestamp: {record.Timestamp}, Length: {record.Data.Length}");

// Query a range.
foreach (var r in ds.Query(1700000000, 1700000060))
{
    Console.WriteLine($"{r.Timestamp}: {r.Data.Length} bytes");
}

// Get the library version.
Console.WriteLine($"timslite {TimsliteInfo.Version()}");
```

## Sparse Backfill

Non-continuous (sparse) datasets accept occasional out-of-order writes near the
tail without erroring, and query results stay ordered by timestamp:

```csharp
using Timslite;

using var store = Store.Open("/path/to/data");
store.CreateDataset("sensor", "waveform");

using var ds = store.OpenDataset("sensor", "waveform");
ds.Write(100, new byte[] { 1 });
ds.Write(150, new byte[] { 3 });
ds.Write(120, new byte[] { 2 }); // sparse backfill

foreach (var record in ds.Query(1, 200))
{
    // 100, 120, 150
    Console.WriteLine(record.Timestamp);
}
```

`DatasetConfig.IndexReservedSize` controls the sparse index tail reservation in
bytes. Leaving it unset uses the core defaults (1024 sparse, 0 continuous); `0`
only disables the reservation and still allows backfill. Continuous index mode
rejects a non-zero reservation.

## Index Data

Datasets configured with a fixed `IndexDataSize` can write and read an
additional fixed-length index-data region alongside each record. The ordinary
`Record` and `Write`/`Read` methods stay unchanged; use the `WithIndexData`
variants when an explicit index payload is required:

```csharp
using Timslite;

using var store = Store.Open("/path/to/data");
store.CreateDataset("indexed", "test", new CreateDatasetOptions
{
    Config = new DatasetConfig { IndexDataSize = 3 },
});

using var ds = store.OpenDataset("indexed", "test");
ds.WriteWithIndexData(100, new byte[] { 0x01 }, new byte[] { 1, 2, 3 });
ds.AppendWithIndexData(100, new byte[] { 0x02 }, new byte[] { 4, 5, 6 });

var record = ds.ReadWithIndexData(100);
// record.Timestamp == 100, record.Data == { 0x01, 0x02 }, record.IndexData == { 4, 5, 6 }
```

Index data length must match `IndexDataSize` (including `0`), and a mismatch
fails before mutating the dataset. Missing reads return `null`, matching the
ordinary point-read convention.

For index-only access, use `ReadIndexData` / `ReadLatestIndexData` to read just the
timestamp and fixed-length index bytes without touching record bodies, and
`WriteIndexData` to patch a subrange in place:

```csharp
using Timslite;

using var store = Store.Open("/path/to/data");
store.CreateDataset("indexed", "io", new CreateDatasetOptions
{
    Config = new DatasetConfig { IndexDataSize = 4 },
});

using var ds = store.OpenDataset("indexed", "io");
ds.WriteWithIndexData(100, new byte[] { 0x01 }, new byte[] { 1, 2, 3, 4 });

ds.WriteIndexData(100, 1, new byte[] { 9, 8 });
var index = ds.ReadIndexData(100);
// index.Timestamp == 100, index.IndexData == { 1, 9, 8, 4 }
var latest = ds.ReadLatestIndexData();
```

`ReadIndexData` / `ReadLatestIndexData` return `null` when no visible record exists
(including deleted or expired records); latest never falls back to an earlier record.
A matched dataset with `IndexDataSize = 0` returns a present record with an empty
`IndexData` array. `WriteIndexData` takes a signed 32-bit byte offset, validates the
existing target record even for an empty patch, rejects out-of-range offsets or patches
with `InvalidData` and missing/deleted targets with `NotFound`, and leaves the record
body unchanged.

## Index Filtering

Datasets with a fixed `IndexDataSize` can filter queries by predicates over the
fixed-length index bytes. Compile a typed filter document once, then reuse the
opaque result across the filtered query counterparts:

```csharp
using System.Buffers.Binary;
using System.Collections.Generic;
using Timslite;

using var store = Store.Open("/path/to/data");
store.CreateDataset("indexed", "test", new CreateDatasetOptions
{
    Config = new DatasetConfig { IndexDataSize = 8 },
});

using var ds = store.OpenDataset("indexed", "test");
var max = new byte[8];
BinaryPrimitives.WriteUInt64LittleEndian(max, ulong.MaxValue);
ds.WriteWithIndexData(100, new byte[] { 0x01 }, max);

// Field keys are "<endian><type><offset>"; "<Q0" is a little-endian u64 at offset 0.
using var filter = ds.CompileIndexFilter(
    new Dictionary<string, object?> { ["<Q0"] = ulong.MaxValue }
);

foreach (var record in ds.QueryWithIndexFilter(0, 200, filter))
{
    Console.WriteLine(record.Timestamp);
}
```

The filtered counterparts are `QueryWithIndexFilter`, `QueryExistWithIndexFilter`,
`QueryLengthWithIndexFilter`, `QueryIterWithIndexFilter` and
`QueryLengthIterWithIndexFilter`. They keep the return shapes and iterator
lifecycle of the unfiltered methods. An iterator keeps its own compiled copy, so
the caller may dispose or drop the original `CompiledIndexFilter` afterwards.

Filter documents mirror the Rust `IndexFilter` type: objects are
`IReadOnlyDictionary<string, object?>`, list operands such as `$in` are
`IEnumerable`, and scalar literals are integers or floating-point values.
Integer values preserve the full `long`/`ulong` range (including `ulong.MaxValue`
and `BigInteger` within range); floating values keep a floating token shape even
when integral (`5.0`, not `5`). Unsupported value types, non-finite numbers,
out-of-range integers, duplicate keys, reference cycles and nesting deeper than
the native limit are rejected before compilation. A `CompiledIndexFilter` is
bound to its dataset's `IndexDataSize`; reusing it against a dataset with a
different width fails with `InvalidData`.

Bitwise predicates use the same field objects for unsigned `B`/`H`/`I`/`Q`
fields (`L` is an `I` alias): `$bitsAllClear`, `$bitsAllSet`, `$bitsAnyClear`
and `$bitsAnySet`. Each takes either an integer mask or an array of bit
positions, numbered from the least significant bit `0`. Unsigned values keep
the full `ulong` range, so a high-bit mask such as `1UL << 63` crosses the
boundary without rounding. Signed or floating fields, out-of-range masks and
invalid operands are rejected by the native compiler with `InvalidData`.

The compiled filter also works with `ReadWithIndexFilter`, `ReadLatestWithIndexFilter`, `ReadExistWithIndexFilter`, and `ReadLengthWithIndexFilter`; the latest read does not fall back to an earlier match. `Count` and `CountWithIndexFilter` return a `ulong` for an inclusive range without reading record data.

`CountByPeriod` and `CountByPeriodWithIndexFilter` group visible records into
fixed-width periods over the inclusive range without reading record data. They
return `IReadOnlyList<PeriodCount>` in ascending period order with empty periods
omitted; `PeriodCount` exposes `long PeriodStart` and `ulong Count`. Periods use
dataset timestamp units and align at zero, including negative timestamps (for
example timestamp `-1` with period `10` starts at `-10`). Invalid periods
(`period <= 0`) and filter-width mismatches fail with `InvalidData`, even for
reversed or empty ranges.

## Index Struct Codec

Compile a fixed-length index layout once, then encode native values into the
exact index bytes a write expects and decode bytes read back into typed values:

```csharp
using Timslite;

using var store = Store.Open("/path/to/data");
store.CreateDataset("indexed", "struct", new CreateDatasetOptions
{
    Config = new DatasetConfig { IndexDataSize = 10 },
});

using var ds = store.OpenDataset("indexed", "struct");
using var codec = ds.CompileIndexStruct(">HBI"); // big-endian u16, u8, u32

byte[] indexData = codec.Encode(new object[] { 42, 7, 1000 });
// 00 2a 07 00 00 03 e8 00 00 00 (tail zero-filled to IndexDataSize)

ds.WriteWithIndexData(100, new byte[] { 0x01 }, indexData);

var record = ds.ReadWithIndexData(100)!;
object[] values = codec.Decode(record.IndexData);
// values[0] is ushort 42, values[1] is byte 7, values[2] is uint 1000
```

Encode accepts only the eight integral CLR primitives plus `float` and
`double`; booleans, decimals, enums, strings, nulls and other objects are
rejected. Decode boxes the exact stored primitive (`sbyte`, `byte`, `short`,
`ushort`, `int`, `uint`, `long`, `ulong`, `float`, `double`). The full
`long`/`ulong` range is preserved, and lossy integer or float narrowing is
rejected. A `CompiledIndexStruct` is detached from the dataset, so it keeps
working after the dataset is closed; dispose it to release the native layout.

## Queue Example

```csharp
using Timslite;

using var store = Store.Open("/path/to/data");

var config = new DatasetConfig();
store.CreateDataset("events", "log", config);

var ds = store.OpenDataset("events", "log");
var queue = ds.OpenQueue();

// Push a message.
queue.Push(1700000000, new byte[] { 0x01 });

// Open a consumer and poll.
using var consumer = queue.OpenConsumer("my-group");
var entry = consumer.Poll();
if (entry != null)
{
    Console.WriteLine($"Polled: {entry.Timestamp}");
    consumer.Ack(entry.Timestamp);
}
```

## Journal Example

```csharp
using Timslite;

// Open store with journal enabled.
var storeConfig = new StoreConfig { EnableJournal = true };
using var store = Store.Open("/path/to/data", storeConfig);

// Read journal entries.
var journalQueue = store.OpenJournalQueue();
using var consumer = journalQueue.OpenConsumer("replay");
var entry = consumer.Poll();
if (entry != null)
{
    Console.WriteLine($"Journal seq: {entry.Timestamp}");
    consumer.Ack(entry.Timestamp);
}
```

## Requirements

- .NET 8.0 or later (`net8.0`).
- Supported package platforms: Windows (x64/arm64), Linux glibc (x64/arm64), Linux musl (x64/arm64), macOS (arm64).

## Native Library Loading

The package includes pre-built native libraries for all supported platforms. The loader resolves them automatically from the NuGet restore output layout.

### Override

Set `TIMSLITE_NATIVE_LIBRARY_PATH` to point directly to a native library binary:

```shell
export TIMSLITE_NATIVE_LIBRARY_PATH=/opt/timslite/libtimslite_dotnet.so
```

## Supported Platforms

| RID | Library |
|-----|---------|
| `win-x64` | `timslite_dotnet.dll` |
| `win-arm64` | `timslite_dotnet.dll` |
| `linux-x64` | `libtimslite_dotnet.so` |
| `linux-arm64` | `libtimslite_dotnet.so` |
| `linux-musl-x64` | `libtimslite_dotnet.so` |
| `linux-musl-arm64` | `libtimslite_dotnet.so` |
| `osx-arm64` | `libtimslite_dotnet.dylib` |

### Unsupported Platforms

The following platforms are **not supported** in the current release. Attempting to load the native library on an unsupported RID will throw a clear error at runtime.

- **macOS x64** (`osx-x64`) - not built by the default NuGet release workflow.
- **NativeAOT** - pre-compiled native trimming is not yet validated.
- **FreeBSD**, **Android**, **iOS**, **wasm** - no native binaries are shipped.

If you need support for one of these platforms, please [open an issue](https://github.com/snower/timslite/issues).

## Building from Source

```shell
# Build the native library for the current platform.
cargo build --manifest-path wrapper/dotnet/native/Cargo.toml

# Copy the native binary into the runtimes layout.
bash wrapper/dotnet/scripts/prepare-publish.sh

# Build and test the .NET wrapper.
dotnet build wrapper/dotnet/Timslite.slnx
dotnet test wrapper/dotnet/Timslite.slnx
```

## License

MIT
