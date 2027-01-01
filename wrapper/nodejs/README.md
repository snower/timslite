# timslite for Node.js

Node.js bindings for `timslite`, a high-performance mmap-backed time-series storage engine with queues and journal support.

The package uses Node-API through `napi-rs`, so one published package can be used across supported Node.js versions without depending on V8 private ABI details.

## Installation

```bash
npm install timslite
```

Prebuilt native bindings are included for:

- macOS arm64
- Linux x64 GNU
- Linux arm64 GNU
- Windows x64 MSVC
- Windows arm64 MSVC

If the current platform does not have a prebuilt binding, the package attempts to build from source during `postinstall`. Source builds require a Rust toolchain and the platform's native C/C++ build tools. The source fallback depends on the matching `timslite` crate version from crates.io.

Set `TIMSLITE_SKIP_SOURCE_BUILD=1` to skip the source build attempt. Set `TIMSLITE_BUILD_FROM_SOURCE=1` to force a local source build even when a prebuilt binding exists.

## Usage

```js
const { Store } = require("timslite");

const store = Store.open("./data", {
  enableBackgroundThread: false,
});

const dataset = store.createDataset("metrics", "cpu");
dataset.write(1n, Buffer.from("hello"));

const record = dataset.read(1n);
if (record) {
  const [timestamp, data] = record;
  console.log(timestamp, data.toString());
}

dataset.close();
store.close();
```

Timestamps are exposed as `bigint` to preserve the Rust `i64` timestamp range.

Fixed-length index data can be written on datasets created with `indexDataSize`. The `indexData` Buffer must match that length exactly:

```js
const indexed = store.createDataset("metrics-indexed", "cpu", { indexDataSize: 4 });
indexed.writeWithIndexData(10n, Buffer.from("payload"), Buffer.from([1, 2, 3, 4]));

const withIndex = indexed.readWithIndexData(10n);
if (withIndex) {
  const [timestamp, data, indexData] = withIndex;
  console.log(timestamp, data.toString(), indexData);
}
```

`readWithIndexData` and `readLatestWithIndexData` return `null` for missing records and keep the exact latest semantics. The ordinary `write`/`append`/`read`/`readLatest` methods are unchanged.

Index-only reads and partial index patches avoid copying the business payload:

```js
const index = indexed.readIndexData(10n);
if (index) {
  const [timestamp, indexData] = index;
  console.log(timestamp, indexData);
}

const latestIndex = indexed.readLatestIndexData();
indexed.writeIndexData(10n, 1, Buffer.from([9, 8]));
```

`readIndexData` and `readLatestIndexData` return `[bigint, Buffer] | null` with only the timestamp and index bytes. Missing, deleted, or non-falling-back latest records return `null`; existing records with `indexDataSize: 0` return a present empty `Buffer`. `writeIndexData` validates the existing record and overwrites only the supplied subrange at `indexDataOffset` without changing the business payload; an empty patch is a validated no-op. The signed 32-bit offset accepts a safe integral `number` or `bigint` and rejects fractional, out-of-range, or wrapping values with `TMSL_INVALID_DATA`.

Index filters compile once against the dataset's `indexDataSize` and can be reused by the filtered query variants:

```js
const filter = indexed.compileIndexFilter({ "<I0": 1n });

const rows = indexed.queryAllWithIndexFilter(0n, 100n, filter);
const bitmap = indexed.queryExistWithIndexFilter(0n, 100n, filter);
const lengths = indexed.queryLengthAllWithIndexFilter(0n, 100n, filter);
const iter = indexed.queryWithIndexFilter(0n, 100n, filter);
const record = indexed.readWithIndexFilter(1n, filter);
const matched = indexed.countWithIndexFilter(0n, 100n, filter);

const periods = indexed.countByPeriod(0n, 100n, 10n);
const filteredPeriods = indexed.countByPeriodWithIndexFilter(0n, 100n, 10n, filter);
```

Filtered point reads also include `readLatestWithIndexFilter`, `readExistWithIndexFilter`, and `readLengthWithIndexFilter`. The latest read does not fall back to an earlier match. `count` and `countWithIndexFilter` cover inclusive ranges without reading record data and return a `number`; values above `Number.MAX_SAFE_INTEGER` throw instead of rounding. Timestamps remain `bigint`.

`countByPeriod` and `countByPeriodWithIndexFilter` take `bigint` timestamps and a signed `bigint` period, and return ascending nonempty `[periodStart, count]` rows (`periodStart` is `bigint`, `count` is a `number` with the same safe-integer check as `count`). Periods are aligned to zero, so period `10n` maps `-1n` to `-10n`; reversed ranges and no matches return `[]`, while a nonpositive period or cross-width filter throws `TMSL_INVALID_DATA`.

Filters use a plain object/array document. Integral `number`s must stay within `Number.MAX_SAFE_INTEGER`; use `bigint` for the full `i64`/`u64` range. Fractional finite numbers are treated as floats. Invalid values, array holes, cycles, and cross-width reuse throw `TMSL_INVALID_DATA`.

Unsigned `B`/`H`/`I`/`L`/`Q` fields support `$bitsAllClear`, `$bitsAllSet`, `$bitsAnyClear`, and `$bitsAnySet` with a nonnegative integer mask or an array of bit positions. Use `bigint` or a bit-position array (for example `{ "<Q0": { $bitsAllSet: [63] } }`) to select upper bits without JavaScript number rounding; signed fields, out-of-width masks or positions, and other invalid operands throw `TMSL_INVALID_DATA`.

Sparse datasets accept out-of-order `write()` calls and backfill the missing index entry, so historical points appear in later data and length queries. `createDataset(..., { indexReservedSize })` tunes the sparse index tail reservation in bytes; omit it for the core default (1024 sparse, 0 continuous), or pass an explicit `0` to disable reservation. Continuous index mode rejects a nonzero reservation.

## Development

```bash
npm install
npm run build
npm test
```

The repository build uses the local Rust crate through a path dependency. During npm publishing, the release workflow rewrites that dependency to the exact same `timslite` version on crates.io so source fallback installs can build outside the repository checkout.
