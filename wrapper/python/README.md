# timslite-py

Python bindings for the timslite high-performance time-series data storage library.

## Installation

```bash
pip install timslite
```

Prebuilt wheels are published for the supported release platforms. If pip cannot
find a compatible wheel, it falls back to building the source distribution with
maturin. Source builds require a Rust toolchain and native compiler toolchain.
The PyPI source distribution depends on the matching `timslite` crate version
from crates.io.

For repository development:

```bash
maturin develop            # Development
maturin develop --release  # Release build
```

## Usage

```python
import timslite

with timslite.Store.open("/data/timslite") as store:
    store.create_dataset("sensor", "waveform")
    ds = store.open_dataset("sensor", "waveform")
    ds.write(1, b"reading_1")
    ds.write(2, b"reading_2")

    # Read single record by timestamp
    record = ds.read(1)  # -> (1, b"reading_1") or None
    if record:
        ts, data = record
        print(f"ts={ts}, data={data}")

    # Read the latest record
    record = ds.read_latest()  # -> (2, b"reading_2") or None for empty dataset

    # Query the latest timestamp without a range scan
    print(f"latest: {ds.latest_timestamp}")  # -> 2

    # Range query
    for ts, data in ds.query(1, 100):
        print(f"ts={ts}, data={data}")

    # Delete a record
    ds.delete(1)
```

### Sparse Backfill

Non-continuous (sparse) datasets accept occasional out-of-order writes near the
tail without erroring, and query results stay ordered by timestamp:

```python
store.create_dataset("sensor", "waveform")
ds = store.open_dataset("sensor", "waveform")
ds.write(100, b"a")
ds.write(150, b"c")
ds.write(120, b"b")  # backfill
assert list(ds.query(1, 200)) == [(100, b"a"), (120, b"b"), (150, b"c")]
```

`create_dataset(..., index_reserved_size=N)` controls the sparse index tail
reservation in bytes. Leaving it unset uses the core defaults (1024 sparse, 0
continuous); `0` only disables the reservation and still allows backfill.
Continuous mode rejects a non-zero reservation.

### Fixed-Length Index Data

Datasets created with `index_data_size=N` reserve `N` immutable bytes per entry
for caller-defined index data. The `*_with_index_data` methods write and read
that data alongside the record; ordinary reads keep returning
`(timestamp, data)`.

```python
store.create_dataset("sensor", "waveform", index_data_size=4)
ds = store.open_dataset("sensor", "waveform")
ds.write_with_index_data(100, b"reading", b"\x01\x02\x03\x04")
ds.append_with_index_data(100, b"_more", b"\x05\x06\x07\x08")

ts, data, index = ds.read_with_index_data(100)
# (100, b"reading_more", b"\x05\x06\x07\x08")
latest = ds.read_latest_with_index_data()  # -> (ts, data, index) or None
```

`index_data` must be exactly `index_data_size` bytes (empty for `N=0`);
mismatches raise `TmslInvalidDataError`. The write/append variants are
`write_with_index_data`, `write_now_with_index_data`,
`append_with_index_data` and `append_now_with_index_data`.

Index-only reads and partial patches avoid loading the business payload:

```python
ds.write_with_index_data(100, b"reading", b"\x01\x02\x03\x04")
assert ds.read_index_data(100) == (100, b"\x01\x02\x03\x04")
assert ds.read_latest_index_data() == (100, b"\x01\x02\x03\x04")

ds.write_index_data(100, 1, b"\x09\x08")
assert ds.read_index_data(100) == (100, b"\x01\x09\x08\x04")
assert ds.read(100) == (100, b"reading")  # business payload is unchanged
```

`read_index_data(timestamp)` and `read_latest_index_data()` return
`(timestamp, index_data)` or `None`; the latest read never falls back to an
earlier timestamp, and a zero-width dataset returns `(timestamp, b"")` on a hit.
`write_index_data(timestamp, offset, index_data)` overwrites a subrange of an
existing record's custom index bytes; invalid offsets raise
`TmslInvalidDataError` and missing or deleted targets raise `TmslNotFoundError`.
On a read-only store both reads work and `write_index_data` is rejected.

### Filtered Queries

Compile a reusable filter against the dataset's fixed-length index data and pass
it to the filtered counterparts of the existing query methods:

```python
store.create_dataset("sensor", "waveform", index_data_size=8)
ds = store.open_dataset("sensor", "waveform")
ds.write_with_index_data(100, b"a", (1).to_bytes(8, "little"))
ds.write_with_index_data(101, b"b", (2).to_bytes(8, "little"))

# <Q0 = little-endian unsigned 64-bit integer at offset 0.
compiled = ds.compile_index_filter({"<Q0": 1})

assert ds.query_all_with_index_filter(100, 101, compiled) == [(100, b"a")]
for ts, data in ds.query_with_index_filter(100, 101, compiled):
    ...
assert list(ds.query_length_with_index_filter(100, 101, compiled)) == [(100, 1)]
assert ds.query_length_all_with_index_filter(100, 101, compiled) == [(100, 1)]
assert ds.query_exist_with_index_filter(100, 101, compiled) == b"\x01"
assert ds.read_with_index_filter(100, compiled) == (100, b"a")
assert ds.count_with_index_filter(100, 101, compiled) == 1
```

The other filtered point reads are `read_latest_with_index_filter`, `read_exist_with_index_filter`, and `read_length_with_index_filter`. The latest read checks only the latest written timestamp. Both `count` and `count_with_index_filter` return an `int` for an inclusive range without reading record data.

`count_by_period(start_ts, end_ts, period)` returns ascending nonempty
`(period_start, count)` buckets as `list[tuple[int, int]]`, and
`count_by_period_with_index_filter` applies a compiled filter. Periods must be
positive, bucket starts align to zero (negative timestamps round down), and
empty periods are omitted:

```python
assert ds.count_by_period(100, 101, 10) == [(100, 2)]
assert ds.count_by_period_with_index_filter(100, 101, 10, compiled) == [(100, 1)]
```

Filters use native Python `dict`/`list` documents. Integers keep their exact
`i64`/`u64` value (including `2**64 - 1`, which cannot be represented as a
float); floats are finite `float` values. Booleans, other value types, cycles,
non-finite floats and over-deep documents raise `TmslInvalidDataError` with a
document path such as `$or[0]` or `<Q0`. Unsigned integer fields also accept
`$bitsAllClear`, `$bitsAllSet`, `$bitsAnyClear`, and `$bitsAnySet` with an
integer mask or a list of bit positions (for example
`{"<Q0": {"$bitsAllSet": [63]}}`). A compiled filter is opaque and can be
reused across queries; iterators keep their filter alive even if the Python
object is released.

### Dataset Dictionaries

A dataset dictionary assigns stable integer IDs to a small, slowly growing set
of keys. IDs are scoped to one named dictionary inside a dataset type and
persist across reopen.

```python
store.create_dataset("sensor", "waveform")
ds = store.open_dataset("sensor", "waveform")

station = ds.open_dictionary("station")
assert station.key_identifier("Beijing North") == 1
assert station.key_identifier("Shanghai West") == 2
# IDs are stable; existing keys never allocate.
assert station.key_identifier("Beijing North") == 1
# Keys are listed in numeric-ID order.
assert station.list_keys() == ["Beijing North", "Shanghai West"]
```

Opening the same name again returns a handle sharing the same state, and
handles stay valid while the dataset is open. Closing, dropping or renaming the
dataset invalidates existing dictionary handles; a later call raises
`TmslInvalidDataError`. On a read-only store, existing dictionaries and known
keys can be read, while an unknown key or missing dictionary raises
`TmslNotFoundError` without writing anything. Lookups that may touch disk
release the GIL.

### Manual Background Tasks

When `enable_background_thread=False`, the store does not spawn an internal
background thread.  You must call `store.tick_background_tasks()` periodically
to drive flush, idle-close, cache eviction, and retention reclaim.

```python
import timslite

cfg = timslite.StoreConfig(enable_background_thread=False)
store = timslite.Store.open("/data/timslite", cfg)

store.create_dataset("sensor", "waveform")
ds = store.open_dataset("sensor", "waveform")
ds.write(1, b"reading_1")

# Manually execute a tick — returns (executed_tasks, next_delay_ms)
executed, delay_ms = store.tick_background_tasks()
print(f"executed={executed}, next in {delay_ms}ms")

# Check the delay without executing anything
delay = store.next_background_delay()
print(f"next task due in {delay}ms")

# In an event loop:
import time
while True:
    executed, delay_ms = store.tick_background_tasks()
    if executed > 0:
        print(f"ran {executed} background tasks")
    time.sleep(delay_ms / 1000.0)

store.close()
```
