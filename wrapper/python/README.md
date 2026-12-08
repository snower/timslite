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
