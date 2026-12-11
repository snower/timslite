# Timestamp Buckets: Multiple Records at the Same Business Time

Timslite stores one record per exact timestamp in a dataset. To store separate records with the same business timestamp `t`, choose a fixed positive multiplier `N` for the dataset and write each record at `t * N + slot`, where `0 <= slot < N`. Writing to the same encoded timestamp again replaces that record. `append` does not create a second record at the same timestamp.

## Read a slot or query a whole bucket

With `N = 100`, business timestamp `42` occupies `[4200, 4299]`. Timestamp `4300` belongs to the next bucket.

| Goal | API arguments |
| --- | --- |
| Read a known slot | `read(t * N + slot)` |
| Read every record at business time `t` | `query(t * N, t * N + (N - 1))` |
| Query the inclusive business range `[start, end]` | `query(start * N, end * N + (N - 1))` |

Query bounds are inclusive. Multiplying both endpoints by `N` without extending the upper bound omits nonzero slots at the final business timestamp. Decode returned timestamps with floor division and a nonnegative remainder: in Rust, `ts.div_euclid(N)` gives `t` and `ts.rem_euclid(N)` gives `slot`, even for negative timestamps.

## Choose a slot strategy

**Multiple events at one time:** Allocate slots starting at `0`, using an application-side counter for each business timestamp. Pick `N` for the peak number of events per timestamp (for example, 1,000 or 1,000,000), and reject a full bucket rather than spilling into the next one. Coordinate all writers to the same bucket with a single allocator or writer. On restart, recover the highest visible slot and add one if only current records matter; persist the allocation high-water mark if previously issued slots must never be reused, even after deletion or expiry.

`count(lo, hi)` counts visible records, not issued slots. Use it as the next zero-based slot only with a single writer and gap-free slots starting at `0`. For example, deleting slot `1` from `{0, 1, 2}` leaves a count of `2`; using `2` would overwrite the existing record. Counting and writing are separate operations, not an atomic reservation.

**One record per type at one time:** Open a [dataset dictionary](dataset-dictionaries.md) and map each business type to its stable `key_identifier` ID. IDs start at `1`, so choose one convention and keep it fixed:

| Convention | Valid IDs | Type filter |
| --- | --- | --- |
| `slot = id`, with slot `0` unused | `1 <= id < N` | `{"T100": 3}` for `N = 100`, ID `3` |
| `slot = id - 1`, using every slot | `1 <= id <= N` | `{"T100": 2}` for `N = 100`, ID `3` |

Validate the ID before encoding. On a writable Store, looking up an unknown key with `key_identifier` allocates an ID; use `list_keys()` to check membership without allocating. If each type can itself have multiple records per time, use a separate dataset per type with sequential slots rather than reusing the same type slot.

Compile a [timestamp remainder filter](index-filter-query.md#timestamp-remainder-fields) with field `T<N>` and the desired slot, then pass it to `query_with_index_filter` (or your binding's equivalent). The filter tests `stored_timestamp mod N`, not the payload, and works with `index_data_size = 0`. Supply the encoded range as usual; the filter does not seek directly to matching timestamps. For a single known time and type, a point read at the exact encoded timestamp is enough.

## Runnable example (Rust)

Run this with `timslite` as a Cargo dependency and pass a fresh data directory as the first argument. The two datasets demonstrate independent slot strategies.

```rust
use timslite::{IndexFilterValue, Store, StoreConfig};

const N: i64 = 100;

fn encode(t: i64, slot: i64) -> Option<i64> {
    if !(0..N).contains(&slot) {
        return None;
    }
    i64::try_from(i128::from(t) * i128::from(N) + i128::from(slot)).ok()
}

fn main() -> timslite::Result<()> {
    let dir = std::env::args().nth(1).expect("pass a fresh data directory");
    let mut store = Store::open(&dir, StoreConfig::default())?;
    let events = store.create_dataset_with_config("example", "events", None)?;
    let lo = encode(42, 0).unwrap();
    let hi = encode(42, N - 1).unwrap();
    events.write(lo, b"first")?;
    let second = encode(42, 1).unwrap();
    events.write(second, b"second")?;
    events.write(hi, b"last slot")?;
    events.write(encode(43, 0).unwrap(), b"next bucket")?;
    assert_eq!(events.read(second)?, Some((4201, b"second".to_vec())));
    assert_eq!(events.query(lo, hi)?, vec![
        (4200, b"first".to_vec()), (4201, b"second".to_vec()),
        (4299, b"last slot".to_vec()),
    ]);

    let metrics = store.create_dataset_with_config("example", "metrics", None)?;
    let types = metrics.open_dictionary("types")?;
    let cpu = i64::from(types.key_identifier("cpu")?);
    let memory = i64::from(types.key_identifier("memory")?);
    let cpu_at_42 = encode(42, cpu).expect("type ID must be less than N");
    let cpu_at_43 = encode(43, cpu).unwrap();
    metrics.write(cpu_at_42, b"cpu 42")?;
    metrics.write(encode(42, memory).unwrap(), b"memory 42")?;
    metrics.write(cpu_at_43, b"cpu 43")?;
    let filter = metrics.compile_index_filter(&vec![(format!("T{N}"), IndexFilterValue::I64(cpu))])?;
    assert_eq!(metrics.query_with_index_filter(lo, encode(43, N - 1).unwrap(), &filter)?,
        vec![(cpu_at_42, b"cpu 42".to_vec()), (cpu_at_43, b"cpu 43".to_vec())]);

    let negative = encode(-1, N - 1).unwrap();
    assert_eq!((negative.div_euclid(N), negative.rem_euclid(N)), (-1, N - 1));
    assert_eq!(encode(42, N), None);
    assert_eq!(encode(i64::MAX, 0), None);
    store.close()?;
    Ok(())
}
```

## Production checks

- **Keep `N` fixed.** Save it with the application's dataset schema. Changing `N` changes the meaning of existing timestamps and filters; use a new dataset or migrate the data. Keep the dictionary with typed data when backing it up.
- **Check integer bounds.** Validate the slot and ensure the encoded timestamp and both range endpoints fit signed `i64`. Use checked arithmetic or wider intermediates, as in the example. In Node.js, use `bigint` for timestamp arithmetic.
- **Use the encoded time domain consistently.** Timslite returns encoded timestamps and orders records by them. Express `retention_window` in encoded units; if wall-clock retention is enabled, multiply the business units per Unix second by `N` for `timestamp_units_per_seconds`. Allocate and encode timestamps explicitly rather than relying on `write_now` or `append_now` to assign business slots.
- **Prefer sparse indexes for partly filled buckets.** Use `write` for a late slot, subject to retention; `append` rejects timestamps older than the latest encoded timestamp. Avoid wide existence-bitmap queries when most encoded positions are empty: the bitmap uses one bit per timestamp in the requested range.
