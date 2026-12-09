# Dataset Dictionaries

Use a dataset dictionary to turn a bounded set of business keys, such as station names or metric codes, into stable numeric IDs. A dictionary fits workloads with frequent lookups and infrequent additions. It is not a general key-value store: it does not store arbitrary values, delete or rename keys, or reclaim IDs.

## Open, assign, and list

1. Open or create the dataset, then open a named dictionary on that dataset. A writable open creates an empty dictionary if it does not exist.
2. Call `key_identifier(key)` or its language equivalent. An existing key returns its original ID. An unknown key on a writable Store is assigned the next ID and persisted before the call returns successfully.
3. Call `list_keys()` to get a snapshot in ascending ID order, not alphabetical order. An empty dictionary returns an empty list. In a zero-based list, the key for ID `n` is at index `n - 1` if that index exists. Take a new snapshot to see later allocations.

IDs are unsigned 32-bit integers starting at `1`. They are stable across reopens, but only within the same dictionary. Different dictionaries in the same dataset, or dictionaries in different dataset types, can assign the same number to different keys. Repeated opens of the same dictionary on an open dataset share one mapping. Reuse a handle for frequent lookups.

A dictionary key ID is not the Store-assigned dataset identifier. It identifies a key, not a dataset, and cannot be passed to `open_dataset_by_identifier` or its language equivalents.

```rust
use timslite::{Result, Store, StoreConfig};

fn main() -> Result<()> {
    let config = StoreConfig::builder().read_only(Some(false)).build();
    let mut store = Store::open("./data", config)?;
    // Assumes the application has already created the ("weather", "hourly") dataset.
    let dataset = store.open_dataset("weather", "hourly")?;
    let stations = dataset.open_dictionary("stations")?;

    let station_id = stations.key_identifier("Beijing North")?;
    assert_eq!(stations.key_identifier("Beijing North")?, station_id);
    assert_eq!(stations.list_keys()?[(station_id - 1) as usize], "Beijing North");
    store.close()?;
    Ok(())
}
```

## Names and keys

| Input | Rules |
| --- | --- |
| Dictionary name | 1–255 ASCII bytes; letters, digits, `_`, and `-` only. Names that differ only by ASCII case cannot coexist in the same dataset. |
| Key | Nonempty UTF-8 text. Commas, carriage returns, and line feeds are rejected. Spaces and non-ASCII characters are allowed. Keys are case-sensitive and compared exactly, without trimming or Unicode normalization. |

`"Beijing North"` and `" Beijing North"` are different keys. If your application wants canonical names, normalize them consistently before both lookup and allocation. In C, pass a key's UTF-8 byte length rather than treating it as a C string; embedded NUL bytes are preserved.

## Read-only access and handle lifetime

- A read-only Store can open an existing dictionary and look up or list known keys. A missing dictionary or unknown key returns a not-found error and creates nothing. On a writable Store, key lookup is **get-or-create**, not a membership check. Inspect a `list_keys()` snapshot to check membership without allocating.
- A read-only dictionary is a snapshot taken on its first open on that dataset instance. It does not pick up keys added by a writer. Reopen the dataset or Store to refresh; opening the same dictionary again on the same instance does not refresh it.
- Closing the underlying dataset or its Store invalidates existing dictionary handles. After renaming a dataset, reopen the dataset under its new name and open its dictionary again. Dropping a dataset deletes its dictionaries. Releasing just one dictionary handle does not close the dataset or delete the dictionary.
- In Python and Node.js there is no separate dictionary `close` method; let go of the object when no longer needed. Keeping a reference to it does not keep the dataset open, and operations on an invalidated handle fail.

## Using IDs in application records

Resolve the key first, then encode the returned ID into your record using your application's format. Dictionary allocation and record writes are separate operations: if writing a record fails, its ID remains allocated and is reused on retry. Keep dictionaries and records together when moving or backing up a dataset. Copying only records or replaying the change journal does not recreate the dictionaries.

If allocation fails with an I/O error, do not use an assumed ID. If the dictionary reports an uncertain write, reopen the dataset and look up the same key again. A complete entry may have survived the error. If opening reports a malformed dictionary, investigate or restore it from backup rather than deleting or renumbering entries: existing records may still refer to their IDs.

## API references

| Binding | Open · assign · list | ID type |
| --- | --- | --- |
| [Rust](rust/api-reference.md#dataset-dictionaries) | `open_dictionary` · `key_identifier` · `list_keys` | `u32` |
| [C ABI](api-reference.md#c-abi-dataset-dictionaries) | `tmsl_dataset_dictionary_open` · `tmsl_dataset_dictionary_key_identifier` · `tmsl_dataset_dictionary_list_keys` | `uint32_t` |
| [Python](python/api-reference.md#dataset-dictionaries) | `open_dictionary` · `key_identifier` · `list_keys` | `int` |
| [Node.js](nodejs/api-reference.md#dataset-dictionaries) | `openDictionary` · `keyIdentifier` · `listKeys` | `number` |
| [Java](java/api-reference.md#dataset-dictionaries) | `openDictionary` · `keyIdentifier` · `listKeys` | `long` |
| [.NET](dotnet/api-reference.md#dataset-dictionaries) | `OpenDictionary` · `KeyIdentifier` · `ListKeys` | `uint` |
