# Dataset dictionary design

## Scope

A dictionary assigns stable numeric IDs to a small set of keys that rarely grows. IDs are scoped to a single named dictionary within a dataset type. The first version adds a Rust API only, with no deletion, reassignment, live refresh, or journal integration. Dictionary files are managed by the dataset; concurrent external editing is unsupported.

## Approach

Use one append-only text file and one in-memory hash map per opened dictionary. Rewriting the entire file on every allocation would make each update proportional to dictionary size, while a separate storage engine would add machinery this workload does not need.

```rust
impl DataSet {
    pub fn open_dictionary(&self, dictionary_name: &str) -> Result<DatasetDictionary>;
}

impl DatasetDictionary {
    pub fn key_identifier(&self, key: &str) -> Result<u32>;
    pub fn list_keys(&self) -> Result<Vec<String>>;
}
```

`list_keys` sorts hash map entries by ID on demand and returns their keys. There is no persistent reverse vector. Allocation starts at `1` and uses checked arithmetic; exhaustion does not affect existing lookups.

## File format and naming

- Store each dictionary at `<dataset-type-dir>/dictionary/<dictionary_name>`. A writable open lazily creates the directory and empty file as needed; both writable and read-only opens load a dictionary on first use for that dataset instance. No file handles are retained.
- Reuse dataset path-component validation for dictionary names. Reject names that differ only by ASCII case from an existing dictionary, even on case-sensitive filesystems, so names cannot alias when the store is moved to a case-insensitive filesystem.
- Write UTF-8 lines of `key,id\n` with decimal IDs. Reject empty keys, commas, CR, and LF; preserve all other characters and whitespace verbatim. An empty file is valid. Reject invalid UTF-8, malformed or incomplete lines, duplicate keys, or IDs not in contiguous allocation order. Do not silently repair damaged files.

## Concurrency, durability, and lifecycle

- Keep the dictionary registry in `DataSetInner`. A `DatasetDictionary` references its originating `DataSet` and dictionary name. Use the existing dataset mutex to serialize opens and allocations across handles; the Store's existing writer lock prevents a second writable Store. Do not add a dictionary file lock.
- On a cache miss, write a complete line, sync the file, then publish the mapping in memory and return the ID. Ensure the new file's and directory's entries are durable before returning a newly assigned ID. Open existing files for append without recreating a file that disappeared after load.
- If an append or sync fails after a write may have started, leave the in-memory map unchanged and block further allocations for that dictionary instance. A dataset reopen reloads and validates the file before any new allocation; a complete row may be present even if the original call failed. A partial tail fails validation and requires repair outside this API.
- A read-only Store can open existing dictionaries, look up known keys, and list keys. A missing dictionary or unknown key returns an error without creating anything. The loaded map is a snapshot, not a live view. A first open racing with a writer may fail validation on an incomplete line; callers can retry.
- Dictionary handles stop working when their originating dataset is closed. Rename moves the dictionary with the dataset directory; drop removes it with the directory. A stale handle cannot write into a reopened or recreated dataset.

## Verification

Cover stable IDs after reopening, listing in allocation order, concurrent handles, independent dictionaries and dataset types, key and path validation, case-only name collisions, read-only snapshots and missing entries, malformed files, failed appends, and stale handles after close, rename, and drop. Update the repository's design and plan indexes and relevant topic documents during implementation.
