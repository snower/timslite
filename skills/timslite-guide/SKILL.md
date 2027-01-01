---
name: timslite-guide
description: Use when integrating timslite in Rust, C, Python, Node.js, Java, or .NET; reading or writing time-series records; assigning stable business key IDs with dataset dictionaries; using queues or the journal; or troubleshooting storage configuration and errors.
---

# timslite Developer Guide

## Overview

timslite is a high-performance **mmap-backed time-series data storage library** written in Rust. It can be used as a Rust crate, a C ABI dynamic library (`cdylib`), or through language bindings for Python, Node.js, Java, and .NET.

**Core principle**: Multiple records are aggregated into Blocks (max 256KB), blocks are lazily compressed on seal, and a time index points to `(block_offset, in_block_offset)`. Each `(dataset_name, dataset_type)` pair has independent meta, data segments, index segments, and optional queue state.

## When to Use

**Use timslite when you need:**
- Time-series data storage with timestamp-indexed reads and range queries
- High-throughput writes with mmap-backed persistence
- Block-level compression (zstd/deflate) to save disk space
- Multi-consumer-group queues on top of time-series data
- Stable numeric IDs for a bounded set of business keys: see [Dataset Dictionaries](dataset-dictionaries.md).
- A change log (journal) for hot migration, sync, or audit
- Cross-language bindings (Rust, Python, Node.js, Java, .NET, C/C++)

**Do NOT use timslite for:**
- Relational data with complex queries (use a SQL database)
- Full-text search (use a search engine)
- Strong transactional consistency (journal is an auxiliary log, not a WAL)

## Architecture

```
Store (facade, data_dir level)
├── DataSet (per (name, type) pair)
│   ├── DataSegmentSet → DataSegment (mmap data files, multiple Blocks)
│   └── TimeIndex → IndexSegment (mmap index files, binary search)
├── JournalManager (.journal/logs append log)
└── BlockCache (global immutable compressed-block cache)
```

**Storage hierarchy**: Record → Block (≤256KB payload) → DataSegment (file) → DataSet → Store.

**Key concepts**:
- `block_offset`: logical global offset from data area start, points to BlockHeader
- Physical offset = `segment.header_len + (block_offset - segment.file_offset)`
- Data segment filename = logical data area base offset (20-digit zero-padded)
- Index segment filename = segment base timestamp (20-digit zero-padded)

**Directory layout**:
```
{data_dir}/
├── {dataset_name}/{dataset_type}/
│   ├── identifier    # numeric dataset ID assigned by Store
│   ├── meta          # dataset metadata (TLV format)
│   ├── state         # inspect statistics cache
│   ├── data/         # data segment files
│   └── index/        # index segment files
└── .journal/logs/    # reserved journal
```

## Language Guides

Choose your language for detailed documentation, quick start guides, API references, and examples.

### Rust

- **Installation**: Add `timslite = "0.1"` to your `Cargo.toml`
- **[Quick Start](rust/quick-start.md)** — Getting started with Rust
- **[API Reference](rust/api-reference.md)** — Complete Rust API signatures
- **[Examples](rust/examples.md)** — Feature scenarios with Rust examples

### Python

- **Installation**: `pip install timslite`
- **[Quick Start](python/quick-start.md)** — Getting started with Python
- **[API Reference](python/api-reference.md)** — Complete Python API signatures
- **[Examples](python/examples.md)** — Feature scenarios with Python examples

### Node.js

- **Installation**: `npm install timslite`
- **[Quick Start](nodejs/quick-start.md)** — Getting started with Node.js
- **[API Reference](nodejs/api-reference.md)** — Complete Node.js API signatures
- **[Examples](nodejs/examples.md)** — Feature scenarios with Node.js examples

### Java

- **Installation**: Maven dependency `io.github.snower:timslite:0.1.9`
- **[Quick Start](java/quick-start.md)** — Getting started with Java
- **[API Reference](java/api-reference.md)** — Complete Java API signatures
- **[Examples](java/examples.md)** — Feature scenarios with Java examples

### .NET

- **Installation**: `dotnet add package Timslite`
- **[Quick Start](dotnet/quick-start.md)** — Getting started with .NET
- **[API Reference](dotnet/api-reference.md)** — Complete .NET API signatures
- **[Examples](dotnet/examples.md)** — Feature scenarios with .NET examples

### C / C++

Build the `timslitecffi` shared library with `cargo build --manifest-path wrapper/cffi/Cargo.toml --release` and include `wrapper/cffi/include/timslite.h`.

## Configuration Defaults

### StoreConfig

| Field | Default | Purpose |
|-------|---------|---------|
| `flush_interval` | 15s | Background flush interval |
| `idle_timeout` | 1800s (30min) | Segment idle-close timeout |
| `data_segment_size` | 64 MiB | Default for new datasets |
| `index_segment_size` | 16 MiB | Default for new datasets |
| `initial_data_segment_size` | 256 KiB | Lazy allocation initial size |
| `initial_index_segment_size` | 16 KiB | Lazy allocation initial size |
| `compress_level` | 6 | Default compression level (0-9) |
| `compress_type` | 0 (zstd) | Compression algorithm |
| `cache_max_memory` | 256 MiB | Block cache memory limit (0=disabled) |
| `cache_idle_timeout` | 1800s | Cache entry eviction timeout |
| `retention_check_hour` | 0 | UTC hour for daily retention (0-23) |
| `enable_background_thread` | true | Auto-spawn background thread |
| `enable_journal` | true | Enable change log |
| `read_only` | None (auto) | None=auto, Some(true)=force RO |

### DataSetConfig (create-time only, immutable after)

| Field | Default | Purpose |
|-------|---------|---------|
| `data_segment_size` | from StoreConfig | Data segment max file size |
| `index_segment_size` | from StoreConfig | Nominal roll size; sparse backfill can exceed it |
| `initial_data_segment_size` | from StoreConfig | Lazy allocation initial size |
| `initial_index_segment_size` | from StoreConfig | Lazy allocation initial size |
| `compress_level` | from StoreConfig | Compression level (0-9) |
| `compress_type` | from StoreConfig | 0=zstd, 1=deflate |
| `index_continuous` | 0 (sparse) | 0=sparse, 1=continuous |
| `index_data_size` | 0 | Fixed custom bytes per index slot; distinct from the sparse tail reserve. |
| `index_reserved_size` | 1024 bytes sparse; 0 continuous | Sparse tail space reserved for backfill; explicit `0` disables the reserve, not backfill. Continuous mode requires `0`. |
| `retention_window` | 0 (no limit) | Retention in timestamp units |
| `timestamp_units_per_seconds` | 0 | Dataset timestamp units per Unix second; 0 keeps legacy latest-written-timestamp retention, nonzero enables wall-clock retention |
| `enable_journal` | false | Whether to journal this dataset; also requires `StoreConfig.enable_journal` |

## Fixed-Length Index Data

Compile an index filter once and reuse it for point reads, latest reads, range queries, and counts. Use `count` for a total or `count_by_period` for nonempty time buckets; their filtered variants also read only the index. See [Index Filter Queries](index-filter-query.md) for bitwise predicates, period counts, and language-specific APIs.

To build or read `index_data` from native numeric values, see [Compiled Index Layouts](index-struct.md).

Set `index_data_size` at dataset creation to store small, caller-encoded fields in each index slot. Explicit writes and appends require exactly that many index bytes (`0` accepts only an empty index byte sequence); a length mismatch fails before changing the record. Explicit writes and successful appends with a nonempty payload replace the index bytes. An append with an empty payload still validates the index byte length but does not modify the record. Ordinary write and append preserve existing bytes and zero-fill new records. Delete clears the bytes; a later reinsertion is a new record.

Extended point reads return the payload and index bytes and may decompress a block. Point reads and ordinary range queries do not apply filters. Missing, deleted, or expired records return the language's usual empty result. Latest reads do not fall back to earlier records. Journal events do not include the custom bytes.

Setup and signatures: [Rust](rust/api-reference.md#fixed-length-index-data), [Python](python/api-reference.md#fixed-length-index-data), [Node.js](nodejs/api-reference.md#fixed-length-index-data), [Java](java/api-reference.md#fixed-length-index-data), [.NET](dotnet/api-reference.md#fixed-length-index-data), [C ABI](api-reference.md#c-abi-fixed-length-index-data).

## Multiple Records at the Same Business Timestamp

Timslite stores one record per exact timestamp in a dataset. To keep multiple events or one record per type at the same business time, see [Timestamp Buckets](same-timestamp-records.md) for slot allocation, inclusive query bounds, and `T<N>` type filters.

## Out-of-Order Writes

**Typical workload: occasional records arriving a short time late, near the write tail.** For example, after writing timestamps `100` and `150`, sparse `write(120, data)` inserts the missing point. It does not move the latest timestamp backward. `append(120, data)` still rejects the older timestamp.

Sparse backfill can target older in-retention timestamps, but frequent random writes deep in history are not the workload it is optimized for. A historical insertion may shift index slots or grow a full sparse segment. See [Scenario 11](scenarios.md#scenario-11-out-of-order-write-in-sparse-mode) for an example and [Index Modes](api-reference.md#10-index-modes) for continuous-mode behavior.

## Common Mistakes

| Mistake | Fix |
|---------|-----|
| Calling `create_dataset` on existing name | Check with `list_datasets` first or handle `AlreadyExists` |
| Using `append()` for a late record | Use sparse `write()` for a missing historical timestamp; `append()` rejects timestamps older than the latest. |
| Record data > 4 MiB | Split data or use external blob storage |
| Not calling `flush()` before process exit in manual bg mode | Call `ds.flush()` or `store.close()` which flushes |
| Polling queue without opening consumer first | Call `open_consumer` before `queue_poll` |
| Expecting journal to be a WAL | Journal is auxiliary; no transaction guarantees |
| Forgetting `enable_background_thread=false` in event loops | Set it and call `tick_background_tasks()` periodically |

## Naming Rules

Dataset name, dataset type, and queue consumer group name must match `^[0-9A-Za-z_-]+$`, max 255 bytes. `.journal` is reserved.

## Troubleshooting

See **[troubleshooting.md](troubleshooting.md)** for common errors, root causes, and solutions.

## Detailed References

For in-depth information, see the language-specific guides above or the universal troubleshooting guide.
