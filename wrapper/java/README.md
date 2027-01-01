# timslite Java Wrapper

Java/Kotlin UniFFI bindings for the [timslite](https://github.com/snower/timslite) time-series storage engine.

## Installation

### Maven

```xml
<dependency>
    <groupId>io.github.snower</groupId>
    <artifactId>timslite</artifactId>
    <version>0.1.9</version>
</dependency>
```

### Native Library

The wrapper uses UniFFI 0.31 with a Kotlin/JVM backend and JNA for native library loading. The JAR includes native libraries for all supported platforms under `META-INF/native/<platform>/` with standard OS library names:

- `META-INF/native/macos-aarch64/libtimslite_java.dylib`
- `META-INF/native/linux-x86_64/libtimslite_java.so`
- `META-INF/native/linux-aarch64/libtimslite_java.so`
- `META-INF/native/windows-x86_64/timslite_java.dll`
- `META-INF/native/windows-aarch64/timslite_java.dll`

The `NativeLibraryLoader` automatically detects the current OS/architecture and loads the correct library. No additional configuration is needed.

### Building from Source

```bash
# Build Rust cdylib and Kotlin bindings, compile, test
mvn clean verify

# Generate Javadoc
mvn javadoc:javadoc
```

## Quick Start

### Opening a Store

```java
import io.github.snower.timslite.*;

StoreConfig config = StoreConfigBuilder.builder()
        .enableJournal(true)
        .enableBackgroundThread(true)
        .build();

try (Store store = Store.open("/path/to/data", config)) {
    // use the store
}
```

### Creating a Dataset

```java
CreateDatasetOptions options = CreateDatasetOptionsBuilder.builder()
        .config(DatasetConfigBuilder.builder()
                .indexContinuous((byte) 0)
                .retentionWindow(0)
                // Optional: omit to inherit the core default (1024 sparse / 0 continuous).
                // Explicit 0 disables sparse tail reservation.
                .indexReservedSize(0)
                .build())
        .build();

store.createDataset("metrics", "cpu", options);
```

Sparse datasets reserve index tail space for out-of-order backfills by default. A nonzero `indexReservedSize` is rejected when `indexContinuous` is `1`.

### Writing and Reading Data

```java
try (Dataset ds = store.openDataset("metrics", "cpu")) {
    // Write a record
    ds.write(1700000000L, new byte[]{1, 2, 3});

    // Read by timestamp
    Record rec = ds.read(1700000000L);
    if (rec != null) {
        byte[] data = rec.getData();
        long ts = rec.getTimestamp();
    }

    // Read the latest record
    Record latest = ds.readLatest();

    // Append to the latest record (must be >= latest timestamp)
    ds.append(1700000000L, new byte[]{4, 5});

    // Delete a record
    ds.delete(1700000000L);
}
```

### Writing and Reading with Index Data

Datasets created with a nonzero `indexDataSize` reserve fixed-length custom
bytes on every index entry. Use the `*WithIndexData` methods to write and read
them. Each index-data argument must match the configured size exactly (an empty
array when `indexDataSize` is `0`); a wrong length is rejected without mutating
the dataset.

```java
CreateDatasetOptions options = CreateDatasetOptionsBuilder.builder()
        .config(DatasetConfigBuilder.builder().indexDataSize(3L).build())
        .build();
store.createDataset("metrics", "indexed", options);

try (Dataset ds = store.openDataset("metrics", "indexed")) {
    ds.writeWithIndexData(1700000000L, new byte[]{1, 2, 3}, new byte[]{10, 20, 30});

    RecordWithIndexData rec = ds.readWithIndexData(1700000000L);
    if (rec != null) {
        byte[] data = rec.getData();           // {1, 2, 3}
        byte[] index = rec.getIndexData();     // {10, 20, 30}
    }

    ds.appendWithIndexData(1700000000L, new byte[]{4, 5}, new byte[]{40, 50, 60});
    RecordWithIndexData latest = ds.readLatestWithIndexData();
}
```

`writeNowWithIndexData` and `appendNowWithIndexData` use the same wall-clock
convention as `writeNow` / `appendNow`. `Record` and the existing methods are
unchanged; `readWithIndexData` / `readLatestWithIndexData` return `null` when
the record is absent, deleted, or expired.

To read or patch only the index region without loading the business payload,
use the index-only methods:

```java
try (Dataset ds = store.openDataset("metrics", "indexed")) {
    // Timestamp plus index bytes only; payload is not read.
    IndexDataRecord index = ds.readIndexData(1700000000L);
    if (index != null) {
        long ts = index.getTimestamp();
        byte[] bytes = index.getIndexData();
    }
    IndexDataRecord latestIndex = ds.readLatestIndexData(); // no fallback

    // Overwrite a subrange in place; signed 32-bit offset, range checked.
    ds.writeIndexData(1700000000L, 1, new byte[]{9, 8});
}
```

`readIndexData` / `readLatestIndexData` return `null` when the exact timestamp
is absent, deleted, or expired; the latest read does not fall back to an
earlier record. A zero-width index returns a present empty array.
`writeIndexData` validates that the target record exists and that
`offset + indexData.length` stays within the configured index data size even
for an empty slice. The business payload and other index bytes are untouched.

### Querying Data with Range

```java
try (Dataset ds = store.openDataset("metrics", "cpu")) {
    List<Record> records = ds.query(1700000000L, 1700003600L);
    for (Record rec : records) {
        System.out.println(rec.getTimestamp() + ": " + rec.getData().length + " bytes");
    }
}
```

### Using Query Iterators

For large result sets, use iterators to avoid loading everything into memory:

```java
try (Dataset ds = store.openDataset("metrics", "cpu");
     QueryIterator it = ds.queryIter(1700000000L, 1700003600L)) {
    while (it.hasNext()) {
        Record rec = it.next();
        // process record
    }
}
```

Length-only iteration:

```java
try (QueryLengthIterator it = ds.queryLengthIter(startTs, endTs)) {
    while (it.hasNext()) {
        LengthEntry entry = it.next();
        System.out.println(entry.getTimestamp() + ": " + entry.getLength() + " bytes");
    }
}
```

### Filtering by Index Data

Compile a reusable index filter against the dataset's configured
`indexDataSize`, then pass it to the filtered query variants:

```java
import java.math.BigInteger;
import java.util.HashMap;
import java.util.Map;

Map<String, Object> document = new HashMap<>();
document.put("<Q0", new BigInteger("18446744073709551615")); // 8-byte LE u64 at offset 0

try (Dataset ds = store.openDataset("metrics", "indexed");
     CompiledIndexFilter filter = ds.compileIndexFilter(document)) {
    List<Record> hits = ds.queryWithIndexFilter(startTs, endTs, filter);
    byte[] bitmap = ds.queryExistWithIndexFilter(startTs, endTs, filter);
    List<LengthEntry> lengths = ds.queryLengthWithIndexFilter(startTs, endTs, filter);

    try (QueryIterator it = ds.queryIterWithIndexFilter(startTs, endTs, filter)) {
        while (it.hasNext()) {
            Record rec = it.next();
            // matching record
        }
    }
}
```

The document may contain nested maps, list/array operands, integer primitives,
`BigInteger` for the full signed/unsigned 64-bit range, and floating point
primitives or `BigDecimal`. Invalid values, non-finite numbers, out-of-range
integers, cycles and excessive nesting throw
`io.github.snower.timslite.errors.InvalidDataException`. A compiled filter is
bound to the index width; reusing it on a dataset with a different
`indexDataSize` is rejected. Iterators keep their filter after the
`CompiledIndexFilter` handle is closed.

The compiled filter also works with `readWithIndexFilter`, `readLatestWithIndexFilter`, `readExistWithIndexFilter`, and `readLengthWithIndexFilter`; the latest read does not fall back to an earlier match. `count` and `countWithIndexFilter` return a `long` for an inclusive range without reading record data.

The existing filter document also accepts the bitwise operators `$bitsAllClear`, `$bitsAllSet`, `$bitsAnyClear` and `$bitsAnySet` on unsigned integer fields. Operands may be a nonnegative integer mask or an array of bit positions; use `BigInteger` (or a bit-position array) for bit 63 of a `Q` field to preserve full 64-bit precision.

```java
Map<String, Object> bitOperator = new HashMap<>();
bitOperator.put("$bitsAllSet", BigInteger.ONE.shiftLeft(63));
Map<String, Object> document = new HashMap<>();
document.put("<Q0", bitOperator);
```

### Counting by Period

Use `countByPeriod` or `countByPeriodWithIndexFilter` to count visible records in an inclusive range grouped into zero-aligned periods without reading record data:

```java
List<PeriodCount> counts = ds.countByPeriod(-1L, 20L, 10L);
for (PeriodCount count : counts) {
    long periodStart = count.getPeriodStart(); // -10, 0, 20 for matching records
    long records = count.getCount();
}

try (CompiledIndexFilter filter = ds.compileIndexFilter(document)) {
    List<PeriodCount> filtered = ds.countByPeriodWithIndexFilter(-1L, 20L, 10L, filter);
}
```

Buckets are returned in ascending period-start order and omit empty periods. Negative timestamps align toward negative infinity, the range end is inclusive, retention still applies, and empty or reversed ranges return an empty list. A non-positive period or a filter width mismatch throws `InvalidDataException` even for reversed or empty ranges. A matching record whose period start does not fit in `long` also throws `InvalidDataException`.

### Encoding and Decoding Index Data Structs

A compiled index struct binds an optional byte-order prefix plus fixed-width
type codes to `indexDataSize`, so numeric values can be encoded into the exact
bytes accepted by the `*WithIndexData` methods:

```java
try (Dataset ds = store.openDataset("metrics", "indexed");
     CompiledIndexStruct codec = ds.compileIndexStruct(">HBI")) {
    byte[] indexData = codec.encode(Arrays.<Number>asList(42, 7, 1000));
    ds.writeWithIndexData(timestamp, payload, indexData);

    RecordWithIndexData rec = ds.readWithIndexData(timestamp);
    List<Number> values = codec.decode(rec.getIndexData());
}
```

`encode` accepts `Byte`, `Short`, `Integer`, `Long`, `BigInteger` within the
signed/unsigned 64-bit union, `Float` and `Double`. `decode` preserves the
stored width: signed fields return the matching primitive box, unsigned fields
widen to `Short`/`Integer`/`Long`/`BigInteger`, and floats return
`Float`/`Double`. The codec is detached from the dataset: it keeps working
after the dataset and store are closed until `CompiledIndexStruct.close()`.
Invalid values, wrong argument counts and wrong buffer lengths throw without
producing partial output.

## Queue

Queues provide durable, persistent message delivery backed by a dataset.

### Opening a Queue

```java
try (Dataset ds = store.openDataset("events", "orders");
     Queue queue = store.openQueue(ds)) {
    // use the queue
}
```

### Pushing Data

```java
long timestamp = queue.push(new byte[]{10, 20, 30});
```

### Polling with a Consumer

```java
QueueConsumerOptions options = QueueConsumerOptionsBuilder.builder()
        .config(QueueConsumerConfigBuilder.builder()
                .runningExpiredSeconds(30)
                .maxRetryCount((short) 3)
                .build())
        .build();

try (QueueConsumer consumer = queue.openConsumer("workers", options)) {
    Record rec = consumer.poll(5000); // blocks up to 5 seconds
    if (rec != null) {
        // process the record
        consumer.ack(rec.getTimestamp());
    }
}
```

### Acknowledging Records

Call `ack(timestamp)` after processing to advance the consumer position. Unacknowledged records may be redelivered on the next poll.

## Journal

When store journal is enabled and a dataset is created with `enableJournal(true)`, timslite records dataset changes (create, write, delete, append) as sequential log entries. Dataset journal recording is disabled by default.

### Enabling Journal

```java
StoreConfig config = StoreConfigBuilder.builder()
        .enableJournal(true)
        .build();
CreateDatasetOptions options = CreateDatasetOptionsBuilder.builder()
        .config(DatasetConfigBuilder.builder().enableJournal(true).build())
        .build();
```

### Reading Journal Records

```java
// Direct read by sequence
JournalRecord rec = store.journalRead(1L);
if (rec != null) {
    long seq = rec.getSequence();
    byte[] payload = rec.getData();
}

// Query a range
List<JournalRecord> entries = store.journalQuery(1L, 100L);
```

### Consuming Journal via Queue

```java
try (JournalQueue jq = store.openJournalQueue();
     JournalQueueConsumer consumer = jq.openConsumer("replay")) {
    JournalRecord rec = consumer.poll(5000);
    if (rec != null) {
        // replay the change
        consumer.ack(rec.getSequence());
    }
}
```

## Error Handling

All errors are thrown as subclasses of `TmslException`, which extends `RuntimeException`.

### Catching TmslException

```java
import io.github.snower.timslite.errors.*;

try {
    ds.read(1700000000L);
} catch (ExpiredException e) {
    // timestamp outside retention window
} catch (NotFoundException e) {
    // record not found
} catch (TmslException e) {
    // handle other errors
}
```

### Using TmslErrorCode

```java
try {
    store.createDataset("metrics", "cpu", options);
} catch (TmslException e) {
    if (e.code() == TmslErrorCode.ALREADY_EXISTS) {
        // dataset already exists, open it instead
    }
}
```

## Notes

### Java 8 Compatibility

This wrapper targets Java 8. It does not use any Java 9+ APIs.

### AutoCloseable Pattern

All lifecycle types implement `AutoCloseable`: `Store`, `Dataset`, `Queue`, `QueueConsumer`, `JournalQueue`, `JournalQueueConsumer`, `QueryIterator`, `QueryLengthIterator`. Use try-with-resources to guarantee cleanup.

### Thread Safety

- Queue and consumer operations are thread-safe.
- Individual dataset operations (read, write, query) are not thread-safe. Synchronize externally when sharing a `Dataset` across threads.
- A `Store` can be shared across threads, but individual dataset handles should not be used concurrently without synchronization.

### Timestamps

Timestamp values are signed 64-bit business timestamps (`long` in Java). `0` and negative values are valid exact timestamps; use `Dataset.readLatest()` to read the latest written timestamp.

### Data Payloads

Data parameters are raw `byte[]` arrays. Individual records are capped at 4 MiB.
