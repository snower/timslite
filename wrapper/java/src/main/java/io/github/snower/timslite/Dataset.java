package io.github.snower.timslite;

import io.github.snower.timslite.errors.TmslException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * A time-series dataset for reading, writing, appending, and querying records.
 *
 * <p>Each dataset is identified by a {@code (name, type)} pair and stores
 * timestamped records backed by mmap segments. Timestamps are signed 64-bit
 * values ({@code long}). Data payloads are raw {@code byte[]} arrays, capped
 * at 4 MiB per record.</p>
 *
 * <p>This class implements {@link AutoCloseable}:</p>
 *
 * <pre>{@code
 * try (Dataset ds = store.openDataset("metrics", "cpu")) {
 *     ds.write(1700000000L, new byte[]{1, 2, 3});
 *     Record rec = ds.read(1700000000L);
 * }
 * }</pre>
 *
 * <p>Individual dataset operations are not thread-safe. Synchronize externally
 * when sharing a {@code Dataset} across threads.</p>
 */
public final class Dataset implements AutoCloseable {
    private final io.github.snower.timslite.uniffi.DatasetBridge bridge;
    private boolean closed;

    Dataset(io.github.snower.timslite.uniffi.DatasetBridge bridge) {
        this.bridge = bridge;
        this.closed = false;
    }

    io.github.snower.timslite.uniffi.DatasetBridge bridge() {
        return bridge;
    }

    /**
     * Closes this dataset handle.
     *
     * <p>Open {@link DatasetDictionary} handles from this dataset are
     * invalidated and reject further operations.</p>
     */
    @Override
    public void close() {
        closed = true;
    }

    /**
     * Returns whether this dataset has been closed.
     *
     * @return {@code true} if {@link #close()} has been called
     */
    public boolean isClosed() {
        return closed;
    }

    private void checkNotClosed() {
        if (closed) {
            throw new IllegalStateException("Dataset is closed");
        }
    }

    /**
     * Opens (or reuses) a named dictionary owned by this dataset.
     *
     * <p>A writable dataset creates a missing dictionary file and its
     * {@code dictionary/} directory. A read-only dataset only opens an
     * existing dictionary; a missing dictionary is reported as
     * {@link io.github.snower.timslite.errors.NotFoundException}.</p>
     *
     * <p>The returned handle must be closed when no longer needed (prefer
     * try-with-resources). Closing it does not close this dataset, but closing
     * this dataset invalidates the handle.</p>
     *
     * @param dictionaryName dictionary file name, matching {@code ^[0-9A-Za-z_-]+$}
     * @return a dictionary handle
     * @throws io.github.snower.timslite.errors.InvalidDataException if the name is invalid
     * @throws TmslException if the dictionary cannot be opened
     */
    public DatasetDictionary openDictionary(String dictionaryName) {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.DatasetDictionaryBridge dictionaryBridge =
                    bridge.openDictionary(dictionaryName);
            return new DatasetDictionary(this, dictionaryBridge);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Writes a record at the given timestamp. If a record already exists at
     * that timestamp, a correction is applied.
     *
     * @param timestamp signed 64-bit timestamp
     * @param data      record payload, up to 4 MiB
     * @throws TmslException      if the write fails
     * @throws ExpiredException   if the timestamp falls outside the retention window
     */
    public void write(long timestamp, byte[] data) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        try {
            bridge.write(timestamp, kotlinData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Appends data to the latest record or creates a new one.
     *
     * <p>If {@code timestamp} equals the latest written timestamp and the
     * latest record is an uncompressed tail, the data is appended in-place.
     * If {@code timestamp} is greater, a new record is created. If
     * {@code timestamp} is less, an error is thrown.</p>
     *
     * @param timestamp signed 64-bit timestamp
     * @param data      payload bytes to append
     * @throws TmslException if the append fails or timestamp is out of order
     */
    public void append(long timestamp, byte[] data) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        try {
            bridge.append(timestamp, kotlinData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Writes a record using the current Unix timestamp (seconds).
     *
     * <p>Equivalent to {@code write(System.currentTimeMillis() / 1000, data)}.</p>
     *
     * @param data payload bytes
     * @throws TmslException    if the write fails
     * @throws ExpiredException if the current time falls outside the retention window
     */
    public void writeNow(byte[] data) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        try {
            bridge.writeNow(kotlinData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Appends data to the latest record or creates a new one using the current Unix timestamp.
     *
     * <p>Equivalent to {@code append(System.currentTimeMillis() / 1000, data)}.</p>
     *
     * @param data payload bytes to append
     * @throws TmslException if the append fails
     */
    public void appendNow(byte[] data) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        try {
            bridge.appendNow(kotlinData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Deletes the record at the given timestamp.
     *
     * @param timestamp signed 64-bit timestamp
     * @throws TmslException    if the delete fails
     * @throws ExpiredException if the timestamp falls outside the retention window
     */
    public void delete(long timestamp) {
        checkNotClosed();
        try {
            bridge.delete(timestamp);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Writes a record with explicit fixed-length index data at the given timestamp.
     *
     * <p>The dataset must have been created with a nonzero
     * {@code indexDataSize}; {@code indexData.length} must equal it exactly.
     * An empty input is valid when the dataset was created with
     * {@code indexDataSize == 0}.</p>
     *
     * @param timestamp signed 64-bit timestamp
     * @param data      record payload, up to 4 MiB
     * @param indexData fixed-length custom index bytes
     * @throws TmslException if the write fails or the index data length is wrong
     */
    public void writeWithIndexData(long timestamp, byte[] data, byte[] indexData) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        List<kotlin.UByte> kotlinIndexData = KotlinConversions.toUByteList(indexData);
        try {
            bridge.writeWithIndexData(timestamp, kotlinData, kotlinIndexData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Writes a record with index data using the current Unix timestamp (seconds).
     *
     * <p>Equivalent to
     * {@code writeWithIndexData(System.currentTimeMillis() / 1000, data, indexData)}.</p>
     *
     * @param data      record payload, up to 4 MiB
     * @param indexData fixed-length custom index bytes
     * @throws TmslException if the write fails or the index data length is wrong
     */
    public void writeNowWithIndexData(byte[] data, byte[] indexData) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        List<kotlin.UByte> kotlinIndexData = KotlinConversions.toUByteList(indexData);
        try {
            bridge.writeNowWithIndexData(kotlinData, kotlinIndexData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Appends data with explicit fixed-length index data.
     *
     * <p>Follows the same timestamp and tail-append rules as {@link #append(long, byte[])},
     * while replacing the latest record's index data with {@code indexData}.</p>
     *
     * @param timestamp signed 64-bit timestamp
     * @param data      payload bytes to append
     * @param indexData fixed-length custom index bytes
     * @throws TmslException if the append fails or the index data length is wrong
     */
    public void appendWithIndexData(long timestamp, byte[] data, byte[] indexData) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        List<kotlin.UByte> kotlinIndexData = KotlinConversions.toUByteList(indexData);
        try {
            bridge.appendWithIndexData(timestamp, kotlinData, kotlinIndexData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Appends data with index data using the current Unix timestamp (seconds).
     *
     * @param data      payload bytes to append
     * @param indexData fixed-length custom index bytes
     * @throws TmslException if the append fails or the index data length is wrong
     */
    public void appendNowWithIndexData(byte[] data, byte[] indexData) {
        checkNotClosed();
        List<kotlin.UByte> kotlinData = KotlinConversions.toUByteList(data);
        List<kotlin.UByte> kotlinIndexData = KotlinConversions.toUByteList(indexData);
        try {
            bridge.appendNowWithIndexData(kotlinData, kotlinIndexData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Overwrites a subrange of the custom index data for an existing record.
     *
     * <p>The business payload is untouched. Offset is a signed 32-bit byte
     * offset from the start of the custom index region; {@code offset +
     * indexData.length} must not exceed the configured index data size.
     * Negative offsets, out-of-range writes and writes to missing records are
     * rejected. An empty slice is validated and leaves the record unchanged.</p>
     *
     * @param timestamp       exact signed 64-bit timestamp of an existing record
     * @param indexDataOffset byte offset into the custom index region
     * @param indexData       bytes to write into the index region
     * @throws TmslException if the record is missing, the offset is out of
     *                       range, or the write fails
     */
    public void writeIndexData(long timestamp, int indexDataOffset, byte[] indexData) {
        checkNotClosed();
        List<kotlin.UByte> kotlinIndexData = KotlinConversions.toUByteList(indexData);
        try {
            bridge.writeIndexData(timestamp, indexDataOffset, kotlinIndexData);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads the record at the given timestamp.
     *
     * @param timestamp signed 64-bit timestamp; pass {@code -1} to read the
     *                  latest written timestamp
     * @return the record, or {@code null} if not found, deleted, or expired
     * @throws TmslException if the read fails
     */
    public Record read(long timestamp) {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.Record kotlinRecord = bridge.read(timestamp);
            return kotlinRecord != null ? new Record(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads the record at the latest written timestamp.
     *
     * @return the latest record, or {@code null} if the dataset is empty or
     *         the latest record was deleted
     * @throws TmslException if the read fails
     */
    public Record readLatest() {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.Record kotlinRecord = bridge.readLatest();
            return kotlinRecord != null ? new Record(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads the record and its fixed-length index data at the given timestamp.
     *
     * <p>Timestamps are exact; this method does not fall back to the latest
     * record.</p>
     *
     * @param timestamp signed 64-bit timestamp
     * @return the record with index data, or {@code null} if not found,
     *         deleted, or expired
     * @throws TmslException if the read fails
     */
    public RecordWithIndexData readWithIndexData(long timestamp) {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.RecordWithIndexData kotlinRecord =
                    bridge.readWithIndexData(timestamp);
            return kotlinRecord != null ? new RecordWithIndexData(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads the latest record and its fixed-length index data.
     *
     * <p>Returns the record at the exact latest written timestamp; if that
     * record was deleted or expired the result is {@code null}.</p>
     *
     * @return the latest record with index data, or {@code null} if the
     *         dataset is empty or the latest record was deleted
     * @throws TmslException if the read fails
     */
    public RecordWithIndexData readLatestWithIndexData() {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.RecordWithIndexData kotlinRecord =
                    bridge.readLatestWithIndexData();
            return kotlinRecord != null ? new RecordWithIndexData(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads only the fixed-length index data at an exact timestamp.
     *
     * <p>The business payload is not loaded or validated. Timestamps are
     * exact; {@code -1} is not treated as latest. A matching record with a
     * zero-width index returns an empty byte array.</p>
     *
     * @param timestamp exact signed 64-bit timestamp
     * @return the timestamp and index data, or {@code null} if absent, deleted,
     *         or expired
     * @throws TmslException if the read fails
     */
    public IndexDataRecord readIndexData(long timestamp) {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.IndexDataRecord kotlinRecord =
                    bridge.readIndexData(timestamp);
            return kotlinRecord != null ? new IndexDataRecord(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads only the fixed-length index data at the latest written timestamp.
     *
     * <p>Returns the record at the exact latest written timestamp; if that
     * record was deleted or expired the result is {@code null} without falling
     * back to an earlier record. The business payload is not loaded.</p>
     *
     * @return the latest timestamp and index data, or {@code null} if the
     *         dataset is empty or the latest record was deleted or expired
     * @throws TmslException if the read fails
     */
    public IndexDataRecord readLatestIndexData() {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.IndexDataRecord kotlinRecord =
                    bridge.readLatestIndexData();
            return kotlinRecord != null ? new IndexDataRecord(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Checks whether a record exists at the given timestamp.
     *
     * @param timestamp signed 64-bit timestamp
     * @return {@code true} if a record exists and is not deleted or expired
     * @throws TmslException if the check fails
     */
    public boolean readExist(long timestamp) {
        checkNotClosed();
        try {
            return bridge.readExist(timestamp);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns the byte length of the record at the given timestamp.
     *
     * @param timestamp signed 64-bit timestamp
     * @return record length in bytes, or {@code null} if not found
     * @throws TmslException if the query fails
     */
    public Integer readLength(long timestamp) {
        checkNotClosed();
        try {
            return KotlinConversions.readLengthValue(bridge, timestamp);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads the record at an exact timestamp when its fixed-length index data
     * matches a compiled index filter.
     *
     * <p>The filter width must match this dataset's index width. Timestamps are
     * exact; this method does not fall back to another record.</p>
     *
     * @param timestamp   signed 64-bit timestamp
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return the record, or {@code null} if not found, deleted, expired, or
     *         the index data does not match
     * @throws TmslException if the read fails or the filter width differs
     */
    public Record readWithIndexFilter(long timestamp, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            io.github.snower.timslite.uniffi.Record kotlinRecord =
                    bridge.readWithIndexFilter(timestamp, indexFilter.bridge());
            return kotlinRecord != null ? new Record(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Reads the record at the latest written timestamp only when its index data
     * matches a compiled index filter.
     *
     * <p>The latest written timestamp is checked once; a predicate miss does not
     * fall back to an earlier matching record.</p>
     *
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return the latest record when it matches, otherwise {@code null}
     * @throws TmslException if the read fails or the filter width differs
     */
    public Record readLatestWithIndexFilter(CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            io.github.snower.timslite.uniffi.Record kotlinRecord =
                    bridge.readLatestWithIndexFilter(indexFilter.bridge());
            return kotlinRecord != null ? new Record(kotlinRecord) : null;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Checks whether an exact timestamp has visible data matching a compiled
     * index filter.
     *
     * @param timestamp   signed 64-bit timestamp
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return {@code true} when a matching, visible record exists
     * @throws TmslException if the check fails or the filter width differs
     */
    public boolean readExistWithIndexFilter(long timestamp, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            return bridge.readExistWithIndexFilter(timestamp, indexFilter.bridge());
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns the byte length of the record at an exact timestamp when its index
     * data matches a compiled index filter.
     *
     * @param timestamp   signed 64-bit timestamp
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return record length in bytes, or {@code null} if not found, deleted,
     *         expired, or not matching
     * @throws TmslException if the read fails or the filter width differs
     */
    public Integer readLengthWithIndexFilter(long timestamp, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            return KotlinConversions.readLengthWithIndexFilterValue(
                    bridge, timestamp, indexFilter.bridge());
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Queries records in the given timestamp range (inclusive).
     *
     * @param startTs start of range (inclusive)
     * @param endTs   end of range (inclusive)
     * @return list of matching records
     * @throws TmslException if the query fails
     */
    public List<Record> query(long startTs, long endTs) {
        checkNotClosed();
        try {
            List<io.github.snower.timslite.uniffi.Record> kotlinRecords = bridge.query(startTs, endTs);
            List<Record> result = new ArrayList<>(kotlinRecords.size());
            for (io.github.snower.timslite.uniffi.Record kr : kotlinRecords) {
                result.add(new Record(kr));
            }
            return result;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Counts visible records in the inclusive timestamp range without reading
     * data segments.
     *
     * @param startTs start of range (inclusive)
     * @param endTs   end of range (inclusive)
     * @return number of visible records; zero when the range is empty or reversed
     * @throws TmslException if the count fails
     */
    public long count(long startTs, long endTs) {
        checkNotClosed();
        try {
            return bridge.count(startTs, endTs);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Counts visible records in the inclusive timestamp range whose index data
     * matches a compiled index filter, without reading data segments.
     *
     * @param startTs     start of range (inclusive)
     * @param endTs       end of range (inclusive)
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return number of matching visible records; zero when the range is empty or
     *         reversed
     * @throws TmslException if the count fails or the filter width differs
     */
    public long countWithIndexFilter(long startTs, long endTs, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            return bridge.countWithIndexFilter(startTs, endTs, indexFilter.bridge());
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Counts visible records per fixed period in the inclusive timestamp range
     * without reading data segments.
     *
     * <p>Periods are zero-aligned and use the same units as timestamps. The
     * result contains only nonempty periods in ascending period-start order.
     * Reversed or empty ranges return an empty list.</p>
     *
     * @param startTs start of range (inclusive)
     * @param endTs   end of range (inclusive)
     * @param period  positive period length in timestamp units
     * @return ordered period counts
     * @throws io.github.snower.timslite.errors.InvalidDataException if the
     *         period is not positive or a period start exceeds the signed
     *         64-bit range
     * @throws TmslException if the count fails
     */
    public List<PeriodCount> countByPeriod(long startTs, long endTs, long period) {
        checkNotClosed();
        try {
            List<io.github.snower.timslite.uniffi.PeriodCount> kotlinCounts =
                    bridge.countByPeriod(startTs, endTs, period);
            List<PeriodCount> result = new ArrayList<>(kotlinCounts.size());
            for (io.github.snower.timslite.uniffi.PeriodCount kotlinCount : kotlinCounts) {
                result.add(new PeriodCount(kotlinCount));
            }
            return result;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Counts visible records per fixed period whose index data matches a
     * compiled index filter, without reading data segments.
     *
     * <p>Periods are zero-aligned and use the same units as timestamps. The
     * result contains only nonempty buckets in ascending period-start order.
     * Reversed or empty ranges return an empty list; the filter width still
     * has to match this dataset's index width.</p>
     *
     * @param startTs     start of range (inclusive)
     * @param endTs       end of range (inclusive)
     * @param period      positive period length in timestamp units
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return ordered period counts
     * @throws io.github.snower.timslite.errors.InvalidDataException if the
     *         period is not positive or the filter width differs
     * @throws TmslException if the count fails
     */
    public List<PeriodCount> countByPeriodWithIndexFilter(
            long startTs, long endTs, long period, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            List<io.github.snower.timslite.uniffi.PeriodCount> kotlinCounts =
                    bridge.countByPeriodWithIndexFilter(startTs, endTs, period, indexFilter.bridge());
            List<PeriodCount> result = new ArrayList<>(kotlinCounts.size());
            for (io.github.snower.timslite.uniffi.PeriodCount kotlinCount : kotlinCounts) {
                result.add(new PeriodCount(kotlinCount));
            }
            return result;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns a bitmap indicating which timestamps in the range have records.
     *
     * @param startTs start of range (inclusive)
     * @param endTs   end of range (inclusive)
     * @return bitmap bytes; each bit represents one timestamp in order
     * @throws TmslException if the query fails
     */
    public byte[] queryExist(long startTs, long endTs) {
        checkNotClosed();
        try {
            List<kotlin.UByte> kotlinResult = bridge.queryExist(startTs, endTs);
            return KotlinConversions.fromUByteList(kotlinResult);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Queries record lengths in the given timestamp range (inclusive).
     *
     * @param startTs start of range (inclusive)
     * @param endTs   end of range (inclusive)
     * @return list of timestamp/length pairs
     * @throws TmslException if the query fails
     */
    public List<LengthEntry> queryLength(long startTs, long endTs) {
        checkNotClosed();
        try {
            List<io.github.snower.timslite.uniffi.LengthEntry> kotlinEntries = bridge.queryLength(startTs, endTs);
            List<LengthEntry> result = new ArrayList<>(kotlinEntries.size());
            for (io.github.snower.timslite.uniffi.LengthEntry ke : kotlinEntries) {
                result.add(new LengthEntry(ke));
            }
            return result;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns a lazy iterator over records in the given timestamp range.
     *
     * <p>The returned iterator holds native resources and must be closed
     * when no longer needed (prefer try-with-resources).</p>
     *
     * @param startTs start of range (inclusive)
     * @param endTs   end of range (inclusive)
     * @return a query iterator
     * @throws TmslException if the iterator cannot be created
     */
    public QueryIterator queryIter(long startTs, long endTs) {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.QueryIteratorBridge iterBridge = bridge.queryIter(startTs, endTs);
            return new QueryIterator(iterBridge);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns a lazy iterator over record lengths in the given timestamp range.
     *
     * <p>The returned iterator holds native resources and must be closed
     * when no longer needed.</p>
     *
     * @param startTs start of range (inclusive)
     * @param endTs   end of range (inclusive)
     * @return a query length iterator
     * @throws TmslException if the iterator cannot be created
     */
    public QueryLengthIterator queryLengthIter(long startTs, long endTs) {
        checkNotClosed();
        try {
            io.github.snower.timslite.uniffi.QueryLengthIteratorBridge iterBridge = bridge.queryLengthIter(startTs, endTs);
            return new QueryLengthIterator(iterBridge);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Compiles an index filter against this dataset's immutable index-data
     * width.
     *
     * <p>The map may contain nested {@link Map} objects and {@link java.util.List}
     * or array operands. Numeric operands support {@link java.math.BigInteger}
     * for the full signed/unsigned 64-bit range and preserve floating point
     * token shape. Invalid types, non-finite numbers, out-of-range integers,
     * cycles and excessive nesting are rejected with
     * {@link io.github.snower.timslite.errors.InvalidDataException}.</p>
     *
     * @param indexFilter JSON-compatible filter document
     * @return an opaque compiled filter that must be closed
     * @throws io.github.snower.timslite.errors.InvalidDataException if the
     *         filter document is invalid
     * @throws TmslException if compilation fails
     */
    public CompiledIndexFilter compileIndexFilter(Map<String, ?> indexFilter) {
        checkNotClosed();
        String json = IndexFilterJson.toJson(indexFilter);
        try {
            io.github.snower.timslite.uniffi.CompiledIndexFilterBridge filterBridge =
                    bridge.compileIndexFilter(json);
            return new CompiledIndexFilter(filterBridge);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Compiles a fixed-length index layout against this dataset's immutable
     * {@code indexDataSize}.
     *
     * <p>The format is an optional {@code >}/{@code <} byte-order prefix
     * followed by type codes ({@code b B h H i I l L q Q f d}); big-endian is
     * the default. The returned codec is detached from this dataset and keeps
     * working after the dataset closes.</p>
     *
     * @param format index layout description such as {@code ">HBI"}
     * @return an opaque compiled codec that must be closed
     * @throws io.github.snower.timslite.errors.InvalidDataException if the
     *         format is invalid or wider than {@code indexDataSize}
     * @throws TmslException if compilation fails
     */
    public CompiledIndexStruct compileIndexStruct(String format) {
        checkNotClosed();
        if (format == null) {
            throw new IllegalArgumentException("format must not be null");
        }
        try {
            io.github.snower.timslite.uniffi.CompiledIndexStructBridge structBridge =
                    bridge.compileIndexStruct(format);
            return new CompiledIndexStruct(structBridge);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Queries records in the given range that match a compiled index filter.
     *
     * @param startTs     start of range (inclusive)
     * @param endTs       end of range (inclusive)
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return list of matching records
     * @throws TmslException if the query fails or the filter width differs
     */
    public List<Record> queryWithIndexFilter(long startTs, long endTs, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            List<io.github.snower.timslite.uniffi.Record> kotlinRecords =
                    bridge.queryWithIndexFilter(startTs, endTs, indexFilter.bridge());
            List<Record> result = new ArrayList<>(kotlinRecords.size());
            for (io.github.snower.timslite.uniffi.Record kotlinRecord : kotlinRecords) {
                result.add(new Record(kotlinRecord));
            }
            return result;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns a bitmap for records in the range that match a compiled index
     * filter.
     *
     * @param startTs     start of range (inclusive)
     * @param endTs       end of range (inclusive)
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return bitmap bytes; each bit represents one timestamp from {@code startTs}
     * @throws TmslException if the query fails or the filter width differs
     */
    public byte[] queryExistWithIndexFilter(long startTs, long endTs, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            List<kotlin.UByte> kotlinResult =
                    bridge.queryExistWithIndexFilter(startTs, endTs, indexFilter.bridge());
            return KotlinConversions.fromUByteList(kotlinResult);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Queries record lengths in the given range that match a compiled index
     * filter.
     *
     * @param startTs     start of range (inclusive)
     * @param endTs       end of range (inclusive)
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return list of timestamp/length pairs
     * @throws TmslException if the query fails or the filter width differs
     */
    public List<LengthEntry> queryLengthWithIndexFilter(long startTs, long endTs, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            List<io.github.snower.timslite.uniffi.LengthEntry> kotlinEntries =
                    bridge.queryLengthWithIndexFilter(startTs, endTs, indexFilter.bridge());
            List<LengthEntry> result = new ArrayList<>(kotlinEntries.size());
            for (io.github.snower.timslite.uniffi.LengthEntry kotlinEntry : kotlinEntries) {
                result.add(new LengthEntry(kotlinEntry));
            }
            return result;
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns a lazy iterator over records in the range that match a compiled
     * index filter.
     *
     * <p>The iterator keeps its own reference to the compiled filter, so the
     * caller may close the filter handle after creating the iterator.</p>
     *
     * @param startTs     start of range (inclusive)
     * @param endTs       end of range (inclusive)
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return a query iterator
     * @throws TmslException if the iterator cannot be created or the filter
     *         width differs
     */
    public QueryIterator queryIterWithIndexFilter(long startTs, long endTs, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            io.github.snower.timslite.uniffi.QueryIteratorBridge iterBridge =
                    bridge.queryIterWithIndexFilter(startTs, endTs, indexFilter.bridge());
            return new QueryIterator(iterBridge);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    /**
     * Returns a lazy iterator over record lengths in the range that match a
     * compiled index filter.
     *
     * <p>The iterator keeps its own reference to the compiled filter, so the
     * caller may close the filter handle after creating the iterator.</p>
     *
     * @param startTs     start of range (inclusive)
     * @param endTs       end of range (inclusive)
     * @param indexFilter compiled filter bound to this dataset's index width
     * @return a query length iterator
     * @throws TmslException if the iterator cannot be created or the filter
     *         width differs
     */
    public QueryLengthIterator queryLengthIterWithIndexFilter(long startTs, long endTs, CompiledIndexFilter indexFilter) {
        checkNotClosed();
        requireFilter(indexFilter);
        try {
            io.github.snower.timslite.uniffi.QueryLengthIteratorBridge iterBridge =
                    bridge.queryLengthIterWithIndexFilter(startTs, endTs, indexFilter.bridge());
            return new QueryLengthIterator(iterBridge);
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }

    private static void requireFilter(CompiledIndexFilter indexFilter) {
        if (indexFilter == null) {
            throw new IllegalArgumentException("index filter must not be null");
        }
        indexFilter.checkNotClosed();
    }

    /**
     * Flushes pending writes to disk.
     *
     * @throws TmslException if the flush fails
     */
    public void flush() {
        checkNotClosed();
        try {
            bridge.flush();
        } catch (io.github.snower.timslite.uniffi.TmslException e) {
            throw TmslException.fromUniFFI(e);
        }
    }
}
