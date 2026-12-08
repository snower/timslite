package io.github.snower.timslite;

/**
 * A time-series record containing a timestamp, payload data and fixed-length
 * custom index data.
 *
 * <p>Timestamps are signed 64-bit values ({@code long}). Both the payload and
 * the index data are returned as defensive copies.</p>
 */
public final class RecordWithIndexData {
    private final long timestamp;
    private final byte[] data;
    private final byte[] indexData;

    RecordWithIndexData(io.github.snower.timslite.uniffi.RecordWithIndexData kotlinRecord) {
        this.timestamp = kotlinRecord.getTimestamp();
        this.data = KotlinConversions.fromUByteList(kotlinRecord.getData());
        this.indexData = KotlinConversions.fromUByteList(kotlinRecord.getIndexData());
    }

    /**
     * Returns the timestamp of this record.
     *
     * @return the timestamp
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * Returns a defensive copy of the record payload.
     *
     * @return the payload bytes
     */
    public byte[] getData() {
        return data.clone();
    }

    /**
     * Returns a defensive copy of the fixed-length custom index data.
     *
     * <p>When the dataset was created with {@code indexDataSize == 0} this is
     * an empty array.</p>
     *
     * @return the index bytes
     */
    public byte[] getIndexData() {
        return indexData.clone();
    }
}