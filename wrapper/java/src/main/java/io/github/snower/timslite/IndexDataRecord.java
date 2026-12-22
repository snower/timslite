package io.github.snower.timslite;

/**
 * A timestamp and fixed-length custom index data returned by index-only reads.
 *
 * <p>The business payload is not loaded or returned. Index bytes are returned
 * as a defensive copy.</p>
 */
public final class IndexDataRecord {
    private final long timestamp;
    private final byte[] indexData;

    IndexDataRecord(io.github.snower.timslite.uniffi.IndexDataRecord kotlinRecord) {
        this.timestamp = kotlinRecord.getTimestamp();
        this.indexData = KotlinConversions.fromUByteList(kotlinRecord.getIndexData());
    }

    /**
     * Returns the timestamp of the matched record.
     *
     * @return the timestamp
     */
    public long getTimestamp() {
        return timestamp;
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
