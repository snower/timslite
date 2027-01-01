package io.github.snower.timslite;

/**
 * A period start timestamp and record count pair returned by period-count
 * operations.
 */
public final class PeriodCount {
    private final long periodStart;
    private final long count;

    PeriodCount(io.github.snower.timslite.uniffi.PeriodCount kotlinPeriodCount) {
        this.periodStart = kotlinPeriodCount.getPeriodStart();
        this.count = kotlinPeriodCount.getCount();
    }

    /**
     * Returns the zero-aligned start timestamp of the period.
     *
     * @return the period start timestamp
     */
    public long getPeriodStart() {
        return periodStart;
    }

    /**
     * Returns the number of visible records in the period.
     *
     * @return the record count
     */
    public long getCount() {
        return count;
    }
}
