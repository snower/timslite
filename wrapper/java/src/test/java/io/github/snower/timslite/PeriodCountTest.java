package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.github.snower.timslite.errors.InvalidDataException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PeriodCountTest {

    private static final BigInteger BIT_63 = BigInteger.ONE.shiftLeft(63);

    @TempDir
    Path tempDir;

    private static byte[] u64(long value) {
        return ByteBuffer.allocate(8)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putLong(value)
                .array();
    }

    private static Map<String, Object> filter(String key, Object value) {
        Map<String, Object> map = new HashMap<>();
        map.put(key, value);
        return map;
    }

    private static Map<String, Object> operator(String op, Object operand) {
        Map<String, Object> map = new HashMap<>();
        map.put(op, operand);
        return map;
    }

    private Dataset openDataset(Store store, String name, long indexDataSize, long retentionWindow) {
        store.createDataset(name, "metrics", CreateDatasetOptionsBuilder.builder()
                .config(DatasetConfigBuilder.builder()
                        .indexDataSize(indexDataSize)
                        .retentionWindow(retentionWindow)
                        .build())
                .build());
        return store.openDataset(name, "metrics");
    }

    private static void assertCounts(List<PeriodCount> counts, long[] starts, long[] values) {
        assertEquals(starts.length, counts.size(), "bucket count");
        for (int index = 0; index < starts.length; index++) {
            assertEquals(starts[index], counts.get(index).getPeriodStart(), "start[" + index + "]");
            assertEquals(values[index], counts.get(index).getCount(), "count[" + index + "]");
        }
    }

    private void seed(Store store, String name) {
        Dataset dataset = openDataset(store, name, 8L, 0L);
        try {
            dataset.writeWithIndexData(-1L, new byte[]{1}, u64(Long.MIN_VALUE));
            dataset.writeWithIndexData(0L, new byte[]{2}, u64(0L));
            dataset.writeWithIndexData(20L, new byte[]{3}, u64(Long.MIN_VALUE));
        } finally {
            dataset.close();
        }
    }

    @Test
    void countByPeriodReturnsOrderedAlignedNonEmptyBuckets() {
        Store store = Store.open(tempDir.toString());
        try {
            seed(store, "periods");
            Dataset dataset = store.openDataset("periods", "metrics");
            try {
                List<PeriodCount> counts = dataset.countByPeriod(-1L, 20L, 10L);
                assertCounts(counts, new long[]{-10L, 0L, 20L}, new long[]{1L, 1L, 1L});

                // Existing scalar count keeps its long result.
                assertEquals(3L, dataset.count(-1L, 20L));
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void countByPeriodOmitsGapsAndKeepsEmptyReversedAndInvalidRanges() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "gaps", 8L, 0L);
            try {
                dataset.writeWithIndexData(-1L, new byte[]{1}, u64(Long.MIN_VALUE));
                dataset.writeWithIndexData(20L, new byte[]{2}, u64(Long.MIN_VALUE));

                assertCounts(dataset.countByPeriod(-1L, 20L, 10L),
                        new long[]{-10L, 20L}, new long[]{1L, 1L});
                assertTrue(dataset.countByPeriod(100L, 200L, 10L).isEmpty());
                assertTrue(dataset.countByPeriod(20L, -1L, 10L).isEmpty());

                assertThrows(InvalidDataException.class, () -> dataset.countByPeriod(20L, -1L, 0L));
                assertThrows(InvalidDataException.class, () -> dataset.countByPeriod(100L, 200L, 0L));
                assertThrows(InvalidDataException.class, () -> dataset.countByPeriod(-1L, 20L, -5L));
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void countByPeriodWithBitwiseFilterOmitsEmptyBuckets() {
        Store store = Store.open(tempDir.toString());
        try {
            seed(store, "filtered_periods");
            Dataset dataset = store.openDataset("filtered_periods", "metrics");
            Dataset narrow = openDataset(store, "narrow_periods", 4L, 0L);
            try {
                CompiledIndexFilter highBit = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAllSet", BIT_63)));
                try {
                    assertCounts(dataset.countByPeriodWithIndexFilter(-1L, 20L, 10L, highBit),
                            new long[]{-10L, 20L}, new long[]{1L, 1L});
                    assertTrue(dataset.countByPeriodWithIndexFilter(100L, 200L, 10L, highBit).isEmpty());
                    assertTrue(dataset.countByPeriodWithIndexFilter(20L, -1L, 10L, highBit).isEmpty());

                    assertThrows(InvalidDataException.class,
                            () -> narrow.countByPeriodWithIndexFilter(20L, -1L, 10L, highBit));
                    assertThrows(InvalidDataException.class,
                            () -> narrow.countByPeriodWithIndexFilter(10L, 1L, 10L, highBit));
                    assertThrows(InvalidDataException.class,
                            () -> dataset.countByPeriodWithIndexFilter(20L, -1L, 0L, highBit));
                    assertThrows(InvalidDataException.class,
                            () -> dataset.countByPeriodWithIndexFilter(20L, 5L, -1L, highBit));
                } finally {
                    highBit.close();
                }

                CompiledIndexFilter clearedMask = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAllSet", BigInteger.ONE)));
                try {
                    assertTrue(dataset.countByPeriodWithIndexFilter(-1L, 20L, 10L, clearedMask).isEmpty());
                } finally {
                    clearedMask.close();
                }
            } finally {
                narrow.close();
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void countByPeriodRespectsRetentionFloor() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "retained_periods", 8L, 10L);
            try {
                dataset.writeWithIndexData(0L, new byte[]{1}, u64(1L));
                dataset.writeWithIndexData(100L, new byte[]{2}, u64(1L));

                assertCounts(dataset.countByPeriod(0L, 100L, 10L),
                        new long[]{100L}, new long[]{1L});
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }
}
