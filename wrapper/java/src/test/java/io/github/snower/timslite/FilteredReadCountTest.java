package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import io.github.snower.timslite.errors.InvalidDataException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FilteredReadCountTest {

    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");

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

    private Dataset openDataset(Store store, String name, long indexDataSize) {
        store.createDataset(name, "metrics", CreateDatasetOptionsBuilder.builder()
                .config(DatasetConfigBuilder.builder()
                        .indexDataSize(indexDataSize)
                        .build())
                .build());
        return store.openDataset(name, "metrics");
    }

    private static void seed(Dataset dataset) {
        dataset.writeWithIndexData(100L, new byte[]{1}, u64(-1L));
        dataset.writeWithIndexData(101L, new byte[]{2, 2}, u64(1L));
        dataset.writeWithIndexData(102L, new byte[]{3, 3, 3}, u64(2L));
    }

    @Test
    void filteredPointReadsKeepExistingShapes() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "filtered", 8L);
            try {
                seed(dataset);
                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<Q0", U64_MAX));
                try {
                    Record hit = dataset.readWithIndexFilter(100L, filter);
                    assertNotNull(hit);
                    assertEquals(100L, hit.getTimestamp());
                    assertArrayEquals(new byte[]{1}, hit.getData());

                    assertNull(dataset.readWithIndexFilter(101L, filter));
                    assertNull(dataset.readWithIndexFilter(999L, filter));

                    assertTrue(dataset.readExistWithIndexFilter(100L, filter));
                    assertFalse(dataset.readExistWithIndexFilter(101L, filter));
                    assertFalse(dataset.readExistWithIndexFilter(999L, filter));

                    assertEquals(Integer.valueOf(1), dataset.readLengthWithIndexFilter(100L, filter));
                    assertNull(dataset.readLengthWithIndexFilter(102L, filter));
                    assertNull(dataset.readLengthWithIndexFilter(101L, filter));
                    assertNull(dataset.readLengthWithIndexFilter(999L, filter));
                } finally {
                    filter.close();
                }
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void filteredLatestNeverFallsBackToEarlierMatch() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "latest", 8L);
            try {
                dataset.writeWithIndexData(100L, new byte[]{7}, u64(7L));
                dataset.writeWithIndexData(101L, new byte[]{8}, u64(8L));

                CompiledIndexFilter oldMatch = dataset.compileIndexFilter(filter("<Q0", Long.valueOf(7L)));
                try {
                    assertNotNull(dataset.readWithIndexFilter(100L, oldMatch));
                    assertNull(dataset.readLatestWithIndexFilter(oldMatch));
                    Record latest = dataset.readLatest();
                    assertNotNull(latest);
                    assertEquals(101L, latest.getTimestamp());
                } finally {
                    oldMatch.close();
                }

                CompiledIndexFilter latestMatch = dataset.compileIndexFilter(filter("<Q0", Long.valueOf(8L)));
                try {
                    Record latest = dataset.readLatestWithIndexFilter(latestMatch);
                    assertNotNull(latest);
                    assertEquals(101L, latest.getTimestamp());
                } finally {
                    latestMatch.close();
                }
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void storedEmptyRecordIsPresentWithZeroLength() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "empty", 8L);
            try {
                dataset.writeWithIndexData(1L, new byte[0], u64(7L));
                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<Q0", Long.valueOf(7L)));
                try {
                    Record record = dataset.readWithIndexFilter(1L, filter);
                    assertNotNull(record);
                    assertEquals(0, record.getData().length);
                    assertEquals(Integer.valueOf(0), dataset.readLengthWithIndexFilter(1L, filter));
                    assertTrue(dataset.readExistWithIndexFilter(1L, filter));
                } finally {
                    filter.close();
                }
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void countsAreInclusiveLongsAndZeroWhenEmptyOrReversed() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "count", 8L);
            try {
                seed(dataset);

                long all = dataset.count(100L, 102L);
                assertEquals(3L, all);
                assertEquals(1L, dataset.count(100L, 100L));
                assertEquals(0L, dataset.count(200L, 300L));
                assertEquals(0L, dataset.count(102L, 100L));

                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<Q0", U64_MAX));
                try {
                    long filtered = dataset.countWithIndexFilter(100L, 102L, filter);
                    assertEquals(1L, filtered);
                    assertEquals(0L, dataset.countWithIndexFilter(101L, 101L, filter));
                    assertEquals(0L, dataset.countWithIndexFilter(200L, 300L, filter));
                    assertEquals(0L, dataset.countWithIndexFilter(102L, 100L, filter));
                } finally {
                    filter.close();
                }

                dataset.delete(101L);
                assertEquals(2L, dataset.count(100L, 102L));
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void countsAndReadsKeepNegativeTimestampsExact() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "negative", 8L);
            try {
                dataset.writeWithIndexData(-2L, new byte[]{1}, u64(1L));
                dataset.writeWithIndexData(-1L, new byte[]{2}, u64(2L));

                assertEquals(2L, dataset.count(-2L, -1L));
                assertEquals(0L, dataset.count(-1L, -2L));
                assertEquals(0L, dataset.count(-3L, -3L));

                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<Q0", Long.valueOf(1L)));
                try {
                    assertNotNull(dataset.readWithIndexFilter(-2L, filter));
                    assertNull(dataset.readWithIndexFilter(-1L, filter));
                    assertTrue(dataset.readExistWithIndexFilter(-2L, filter));
                    assertFalse(dataset.readExistWithIndexFilter(-1L, filter));
                    assertEquals(1L, dataset.countWithIndexFilter(-2L, -1L, filter));
                } finally {
                    filter.close();
                }
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void widthMismatchIsAnErrorWithoutCandidates() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset wide = openDataset(store, "wide", 8L);
            Dataset narrow = openDataset(store, "narrow", 4L);
            try {
                CompiledIndexFilter filter = wide.compileIndexFilter(filter("<Q0", Long.valueOf(1L)));
                try {
                    assertThrows(InvalidDataException.class,
                            () -> narrow.readWithIndexFilter(99L, filter));
                    assertThrows(InvalidDataException.class,
                            () -> narrow.readLatestWithIndexFilter(filter));
                    assertThrows(InvalidDataException.class,
                            () -> narrow.readExistWithIndexFilter(99L, filter));
                    assertThrows(InvalidDataException.class,
                            () -> narrow.readLengthWithIndexFilter(99L, filter));
                    assertThrows(InvalidDataException.class,
                            () -> narrow.countWithIndexFilter(10L, 10L, filter));
                    assertThrows(InvalidDataException.class,
                            () -> narrow.countWithIndexFilter(10L, 1L, filter));
                } finally {
                    filter.close();
                }
            } finally {
                narrow.close();
                wide.close();
            }
        } finally {
            store.close();
        }
    }
}