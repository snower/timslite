package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.github.snower.timslite.errors.InvalidDataException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IndexFilterTest {

    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");
    private static final BigInteger U64_MAX_PLUS_ONE = new BigInteger("18446744073709551616");

    @TempDir
    Path tempDir;

    private static byte[] u64(long value) {
        return ByteBuffer.allocate(8)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putLong(value)
                .array();
    }

    private static byte[] f64(double value) {
        return ByteBuffer.allocate(8)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putDouble(value)
                .array();
    }

    private Dataset openDataset(Store store, String name, long indexDataSize) {
        store.createDataset(name, "metrics", CreateDatasetOptionsBuilder.builder()
                .config(DatasetConfigBuilder.builder()
                        .indexDataSize(indexDataSize)
                        .build())
                .build());
        return store.openDataset(name, "metrics");
    }

    private static Map<String, Object> filter(String key, Object value) {
        Map<String, Object> map = new HashMap<>();
        map.put(key, value);
        return map;
    }

    private static List<Long> timestamps(List<Record> records) {
        List<Long> result = new ArrayList<>(records.size());
        for (Record record : records) {
            result.add(record.getTimestamp());
        }
        return result;
    }

    @Test
    void compiledFilterMatchesU64MaxAcrossAllQueries() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "idxfilter", 8L);
            try {
                dataset.writeWithIndexData(100L, new byte[]{1}, u64(1L));
                dataset.writeWithIndexData(200L, new byte[]{2, 2}, u64(-1L));
                dataset.writeWithIndexData(300L, new byte[]{3, 3, 3}, u64(2L));

                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<Q0", U64_MAX));
                try {
                    assertEquals(1, dataset.queryWithIndexFilter(0L, 400L, filter).size());
                    List<Record> body = dataset.queryWithIndexFilter(0L, 400L, filter);
                    assertEquals(1, body.size());
                    assertEquals(200L, body.get(0).getTimestamp());
                    assertArrayEquals(new byte[]{2, 2}, body.get(0).getData());

                    byte[] bitmap = dataset.queryExistWithIndexFilter(0L, 400L, filter);
                    assertNotNull(bitmap);
                    assertTrue(bitmap.length > 25, "bitmap must cover start_ts origin");
                    assertFalse(isBitSet(bitmap, 100));
                    assertTrue(isBitSet(bitmap, 200));
                    assertFalse(isBitSet(bitmap, 300));

                    List<LengthEntry> lengths = dataset.queryLengthWithIndexFilter(0L, 400L, filter);
                    assertEquals(1, lengths.size());
                    assertEquals(200L, lengths.get(0).getTimestamp());
                    assertEquals(2, lengths.get(0).getLength());

                    try (QueryIterator iter = dataset.queryIterWithIndexFilter(0L, 400L, filter)) {
                        List<Long> seen = new ArrayList<>();
                        while (iter.hasNext()) {
                            seen.add(iter.next().getTimestamp());
                        }
                        assertEquals(java.util.Collections.singletonList(200L), seen);
                    }

                    try (QueryLengthIterator iter = dataset.queryLengthIterWithIndexFilter(0L, 400L, filter)) {
                        List<Long> seen = new ArrayList<>();
                        while (iter.hasNext()) {
                            seen.add(iter.next().getTimestamp());
                        }
                        assertEquals(java.util.Collections.singletonList(200L), seen);
                    }

                    // The same compiled value is reusable.
                    assertEquals(java.util.Collections.singletonList(200L), timestamps(dataset.queryWithIndexFilter(0L, 400L, filter)));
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

    private static boolean isBitSet(byte[] bitmap, int bit) {
        int index = bit / 8;
        return index < bitmap.length && ((bitmap[index] >>> (bit % 8)) & 1) != 0;
    }

    @Test
    void integerFieldRejectsFloatTokenShapeAndAcceptsInteger() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "idxshape", 8L);
            try {
                dataset.writeWithIndexData(100L, new byte[]{1}, u64(3L));

                assertThrows(InvalidDataException.class,
                        () -> dataset.compileIndexFilter(filter("<Q0", Double.valueOf(3.0d))));
                assertThrows(InvalidDataException.class,
                        () -> dataset.compileIndexFilter(filter("<Q0", Float.valueOf(3.0f))));

                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<Q0", Long.valueOf(3L)));
                try {
                    List<Record> records = dataset.queryWithIndexFilter(0L, 200L, filter);
                    assertEquals(1, records.size());
                    assertEquals(100L, records.get(0).getTimestamp());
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
    void floatFieldAcceptsIntegralFloatToken() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "idxfloat", 8L);
            try {
                dataset.writeWithIndexData(100L, new byte[]{1}, f64(3.0d));

                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<d0", Double.valueOf(3.0d)));
                try {
                    List<Record> records = dataset.queryWithIndexFilter(0L, 200L, filter);
                    assertEquals(1, records.size());
                    assertEquals(100L, records.get(0).getTimestamp());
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
    void rejectsInvalidInputsAndCrossWidthReuse() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset wide = openDataset(store, "idxwide", 8L);
            Dataset narrow = openDataset(store, "idxnarrow", 3L);
            try {
                assertThrows(InvalidDataException.class,
                        () -> wide.compileIndexFilter(filter("<Q0", "not-a-number")));
                assertThrows(InvalidDataException.class,
                        () -> wide.compileIndexFilter(filter("<Q0", Double.valueOf(Double.POSITIVE_INFINITY))));
                assertThrows(InvalidDataException.class,
                        () -> wide.compileIndexFilter(filter("<Q0", U64_MAX_PLUS_ONE)));
                assertThrows(InvalidDataException.class,
                        () -> wide.compileIndexFilter(filter("<Q0", new BigInteger("-9223372036854775809"))));

                Map<String, Object> cyclic = new HashMap<>();
                cyclic.put("<Q0", cyclic);
                assertThrows(InvalidDataException.class, () -> wide.compileIndexFilter(cyclic));

                Map<String, Object> deeplyNested = new HashMap<>();
                Map<String, Object> cursor = deeplyNested;
                for (int i = 0; i < 100; i++) {
                    Map<String, Object> child = new HashMap<>();
                    cursor.put("$not", child);
                    cursor = child;
                }
                assertThrows(InvalidDataException.class, () -> wide.compileIndexFilter(deeplyNested));

                CompiledIndexFilter filter = wide.compileIndexFilter(filter("<Q0", U64_MAX));
                try {
                    assertThrows(InvalidDataException.class,
                            () -> narrow.queryWithIndexFilter(0L, 10L, filter));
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

    @Test
    void iteratorKeepsFilterAfterHandleRelease() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "idxlife", 8L);
            try {
                dataset.writeWithIndexData(100L, new byte[]{1}, u64(-1L));

                CompiledIndexFilter filter = dataset.compileIndexFilter(filter("<Q0", U64_MAX));
                QueryIterator iter = dataset.queryIterWithIndexFilter(0L, 200L, filter);
                try {
                    filter.close();
                    assertTrue(iter.hasNext());
                    assertEquals(100L, iter.next().getTimestamp());
                } finally {
                    iter.close();
                }
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }
}