package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.github.snower.timslite.errors.InvalidDataException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BitwiseFilterTest {

    private static final BigInteger BIT_63 = BigInteger.ONE.shiftLeft(63);
    private static final BigInteger MASK_BITS_0_63 = BIT_63.add(BigInteger.ONE);

    @TempDir
    Path tempDir;

    private static byte[] u64(long value) {
        return ByteBuffer.allocate(8)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putLong(value)
                .array();
    }

    private static Map<String, Object> operator(String op, Object operand) {
        Map<String, Object> map = new HashMap<>();
        map.put(op, operand);
        return map;
    }

    private static Map<String, Object> filter(String key, Object value) {
        Map<String, Object> map = new HashMap<>();
        map.put(key, value);
        return map;
    }

    private Dataset openDataset(Store store, String name) {
        store.createDataset(name, "metrics", CreateDatasetOptionsBuilder.builder()
                .config(DatasetConfigBuilder.builder()
                        .indexDataSize(8L)
                        .build())
                .build());
        return store.openDataset(name, "metrics");
    }

    private static void seed(Dataset dataset) {
        dataset.writeWithIndexData(100L, new byte[]{1}, u64(0L));
        dataset.writeWithIndexData(101L, new byte[]{2}, u64(1L));
        dataset.writeWithIndexData(102L, new byte[]{3}, u64(Long.MIN_VALUE));
        dataset.writeWithIndexData(103L, new byte[]{4}, u64(Long.MIN_VALUE | 1L));
    }

    private static List<Long> queryTimestamps(Dataset dataset, CompiledIndexFilter filter) {
        List<Record> records = dataset.queryWithIndexFilter(0L, 200L, filter);
        List<Long> timestamps = new ArrayList<>(records.size());
        for (Record record : records) {
            timestamps.add(record.getTimestamp());
        }
        return timestamps;
    }

    @Test
    void allFourBitwiseOperatorsHonorBit63MasksThroughJavaInput() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "bitwise");
            try {
                seed(dataset);

                CompiledIndexFilter allSet = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAllSet", MASK_BITS_0_63)));
                try {
                    assertEquals(Arrays.asList(103L), queryTimestamps(dataset, allSet));
                } finally {
                    allSet.close();
                }

                CompiledIndexFilter allClear = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAllClear", MASK_BITS_0_63)));
                try {
                    assertEquals(Arrays.asList(100L), queryTimestamps(dataset, allClear));
                } finally {
                    allClear.close();
                }

                CompiledIndexFilter anySet = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAnySet", MASK_BITS_0_63)));
                try {
                    assertEquals(Arrays.asList(101L, 102L, 103L), queryTimestamps(dataset, anySet));
                } finally {
                    anySet.close();
                }

                CompiledIndexFilter anyClear = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAnyClear", MASK_BITS_0_63)));
                try {
                    assertEquals(Arrays.asList(100L, 101L, 102L), queryTimestamps(dataset, anyClear));
                } finally {
                    anyClear.close();
                }

                CompiledIndexFilter positions = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAllSet", Arrays.asList(0, 63))));
                try {
                    assertEquals(Arrays.asList(103L), queryTimestamps(dataset, positions));
                } finally {
                    positions.close();
                }

                CompiledIndexFilter bit63Mask = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAnySet", BIT_63)));
                try {
                    assertEquals(Arrays.asList(102L, 103L), queryTimestamps(dataset, bit63Mask));
                } finally {
                    bit63Mask.close();
                }

                CompiledIndexFilter noMatch = dataset.compileIndexFilter(
                        filter("<Q0", operator("$bitsAllSet", Arrays.asList(1, 63))));
                try {
                    assertTrue(queryTimestamps(dataset, noMatch).isEmpty());
                } finally {
                    noMatch.close();
                }
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void bitwiseRejectsSignedFieldsInvalidOperandsAndOutOfRangePositions() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openDataset(store, "bitwise_errors");
            try {
                seed(dataset);

                assertThrows(InvalidDataException.class,
                        () -> dataset.compileIndexFilter(
                                filter("<q0", operator("$bitsAllSet", BigInteger.ONE))));
                assertThrows(InvalidDataException.class,
                        () -> dataset.compileIndexFilter(
                                filter("<Q0", operator("$bitsAnySet", BigInteger.valueOf(-1L)))));
                assertThrows(InvalidDataException.class,
                        () -> dataset.compileIndexFilter(
                                filter("<Q0", operator("$bitsAllSet", Arrays.asList(0, 64)))));
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }
}
