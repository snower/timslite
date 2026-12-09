package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.snower.timslite.errors.InvalidDataException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IndexStructTest {

    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");
    private static final BigInteger U64_MAX_PLUS_ONE = new BigInteger("18446744073709551616");
    private static final BigInteger I64_MIN = new BigInteger("-9223372036854775808");
    private static final BigInteger I64_MIN_MINUS_ONE = new BigInteger("-9223372036854775809");

    @TempDir
    Path tempDir;

    private Dataset openDataset(Store store, String name, long indexDataSize) {
        store.createDataset(name, "metrics", CreateDatasetOptionsBuilder.builder()
                .config(DatasetConfigBuilder.builder()
                        .indexDataSize(indexDataSize)
                        .build())
                .build());
        return store.openDataset(name, "metrics");
    }

    private static byte[] bytes(int... values) {
        byte[] result = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            result[i] = (byte) values[i];
        }
        return result;
    }

    @Test
    void encodesDocumentedExampleAndIntegratesWithFilterQuery() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxstruct", 10L)) {
                try (CompiledIndexStruct codec = dataset.compileIndexStruct(">HBI")) {
                    byte[] encoded = codec.encode(Arrays.<Number>asList(42, 7, 1000));
                    assertArrayEquals(bytes(0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00),
                            encoded);

                    dataset.writeWithIndexData(100L, bytes(1, 2, 3), encoded);

                    Map<String, Object> document = new LinkedHashMap<>();
                    document.put("H0", 42);
                    document.put("B2", 7);
                    document.put("I3", 1000);

                    try (CompiledIndexFilter filter = dataset.compileIndexFilter(document)) {
                        List<Record> found = dataset.queryWithIndexFilter(0L, 200L, filter);
                        assertEquals(1, found.size());
                        assertEquals(100L, found.get(0).getTimestamp());

                        RecordWithIndexData record = dataset.readWithIndexData(found.get(0).getTimestamp());
                        assertNotNull(record);
                        assertArrayEquals(bytes(1, 2, 3), record.getData());

                        List<Number> decoded = codec.decode(record.getIndexData());
                        assertEquals(3, decoded.size());
                        assertEquals(Integer.class, decoded.get(0).getClass());
                        assertEquals(Integer.valueOf(42), decoded.get(0));
                        assertEquals(Short.class, decoded.get(1).getClass());
                        assertEquals(Short.valueOf((short) 7), decoded.get(1));
                        assertEquals(Long.class, decoded.get(2).getClass());
                        assertEquals(Long.valueOf(1000L), decoded.get(2));
                    }
                }
            }
        }
    }

    @Test
    void supportsLittleEndianDefaultBigEndianAndNonzeroTail() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxendian", 10L)) {
                try (CompiledIndexStruct defaultBig = dataset.compileIndexStruct("HBI");
                     CompiledIndexStruct explicitBig = dataset.compileIndexStruct(">HBI");
                     CompiledIndexStruct little = dataset.compileIndexStruct("<HBI")) {
                    List<Number> values = Arrays.<Number>asList(42, 7, 1000);
                    byte[] bigBytes = bytes(0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00);
                    assertArrayEquals(bigBytes, explicitBig.encode(values));
                    assertArrayEquals(bigBytes, defaultBig.encode(values));

                    byte[] littleBytes = bytes(0x2a, 0x00, 0x07, 0xe8, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00);
                    assertArrayEquals(littleBytes, little.encode(values));

                    byte[] tailed = Arrays.copyOf(bigBytes, bigBytes.length);
                    tailed[7] = 0x11;
                    tailed[8] = 0x22;
                    tailed[9] = 0x33;
                    List<Number> decoded = explicitBig.decode(tailed);
                    assertEquals(Integer.valueOf(42), decoded.get(0));
                    assertEquals(Short.valueOf((short) 7), decoded.get(1));
                    assertEquals(Long.valueOf(1000L), decoded.get(2));
                    // Re-encoding a shorter declared layout zero-fills the undeclared tail.
                    assertArrayEquals(bigBytes, explicitBig.encode(values));
                }
            }
        }
    }

    @Test
    void preservesBoxedDecodeTypesAcrossWidths() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxboxed", 42L)) {
                try (CompiledIndexStruct codec = dataset.compileIndexStruct(">bBhHiIqQfd")) {
                    List<Number> values = Arrays.<Number>asList(
                            Byte.valueOf((byte) -1),
                            Short.valueOf((short) 255),
                            Short.valueOf((short) -2),
                            Integer.valueOf(65535),
                            Integer.valueOf(-3),
                            Long.valueOf(4294967295L),
                            Long.valueOf(Long.MIN_VALUE),
                            U64_MAX,
                            Float.valueOf(1.5f),
                            Double.valueOf(-0.0d));

                    byte[] encoded = codec.encode(values);
                    assertEquals(42, encoded.length);

                    List<Number> decoded = codec.decode(encoded);
                    assertEquals(10, decoded.size());

                    assertEquals(Byte.class, decoded.get(0).getClass());
                    assertEquals(Byte.valueOf((byte) -1), decoded.get(0));

                    assertEquals(Short.class, decoded.get(1).getClass());
                    assertEquals(Short.valueOf((short) 255), decoded.get(1));

                    assertEquals(Short.class, decoded.get(2).getClass());
                    assertEquals(Short.valueOf((short) -2), decoded.get(2));

                    assertEquals(Integer.class, decoded.get(3).getClass());
                    assertEquals(Integer.valueOf(65535), decoded.get(3));

                    assertEquals(Integer.class, decoded.get(4).getClass());
                    assertEquals(Integer.valueOf(-3), decoded.get(4));

                    assertEquals(Long.class, decoded.get(5).getClass());
                    assertEquals(Long.valueOf(4294967295L), decoded.get(5));

                    assertEquals(Long.class, decoded.get(6).getClass());
                    assertEquals(Long.valueOf(Long.MIN_VALUE), decoded.get(6));

                    assertEquals(BigInteger.class, decoded.get(7).getClass());
                    assertEquals(U64_MAX, decoded.get(7));

                    assertEquals(Float.class, decoded.get(8).getClass());
                    assertEquals(Float.valueOf(1.5f), decoded.get(8));

                    assertEquals(Double.class, decoded.get(9).getClass());
                    assertEquals(Double.valueOf(-0.0d), decoded.get(9));
                    assertEquals(0x8000000000000000L, Double.doubleToRawLongBits(decoded.get(9).doubleValue()));
                }
            }
        }
    }

    @Test
    void preservesSignedAndUnsignedBoundaries() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxbounds", 16L)) {
                try (CompiledIndexStruct codec = dataset.compileIndexStruct(">qQ")) {
                    byte[] encoded = codec.encode(Arrays.<Number>asList(
                            Long.valueOf(Long.MIN_VALUE), U64_MAX));
                    List<Number> decoded = codec.decode(encoded);
                    assertEquals(Long.class, decoded.get(0).getClass());
                    assertEquals(Long.valueOf(Long.MIN_VALUE), decoded.get(0));
                    assertEquals(BigInteger.class, decoded.get(1).getClass());
                    assertEquals(U64_MAX, decoded.get(1));

                    // Sign boundary aliases are accepted through BigInteger too.
                    byte[] minViaLong = codec.encode(Arrays.<Number>asList(
                            Long.valueOf(Long.MIN_VALUE), BigInteger.ONE));
                    byte[] minViaBigInteger = codec.encode(Arrays.<Number>asList(
                            I64_MIN, BigInteger.ONE));
                    assertArrayEquals(minViaLong, minViaBigInteger);
                }
            }
        }
    }

    @Test
    void rejectsOutOfRangeFractionalAndUnsupportedInputs() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxreject", 8L)) {
                try (CompiledIndexStruct unsigned = dataset.compileIndexStruct("<Q");
                     CompiledIndexStruct signed = dataset.compileIndexStruct("<q");
                     CompiledIndexStruct floatField = dataset.compileIndexStruct("<f");
                     CompiledIndexStruct doubleField = dataset.compileIndexStruct("<d")) {
                    assertThrows(IllegalArgumentException.class,
                            () -> unsigned.encode(Collections.singletonList(U64_MAX_PLUS_ONE)));
                    assertThrows(IllegalArgumentException.class,
                            () -> signed.encode(Collections.singletonList(I64_MIN_MINUS_ONE)));
                    assertThrows(IllegalArgumentException.class,
                            () -> unsigned.encode(Collections.singletonList(new BigDecimal("1"))));
                    assertThrows(IllegalArgumentException.class,
                            () -> unsigned.encode(Arrays.asList((Number) null)));
                    assertThrows(IllegalArgumentException.class,
                            () -> unsigned.encode(null));

                    @SuppressWarnings("rawtypes")
                    List rawValues = new ArrayList();
                    rawValues.add("42");
                    assertThrows(IllegalArgumentException.class,
                            () -> unsigned.encode(rawValues));
                    rawValues.clear();
                    rawValues.add(Boolean.TRUE);
                    assertThrows(IllegalArgumentException.class,
                            () -> unsigned.encode(rawValues));

                    // No implicit integer <-> float conversion.
                    assertThrows(InvalidDataException.class,
                            () -> signed.encode(Collections.singletonList(Double.valueOf(3.0d))));
                    assertThrows(InvalidDataException.class,
                            () -> signed.encode(Collections.singletonList(Double.valueOf(3.5d))));
                    assertThrows(InvalidDataException.class,
                            () -> floatField.encode(Collections.singletonList(Integer.valueOf(3))));

                    // Cross-width float narrowing must be exact.
                    assertThrows(InvalidDataException.class,
                            () -> floatField.encode(Collections.singletonList(Double.valueOf(0.1d))));
                    List<Number> exact = floatField.decode(
                            floatField.encode(Collections.singletonList(Double.valueOf(1.5d))));
                    assertEquals(Float.class, exact.get(0).getClass());
                    assertEquals(Float.valueOf(1.5f), exact.get(0));

                    byte[] negativeZero = doubleField.encode(
                            Collections.singletonList(Double.valueOf(-0.0d)));
                    assertEquals(0x8000000000000000L,
                            Double.doubleToRawLongBits(doubleField.decode(negativeZero).get(0).doubleValue()));
                }
            }
        }
    }

    @Test
    void rejectsWrongCountsAndBufferLengths() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxlens", 10L)) {
                try (CompiledIndexStruct codec = dataset.compileIndexStruct(">HBI")) {
                    assertThrows(InvalidDataException.class,
                            () -> codec.encode(Arrays.<Number>asList(42, 7)));
                    assertThrows(InvalidDataException.class,
                            () -> codec.encode(Arrays.<Number>asList(42, 7, 1000, 9)));
                    assertThrows(InvalidDataException.class,
                            () -> codec.decode(bytes(0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00)));
                    assertThrows(InvalidDataException.class,
                            () -> codec.decode(bytes(0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00, 0x00)));
                }
            }
        }
    }

    @Test
    void rejectsUnsupportedAndMalformedFormats() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxformat", 10L)) {
                assertThrows(IllegalArgumentException.class, () -> dataset.compileIndexStruct(null));
                assertThrows(InvalidDataException.class, () -> dataset.compileIndexStruct("T0"));
                assertThrows(InvalidDataException.class, () -> dataset.compileIndexStruct("HT100"));
                assertThrows(InvalidDataException.class, () -> dataset.compileIndexStruct(">"));
                assertThrows(InvalidDataException.class,
                        () -> dataset.compileIndexStruct(">HHHHHH")); // 12 bytes > width 10
            }
        }
    }

    @Test
    void handlesEmptyLayoutAndZeroWidthDatasets() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset zeroWidth = openDataset(store, "idxzero", 0L)) {
                try (CompiledIndexStruct codec = zeroWidth.compileIndexStruct("")) {
                    assertArrayEquals(new byte[0], codec.encode(Collections.<Number>emptyList()));
                    assertEquals(Collections.emptyList(), codec.decode(new byte[0]));
                }
            }
            try (Dataset padded = openDataset(store, "idxempty", 3L)) {
                try (CompiledIndexStruct empty = padded.compileIndexStruct("");
                     CompiledIndexStruct shortLayout = padded.compileIndexStruct("H")) {
                    assertArrayEquals(bytes(0, 0, 0), empty.encode(Collections.<Number>emptyList()));
                    assertEquals(Collections.emptyList(), empty.decode(bytes(5, 6, 7)));
                    assertArrayEquals(bytes(0, 7, 0), shortLayout.encode(Collections.<Number>singletonList(7)));
                    List<Number> decoded = shortLayout.decode(bytes(0, 7, 9));
                    assertEquals(Integer.class, decoded.get(0).getClass());
                    assertEquals(Integer.valueOf(7), decoded.get(0));
                }
            }
        }
    }

    @Test
    void codecIsDetachedFromDatasetAndRejectsUseAfterClose() {
        Store store = Store.open(tempDir.toString());
        Dataset dataset = openDataset(store, "idxdetached", 10L);
        CompiledIndexStruct codec = dataset.compileIndexStruct(">HBI");

        dataset.close();
        store.close();

        byte[] encoded = codec.encode(Arrays.<Number>asList(42, 7, 1000));
        assertArrayEquals(bytes(0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00), encoded);
        List<Number> decoded = codec.decode(encoded);
        assertEquals(Integer.valueOf(42), decoded.get(0));

        codec.close();
        assertThrows(IllegalStateException.class,
                () -> codec.encode(Arrays.<Number>asList(42, 7, 1000)));
        assertThrows(IllegalStateException.class, () -> codec.decode(encoded));
        // close() is idempotent.
        codec.close();
    }

    @Test
    void codecSurvivesRepeatedReuseBeforeClose() {
        try (Store store = Store.open(tempDir.toString())) {
            try (Dataset dataset = openDataset(store, "idxreuse", 7L)) {
                try (CompiledIndexStruct codec = dataset.compileIndexStruct(">HBI")) {
                    List<byte[]> encoded = new ArrayList<>();
                    for (int i = 0; i < 16; i++) {
                        encoded.add(codec.encode(Arrays.<Number>asList(i, i % 256, i * 1000)));
                    }
                    for (int i = 0; i < encoded.size(); i++) {
                        List<Number> decoded = codec.decode(encoded.get(i));
                        assertEquals(Integer.valueOf(i), decoded.get(0));
                        assertEquals(Short.valueOf((short) (i % 256)), decoded.get(1));
                        assertEquals(Long.valueOf(i * 1000L), decoded.get(2));
                    }
                }
            }
        }
    }
}