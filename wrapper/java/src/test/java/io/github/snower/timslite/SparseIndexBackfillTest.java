package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.snower.timslite.errors.InvalidDataException;
import io.github.snower.timslite.uniffi.CreateDatasetOptions;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SparseIndexBackfillTest {

    @TempDir
    Path tempDir;

    private Store openStore() {
        return Store.open(tempDir.toString(), StoreConfigBuilder.builder()
                .enableBackgroundThread(false)
                .enableJournal(false)
                .build());
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static long[] timestamps(List<Record> records) {
        long[] result = new long[records.size()];
        for (int i = 0; i < records.size(); i++) {
            result[i] = records.get(i).getTimestamp();
        }
        return result;
    }

    private static long[] lengthTimestamps(List<LengthEntry> entries) {
        long[] result = new long[entries.size()];
        for (int i = 0; i < entries.size(); i++) {
            result[i] = entries.get(i).getTimestamp();
        }
        return result;
    }

    private static int[] lengths(List<LengthEntry> entries) {
        int[] result = new int[entries.size()];
        for (int i = 0; i < entries.size(); i++) {
            result[i] = entries.get(i).getLength();
        }
        return result;
    }

    @Test
    void defaultReserveBackfillsAndQueriesOrderedDataAndLengths() {
        Store store = openStore();
        try {
            store.createDataset("sparse_default", "data", CreateDatasetOptionsBuilder.builder()
                    .config(DatasetConfigBuilder.builder()
                            .indexContinuous((byte) 0)
                            .build())
                    .build());
            Dataset dataset = store.openDataset("sparse_default", "data");
            try {
                dataset.write(100L, bytes("first"));
                dataset.write(120L, bytes("latest"));

                QueryIterator forward = dataset.queryIter(0L, 200L);
                QueryLengthIterator forwardLengths = dataset.queryLengthIter(0L, 200L);
                try {
                    assertEquals(100L, forward.next().getTimestamp());
                    assertEquals(100L, forwardLengths.next().getTimestamp());

                    // Inserting before and between existing records must be
                    // visible to cursors that were already advancing.
                    dataset.write(85L, bytes("before"));
                    dataset.write(70L, bytes("earlier"));
                    dataset.write(110L, bytes("between"));

                    assertEquals(110L, forward.next().getTimestamp());
                    assertEquals(120L, forward.next().getTimestamp());
                    assertFalse(forward.hasNext());

                    assertEquals(110L, forwardLengths.next().getTimestamp());
                    assertEquals(120L, forwardLengths.next().getTimestamp());
                    assertFalse(forwardLengths.hasNext());
                } finally {
                    forward.close();
                    forwardLengths.close();
                }

                assertArrayEquals(new long[]{70L, 85L, 100L, 110L, 120L},
                        timestamps(dataset.query(0L, 200L)));
                assertArrayEquals(new long[]{70L, 85L, 100L, 110L, 120L},
                        lengthTimestamps(dataset.queryLength(0L, 200L)));
                assertArrayEquals(new int[]{7, 6, 5, 7, 6},
                        lengths(dataset.queryLength(0L, 200L)));

                // Backfilled timestamps are not the latest tail and cannot be
                // appended to.
                assertThrows(io.github.snower.timslite.errors.TmslException.class,
                        () -> dataset.append(110L, bytes("not-tail")));
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void explicitZeroReserveBackfillsAndSurvivesReopen() {
        Store store = openStore();
        try {
            store.createDataset("sparse_zero", "data", CreateDatasetOptionsBuilder.builder()
                    .config(DatasetConfigBuilder.builder()
                            .indexContinuous((byte) 0)
                            .indexReservedSize(0L)
                            .build())
                    .build());

            byte[] between = bytes("between");
            Dataset dataset = store.openDataset("sparse_zero", "data");
            try {
                for (long ts : new long[]{100L, 120L, 140L}) {
                    dataset.write(ts, bytes("seed"));
                }
                dataset.write(110L, between);
                dataset.write(70L, bytes("earlier"));

                assertArrayEquals(new long[]{70L, 100L, 110L, 120L, 140L},
                        timestamps(dataset.query(0L, 200L)));
                assertArrayEquals(new long[]{70L, 100L, 110L, 120L, 140L},
                        lengthTimestamps(dataset.queryLength(0L, 200L)));

                Record record = dataset.read(110L);
                assertNotNull(record);
                assertArrayEquals(between, record.getData());
                assertEquals(between.length, dataset.readLength(110L).intValue());

                dataset.flush();
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }

        Store reopened = openStore();
        try {
            Dataset dataset = reopened.openDataset("sparse_zero", "data");
            try {
                assertArrayEquals(new long[]{70L, 100L, 110L, 120L, 140L},
                        timestamps(dataset.query(0L, 200L)));
                assertArrayEquals(new long[]{70L, 100L, 110L, 120L, 140L},
                        lengthTimestamps(dataset.queryLength(0L, 200L)));
            } finally {
                dataset.close();
            }
        } finally {
            reopened.close();
        }
    }

    @Test
    void continuousIndexRejectsNonzeroReserve() {
        Store store = openStore();
        try {
            CreateDatasetOptions options = CreateDatasetOptionsBuilder.builder()
                    .config(DatasetConfigBuilder.builder()
                            .indexContinuous((byte) 1)
                            .indexReservedSize(1024L)
                            .build())
                    .build();

            assertThrows(InvalidDataException.class,
                    () -> store.createDataset("continuous_bad", "data", options));
        } finally {
            store.close();
        }
    }

    @Test
    void continuousIndexAllowsExplicitZeroReserve() {
        Store store = openStore();
        try {
            store.createDataset("continuous_zero", "data", CreateDatasetOptionsBuilder.builder()
                    .config(DatasetConfigBuilder.builder()
                            .indexContinuous((byte) 1)
                            .indexReservedSize(0L)
                            .build())
                    .build());

            Dataset dataset = store.openDataset("continuous_zero", "data");
            try {
                dataset.write(100L, bytes("a"));
                dataset.write(200L, bytes("b"));
                assertArrayEquals(new long[]{100L, 200L}, timestamps(dataset.query(0L, 300L)));
                assertTrue(dataset.readExist(200L));
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }
}