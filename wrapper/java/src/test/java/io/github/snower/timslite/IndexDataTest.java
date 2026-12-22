package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;

import io.github.snower.timslite.errors.InvalidDataException;
import io.github.snower.timslite.errors.NotFoundException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IndexDataTest {

    @TempDir
    Path tempDir;

    private Dataset openIndexedDataset(Store store, String name, String type) {
        return openIndexedDataset(store, name, type, 3L);
    }

    private Dataset openIndexedDataset(Store store, String name, String type, long indexDataSize) {
        store.createDataset(name, type, CreateDatasetOptionsBuilder.builder()
                .config(DatasetConfigBuilder.builder()
                        .indexDataSize(indexDataSize)
                        .build())
                .build());
        return store.openDataset(name, type);
    }

    @Test
    void writeAppendAndReadRoundtrip() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openIndexedDataset(store, "idxds", "metrics");
            try {
                dataset.writeWithIndexData(100L, new byte[]{'a'},
                        new byte[]{1, 2, 3});
                dataset.appendWithIndexData(100L, new byte[]{'b'},
                        new byte[]{4, 5, 6});

                RecordWithIndexData read = dataset.readWithIndexData(100L);
                assertNotNull(read);
                assertEquals(100L, read.getTimestamp());
                assertArrayEquals(new byte[]{'a', 'b'}, read.getData());
                assertArrayEquals(new byte[]{4, 5, 6}, read.getIndexData());

                RecordWithIndexData latest = dataset.readLatestWithIndexData();
                assertNotNull(latest);
                assertEquals(100L, latest.getTimestamp());
                assertArrayEquals(new byte[]{'a', 'b'}, latest.getData());
                assertArrayEquals(new byte[]{4, 5, 6}, latest.getIndexData());
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void missingReadsReturnNull() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openIndexedDataset(store, "idxmissing", "metrics");
            try {
                assertNull(dataset.readWithIndexData(999L));

                dataset.writeWithIndexData(100L, new byte[]{1}, new byte[]{7, 8, 9});
                dataset.delete(100L);
                assertNull(dataset.readWithIndexData(100L));
                assertNull(dataset.readLatestWithIndexData());
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void invalidIndexDataLengthDoesNotMutate() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openIndexedDataset(store, "idxinvalid", "metrics");
            try {
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeWithIndexData(200L, new byte[]{1}, new byte[]{9}));
                assertNull(dataset.read(200L));

                dataset.writeWithIndexData(100L, new byte[]{1}, new byte[]{1, 2, 3});
                assertThrows(InvalidDataException.class,
                        () -> dataset.appendWithIndexData(100L, new byte[]{2}, new byte[]{9}));

                RecordWithIndexData unchanged = dataset.readWithIndexData(100L);
                assertNotNull(unchanged);
                assertArrayEquals(new byte[]{1}, unchanged.getData());
                assertArrayEquals(new byte[]{1, 2, 3}, unchanged.getIndexData());
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void writeNowAndAppendNowWithIndexData() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openIndexedDataset(store, "idxnow", "metrics");
            try {
                long before = System.currentTimeMillis() / 1000;
                dataset.writeNowWithIndexData(new byte[]{1, 2}, new byte[]{1, 2, 3});
                long after = System.currentTimeMillis() / 1000;

                RecordWithIndexData written = dataset.readLatestWithIndexData();
                assertNotNull(written);
                assertTrue(written.getTimestamp() >= before && written.getTimestamp() <= after);
                assertArrayEquals(new byte[]{1, 2}, written.getData());
                assertArrayEquals(new byte[]{1, 2, 3}, written.getIndexData());

                dataset.appendNowWithIndexData(new byte[]{3}, new byte[]{4, 5, 6});

                RecordWithIndexData appended = dataset.readLatestWithIndexData();
                assertNotNull(appended);
                // Same wall-clock second appends to the existing tail record;
                // a later second starts a new record with only the new payload.
                if (appended.getTimestamp() == written.getTimestamp()) {
                    assertArrayEquals(new byte[]{1, 2, 3}, appended.getData());
                } else {
                    assertArrayEquals(new byte[]{3}, appended.getData());
                }
                assertArrayEquals(new byte[]{4, 5, 6}, appended.getIndexData());
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void readIndexDataAndPatchSubrange() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openIndexedDataset(store, "idxio", "metrics", 4L);
            try {
                dataset.writeWithIndexData(100L, new byte[]{'b', 'o', 'd', 'y'},
                        new byte[]{1, 2, 3, 4});

                IndexDataRecord exact = dataset.readIndexData(100L);
                assertNotNull(exact);
                assertEquals(100L, exact.getTimestamp());
                assertArrayEquals(new byte[]{1, 2, 3, 4}, exact.getIndexData());

                IndexDataRecord latest = dataset.readLatestIndexData();
                assertNotNull(latest);
                assertEquals(100L, latest.getTimestamp());
                assertArrayEquals(new byte[]{1, 2, 3, 4}, latest.getIndexData());

                dataset.writeIndexData(100L, 1, new byte[]{9, 8});

                assertArrayEquals(new byte[]{1, 9, 8, 4},
                        dataset.readIndexData(100L).getIndexData());
                assertArrayEquals(new byte[]{1, 9, 8, 4},
                        dataset.readLatestIndexData().getIndexData());
                Record body = dataset.read(100L);
                assertNotNull(body);
                assertArrayEquals(new byte[]{'b', 'o', 'd', 'y'}, body.getData());

                // Empty patches are validated no-ops.
                dataset.writeIndexData(100L, 2, new byte[0]);
                assertArrayEquals(new byte[]{1, 9, 8, 4},
                        dataset.readIndexData(100L).getIndexData());

                assertNull(dataset.readIndexData(999L));
                assertThrows(NotFoundException.class,
                        () -> dataset.writeIndexData(999L, 0, new byte[]{1}));
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeIndexData(100L, -1, new byte[]{9}));
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeIndexData(100L, 3, new byte[]{9, 8}));
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeIndexData(100L, 4, new byte[]{9}));
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeIndexData(100L, Integer.MAX_VALUE, new byte[]{9}));
                assertArrayEquals(new byte[]{1, 9, 8, 4},
                        dataset.readIndexData(100L).getIndexData());
                assertArrayEquals(new byte[]{'b', 'o', 'd', 'y'}, dataset.read(100L).getData());

                dataset.delete(100L);
                assertNull(dataset.readIndexData(100L));
                assertNull(dataset.readLatestIndexData());
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }

    @Test
    void zeroWidthIndexDataReadsAndPatchValidation() {
        Store store = Store.open(tempDir.toString());
        try {
            Dataset dataset = openIndexedDataset(store, "idxzero", "metrics", 0L);
            try {
                assertNull(dataset.readIndexData(7L));
                assertNull(dataset.readLatestIndexData());

                dataset.write(7L, new byte[]{5, 6});

                IndexDataRecord exact = dataset.readIndexData(7L);
                assertNotNull(exact);
                assertEquals(7L, exact.getTimestamp());
                assertArrayEquals(new byte[0], exact.getIndexData());

                IndexDataRecord latest = dataset.readLatestIndexData();
                assertNotNull(latest);
                assertEquals(7L, latest.getTimestamp());
                assertArrayEquals(new byte[0], latest.getIndexData());

                dataset.writeIndexData(7L, 0, new byte[0]);
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeIndexData(7L, 1, new byte[0]));
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeIndexData(7L, -1, new byte[0]));
                assertThrows(InvalidDataException.class,
                        () -> dataset.writeIndexData(7L, 0, new byte[]{1}));
                assertArrayEquals(new byte[]{5, 6}, dataset.read(7L).getData());
            } finally {
                dataset.close();
            }
        } finally {
            store.close();
        }
    }
}