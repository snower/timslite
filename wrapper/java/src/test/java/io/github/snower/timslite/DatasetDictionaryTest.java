package io.github.snower.timslite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.snower.timslite.errors.InvalidDataException;
import io.github.snower.timslite.errors.NotFoundException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DatasetDictionaryTest {

    @TempDir
    Path tempDir;

    private Store openStore() {
        return Store.open(tempDir.toString(),
                StoreConfigBuilder.builder()
                        .enableBackgroundThread(false)
                        .build());
    }

    private void createDataset(Store store) {
        store.createDataset("metrics", "raw",
                CreateDatasetOptionsBuilder.builder().build());
    }

    @Test
    void assignsStableIdsAndListsByNumericId() {
        try (Store store = openStore()) {
            createDataset(store);
            try (Dataset dataset = store.openDataset("metrics", "raw");
                 DatasetDictionary dictionary = dataset.openDictionary("station")) {
                assertEquals(1L, dictionary.keyIdentifier("zeta"));
                assertEquals(2L, dictionary.keyIdentifier("alpha"));
                assertEquals(3L, dictionary.keyIdentifier("mike"));

                // Existing keys never allocate a new ID.
                assertEquals(1L, dictionary.keyIdentifier("zeta"));

                // Ordered by numeric ID, not lexicographically.
                assertEquals(Arrays.asList("zeta", "alpha", "mike"),
                        dictionary.listKeys());
                assertFalse(dictionary.isClosed());
            }
        }
    }

    @Test
    void persistsIdsAndPreservesKeysAcrossReopen() {
        List<String> keys = Arrays.asList("北京北站", "Shanghai West", "a\u0000b");

        try (Store store = openStore()) {
            createDataset(store);
            try (Dataset dataset = store.openDataset("metrics", "raw");
                 DatasetDictionary dictionary = dataset.openDictionary("station")) {
                for (int i = 0; i < keys.size(); i++) {
                    assertEquals((long) (i + 1), dictionary.keyIdentifier(keys.get(i)));
                }
                assertEquals(keys, dictionary.listKeys());
                dataset.flush();
            }
        }

        try (Store store = openStore()) {
            try (Dataset dataset = store.openDataset("metrics", "raw");
                 DatasetDictionary dictionary = dataset.openDictionary("station")) {
                assertEquals(keys, dictionary.listKeys());
                for (int i = 0; i < keys.size(); i++) {
                    assertEquals((long) (i + 1), dictionary.keyIdentifier(keys.get(i)));
                }
            }
        }
    }

    @Test
    void readOnlyResolvesKnownKeysWithoutAllocating() {
        try (Store store = openStore()) {
            createDataset(store);
            try (Dataset dataset = store.openDataset("metrics", "raw");
                 DatasetDictionary dictionary = dataset.openDictionary("station")) {
                assertEquals(1L, dictionary.keyIdentifier("north"));
                assertEquals(2L, dictionary.keyIdentifier("south"));
            }
        }

        Store readOnly = Store.open(tempDir.toString(),
                StoreConfigBuilder.builder()
                        .enableBackgroundThread(false)
                        .readOnly(true)
                        .build());
        try (Dataset dataset = readOnly.openDataset("metrics", "raw");
             DatasetDictionary dictionary = dataset.openDictionary("station")) {
            assertEquals(1L, dictionary.keyIdentifier("north"));
            assertEquals(Arrays.asList("north", "south"), dictionary.listKeys());

            assertThrows(NotFoundException.class, () -> dictionary.keyIdentifier("east"));
            assertEquals(Arrays.asList("north", "south"), dictionary.listKeys());

            assertThrows(NotFoundException.class, () -> dataset.openDictionary("absent"));
            assertFalse(Files.exists(
                    tempDir.resolve("metrics").resolve("raw").resolve("dictionary").resolve("absent")));
        } finally {
            readOnly.close();
        }
    }

    @Test
    void closingDictionaryReleasesHandle() {
        try (Store store = openStore()) {
            createDataset(store);
            try (Dataset dataset = store.openDataset("metrics", "raw")) {
                DatasetDictionary dictionary = dataset.openDictionary("station");
                assertEquals(1L, dictionary.keyIdentifier("north"));

                dictionary.close();
                dictionary.close();
                assertTrue(dictionary.isClosed());
                assertThrows(IllegalStateException.class,
                        () -> dictionary.keyIdentifier("north"));
                assertThrows(IllegalStateException.class, dictionary::listKeys);
            }
        }
    }

    @Test
    void closingDatasetInvalidatesHeldDictionary() {
        try (Store store = openStore()) {
            createDataset(store);
            Dataset dataset = store.openDataset("metrics", "raw");
            DatasetDictionary dictionary = dataset.openDictionary("station");
            assertEquals(1L, dictionary.keyIdentifier("north"));

            dataset.close();

            assertThrows(IllegalStateException.class,
                    () -> dictionary.keyIdentifier("north"));
            assertThrows(IllegalStateException.class, dictionary::listKeys);
            dictionary.close();
        }
    }

    @Test
    void closingStoreInvalidatesHeldDictionary() {
        Store store = openStore();
        createDataset(store);
        Dataset dataset = store.openDataset("metrics", "raw");
        DatasetDictionary dictionary = dataset.openDictionary("station");
        assertEquals(1L, dictionary.keyIdentifier("north"));

        store.close();

        assertThrows(InvalidDataException.class,
                () -> dictionary.keyIdentifier("north"));
        assertThrows(InvalidDataException.class, dictionary::listKeys);
        dictionary.close();
    }

    @Test
    void rejectsInvalidDictionaryNamesAndKeys() {
        try (Store store = openStore()) {
            createDataset(store);
            try (Dataset dataset = store.openDataset("metrics", "raw")) {
                assertThrows(InvalidDataException.class,
                        () -> dataset.openDictionary("bad/name"));
                assertThrows(InvalidDataException.class,
                        () -> dataset.openDictionary("bad name"));
                assertThrows(InvalidDataException.class,
                        () -> dataset.openDictionary(""));

                try (DatasetDictionary dictionary = dataset.openDictionary("station")) {
                    assertThrows(InvalidDataException.class,
                            () -> dictionary.keyIdentifier(""));
                    assertThrows(InvalidDataException.class,
                            () -> dictionary.keyIdentifier("a,b"));
                    assertThrows(InvalidDataException.class,
                            () -> dictionary.keyIdentifier("line\nbreak"));
                    assertEquals(Collections.emptyList(), dictionary.listKeys());
                }
            }
        }
    }
}