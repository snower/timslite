/*
 * Real linked C smoke test for dataset dictionaries.
 *
 * Build the cdylib with `cargo build --manifest-path wrapper/cffi/Cargo.toml`:
 *
 *   cc -I wrapper/cffi/include wrapper/cffi/tests/dictionary_smoke.c \
 *      -L wrapper/cffi/target/debug -ltimslitecffi -o /tmp/tmsl_dictionary_smoke
 *   DYLD_LIBRARY_PATH=wrapper/cffi/target/debug /tmp/tmsl_dictionary_smoke
 *
 * Exits 0 on success, nonzero with a message on the first failed assertion.
 */

#include "timslite.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static char err[512];

static void fail(const char* what) {
    fprintf(stderr, "FAIL: %s: %s\n", what, err);
    exit(1);
}

static void check(int ok, const char* what) {
    if (!ok) {
        fail(what);
    }
}

static int key_equals(const TmslDictionaryKey* entry, const unsigned char* key, size_t key_len) {
    return entry->key_len == key_len && (key_len == 0 || memcmp(entry->key, key, key_len) == 0);
}

static void* create_dataset(void* store, const char* name) {
    return tmsl_dataset_create(store, name, "temperature", 64 * 1024 * 1024, 4 * 1024 * 1024, 6,
                               0, 0, err, sizeof err);
}

int main(void) {
    static const unsigned char north[] = "Beijing North";
    static const unsigned char guangzhou[] = "\xe5\xb9\xbf\xe5\xb7\x9e\xe5\x8d\x97\xe7\xab\x99";
    static const unsigned char embedded[] = {'b', 'y', 't', 'e', '\0', 'z', 'e', 'r', 'o'};

    char dir_template[] = "/tmp/tmsl_dictionary_smoke_XXXXXX";
    char* dir = mkdtemp(dir_template);
    check(dir != NULL, "mkdtemp");

    /* Writable phase: assign, list, and persist. */
    void* store = tmsl_store_open(dir, err, sizeof err);
    check(store != NULL, "tmsl_store_open");

    void* dataset = create_dataset(store, "smoke");
    check(dataset != NULL, "tmsl_dataset_create");

    void* dict = tmsl_dataset_dictionary_open(dataset, "station", err, sizeof err);
    check(dict != NULL, "tmsl_dataset_dictionary_open");

    uint32_t id = 0;
    check(tmsl_dataset_dictionary_key_identifier(dict, north, sizeof north - 1, &id, err,
                                                 sizeof err) == 0,
          "assign north");
    check(id == 1, "north id");
    check(tmsl_dataset_dictionary_key_identifier(dict, guangzhou, sizeof guangzhou - 1, &id, err,
                                                 sizeof err) == 0,
          "assign guangzhou");
    check(id == 2, "guangzhou id");
    check(tmsl_dataset_dictionary_key_identifier(dict, embedded, sizeof embedded, &id, err,
                                                 sizeof err) == 0,
          "assign embedded NUL");
    check(id == 3, "embedded id");

    /* Embedded NUL lookup must use the length, not the terminator. */
    check(tmsl_dataset_dictionary_key_identifier(dict, embedded, sizeof embedded, &id, err,
                                                 sizeof err) == 0 &&
              id == 3,
          "repeated embedded NUL lookup");

    TmslDictionaryKey* keys = NULL;
    size_t count = 0;
    check(tmsl_dataset_dictionary_list_keys(dict, &keys, &count, err, sizeof err) == 0,
          "list keys");
    check(count == 3, "list count");
    check(keys[0].identifier == 1 && key_equals(&keys[0], north, sizeof north - 1), "list key 1");
    check(keys[1].identifier == 2 && key_equals(&keys[1], guangzhou, sizeof guangzhou - 1),
          "list key 2");
    check(keys[2].identifier == 3 && key_equals(&keys[2], embedded, sizeof embedded),
          "list key 3");
    tmsl_dataset_dictionary_keys_free(keys, count);

    /* Invalid keys are rejected by the shared Rust validation. */
    check(tmsl_dataset_dictionary_key_identifier(dict, (const unsigned char*)"a,b", 3, &id, err,
                                                 sizeof err) == -1,
          "comma key rejected");
    check(tmsl_dataset_dictionary_key_identifier(dict, (const unsigned char*)"", 0, &id, err,
                                                 sizeof err) == -1,
          "empty key rejected");

    /* Releasing the dictionary handle leaves the dataset usable. */
    check(tmsl_dataset_dictionary_close(dict, err, sizeof err) == 0, "close dict handle");
    check(tmsl_dataset_write(dataset, 1, (const unsigned char*)"x", 1, err, sizeof err) == 0,
          "dataset write after dict close");

    check(tmsl_dataset_close(dataset, err, sizeof err) == 0, "close dataset");
    check(tmsl_store_close(store, err, sizeof err) == 0, "close store");

    /* Read-only phase: reopen and verify the persisted snapshot. */
    TmslStoreConfigFFI config;
    check(tmsl_store_config_default(&config, err, sizeof err) == 0, "store config default");
    config.read_only_mode = TMSL_STORE_READ_ONLY_TRUE;

    void* ro_store = tmsl_store_open_with_config(dir, &config, err, sizeof err);
    check(ro_store != NULL, "open read-only store");
    void* ro_dataset = tmsl_dataset_open(ro_store, "smoke", "temperature", err, sizeof err);
    check(ro_dataset != NULL, "open read-only dataset");
    void* ro_dict = tmsl_dataset_dictionary_open(ro_dataset, "station", err, sizeof err);
    check(ro_dict != NULL, "open read-only dictionary");

    keys = NULL;
    count = 0;
    check(tmsl_dataset_dictionary_list_keys(ro_dict, &keys, &count, err, sizeof err) == 0,
          "read-only list");
    check(count == 3, "read-only list count");
    check(keys[0].identifier == 1 && key_equals(&keys[0], north, sizeof north - 1),
          "read-only key 1");
    check(keys[2].identifier == 3 && key_equals(&keys[2], embedded, sizeof embedded),
          "read-only embedded key");
    tmsl_dataset_dictionary_keys_free(keys, count);

    check(tmsl_dataset_dictionary_key_identifier(ro_dict, north, sizeof north - 1, &id, err,
                                                 sizeof err) == 0 &&
              id == 1,
          "read-only known key");
    check(tmsl_dataset_dictionary_key_identifier(ro_dict, (const unsigned char*)"east", 4, &id,
                                                 err, sizeof err) == -1,
          "read-only unknown key rejected");

    /* A missing dictionary is reported and not created. */
    check(tmsl_dataset_dictionary_open(ro_dataset, "missing", err, sizeof err) == NULL,
          "missing dictionary rejected");
    {
        char missing_path[512];
        snprintf(missing_path, sizeof missing_path, "%s/smoke/temperature/dictionary/missing",
                 dir);
        check(access(missing_path, F_OK) != 0, "missing dictionary must not be created");
    }

    /* The handle survives dataset close but fails every operation. */
    check(tmsl_dataset_close(ro_dataset, err, sizeof err) == 0, "close read-only dataset");
    check(tmsl_dataset_dictionary_key_identifier(ro_dict, north, sizeof north - 1, &id, err,
                                                 sizeof err) == -1,
          "closed dataset rejects dictionary op");
    check(tmsl_dataset_dictionary_close(ro_dict, err, sizeof err) == 0,
          "close read-only dictionary handle");
    check(tmsl_store_close(ro_store, err, sizeof err) == 0, "close read-only store");

    printf("PASS: linked C dictionary smoke\n");
    return 0;
}