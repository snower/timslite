/*
 * Real linked C smoke test for compiled index filters.
 *
 * Build the cdylib with `cargo build --manifest-path wrapper/cffi/Cargo.toml`:
 *
 *   cc -I wrapper/cffi/include wrapper/cffi/tests/index_filter_smoke.c \
 *      -L wrapper/cffi/target/debug -ltimslitecffi -o /tmp/tmsl_index_filter_smoke
 *   DYLD_LIBRARY_PATH=wrapper/cffi/target/debug /tmp/tmsl_index_filter_smoke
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

int main(void) {
    char dir_template[] = "/tmp/tmsl_index_filter_smoke_XXXXXX";
    char* dir = mkdtemp(dir_template);
    check(dir != NULL, "mkdtemp");

    void* store = tmsl_store_open(dir, err, sizeof err);
    check(store != NULL, "tmsl_store_open");

    TmslDatasetConfigFFI config;
    memset(&config, 0, sizeof config);
    config.version = TMSL_DATASET_CONFIG_FFI_VERSION;
    config.data_segment_size = 1024 * 1024;
    config.index_segment_size = 256 * 1024;
    config.initial_data_segment_size = 1024 * 1024;
    config.initial_index_segment_size = 256 * 1024;
    config.compress_level = 6;
    config.compress_type = 0;
    config.index_continuous = 0;
    config.enable_journal = 0;
    config.index_data_size = 8;

    void* dataset =
        tmsl_dataset_create_with_config(store, "smoke", "kind", &config, err, sizeof err);
    check(dataset != NULL, "tmsl_dataset_create_with_config");

    unsigned char max_index[8];
    memset(max_index, 0xff, sizeof max_index);
    unsigned char one_index[8];
    memset(one_index, 0, sizeof one_index);
    one_index[0] = 1;

    check(tmsl_dataset_write_with_index_data(dataset, 100, (const unsigned char*)"a", 1,
                                             max_index, sizeof max_index, err, sizeof err) == 0,
          "write ts 100");
    check(tmsl_dataset_write_with_index_data(dataset, 101, (const unsigned char*)"bb", 2,
                                             one_index, sizeof one_index, err, sizeof err) == 0,
          "write ts 101");

    const char* json = "{\"<Q0\":18446744073709551615}";
    void* filter = tmsl_dataset_compile_index_filter(dataset, json, strlen(json), err, sizeof err);
    check(filter != NULL, "tmsl_dataset_compile_index_filter");

    /* Filtered point reads: matched value, miss without output mutation. */
    int64_t point_ts = -7;
    unsigned char* point_data = NULL;
    size_t point_len = 99;
    check(tmsl_dataset_read_with_index_filter(dataset, 100, filter, &point_ts, &point_data,
                                              &point_len, err, sizeof err) == 0,
          "tmsl_dataset_read_with_index_filter hit");
    check(point_ts == 100 && point_len == 1 && point_data[0] == 'a', "filtered read value");
    tmsl_data_free(point_data);

    point_ts = -7;
    point_data = NULL;
    point_len = 99;
    check(tmsl_dataset_read_with_index_filter(dataset, 101, filter, &point_ts, &point_data,
                                              &point_len, err, sizeof err) == 1,
          "tmsl_dataset_read_with_index_filter miss");
    check(point_ts == -7 && point_data == NULL && point_len == 99, "filtered read miss outputs");

    /* Latest only checks the latest written timestamp (101, non-matching). */
    point_ts = -7;
    point_data = NULL;
    point_len = 99;
    check(tmsl_dataset_read_latest_with_index_filter(dataset, filter, &point_ts, &point_data,
                                                     &point_len, err, sizeof err) == 1,
          "tmsl_dataset_read_latest_with_index_filter no fallback");
    check(point_ts == -7 && point_data == NULL && point_len == 99,
          "filtered latest miss outputs");

    /* On a hit, a missing data output must not publish the timestamp or data. */
    point_ts = -7;
    point_len = 99;
    check(tmsl_dataset_read_with_index_filter(dataset, 100, filter, &point_ts, NULL, &point_len,
                                              err, sizeof err) == -1,
          "filtered read null data rejected");
    check(point_ts == -7 && point_len == 99, "filtered read null data preserves outputs");

    point_ts = -7;
    point_data = NULL;
    point_len = 99;
    check(tmsl_dataset_read_with_index_filter(dataset, 100, filter, &point_ts, &point_data, NULL,
                                              err, sizeof err) == -1,
          "filtered read null length rejected");
    check(point_ts == -7 && point_data == NULL, "filtered read null length preserves outputs");

    check(tmsl_dataset_read_exist_with_index_filter(dataset, 100, filter, err, sizeof err) == 1,
          "filtered exist hit");
    check(tmsl_dataset_read_exist_with_index_filter(dataset, 101, filter, err, sizeof err) == 0,
          "filtered exist mismatch");
    check(tmsl_dataset_read_exist_with_index_filter(dataset, 102, filter, err, sizeof err) == 0,
          "filtered exist absent");

    uint32_t point_data_len = 123;
    check(tmsl_dataset_read_length_with_index_filter(dataset, 100, filter, &point_data_len, err,
                                                     sizeof err) == 0,
          "filtered length hit");
    check(point_data_len == 1, "filtered length value");
    point_data_len = 123;
    check(tmsl_dataset_read_length_with_index_filter(dataset, 101, filter, &point_data_len, err,
                                                     sizeof err) == 1,
          "filtered length miss");
    check(point_data_len == 123, "filtered length miss output");

    /* Inclusive counts; zero matches and reversed ranges are not errors. */
    size_t range_count = 99;
    check(tmsl_dataset_count(dataset, 100, 101, &range_count, err, sizeof err) == 0,
          "tmsl_dataset_count");
    check(range_count == 2, "unfiltered count value");
    range_count = 99;
    check(tmsl_dataset_count_with_index_filter(dataset, 100, 101, filter, &range_count, err,
                                               sizeof err) == 0,
          "tmsl_dataset_count_with_index_filter");
    check(range_count == 1, "filtered count value");
    range_count = 99;
    check(tmsl_dataset_count_with_index_filter(dataset, 101, 101, filter, &range_count, err,
                                               sizeof err) == 0,
          "filtered zero count");
    check(range_count == 0, "filtered zero count value");
    range_count = 99;
    check(tmsl_dataset_count_with_index_filter(dataset, 101, 100, filter, &range_count, err,
                                               sizeof err) == 0,
          "filtered reversed count");
    check(range_count == 0, "filtered reversed count value");

    range_count = 77;
    check(tmsl_dataset_count(dataset, 100, 101, NULL, err, sizeof err) == -1,
          "count requires out_count");
    check(range_count == 77, "count null output untouched");

    /* Wrong-width filters are errors even when no row matches. */
    TmslDatasetConfigFFI narrow_config = config;
    narrow_config.index_data_size = 4;
    void* narrow_dataset =
        tmsl_dataset_create_with_config(store, "smoke-narrow", "kind", &narrow_config, err,
                                        sizeof err);
    check(narrow_dataset != NULL, "create narrow dataset");

    point_ts = -7;
    point_data = NULL;
    point_len = 99;
    check(tmsl_dataset_read_with_index_filter(narrow_dataset, 100, filter, &point_ts, &point_data,
                                              &point_len, err, sizeof err) == -1,
          "filtered read width mismatch");
    check(point_ts == -7 && point_data == NULL && point_len == 99,
          "filtered read width mismatch outputs");

    range_count = 55;
    check(tmsl_dataset_count_with_index_filter(narrow_dataset, 100, 101, filter, &range_count, err,
                                               sizeof err) == -1,
          "filtered count width mismatch");
    check(range_count == 55, "filtered count width mismatch output");

    check(tmsl_dataset_close(narrow_dataset, err, sizeof err) == 0, "close narrow dataset");

    unsigned char* bitmap = NULL;
    size_t bitmap_len = 0;
    check(tmsl_dataset_query_exist_with_index_filter(dataset, 100, 103, filter, &bitmap,
                                                     &bitmap_len, err, sizeof err) == 0,
          "tmsl_dataset_query_exist_with_index_filter");
    check(bitmap_len >= 1 && (bitmap[0] & 0x01) == 0x01, "bitmap bit 0");
    check((bitmap[0] & 0x02) == 0, "bitmap bit 1 must be clear");
    tmsl_data_free(bitmap);

    TmslLengthEntry* lengths = NULL;
    size_t lengths_len = 0;
    check(tmsl_dataset_query_length_with_index_filter(dataset, 100, 103, filter, &lengths,
                                                      &lengths_len, err, sizeof err) == 0,
          "tmsl_dataset_query_length_with_index_filter");
    check(lengths_len == 1, "filtered length count");
    check(lengths[0].timestamp == 100 && lengths[0].data_len == 1, "filtered length row");
    tmsl_data_free(lengths);

    void* iter = tmsl_dataset_query_with_index_filter(dataset, 100, 103, filter, err, sizeof err);
    check(iter != NULL, "tmsl_dataset_query_with_index_filter");
    void* length_iter =
        tmsl_dataset_query_length_iter_with_index_filter(dataset, 100, 103, filter, err, sizeof err);
    check(length_iter != NULL, "tmsl_dataset_query_length_iter_with_index_filter");

    /* Iterators keep their own filter reference: release the caller's copy. */
    tmsl_compiled_index_filter_free(filter);

    TmslDataEntry* entries = NULL;
    size_t count = 0;
    check(tmsl_iter_collect_all(iter, &entries, &count, err, sizeof err) == 0,
          "tmsl_iter_collect_all");
    check(count == 1, "filtered body count");
    check(entries[0].timestamp == 100, "filtered body timestamp");
    check(entries[0].data_len == 1 && entries[0].data[0] == 'a', "filtered body payload");
    tmsl_data_entry_array_free(entries, count);

    int64_t ts = 0;
    uint32_t data_len = 0;
    check(tmsl_length_iter_next(length_iter, &ts, &data_len, err, sizeof err) == 0,
          "length iter first");
    check(ts == 100 && data_len == 1, "length iter first row");
    check(tmsl_length_iter_next(length_iter, &ts, &data_len, err, sizeof err) == 1,
          "length iter exhausted");
    tmsl_length_iter_close(length_iter);

    /* Latest output-preservation on a matching record. */
    check(tmsl_dataset_write_with_index_data(dataset, 104, (const unsigned char*)"c", 1,
                                             max_index, sizeof max_index, err, sizeof err) == 0,
          "write latest matching ts 104");
    filter = tmsl_dataset_compile_index_filter(dataset, json, strlen(json), err, sizeof err);
    check(filter != NULL, "recompile filter");

    point_ts = -7;
    point_len = 99;
    check(tmsl_dataset_read_latest_with_index_filter(dataset, filter, &point_ts, NULL, &point_len,
                                                     err, sizeof err) == -1,
          "filtered latest null data rejected");
    check(point_ts == -7 && point_len == 99, "filtered latest null data preserves outputs");

    point_ts = -7;
    point_data = NULL;
    point_len = 99;
    check(tmsl_dataset_read_latest_with_index_filter(dataset, filter, &point_ts, &point_data, NULL,
                                                     err, sizeof err) == -1,
          "filtered latest null length rejected");
    check(point_ts == -7 && point_data == NULL, "filtered latest null length preserves outputs");
    tmsl_compiled_index_filter_free(filter);

    check(tmsl_dataset_close(dataset, err, sizeof err) == 0, "tmsl_dataset_close");
    check(tmsl_store_close(store, err, sizeof err) == 0, "tmsl_store_close");

    printf("PASS: linked C index-filter smoke\n");
    return 0;
}
