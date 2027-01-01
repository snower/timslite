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

static void check_period_filter(void* dataset, const char* json, int64_t start, int64_t end,
                                int64_t period, size_t expected_len,
                                const int64_t* expected_starts, const size_t* expected_counts) {
    void* filter =
        tmsl_dataset_compile_index_filter(dataset, json, strlen(json), err, sizeof err);
    check(filter != NULL, "compile bitwise period filter");

    TmslPeriodCount* rows = (TmslPeriodCount*)(uintptr_t)0x1;
    size_t len = 77;
    check(tmsl_dataset_count_by_period_with_index_filter(dataset, start, end, period, filter,
                                                         &rows, &len, err, sizeof err) == 0,
          "filtered count_by_period");
    check(len == expected_len, "filtered period count length");
    if (expected_len == 0) {
        check(rows == NULL, "empty filtered period pointer");
        check(len == 0, "empty filtered period length");
    } else {
        check(rows != NULL, "filtered period pointer");
        for (size_t i = 0; i < expected_len; i++) {
            check(rows[i].period_start == expected_starts[i] && rows[i].count == expected_counts[i],
                  "filtered period row");
        }
        tmsl_data_free(rows);
    }
    tmsl_compiled_index_filter_free(filter);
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

    /* Period counts: -1/0/20 with period 10 gives (-10,1), (0,1), (20,1). */
    void* period_dataset =
        tmsl_dataset_create_with_config(store, "period-count", "kind", &config, err, sizeof err);
    check(period_dataset != NULL, "create period dataset");

    unsigned char zero_index[8] = {0};
    unsigned char high_bit_index[8] = {0, 0, 0, 0, 0, 0, 0, 0x80};
    unsigned char high_bit_one_index[8] = {1, 0, 0, 0, 0, 0, 0, 0x80};
    check(tmsl_dataset_write_with_index_data(period_dataset, -1, (const unsigned char*)"a", 1,
                                             high_bit_index, sizeof high_bit_index, err,
                                             sizeof err) == 0,
          "write period ts -1");
    check(tmsl_dataset_write_with_index_data(period_dataset, 0, (const unsigned char*)"b", 1,
                                             zero_index, sizeof zero_index, err, sizeof err) == 0,
          "write period ts 0");
    check(tmsl_dataset_write_with_index_data(period_dataset, 20, (const unsigned char*)"c", 1,
                                             high_bit_one_index, sizeof high_bit_one_index, err,
                                             sizeof err) == 0,
          "write period ts 20");

    TmslPeriodCount* periods = (TmslPeriodCount*)(uintptr_t)0x1;
    size_t periods_len = 77;
    check(tmsl_dataset_count_by_period(period_dataset, -1, 20, 10, &periods, &periods_len, err,
                                       sizeof err) == 0,
          "tmsl_dataset_count_by_period");
    check(periods != NULL && periods_len == 3, "period count shape");
    check(periods[0].period_start == -10 && periods[0].count == 1, "period row 0");
    check(periods[1].period_start == 0 && periods[1].count == 1, "period row 1");
    check(periods[2].period_start == 20 && periods[2].count == 1, "period row 2");
    tmsl_data_free(periods);

    /* Empty and reversed ranges succeed with NULL and zero outputs. */
    periods = (TmslPeriodCount*)(uintptr_t)0x1;
    periods_len = 77;
    check(tmsl_dataset_count_by_period(period_dataset, 100, 200, 10, &periods, &periods_len, err,
                                       sizeof err) == 0,
          "empty period count");
    check(periods == NULL && periods_len == 0, "empty period outputs");
    periods = (TmslPeriodCount*)(uintptr_t)0x1;
    periods_len = 77;
    check(tmsl_dataset_count_by_period(period_dataset, 10, -1, 10, &periods, &periods_len, err,
                                       sizeof err) == 0,
          "reversed period count");
    check(periods == NULL && periods_len == 0, "reversed period outputs");

    /* Invalid periods fail without modifying either output. */
    periods = (TmslPeriodCount*)(uintptr_t)0x1;
    periods_len = 77;
    check(tmsl_dataset_count_by_period(period_dataset, -1, 20, 0, &periods, &periods_len, err,
                                       sizeof err) == -1,
          "invalid period rejected");
    check(periods == (TmslPeriodCount*)(uintptr_t)0x1 && periods_len == 77,
          "invalid period preserves outputs");
    check(tmsl_dataset_count_by_period(period_dataset, 20, -1, -10, &periods, &periods_len, err,
                                       sizeof err) == -1,
          "reversed invalid period rejected");

    /* Both required output slots are checked before writing. */
    size_t len_sentinel = 77;
    check(tmsl_dataset_count_by_period(period_dataset, -1, 20, 10, NULL, &len_sentinel, err,
                                       sizeof err) == -1,
          "null out_array rejected");
    check(len_sentinel == 77, "null out_array preserves length");
    periods = (TmslPeriodCount*)(uintptr_t)0x1;
    check(tmsl_dataset_count_by_period(period_dataset, -1, 20, 10, &periods, NULL, err,
                                       sizeof err) == -1,
          "null out_array_len rejected");
    check(periods == (TmslPeriodCount*)(uintptr_t)0x1, "null out_array_len preserves array");

    union {
        TmslPeriodCount* array;
        size_t len;
    } overlap_storage;
    overlap_storage.array = (TmslPeriodCount*)(uintptr_t)0x1;
    check(tmsl_dataset_count_by_period(period_dataset, -1, 20, 10, &overlap_storage.array,
                                       &overlap_storage.len, err, sizeof err) == -1,
          "overlapping period outputs rejected");
    check(overlap_storage.array == (TmslPeriodCount*)(uintptr_t)0x1 &&
              strstr(err, "overlap") != NULL,
          "overlapping period outputs preserved");

    /* All four bitwise operators, including a 64-bit high mask. */
    static const int64_t starts_minus10_20[] = {-10, 20};
    static const int64_t starts_0[] = {0};
    static const int64_t starts_minus10_0[] = {-10, 0};
    static const size_t counts_1[] = {1};
    static const size_t counts_1_1[] = {1, 1};
    check_period_filter(period_dataset,
                        "{\"<Q0\":{\"$bitsAllSet\":9223372036854775808}}", -1, 20, 10, 2,
                        starts_minus10_20, counts_1_1);
    check_period_filter(period_dataset, "{\"<Q0\":{\"$bitsAnySet\":[63]}}", -1, 20, 10, 2,
                        starts_minus10_20, counts_1_1);
    check_period_filter(period_dataset,
                        "{\"<Q0\":{\"$bitsAllClear\":9223372036854775808}}", -1, 20, 10, 1,
                        starts_0, counts_1);
    check_period_filter(period_dataset,
                        "{\"<Q0\":{\"$bitsAnyClear\":9223372036854775809}}", -1, 20, 10, 2,
                        starts_minus10_0, counts_1_1);
    check_period_filter(period_dataset, "{\"<Q0\":{\"$bitsAllSet\":2}}", 100, 200, 10, 0, NULL,
                        NULL);

    const char* bit_filter_json = "{\"<Q0\":{\"$bitsAllSet\":9223372036854775808}}";
    void* bit_filter = tmsl_dataset_compile_index_filter(
        period_dataset, bit_filter_json, strlen(bit_filter_json), err, sizeof err);
    check(bit_filter != NULL, "compile period bit filter");
    periods = (TmslPeriodCount*)(uintptr_t)0x1;
    periods_len = 77;
    check(tmsl_dataset_count_by_period_with_index_filter(period_dataset, -1, 20, 0, bit_filter,
                                                         &periods, &periods_len, err,
                                                         sizeof err) == -1,
          "filtered invalid period rejected");
    check(periods == (TmslPeriodCount*)(uintptr_t)0x1 && periods_len == 77,
          "filtered invalid period preserves outputs");

    periods = (TmslPeriodCount*)(uintptr_t)0x1;
    periods_len = 77;
    check(tmsl_dataset_count_by_period_with_index_filter(period_dataset, -1, 20, 10, NULL,
                                                         &periods, &periods_len, err,
                                                         sizeof err) == -1,
          "null filter rejected");
    check(periods == (TmslPeriodCount*)(uintptr_t)0x1 && periods_len == 77,
          "null filter preserves outputs");

    TmslDatasetConfigFFI period_narrow_config = config;
    period_narrow_config.index_data_size = 4;
    void* period_narrow = tmsl_dataset_create_with_config(
        store, "period-count-narrow", "kind", &period_narrow_config, err, sizeof err);
    check(period_narrow != NULL, "create period narrow dataset");
    periods = (TmslPeriodCount*)(uintptr_t)0x1;
    periods_len = 77;
    check(tmsl_dataset_count_by_period_with_index_filter(period_narrow, 20, -1, 10, bit_filter,
                                                         &periods, &periods_len, err,
                                                         sizeof err) == -1,
          "filter width mismatch on reversed range rejected");
    check(periods == (TmslPeriodCount*)(uintptr_t)0x1 && periods_len == 77,
          "filter width mismatch preserves outputs");

    check(tmsl_dataset_compile_index_filter(period_dataset, "{\"B0\":{\"$bitsAnySet\":[8]}}",
                                            strlen("{\"B0\":{\"$bitsAnySet\":[8]}}"), err,
                                            sizeof err) == NULL,
          "invalid bit position rejected");

    tmsl_compiled_index_filter_free(bit_filter);
    check(tmsl_dataset_close(period_narrow, err, sizeof err) == 0, "close period narrow");
    check(tmsl_dataset_close(period_dataset, err, sizeof err) == 0, "close period dataset");

    check(tmsl_dataset_close(dataset, err, sizeof err) == 0, "tmsl_dataset_close");
    check(tmsl_store_close(store, err, sizeof err) == 0, "tmsl_store_close");

    printf("PASS: linked C index-filter smoke\n");
    return 0;
}
