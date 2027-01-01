/**
 * timslite - Time-Series Data Storage Library (C Header)
 *
 * A high-performance, mmap-backed time-series data store with:
 * - Block-level aggregation (max 256KB per block)
 * - Delayed compression (seal on overflow)
 * - Lazy segment lifecycle (on-demand open, idle-close after 30min)
 * - Time-indexed queries with binary search
 */

#ifndef TIMSLITE_H
#define TIMSLITE_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

#define TMSL_STORE_CONFIG_FFI_VERSION 5u
#define TMSL_DATASET_CONFIG_FFI_VERSION 5u
#define TMSL_QUEUE_CONSUMER_CONFIG_FFI_VERSION 1u

#define TMSL_STORE_READ_ONLY_AUTO 0u  /**< Auto: writable if .lock can be locked, otherwise read-only */
#define TMSL_STORE_READ_ONLY_FALSE 1u /**< Require writable .lock, fail if already locked */
#define TMSL_STORE_READ_ONLY_TRUE 2u  /**< Force read-only, do not check or take .lock */

typedef struct TmslStoreConfigFFI {
    uint32_t version;
    uint64_t flush_interval_ms;
    uint64_t idle_timeout_ms;
    uint64_t data_segment_size;
    uint64_t index_segment_size;
    uint64_t initial_data_segment_size;
    uint64_t initial_index_segment_size;
    uint64_t cache_max_memory;
    uint64_t cache_idle_timeout_ms;
    uint8_t compress_level;
    uint8_t compress_type; /* 0=zstd (default), 1=deflate */
    uint8_t retention_check_hour; /* UTC hour, 0-23 */
    uint8_t enable_background_thread;
    uint8_t enable_journal; /* 0=false, non-zero=true; default true */
    uint8_t read_only_mode; /* TMSL_STORE_READ_ONLY_*; default AUTO */
} TmslStoreConfigFFI;

typedef struct TmslDatasetConfigFFI {
    uint32_t version;
    uint64_t data_segment_size;
    uint64_t index_segment_size;
    uint64_t initial_data_segment_size;
    uint64_t initial_index_segment_size;
    uint64_t retention_window;
    uint64_t timestamp_units_per_seconds; /* wall-clock scale, 0=legacy retention */
    uint8_t compress_level;
    uint8_t compress_type; /* 0=zstd (default), 1=deflate */
    uint8_t index_continuous;
    uint8_t enable_journal; /* 0=false, non-zero=true; default false */
    uint32_t index_data_size; /* immutable per-entry custom index bytes, default 0 */
} TmslDatasetConfigFFI;

typedef struct TmslQueueConsumerConfigFFI {
    uint32_t version;
    uint32_t running_expired_seconds; /* 0=never expire while running, default 900, max 65535 */
    uint32_t max_retry_count;         /* 0=unlimited, default 3, max 255 */
} TmslQueueConsumerConfigFFI;

typedef struct TmslQueueConsumerInfoFFI {
    char* group_name;
    uint32_t running_expired_seconds;
    uint32_t max_retry_count;
} TmslQueueConsumerInfoFFI;

typedef struct TmslQueueConsumerPendingEntryFFI {
    int64_t timestamp;
    int64_t start_time;
    uint8_t status;
    uint8_t retry_count;
} TmslQueueConsumerPendingEntryFFI;

typedef struct TmslQueueConsumerStateFFI {
    int64_t processed_ts;
    TmslQueueConsumerPendingEntryFFI* pending_entries;
    uint32_t pending_entries_count;
} TmslQueueConsumerStateFFI;

typedef struct TmslQueueConsumerInspectResultFFI {
    TmslQueueConsumerInfoFFI info;
    TmslQueueConsumerStateFFI state;
} TmslQueueConsumerInspectResultFFI;

typedef void (*TmslQueuePollCallback)(void* userdata);

typedef struct TmslLengthEntry {
    int64_t timestamp;
    uint32_t data_len;
} TmslLengthEntry;

/**
 * One non-empty period bucket returned by the period count APIs.
 *
 * `period_start` is aligned to zero (negative timestamps round down, e.g. a
 * timestamp of -1 with period 10 starts at -10). `count` is the number of
 * visible matching records in that period. Rows use normal C struct layout and
 * are ordered by ascending `period_start`; empty periods are omitted.
 */
typedef struct TmslPeriodCount {
    int64_t period_start;
    size_t count;
} TmslPeriodCount;

typedef struct TmslDataEntry {
    int64_t timestamp;
    unsigned char* data;
    size_t data_len;
} TmslDataEntry;

/**
 * One dictionary key returned by tmsl_dataset_dictionary_list_keys.
 *
 * `key` points to `key_len` bytes of UTF-8 that are NOT NUL-terminated and may
 * contain embedded NUL bytes. Read exactly `key_len` bytes; do not use strlen.
 * `identifier` is the stable dictionary ID. The array is ordered by ascending
 * identifier.
 */
typedef struct TmslDictionaryKey {
    uint32_t identifier;
    unsigned char* key;
    size_t key_len;
} TmslDictionaryKey;

/**
 * Explicit tag for TmslIndexStructValue.
 *
 * Always validate the tag before reading the matching union member. Never
 * interpret it as a Rust enum discriminant.
 */
#define TMSL_INDEX_STRUCT_TAG_I8  0u
#define TMSL_INDEX_STRUCT_TAG_U8  1u
#define TMSL_INDEX_STRUCT_TAG_I16 2u
#define TMSL_INDEX_STRUCT_TAG_U16 3u
#define TMSL_INDEX_STRUCT_TAG_I32 4u
#define TMSL_INDEX_STRUCT_TAG_U32 5u
#define TMSL_INDEX_STRUCT_TAG_I64 6u
#define TMSL_INDEX_STRUCT_TAG_U64 7u
#define TMSL_INDEX_STRUCT_TAG_F32 8u
#define TMSL_INDEX_STRUCT_TAG_F64 9u

/**
 * C-compatible union of all ten exact-width primitive index values.
 *
 * Only the member matching the owning TmslIndexStructValue tag is meaningful.
 * Padding bytes are unspecified.
 */
typedef union TmslIndexStructValueUnion {
    int8_t i8;
    uint8_t u8;
    int16_t i16;
    uint16_t u16;
    int32_t i32;
    uint32_t u32;
    int64_t i64;
    uint64_t u64;
    float f32;
    double f64;
} TmslIndexStructValueUnion;

/**
 * One tagged value for the compiled index struct codec.
 *
 * Uses normal C struct layout. The tag must be one of the
 * TMSL_INDEX_STRUCT_TAG_* constants; unknown tags are rejected before the
 * value union is read.
 */
typedef struct TmslIndexStructValue {
    uint32_t tag;
    TmslIndexStructValueUnion value;
} TmslIndexStructValue;

/**
 * Fill a store config struct with default values.
 * @param out_config   Output config pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_store_config_default(TmslStoreConfigFFI* out_config,
                              char* err_buf, size_t err_buf_len);

/**
 * Open a store at the given directory.
 * @param data_dir     Path to data directory.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque store pointer, or NULL on error.
 */
void* tmsl_store_open(const char* data_dir, char* err_buf, size_t err_buf_len);

/**
 * Open a store at the given directory with explicit config.
 * Passing config = NULL is equivalent to tmsl_store_open.
 * @param data_dir     Path to data directory.
 * @param config       Versioned config pointer, or NULL for defaults.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque store pointer, or NULL on error.
 */
void* tmsl_store_open_with_config(const char* data_dir,
                                  const TmslStoreConfigFFI* config,
                                  char* err_buf, size_t err_buf_len);

/**
 * Close a store and release all resources.
 * Fails if any dataset, iterator, queue, or consumer handle created from this
 * store is still open.
 * @param store        Opaque store pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_store_close(void* store, char* err_buf, size_t err_buf_len);

/**
 * Execute one tick of background tasks synchronously (flush, idle-close,
 * cache eviction, retention reclaim).  Safe to call even when the
 * background thread is enabled.
 * @param store            Opaque store pointer.
 * @param out_executed     Written with the number of tasks executed (0-4).
 * @param out_next_delay_ms Written with the delay in ms until the next task is due.
 * @param err_buf          Buffer for error message.
 * @param err_buf_len      Length of error buffer.
 * @return 0 on success (even if no task was due, executed=0), -1 on error.
 */
int tmsl_store_tick_background_tasks(void* store,
                                     unsigned int* out_executed,
                                     uint64_t* out_next_delay_ms,
                                     char* err_buf, size_t err_buf_len);

/**
 * Query the delay until the next background task is due, without
 * executing any tasks.
 * @param store            Opaque store pointer.
 * @param out_next_delay_ms Written with the delay in milliseconds.
 * @param err_buf          Buffer for error message.
 * @param err_buf_len      Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_store_next_background_delay(void* store,
                                     uint64_t* out_next_delay_ms,
                                     char* err_buf, size_t err_buf_len);

/* ─── Store Dataset Enumeration ──────────────────────────────────────── */

/**
 * Free a malloc'd array of C strings returned by tmsl_store_get_dataset_names,
 * tmsl_store_get_dataset_types, or tmsl_queue_get_consumer_group_names.
 * @param arr    Pointer to the array returned by the enumeration function.
 * @param count  Number of elements in the array.
 */
void tmsl_free_string_array(char** arr, uint32_t count);

/**
 * Free heap allocations inside a queue consumer inspect result.
 *
 * The result struct itself is owned by the caller; this only frees nested
 * strings and arrays allocated by tmsl_queue_consumer_inspect.
 *
 * @param result Result previously filled by tmsl_queue_consumer_inspect.
 */
void tmsl_queue_consumer_inspect_result_free(TmslQueueConsumerInspectResultFFI* result);

/**
 * Get all unique dataset names in the store.
 * @param store      Opaque store pointer.
 * @param out_names  Written with a malloc'd array of malloc'd C strings.
 * @param out_count  Written with the number of names.
 * @param err_buf    Buffer for error message.
 * @param err_buf_len Length of error buffer.
 * @return 0 on success, -1 on error. Caller must free with tmsl_free_string_array.
 */
int tmsl_store_get_dataset_names(void* store,
                                  char*** out_names,
                                  uint32_t* out_count,
                                  char* err_buf, size_t err_buf_len);

/**
 * Get all dataset types for a given name.
 * @param store      Opaque store pointer.
 * @param name       Dataset name to query.
 * @param out_types  Written with a malloc'd array of malloc'd C strings.
 * @param out_count  Written with the number of types.
 * @param err_buf    Buffer for error message.
 * @param err_buf_len Length of error buffer.
 * @return 0 on success, -1 on error. Caller must free with tmsl_free_string_array.
 */
int tmsl_store_get_dataset_types(void* store,
                                  const char* name,
                                  char*** out_types,
                                  uint32_t* out_count,
                                  char* err_buf, size_t err_buf_len);

/**
 * Create a new dataset (errors if already exists).
 * @param store                Opaque store pointer.
 * @param name                 Dataset name, must match ^[0-9A-Za-z_-]+$.
 * @param dataset_type         Dataset type, must match ^[0-9A-Za-z_-]+$.
 * @param data_segment_size    Data segment size in bytes.
 * @param index_segment_size   Index segment size in bytes.
 * @param compress_level       Compression level (0-9), interpreted by the selected algorithm.
 * @param index_continuous     0 = non-continuous (strict order), 1 = continuous (filler entries).
 * @param retention_window         Data validity period (same unit as timestamp, 0 = no limit).
 *                             Store-level `retention_check_hour` controls daily UTC reclaim schedule.
 * @param err_buf              Buffer for error message.
 * @param err_buf_len          Length of error buffer.
 * @return Opaque dataset pointer, or NULL on error.
 */
void* tmsl_dataset_create(void* store, const char* name, const char* dataset_type,
                          uint64_t data_segment_size, uint64_t index_segment_size,
                          unsigned char compress_level, unsigned char index_continuous,
                          uint64_t retention_window,
                          char* err_buf, size_t err_buf_len);

/**
 * Create a new dataset with explicit config, including initial segment sizes.
 * @param store        Opaque store pointer.
 * @param name         Dataset name, must match ^[0-9A-Za-z_-]+$.
 * @param dataset_type Dataset type, must match ^[0-9A-Za-z_-]+$.
 * @param config       Versioned dataset config pointer (must not be NULL).
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque dataset pointer, or NULL on error.
 */
void* tmsl_dataset_create_with_config(void* store,
                                      const char* name,
                                      const char* dataset_type,
                                      const TmslDatasetConfigFFI* config,
                                      char* err_buf, size_t err_buf_len);

/**
 * Create a new dataset with explicit config and sparse index tail reservation.
 *
 * The reservation is the number of bytes kept available at the tail of each
 * sparse index segment for out-of-order backfill. This entry point is opt-in:
 * `tmsl_dataset_create` and `tmsl_dataset_create_with_config` keep the core
 * defaults (1024 bytes for sparse index mode, 0 for continuous index mode).
 *
 * @param store               Opaque store pointer.
 * @param name                Dataset name, must match ^[0-9A-Za-z_-]+$.
 * @param dataset_type        Dataset type, must match ^[0-9A-Za-z_-]+$.
 * @param config              Versioned dataset config pointer (must not be NULL).
 * @param index_reserved_size Sparse index tail reservation in bytes. 0 disables
 *                            reservation. Must be 0 when the config selects
 *                            continuous index mode.
 * @param err_buf             Buffer for error message.
 * @param err_buf_len         Length of error buffer.
 * @return Opaque dataset pointer, or NULL on error.
 */
void* tmsl_dataset_create_with_config_and_index_reserved_size(
    void* store,
    const char* name,
    const char* dataset_type,
    const TmslDatasetConfigFFI* config,
    uint64_t index_reserved_size,
    char* err_buf, size_t err_buf_len);

/**
 * Drop (delete) an entire dataset.
 * @param store        Opaque store pointer.
 * @param name         Dataset name, must match ^[0-9A-Za-z_-]+$.
 * @param dataset_type Dataset type, must match ^[0-9A-Za-z_-]+$.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_drop(void* store, const char* name, const char* dataset_type,
                      char* err_buf, size_t err_buf_len);

/**
 * Open an existing dataset (errors if not exists).
 * @param store        Opaque store pointer.
 * @param name         Dataset name, must match ^[0-9A-Za-z_-]+$.
 * @param dataset_type Dataset type, must match ^[0-9A-Za-z_-]+$.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque dataset pointer, or NULL on error.
 */
void* tmsl_dataset_open(void* store, const char* name, const char* dataset_type,
                        char* err_buf, size_t err_buf_len);

/**
 * Open an existing dataset by its Store-assigned numeric identifier.
 * @param store       Opaque store pointer.
 * @param identifier  Dataset identifier (> 0).
 * @param err_buf     Buffer for error message.
 * @param err_buf_len Length of error buffer.
 * @return Opaque dataset pointer, or NULL on error.
 */
void* tmsl_dataset_open_by_identifier(void* store, uint64_t identifier,
                                      char* err_buf, size_t err_buf_len);

/**
 * Close a dataset.
 * @param dataset      Opaque dataset pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_close(void* dataset, char* err_buf, size_t err_buf_len);

/**
 * Flush a dataset (msync only, does not seal/ compress).
 * @param dataset      Opaque dataset pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_flush(void* dataset, char* err_buf, size_t err_buf_len);

/**
 * Get the maximum timestamp that has been successfully written to a dataset.
 *
 * This is not necessarily the latest valid/undeleted record. Deleting the
 * current maximum timestamp keeps this value unchanged.
 * An empty dataset returns INT64_MIN, which is also a valid timestamp.
 *
 * @param dataset      Opaque dataset pointer.
 * @param out_ts       Output: maximum written timestamp (valid when return=0).
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=success, -1=error.
 */
int tmsl_dataset_latest_timestamp(void* dataset, int64_t* out_ts,
                                  char* err_buf, size_t err_buf_len);

/**
 * Get the Store-assigned numeric identifier of a dataset.
 * @param dataset        Opaque dataset pointer.
 * @param out_identifier Output: dataset identifier.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_identifier(void* dataset, uint64_t* out_identifier,
                            char* err_buf, size_t err_buf_len);

/**
 * Write a record to a dataset.
 *
 * Supports three timestamp modes:
 *   - correction: timestamp == latest -> overwrite data in place (index unchanged)
 *   - out-of-order: timestamp < latest -> append to latest segment + update index
 *     entry in place; the old data segment's invalid_record_count is incremented
 *     if the previous entry referenced real data; its global cache entry is invalidated
 *   - in-order: timestamp > latest -> append; continuous mode fills gaps with filler
 *
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Timestamp (unit must match the dataset's timestamp scheme).
 * @param data         Raw data bytes.
 * @param data_len     Length of data.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_write(void* dataset, int64_t timestamp,
                       const unsigned char* data, size_t data_len,
                       char* err_buf, size_t err_buf_len);

/**
 * Append bytes to a dataset record.
 *
 * If timestamp is greater than the dataset latest timestamp, this creates a new
 * record. If timestamp equals latest, the latest record must still be the
 * uncompressed tail record; otherwise this returns an error. A single logical
 * record may not exceed 4MiB.
 *
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Timestamp to append/create.
 * @param data         Raw data bytes to append.
 * @param data_len     Length of data.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_append(void* dataset, int64_t timestamp,
                        const unsigned char* data, size_t data_len,
                        char* err_buf, size_t err_buf_len);

/**
 * Write a record using the current Unix timestamp (seconds).
 *
 * Equivalent to tmsl_dataset_write with time(NULL) as timestamp.
 *
 * @param dataset      Opaque dataset pointer.
 * @param data         Raw data bytes.
 * @param data_len     Length of data.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_write_now(void* dataset,
                           const unsigned char* data, size_t data_len,
                           char* err_buf, size_t err_buf_len);

/**
 * Append data to a record using the current Unix timestamp (seconds).
 *
 * Equivalent to tmsl_dataset_append with time(NULL) as timestamp.
 *
 * @param dataset      Opaque dataset pointer.
 * @param data         Raw data bytes to append.
 * @param data_len     Length of data.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_append_now(void* dataset,
                            const unsigned char* data, size_t data_len,
                            char* err_buf, size_t err_buf_len);

/**
 * Write a record with fixed-length custom index data.
 *
 * Requires index_data_len == the dataset's configured index_data_size;
 * otherwise returns -1 with an InvalidData error before writing anything.
 *
 * @param dataset        Opaque dataset pointer.
 * @param timestamp      Timestamp (unit must match the dataset's timestamp scheme).
 * @param data           Raw data bytes.
 * @param data_len       Length of data.
 * @param index_data     Custom index bytes (exactly index_data_size bytes).
 * @param index_data_len Length of index_data.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_write_with_index_data(void* dataset, int64_t timestamp,
                                       const unsigned char* data, size_t data_len,
                                       const unsigned char* index_data, size_t index_data_len,
                                       char* err_buf, size_t err_buf_len);

/**
 * Append bytes to a dataset record with fixed-length custom index data.
 *
 * Same append rules as tmsl_dataset_append; index_data_len must equal the
 * dataset's configured index_data_size.
 *
 * @param dataset        Opaque dataset pointer.
 * @param timestamp      Timestamp to append/create.
 * @param data           Raw data bytes to append.
 * @param data_len       Length of data.
 * @param index_data     Custom index bytes (exactly index_data_size bytes).
 * @param index_data_len Length of index_data.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_append_with_index_data(void* dataset, int64_t timestamp,
                                        const unsigned char* data, size_t data_len,
                                        const unsigned char* index_data, size_t index_data_len,
                                        char* err_buf, size_t err_buf_len);

/**
 * Write a record with custom index data using the current Unix timestamp.
 *
 * Equivalent to tmsl_dataset_write_with_index_data with time(NULL) as timestamp.
 *
 * @param dataset        Opaque dataset pointer.
 * @param data           Raw data bytes.
 * @param data_len       Length of data.
 * @param index_data     Custom index bytes (exactly index_data_size bytes).
 * @param index_data_len Length of index_data.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_write_now_with_index_data(void* dataset,
                                           const unsigned char* data, size_t data_len,
                                           const unsigned char* index_data, size_t index_data_len,
                                           char* err_buf, size_t err_buf_len);

/**
 * Append data with custom index data using the current Unix timestamp.
 *
 * Equivalent to tmsl_dataset_append_with_index_data with time(NULL) as timestamp.
 *
 * @param dataset        Opaque dataset pointer.
 * @param data           Raw data bytes to append.
 * @param data_len       Length of data.
 * @param index_data     Custom index bytes (exactly index_data_size bytes).
 * @param index_data_len Length of index_data.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_append_now_with_index_data(void* dataset,
                                            const unsigned char* data, size_t data_len,
                                            const unsigned char* index_data, size_t index_data_len,
                                            char* err_buf, size_t err_buf_len);

/**
 * Overwrite a subrange of the custom index region for an existing record.
 *
 * The offset is a signed byte offset into the custom index region starting at
 * zero. The patch range must fit within the dataset's configured
 * index_data_size; negative offsets, overflow and out-of-range patches fail
 * with InvalidData. The target timestamp must be an existing visible record
 * and not expired or deleted, even when index_data_len is zero; missing,
 * deleted and expired targets fail without creating or reviving records. An
 * empty patch is a validated no-op. The business payload, index entry header,
 * alignment padding, adjacent slots and latest timestamp are unchanged. Data
 * validation and optional journaling follow the dataset configuration.
 *
 * @param dataset           Opaque dataset pointer.
 * @param timestamp         Exact timestamp of the existing record.
 * @param index_data_offset Signed byte offset within the custom index region.
 * @param index_data        Patch bytes; may be NULL only when index_data_len is 0.
 * @param index_data_len    Number of patch bytes.
 * @param err_buf           Buffer for error message.
 * @param err_buf_len       Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_write_index_data(void* dataset, int64_t timestamp,
                                  int32_t index_data_offset,
                                  const unsigned char* index_data, size_t index_data_len,
                                  char* err_buf, size_t err_buf_len);

/**
 * Delete the record at the given timestamp.
 *
 * Marks the index entry as sentinel (block_offset = 0xFFFFFFFFFFFFFFFF,
 * in_block_offset = 0xFFFF) and increments the old data segment's
 * invalid_record_count and invalidates the old global cache entry. The physical data is preserved on disk until
 * retention-based reclamation; current versions do not support compaction.
 *
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Timestamp of the record to delete.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error (e.g. not found or already deleted).
 */
int tmsl_dataset_delete(void* dataset, int64_t timestamp,
                        char* err_buf, size_t err_buf_len);

/**
 * Read a single record by timestamp.
 *
 * The timestamp is exact; negative values are valid business timestamps.
 *
 * On success (record found): allocates `out_data` via malloc, sets `out_ts`
 * (the actual timestamp of the record) and `out_data_len`. Caller must free
 * `out_data` via `tmsl_data_free`.
 *
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Exact timestamp to read.
 * @param out_ts       Output: actual timestamp of the record returned.
 * @param out_data     Output: pointer to data (malloc'd, must be freed via tmsl_data_free).
 * @param out_data_len Output: data length in bytes.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 = success, 1 = not found (or filler/deleted/expired), -1 = error.
 */
int tmsl_dataset_read(void* dataset, int64_t timestamp,
                      int64_t* out_ts, unsigned char** out_data, size_t* out_data_len,
                      char* err_buf, size_t err_buf_len);

/**
 * Read the record at the maximum written timestamp.
 *
 * Does not search backward for the latest valid record. If the dataset is empty
 * or the maximum timestamp entry has been deleted, returns 1 (not found).
 *
 * @param dataset      Opaque dataset pointer.
 * @param out_ts       Output: actual timestamp of the record returned.
 * @param out_data     Output: pointer to data (malloc'd, must be freed via tmsl_data_free).
 * @param out_data_len Output: data length in bytes.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 = success, 1 = not found/empty/deleted latest, -1 = error.
 */
int tmsl_dataset_read_latest(void* dataset,
                             int64_t* out_ts, unsigned char** out_data, size_t* out_data_len,
                             char* err_buf, size_t err_buf_len);

/**
 * Read a single record together with a copy of its fixed-length index data.
 *
 * On success (record found): allocates both `out_data` and `out_index_data`
 * via malloc, sets `out_ts`, `out_data_len` and `out_index_data_len`. The two
 * buffers are independently owned and must each be freed via `tmsl_data_free`.
 * `out_index_data_len` is exactly the dataset's configured index_data_size
 * (may be zero). All output pointers are validated before any result is
 * published; on not-found or error no ownership is transferred.
 *
 * @param dataset           Opaque dataset pointer.
 * @param timestamp         Exact timestamp to read.
 * @param out_ts            Output: actual timestamp of the record returned.
 * @param out_data          Output: pointer to data (malloc'd, free via tmsl_data_free).
 * @param out_data_len      Output: data length in bytes.
 * @param out_index_data    Output: pointer to index data (malloc'd, free via tmsl_data_free).
 * @param out_index_data_len Output: index data length in bytes.
 * @param err_buf           Buffer for error message.
 * @param err_buf_len       Length of error buffer.
 * @return 0 = success, 1 = not found (or filler/deleted/expired), -1 = error.
 */
int tmsl_dataset_read_with_index_data(void* dataset, int64_t timestamp,
                                      int64_t* out_ts,
                                      unsigned char** out_data, size_t* out_data_len,
                                      unsigned char** out_index_data, size_t* out_index_data_len,
                                      char* err_buf, size_t err_buf_len);

/**
 * Read the record at the maximum written timestamp with its index data.
 *
 * Matches tmsl_dataset_read_latest absence behavior: does not search backward
 * for the latest valid record. Both output buffers are independently owned and
 * must each be freed via `tmsl_data_free`.
 *
 * @param dataset            Opaque dataset pointer.
 * @param out_ts             Output: actual timestamp of the record returned.
 * @param out_data           Output: pointer to data (malloc'd, free via tmsl_data_free).
 * @param out_data_len       Output: data length in bytes.
 * @param out_index_data     Output: pointer to index data (malloc'd, free via tmsl_data_free).
 * @param out_index_data_len Output: index data length in bytes.
 * @param err_buf            Buffer for error message.
 * @param err_buf_len        Length of error buffer.
 * @return 0 = success, 1 = not found/empty/deleted latest, -1 = error.
 */
int tmsl_dataset_read_latest_with_index_data(void* dataset,
                                             int64_t* out_ts,
                                             unsigned char** out_data, size_t* out_data_len,
                                             unsigned char** out_index_data,
                                             size_t* out_index_data_len,
                                             char* err_buf, size_t err_buf_len);

/**
 * Read only the fixed-length custom index data for an exact timestamp.
 *
 * The timestamp is exact; negative values are valid business timestamps and
 * `-1` is not a latest shortcut. On success (record found): allocates
 * `out_index_data` via malloc when non-empty, sets `out_ts` and
 * `out_index_data_len`, and returns 0. An existing zero-width slot returns 0
 * with `out_index_data` set to NULL and `out_index_data_len` set to 0; absence
 * is represented only by return value 1. Missing, deleted and expired entries
 * return 1 without modifying outputs or transferring ownership. Output slots
 * are validated before a found result is published; on 1 or -1 they are left
 * unchanged. The business payload and data segments are not read.
 *
 * @param dataset            Opaque dataset pointer.
 * @param timestamp          Exact timestamp to read.
 * @param out_ts             Output: actual timestamp of the record returned.
 * @param out_index_data     Output: pointer to index data (malloc'd, free via tmsl_data_free).
 * @param out_index_data_len Output: index data length in bytes.
 * @param err_buf            Buffer for error message.
 * @param err_buf_len        Length of error buffer.
 * @return 0 = success, 1 = not found (or filler/deleted/expired), -1 = error.
 */
int tmsl_dataset_read_index_data(void* dataset, int64_t timestamp,
                                 int64_t* out_ts,
                                 unsigned char** out_index_data, size_t* out_index_data_len,
                                 char* err_buf, size_t err_buf_len);

/**
 * Read only the fixed-length custom index data for the latest written timestamp.
 *
 * Matches tmsl_dataset_read_index_data output ownership and absence rules, and
 * tmsl_dataset_read_latest absence behavior: does not search backward when the
 * latest timestamp is empty or deleted. A present zero-width slot returns 0
 * with NULL index data and length 0.
 *
 * @param dataset            Opaque dataset pointer.
 * @param out_ts             Output: actual timestamp of the record returned.
 * @param out_index_data     Output: pointer to index data (malloc'd, free via tmsl_data_free).
 * @param out_index_data_len Output: index data length in bytes.
 * @param err_buf            Buffer for error message.
 * @param err_buf_len        Length of error buffer.
 * @return 0 = success, 1 = no visible latest record, -1 = error.
 */
int tmsl_dataset_read_latest_index_data(void* dataset,
                                        int64_t* out_ts,
                                        unsigned char** out_index_data,
                                        size_t* out_index_data_len,
                                        char* err_buf, size_t err_buf_len);

/**
 * Read a single record by exact timestamp only when its fixed-length index data
 * matches a compiled filter.
 *
 * The timestamp is exact; negative values are valid business timestamps. A
 * filter compiled for a different index_data_size is an error even when the
 * timestamp is absent or expired. On success (record found and matched):
 * allocates `out_data` via malloc, sets `out_ts` (the actual timestamp) and
 * `out_data_len`. Caller must free `out_data` via `tmsl_data_free`. On a miss
 * or error no ownership is transferred and all outputs are left unchanged.
 *
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Exact timestamp to read.
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param out_ts       Output: actual timestamp of the record returned.
 * @param out_data     Output: pointer to data (malloc'd, must be freed via tmsl_data_free).
 * @param out_data_len Output: data length in bytes.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 = success, 1 = not found/no match (or filler/deleted/expired), -1 = error.
 */
int tmsl_dataset_read_with_index_filter(void* dataset, int64_t timestamp,
                                        void* index_filter,
                                        int64_t* out_ts,
                                        unsigned char** out_data, size_t* out_data_len,
                                        char* err_buf, size_t err_buf_len);

/**
 * Read the record at the maximum written timestamp only when its index data
 * matches a compiled filter.
 *
 * Only the latest written timestamp is checked. The call does not search
 * backward to an earlier matching record, so a non-matching latest record
 * returns 1. A filter compiled for a different index_data_size is an error even
 * when the dataset is empty. On success the outputs follow
 * tmsl_dataset_read_with_index_filter; on a miss or error they are left
 * unchanged.
 *
 * @param dataset      Opaque dataset pointer.
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param out_ts       Output: actual timestamp of the record returned.
 * @param out_data     Output: pointer to data (malloc'd, free via tmsl_data_free).
 * @param out_data_len Output: data length in bytes.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 = success, 1 = not found/no match/empty/deleted latest, -1 = error.
 */
int tmsl_dataset_read_latest_with_index_filter(void* dataset,
                                               void* index_filter,
                                               int64_t* out_ts,
                                               unsigned char** out_data, size_t* out_data_len,
                                               char* err_buf, size_t err_buf_len);

/**
 * Check whether an exact timestamp has visible data matching a compiled filter.
 *
 * The timestamp is exact; negative values are valid business timestamps.
 * Expired timestamps, filler/deleted entries and non-matching index data return
 * false. A filter compiled for a different index_data_size is an error even
 * when the timestamp is absent or expired.
 *
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Timestamp to check.
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=false, 1=true, -1=error.
 */
int tmsl_dataset_read_exist_with_index_filter(void* dataset, int64_t timestamp,
                                              void* index_filter,
                                              char* err_buf, size_t err_buf_len);

/**
 * Read the logical data length for an exact timestamp whose index data matches
 * a compiled filter.
 *
 * A stored empty record is a success with `*out_len == 0`. A non-matching
 * filter or absent/expired timestamp returns 1. A filter compiled for a
 * different index_data_size is an error; on a miss or error `out_len` is left
 * unchanged.
 *
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Exact timestamp to read.
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param out_len      Output: data length (valid when return=0).
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=success (out_len valid), 1=not found/no match, -1=error.
 */
int tmsl_dataset_read_length_with_index_filter(void* dataset, int64_t timestamp,
                                               void* index_filter,
                                               uint32_t* out_len,
                                               char* err_buf, size_t err_buf_len);

/**
 * Compile a UTF-8 JSON index filter against a dataset.
 *
 * The JSON document is the shared wrapper index-filter grammar. Compilation is
 * explicit and dataset-bound: the returned opaque filter records the dataset's
 * index_data_size, so it can be reused across queries (and same-width datasets)
 * without reparsing. The filter does not borrow the dataset; the caller owns it
 * and must release it with tmsl_compiled_index_filter_free.
 * Unsigned B/H/I/L/Q fields accept $bitsAllClear, $bitsAllSet, $bitsAnyClear,
 * and $bitsAnySet with a nonnegative integer mask or an array of bit positions
 * (for example, {"<Q0":{"$bitsAllSet":[63]}}).
 *
 * @param dataset      Opaque dataset pointer.
 * @param json         Pointer to UTF-8 JSON bytes; may be NULL only when json_len is 0.
 * @param json_len     Byte count of the JSON document.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque compiled filter pointer, or NULL on invalid JSON, width, or input.
 */
void* tmsl_dataset_compile_index_filter(void* dataset, const char* json, size_t json_len,
                                        char* err_buf, size_t err_buf_len);

/**
 * Release a compiled index filter returned by tmsl_dataset_compile_index_filter.
 *
 * Safe to call with NULL. Query iterators keep their own reference, so freeing
 * the filter does not affect an iterator that has already been created.
 * @param index_filter Opaque compiled filter pointer.
 */
void tmsl_compiled_index_filter_free(void* index_filter);

/**
 * Compile a fixed-length index layout against a dataset's index_data_size.
 *
 * The format is the shared Rust index-struct grammar: an optional leading
 * '>' (big-endian, default) or '<' (little-endian) followed by type codes.
 * The returned opaque handle is independent of the dataset: encode/decode keep
 * working after the dataset closes. The caller owns it and must release it with
 * tmsl_compiled_index_struct_free.
 *
 * A non-empty format pointer must cover format_len readable bytes. Only NULL,
 * length and layout validity are checked; pointer provenance cannot be
 * validated at the ABI boundary.
 *
 * @param dataset       Opaque dataset pointer.
 * @param format        Pointer to ASCII format bytes; may be NULL only when format_len is 0.
 * @param format_len    Byte count of the format.
 * @param err_buf       Buffer for error message.
 * @param err_buf_len   Length of error buffer.
 * @return Opaque compiled struct pointer, or NULL on invalid format/width/input.
 */
void* tmsl_dataset_compile_index_struct(void* dataset, const char* format, size_t format_len,
                                        char* err_buf, size_t err_buf_len);

/**
 * Encode tagged values into exactly the compiled layout's index_data_size.
 *
 * Values are validated in order and the encoded buffer is published only after
 * every value has been converted and encoded, so an error never returns a
 * partial result. The success buffer is malloc'd and must be freed with
 * tmsl_data_free.
 *
 * A non-empty values pointer must be correctly aligned and cover values_count
 * readable TmslIndexStructValue entries; count arithmetic and alignment are
 * checked, but pointer provenance cannot be. The output slots must be aligned,
 * writable, and non-overlapping (out_data and out_data_len must not share or
 * partially overlap storage); adjacent slots are allowed. On error the output
 * slots are untouched.
 *
 * @param compiled       Opaque struct from tmsl_dataset_compile_index_struct.
 * @param values         Tagged values; may be NULL only when values_count is 0.
 * @param values_count   Number of tagged values.
 * @param out_data       Output: malloc'd encoded bytes (free with tmsl_data_free).
 *                      May be NULL on an empty layout, with *out_data_len = 0.
 * @param out_data_len   Output: encoded byte count.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 on success, -1 on error (outputs untouched).
 */
int tmsl_compiled_index_struct_encode(void* compiled, const TmslIndexStructValue* values,
                                      size_t values_count, unsigned char** out_data,
                                      size_t* out_data_len, char* err_buf, size_t err_buf_len);

/**
 * Decode index bytes that are exactly the compiled layout's index_data_size.
 *
 * The returned array is published only after the whole buffer decodes, so an
 * error never returns a partial result. A zero-field layout publishes NULL with
 * *out_count = 0. Release with tmsl_index_struct_values_free.
 *
 * A non-empty index_data pointer must cover index_data_len readable bytes;
 * length is checked, but pointer provenance cannot be. The output slots must be
 * aligned, writable, and non-overlapping (out_values and out_count must not
 * share or partially overlap storage); adjacent slots are allowed. On error the
 * output slots are untouched.
 *
 * @param compiled        Opaque struct from tmsl_dataset_compile_index_struct.
 * @param index_data      Pointer to index bytes; may be NULL only when index_data_len is 0.
 * @param index_data_len  Byte count of index_data.
 * @param out_values      Output: malloc'd tagged value array (may be NULL with count 0).
 * @param out_count       Output: decoded value count.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error (outputs untouched).
 */
int tmsl_compiled_index_struct_decode(void* compiled, const unsigned char* index_data,
                                      size_t index_data_len, TmslIndexStructValue** out_values,
                                      size_t* out_count, char* err_buf, size_t err_buf_len);

/**
 * Release a compiled index struct returned by tmsl_dataset_compile_index_struct.
 *
 * Safe to call with NULL. The handle does not own or borrow the dataset, so
 * freeing it is independent of dataset lifetime.
 * @param compiled Opaque compiled struct pointer.
 */
void tmsl_compiled_index_struct_free(void* compiled);

/**
 * Free a tagged value array returned by tmsl_compiled_index_struct_decode.
 *
 * Safe to call with NULL. The array is one malloc block; values contain no
 * inner allocations.
 * @param values Pointer returned by tmsl_compiled_index_struct_decode.
 * @param count  Number of values in the array (may be 0).
 */
void tmsl_index_struct_values_free(TmslIndexStructValue* values, size_t count);

/**
 * Query records in a time range.
 *
 * The iterator owns a snapshot of matching index entries captured at query
 * creation time. Data payload is still read lazily by tmsl_iter_next.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque iterator pointer, or NULL on error.
 */
void* tmsl_dataset_query(void* dataset, int64_t start_ts, int64_t end_ts,
                         char* err_buf, size_t err_buf_len);

/**
 * Query records in a time range, keeping only entries whose index_data matches.
 *
 * Same projection, ordering and lazy-read contract as tmsl_dataset_query, but
 * only matching entries are returned. The filter must have been compiled for
 * this dataset's index_data_size; a width mismatch is an error even for an empty
 * range. The iterator retains its own filter reference, so the caller may free
 * the compiled filter right after this call returns.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque iterator pointer, or NULL on error.
 */
void* tmsl_dataset_query_with_index_filter(void* dataset, int64_t start_ts, int64_t end_ts,
                                           void* index_filter,
                                           char* err_buf, size_t err_buf_len);

/**
 * Get the next record from the iterator.
 * @param iter         Opaque iterator pointer.
 * @param out_ts       Output: timestamp.
 * @param out_data     Output: pointer to data (malloc'd, must be freed).
 * @param out_data_len Output: data length.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 = success (data available), 1 = exhausted, -1 = error.
 */
int tmsl_iter_next(void* iter, int64_t* out_ts, unsigned char** out_data,
                   size_t* out_data_len, char* err_buf, size_t err_buf_len);

/**
 * Free data returned by tmsl_dataset_read, tmsl_dataset_read_latest,
 * tmsl_dataset_read_with_index_data, tmsl_dataset_read_latest_with_index_data,
 * tmsl_dataset_read_index_data, tmsl_dataset_read_latest_index_data,
 * tmsl_dataset_count_by_period, tmsl_dataset_count_by_period_with_index_filter,
 * tmsl_iter_next, tmsl_queue_poll, or tmsl_compiled_index_struct_encode.
 * Tagged value arrays from tmsl_compiled_index_struct_decode use
 * tmsl_index_struct_values_free instead.
 * @param data         Pointer returned by a timslite FFI read/query/count/queue/encode API.
 */
void tmsl_data_free(void* data);

/**
 * Free data returned by tmsl_iter_next.
 * Compatibility alias for tmsl_data_free.
 * @param data         Pointer from tmsl_iter_next.
 */
void tmsl_iter_free_data(unsigned char* data);

/**
 * Close and free an iterator.
 * @param iter         Opaque iterator pointer.
 */
void tmsl_iter_close(void* iter);

/**
 * Reverse the iteration direction of a query iterator.
 * @param iter         Opaque iterator pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_iter_reverse(void* iter, char* err_buf, size_t err_buf_len);

/**
 * Skip the next count entries in the iteration.
 * @param iter         Opaque iterator pointer.
 * @param count        Number of entries to skip.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_iter_skip(void* iter, size_t count, char* err_buf, size_t err_buf_len);

/**
 * Collect all remaining entries from the iterator into an array.
 * The iterator is consumed and must not be used after this call.
 * @param iter         Opaque iterator pointer.
 * @param out_array    Output: pointer to malloc'd array of TmslDataEntry.
 * @param out_array_len Output: number of entries in the array.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error. Caller must free with tmsl_data_entry_array_free.
 */
int tmsl_iter_collect_all(void* iter, TmslDataEntry** out_array, size_t* out_array_len,
                          char* err_buf, size_t err_buf_len);

/**
 * Collect up to count entries from the iterator into an array.
 * The iterator is consumed and must not be used after this call.
 * @param iter         Opaque iterator pointer.
 * @param count        Maximum number of entries to collect.
 * @param out_array    Output: pointer to malloc'd array of TmslDataEntry.
 * @param out_array_len Output: number of entries in the array.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error. Caller must free with tmsl_data_entry_array_free.
 */
int tmsl_iter_collect_take(void* iter, size_t count, TmslDataEntry** out_array, size_t* out_array_len,
                           char* err_buf, size_t err_buf_len);

/**
 * Free an array of TmslDataEntry returned by tmsl_iter_collect_all or tmsl_iter_collect_take.
 * @param array        Pointer to the array.
 * @param len          Number of entries in the array.
 */
void tmsl_data_entry_array_free(TmslDataEntry* array, size_t len);

/* Lightweight Read Operations */

/**
 * Check if visible data exists for a timestamp.
 * The timestamp is exact; negative values are valid business timestamps.
 * Expired timestamps and filler/deleted entries return false.
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Timestamp to check.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=false, 1=true, -1=error.
 */
int tmsl_dataset_read_exist(void* dataset, int64_t timestamp,
                            char* err_buf, size_t err_buf_len);

/**
 * Check visible data existence in [start_ts, end_ts].
 * Returns bitmap via out_bitmap (allocated with malloc, caller frees with tmsl_data_free).
 * Bit i represents (start_ts + i): 1=visible data exists, 0=not found/expired/filler.
 * The returned bitmap is capped at 4 MiB; larger ranges return an error.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param out_bitmap   Output: pointer to bitmap data.
 * @param out_bitmap_len Output: bitmap byte count.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_query_exist(void* dataset, int64_t start_ts, int64_t end_ts,
                             unsigned char** out_bitmap, size_t* out_bitmap_len,
                             char* err_buf, size_t err_buf_len);

/**
 * Query existence for timestamps in [start_ts, end_ts], keeping only entries
 * whose index_data matches.
 *
 * Uses the same bitmap layout as tmsl_dataset_query_exist: bit i still maps to
 * start_ts + i; non-matching entries stay 0. A filter compiled for a different
 * index_data_size is an error, even for an empty range.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param out_bitmap   Output: pointer to bitmap data.
 * @param out_bitmap_len Output: bitmap byte count.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_query_exist_with_index_filter(void* dataset, int64_t start_ts, int64_t end_ts,
                                               void* index_filter,
                                               unsigned char** out_bitmap, size_t* out_bitmap_len,
                                               char* err_buf, size_t err_buf_len);

/**
 * Read the logical data length for a timestamp.
 * The timestamp is exact; negative values are valid business timestamps.
 * @param dataset      Opaque dataset pointer.
 * @param timestamp    Timestamp to read.
 * @param out_len      Output: data length (valid when return=0).
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=success (out_len valid), 1=not found, -1=error.
 */
int tmsl_dataset_read_length(void* dataset, int64_t timestamp,
                             uint32_t* out_len,
                             char* err_buf, size_t err_buf_len);

/**
 * Count visible records in the inclusive timestamp range [start_ts, end_ts].
 *
 * Counts only visible index entries and does not read data segments. An empty,
 * reversed or out-of-retention range succeeds with `*out_count == 0`; zero
 * matches is not an error. `out_count` is required: it must be non-null and
 * correctly aligned, and is written only on success. On failure it is left
 * unchanged.
 *
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive); negative values are exact.
 * @param end_ts       End timestamp (inclusive).
 * @param out_count    Required output: number of visible records.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=success with out_count written, -1=error (out_count unchanged).
 */
int tmsl_dataset_count(void* dataset, int64_t start_ts, int64_t end_ts,
                       size_t* out_count,
                       char* err_buf, size_t err_buf_len);

/**
 * Count visible records in the inclusive timestamp range [start_ts, end_ts]
 * whose index data matches a compiled filter.
 *
 * Counts only visible index entries and does not read data segments. An empty,
 * reversed or out-of-retention range succeeds with `*out_count == 0`; zero
 * matches is not an error. A filter compiled for a different index_data_size is
 * an error even for an empty range. `out_count` is required: it must be
 * non-null and correctly aligned, and is written only on success. On failure it
 * is left unchanged.
 *
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive); negative values are exact.
 * @param end_ts       End timestamp (inclusive).
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param out_count    Required output: number of matching visible records.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=success with out_count written, -1=error (out_count unchanged).
 */
int tmsl_dataset_count_with_index_filter(void* dataset, int64_t start_ts, int64_t end_ts,
                                         void* index_filter,
                                         size_t* out_count,
                                         char* err_buf, size_t err_buf_len);

/**
 * Count visible records by period in the inclusive timestamp range
 * [start_ts, end_ts].
 *
 * Counts only visible index entries and does not read data segments. Returns a
 * caller-owned array of TmslPeriodCount rows in ascending period_start order
 * with empty periods omitted; period starts are aligned to zero so negative
 * timestamps round down. The length is in elements, not bytes. Free a non-null
 * array with tmsl_data_free.
 *
 * `period` must be positive; a non-positive period, an unrepresentable period
 * start, or any other failure returns -1. An empty, reversed or
 * out-of-retention range is success and writes `*out_array == NULL` and
 * `*out_array_len == 0`. `out_array` and `out_array_len` are required,
 * correctly aligned, writable slots, disjoint from each other and from the
 * error buffer; on failure both are left unchanged.
 *
 * @param dataset        Opaque dataset pointer.
 * @param start_ts       Start timestamp (inclusive); negative values are exact.
 * @param end_ts         End timestamp (inclusive).
 * @param period         Positive bucket width in timestamp units.
 * @param out_array      Required output: malloc'd TmslPeriodCount array, or NULL when empty.
 * @param out_array_len  Required output: element count.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0=success with outputs written, -1=error (outputs unchanged).
 */
int tmsl_dataset_count_by_period(void* dataset, int64_t start_ts, int64_t end_ts,
                                 int64_t period,
                                 TmslPeriodCount** out_array, size_t* out_array_len,
                                 char* err_buf, size_t err_buf_len);

/**
 * Count visible records by period in [start_ts, end_ts] whose index data
 * matches a compiled filter.
 *
 * Same result shape, ordering, zero alignment and ownership as
 * tmsl_dataset_count_by_period. A filter compiled for a different
 * index_data_size is an error, even for an empty or reversed range.
 * `out_array` and `out_array_len` are required, correctly aligned, writable
 * slots, disjoint from each other and from the error buffer. On failure both
 * are left unchanged. An empty success
 * writes `*out_array == NULL` and `*out_array_len == 0`.
 *
 * @param dataset        Opaque dataset pointer.
 * @param start_ts       Start timestamp (inclusive); negative values are exact.
 * @param end_ts         End timestamp (inclusive).
 * @param period         Positive bucket width in timestamp units.
 * @param index_filter   Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param out_array      Required output: malloc'd TmslPeriodCount array, or NULL when empty.
 * @param out_array_len  Required output: element count.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0=success with outputs written, -1=error (outputs unchanged).
 */
int tmsl_dataset_count_by_period_with_index_filter(
    void* dataset, int64_t start_ts, int64_t end_ts, int64_t period,
    void* index_filter, TmslPeriodCount** out_array, size_t* out_array_len,
    char* err_buf, size_t err_buf_len);

/**
 * Query data lengths for timestamps in [start_ts, end_ts].
 * Returns array of TmslLengthEntry values via out_array (allocated with malloc).
 * TmslLengthEntry uses normal C struct layout, not packed layout:
 * sizeof(TmslLengthEntry) == 16 and alignment == 8 on supported ABIs.
 * out_array_len is the number of TmslLengthEntry elements, not a byte count.
 * The trailing padding bytes after data_len are not data.
 * Caller frees with tmsl_data_free.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param out_array    Output: pointer to TmslLengthEntry array.
 * @param out_array_len Output: element count.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_query_length(void* dataset, int64_t start_ts, int64_t end_ts,
                              TmslLengthEntry** out_array, size_t* out_array_len,
                              char* err_buf, size_t err_buf_len);

/**
 * Query record lengths in [start_ts, end_ts], keeping only entries whose
 * index_data matches.
 *
 * Same result shape and ordering as tmsl_dataset_query_length. Only matching
 * entries read record lengths. A filter compiled for a different
 * index_data_size is an error, even for an empty range.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param out_array    Output: pointer to TmslLengthEntry array.
 * @param out_array_len Output: element count.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_query_length_with_index_filter(void* dataset, int64_t start_ts, int64_t end_ts,
                                                void* index_filter,
                                                TmslLengthEntry** out_array, size_t* out_array_len,
                                                char* err_buf, size_t err_buf_len);

/**
 * Create a query length iterator for lazy data length iteration.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque iterator pointer, or NULL on error.
 */
void* tmsl_dataset_query_length_iter(void* dataset, int64_t start_ts, int64_t end_ts,
                                     char* err_buf, size_t err_buf_len);

/**
 * Create a filtered lazy data length iterator.
 *
 * Same lifecycle and iteration contract as tmsl_dataset_query_length_iter, but
 * only matching entries are yielded. The iterator retains its own filter
 * reference, so the caller may free the compiled filter after this call.
 * @param dataset      Opaque dataset pointer.
 * @param start_ts     Start timestamp (inclusive).
 * @param end_ts       End timestamp (inclusive).
 * @param index_filter Opaque compiled filter from tmsl_dataset_compile_index_filter.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque iterator pointer, or NULL on error.
 */
void* tmsl_dataset_query_length_iter_with_index_filter(void* dataset, int64_t start_ts, int64_t end_ts,
                                                       void* index_filter,
                                                       char* err_buf, size_t err_buf_len);

/**
 * Get next data length from query length iterator.
 * @param iter         Opaque iterator pointer.
 * @param out_ts       Output: timestamp (valid when return=0).
 * @param out_len      Output: data length (valid when return=0).
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0=success, 1=done, -1=error.
 */
int tmsl_length_iter_next(void* iter, int64_t* out_ts, uint32_t* out_len,
                          char* err_buf, size_t err_buf_len);

/**
 * Close and free a length iterator returned by tmsl_dataset_query_length_iter.
 * @param iter         Opaque length iterator pointer.
 */
void tmsl_length_iter_close(void* iter);

/**
 * Reverse the iteration direction of a query length iterator.
 * @param iter         Opaque iterator pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_length_iter_reverse(void* iter, char* err_buf, size_t err_buf_len);

/**
 * Skip the next count entries in the length iteration.
 * @param iter         Opaque iterator pointer.
 * @param count        Number of entries to skip.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_length_iter_skip(void* iter, size_t count, char* err_buf, size_t err_buf_len);

/**
 * Collect all remaining length entries from the iterator into an array.
 * The iterator is consumed and must not be used after this call.
 * @param iter         Opaque iterator pointer.
 * @param out_array    Output: pointer to malloc'd array of TmslLengthEntry.
 * @param out_array_len Output: number of entries in the array.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error. Caller frees with tmsl_data_free.
 */
int tmsl_length_iter_collect_all(void* iter, TmslLengthEntry** out_array, size_t* out_array_len,
                                 char* err_buf, size_t err_buf_len);

/**
 * Collect up to count length entries from the iterator into an array.
 * The iterator is consumed and must not be used after this call.
 * @param iter         Opaque iterator pointer.
 * @param count        Maximum number of entries to collect.
 * @param out_array    Output: pointer to malloc'd array of TmslLengthEntry.
 * @param out_array_len Output: number of entries in the array.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error. Caller frees with tmsl_data_free.
 */
int tmsl_length_iter_collect_take(void* iter, size_t count, TmslLengthEntry** out_array, size_t* out_array_len,
                                  char* err_buf, size_t err_buf_len);

/* Dataset Dictionary API */

/**
 * Open (or reuse) a named dataset dictionary.
 *
 * Dictionaries assign stable uint32_t IDs to a bounded set of rarely changing
 * business keys. Each dictionary persists under the dataset type directory and
 * allocates IDs from 1 independently. On a writable store a missing dictionary
 * file is created; on a read-only store a missing dictionary returns an error
 * and is never created.
 *
 * The returned handle is independent of the dataset: closing the dataset
 * invalidates the handle's operations (they then fail with an error), but the
 * handle must still be released separately with
 * tmsl_dataset_dictionary_close. Releasing the handle does not close the
 * dataset.
 *
 * @param dataset         Opaque dataset pointer from tmsl_dataset_create/open.
 * @param dictionary_name Dictionary name (path-safe [0-9A-Za-z_-]+, <=255 bytes).
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return Opaque dictionary handle, or NULL on error.
 */
void* tmsl_dataset_dictionary_open(void* dataset, const char* dictionary_name,
                                   char* err_buf, size_t err_buf_len);

/**
 * Return the stable ID for a UTF-8 key, allocating one on a writable dictionary
 * when the key is unknown.
 *
 * `key` is length-delimited UTF-8 and may contain embedded NUL bytes; the bytes
 * are not treated as a C string. Empty keys, and keys containing ',' or CR/LF,
 * are rejected. On a read-only dictionary an unknown key returns an error and
 * allocates nothing. On success `*out_identifier` is written and 0 is returned;
 * on failure it is left untouched.
 *
 * @param dictionary     Opaque dictionary handle.
 * @param key            Key bytes (may contain embedded NUL).
 * @param key_len        Number of key bytes.
 * @param out_identifier Output: assigned stable ID.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_dictionary_key_identifier(void* dictionary, const unsigned char* key,
                                           size_t key_len, uint32_t* out_identifier,
                                           char* err_buf, size_t err_buf_len);

/**
 * List every dictionary key in ascending ID order.
 *
 * On success `*out_keys` points to a caller-owned array of `*out_count` entries
 * and the call returns 0. Each entry carries its stable `identifier` and
 * length-delimited UTF-8 key bytes (not NUL-terminated, embedded NUL allowed).
 * On failure no output is published. Free the result with
 * tmsl_dataset_dictionary_keys_free.
 *
 * @param dictionary  Opaque dictionary handle.
 * @param out_keys    Output: array of keys.
 * @param out_count   Output: number of keys.
 * @param err_buf     Buffer for error message.
 * @param err_buf_len Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_dataset_dictionary_list_keys(void* dictionary, TmslDictionaryKey** out_keys,
                                      size_t* out_count, char* err_buf, size_t err_buf_len);

/**
 * Free a key array returned by tmsl_dataset_dictionary_list_keys.
 *
 * Safe to call with NULL (does nothing).
 */
void tmsl_dataset_dictionary_keys_free(TmslDictionaryKey* keys, size_t count);

/**
 * Release a dictionary handle. Does not close the owning dataset.
 *
 * @return 0 on success, -1 on error (for example a NULL handle).
 */
int tmsl_dataset_dictionary_close(void* dictionary, char* err_buf, size_t err_buf_len);

/* Queue API */

/**
 * Open the queue subsystem for a dataset.
 *
 * The dataset argument is the opaque pointer returned by tmsl_dataset_create or
 * tmsl_dataset_open. Journal queues use the dedicated tmsl_journal_queue_* API.
 *
 * @param dataset      Opaque dataset pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque queue handle (>0), or 0 on error.
 */
size_t tmsl_queue_open(void* dataset, char* err_buf, size_t err_buf_len);

/**
 * Close a queue handle.
 *
 * Closes the underlying dataset queue and invalidates all FFI consumer handles
 * opened from this queue.
 *
 * @param queue_handle Queue handle returned by tmsl_queue_open.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_queue_close(size_t queue_handle, char* err_buf, size_t err_buf_len);

/**
 * List current consumer group names for a dataset queue.
 *
 * This only lists state file directory entries; it does not open or validate
 * the state files.
 *
 * @param queue_handle Queue handle returned by tmsl_queue_open.
 * @param out_names    Written with a malloc'd array of malloc'd C strings.
 * @param out_count    Written with the number of names.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error. Caller must free with tmsl_free_string_array.
 */
int tmsl_queue_get_consumer_group_names(size_t queue_handle,
                                        char*** out_names,
                                        uint32_t* out_count,
                                        char* err_buf, size_t err_buf_len);

/**
 * Open or create a queue consumer group.
 *
 * group_name must match ^[0-9A-Za-z_-]+$ and be at most 255 bytes.
 *
 * @param queue_handle Queue handle returned by tmsl_queue_open.
 * @param group_name   Consumer group name.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque consumer handle (>0), or 0 on error.
 */
size_t tmsl_queue_consumer_open(size_t queue_handle, const char* group_name,
                                char* err_buf, size_t err_buf_len);

/**
 * Open or create a queue consumer group with explicit retry configuration.
 *
 * Passing config = NULL is equivalent to tmsl_queue_consumer_open.
 *
 * @param queue_handle Queue handle returned by tmsl_queue_open.
 * @param group_name   Consumer group name.
 * @param config       Versioned config pointer, or NULL for defaults.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque consumer handle (>0), or 0 on error.
 */
size_t tmsl_queue_consumer_open_with_config(size_t queue_handle,
                                            const char* group_name,
                                            const TmslQueueConsumerConfigFFI* config,
                                            char* err_buf, size_t err_buf_len);

/**
 * Drop a consumer group and invalidate matching FFI consumer handles.
 *
 * @param queue_handle    Queue handle returned by tmsl_queue_open.
 * @param consumer_handle Consumer handle returned by tmsl_queue_consumer_open.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_queue_consumer_drop(size_t queue_handle, size_t consumer_handle,
                             char* err_buf, size_t err_buf_len);

/**
 * Push data into a normal dataset queue.
 *
 * This assigns timestamp = latest_written_timestamp + 1.
 *
 * @param queue_handle Queue handle returned by tmsl_queue_open.
 * @param data         Data bytes.
 * @param data_len     Data length.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Assigned timestamp on success, -1 on error.
 */
int64_t tmsl_queue_push(size_t queue_handle, const unsigned char* data,
                        size_t data_len, char* err_buf, size_t err_buf_len);

/**
 * Poll data from a queue consumer.
 *
 * On success, allocates out_data via malloc. Caller must free it with
 * tmsl_data_free.
 *
 * @param consumer_handle Consumer handle returned by tmsl_queue_consumer_open.
 * @param timeout_ms      Timeout in milliseconds. <=0 performs a nonblocking poll.
 * @param out_timestamp   Output timestamp.
 * @param out_data        Output data pointer.
 * @param out_data_len    Output data length.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 = success, -2 = timeout/no data, -1 = error.
 */
int tmsl_queue_poll(size_t consumer_handle, int64_t timeout_ms,
                    int64_t* out_timestamp, unsigned char** out_data,
                    size_t* out_data_len, char* err_buf, size_t err_buf_len);

/**
 * Ack a previously polled queue record.
 *
 * @param consumer_handle Consumer handle returned by tmsl_queue_consumer_open.
 * @param timestamp       Timestamp to ack.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_queue_ack(size_t consumer_handle, int64_t timestamp,
                   char* err_buf, size_t err_buf_len);

/**
 * Register or clear a lightweight wake callback for a queue consumer.
 *
 * The callback is invoked synchronously after data waiters are notified. It is
 * best-effort, may be skipped or repeated, and must only wake external
 * processing. Pass callback = NULL to clear the callback.
 *
 * @param consumer_handle Consumer handle returned by tmsl_queue_consumer_open.
 * @param callback        Wake callback, or NULL to clear. Passing a non-NULL
 *                        callback while one is already registered for this
 *                        consumer returns -1 and keeps the old callback.
 * @param userdata        Opaque pointer passed to callback.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_queue_consumer_poll_callback(size_t consumer_handle,
                                      TmslQueuePollCallback callback,
                                      void* userdata,
                                      char* err_buf, size_t err_buf_len);

/**
 * Flush a queue consumer group's state file.
 *
 * @param consumer_handle Consumer handle returned by tmsl_queue_consumer_open.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_queue_consumer_flush(size_t consumer_handle,
                              char* err_buf, size_t err_buf_len);

/**
 * Close a queue consumer group and invalidate all matching FFI handles.
 *
 * Any unacknowledged pending entries are released for redelivery when the
 * group is opened again.
 *
 * @param queue_handle    Queue handle returned by tmsl_queue_open.
 * @param consumer_handle Consumer handle returned by tmsl_queue_consumer_open.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_queue_consumer_close(size_t queue_handle, size_t consumer_handle,
                              char* err_buf, size_t err_buf_len);

/**
 * Inspect a queue consumer group's public configuration and durable state.
 *
 * On success, nested strings/arrays are allocated by the library and must be
 * released with tmsl_queue_consumer_inspect_result_free.
 *
 * @param consumer_handle Consumer handle returned by tmsl_queue_consumer_open.
 * @param out_result      Output inspect result.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_queue_consumer_inspect(size_t consumer_handle,
                                TmslQueueConsumerInspectResultFFI* out_result,
                                char* err_buf, size_t err_buf_len);

/* Journal API */

/**
 * Return the latest journal sequence.
 *
 * The journal sequence is one-based. On success, out_sequence is set to 0 when
 * the journal is empty.
 *
 * @param store        Opaque store pointer.
 * @param out_sequence Output latest sequence, or 0 when empty.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_journal_latest_sequence(void* store, int64_t* out_sequence,
                                 char* err_buf, size_t err_buf_len);

/**
 * Read one encoded journal record by sequence.
 *
 * On success, allocates out_data via malloc. Caller must free it with
 * tmsl_data_free.
 *
 * @param store          Opaque store pointer.
 * @param sequence       Journal sequence to read.
 * @param out_sequence   Output actual sequence.
 * @param out_data       Output encoded journal record.
 * @param out_data_len   Output record length.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 = found, 1 = not found, -1 = error.
 */
int tmsl_journal_read(void* store, int64_t sequence, int64_t* out_sequence,
                      unsigned char** out_data, size_t* out_data_len,
                      char* err_buf, size_t err_buf_len);

/**
 * Query encoded journal records by inclusive sequence range.
 *
 * @param store          Opaque store pointer.
 * @param start_sequence Start sequence, inclusive.
 * @param end_sequence   End sequence, inclusive.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return Opaque journal iterator pointer, or NULL on error.
 */
void* tmsl_journal_query(void* store, int64_t start_sequence, int64_t end_sequence,
                         char* err_buf, size_t err_buf_len);

/**
 * Get the next encoded journal record from a journal iterator.
 *
 * On success, allocates out_data via malloc. Caller must free it with
 * tmsl_data_free.
 *
 * @param iter           Opaque journal iterator pointer.
 * @param out_sequence   Output journal sequence.
 * @param out_data       Output encoded journal record.
 * @param out_data_len   Output record length.
 * @param err_buf        Buffer for error message.
 * @param err_buf_len    Length of error buffer.
 * @return 0 = success, 1 = done, -1 = error.
 */
int tmsl_journal_iter_next(void* iter, int64_t* out_sequence,
                           unsigned char** out_data, size_t* out_data_len,
                           char* err_buf, size_t err_buf_len);

/**
 * Close and free a journal iterator.
 */
void tmsl_journal_iter_close(void* iter);

/**
 * Open the built-in journal queue.
 *
 * @param store        Opaque store pointer.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque journal queue handle (>0), or 0 on error.
 */
size_t tmsl_journal_queue_open(void* store, char* err_buf, size_t err_buf_len);

/**
 * Close a journal queue handle and invalidate its consumers.
 *
 * @param queue_handle Journal queue handle.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_journal_queue_close(size_t queue_handle, char* err_buf, size_t err_buf_len);

/**
 * Open or create a journal queue consumer group.
 *
 * group_name must match ^[0-9A-Za-z_-]+$ and be at most 255 bytes.
 *
 * @param queue_handle Journal queue handle.
 * @param group_name   Consumer group name.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque consumer handle (>0), or 0 on error.
 */
size_t tmsl_journal_queue_consumer_open(size_t queue_handle, const char* group_name,
                                        char* err_buf, size_t err_buf_len);

/**
 * Open or create a journal queue consumer group with explicit retry configuration.
 *
 * Passing config = NULL is equivalent to tmsl_journal_queue_consumer_open.
 *
 * @param queue_handle Journal queue handle.
 * @param group_name   Consumer group name.
 * @param config       Versioned config pointer, or NULL for defaults.
 * @param err_buf      Buffer for error message.
 * @param err_buf_len  Length of error buffer.
 * @return Opaque consumer handle (>0), or 0 on error.
 */
size_t tmsl_journal_queue_consumer_open_with_config(
    size_t queue_handle,
    const char* group_name,
    const TmslQueueConsumerConfigFFI* config,
    char* err_buf,
    size_t err_buf_len);

/**
 * Poll data from a journal queue consumer.
 *
 * On success, allocates out_data via malloc. Caller must free it with
 * tmsl_data_free.
 *
 * @param consumer_handle Journal consumer handle.
 * @param timeout_ms      Timeout in milliseconds. <=0 performs a nonblocking poll.
 * @param out_sequence    Output journal sequence.
 * @param out_data        Output encoded journal record.
 * @param out_data_len    Output record length.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 = success, -2 = timeout/no data, -1 = error.
 */
int tmsl_journal_queue_poll(size_t consumer_handle, int64_t timeout_ms,
                            int64_t* out_sequence, unsigned char** out_data,
                            size_t* out_data_len, char* err_buf, size_t err_buf_len);

/**
 * Ack a previously polled journal queue record.
 *
 * @param consumer_handle Journal consumer handle.
 * @param sequence        Journal sequence to ack.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_journal_queue_ack(size_t consumer_handle, int64_t sequence,
                           char* err_buf, size_t err_buf_len);

/**
 * Register or clear a lightweight wake callback for a journal queue consumer.
 *
 * The callback is invoked synchronously after journal data waiters are
 * notified. It is best-effort, may be skipped or repeated, and must only wake
 * external processing. Pass callback = NULL to clear the callback.
 *
 * @param consumer_handle Journal consumer handle.
 * @param callback        Wake callback, or NULL to clear. Passing a non-NULL
 *                        callback while one is already registered for this
 *                        consumer returns -1 and keeps the old callback.
 * @param userdata        Opaque pointer passed to callback.
 * @param err_buf         Buffer for error message.
 * @param err_buf_len     Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_journal_queue_consumer_poll_callback(size_t consumer_handle,
                                              TmslQueuePollCallback callback,
                                              void* userdata,
                                              char* err_buf, size_t err_buf_len);

/* ─── Dataset Inspect ─────────────────────────────────────────────────── */

/**
 * Dataset immutable configuration info.
 */
typedef struct TmslDataSetInfo {
    char* name;                       /**< Dataset name (caller must free) */
    char* dataset_type;               /**< Dataset type (caller must free) */
    char* base_dir;                   /**< Dataset directory path (caller must free) */
    uint64_t identifier;              /**< Store-assigned numeric dataset identifier */
    uint64_t data_segment_size;       /**< Data segment file size limit (bytes) */
    uint64_t index_segment_size;      /**< Index segment file size limit (bytes) */
    uint64_t initial_data_segment_size; /**< Initial data segment file size (bytes) */
    uint64_t initial_index_segment_size; /**< Initial index segment file size (bytes) */
    uint8_t compress_type;            /**< Compression algorithm type (0=zstd, 1=deflate) */
    uint8_t compress_level;           /**< Compression level (0-9) */
    uint8_t index_continuous;         /**< Index mode: 0=sparse, 1=continuous */
    uint64_t retention_window;        /**< Data retention window (0=no limit) */
    uint64_t timestamp_units_per_seconds; /**< Timestamp units per Unix second (0=legacy retention) */
    uint32_t index_data_size;         /**< Immutable custom index bytes per entry (0=core only) */
    uint8_t enable_journal;           /**< Whether this dataset records journal entries */
    int64_t create_time;              /**< Dataset creation time (Unix milliseconds) */
} TmslDataSetInfo;

/**
 * Dataset mutable state info.
 */
typedef struct TmslDataSetState {
    uint8_t has_latest_written_timestamp; /**< Whether latest_written_timestamp is valid */
    int64_t latest_written_timestamp; /**< Highest written timestamp */
    uint32_t open_data_segments;      /**< Number of currently open data segments */
    uint32_t data_segments;           /**< Total number of data segments */
    uint64_t total_record_count;      /**< Total record count across all data segments */
    uint64_t total_data_size;         /**< Total used space across all data segments (bytes) */
    uint64_t total_uncompressed_size; /**< Total uncompressed size across all data segments (bytes) */
    uint64_t total_invalid_record_count; /**< Total invalid record count across all data segments */
    uint8_t has_min_timestamp;        /**< Whether min_timestamp is valid */
    int64_t min_timestamp;            /**< Global minimum timestamp from the index-visible range */
    uint8_t has_max_timestamp;        /**< Whether max_timestamp is valid */
    int64_t max_timestamp;            /**< Global maximum timestamp from the index-visible range */
    uint32_t open_index_segments;     /**< Number of currently open index segments */
    uint32_t index_segments;          /**< Total number of index segments */
    uint32_t pending_index_entries;   /**< Number of in-memory buffered index entries */
    uint8_t has_base_timestamp;       /**< Whether base_timestamp is valid */
    int64_t base_timestamp;           /**< Index base timestamp */
    uint8_t read_only;                /**< Whether the dataset is in read-only mode */
    uint8_t has_block_cache;          /**< Whether BlockCache is enabled */
    uint8_t has_journal;              /**< Whether Journal is enabled */
    uint8_t has_queue;                /**< Whether the dataset has an associated Queue */
    uint32_t queue_consumer_groups;   /**< Number of queue consumer groups */
} TmslDataSetState;

/**
 * Dataset inspect result.
 */
typedef struct TmslInspectResult {
    TmslDataSetInfo info;   /**< Immutable configuration info */
    TmslDataSetState state; /**< Mutable current state */
} TmslInspectResult;

/**
 * Get detailed info and state of a dataset.
 *
 * On success writes the inspect result to `out_result`. Caller must free with
 * `tmsl_free_inspect_result`.
 *
 * @param store         Opaque store pointer.
 * @param name          Dataset name.
 * @param dataset_type  Dataset type.
 * @param out_result    Written with the inspect result.
 * @param err_buf       Buffer for error message.
 * @param err_buf_len   Length of error buffer.
 * @return 0 on success, -1 on error.
 */
int tmsl_store_inspect_dataset(void* store,
                                const char* name,
                                const char* dataset_type,
                                TmslInspectResult* out_result,
                                char* err_buf, size_t err_buf_len);

/**
 * Free the memory allocated by `tmsl_store_inspect_dataset`.
 *
 * This frees the strings in `info` (name, dataset_type, base_dir).
 *
 * @param result  Pointer to the inspect result to free.
 */
void tmsl_free_inspect_result(TmslInspectResult* result);

#ifdef __cplusplus
}
#endif

#endif /* TIMSLITE_H */
