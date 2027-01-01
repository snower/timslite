//! C ABI wrapper for the `timslite` Rust library.

use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_longlong, c_uchar, c_void};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use libc::{free, malloc};
use timslite::{
    DataSet, DataSetConfigBuilder, DataSetInspectResult, DatasetQueue,
    DatasetQueueConsumerInspectResult, DatasetQueueConsumer, IndexStructValue, JournalQueue,
    JournalQueueConsumer, QueueConsumerConfig, QueuePollCallback, Store, StoreConfig, TmslError,
};

const TMSL_STORE_CONFIG_FFI_VERSION: u32 = 5;
const TMSL_DATASET_CONFIG_FFI_VERSION: u32 = 5;
const TMSL_QUEUE_CONSUMER_CONFIG_FFI_VERSION: u32 = 1;

const TMSL_STORE_READ_ONLY_AUTO: u8 = 0;
const TMSL_STORE_READ_ONLY_FALSE: u8 = 1;
const TMSL_STORE_READ_ONLY_TRUE: u8 = 2;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslStoreConfigFFI {
    pub version: u32,
    pub flush_interval_ms: u64,
    pub idle_timeout_ms: u64,
    pub data_segment_size: u64,
    pub index_segment_size: u64,
    pub initial_data_segment_size: u64,
    pub initial_index_segment_size: u64,
    pub cache_max_memory: u64,
    pub cache_idle_timeout_ms: u64,
    pub compress_level: u8,
    pub compress_type: u8,
    pub retention_check_hour: u8,
    pub enable_background_thread: u8,
    pub enable_journal: u8,
    pub read_only_mode: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslDatasetConfigFFI {
    pub version: u32,
    pub data_segment_size: u64,
    pub index_segment_size: u64,
    pub initial_data_segment_size: u64,
    pub initial_index_segment_size: u64,
    pub retention_window: u64,
    pub timestamp_units_per_seconds: u64,
    pub compress_level: u8,
    pub compress_type: u8,
    pub index_continuous: u8,
    pub enable_journal: u8,
    pub index_data_size: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslQueueConsumerConfigFFI {
    pub version: u32,
    pub running_expired_seconds: u32,
    pub max_retry_count: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslQueueConsumerInfoFFI {
    pub group_name: *mut c_char,
    pub running_expired_seconds: u32,
    pub max_retry_count: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslQueueConsumerPendingEntryFFI {
    pub timestamp: i64,
    pub start_time: i64,
    pub status: u8,
    pub retry_count: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslQueueConsumerStateFFI {
    pub processed_ts: i64,
    pub pending_entries: *mut TmslQueueConsumerPendingEntryFFI,
    pub pending_entries_count: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslQueueConsumerInspectResultFFI {
    pub info: TmslQueueConsumerInfoFFI,
    pub state: TmslQueueConsumerStateFFI,
}

pub type TmslQueuePollCallback = Option<extern "C" fn(*mut c_void)>;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslLengthEntry {
    pub timestamp: i64,
    pub data_len: u32,
}

/// One non-empty period bucket returned by the period count APIs.
///
/// `period_start` is aligned to zero (negative timestamps round down), and
/// rows are ordered by ascending `period_start`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslPeriodCount {
    pub period_start: i64,
    pub count: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslDataEntry {
    pub timestamp: i64,
    pub data: *mut c_uchar,
    pub data_len: usize,
}

/// One dictionary key returned by `tmsl_dataset_dictionary_list_keys`.
///
/// `key` points to length-delimited UTF-8 bytes that are not NUL-terminated
/// and may contain embedded NUL bytes; read exactly `key_len` bytes.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TmslDictionaryKey {
    pub identifier: u32,
    pub key: *mut c_uchar,
    pub key_len: usize,
}

/// Explicit tag for [`TmslIndexStructValue`]. Always validate the tag before
/// reading the corresponding union member; never interpret it as a Rust enum.
pub const TMSL_INDEX_STRUCT_TAG_I8: u32 = 0;
pub const TMSL_INDEX_STRUCT_TAG_U8: u32 = 1;
pub const TMSL_INDEX_STRUCT_TAG_I16: u32 = 2;
pub const TMSL_INDEX_STRUCT_TAG_U16: u32 = 3;
pub const TMSL_INDEX_STRUCT_TAG_I32: u32 = 4;
pub const TMSL_INDEX_STRUCT_TAG_U32: u32 = 5;
pub const TMSL_INDEX_STRUCT_TAG_I64: u32 = 6;
pub const TMSL_INDEX_STRUCT_TAG_U64: u32 = 7;
pub const TMSL_INDEX_STRUCT_TAG_F32: u32 = 8;
pub const TMSL_INDEX_STRUCT_TAG_F64: u32 = 9;

/// C-compatible union of all ten exact-width primitive index values.
///
/// Only the member matching the owning [`TmslIndexStructValue`] tag is
/// meaningful. Padding bytes are unspecified.
#[repr(C)]
#[derive(Clone, Copy)]
pub union TmslIndexStructValueUnion {
    pub i8: i8,
    pub u8: u8,
    pub i16: i16,
    pub u16: u16,
    pub i32: i32,
    pub u32: u32,
    pub i64: i64,
    pub u64: u64,
    pub f32: f32,
    pub f64: f64,
}

/// One tagged value for the compiled index struct codec.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct TmslIndexStructValue {
    pub tag: u32,
    pub value: TmslIndexStructValueUnion,
}

#[repr(C)]
pub struct TmslDataSetInfo {
    pub name: *mut c_char,
    pub dataset_type: *mut c_char,
    pub base_dir: *mut c_char,
    pub identifier: u64,
    pub data_segment_size: u64,
    pub index_segment_size: u64,
    pub initial_data_segment_size: u64,
    pub initial_index_segment_size: u64,
    pub compress_type: u8,
    pub compress_level: u8,
    pub index_continuous: u8,
    pub retention_window: u64,
    pub timestamp_units_per_seconds: u64,
    pub index_data_size: u32,
    pub enable_journal: u8,
    pub create_time: i64,
}

#[repr(C)]
pub struct TmslDataSetState {
    pub has_latest_written_timestamp: u8,
    pub latest_written_timestamp: i64,
    pub open_data_segments: u32,
    pub data_segments: u32,
    pub total_record_count: u64,
    pub total_data_size: u64,
    pub total_uncompressed_size: u64,
    pub total_invalid_record_count: u64,
    pub has_min_timestamp: u8,
    pub min_timestamp: i64,
    pub has_max_timestamp: u8,
    pub max_timestamp: i64,
    pub open_index_segments: u32,
    pub index_segments: u32,
    pub pending_index_entries: u32,
    pub has_base_timestamp: u8,
    pub base_timestamp: i64,
    pub read_only: u8,
    pub has_block_cache: u8,
    pub has_journal: u8,
    pub has_queue: u8,
    pub queue_consumer_groups: u32,
}

#[repr(C)]
pub struct TmslInspectResult {
    pub info: TmslDataSetInfo,
    pub state: TmslDataSetState,
}

struct FfiStore {
    inner: Mutex<Option<Store>>,
}

struct FfiDataset {
    dataset: DataSet,
}

struct FfiDataIter {
    iter: Option<timslite::QueryIterator>,
}

struct FfiJournalIter {
    rows: Vec<(i64, Vec<u8>)>,
    position: usize,
}

struct FfiLengthIter {
    iter: Option<timslite::QueryLengthIterator>,
}

struct FfiCompiledIndexFilter {
    filter: timslite::CompiledIndexFilter,
}

struct FfiCompiledIndexStruct {
    compiled: timslite::CompiledIndexStruct,
}

struct FfiDictionary {
    dictionary: timslite::DatasetDictionary,
}

struct FfiQueue {
    kind: QueueKind,
}

#[derive(Clone)]
enum QueueKind {
    Dataset(DatasetQueue),
    Journal(JournalQueue),
}

struct FfiConsumer {
    queue_id: usize,
    group_name: String,
    kind: ConsumerKind,
}

#[derive(Clone)]
enum ConsumerKind {
    Dataset(DatasetQueueConsumer),
    Journal(JournalQueueConsumer),
}

static NEXT_QUEUE_ID: AtomicUsize = AtomicUsize::new(1);
static NEXT_CONSUMER_ID: AtomicUsize = AtomicUsize::new(1);
static QUEUES: LazyLock<Mutex<HashMap<usize, FfiQueue>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static CONSUMERS: LazyLock<Mutex<HashMap<usize, FfiConsumer>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn invalid_data(message: impl Into<String>) -> TmslError {
    TmslError::InvalidData(message.into())
}

fn write_error(err_buf: *mut c_char, err_buf_len: usize, message: &str) {
    if err_buf.is_null() || err_buf_len == 0 {
        return;
    }
    let bytes = message.as_bytes();
    let copy_len = bytes.len().min(err_buf_len.saturating_sub(1));
    unsafe {
        ptr::copy_nonoverlapping(bytes.as_ptr(), err_buf.cast::<u8>(), copy_len);
        *err_buf.add(copy_len) = 0;
    }
}

fn clear_error(err_buf: *mut c_char, err_buf_len: usize) {
    if !err_buf.is_null() && err_buf_len > 0 {
        unsafe {
            *err_buf = 0;
        }
    }
}

fn run_int<F>(err_buf: *mut c_char, err_buf_len: usize, f: F) -> c_int
where
    F: FnOnce() -> timslite::Result<c_int>,
{
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => {
            clear_error(err_buf, err_buf_len);
            value
        }
        Ok(Err(err)) => {
            write_error(err_buf, err_buf_len, &err.to_string());
            -1
        }
        Err(_) => {
            write_error(err_buf, err_buf_len, "panic across timslite C ABI");
            -1
        }
    }
}

fn run_ptr<F>(err_buf: *mut c_char, err_buf_len: usize, f: F) -> *mut c_void
where
    F: FnOnce() -> timslite::Result<*mut c_void>,
{
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => {
            clear_error(err_buf, err_buf_len);
            value
        }
        Ok(Err(err)) => {
            write_error(err_buf, err_buf_len, &err.to_string());
            ptr::null_mut()
        }
        Err(_) => {
            write_error(err_buf, err_buf_len, "panic across timslite C ABI");
            ptr::null_mut()
        }
    }
}

fn run_usize<F>(err_buf: *mut c_char, err_buf_len: usize, f: F) -> usize
where
    F: FnOnce() -> timslite::Result<usize>,
{
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => {
            clear_error(err_buf, err_buf_len);
            value
        }
        Ok(Err(err)) => {
            write_error(err_buf, err_buf_len, &err.to_string());
            0
        }
        Err(_) => {
            write_error(err_buf, err_buf_len, "panic across timslite C ABI");
            0
        }
    }
}

fn run_i64<F>(err_buf: *mut c_char, err_buf_len: usize, f: F) -> c_longlong
where
    F: FnOnce() -> timslite::Result<c_longlong>,
{
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => {
            clear_error(err_buf, err_buf_len);
            value
        }
        Ok(Err(err)) => {
            write_error(err_buf, err_buf_len, &err.to_string());
            -1
        }
        Err(_) => {
            write_error(err_buf, err_buf_len, "panic across timslite C ABI");
            -1
        }
    }
}

fn cstr_to_str<'a>(ptr: *const c_char, field: &str) -> timslite::Result<&'a str> {
    if ptr.is_null() {
        return Err(invalid_data(format!("{field} is null")));
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|err| invalid_data(format!("invalid UTF-8 in {field}: {err}")))
}

/// Wrap a caller-supplied byte range as a slice.
///
/// Only NULL and length are validated here. The caller still guarantees that
/// `data` points to `len` readable bytes for the returned lifetime; pointer
/// provenance cannot be checked at the ABI boundary.
fn checked_input_slice<'a>(data: *const c_uchar, len: usize) -> timslite::Result<&'a [u8]> {
    if len > isize::MAX as usize {
        return Err(invalid_data("input length exceeds isize::MAX"));
    }
    if len == 0 {
        return Ok(&[]);
    }
    if data.is_null() {
        return Err(invalid_data("data is null"));
    }
    Ok(unsafe { std::slice::from_raw_parts(data, len) })
}

/// Maximum element count safe for `slice::from_raw_parts::<T>`.
fn slice_max_len<T>() -> usize {
    isize::MAX as usize / std::mem::size_of::<T>()
}

/// Validate caller-supplied tagged value storage without dereferencing it.
///
/// Checks the zero/null agreement, count arithmetic and alignment only. The
/// caller still guarantees that a non-empty pointer covers readable memory;
/// pointer provenance cannot be validated at the ABI boundary. `from_raw_parts`
/// is only called after this guard succeeds.
fn validate_index_struct_values(
    values: *const TmslIndexStructValue,
    values_count: usize,
) -> timslite::Result<()> {
    if values_count == 0 {
        return Ok(());
    }
    if values.is_null() {
        return Err(invalid_data("index struct values is null"));
    }
    if values_count > slice_max_len::<TmslIndexStructValue>() {
        return Err(invalid_data(
            "index struct values count exceeds isize::MAX / size_of",
        ));
    }
    if (values as usize) % std::mem::align_of::<TmslIndexStructValue>() != 0 {
        return Err(invalid_data("index struct values pointer is misaligned"));
    }
    Ok(())
}

/// Validate a non-null, correctly aligned output slot before writing through it.
///
/// Only NULL and alignment are validated; the slot must point to writable
/// memory. Pointer provenance cannot be validated at the ABI boundary.
fn validate_output_slot<P>(slot: *mut P, name: &str) -> timslite::Result<()> {
    if slot.is_null() {
        return Err(invalid_data(format!("{name} is null")));
    }
    if (slot as usize) % std::mem::align_of::<P>() != 0 {
        return Err(invalid_data(format!("{name} is misaligned")));
    }
    Ok(())
}

/// Validate that two output slots do not overlap.
///
/// Each slot is `size_of::<P>()` / `size_of::<Q>()` bytes wide; adjacent slots
/// are allowed. Null and alignment are checked by [`validate_output_slot`]
/// before pairing. Address arithmetic is checked so extreme pointers cannot
/// wrap and hide an overlap.
fn validate_output_slot_pair<P, Q>(
    first: *mut P,
    first_name: &str,
    second: *mut Q,
    second_name: &str,
) -> timslite::Result<()> {
    let first_start = first as usize;
    let second_start = second as usize;
    let first_end = first_start
        .checked_add(std::mem::size_of::<P>())
        .ok_or_else(|| invalid_data(format!("{first_name} slot range overflow")))?;
    let second_end = second_start
        .checked_add(std::mem::size_of::<Q>())
        .ok_or_else(|| invalid_data(format!("{second_name} slot range overflow")))?;
    if first_start < second_end && second_start < first_end {
        return Err(invalid_data(format!(
            "{first_name} and {second_name} output slots overlap"
        )));
    }
    Ok(())
}

/// Decode length-delimited UTF-8 input. Embedded NUL bytes are preserved; the
/// C string's terminator is never consulted.
fn checked_utf8_input<'a>(
    data: *const c_uchar,
    len: usize,
    field: &str,
) -> timslite::Result<&'a str> {
    if len > isize::MAX as usize {
        return Err(invalid_data(format!("{field} length exceeds isize::MAX")));
    }
    let bytes = checked_input_slice(data, len)?;
    std::str::from_utf8(bytes)
        .map_err(|err| invalid_data(format!("invalid UTF-8 in {field}: {err}")))
}

fn alloc_bytes(data: &[u8]) -> timslite::Result<*mut c_uchar> {
    if data.is_empty() {
        return Ok(ptr::null_mut());
    }
    let out = unsafe { malloc(data.len()) }.cast::<c_uchar>();
    if out.is_null() {
        return Err(invalid_data("malloc failed"));
    }
    unsafe {
        ptr::copy_nonoverlapping(data.as_ptr(), out, data.len());
    }
    Ok(out)
}

fn write_alloc_bytes(
    data: &[u8],
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
) -> timslite::Result<()> {
    if out_data.is_null() || out_data_len.is_null() {
        return Err(invalid_data("output pointer is null"));
    }
    let allocated = alloc_bytes(data)?;
    unsafe {
        *out_data = allocated;
        *out_data_len = data.len();
    }
    Ok(())
}

/// Validate point-read output slots and publish timestamp, data pointer, and
/// length only after allocation succeeds. No output is modified on failure.
fn write_point_read_outputs(
    ts: i64,
    data: &[u8],
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
) -> timslite::Result<()> {
    validate_output_slot(out_ts, "out_ts")?;
    validate_output_slot(out_data, "out_data")?;
    validate_output_slot(out_data_len, "out_data_len")?;
    validate_output_slot_pair(out_ts, "out_ts", out_data, "out_data")?;
    validate_output_slot_pair(out_ts, "out_ts", out_data_len, "out_data_len")?;
    validate_output_slot_pair(out_data, "out_data", out_data_len, "out_data_len")?;

    let allocated = alloc_bytes(data)?;
    unsafe {
        *out_ts = ts;
        *out_data = allocated;
        *out_data_len = data.len();
    }
    Ok(())
}

/// Allocate a caller-owned array of length-delimited dictionary keys.
///
/// The array is only published once every element has been allocated, so a
/// failure never leaks a partially filled result to the caller.
fn write_dictionary_keys(
    keys: Vec<String>,
    out_keys: *mut *mut TmslDictionaryKey,
    out_count: *mut usize,
) -> timslite::Result<()> {
    if out_keys.is_null() || out_count.is_null() {
        return Err(invalid_data("output pointer is null"));
    }
    let count = keys.len();
    if count == 0 {
        unsafe {
            *out_keys = ptr::null_mut();
            *out_count = 0;
        }
        return Ok(());
    }
    let array_bytes = count
        .checked_mul(std::mem::size_of::<TmslDictionaryKey>())
        .ok_or_else(|| invalid_data("dictionary key array size overflow"))?;
    let array = unsafe { malloc(array_bytes) }.cast::<TmslDictionaryKey>();
    if array.is_null() {
        return Err(invalid_data("malloc failed"));
    }

    let mut written = 0usize;
    for (idx, key) in keys.iter().enumerate() {
        let identifier = match u32::try_from(idx + 1) {
            Ok(identifier) => identifier,
            Err(_) => {
                unsafe { free_dictionary_keys(array, written) };
                return Err(invalid_data("dictionary key count exceeds u32"));
            }
        };
        let allocated = match alloc_bytes(key.as_bytes()) {
            Ok(allocated) => allocated,
            Err(err) => {
                unsafe { free_dictionary_keys(array, written) };
                return Err(err);
            }
        };
        unsafe {
            *array.add(idx) = TmslDictionaryKey {
                identifier,
                key: allocated,
                key_len: key.len(),
            };
        }
        written = idx + 1;
    }

    unsafe {
        *out_keys = array;
        *out_count = count;
    }
    Ok(())
}

/// Free a dictionary key array and its nested key buffers. `written` bounds the
/// currently initialized prefix; the caller may pass the full count once every
/// element was published.
unsafe fn free_dictionary_keys(array: *mut TmslDictionaryKey, written: usize) {
    if array.is_null() {
        return;
    }
    for idx in 0..written {
        let entry = &*array.add(idx);
        if !entry.key.is_null() {
            free(entry.key.cast::<c_void>());
        }
    }
    free(array.cast::<c_void>());
}

fn write_alloc_bytes_pair(
    data: &[u8],
    index_data: &[u8],
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    out_index_data: *mut *mut c_uchar,
    out_index_data_len: *mut usize,
) -> timslite::Result<()> {
    if out_data.is_null()
        || out_data_len.is_null()
        || out_index_data.is_null()
        || out_index_data_len.is_null()
    {
        return Err(invalid_data("output pointer is null"));
    }
    // Allocate both buffers before publishing either so a failure never
    // transfers partial ownership to the caller.
    let data_alloc = alloc_bytes(data)?;
    let index_alloc = match alloc_bytes(index_data) {
        Ok(ptr) => ptr,
        Err(err) => {
            if !data_alloc.is_null() {
                unsafe {
                    free(data_alloc.cast::<c_void>());
                }
            }
            return Err(err);
        }
    };
    unsafe {
        *out_data = data_alloc;
        *out_data_len = data.len();
        *out_index_data = index_alloc;
        *out_index_data_len = index_data.len();
    }
    Ok(())
}

fn write_length_entries(
    rows: Vec<(i64, u32)>,
    out_array: *mut *mut TmslLengthEntry,
    out_array_len: *mut usize,
) -> timslite::Result<()> {
    if out_array.is_null() || out_array_len.is_null() {
        return Err(invalid_data("output pointer is null"));
    }
    if rows.is_empty() {
        unsafe {
            *out_array = ptr::null_mut();
            *out_array_len = 0;
        }
        return Ok(());
    }
    let entry_size = std::mem::size_of::<TmslLengthEntry>();
    let bytes = rows.len() * entry_size;
    let array = unsafe { malloc(bytes) }.cast::<TmslLengthEntry>();
    if array.is_null() {
        return Err(invalid_data("malloc failed"));
    }
    for (idx, (timestamp, data_len)) in rows.into_iter().enumerate() {
        unsafe {
            *array.add(idx) = TmslLengthEntry {
                timestamp,
                data_len,
            };
        }
    }
    unsafe {
        *out_array = array;
        *out_array_len = bytes / entry_size;
    }
    Ok(())
}

/// Publish a caller-owned period count array. Empty results publish NULL and
/// zero; non-empty results allocate before either output is written.
fn write_period_counts(
    rows: Vec<(i64, usize)>,
    out_array: *mut *mut TmslPeriodCount,
    out_array_len: *mut usize,
) -> timslite::Result<()> {
    if rows.is_empty() {
        unsafe {
            *out_array = ptr::null_mut();
            *out_array_len = 0;
        }
        return Ok(());
    }
    let count = rows.len();
    let bytes = count
        .checked_mul(std::mem::size_of::<TmslPeriodCount>())
        .ok_or_else(|| invalid_data("period count array size overflow"))?;
    let array = unsafe { malloc(bytes) }.cast::<TmslPeriodCount>();
    if array.is_null() {
        return Err(invalid_data("malloc failed"));
    }
    for (idx, (period_start, row_count)) in rows.into_iter().enumerate() {
        unsafe {
            *array.add(idx) = TmslPeriodCount {
                period_start,
                count: row_count,
            };
        }
    }
    unsafe {
        *out_array = array;
        *out_array_len = count;
    }
    Ok(())
}

fn cstring_ptr(value: String) -> timslite::Result<*mut c_char> {
    CString::new(value)
        .map(CString::into_raw)
        .map_err(|_| invalid_data("string contains interior NUL"))
}

fn write_string_array(
    values: Vec<String>,
    out_values: *mut *mut *mut c_char,
    out_count: *mut u32,
) -> timslite::Result<()> {
    if out_values.is_null() || out_count.is_null() {
        return Err(invalid_data("output pointer is null"));
    }
    let count = u32::try_from(values.len()).map_err(|_| invalid_data("too many strings"))?;
    if values.is_empty() {
        unsafe {
            *out_values = ptr::null_mut();
            *out_count = 0;
        }
        return Ok(());
    }
    let bytes = values.len() * std::mem::size_of::<*mut c_char>();
    let array = unsafe { malloc(bytes) }.cast::<*mut c_char>();
    if array.is_null() {
        return Err(invalid_data("malloc failed"));
    }
    let mut written = 0usize;
    for value in values {
        match cstring_ptr(value) {
            Ok(ptr) => {
                unsafe {
                    *array.add(written) = ptr;
                }
                written += 1;
            }
            Err(err) => {
                for idx in 0..written {
                    unsafe {
                        let ptr = *array.add(idx);
                        if !ptr.is_null() {
                            drop(CString::from_raw(ptr));
                        }
                    }
                }
                unsafe {
                    free(array.cast::<c_void>());
                }
                return Err(err);
            }
        }
    }
    unsafe {
        *out_values = array;
        *out_count = count;
    }
    Ok(())
}

fn write_queue_consumer_inspect_result(
    result: DatasetQueueConsumerInspectResult,
    out_result: *mut TmslQueueConsumerInspectResultFFI,
) -> timslite::Result<()> {
    if out_result.is_null() {
        return Err(invalid_data("out_result is null"));
    }

    let group_name = cstring_ptr(result.info.group_name)?;
    let pending_count = u32::try_from(result.state.pending_entries.len())
        .map_err(|_| invalid_data("too many pending entries"))?;
    let pending_entries = if result.state.pending_entries.is_empty() {
        ptr::null_mut()
    } else {
        let bytes = result.state.pending_entries.len()
            * std::mem::size_of::<TmslQueueConsumerPendingEntryFFI>();
        let entries = unsafe { malloc(bytes) }.cast::<TmslQueueConsumerPendingEntryFFI>();
        if entries.is_null() {
            unsafe {
                drop(CString::from_raw(group_name));
            }
            return Err(invalid_data("malloc failed"));
        }
        for (idx, entry) in result.state.pending_entries.iter().enumerate() {
            unsafe {
                *entries.add(idx) = TmslQueueConsumerPendingEntryFFI {
                    timestamp: entry.timestamp,
                    start_time: entry.start_time,
                    status: entry.status,
                    retry_count: entry.retry_count,
                };
            }
        }
        entries
    };

    unsafe {
        *out_result = TmslQueueConsumerInspectResultFFI {
            info: TmslQueueConsumerInfoFFI {
                group_name,
                running_expired_seconds: result.info.running_expired_seconds as u32,
                max_retry_count: result.info.max_retry_count as u32,
            },
            state: TmslQueueConsumerStateFFI {
                processed_ts: result.state.processed_ts,
                pending_entries,
                pending_entries_count: pending_count,
            },
        };
    }
    Ok(())
}

fn duration_millis(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

fn store_config_to_ffi(config: &StoreConfig) -> TmslStoreConfigFFI {
    let read_only_mode = match config.read_only() {
        None => TMSL_STORE_READ_ONLY_AUTO,
        Some(false) => TMSL_STORE_READ_ONLY_FALSE,
        Some(true) => TMSL_STORE_READ_ONLY_TRUE,
    };
    TmslStoreConfigFFI {
        version: TMSL_STORE_CONFIG_FFI_VERSION,
        flush_interval_ms: duration_millis(config.flush_interval()),
        idle_timeout_ms: duration_millis(config.idle_timeout()),
        data_segment_size: config.data_segment_size(),
        index_segment_size: config.index_segment_size(),
        initial_data_segment_size: config.initial_data_segment_size(),
        initial_index_segment_size: config.initial_index_segment_size(),
        cache_max_memory: config.cache_max_memory() as u64,
        cache_idle_timeout_ms: duration_millis(config.cache_idle_timeout()),
        compress_level: config.compress_level(),
        compress_type: config.compress_type(),
        retention_check_hour: config.retention_check_hour(),
        enable_background_thread: config.enable_background_thread() as u8,
        enable_journal: config.enable_journal() as u8,
        read_only_mode,
    }
}

fn store_config_from_ffi(ptr: *const TmslStoreConfigFFI) -> timslite::Result<StoreConfig> {
    if ptr.is_null() {
        return Ok(StoreConfig::default());
    }
    let config = unsafe { *ptr };
    if config.version != TMSL_STORE_CONFIG_FFI_VERSION {
        return Err(invalid_data(format!(
            "unsupported store config version {}",
            config.version
        )));
    }
    let read_only = match config.read_only_mode {
        TMSL_STORE_READ_ONLY_AUTO => None,
        TMSL_STORE_READ_ONLY_FALSE => Some(false),
        TMSL_STORE_READ_ONLY_TRUE => Some(true),
        other => return Err(invalid_data(format!("invalid read_only_mode {other}"))),
    };
    Ok(StoreConfig::builder()
        .flush_interval(Duration::from_millis(config.flush_interval_ms))
        .idle_timeout(Duration::from_millis(config.idle_timeout_ms))
        .data_segment_size(config.data_segment_size)
        .index_segment_size(config.index_segment_size)
        .initial_data_segment_size(config.initial_data_segment_size)
        .initial_index_segment_size(config.initial_index_segment_size)
        .cache_max_memory(config.cache_max_memory as usize)
        .cache_idle_timeout(Duration::from_millis(config.cache_idle_timeout_ms))
        .compress_level(config.compress_level)
        .compress_type(config.compress_type)
        .retention_check_hour(config.retention_check_hour)
        .enable_background_thread(config.enable_background_thread != 0)
        .enable_journal(config.enable_journal != 0)
        .read_only(read_only)
        .build())
}

fn dataset_config_from_ffi(
    ptr: *const TmslDatasetConfigFFI,
) -> timslite::Result<DataSetConfigBuilder> {
    if ptr.is_null() {
        return Err(invalid_data("dataset config is null"));
    }
    let config = unsafe { *ptr };
    if config.version != TMSL_DATASET_CONFIG_FFI_VERSION {
        return Err(invalid_data(format!(
            "unsupported dataset config version {}",
            config.version
        )));
    }
    Ok(DataSetConfigBuilder::default()
        .data_segment_size(config.data_segment_size)
        .index_segment_size(config.index_segment_size)
        .initial_data_segment_size(config.initial_data_segment_size)
        .initial_index_segment_size(config.initial_index_segment_size)
        .compress_level(config.compress_level)
        .compress_type(config.compress_type)
        .index_continuous(config.index_continuous)
        .retention_window(config.retention_window)
        .timestamp_units_per_seconds(config.timestamp_units_per_seconds)
        .enable_journal(config.enable_journal != 0)
        .index_data_size(config.index_data_size))
}

fn create_dataset_with_config_impl(
    store: *mut c_void,
    name: *const c_char,
    dataset_type: *const c_char,
    config: *const TmslDatasetConfigFFI,
    index_reserved_size: Option<u64>,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        let name = cstr_to_str(name, "name")?;
        let dataset_type = cstr_to_str(dataset_type, "dataset_type")?;
        let mut config = dataset_config_from_ffi(config)?;
        if let Some(size) = index_reserved_size {
            config = config.index_reserved_size(size);
        }
        with_store_mut(store, |store| {
            let dataset = store.create_dataset_with_config(name, dataset_type, Some(config))?;
            Ok(Box::into_raw(Box::new(FfiDataset { dataset })) as *mut c_void)
        })
    })
}

fn consumer_config_from_ffi(
    ptr: *const TmslQueueConsumerConfigFFI,
) -> timslite::Result<QueueConsumerConfig> {
    if ptr.is_null() {
        return Ok(QueueConsumerConfig::default());
    }
    let config = unsafe { *ptr };
    if config.version != TMSL_QUEUE_CONSUMER_CONFIG_FFI_VERSION {
        return Err(invalid_data(format!(
            "unsupported queue consumer config version {}",
            config.version
        )));
    }
    let max_retry_count = u16::try_from(config.max_retry_count)
        .map_err(|_| invalid_data("max_retry_count exceeds u16"))?;
    QueueConsumerConfig::builder()
        .running_expired_seconds(config.running_expired_seconds as u64)
        .max_retry_count(max_retry_count)
        .build()
}

fn with_store_mut<T>(
    store: *mut c_void,
    f: impl FnOnce(&mut Store) -> timslite::Result<T>,
) -> timslite::Result<T> {
    if store.is_null() {
        return Err(invalid_data("store is null"));
    }
    let ffi_store = unsafe { &*(store as *const FfiStore) };
    let mut guard = ffi_store
        .inner
        .lock()
        .map_err(|_| invalid_data("store mutex poisoned"))?;
    let store = guard
        .as_mut()
        .ok_or_else(|| invalid_data("store is closed"))?;
    f(store)
}

fn with_dataset<T>(
    dataset: *mut c_void,
    f: impl FnOnce(&DataSet) -> timslite::Result<T>,
) -> timslite::Result<T> {
    if dataset.is_null() {
        return Err(invalid_data("dataset is null"));
    }
    let ffi_dataset = unsafe { &*(dataset as *const FfiDataset) };
    f(&ffi_dataset.dataset)
}

fn with_compiled_index_filter<T>(
    index_filter: *mut c_void,
    f: impl FnOnce(&timslite::CompiledIndexFilter) -> timslite::Result<T>,
) -> timslite::Result<T> {
    if index_filter.is_null() {
        return Err(invalid_data("compiled index filter is null"));
    }
    let ffi_filter = unsafe { &*(index_filter as *const FfiCompiledIndexFilter) };
    f(&ffi_filter.filter)
}

fn with_compiled_index_struct<T>(
    compiled: *mut c_void,
    f: impl FnOnce(&timslite::CompiledIndexStruct) -> timslite::Result<T>,
) -> timslite::Result<T> {
    if compiled.is_null() {
        return Err(invalid_data("compiled index struct is null"));
    }
    let ffi_compiled = unsafe { &*(compiled as *const FfiCompiledIndexStruct) };
    f(&ffi_compiled.compiled)
}

/// Convert one tagged C value into a core value. The tag is validated before
/// the union member is read.
fn index_struct_value_from_ffi(value: TmslIndexStructValue) -> timslite::Result<IndexStructValue> {
    let raw = value.value;
    let converted = match value.tag {
        TMSL_INDEX_STRUCT_TAG_I8 => IndexStructValue::I8(unsafe { raw.i8 }),
        TMSL_INDEX_STRUCT_TAG_U8 => IndexStructValue::U8(unsafe { raw.u8 }),
        TMSL_INDEX_STRUCT_TAG_I16 => IndexStructValue::I16(unsafe { raw.i16 }),
        TMSL_INDEX_STRUCT_TAG_U16 => IndexStructValue::U16(unsafe { raw.u16 }),
        TMSL_INDEX_STRUCT_TAG_I32 => IndexStructValue::I32(unsafe { raw.i32 }),
        TMSL_INDEX_STRUCT_TAG_U32 => IndexStructValue::U32(unsafe { raw.u32 }),
        TMSL_INDEX_STRUCT_TAG_I64 => IndexStructValue::I64(unsafe { raw.i64 }),
        TMSL_INDEX_STRUCT_TAG_U64 => IndexStructValue::U64(unsafe { raw.u64 }),
        TMSL_INDEX_STRUCT_TAG_F32 => IndexStructValue::F32(unsafe { raw.f32 }),
        TMSL_INDEX_STRUCT_TAG_F64 => IndexStructValue::F64(unsafe { raw.f64 }),
        other => {
            return Err(invalid_data(format!(
                "unknown index struct value tag {other}"
            )))
        }
    };
    Ok(converted)
}

fn index_struct_value_to_ffi(value: IndexStructValue) -> TmslIndexStructValue {
    match value {
        IndexStructValue::I8(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_I8,
            value: TmslIndexStructValueUnion { i8: value },
        },
        IndexStructValue::U8(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_U8,
            value: TmslIndexStructValueUnion { u8: value },
        },
        IndexStructValue::I16(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_I16,
            value: TmslIndexStructValueUnion { i16: value },
        },
        IndexStructValue::U16(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_U16,
            value: TmslIndexStructValueUnion { u16: value },
        },
        IndexStructValue::I32(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_I32,
            value: TmslIndexStructValueUnion { i32: value },
        },
        IndexStructValue::U32(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_U32,
            value: TmslIndexStructValueUnion { u32: value },
        },
        IndexStructValue::I64(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_I64,
            value: TmslIndexStructValueUnion { i64: value },
        },
        IndexStructValue::U64(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_U64,
            value: TmslIndexStructValueUnion { u64: value },
        },
        IndexStructValue::F32(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_F32,
            value: TmslIndexStructValueUnion { f32: value },
        },
        IndexStructValue::F64(value) => TmslIndexStructValue {
            tag: TMSL_INDEX_STRUCT_TAG_F64,
            value: TmslIndexStructValueUnion { f64: value },
        },
    }
}

/// Publish a decoded value array. Allocation is a single malloc and every
/// value conversion is infallible, so either the whole result is published or
/// nothing is written.
fn write_index_struct_values(
    values: &[IndexStructValue],
    out_values: *mut *mut TmslIndexStructValue,
    out_count: *mut usize,
) -> timslite::Result<()> {
    if out_values.is_null() {
        return Err(invalid_data("out_values is null"));
    }
    if out_count.is_null() {
        return Err(invalid_data("out_count is null"));
    }
    if values.is_empty() {
        unsafe {
            *out_values = std::ptr::null_mut();
            *out_count = 0;
        }
        return Ok(());
    }
    let bytes = values
        .len()
        .checked_mul(std::mem::size_of::<TmslIndexStructValue>())
        .ok_or_else(|| invalid_data("index struct value array size overflow"))?;
    let array = unsafe { malloc(bytes) }.cast::<TmslIndexStructValue>();
    if array.is_null() {
        return Err(invalid_data("failed to allocate index struct value array"));
    }
    for (index, value) in values.iter().enumerate() {
        unsafe {
            *array.add(index) = index_struct_value_to_ffi(*value);
        }
    }
    unsafe {
        *out_values = array;
        *out_count = values.len();
    }
    Ok(())
}

fn with_dictionary<T>(
    dictionary: *mut c_void,
    f: impl FnOnce(&timslite::DatasetDictionary) -> timslite::Result<T>,
) -> timslite::Result<T> {
    if dictionary.is_null() {
        return Err(invalid_data("dictionary is null"));
    }
    let ffi_dictionary = unsafe { &*(dictionary as *const FfiDictionary) };
    f(&ffi_dictionary.dictionary)
}

/// Borrow caller-supplied UTF-8 bytes for a JSON document.
///
/// A zero length accepts a null pointer and yields an empty slice; the parser
/// still rejects the empty document as malformed JSON.
fn checked_json_text<'a>(json: *const c_char, json_len: usize) -> timslite::Result<&'a str> {
    if json_len == 0 {
        return Ok("");
    }
    if json.is_null() {
        return Err(invalid_data("index filter JSON is null"));
    }
    if json_len > isize::MAX as usize {
        return Err(invalid_data("index filter JSON length exceeds isize::MAX"));
    }
    let bytes = unsafe { std::slice::from_raw_parts(json.cast::<u8>(), json_len) };
    std::str::from_utf8(bytes)
        .map_err(|err| invalid_data(format!("index filter JSON is not valid UTF-8: {err}")))
}

fn next_queue_id() -> timslite::Result<usize> {
    let id = NEXT_QUEUE_ID.fetch_add(1, Ordering::Relaxed);
    if id == 0 {
        return Err(invalid_data("queue handle overflow"));
    }
    Ok(id)
}

fn next_consumer_id() -> timslite::Result<usize> {
    let id = NEXT_CONSUMER_ID.fetch_add(1, Ordering::Relaxed);
    if id == 0 {
        return Err(invalid_data("consumer handle overflow"));
    }
    Ok(id)
}

fn register_queue(kind: QueueKind) -> timslite::Result<usize> {
    let id = next_queue_id()?;
    QUEUES
        .lock()
        .map_err(|_| invalid_data("queue registry mutex poisoned"))?
        .insert(id, FfiQueue { kind });
    Ok(id)
}

fn queue_kind(queue_handle: usize) -> timslite::Result<QueueKind> {
    QUEUES
        .lock()
        .map_err(|_| invalid_data("queue registry mutex poisoned"))?
        .get(&queue_handle)
        .map(|queue| queue.kind.clone())
        .ok_or_else(|| invalid_data("invalid queue handle"))
}

fn register_consumer(
    queue_id: usize,
    group_name: String,
    kind: ConsumerKind,
) -> timslite::Result<usize> {
    let id = next_consumer_id()?;
    CONSUMERS
        .lock()
        .map_err(|_| invalid_data("consumer registry mutex poisoned"))?
        .insert(
            id,
            FfiConsumer {
                queue_id,
                group_name,
                kind,
            },
        );
    Ok(id)
}

fn consumer_kind(consumer_handle: usize) -> timslite::Result<ConsumerKind> {
    CONSUMERS
        .lock()
        .map_err(|_| invalid_data("consumer registry mutex poisoned"))?
        .get(&consumer_handle)
        .map(|consumer| consumer.kind.clone())
        .ok_or_else(|| invalid_data("invalid consumer handle"))
}

fn remove_consumers_for_queue(queue_id: usize) -> timslite::Result<()> {
    CONSUMERS
        .lock()
        .map_err(|_| invalid_data("consumer registry mutex poisoned"))?
        .retain(|_, consumer| consumer.queue_id != queue_id);
    Ok(())
}

fn remove_dataset_consumers_for_group(queue_id: usize, group_name: &str) -> timslite::Result<()> {
    CONSUMERS
        .lock()
        .map_err(|_| invalid_data("consumer registry mutex poisoned"))?
        .retain(|_, consumer| {
            consumer.queue_id != queue_id
                || consumer.group_name != group_name
                || !matches!(consumer.kind, ConsumerKind::Dataset(_))
        });
    Ok(())
}

#[no_mangle]
pub extern "C" fn tmsl_store_config_default(
    out_config: *mut TmslStoreConfigFFI,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_config.is_null() {
            return Err(invalid_data("out_config is null"));
        }
        unsafe {
            *out_config = store_config_to_ffi(&StoreConfig::default());
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_store_open(
    data_dir: *const c_char,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    tmsl_store_open_with_config(data_dir, ptr::null(), err_buf, err_buf_len)
}

#[no_mangle]
pub extern "C" fn tmsl_store_open_with_config(
    data_dir: *const c_char,
    config: *const TmslStoreConfigFFI,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        let data_dir = cstr_to_str(data_dir, "data_dir")?;
        let store = Store::open(data_dir, store_config_from_ffi(config)?)?;
        Ok(Box::into_raw(Box::new(FfiStore {
            inner: Mutex::new(Some(store)),
        })) as *mut c_void)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_store_close(
    store: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if store.is_null() {
            return Err(invalid_data("store is null"));
        }
        let boxed = unsafe { Box::from_raw(store as *mut FfiStore) };
        let store = boxed
            .inner
            .into_inner()
            .map_err(|_| invalid_data("store mutex poisoned"))?
            .ok_or_else(|| invalid_data("store is closed"))?;
        store.close()?;
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_store_tick_background_tasks(
    store: *mut c_void,
    out_executed: *mut u32,
    out_next_delay_ms: *mut u64,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_executed.is_null() || out_next_delay_ms.is_null() {
            return Err(invalid_data("output pointer is null"));
        }
        with_store_mut(store, |store| {
            let result = store.tick_background_tasks()?;
            unsafe {
                *out_executed = result.executed_tasks as u32;
                *out_next_delay_ms = duration_millis(result.next_delay);
            }
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_store_next_background_delay(
    store: *mut c_void,
    out_next_delay_ms: *mut u64,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_next_delay_ms.is_null() {
            return Err(invalid_data("out_next_delay_ms is null"));
        }
        with_store_mut(store, |store| {
            let delay = store.next_background_delay()?;
            unsafe {
                *out_next_delay_ms = duration_millis(delay);
            }
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_free_string_array(arr: *mut *mut c_char, count: u32) {
    if arr.is_null() {
        return;
    }
    unsafe {
        for idx in 0..count as usize {
            let ptr = *arr.add(idx);
            if !ptr.is_null() {
                drop(CString::from_raw(ptr));
            }
        }
        free(arr.cast::<c_void>());
    }
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_inspect_result_free(
    result: *mut TmslQueueConsumerInspectResultFFI,
) {
    if result.is_null() {
        return;
    }
    unsafe {
        let result = &mut *result;
        if !result.info.group_name.is_null() {
            drop(CString::from_raw(result.info.group_name));
            result.info.group_name = ptr::null_mut();
        }
        if !result.state.pending_entries.is_null() {
            free(result.state.pending_entries.cast::<c_void>());
            result.state.pending_entries = ptr::null_mut();
            result.state.pending_entries_count = 0;
        }
    }
}

#[no_mangle]
pub extern "C" fn tmsl_store_get_dataset_names(
    store: *mut c_void,
    out_names: *mut *mut *mut c_char,
    out_count: *mut u32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        with_store_mut(store, |store| {
            write_string_array(store.get_dataset_names()?, out_names, out_count)?;
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_store_get_dataset_types(
    store: *mut c_void,
    name: *const c_char,
    out_types: *mut *mut *mut c_char,
    out_count: *mut u32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let name = cstr_to_str(name, "name")?;
        with_store_mut(store, |store| {
            write_string_array(store.get_dataset_types(name)?, out_types, out_count)?;
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_create(
    store: *mut c_void,
    name: *const c_char,
    dataset_type: *const c_char,
    data_segment_size: u64,
    index_segment_size: u64,
    compress_level: c_uchar,
    index_continuous: c_uchar,
    retention_window: u64,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        let name = cstr_to_str(name, "name")?;
        let dataset_type = cstr_to_str(dataset_type, "dataset_type")?;
        with_store_mut(store, |store| {
            let dataset = store.create_dataset(
                name,
                dataset_type,
                data_segment_size,
                index_segment_size,
                compress_level,
                index_continuous,
                retention_window,
            )?;
            Ok(Box::into_raw(Box::new(FfiDataset { dataset })) as *mut c_void)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_create_with_config(
    store: *mut c_void,
    name: *const c_char,
    dataset_type: *const c_char,
    config: *const TmslDatasetConfigFFI,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    create_dataset_with_config_impl(
        store,
        name,
        dataset_type,
        config,
        None,
        err_buf,
        err_buf_len,
    )
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_create_with_config_and_index_reserved_size(
    store: *mut c_void,
    name: *const c_char,
    dataset_type: *const c_char,
    config: *const TmslDatasetConfigFFI,
    index_reserved_size: u64,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    create_dataset_with_config_impl(
        store,
        name,
        dataset_type,
        config,
        Some(index_reserved_size),
        err_buf,
        err_buf_len,
    )
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_open(
    store: *mut c_void,
    name: *const c_char,
    dataset_type: *const c_char,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        let name = cstr_to_str(name, "name")?;
        let dataset_type = cstr_to_str(dataset_type, "dataset_type")?;
        with_store_mut(store, |store| {
            let dataset = store.open_dataset(name, dataset_type)?;
            Ok(Box::into_raw(Box::new(FfiDataset { dataset })) as *mut c_void)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_open_by_identifier(
    store: *mut c_void,
    identifier: u64,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        with_store_mut(store, |store| {
            let dataset = store.open_dataset_by_identifier(identifier)?;
            Ok(Box::into_raw(Box::new(FfiDataset { dataset })) as *mut c_void)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_close(
    dataset: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if dataset.is_null() {
            return Err(invalid_data("dataset is null"));
        }
        let boxed = unsafe { Box::from_raw(dataset as *mut FfiDataset) };
        boxed.dataset.close()?;
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_drop(
    store: *mut c_void,
    name: *const c_char,
    dataset_type: *const c_char,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let name = cstr_to_str(name, "name")?;
        let dataset_type = cstr_to_str(dataset_type, "dataset_type")?;
        with_store_mut(store, |store| {
            store.drop_dataset(name, dataset_type)?;
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_flush(
    dataset: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || with_dataset(dataset, |dataset| dataset.flush().map(|_| 0)))
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_latest_timestamp(
    dataset: *mut c_void,
    out_ts: *mut c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        with_dataset(dataset, |dataset| match dataset.latest_written_timestamp() {
            Some(ts) => {
                unsafe {
                    *out_ts = ts;
                }
                Ok(0)
            }
            None => Ok(1),
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_identifier(
    dataset: *mut c_void,
    out_identifier: *mut u64,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_identifier.is_null() {
            return Err(invalid_data("out_identifier is null"));
        }
        with_dataset(dataset, |dataset| {
            unsafe {
                *out_identifier = dataset.identifier();
            }
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_write(
    dataset: *mut c_void,
    timestamp: c_longlong,
    data: *const c_uchar,
    data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        with_dataset(dataset, |dataset| dataset.write(timestamp, data).map(|_| 0))
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_append(
    dataset: *mut c_void,
    timestamp: c_longlong,
    data: *const c_uchar,
    data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        with_dataset(dataset, |dataset| dataset.append(timestamp, data).map(|_| 0))
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_write_now(
    dataset: *mut c_void,
    data: *const c_uchar,
    data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        with_dataset(dataset, |dataset| dataset.write_now(data).map(|_| 0))
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_append_now(
    dataset: *mut c_void,
    data: *const c_uchar,
    data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        with_dataset(dataset, |dataset| dataset.append_now(data).map(|_| 0))
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_write_with_index_data(
    dataset: *mut c_void,
    timestamp: c_longlong,
    data: *const c_uchar,
    data_len: usize,
    index_data: *const c_uchar,
    index_data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        let index_data = checked_input_slice(index_data, index_data_len)?;
        with_dataset(dataset, |dataset| {
            dataset
                .write_with_index_data(timestamp, data, index_data)
                .map(|_| 0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_append_with_index_data(
    dataset: *mut c_void,
    timestamp: c_longlong,
    data: *const c_uchar,
    data_len: usize,
    index_data: *const c_uchar,
    index_data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        let index_data = checked_input_slice(index_data, index_data_len)?;
        with_dataset(dataset, |dataset| {
            dataset
                .append_with_index_data(timestamp, data, index_data)
                .map(|_| 0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_write_now_with_index_data(
    dataset: *mut c_void,
    data: *const c_uchar,
    data_len: usize,
    index_data: *const c_uchar,
    index_data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        let index_data = checked_input_slice(index_data, index_data_len)?;
        with_dataset(dataset, |dataset| {
            dataset
                .write_now_with_index_data(data, index_data)
                .map(|_| 0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_append_now_with_index_data(
    dataset: *mut c_void,
    data: *const c_uchar,
    data_len: usize,
    index_data: *const c_uchar,
    index_data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        let index_data = checked_input_slice(index_data, index_data_len)?;
        with_dataset(dataset, |dataset| {
            dataset
                .append_now_with_index_data(data, index_data)
                .map(|_| 0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_write_index_data(
    dataset: *mut c_void,
    timestamp: c_longlong,
    index_data_offset: i32,
    index_data: *const c_uchar,
    index_data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let index_data = checked_input_slice(index_data, index_data_len)?;
        with_dataset(dataset, |dataset| {
            dataset
                .write_index_data(timestamp, index_data_offset, index_data)
                .map(|_| 0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_delete(
    dataset: *mut c_void,
    timestamp: c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || with_dataset(dataset, |dataset| dataset.delete(timestamp).map(|_| 0)))
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read(
    dataset: *mut c_void,
    timestamp: c_longlong,
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        with_dataset(dataset, |dataset| match dataset.read(timestamp)? {
            Some((ts, data)) => {
                unsafe {
                    *out_ts = ts;
                }
                write_alloc_bytes(&data, out_data, out_data_len)?;
                Ok(0)
            }
            None => Ok(1),
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_latest(
    dataset: *mut c_void,
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        with_dataset(dataset, |dataset| match dataset.read_latest()? {
            Some((ts, data)) => {
                unsafe {
                    *out_ts = ts;
                }
                write_alloc_bytes(&data, out_data, out_data_len)?;
                Ok(0)
            }
            None => Ok(1),
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_with_index_data(
    dataset: *mut c_void,
    timestamp: c_longlong,
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    out_index_data: *mut *mut c_uchar,
    out_index_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        // Validate every output address before reading or publishing anything.
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        if out_data.is_null() {
            return Err(invalid_data("out_data is null"));
        }
        if out_data_len.is_null() {
            return Err(invalid_data("out_data_len is null"));
        }
        if out_index_data.is_null() {
            return Err(invalid_data("out_index_data is null"));
        }
        if out_index_data_len.is_null() {
            return Err(invalid_data("out_index_data_len is null"));
        }
        with_dataset(dataset, |dataset| {
            match dataset.read_with_index_data(timestamp)? {
                Some((ts, data, index_data)) => {
                    write_alloc_bytes_pair(
                        &data,
                        &index_data,
                        out_data,
                        out_data_len,
                        out_index_data,
                        out_index_data_len,
                    )?;
                    unsafe {
                        *out_ts = ts;
                    }
                    Ok(0)
                }
                None => Ok(1),
            }
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_latest_with_index_data(
    dataset: *mut c_void,
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    out_index_data: *mut *mut c_uchar,
    out_index_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        if out_data.is_null() {
            return Err(invalid_data("out_data is null"));
        }
        if out_data_len.is_null() {
            return Err(invalid_data("out_data_len is null"));
        }
        if out_index_data.is_null() {
            return Err(invalid_data("out_index_data is null"));
        }
        if out_index_data_len.is_null() {
            return Err(invalid_data("out_index_data_len is null"));
        }
        with_dataset(dataset, |dataset| {
            match dataset.read_latest_with_index_data()? {
                Some((ts, data, index_data)) => {
                    write_alloc_bytes_pair(
                        &data,
                        &index_data,
                        out_data,
                        out_data_len,
                        out_index_data,
                        out_index_data_len,
                    )?;
                    unsafe {
                        *out_ts = ts;
                    }
                    Ok(0)
                }
                None => Ok(1),
            }
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_index_data(
    dataset: *mut c_void,
    timestamp: c_longlong,
    out_ts: *mut c_longlong,
    out_index_data: *mut *mut c_uchar,
    out_index_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        with_dataset(dataset, |dataset| {
            match dataset.read_index_data(timestamp)? {
                Some((ts, index_data)) => {
                    write_point_read_outputs(
                        ts,
                        &index_data,
                        out_ts,
                        out_index_data,
                        out_index_data_len,
                    )?;
                    Ok(0)
                }
                None => Ok(1),
            }
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_latest_index_data(
    dataset: *mut c_void,
    out_ts: *mut c_longlong,
    out_index_data: *mut *mut c_uchar,
    out_index_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        with_dataset(dataset, |dataset| {
            match dataset.read_latest_index_data()? {
                Some((ts, index_data)) => {
                    write_point_read_outputs(
                        ts,
                        &index_data,
                        out_ts,
                        out_index_data,
                        out_index_data_len,
                    )?;
                    Ok(0)
                }
                None => Ok(1),
            }
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_with_index_filter(
    dataset: *mut c_void,
    timestamp: c_longlong,
    index_filter: *mut c_void,
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                match dataset.read_with_index_filter(timestamp, index_filter)? {
                    Some((ts, data)) => {
                        write_point_read_outputs(ts, &data, out_ts, out_data, out_data_len)?;
                        Ok(0)
                    }
                    None => Ok(1),
                }
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_latest_with_index_filter(
    dataset: *mut c_void,
    index_filter: *mut c_void,
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_ts.is_null() {
            return Err(invalid_data("out_ts is null"));
        }
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                match dataset.read_latest_with_index_filter(index_filter)? {
                    Some((ts, data)) => {
                        write_point_read_outputs(ts, &data, out_ts, out_data, out_data_len)?;
                        Ok(0)
                    }
                    None => Ok(1),
                }
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_exist_with_index_filter(
    dataset: *mut c_void,
    timestamp: c_longlong,
    index_filter: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                Ok(dataset.read_exist_with_index_filter(timestamp, index_filter)? as c_int)
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_length_with_index_filter(
    dataset: *mut c_void,
    timestamp: c_longlong,
    index_filter: *mut c_void,
    out_len: *mut u32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        validate_output_slot(out_len, "out_len")?;
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                match dataset.read_length_with_index_filter(timestamp, index_filter)? {
                    Some(len) => {
                        unsafe {
                            *out_len = len;
                        }
                        Ok(0)
                    }
                    None => Ok(1),
                }
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_compile_index_filter(
    dataset: *mut c_void,
    json: *const c_char,
    json_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        let text = checked_json_text(json, json_len)?;
        let index_filter = timslite_index_filter_json::parse_index_filter(text)?;
        with_dataset(dataset, |dataset| {
            let filter = dataset.compile_index_filter(&index_filter)?;
            Ok(Box::into_raw(Box::new(FfiCompiledIndexFilter { filter })) as *mut c_void)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_compiled_index_filter_free(index_filter: *mut c_void) {
    if !index_filter.is_null() {
        unsafe {
            drop(Box::from_raw(index_filter as *mut FfiCompiledIndexFilter));
        }
    }
}

/// Compile a fixed-length index layout against a dataset's `index_data_size`.
///
/// `format` is length-delimited ASCII; it may be NULL only when `format_len` is
/// zero (an empty, zero-field layout). A non-empty `format` must point to
/// readable memory for `format_len` bytes; provenance cannot be validated here.
/// The returned handle is independent of `dataset` and must be released with
/// `tmsl_compiled_index_struct_free`.
#[no_mangle]
pub extern "C" fn tmsl_dataset_compile_index_struct(
    dataset: *mut c_void,
    format: *const c_char,
    format_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        let format =
            checked_utf8_input(format.cast::<c_uchar>(), format_len, "index struct format")?;
        with_dataset(dataset, |dataset| {
            let compiled = dataset.compile_index_struct(format)?;
            Ok(Box::into_raw(Box::new(FfiCompiledIndexStruct { compiled })) as *mut c_void)
        })
    })
}

/// Encode tagged values into exactly the compiled layout's width.
///
/// `values` may be NULL only when `values_count` is zero. A non-empty array must
/// be correctly aligned and point to `values_count` readable
/// `TmslIndexStructValue` values; count arithmetic and alignment are validated,
/// but provenance cannot be. `out_data`/`out_data_len` must be aligned writable
/// slots that do not overlap (adjacent is allowed). On success `out_data` is a
/// malloc'd buffer of `out_data_len` bytes that must be released with
/// `tmsl_data_free`. On error no output is published.
#[no_mangle]
pub extern "C" fn tmsl_compiled_index_struct_encode(
    compiled: *mut c_void,
    values: *const TmslIndexStructValue,
    values_count: usize,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        validate_output_slot(out_data, "out_data")?;
        validate_output_slot(out_data_len, "out_data_len")?;
        validate_output_slot_pair(out_data, "out_data", out_data_len, "out_data_len")?;
        validate_index_struct_values(values, values_count)?;
        let ffi_values: &[TmslIndexStructValue] = if values_count == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(values, values_count) }
        };
        // Validate every tag/value before encoding so no partial result exists.
        let core_values = ffi_values
            .iter()
            .map(|value| index_struct_value_from_ffi(*value))
            .collect::<timslite::Result<Vec<_>>>()?;
        with_compiled_index_struct(compiled, |compiled| {
            let encoded = compiled.encode(&core_values)?;
            write_alloc_bytes(&encoded, out_data, out_data_len)?;
            Ok(0)
        })
    })
}

/// Decode index bytes that are exactly the compiled layout's width.
///
/// `index_data` may be NULL only when `index_data_len` is zero. A non-empty
/// buffer must point to `index_data_len` readable bytes; length and alignment
/// are validated, but provenance cannot be. `out_values`/`out_count` must be
/// aligned writable slots that do not overlap (adjacent is allowed). On success
/// `out_values` is a malloc'd array of `out_count` tagged values that must be
/// released with `tmsl_index_struct_values_free`; a zero-field layout publishes
/// NULL with count zero. On error no output is published.
#[no_mangle]
pub extern "C" fn tmsl_compiled_index_struct_decode(
    compiled: *mut c_void,
    index_data: *const c_uchar,
    index_data_len: usize,
    out_values: *mut *mut TmslIndexStructValue,
    out_count: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        validate_output_slot(out_values, "out_values")?;
        validate_output_slot(out_count, "out_count")?;
        validate_output_slot_pair(out_values, "out_values", out_count, "out_count")?;
        let bytes = checked_input_slice(index_data, index_data_len)?;
        with_compiled_index_struct(compiled, |compiled| {
            let decoded = compiled.decode(bytes)?;
            write_index_struct_values(&decoded, out_values, out_count)?;
            Ok(0)
        })
    })
}

/// Release a compiled index struct handle. Safe to call with NULL.
#[no_mangle]
pub extern "C" fn tmsl_compiled_index_struct_free(compiled: *mut c_void) {
    if !compiled.is_null() {
        unsafe {
            drop(Box::from_raw(compiled as *mut FfiCompiledIndexStruct));
        }
    }
}

/// Free a tagged value array returned by `tmsl_compiled_index_struct_decode`.
///
/// Safe to call with NULL (does nothing).
#[no_mangle]
pub extern "C" fn tmsl_index_struct_values_free(values: *mut TmslIndexStructValue, _count: usize) {
    if !values.is_null() {
        unsafe {
            free(values.cast::<c_void>());
        }
    }
}

/// Open (or reuse) a named dictionary owned by a dataset.
///
/// The returned handle owns a dictionary reference and must be released with
/// `tmsl_dataset_dictionary_close`, independently of closing the dataset.
#[no_mangle]
pub extern "C" fn tmsl_dataset_dictionary_open(
    dataset: *mut c_void,
    dictionary_name: *const c_char,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        let dictionary_name = cstr_to_str(dictionary_name, "dictionary_name")?;
        with_dataset(dataset, |dataset| {
            let dictionary = dataset.open_dictionary(dictionary_name)?;
            Ok(Box::into_raw(Box::new(FfiDictionary { dictionary })) as *mut c_void)
        })
    })
}

/// Return the stable numeric ID for a UTF-8 key, allocating one when possible.
///
/// `key`/`key_len` are length-delimited UTF-8 and may contain embedded NUL
/// bytes. On success writes the assignment to `out_identifier` and returns 0.
#[no_mangle]
pub extern "C" fn tmsl_dataset_dictionary_key_identifier(
    dictionary: *mut c_void,
    key: *const c_uchar,
    key_len: usize,
    out_identifier: *mut u32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_identifier.is_null() {
            return Err(invalid_data("out_identifier is null"));
        }
        let key = checked_utf8_input(key, key_len, "dictionary key")?;
        with_dictionary(dictionary, |dictionary| {
            let identifier = dictionary.key_identifier(key)?;
            unsafe {
                *out_identifier = identifier;
            }
            Ok(0)
        })
    })
}

/// List every dictionary key in ascending ID order.
///
/// On success writes a caller-owned `TmslDictionaryKey` array to `out_keys` and
/// its element count to `out_count`. Each `key` is length-delimited UTF-8 and
/// is not NUL-terminated. Free with `tmsl_dataset_dictionary_keys_free`.
#[no_mangle]
pub extern "C" fn tmsl_dataset_dictionary_list_keys(
    dictionary: *mut c_void,
    out_keys: *mut *mut TmslDictionaryKey,
    out_count: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        with_dictionary(dictionary, |dictionary| {
            let keys = dictionary.list_keys()?;
            write_dictionary_keys(keys, out_keys, out_count)?;
            Ok(0)
        })
    })
}

/// Free a dictionary key array returned by `tmsl_dataset_dictionary_list_keys`.
#[no_mangle]
pub extern "C" fn tmsl_dataset_dictionary_keys_free(keys: *mut TmslDictionaryKey, count: usize) {
    unsafe {
        free_dictionary_keys(keys, count);
    }
}

/// Release a dictionary handle. Does not close the owning dataset.
#[no_mangle]
pub extern "C" fn tmsl_dataset_dictionary_close(
    dictionary: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if dictionary.is_null() {
            return Err(invalid_data("dictionary is null"));
        }
        unsafe {
            drop(Box::from_raw(dictionary as *mut FfiDictionary));
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        with_dataset(dataset, |dataset| {
            let iter = dataset.query_iter(start_ts, end_ts)?;
            Ok(Box::into_raw(Box::new(FfiDataIter { iter: Some(iter) })) as *mut c_void)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query_with_index_filter(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    index_filter: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                let iter = dataset.query_iter_with_index_filter(start_ts, end_ts, index_filter)?;
                Ok(Box::into_raw(Box::new(FfiDataIter { iter: Some(iter) })) as *mut c_void)
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_iter_next(
    iter: *mut c_void,
    out_ts: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() || out_ts.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { &mut *(iter as *mut FfiDataIter) };
        match ffi_iter.iter.as_mut().and_then(|iter| iter.next_entry().transpose()) {
            Some(Ok((ts, data))) => {
                unsafe {
                    *out_ts = ts;
                }
                write_alloc_bytes(&data, out_data, out_data_len)?;
                Ok(0)
            }
            Some(Err(e)) => Err(e),
            None => Ok(1),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_iter_close(iter: *mut c_void) {
    if !iter.is_null() {
        unsafe {
            drop(Box::from_raw(iter as *mut FfiDataIter));
        }
    }
}

#[no_mangle]
pub extern "C" fn tmsl_data_free(data: *mut c_void) {
    if !data.is_null() {
        unsafe {
            free(data);
        }
    }
}

#[no_mangle]
pub extern "C" fn tmsl_iter_free_data(data: *mut c_uchar) {
    tmsl_data_free(data.cast::<c_void>());
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_exist(
    dataset: *mut c_void,
    timestamp: c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        with_dataset(dataset, |dataset| Ok(dataset.read_exist(timestamp)? as c_int))
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query_exist(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    out_bitmap: *mut *mut c_uchar,
    out_bitmap_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        with_dataset(dataset, |dataset| {
            let bitmap = dataset.query_exist(start_ts, end_ts)?;
            write_alloc_bytes(&bitmap, out_bitmap, out_bitmap_len)?;
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query_exist_with_index_filter(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    index_filter: *mut c_void,
    out_bitmap: *mut *mut c_uchar,
    out_bitmap_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                let bitmap =
                    dataset.query_exist_with_index_filter(start_ts, end_ts, index_filter)?;
                write_alloc_bytes(&bitmap, out_bitmap, out_bitmap_len)?;
                Ok(0)
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_read_length(
    dataset: *mut c_void,
    timestamp: c_longlong,
    out_len: *mut u32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_len.is_null() {
            return Err(invalid_data("out_len is null"));
        }
        with_dataset(dataset, |dataset| match dataset.read_length(timestamp)? {
            Some(len) => {
                unsafe {
                    *out_len = len;
                }
                Ok(0)
            }
            None => Ok(1),
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query_length(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    out_array: *mut *mut TmslLengthEntry,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_array.is_null() || out_array_len.is_null() {
            return Err(invalid_data("output pointer is null"));
        }
        with_dataset(dataset, |dataset| {
            let rows = dataset.query_length(start_ts, end_ts)?;
            write_length_entries(rows, out_array, out_array_len)?;
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query_length_with_index_filter(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    index_filter: *mut c_void,
    out_array: *mut *mut TmslLengthEntry,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_array.is_null() || out_array_len.is_null() {
            return Err(invalid_data("output pointer is null"));
        }
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                let rows =
                    dataset.query_length_with_index_filter(start_ts, end_ts, index_filter)?;
                write_length_entries(rows, out_array, out_array_len)?;
                Ok(0)
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_count(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    out_count: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        validate_output_slot(out_count, "out_count")?;
        with_dataset(dataset, |dataset| {
            let count = dataset.count(start_ts, end_ts)?;
            unsafe {
                *out_count = count;
            }
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_count_with_index_filter(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    index_filter: *mut c_void,
    out_count: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        validate_output_slot(out_count, "out_count")?;
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                let count = dataset.count_with_index_filter(start_ts, end_ts, index_filter)?;
                unsafe {
                    *out_count = count;
                }
                Ok(0)
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_count_by_period(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    period: c_longlong,
    out_array: *mut *mut TmslPeriodCount,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        validate_output_slot(out_array, "out_array")?;
        validate_output_slot(out_array_len, "out_array_len")?;
        validate_output_slot_pair(out_array, "out_array", out_array_len, "out_array_len")?;
        with_dataset(dataset, |dataset| {
            let rows = dataset.count_by_period(start_ts, end_ts, period)?;
            write_period_counts(rows, out_array, out_array_len)?;
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_count_by_period_with_index_filter(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    period: c_longlong,
    index_filter: *mut c_void,
    out_array: *mut *mut TmslPeriodCount,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        validate_output_slot(out_array, "out_array")?;
        validate_output_slot(out_array_len, "out_array_len")?;
        validate_output_slot_pair(out_array, "out_array", out_array_len, "out_array_len")?;
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                let rows = dataset.count_by_period_with_index_filter(
                    start_ts,
                    end_ts,
                    period,
                    index_filter,
                )?;
                write_period_counts(rows, out_array, out_array_len)?;
                Ok(0)
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query_length_iter(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        with_dataset(dataset, |dataset| {
            let iter = dataset.query_length_iter(start_ts, end_ts)?;
            Ok(Box::into_raw(Box::new(FfiLengthIter { iter: Some(iter) })) as *mut c_void)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_dataset_query_length_iter_with_index_filter(
    dataset: *mut c_void,
    start_ts: c_longlong,
    end_ts: c_longlong,
    index_filter: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        with_compiled_index_filter(index_filter, |index_filter| {
            with_dataset(dataset, |dataset| {
                let iter =
                    dataset.query_length_iter_with_index_filter(start_ts, end_ts, index_filter)?;
                Ok(Box::into_raw(Box::new(FfiLengthIter { iter: Some(iter) })) as *mut c_void)
            })
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_length_iter_next(
    iter: *mut c_void,
    out_ts: *mut c_longlong,
    out_len: *mut u32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() || out_ts.is_null() || out_len.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { &mut *(iter as *mut FfiLengthIter) };
        match ffi_iter.iter.as_mut().and_then(|iter| iter.next_entry().transpose()) {
            Some(Ok((ts, len))) => {
                unsafe {
                    *out_ts = ts;
                    *out_len = len;
                }
                Ok(0)
            }
            Some(Err(e)) => Err(e),
            None => Ok(1),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_length_iter_close(iter: *mut c_void) {
    if !iter.is_null() {
        unsafe {
            drop(Box::from_raw(iter as *mut FfiLengthIter));
        }
    }
}

#[no_mangle]
pub extern "C" fn tmsl_iter_reverse(iter: *mut c_void, err_buf: *mut c_char, err_buf_len: usize) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { &mut *(iter as *mut FfiDataIter) };
        if let Some(iter) = ffi_iter.iter.take() {
            ffi_iter.iter = Some(iter.reverse());
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_iter_skip(iter: *mut c_void, count: usize, err_buf: *mut c_char, err_buf_len: usize) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { &mut *(iter as *mut FfiDataIter) };
        if let Some(iter) = ffi_iter.iter.take() {
            ffi_iter.iter = Some(iter.skip(count));
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_iter_collect_all(
    iter: *mut c_void,
    out_array: *mut *mut TmslDataEntry,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() || out_array.is_null() || out_array_len.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { Box::from_raw(iter as *mut FfiDataIter) };
        let Some(iter) = ffi_iter.iter else {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        };
        let rows = iter.collect_all()?;
        if rows.is_empty() {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        }
        let count = rows.len();
        let bytes = count * std::mem::size_of::<TmslDataEntry>();
        let array = unsafe { malloc(bytes) }.cast::<TmslDataEntry>();
        if array.is_null() {
            return Err(invalid_data("malloc failed"));
        }
        for (idx, (timestamp, data)) in rows.into_iter().enumerate() {
            let mut data_ptr: *mut c_uchar = ptr::null_mut();
            let mut data_len: usize = 0;
            write_alloc_bytes(&data, &mut data_ptr, &mut data_len)?;
            unsafe {
                *array.add(idx) = TmslDataEntry {
                    timestamp,
                    data: data_ptr,
                    data_len,
                };
            }
        }
        unsafe {
            *out_array = array;
            *out_array_len = count;
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_iter_collect_take(
    iter: *mut c_void,
    count: usize,
    out_array: *mut *mut TmslDataEntry,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() || out_array.is_null() || out_array_len.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { Box::from_raw(iter as *mut FfiDataIter) };
        let Some(iter) = ffi_iter.iter else {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        };
        let rows = iter.collect_take(count)?;
        if rows.is_empty() {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        }
        let count = rows.len();
        let bytes = count * std::mem::size_of::<TmslDataEntry>();
        let array = unsafe { malloc(bytes) }.cast::<TmslDataEntry>();
        if array.is_null() {
            return Err(invalid_data("malloc failed"));
        }
        for (idx, (timestamp, data)) in rows.into_iter().enumerate() {
            let mut data_ptr: *mut c_uchar = ptr::null_mut();
            let mut data_len: usize = 0;
            write_alloc_bytes(&data, &mut data_ptr, &mut data_len)?;
            unsafe {
                *array.add(idx) = TmslDataEntry {
                    timestamp,
                    data: data_ptr,
                    data_len,
                };
            }
        }
        unsafe {
            *out_array = array;
            *out_array_len = count;
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_data_entry_array_free(array: *mut TmslDataEntry, len: usize) {
    if !array.is_null() {
        unsafe {
            for i in 0..len {
                let entry = &*array.add(i);
                if !entry.data.is_null() {
                    free(entry.data as *mut c_void);
                }
            }
            free(array as *mut c_void);
        }
    }
}

#[no_mangle]
pub extern "C" fn tmsl_length_iter_reverse(iter: *mut c_void, err_buf: *mut c_char, err_buf_len: usize) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { &mut *(iter as *mut FfiLengthIter) };
        if let Some(iter) = ffi_iter.iter.take() {
            ffi_iter.iter = Some(iter.reverse());
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_length_iter_skip(iter: *mut c_void, count: usize, err_buf: *mut c_char, err_buf_len: usize) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { &mut *(iter as *mut FfiLengthIter) };
        if let Some(iter) = ffi_iter.iter.take() {
            ffi_iter.iter = Some(iter.skip(count));
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_length_iter_collect_all(
    iter: *mut c_void,
    out_array: *mut *mut TmslLengthEntry,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() || out_array.is_null() || out_array_len.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { Box::from_raw(iter as *mut FfiLengthIter) };
        let Some(iter) = ffi_iter.iter else {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        };
        let rows = iter.collect_all()?;
        if rows.is_empty() {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        }
        let count = rows.len();
        let bytes = count * std::mem::size_of::<TmslLengthEntry>();
        let array = unsafe { malloc(bytes) }.cast::<TmslLengthEntry>();
        if array.is_null() {
            return Err(invalid_data("malloc failed"));
        }
        for (idx, (timestamp, data_len)) in rows.into_iter().enumerate() {
            unsafe {
                *array.add(idx) = TmslLengthEntry {
                    timestamp,
                    data_len,
                };
            }
        }
        unsafe {
            *out_array = array;
            *out_array_len = count;
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_length_iter_collect_take(
    iter: *mut c_void,
    count: usize,
    out_array: *mut *mut TmslLengthEntry,
    out_array_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() || out_array.is_null() || out_array_len.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let ffi_iter = unsafe { Box::from_raw(iter as *mut FfiLengthIter) };
        let Some(iter) = ffi_iter.iter else {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        };
        let rows = iter.collect_take(count)?;
        if rows.is_empty() {
            unsafe {
                *out_array = ptr::null_mut();
                *out_array_len = 0;
            }
            return Ok(0);
        }
        let count = rows.len();
        let bytes = count * std::mem::size_of::<TmslLengthEntry>();
        let array = unsafe { malloc(bytes) }.cast::<TmslLengthEntry>();
        if array.is_null() {
            return Err(invalid_data("malloc failed"));
        }
        for (idx, (timestamp, data_len)) in rows.into_iter().enumerate() {
            unsafe {
                *array.add(idx) = TmslLengthEntry {
                    timestamp,
                    data_len,
                };
            }
        }
        unsafe {
            *out_array = array;
            *out_array_len = count;
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_open(
    dataset: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> usize {
    run_usize(err_buf, err_buf_len, || {
        with_dataset(dataset, |dataset| register_queue(QueueKind::Dataset(dataset.open_queue()?)))
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_close(
    queue_handle: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let entry = QUEUES
            .lock()
            .map_err(|_| invalid_data("queue registry mutex poisoned"))?
            .remove(&queue_handle)
            .ok_or_else(|| invalid_data("invalid queue handle"))?;
        remove_consumers_for_queue(queue_handle)?;
        match entry.kind {
            QueueKind::Dataset(queue) => queue.close()?,
            QueueKind::Journal(queue) => queue.close()?,
        }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_get_consumer_group_names(
    queue_handle: usize,
    out_names: *mut *mut *mut c_char,
    out_count: *mut u32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || match queue_kind(queue_handle)? {
        QueueKind::Dataset(queue) => {
            write_string_array(queue.get_consumer_group_names()?, out_names, out_count)?;
            Ok(0)
        }
        QueueKind::Journal(_) => Err(invalid_data("journal queue is not supported")),
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_open(
    queue_handle: usize,
    group_name: *const c_char,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> usize {
    tmsl_queue_consumer_open_with_config(
        queue_handle,
        group_name,
        ptr::null(),
        err_buf,
        err_buf_len,
    )
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_open_with_config(
    queue_handle: usize,
    group_name: *const c_char,
    config: *const TmslQueueConsumerConfigFFI,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> usize {
    run_usize(err_buf, err_buf_len, || {
        let group_name = cstr_to_str(group_name, "group_name")?.to_string();
        let config = consumer_config_from_ffi(config)?;
        match queue_kind(queue_handle)? {
            QueueKind::Dataset(queue) => {
                let consumer = queue.open_consumer_with_config(&group_name, config)?;
                register_consumer(queue_handle, group_name, ConsumerKind::Dataset(consumer))
            }
            QueueKind::Journal(_) => Err(invalid_data(
                "journal queue requires tmsl_journal_queue_consumer_open",
            )),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_drop(
    queue_handle: usize,
    consumer_handle: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let consumers = CONSUMERS
            .lock()
            .map_err(|_| invalid_data("consumer registry mutex poisoned"))?;
        let consumer = consumers
            .get(&consumer_handle)
            .ok_or_else(|| invalid_data("invalid consumer handle"))?;
        if consumer.queue_id != queue_handle {
            return Err(invalid_data("consumer does not belong to queue"));
        }
        let group_name = consumer.group_name.clone();
        drop(consumers);
        match queue_kind(queue_handle)? {
            QueueKind::Dataset(queue) => queue.drop_consumer(&group_name)?,
            QueueKind::Journal(_) => {
                return Err(invalid_data("journal consumer drop is not supported"))
            }
        }
        remove_dataset_consumers_for_group(queue_handle, &group_name)?;
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_push(
    queue_handle: usize,
    data: *const c_uchar,
    data_len: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_longlong {
    run_i64(err_buf, err_buf_len, || {
        let data = checked_input_slice(data, data_len)?;
        match queue_kind(queue_handle)? {
            QueueKind::Dataset(queue) => Ok(queue.push(data)?),
            QueueKind::Journal(_) => Err(invalid_data("cannot push to journal queue")),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_poll(
    consumer_handle: usize,
    timeout_ms: c_longlong,
    out_timestamp: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_timestamp.is_null() {
            return Err(invalid_data("out_timestamp is null"));
        }
        let timeout = Duration::from_millis(timeout_ms.max(0) as u64);
        match consumer_kind(consumer_handle)? {
            ConsumerKind::Dataset(consumer) => match consumer.poll(timeout)? {
                Some((ts, data)) => {
                    unsafe {
                        *out_timestamp = ts;
                    }
                    write_alloc_bytes(&data, out_data, out_data_len)?;
                    Ok(0)
                }
                None => Ok(-2),
            },
            ConsumerKind::Journal(_) => Err(invalid_data(
                "journal consumer requires tmsl_journal_queue_poll",
            )),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_ack(
    consumer_handle: usize,
    timestamp: c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || match consumer_kind(consumer_handle)? {
        ConsumerKind::Dataset(consumer) => consumer.ack(timestamp).map(|_| 0),
        ConsumerKind::Journal(_) => Err(invalid_data(
            "journal consumer requires tmsl_journal_queue_ack",
        )),
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_poll_callback(
    consumer_handle: usize,
    callback: TmslQueuePollCallback,
    userdata: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let callback: Option<QueuePollCallback> = callback.map(|cb| {
            let userdata = userdata as usize;
            Arc::new(move || cb(userdata as *mut c_void)) as QueuePollCallback
        });
        match consumer_kind(consumer_handle)? {
            ConsumerKind::Dataset(consumer) => consumer.poll_callback(callback).map(|_| 0),
            ConsumerKind::Journal(_) => Err(invalid_data(
                "journal consumer requires tmsl_journal_queue_consumer_poll_callback",
            )),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_flush(
    consumer_handle: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || match consumer_kind(consumer_handle)? {
        ConsumerKind::Dataset(consumer) => consumer.flush().map(|_| 0),
        ConsumerKind::Journal(_) => Err(invalid_data(
            "journal consumer requires journal-specific API",
        )),
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_close(
    queue_handle: usize,
    consumer_handle: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let consumers = CONSUMERS
            .lock()
            .map_err(|_| invalid_data("consumer registry mutex poisoned"))?;
        let consumer = consumers
            .get(&consumer_handle)
            .ok_or_else(|| invalid_data("invalid consumer handle"))?;
        if consumer.queue_id != queue_handle {
            return Err(invalid_data("consumer does not belong to queue"));
        }
        let group_name = consumer.group_name.clone();
        let kind = consumer.kind.clone();
        drop(consumers);

        match kind {
            ConsumerKind::Dataset(consumer) => consumer.close()?,
            ConsumerKind::Journal(_) => {
                return Err(invalid_data(
                    "journal consumer requires journal-specific API",
                ))
            }
        }
        remove_dataset_consumers_for_group(queue_handle, &group_name)?;
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_queue_consumer_inspect(
    consumer_handle: usize,
    out_result: *mut TmslQueueConsumerInspectResultFFI,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || match consumer_kind(consumer_handle)? {
        ConsumerKind::Dataset(consumer) => {
            write_queue_consumer_inspect_result(consumer.inspect()?, out_result)?;
            Ok(0)
        }
        ConsumerKind::Journal(_) => Err(invalid_data(
            "journal consumer requires journal-specific API",
        )),
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_latest_sequence(
    store: *mut c_void,
    out_sequence: *mut c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_sequence.is_null() {
            return Err(invalid_data("out_sequence is null"));
        }
        with_store_mut(store, |store| {
            unsafe {
                *out_sequence = store.journal_latest_sequence()?.unwrap_or(0);
            }
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_read(
    store: *mut c_void,
    sequence: c_longlong,
    out_sequence: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_sequence.is_null() {
            return Err(invalid_data("out_sequence is null"));
        }
        with_store_mut(store, |store| match store.journal_read(sequence)? {
            Some((seq, data)) => {
                unsafe {
                    *out_sequence = seq;
                }
                write_alloc_bytes(&data, out_data, out_data_len)?;
                Ok(0)
            }
            None => Ok(1),
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_query(
    store: *mut c_void,
    start_sequence: c_longlong,
    end_sequence: c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    run_ptr(err_buf, err_buf_len, || {
        with_store_mut(store, |store| {
            let rows = store.journal_query(start_sequence, end_sequence)?;
            Ok(Box::into_raw(Box::new(FfiJournalIter { rows, position: 0 })) as *mut c_void)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_iter_next(
    iter: *mut c_void,
    out_sequence: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if iter.is_null() || out_sequence.is_null() {
            return Err(invalid_data("null pointer"));
        }
        let iter = unsafe { &mut *(iter as *mut FfiJournalIter) };
        if iter.position >= iter.rows.len() {
            return Ok(1);
        }
        let (ts, data) = &iter.rows[iter.position];
        iter.position += 1;
        unsafe {
            *out_sequence = *ts;
        }
        write_alloc_bytes(data, out_data, out_data_len)?;
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_iter_close(iter: *mut c_void) {
    if !iter.is_null() {
        unsafe {
            drop(Box::from_raw(iter as *mut FfiJournalIter));
        }
    }
}

#[no_mangle]
pub extern "C" fn tmsl_journal_queue_open(
    store: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> usize {
    run_usize(err_buf, err_buf_len, || {
        with_store_mut(store, |store| register_queue(QueueKind::Journal(store.open_journal_queue()?)))
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_queue_close(
    queue_handle: usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    tmsl_queue_close(queue_handle, err_buf, err_buf_len)
}

#[no_mangle]
pub extern "C" fn tmsl_journal_queue_consumer_open(
    queue_handle: usize,
    group_name: *const c_char,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> usize {
    tmsl_journal_queue_consumer_open_with_config(
        queue_handle,
        group_name,
        ptr::null(),
        err_buf,
        err_buf_len,
    )
}

#[no_mangle]
pub extern "C" fn tmsl_journal_queue_consumer_open_with_config(
    queue_handle: usize,
    group_name: *const c_char,
    config: *const TmslQueueConsumerConfigFFI,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> usize {
    run_usize(err_buf, err_buf_len, || {
        let group_name = cstr_to_str(group_name, "group_name")?.to_string();
        let config = consumer_config_from_ffi(config)?;
        match queue_kind(queue_handle)? {
            QueueKind::Journal(queue) => {
                let consumer = queue.open_consumer_with_config(&group_name, config)?;
                register_consumer(queue_handle, group_name, ConsumerKind::Journal(consumer))
            }
            QueueKind::Dataset(_) => Err(invalid_data(
                "dataset queue requires tmsl_queue_consumer_open",
            )),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_queue_consumer_poll_callback(
    consumer_handle: usize,
    callback: TmslQueuePollCallback,
    userdata: *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        let callback: Option<QueuePollCallback> = callback.map(|cb| {
            let userdata = userdata as usize;
            Arc::new(move || cb(userdata as *mut c_void)) as QueuePollCallback
        });
        match consumer_kind(consumer_handle)? {
            ConsumerKind::Journal(consumer) => consumer.poll_callback(callback).map(|_| 0),
            ConsumerKind::Dataset(_) => Err(invalid_data(
                "dataset consumer requires tmsl_queue_consumer_poll_callback",
            )),
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_queue_poll(
    consumer_handle: usize,
    timeout_ms: c_longlong,
    out_sequence: *mut c_longlong,
    out_data: *mut *mut c_uchar,
    out_data_len: *mut usize,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_sequence.is_null() {
            return Err(invalid_data("out_sequence is null"));
        }
        let timeout = Duration::from_millis(timeout_ms.max(0) as u64);
        match consumer_kind(consumer_handle)? {
            ConsumerKind::Journal(consumer) => match consumer.poll(timeout)? {
                Some((seq, data)) => {
                    unsafe {
                        *out_sequence = seq;
                    }
                    write_alloc_bytes(&data, out_data, out_data_len)?;
                    Ok(0)
                }
                None => Ok(-2),
            },
            ConsumerKind::Dataset(_) => {
                Err(invalid_data("dataset consumer requires tmsl_queue_poll"))
            }
        }
    })
}

#[no_mangle]
pub extern "C" fn tmsl_journal_queue_ack(
    consumer_handle: usize,
    sequence: c_longlong,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || match consumer_kind(consumer_handle)? {
        ConsumerKind::Journal(consumer) => consumer.ack(sequence).map(|_| 0),
        ConsumerKind::Dataset(_) => Err(invalid_data("dataset consumer requires tmsl_queue_ack")),
    })
}

fn fill_inspect_result(
    inspect: DataSetInspectResult,
    out_result: *mut TmslInspectResult,
) -> timslite::Result<()> {
    let latest = inspect.state.latest_written_timestamp.unwrap_or(0);
    let min_ts = inspect.state.min_timestamp.unwrap_or(0);
    let max_ts = inspect.state.max_timestamp.unwrap_or(0);
    let base_ts = inspect.state.base_timestamp.unwrap_or(0);
    unsafe {
        *out_result = TmslInspectResult {
            info: TmslDataSetInfo {
                name: cstring_ptr(inspect.info.name)?,
                dataset_type: cstring_ptr(inspect.info.dataset_type)?,
                base_dir: cstring_ptr(inspect.info.base_dir)?,
                identifier: inspect.info.identifier,
                data_segment_size: inspect.info.data_segment_size,
                index_segment_size: inspect.info.index_segment_size,
                initial_data_segment_size: inspect.info.initial_data_segment_size,
                initial_index_segment_size: inspect.info.initial_index_segment_size,
                compress_type: inspect.info.compress_type,
                compress_level: inspect.info.compress_level,
                index_continuous: inspect.info.index_continuous,
                retention_window: inspect.info.retention_window,
                timestamp_units_per_seconds: inspect.info.timestamp_units_per_seconds,
                index_data_size: inspect.info.index_data_size,
                enable_journal: inspect.info.enable_journal as u8,
                create_time: inspect.info.create_time,
            },
            state: TmslDataSetState {
                has_latest_written_timestamp: inspect.state.latest_written_timestamp.is_some() as u8,
                latest_written_timestamp: latest,
                open_data_segments: inspect.state.open_data_segments,
                data_segments: inspect.state.data_segments,
                total_record_count: inspect.state.total_record_count,
                total_data_size: inspect.state.total_data_size,
                total_uncompressed_size: inspect.state.total_uncompressed_size,
                total_invalid_record_count: inspect.state.total_invalid_record_count,
                has_min_timestamp: inspect.state.min_timestamp.is_some() as u8,
                min_timestamp: min_ts,
                has_max_timestamp: inspect.state.max_timestamp.is_some() as u8,
                max_timestamp: max_ts,
                open_index_segments: inspect.state.open_index_segments,
                index_segments: inspect.state.index_segments,
                pending_index_entries: inspect.state.pending_index_entries,
                has_base_timestamp: inspect.state.base_timestamp.is_some() as u8,
                base_timestamp: base_ts,
                read_only: inspect.state.read_only as u8,
                has_block_cache: inspect.state.has_block_cache as u8,
                has_journal: inspect.state.has_journal as u8,
                has_queue: inspect.state.has_queue as u8,
                queue_consumer_groups: inspect.state.queue_consumer_groups,
            },
        };
    }
    Ok(())
}

#[no_mangle]
pub extern "C" fn tmsl_store_inspect_dataset(
    store: *mut c_void,
    name: *const c_char,
    dataset_type: *const c_char,
    out_result: *mut TmslInspectResult,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> c_int {
    run_int(err_buf, err_buf_len, || {
        if out_result.is_null() {
            return Err(invalid_data("out_result is null"));
        }
        let name = cstr_to_str(name, "name")?;
        let dataset_type = cstr_to_str(dataset_type, "dataset_type")?;
        with_store_mut(store, |store| {
            let inspect = store.inspect_dataset(name, dataset_type)?;
            fill_inspect_result(inspect, out_result)?;
            Ok(0)
        })
    })
}

#[no_mangle]
pub extern "C" fn tmsl_free_inspect_result(result: *mut TmslInspectResult) {
    if result.is_null() {
        return;
    }
    unsafe {
        let info = &mut (*result).info;
        if !info.name.is_null() {
            drop(CString::from_raw(info.name));
            info.name = ptr::null_mut();
        }
        if !info.dataset_type.is_null() {
            drop(CString::from_raw(info.dataset_type));
            info.dataset_type = ptr::null_mut();
        }
        if !info.base_dir.is_null() {
            drop(CString::from_raw(info.base_dir));
            info.base_dir = ptr::null_mut();
        }
    }
}

#[cfg(test)]
mod index_struct_validation_tests {
    use super::*;

    #[repr(align(8))]
    struct AlignedBytes([u8; 64]);

    #[test]
    fn validate_values_accepts_empty_and_aligned() {
        assert!(validate_index_struct_values(std::ptr::null(), 0).is_ok());
        let value = index_struct_value_to_ffi(IndexStructValue::U64(1));
        assert!(validate_index_struct_values(&value, 1).is_ok());
    }

    #[test]
    fn validate_values_rejects_null() {
        assert!(validate_index_struct_values(std::ptr::null(), 1).is_err());
    }

    #[test]
    fn validate_values_rejects_oversized_count_before_deref() {
        let value = index_struct_value_to_ffi(IndexStructValue::U64(0));
        assert!(validate_index_struct_values(&value, usize::MAX).is_err());
    }

    #[test]
    fn validate_values_rejects_misaligned_pointer() {
        let storage = AlignedBytes([0u8; 64]);
        let misaligned = unsafe { storage.0.as_ptr().add(1) } as *const TmslIndexStructValue;
        assert!(validate_index_struct_values(misaligned, 1).is_err());
    }

    #[test]
    fn validate_output_slot_accepts_aligned_and_rejects_null_or_misaligned() {
        let mut slot: usize = 0;
        assert!(validate_output_slot(&mut slot, "slot").is_ok());
        assert!(validate_output_slot(std::ptr::null_mut::<usize>(), "slot").is_err());
        let mut storage = AlignedBytes([0u8; 64]);
        let misaligned = unsafe { storage.0.as_mut_ptr().add(1) } as *mut usize;
        assert!(validate_output_slot(misaligned, "slot").is_err());
    }

    #[test]
    fn checked_input_slice_rejects_oversized_length_before_slice_creation() {
        let data = [0u8; 1];
        assert!(checked_input_slice(data.as_ptr(), usize::MAX).is_err());
    }

    #[test]
    fn validate_output_slot_pair_allows_adjacent_and_rejects_overlap() {
        let mut storage = AlignedBytes([0u8; 64]);
        let base = storage.0.as_mut_ptr();
        let first = base as *mut *mut c_uchar;
        let adjacent = unsafe { base.add(8) } as *mut usize;
        assert!(validate_output_slot_pair(first, "first", adjacent, "adjacent").is_ok());

        let same = base as *mut usize;
        assert!(validate_output_slot_pair(first, "first", same, "same").is_err());

        let partial = unsafe { base.add(4) } as *mut usize;
        assert!(validate_output_slot_pair(first, "first", partial, "partial").is_err());
    }
}
