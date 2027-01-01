//! DataSet: aggregates DataSegmentSet + TimeIndex for a (name, type) pair.
//!
//! Lifecycle: `create` (explicit, with parameters) / `open` (reads from meta) / `close` / `drop_dataset`.
//! Dataset creation parameters are written to the meta file and are immutable.
//! Subsequent opens read those values from meta.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::bg::{DataSetFlushTarget, SegmentDirtySink, SegmentFlushQueue, SegmentFlushTarget};
use crate::cache::{BlockCache, ScanBlockCache};
#[cfg(test)]
use crate::config::DEFAULT_INDEX_RESERVED_SIZE;
use crate::config::{validate_dataset_config_values, validate_index_reserved_size, DataSetConfig};
use crate::dataset_state::{DatasetStateFile, DatasetStateSnapshot};
use crate::dictionary::{validate_dictionary_name, DatasetDictionary};
use crate::error::{Result, TmslError};
use crate::header::{TIMESTAMP_MAX_SENTINEL, TIMESTAMP_MIN_SENTINEL};
use crate::index::segment::{IndexEntry, BLOCK_OFFSET_FILLER};
use crate::index::{
    ArchivedIndexTimestampRangeSink, IndexCursorEntry, IndexCursorSpec, IndexEntryPosition,
    IndexEntryReadGuard, IndexForwardWriter, IndexReader, PreparedIndexDataUpdate, TimeIndex,
};
use crate::journal::JournalRecordKind;
use crate::meta::DataSetMeta;
use crate::query::hot_block::HotBlockCache;
use crate::query::iter::QueryIterator;
use crate::query::length_iter::QueryLengthIterator;
use crate::queue::{
    flush_queue_state_file, flush_queue_state_files, queue_dir_for, DatasetQueue, QueueInner,
    QueueNotifier,
};
use crate::segment::data::MAX_RECORD_DATA_SIZE;
use crate::segment::ReadIndexEntry;
use crate::segment::{DataSegmentArchiveSink, DataSegmentSet, OpenDataSegmentReader, SegmentStats};
use crate::util::ActivityClock;
#[cfg(test)]
use crate::util::ACTIVITY_START;
use crate::{CompiledIndexFilter, CompiledIndexStruct, IndexFilter};

type QueueCondvarPair = Arc<QueueNotifier>;

const QUERY_EXIST_MAX_BITMAP_BYTES: usize = 4 * 1024 * 1024;

#[cfg(test)]
type TestInterleaveHook = std::cell::RefCell<Option<Box<dyn FnOnce()>>>;

#[cfg(test)]
thread_local! {
    static AFTER_POINT_INDEX_LOOKUP: TestInterleaveHook = const { std::cell::RefCell::new(None) };
    static AFTER_FORWARD_PREPARE: TestInterleaveHook = const { std::cell::RefCell::new(None) };
    static AFTER_FORWARD_INDEX_WRITE: TestInterleaveHook = const { std::cell::RefCell::new(None) };
    static AFTER_CLOSE_MARK: TestInterleaveHook = const { std::cell::RefCell::new(None) };
}

fn current_unix_seconds() -> Result<i64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| TmslError::InvalidData("system time is before Unix epoch".into()))?;
    let seconds = duration.as_secs();
    if seconds > i64::MAX as u64 {
        return Err(TmslError::InvalidData(
            "system time exceeds i64 Unix timestamp range".into(),
        ));
    }
    Ok(seconds as i64)
}

/// Map Unix seconds into dataset timestamp units via checked i128 math.
/// `timestamp_units_per_seconds == 0` keeps the legacy identity mapping.
fn scale_unix_seconds(unix_seconds: i64, timestamp_units_per_seconds: u64) -> Result<i64> {
    if unix_seconds < 0 {
        return Err(TmslError::InvalidData(
            "system time is before Unix epoch".into(),
        ));
    }
    if timestamp_units_per_seconds == 0 {
        return Ok(unix_seconds);
    }
    let scaled = i128::from(unix_seconds)
        .checked_mul(i128::from(timestamp_units_per_seconds))
        .ok_or_else(|| TmslError::InvalidData("wall-clock timestamp scale overflow".into()))?;
    i64::try_from(scaled).map_err(|_| {
        TmslError::InvalidData("wall-clock timestamp exceeds i64 timestamp range".into())
    })
}

/// Shared, independently synchronized handle to the dataset's single state
/// file. Archive callbacks take this lock only for the duration of the state
/// update and never call back into the dataset, segment registry or segments.
#[derive(Clone)]
struct SharedDatasetState(Arc<Mutex<DatasetStateFile>>);

impl SharedDatasetState {
    fn new(state: DatasetStateFile) -> Self {
        Self(Arc::new(Mutex::new(state)))
    }

    fn lock(&self) -> MutexGuard<'_, DatasetStateFile> {
        self.0.lock().expect("dataset state mutex poisoned")
    }

    fn snapshot(&self) -> DatasetStateSnapshot {
        self.lock().snapshot()
    }

    fn archived_until_offset(&self) -> u64 {
        self.lock().archived_until_offset()
    }

    #[cfg(test)]
    fn is_dirty(&self) -> bool {
        self.lock().is_dirty()
    }

    fn sync(&self) -> Result<()> {
        self.lock().sync()
    }

    fn close(&self) -> Result<()> {
        self.lock().close()
    }

    fn add_invalid_record(&self) -> Result<()> {
        self.lock().add_invalid_record()
    }

    fn set_timestamp_range(&self, min_timestamp: i64, max_timestamp: i64) -> Result<()> {
        self.lock()
            .set_timestamp_range(min_timestamp, max_timestamp)
    }

    fn advance_retention_floor(&self, candidate: i64) -> Result<i64> {
        self.lock().advance_retention_floor(candidate)
    }

    fn subtract_data_segment(&self, stats: SegmentStats) -> Result<()> {
        self.lock().subtract_data_segment(stats)
    }

    fn data_archive_sink(&self) -> DatasetStateDataArchiveSink {
        DatasetStateDataArchiveSink {
            state: self.clone(),
        }
    }

    fn index_archive_sink(&self) -> DatasetStateIndexArchiveSink {
        DatasetStateIndexArchiveSink {
            state: self.clone(),
        }
    }
}

struct DatasetStateDataArchiveSink {
    state: SharedDatasetState,
}

impl DataSegmentArchiveSink for DatasetStateDataArchiveSink {
    fn archived_until_offset(&self) -> u64 {
        self.state.archived_until_offset()
    }

    fn archive_data_segments(
        &mut self,
        archived_until_offset: u64,
        segments: &[SegmentStats],
    ) -> Result<()> {
        self.state
            .lock()
            .archive_data_segments(archived_until_offset, segments)
    }
}

struct DatasetStateIndexArchiveSink {
    state: SharedDatasetState,
}

impl ArchivedIndexTimestampRangeSink for DatasetStateIndexArchiveSink {
    fn set_archived_index_timestamp_range(&mut self, range: Option<(i64, i64)>) -> Result<()> {
        match range {
            Some((min_ts, max_ts)) => self.state.set_timestamp_range(min_ts, max_ts),
            None => self
                .state
                .set_timestamp_range(TIMESTAMP_MIN_SENTINEL, TIMESTAMP_MAX_SENTINEL),
        }
    }
}

pub(crate) trait DataSetJournalSink: Send + Sync {
    fn preflight_index_event(
        &self,
        kind: JournalRecordKind,
        identifier: u64,
        index_data_len: usize,
    ) -> Result<()>;
    fn record_write(
        &self,
        identifier: u64,
        entry: IndexEntry,
        index_data: Option<&[u8]>,
    ) -> Result<Option<Arc<QueueNotifier>>>;
    fn record_delete(
        &self,
        identifier: u64,
        entry: IndexEntry,
    ) -> Result<Option<Arc<QueueNotifier>>>;
    fn record_append(
        &self,
        identifier: u64,
        entry: IndexEntry,
        data_offset: u32,
        data_len: u32,
        index_data: Option<&[u8]>,
    ) -> Result<Option<Arc<QueueNotifier>>>;
    fn record_index_data_write(
        &self,
        identifier: u64,
        timestamp: i64,
        index_data_offset: u32,
        index_data: &[u8],
    ) -> Result<Option<Arc<QueueNotifier>>>;
}

pub(crate) trait DataSetLifecycleSink: Send + Sync {
    fn dataset_closed(&self, key: &DataSetKey);
}

#[derive(Clone, Default)]
pub(crate) struct DataSetRuntimeContext {
    block_cache: Option<Arc<BlockCache>>,
    journal: Option<Arc<dyn DataSetJournalSink>>,
    flush_queue: Option<SegmentFlushQueue>,
    lifecycle: Option<Arc<dyn DataSetLifecycleSink>>,
    read_only: bool,
}

impl DataSetRuntimeContext {
    fn segment_dirty_sink(&self, id: &DataSetKey) -> Option<SegmentDirtySink> {
        self.flush_queue
            .as_ref()
            .map(|queue| SegmentDirtySink::new(id.clone(), Arc::clone(queue)))
    }

    pub(crate) fn new_flush_queue() -> SegmentFlushQueue {
        Arc::new(Mutex::new(VecDeque::new()))
    }

    pub(crate) fn new(
        block_cache: Option<Arc<BlockCache>>,
        journal: Option<Arc<dyn DataSetJournalSink>>,
        flush_queue: Option<SegmentFlushQueue>,
    ) -> Self {
        Self {
            block_cache,
            journal,
            flush_queue,
            lifecycle: None,
            read_only: false,
        }
    }

    pub(crate) fn with_lifecycle(mut self, lifecycle: Arc<dyn DataSetLifecycleSink>) -> Self {
        self.lifecycle = Some(lifecycle);
        self
    }

    pub(crate) fn with_read_only(mut self) -> Self {
        self.journal = None;
        self.flush_queue = None;
        self.read_only = true;
        self
    }

    #[cfg(test)]
    pub(crate) fn read_only() -> Self {
        Self {
            block_cache: None,
            journal: None,
            flush_queue: None,
            lifecycle: None,
            read_only: true,
        }
    }
}

fn validate_record_data_len(data_len: usize) -> Result<()> {
    if data_len > MAX_RECORD_DATA_SIZE {
        return Err(TmslError::InvalidData(
            "record data_len exceeds 4MiB limit".into(),
        ));
    }
    Ok(())
}

fn data_len_u32(data_len: usize) -> Result<u32> {
    u32::try_from(data_len).map_err(|_| TmslError::InvalidData("data_len exceeds u32".into()))
}

/// Dataset key for identifying a (name, type) pair.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub(crate) struct DataSetKey {
    pub(crate) name: String,
    pub(crate) dataset_type: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteBranch {
    Normal,
    Correction,
    OutOfOrder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteOutcome {
    pub index_entry: IndexEntry,
    pub branch: WriteBranch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeleteOutcome {
    pub old_index_entry: IndexEntry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendOutcome {
    pub index_entry: IndexEntry,
    pub data_offset: u32,
    pub data_len: u32,
}

#[derive(Clone, Copy)]
enum RecordMutation {
    Write,
    Append,
}

impl RecordMutation {
    fn read_only_error(self) -> &'static str {
        match self {
            RecordMutation::Write => "read-only dataset cannot be written",
            RecordMutation::Append => "read-only dataset cannot be appended",
        }
    }

    fn journal_kind(self) -> JournalRecordKind {
        match self {
            RecordMutation::Write => JournalRecordKind::DataWrite,
            RecordMutation::Append => JournalRecordKind::DataAppend,
        }
    }
}

#[derive(Clone, Copy)]
enum WriteTimestamp {
    Exact(i64),
    WallClock,
    Queue,
}

struct PreparedForwardWrite {
    entry: IndexEntry,
    archive_sink: DatasetStateIndexArchiveSink,
    journal: Option<Arc<dyn DataSetJournalSink>>,
    identifier: u64,
    notify: Option<Arc<QueueNotifier>>,
    data_len: u32,
}

struct ScanProjection<'a> {
    last: &'a mut Option<OpenDataSegmentReader>,
    hot: &'a mut HotBlockCache,
    scratch: Option<&'a mut ScanBlockCache>,
}

impl PreparedForwardWrite {
    fn finish(
        self,
        mutation: RecordMutation,
        index_data: Option<&[u8]>,
    ) -> Result<Option<Arc<QueueNotifier>>> {
        if let Some(journal) = self.journal {
            return match mutation {
                RecordMutation::Write => {
                    journal.record_write(self.identifier, self.entry, index_data)
                }
                RecordMutation::Append => {
                    journal.record_append(self.identifier, self.entry, 0, self.data_len, index_data)
                }
            };
        }
        Ok(None)
    }
}

fn run_journal_callbacks(notify: Option<Arc<QueueNotifier>>) {
    if let Some(notify) = notify {
        notify.run_callbacks();
    }
}

/// Atomically published committed timestamp shared by `DataSet` and the
/// locked `DataSetInner` state.
#[derive(Clone)]
struct CommittedTimestamp(Arc<AtomicI64>);

impl CommittedTimestamp {
    fn new(initial: Option<i64>) -> Self {
        Self(Arc::new(AtomicI64::new(initial.unwrap_or(i64::MIN))))
    }

    fn load(&self) -> i64 {
        self.0.load(Ordering::Acquire)
    }

    fn publish(&self, timestamp: i64) {
        self.0.store(timestamp, Ordering::Release);
    }
}

/// When the watermark is MIN, only the index can distinguish an empty dataset
/// from a materialized MIN slot (including a deleted slot). Used under writer
/// serialization, never on the lock-free watermark getter.
fn materialized_latest(timestamp: i64, index: &IndexReader) -> Result<Option<i64>> {
    if timestamp != i64::MIN {
        return Ok(Some(timestamp));
    }
    let Some(segment) = index.point_segment(timestamp)? else {
        return Ok(None);
    };
    let entry = segment.lock_checked_entry(timestamp)?;
    Ok(entry.map(|_| timestamp))
}

/// Shared read-side state for a single `DataSet` instance.
///
/// `DataSet` and `DataSetInner` share this handle so permanent close visibility,
/// activity timestamps, retention configuration and effective retention
/// thresholds are read from one independently synchronized source.
#[derive(Clone)]
struct DatasetSharedState {
    inner: Arc<DatasetSharedStateInner>,
}

struct DatasetSharedStateInner {
    id: DataSetKey,
    closed: AtomicBool,
    activity_clock: ActivityClock,
    retention_window: u64,
    timestamp_units_per_seconds: u64,
    committed_timestamp: CommittedTimestamp,
    dataset_state: SharedDatasetState,
    block_cache: RwLock<Option<Arc<BlockCache>>>,
    #[cfg(test)]
    wall_clock_unix_seconds: Mutex<Option<i64>>,
    #[cfg(test)]
    idle_close_now: Mutex<Option<Instant>>,
}

impl DatasetSharedState {
    fn new(
        id: DataSetKey,
        retention_window: u64,
        timestamp_units_per_seconds: u64,
        committed_timestamp: CommittedTimestamp,
        dataset_state: SharedDatasetState,
    ) -> Self {
        Self {
            inner: Arc::new(DatasetSharedStateInner {
                id,
                closed: AtomicBool::new(false),
                activity_clock: ActivityClock::now(),
                retention_window,
                timestamp_units_per_seconds,
                committed_timestamp,
                dataset_state,
                block_cache: RwLock::new(None),
                #[cfg(test)]
                wall_clock_unix_seconds: Mutex::new(None),
                #[cfg(test)]
                idle_close_now: Mutex::new(None),
            }),
        }
    }

    fn ensure_open(&self) -> Result<()> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(TmslError::InvalidData(format!(
                "dataset {}/{} is closed",
                self.inner.id.name, self.inner.id.dataset_type
            )));
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    fn mark_closed(&self) {
        self.inner.closed.store(true, Ordering::Release);
    }

    fn touch(&self) {
        self.inner.activity_clock.touch();
    }

    fn last_used_at(&self) -> Instant {
        self.inner.activity_clock.get()
    }

    fn retention_window(&self) -> u64 {
        self.inner.retention_window
    }

    fn latest_written_timestamp(&self) -> i64 {
        self.inner.committed_timestamp.load()
    }

    fn scoped_block_cache(&self) -> Option<Arc<BlockCache>> {
        self.inner
            .block_cache
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn set_block_cache(&self, cache: Option<Arc<BlockCache>>) {
        *self
            .inner
            .block_cache
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = cache;
    }

    fn wall_clock_timestamp(&self) -> Result<i64> {
        scale_unix_seconds(
            self.current_unix_seconds()?,
            self.inner.timestamp_units_per_seconds,
        )
    }

    fn current_unix_seconds(&self) -> Result<i64> {
        #[cfg(test)]
        if let Some(seconds) = *self
            .inner
            .wall_clock_unix_seconds
            .lock()
            .expect("dataset shared state clock mutex poisoned")
        {
            return Ok(seconds);
        }
        current_unix_seconds()
    }

    /// Compute retention expiration threshold, if retention is enabled.
    ///
    /// Legacy (`timestamp_units_per_seconds == 0`): `latest_written_timestamp -
    /// retention_window`, never reads the wall clock. Wall-clock mode:
    /// monotonic `max(persisted retention floor, now_units - retention_window)`.
    fn retention_threshold(&self) -> Result<Option<i64>> {
        if self.inner.retention_window == 0 {
            return Ok(None);
        }
        let window = i64::try_from(self.inner.retention_window).map_err(|_| {
            TmslError::InvalidData(format!(
                "retention_window {} exceeds i64 range",
                self.inner.retention_window
            ))
        })?;
        if self.inner.timestamp_units_per_seconds == 0 {
            return Ok(Some(self.latest_written_timestamp().saturating_sub(window)));
        }
        let candidate = self.wall_clock_timestamp()?.saturating_sub(window);
        let persisted = self.inner.dataset_state.snapshot().retention_floor;
        let effective = if persisted == TIMESTAMP_MIN_SENTINEL {
            candidate
        } else {
            persisted.max(candidate)
        };
        Ok(Some(effective))
    }

    fn is_expired(&self, timestamp: i64) -> Result<bool> {
        Ok(self
            .retention_threshold()?
            .is_some_and(|threshold| timestamp < threshold))
    }

    #[cfg(test)]
    fn set_last_used_at_for_test(&self, at: Instant) {
        self.inner.activity_clock.set(at);
    }

    #[cfg(test)]
    fn set_wall_clock_unix_seconds_for_test(&self, seconds: Option<i64>) {
        *self
            .inner
            .wall_clock_unix_seconds
            .lock()
            .expect("dataset shared state clock mutex poisoned") = seconds;
    }

    fn idle_close_now(&self) -> Instant {
        #[cfg(test)]
        if let Some(now) = *self
            .inner
            .idle_close_now
            .lock()
            .expect("dataset shared state idle close clock mutex poisoned")
        {
            return now;
        }
        Instant::now()
    }

    #[cfg(test)]
    fn set_idle_close_now_for_test(&self, now: Option<Instant>) {
        *self
            .inner
            .idle_close_now
            .lock()
            .expect("dataset shared state idle close clock mutex poisoned") = now;
    }
}

#[derive(Clone)]
pub struct DataSet {
    inner: Arc<Mutex<DataSetInner>>,
    index_writer: Arc<Mutex<IndexForwardWriter>>,
    committed_timestamp: CommittedTimestamp,
    shared_state: DatasetSharedState,
    index_reader: crate::index::IndexReader,
    data_reader: crate::segment::DataSegmentReader,
    index_data_size: u32,
    queue_state_flush_sink: Arc<Mutex<Option<SegmentDirtySink>>>,
}

impl DataSet {
    fn new(inner: DataSetInner) -> Self {
        let committed_timestamp = inner.committed_timestamp.clone();
        let shared_state = inner.shared_state.clone();
        shared_state.set_block_cache(inner.scoped_block_cache());
        let queue_state_flush_sink = inner.runtime_context.segment_dirty_sink(&inner.id);
        let index_reader = inner.time_index.reader();
        let index_writer = inner.time_index.forward_writer();
        let data_reader = inner.segments.reader();
        let index_data_size = inner.config.index_data_size;
        Self {
            inner: Arc::new(Mutex::new(inner)),
            index_writer: Arc::new(Mutex::new(index_writer)),
            committed_timestamp,
            shared_state,
            index_reader,
            data_reader,
            index_data_size,
            queue_state_flush_sink: Arc::new(Mutex::new(queue_state_flush_sink)),
        }
    }

    fn lock_inner(&self) -> Result<MutexGuard<'_, DataSetInner>> {
        self.inner
            .lock()
            .map_err(|_| TmslError::InvalidData("dataset mutex poisoned".into()))
    }

    fn lock_index_writer(&self) -> Result<MutexGuard<'_, IndexForwardWriter>> {
        self.index_writer
            .lock()
            .map_err(|_| TmslError::InvalidData("index writer mutex poisoned".into()))
    }

    fn with_inner<T>(&self, f: impl FnOnce(&mut DataSetInner) -> Result<T>) -> Result<T> {
        let mut inner = self.lock_inner()?;
        let _index_writer = self.lock_index_writer()?;
        f(&mut inner)
    }

    fn with_open_inner<T>(&self, f: impl FnOnce(&mut DataSetInner) -> Result<T>) -> Result<T> {
        let mut inner = self.lock_inner()?;
        let _index_writer = self.lock_index_writer()?;
        self.shared_state.ensure_open()?;
        f(&mut inner)
    }

    fn with_open_foreground_inner<T>(
        &self,
        f: impl FnOnce(&mut DataSetInner) -> Result<T>,
    ) -> Result<T> {
        let mut inner = self.lock_inner()?;
        let _index_writer = self.lock_index_writer()?;
        self.shared_state.ensure_open()?;
        self.shared_state.touch();
        f(&mut inner)
    }

    fn with_inner_ref<T>(&self, f: impl FnOnce(&DataSetInner) -> Result<T>) -> Result<T> {
        let inner = self.lock_inner()?;
        f(&inner)
    }

    fn with_open_inner_ref<T>(&self, f: impl FnOnce(&DataSetInner) -> Result<T>) -> Result<T> {
        let inner = self.lock_inner()?;
        let _index_writer = self.lock_index_writer()?;
        self.shared_state.ensure_open()?;
        f(&inner)
    }

    #[cfg(test)]
    pub(crate) fn inner_arc(&self) -> Arc<Mutex<DataSetInner>> {
        Arc::clone(&self.inner)
    }

    /// Create a new dataset (explicit creation, errors if already exists).
    #[cfg(test)]
    pub(crate) fn create(
        id: DataSetKey,
        base_dir: PathBuf,
        data_segment_size: u64,
        index_segment_size: u64,
        compress_level: u8,
        index_continuous: u8,
        initial_data_segment_size: u64,
        initial_index_segment_size: u64,
        retention_window: u64,
        timestamp_units_per_seconds: u64,
    ) -> Result<Self> {
        DataSetInner::create(
            id,
            base_dir,
            data_segment_size,
            index_segment_size,
            compress_level,
            index_continuous,
            initial_data_segment_size,
            initial_index_segment_size,
            retention_window,
            timestamp_units_per_seconds,
        )
        .map(Self::new)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_with_compression(
        id: DataSetKey,
        base_dir: PathBuf,
        data_segment_size: u64,
        index_segment_size: u64,
        compress_level: u8,
        compress_type: u8,
        index_continuous: u8,
        initial_data_segment_size: u64,
        initial_index_segment_size: u64,
        retention_window: u64,
        timestamp_units_per_seconds: u64,
        enable_journal: bool,
        index_data_size: u32,
        index_reserved_size: u64,
    ) -> Result<Self> {
        DataSetInner::create_with_compression(
            id,
            base_dir,
            data_segment_size,
            index_segment_size,
            compress_level,
            compress_type,
            index_continuous,
            initial_data_segment_size,
            initial_index_segment_size,
            retention_window,
            timestamp_units_per_seconds,
            enable_journal,
            index_data_size,
            index_reserved_size,
        )
        .map(Self::new)
    }

    pub(crate) fn open(id: DataSetKey, base_dir: PathBuf) -> Result<Self> {
        DataSetInner::open(id, base_dir).map(Self::new)
    }

    pub(crate) fn open_read_only(id: DataSetKey, base_dir: PathBuf) -> Result<Self> {
        DataSetInner::open_read_only(id, base_dir).map(Self::new)
    }

    pub(crate) fn set_runtime_context(&self, context: DataSetRuntimeContext) -> Result<()> {
        self.with_inner(|inner| {
            let sink = context.segment_dirty_sink(&inner.id);
            let mut queue_state_flush_sink = self.lock_queue_state_flush_sink()?;
            inner.set_runtime_context(context);
            *queue_state_flush_sink = sink;
            Ok(())
        })
    }

    pub(crate) fn set_identifier(&self, identifier: u64) -> Result<()> {
        self.with_inner(|inner| {
            inner.set_identifier(identifier);
            Ok(())
        })
    }

    pub fn identifier(&self) -> u64 {
        self.with_inner_ref(|inner| Ok(inner.identifier()))
            .unwrap_or(0)
    }

    pub(crate) fn enqueue_queue_state_flush(&self, group_name: &str) -> Result<()> {
        if let Some(sink) = self.lock_queue_state_flush_sink()?.as_ref() {
            sink.enqueue(SegmentFlushTarget::QueueState {
                group_name: group_name.to_string(),
            });
        }
        Ok(())
    }

    fn lock_queue_state_flush_sink(&self) -> Result<MutexGuard<'_, Option<SegmentDirtySink>>> {
        self.queue_state_flush_sink
            .lock()
            .map_err(|_| TmslError::InvalidData("queue state flush sink mutex poisoned".into()))
    }

    #[cfg(test)]
    pub(crate) fn sync_flush_target(&self, target: SegmentFlushTarget) -> Result<()> {
        self.with_inner(|inner| inner.sync_flush_target(target))
    }

    pub(crate) fn flush_queued(&self) -> Result<()> {
        self.with_inner(|inner| {
            if inner.shared_state.is_closed() {
                return Ok(());
            }
            inner.flush()
        })
    }

    /// Find the first non-filler index entry in `[start_ts, end_ts]` without
    /// materializing the range. Used by queue gap scans and internal readers.
    pub(crate) fn find_next_visible_index_entry(
        &self,
        start_ts: i64,
        end_ts: i64,
    ) -> Result<Option<IndexEntry>> {
        self.shared_state.ensure_open()?;
        let committed = self.committed_timestamp.load();
        let start_ts = self.clamp_read_start(start_ts)?;
        Ok(self
            .seek_index(
                start_ts,
                end_ts.min(committed),
                None,
                false,
                IndexCursorSpec::visible(),
            )?
            .map(|row| row.entry))
    }

    #[allow(dead_code)]
    pub(crate) fn seek_query_index_entry(
        &self,
        start: i64,
        end: i64,
        position: Option<&IndexEntryPosition>,
        reverse: bool,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Option<IndexCursorEntry>> {
        self.seek_index(
            start,
            end,
            position,
            reverse,
            filter.map_or_else(IndexCursorSpec::visible, IndexCursorSpec::filtered),
        )
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn seek_query_index_entry_all(
        &self,
        start: i64,
        end: i64,
        position: Option<&IndexEntryPosition>,
        reverse: bool,
    ) -> Result<Option<IndexCursorEntry>> {
        self.seek_index(start, end, position, reverse, IndexCursorSpec::all())
    }

    pub(crate) fn seek_query_index_entry_in_place(
        &self,
        start: i64,
        end: i64,
        cursor: &mut Option<IndexEntryPosition>,
        reverse: bool,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Option<IndexEntry>> {
        self.seek_index_in_place(
            start,
            end,
            cursor,
            reverse,
            filter.map_or_else(IndexCursorSpec::visible, IndexCursorSpec::filtered),
        )
    }

    #[cfg(test)]
    pub(crate) fn seek_query_index_entry_all_in_place(
        &self,
        start: i64,
        end: i64,
        cursor: &mut Option<IndexEntryPosition>,
        reverse: bool,
    ) -> Result<Option<IndexEntry>> {
        self.seek_index_in_place(start, end, cursor, reverse, IndexCursorSpec::all())
    }

    fn seek_index(
        &self,
        start: i64,
        end: i64,
        position: Option<&IndexEntryPosition>,
        reverse: bool,
        spec: IndexCursorSpec<'_>,
    ) -> Result<Option<IndexCursorEntry>> {
        if reverse {
            self.index_reader
                .next_entry_at_or_before(start, end, position, spec)
        } else {
            self.index_reader
                .next_entry_at_or_after(start, end, position, spec)
        }
    }

    fn seek_index_in_place(
        &self,
        start: i64,
        end: i64,
        cursor: &mut Option<IndexEntryPosition>,
        reverse: bool,
        spec: IndexCursorSpec<'_>,
    ) -> Result<Option<IndexEntry>> {
        if reverse {
            self.index_reader
                .next_entry_at_or_before_in_place(start, end, cursor, spec)
        } else {
            self.index_reader
                .next_entry_at_or_after_in_place(start, end, cursor, spec)
        }
    }

    pub(crate) fn skip_query_index_entries(
        &self,
        start: i64,
        end: i64,
        count: usize,
        reverse: bool,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Option<i64>> {
        self.index_reader
            .skip_visible(start, end, count, reverse, filter)
    }

    pub(crate) fn fill_reverse_query_batch(
        &self,
        start: i64,
        end: i64,
        cursor: &mut Option<IndexEntryPosition>,
        filter: Option<&CompiledIndexFilter>,
        entries: &mut Vec<IndexEntry>,
        limit: usize,
    ) -> Result<()> {
        self.index_reader
            .fill_reverse_batch(start, end, cursor, filter, entries, limit)
    }

    fn read_iter_entry<T>(
        &self,
        entry: &IndexEntry,
        state: ScanProjection<'_>,
        decode: impl FnOnce(&IndexEntry, &[u8]) -> Result<T>,
        read: impl FnOnce(
            &crate::segment::data::DataSegment,
            u64,
            &ReadIndexEntry,
            Option<&BlockCache>,
            &mut HotBlockCache,
            Option<&mut ScanBlockCache>,
        ) -> Result<T>,
    ) -> Result<Option<T>> {
        let ScanProjection {
            last,
            hot,
            mut scratch,
        } = state;
        if entry.is_filler() {
            return Ok(None);
        }
        let key = self
            .data_reader
            .cache_key_for_absolute_offset(entry.block_offset);
        // A local hot-block hit is self-contained: it needs neither the
        // current data mapping nor an access refresh, even after idle-close.
        if let Some(bytes) = hot.hit_data(
            key.cache_scope_id,
            key.segment_file_offset,
            key.block_offset,
        ) {
            return decode(entry, bytes.as_slice()).map(Some);
        }

        // Resolve a new segment before taking a segment guard. Within the
        // current segment the iterator uses its existing handle directly.
        let switched = !last
            .as_ref()
            .is_some_and(|segment| segment.contains_offset(entry.block_offset));
        let segment: &OpenDataSegmentReader = if switched {
            last.insert(self.data_reader.open_read_segment(entry.block_offset)?)
        } else {
            last.as_ref().expect("current scan data segment")
        };
        let data = if switched {
            segment.lock_read_first_use()?
        } else {
            segment.lock_read()?
        };
        if let Some(bytes) = scratch.as_deref_mut().and_then(|scratch| scratch.hit(&key)) {
            return decode(entry, bytes).map(Some);
        }
        let relative = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: key.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        let cache = self.shared_state.scoped_block_cache();
        read(
            &data,
            key.cache_scope_id,
            &relative,
            cache.as_deref(),
            hot,
            scratch,
        )
        .map(Some)
    }

    pub(crate) fn read_iter_record(
        &self,
        entry: &IndexEntry,
        hot: &mut HotBlockCache,
        last: &mut Option<OpenDataSegmentReader>,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        self.read_iter_entry(
            entry,
            ScanProjection {
                last,
                hot,
                scratch: None,
            },
            Self::decode_cached_record,
            |data, scope, entry, cache, hot, scratch| {
                data.read_at_index_with_hot_cache_after_probe(scope, entry, cache, hot, scratch)
            },
        )
    }

    fn decode_cached_record(entry: &IndexEntry, bytes: &[u8]) -> Result<(i64, Vec<u8>)> {
        let record = HotBlockCache::extract_record_from(bytes, entry.in_block_offset)?;
        DataSetInner::ensure_entry_record_timestamp(entry, record.0)?;
        Ok(record)
    }

    fn decode_cached_length(entry: &IndexEntry, bytes: &[u8]) -> Result<(i64, u32)> {
        let record = HotBlockCache::read_record_header_from(bytes, entry.in_block_offset)?;
        DataSetInner::ensure_entry_record_timestamp(entry, record.0)?;
        Ok(record)
    }

    pub(crate) fn read_iter_length(
        &self,
        entry: &IndexEntry,
        hot: &mut HotBlockCache,
        last: &mut Option<OpenDataSegmentReader>,
    ) -> Result<Option<(i64, u32)>> {
        self.read_iter_entry(
            entry,
            ScanProjection {
                last,
                hot,
                scratch: None,
            },
            Self::decode_cached_length,
            |data, scope, entry, cache, hot, scratch| {
                Ok((
                    entry.timestamp,
                    data.read_record_data_len_with_hot_cache_after_probe(
                        scope, entry, cache, hot, scratch,
                    )?,
                ))
            },
        )
    }

    pub(crate) fn drop_dataset(base_dir: &std::path::Path) -> Result<()> {
        DataSetInner::drop_dataset(base_dir)
    }

    fn mutate_record_with(
        &self,
        mutation: RecordMutation,
        timestamp: WriteTimestamp,
        data: &[u8],
        index_data: Option<&[u8]>,
        publish: impl FnOnce(
            &mut IndexForwardWriter,
            Option<i64>,
            &mut PreparedForwardWrite,
        ) -> Result<()>,
    ) -> Result<i64> {
        let mut data_writer = self.lock_inner()?;
        // Close waits for the writer locks before tearing down mappings.
        self.begin_read()?;
        let timestamp = match timestamp {
            WriteTimestamp::Exact(timestamp) => timestamp,
            WriteTimestamp::WallClock => data_writer.wall_clock_timestamp()?,
            WriteTimestamp::Queue => match data_writer.prepared_tail_timestamp {
                None => 1,
                Some(latest) => latest.checked_add(1).ok_or_else(|| {
                    TmslError::InvalidData(
                        "queue record timestamp overflow: latest timestamp is i64::MAX".into(),
                    )
                })?,
            },
        };
        if let Some(bytes) = index_data {
            data_writer.validate_explicit_index_data(bytes)?;
        }
        let creates_record = matches!(mutation, RecordMutation::Write) || !data.is_empty();
        let fast_path = creates_record
            && data_writer
                .prepared_tail_timestamp
                .is_none_or(|tail| timestamp > tail);
        let index_writer = if fast_path {
            None
        } else {
            let index_writer = self.lock_index_writer()?;
            if !creates_record || timestamp <= self.committed_timestamp.load() {
                let notify = match mutation {
                    RecordMutation::Write => {
                        data_writer.write_inner(timestamp, data, index_data)?
                    }
                    RecordMutation::Append => {
                        data_writer.append_inner(timestamp, data, index_data)?
                    }
                };
                drop(index_writer);
                drop(data_writer);
                run_journal_callbacks(notify);
                return Ok(timestamp);
            }
            Some(index_writer)
        };

        let mut prepared =
            data_writer.prepare_forward_mutation(mutation, timestamp, data, index_data)?;
        #[cfg(test)]
        if let Some(hook) = AFTER_FORWARD_PREPARE.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        let mut index_writer = match index_writer {
            Some(guard) => guard,
            None => self.lock_index_writer()?,
        };
        drop(data_writer);
        let previous = materialized_latest(self.committed_timestamp.load(), &self.index_reader)?;
        publish(&mut index_writer, previous, &mut prepared)?;
        #[cfg(test)]
        if let Some(hook) = AFTER_FORWARD_INDEX_WRITE.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        self.committed_timestamp.publish(timestamp);
        let notify = prepared
            .notify
            .take()
            .filter(|notify| notify.notify_waiters().is_ok());
        let journal_result = prepared.finish(mutation, index_data);
        drop(index_writer);
        if let Some(notify) = notify {
            notify.run_callbacks();
        }
        run_journal_callbacks(journal_result?);
        Ok(timestamp)
    }

    fn mutate_record(
        &self,
        mutation: RecordMutation,
        timestamp: WriteTimestamp,
        data: &[u8],
        index_data: Option<&[u8]>,
    ) -> Result<i64> {
        self.mutate_record_with(
            mutation,
            timestamp,
            data,
            index_data,
            |writer, previous, prepared| {
                writer.publish_dataset_forward(
                    previous,
                    prepared.entry,
                    index_data,
                    Some(&mut prepared.archive_sink),
                )
            },
        )
    }

    pub fn write(&self, timestamp: i64, data: &[u8]) -> Result<()> {
        self.mutate_record(
            RecordMutation::Write,
            WriteTimestamp::Exact(timestamp),
            data,
            None,
        )
        .map(|_| ())
    }

    pub fn write_now(&self, data: &[u8]) -> Result<()> {
        self.mutate_record(RecordMutation::Write, WriteTimestamp::WallClock, data, None)
            .map(|_| ())
    }

    pub fn append(&self, timestamp: i64, data: &[u8]) -> Result<()> {
        self.mutate_record(
            RecordMutation::Append,
            WriteTimestamp::Exact(timestamp),
            data,
            None,
        )
        .map(|_| ())
    }

    pub fn append_now(&self, data: &[u8]) -> Result<()> {
        self.mutate_record(
            RecordMutation::Append,
            WriteTimestamp::WallClock,
            data,
            None,
        )
        .map(|_| ())
    }

    /// Write a record with explicit fixed-length index data.
    pub fn write_with_index_data(
        &self,
        timestamp: i64,
        data: &[u8],
        index_data: &[u8],
    ) -> Result<()> {
        self.mutate_record(
            RecordMutation::Write,
            WriteTimestamp::Exact(timestamp),
            data,
            Some(index_data),
        )
        .map(|_| ())
    }

    /// Write a record at the wall-clock timestamp with explicit index data.
    pub fn write_now_with_index_data(&self, data: &[u8], index_data: &[u8]) -> Result<()> {
        self.mutate_record(
            RecordMutation::Write,
            WriteTimestamp::WallClock,
            data,
            Some(index_data),
        )
        .map(|_| ())
    }

    /// Append a record with explicit fixed-length index data.
    pub fn append_with_index_data(
        &self,
        timestamp: i64,
        data: &[u8],
        index_data: &[u8],
    ) -> Result<()> {
        self.mutate_record(
            RecordMutation::Append,
            WriteTimestamp::Exact(timestamp),
            data,
            Some(index_data),
        )
        .map(|_| ())
    }

    /// Append a record at the wall-clock timestamp with explicit index data.
    pub fn append_now_with_index_data(&self, data: &[u8], index_data: &[u8]) -> Result<()> {
        self.mutate_record(
            RecordMutation::Append,
            WriteTimestamp::WallClock,
            data,
            Some(index_data),
        )
        .map(|_| ())
    }

    /// Overwrite a subrange of the custom index region for an existing record.
    pub fn write_index_data(
        &self,
        timestamp: i64,
        index_data_offset: i32,
        index_data: &[u8],
    ) -> Result<()> {
        let notify = self.with_open_foreground_inner(|inner| {
            inner.write_index_data_inner(timestamp, index_data_offset, index_data)
        })?;
        run_journal_callbacks(notify);
        Ok(())
    }

    pub fn delete(&self, timestamp: i64) -> Result<()> {
        let notify = self.with_open_foreground_inner(|inner| inner.delete_inner(timestamp))?;
        run_journal_callbacks(notify);
        Ok(())
    }

    /// Read an exact timestamp using the initially selected index entry.
    /// Concurrent changes are not rechecked before reading the payload.
    pub fn read(&self, timestamp: i64) -> Result<Option<(i64, Vec<u8>)>> {
        self.begin_read()?;
        self.read_point(timestamp)
    }

    fn begin_read(&self) -> Result<()> {
        self.shared_state.ensure_open()?;
        self.shared_state.touch();
        Ok(())
    }

    fn read_point(&self, timestamp: i64) -> Result<Option<(i64, Vec<u8>)>> {
        let cache = self.shared_state.scoped_block_cache();
        self.with_point_data(
            timestamp,
            None,
            |_| Ok(()),
            |data, scope, entry, ()| data.read_at_index(scope, entry, cache.as_deref()),
        )
    }

    fn with_point_data<T, M>(
        &self,
        timestamp: i64,
        filter: Option<&CompiledIndexFilter>,
        capture: impl FnOnce(&IndexEntryReadGuard<'_>) -> Result<M>,
        read: impl FnOnce(&crate::segment::data::DataSegment, u64, &ReadIndexEntry, M) -> Result<T>,
    ) -> Result<Option<T>> {
        if self.shared_state.is_expired(timestamp)? {
            return Ok(None);
        }
        let Some(index) = self.index_reader.point_segment(timestamp)? else {
            return Ok(None);
        };
        let Some(guard) = index.lock_checked_entry(timestamp)? else {
            return Ok(None);
        };
        let selected = *guard.entry();
        if selected.is_filler()
            || !filter.map_or(Ok(true), |filter| guard.matches_filter(filter))?
        {
            return Ok(None);
        }
        let metadata = capture(&guard)?;
        drop(guard);
        #[cfg(test)]
        if let Some(hook) = AFTER_POINT_INDEX_LOOKUP.with(|hook| hook.borrow_mut().take()) {
            hook();
        }

        // Do not hold an index guard while resolving the data directory.
        let segment = match self.data_reader.open_read_segment(selected.block_offset) {
            Ok(segment) => segment,
            Err(TmslError::NotFound(_)) if self.shared_state.is_expired(timestamp)? => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let data = segment.lock_read_first_use()?;
        let key = self
            .data_reader
            .cache_key_for_absolute_offset(selected.block_offset);
        let relative = ReadIndexEntry {
            timestamp,
            block_offset: key.block_offset,
            in_block_offset: selected.in_block_offset,
        };
        read(&data, key.cache_scope_id, &relative, metadata).map(Some)
    }

    fn with_point_index<T>(
        &self,
        timestamp: i64,
        read: impl FnOnce(&IndexEntryReadGuard<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        if self.shared_state.is_expired(timestamp)? {
            return Ok(None);
        }
        let Some(segment) = self.index_reader.point_segment(timestamp)? else {
            return Ok(None);
        };
        let Some(guard) = segment.lock_checked_entry(timestamp)? else {
            return Ok(None);
        };
        if guard.entry().is_filler() {
            return Ok(None);
        }
        read(&guard).map(Some)
    }

    pub fn read_latest(&self) -> Result<Option<(i64, Vec<u8>)>> {
        self.begin_read()?;
        self.read_point(self.committed_timestamp.load())
    }

    /// Read a record with its fixed-length index data.
    #[allow(clippy::type_complexity)]
    pub fn read_with_index_data(&self, timestamp: i64) -> Result<Option<(i64, Vec<u8>, Vec<u8>)>> {
        self.begin_read()?;
        self.read_point_with_index_data(timestamp)
    }

    #[allow(clippy::type_complexity)]
    fn read_point_with_index_data(
        &self,
        timestamp: i64,
    ) -> Result<Option<(i64, Vec<u8>, Vec<u8>)>> {
        let cache = self.shared_state.scoped_block_cache();
        self.with_point_data(
            timestamp,
            None,
            |guard| guard.index_data(),
            |segment, scope, entry, index_data| {
                let (timestamp, data) = segment.read_at_index(scope, entry, cache.as_deref())?;
                Ok((timestamp, data, index_data))
            },
        )
    }

    /// Read the latest record with its fixed-length index data.
    #[allow(clippy::type_complexity)]
    pub fn read_latest_with_index_data(&self) -> Result<Option<(i64, Vec<u8>, Vec<u8>)>> {
        self.begin_read()?;
        self.read_point_with_index_data(self.committed_timestamp.load())
    }

    /// Read only the custom index data for an exact existing timestamp.
    pub fn read_index_data(&self, timestamp: i64) -> Result<Option<(i64, Vec<u8>)>> {
        self.begin_read()?;
        self.with_point_index(timestamp, |guard| Ok((timestamp, guard.index_data()?)))
    }

    /// Read the custom index data for the latest written timestamp.
    pub fn read_latest_index_data(&self) -> Result<Option<(i64, Vec<u8>)>> {
        self.begin_read()?;
        let timestamp = self.committed_timestamp.load();
        self.with_point_index(timestamp, |guard| Ok((timestamp, guard.index_data()?)))
    }

    pub fn read_exist(&self, timestamp: i64) -> Result<bool> {
        self.begin_read()?;
        Ok(self.with_point_index(timestamp, |_| Ok(()))?.is_some())
    }

    pub fn read_length(&self, timestamp: i64) -> Result<Option<u32>> {
        self.begin_read()?;
        self.read_point_length(timestamp, None)
    }

    fn read_point_length(
        &self,
        timestamp: i64,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Option<u32>> {
        let cache = self.shared_state.scoped_block_cache();
        self.with_point_data(
            timestamp,
            filter,
            |_| Ok(()),
            |segment, scope, entry, ()| {
                segment.read_record_data_len(scope, entry, cache.as_deref())
            },
        )
    }

    /// Read a record at an exact timestamp when its index data matches `filter`.
    pub fn read_with_index_filter(
        &self,
        timestamp: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        self.begin_read()?;
        index_filter.validate_size(self.index_data_size)?;
        self.read_point_with_filter(timestamp, index_filter)
    }

    fn read_point_with_filter(
        &self,
        timestamp: i64,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        let cache = self.shared_state.scoped_block_cache();
        self.with_point_data(
            timestamp,
            Some(filter),
            |_| Ok(()),
            |segment, scope, entry, ()| segment.read_at_index(scope, entry, cache.as_deref()),
        )
    }

    /// Read the latest record only when its index data matches; never searches
    /// backward to an earlier matching record.
    pub fn read_latest_with_index_filter(
        &self,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        self.begin_read()?;
        index_filter.validate_size(self.index_data_size)?;
        self.read_point_with_filter(self.committed_timestamp.load(), index_filter)
    }

    /// Check whether an exact timestamp has visible data matching `filter`.
    pub fn read_exist_with_index_filter(
        &self,
        timestamp: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<bool> {
        self.begin_read()?;
        index_filter.validate_size(self.index_data_size)?;
        Ok(self
            .with_point_index(timestamp, |guard| guard.matches_filter(index_filter))?
            .unwrap_or(false))
    }

    /// Read the logical data length for an exact timestamp whose index data
    /// matches `filter`.
    pub fn read_length_with_index_filter(
        &self,
        timestamp: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Option<u32>> {
        self.begin_read()?;
        index_filter.validate_size(self.index_data_size)?;
        self.read_point_length(timestamp, Some(index_filter))
    }

    /// Count visible records in the inclusive range without reading data segments.
    pub fn count(&self, start_ts: i64, end_ts: i64) -> Result<usize> {
        self.count_visible(start_ts, end_ts, None)
    }

    /// Count visible records whose index data matches, without reading data
    /// segments.
    pub fn count_with_index_filter(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<usize> {
        self.count_visible(start_ts, end_ts, Some(index_filter))
    }

    fn count_visible(
        &self,
        start: i64,
        end: i64,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<usize> {
        self.begin_read()?;
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        let start = self.clamp_read_start(start)?;
        let count = self.index_reader.count_visible(start, end, filter);
        self.shared_state.ensure_open()?;
        count
    }

    /// Count visible records in the inclusive range, without reading data segments.
    ///
    /// Returns `(period_start, count)` pairs in ascending order, omitting empty
    /// periods. Periods are aligned to zero and use the same units as timestamps.
    /// Returns `InvalidData` if `period` is not positive or a counted period's
    /// start cannot be represented as an `i64`.
    pub fn count_by_period(
        &self,
        start_ts: i64,
        end_ts: i64,
        period: i64,
    ) -> Result<Vec<(i64, usize)>> {
        self.count_visible_by_period(start_ts, end_ts, period, None)
    }

    /// Like [`Self::count_by_period`], but only counts records whose index matches
    /// `index_filter`. The filter must be compiled for this dataset's index width.
    pub fn count_by_period_with_index_filter(
        &self,
        start_ts: i64,
        end_ts: i64,
        period: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<(i64, usize)>> {
        self.count_visible_by_period(start_ts, end_ts, period, Some(index_filter))
    }

    fn count_visible_by_period(
        &self,
        start: i64,
        end: i64,
        period: i64,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Vec<(i64, usize)>> {
        self.begin_read()?;
        if period <= 0 {
            return Err(TmslError::InvalidData("period must be positive".into()));
        }
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        let start = self.clamp_read_start(start)?;
        let mut counts = Vec::new();
        let scan = self
            .index_reader
            .for_each_visible(start, end, filter, |entry| {
                let ts = entry.timestamp;
                let period_start = ts.checked_sub(ts.rem_euclid(period)).ok_or_else(|| {
                    TmslError::InvalidData(format!(
                        "period start for timestamp {ts} exceeds i64 range"
                    ))
                })?;
                match counts.last_mut() {
                    Some((last_start, count)) if *last_start == period_start => *count += 1,
                    _ => counts.push((period_start, 1)),
                }
                Ok(())
            });
        self.shared_state.ensure_open()?;
        scan?;
        Ok(counts)
    }

    /// Compile an index filter against this dataset's immutable index width.
    pub fn compile_index_filter(&self, index_filter: &IndexFilter) -> Result<CompiledIndexFilter> {
        self.with_inner_ref(|inner| {
            CompiledIndexFilter::compile(index_filter, inner.config.index_data_size)
        })
    }

    /// Compile a fixed-length index layout against this dataset's immutable
    /// index width. The result is detached and usable after the dataset closes.
    pub fn compile_index_struct(&self, format: &str) -> Result<CompiledIndexStruct> {
        self.with_inner_ref(|inner| {
            CompiledIndexStruct::compile(format, inner.config.index_data_size)
        })
    }

    pub fn query(&self, start_ts: i64, end_ts: i64) -> Result<Vec<(i64, Vec<u8>)>> {
        self.scan_records(start_ts, end_ts, None)
    }

    pub fn query_with_index_filter(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        self.scan_records(start_ts, end_ts, Some(index_filter))
    }

    fn scan_records(
        &self,
        start: i64,
        end: i64,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        self.collect_scan(start, end, filter, |entry, state| {
            self.read_iter_entry(
                entry,
                state,
                Self::decode_cached_record,
                |data, scope, entry, cache, hot, scratch| {
                    data.read_at_index_with_hot_cache_after_probe(scope, entry, cache, hot, scratch)
                },
            )
        })
    }

    pub fn query_exist(&self, start_ts: i64, end_ts: i64) -> Result<Vec<u8>> {
        self.scan_bitmap(start_ts, end_ts, None)
    }

    pub fn query_exist_with_index_filter(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<u8>> {
        self.scan_bitmap(start_ts, end_ts, Some(index_filter))
    }

    fn scan_bitmap(
        &self,
        start: i64,
        end: i64,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Vec<u8>> {
        self.begin_read()?;
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        if start > end {
            return Ok(Vec::new());
        }
        let count = end
            .checked_sub(start)
            .and_then(|delta| delta.checked_add(1))
            .ok_or_else(|| TmslError::InvalidData("query_exist range overflow".into()))?
            as u64;
        let byte_count = count.div_ceil(8);
        if byte_count > QUERY_EXIST_MAX_BITMAP_BYTES as u64 {
            return Err(TmslError::InvalidData(format!(
                "query_exist bitmap exceeds 4 MiB limit: {byte_count} bytes"
            )));
        }
        let mut bitmap = vec![0; byte_count as usize];
        let effective_start = self.clamp_read_start(start)?;
        let result = self
            .index_reader
            .for_each_visible(effective_start, end, filter, |entry| {
                let bit = (entry.timestamp - start) as usize;
                bitmap[bit / 8] |= 1 << (bit % 8);
                Ok(())
            });
        self.shared_state.ensure_open()?;
        result?;
        Ok(bitmap)
    }

    pub fn query_length(&self, start_ts: i64, end_ts: i64) -> Result<Vec<(i64, u32)>> {
        self.scan_lengths(start_ts, end_ts, None)
    }

    pub fn query_length_with_index_filter(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<(i64, u32)>> {
        self.scan_lengths(start_ts, end_ts, Some(index_filter))
    }

    fn scan_lengths(
        &self,
        start: i64,
        end: i64,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Vec<(i64, u32)>> {
        self.collect_scan(start, end, filter, |entry, state| {
            self.read_iter_entry(
                entry,
                state,
                Self::decode_cached_length,
                |data, scope, entry, cache, hot, scratch| {
                    Ok((
                        entry.timestamp,
                        data.read_record_data_len_with_hot_cache_after_probe(
                            scope, entry, cache, hot, scratch,
                        )?,
                    ))
                },
            )
        })
    }

    fn collect_scan<T>(
        &self,
        start: i64,
        end: i64,
        filter: Option<&CompiledIndexFilter>,
        mut project: impl FnMut(&IndexEntry, ScanProjection<'_>) -> Result<Option<T>>,
    ) -> Result<Vec<T>> {
        self.begin_read()?;
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        let start = self.clamp_read_start(start)?;
        let spec = filter.map_or_else(IndexCursorSpec::visible, IndexCursorSpec::filtered);
        let mut output = Vec::new();
        let mut last = None;
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        self.walk_index_range(start, end, spec, |entry| {
            if let Some(row) = project(
                &entry.entry,
                ScanProjection {
                    last: &mut last,
                    hot: &mut hot,
                    scratch: Some(&mut scratch),
                },
            )? {
                output.push(row);
            }
            Ok(())
        })?;
        Ok(output)
    }

    fn walk_index_range(
        &self,
        mut start: i64,
        end: i64,
        spec: IndexCursorSpec<'_>,
        mut visit: impl FnMut(IndexCursorEntry) -> Result<()>,
    ) -> Result<()> {
        const BATCH_SIZE: usize = 256;
        let mut position = None;
        while start <= end {
            let batch = self.index_reader.next_entry_batch_at_or_after(
                start,
                end,
                position.as_ref(),
                spec,
                BATCH_SIZE,
            )?;
            if batch.is_empty() {
                break;
            }
            position = batch.last().map(|entry| entry.position.clone());
            for entry in batch {
                let next = entry.entry.timestamp.checked_add(1);
                visit(entry)?;
                match next {
                    Some(next) => start = next,
                    None => return Ok(()),
                }
            }
        }
        Ok(())
    }

    pub fn query_iter(&self, start_ts: i64, end_ts: i64) -> Result<QueryIterator> {
        self.begin_read()?;
        let start_ts = self.clamp_read_start(start_ts)?;
        Ok(QueryIterator::new(self.clone(), start_ts, end_ts))
    }

    fn clamp_read_start(&self, start: i64) -> Result<i64> {
        Ok(self
            .shared_state
            .retention_threshold()?
            .map_or(start, |floor| start.max(floor)))
    }

    pub fn query_iter_with_index_filter(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<QueryIterator> {
        self.begin_read()?;
        index_filter.validate_size(self.index_data_size)?;
        let start_ts = self.clamp_read_start(start_ts)?;
        Ok(QueryIterator::new_with_index_filter(
            self.clone(),
            start_ts,
            end_ts,
            Some(index_filter.clone()),
        ))
    }

    pub fn query_length_iter(&self, start_ts: i64, end_ts: i64) -> Result<QueryLengthIterator> {
        self.begin_read()?;
        let start_ts = self.clamp_read_start(start_ts)?;
        Ok(QueryLengthIterator::new(self.clone(), start_ts, end_ts))
    }

    pub fn query_length_iter_with_index_filter(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<QueryLengthIterator> {
        self.begin_read()?;
        index_filter.validate_size(self.index_data_size)?;
        let start_ts = self.clamp_read_start(start_ts)?;
        Ok(QueryLengthIterator::new_with_index_filter(
            self.clone(),
            start_ts,
            end_ts,
            Some(index_filter.clone()),
        ))
    }

    pub(crate) fn read_entry_at_index(&self, entry: &IndexEntry) -> Result<(i64, Vec<u8>)> {
        self.with_open_inner(|inner| inner.read_entry_at_index(entry))
    }

    pub fn flush(&self) -> Result<()> {
        self.with_open_inner(|inner| inner.flush())
    }

    pub fn close(&self) -> Result<()> {
        self.shared_state.mark_closed();
        #[cfg(test)]
        if let Some(hook) = AFTER_CLOSE_MARK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        let (key, lifecycle, notify) = self.with_inner(|inner| {
            // Notify the Store only on the open -> closed transition. A stale
            // repeated close from an old instance must not evict an instance
            // that now owns the same registry key.
            let notify = !inner.close_complete;
            *self.lock_queue_state_flush_sink()? = None;
            inner.close()?;
            Ok((
                inner.id.clone(),
                inner.runtime_context.lifecycle.clone(),
                notify,
            ))
        })?;
        if notify {
            if let Some(lifecycle) = lifecycle {
                lifecycle.dataset_closed(&key);
            }
        }
        Ok(())
    }

    /// Permanently revoke dictionary access for this dataset instance. Retained
    /// handles fail immediately and cannot be reopened through a stale dataset
    /// handle, even while the rest of the dataset stays usable.
    pub(crate) fn revoke_dictionaries(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        inner.revoke_dictionaries();
    }

    pub fn touch(&self) -> Result<()> {
        self.shared_state.touch();
        Ok(())
    }

    pub(crate) fn queue_dir(&self) -> Result<PathBuf> {
        self.with_inner_ref(|inner| Ok(inner.queue_dir()))
    }

    pub fn open_queue(&self) -> Result<DatasetQueue> {
        if self.with_inner_ref(|inner| Ok(inner.runtime_context.read_only))? {
            return Err(TmslError::InvalidData(
                "read-only dataset cannot open queue".into(),
            ));
        }
        let (inner, notify) = self.open_queue_components()?;
        Ok(DatasetQueue::new(Arc::new(self.clone()), inner, notify))
    }

    pub(crate) fn open_queue_components(
        &self,
    ) -> Result<(Arc<Mutex<QueueInner>>, QueueCondvarPair)> {
        self.with_open_inner(|inner| inner.open_queue())
    }

    pub fn close_queue(&self) -> Result<()> {
        self.with_inner(|inner| inner.close_queue())
    }

    pub fn base_dir(&self) -> PathBuf {
        self.with_inner_ref(|inner| Ok(inner.base_dir().clone()))
            .unwrap_or_default()
    }

    /// Open (or reuse) a named dictionary owned by this dataset.
    ///
    /// On a writable dataset a missing dictionary file and its `dictionary/`
    /// directory are created. On a read-only dataset a missing dictionary is a
    /// `NotFound` error and nothing is created.
    pub fn open_dictionary(&self, dictionary_name: &str) -> Result<DatasetDictionary> {
        validate_dictionary_name(dictionary_name)?;
        self.with_inner(|inner| inner.open_dictionary(dictionary_name))
    }

    pub fn last_used_at(&self) -> Instant {
        self.shared_state.last_used_at()
    }

    pub fn retention_window(&self) -> u64 {
        self.shared_state.retention_window()
    }

    pub fn enable_journal(&self) -> bool {
        self.with_inner_ref(|inner| Ok(inner.enable_journal()))
            .unwrap_or(false)
    }

    /// Latest successfully written timestamp, or `Some(i64::MIN)` when empty.
    pub fn latest_written_timestamp(&self) -> Option<i64> {
        Some(self.committed_timestamp.load())
    }

    pub fn reclaim_expired_segments(&self) -> Result<usize> {
        if self.with_inner_ref(|inner| Ok(inner.runtime_context.read_only))? {
            return Err(TmslError::InvalidData(
                "read-only dataset cannot reclaim expired segments".into(),
            ));
        }
        self.with_open_inner(|inner| inner.reclaim_expired_segments())
    }

    pub(crate) fn write_next_queue_record(&self, data: &[u8]) -> Result<i64> {
        self.mutate_record(RecordMutation::Write, WriteTimestamp::Queue, data, None)
    }

    pub fn inspect(&self) -> Result<DataSetInspectResult> {
        self.with_open_inner_ref(|inner| inner.inspect())
    }

    #[cfg(test)]
    pub(crate) fn idle_close_segments(&self) -> Result<()> {
        self.with_inner(|inner| inner.idle_close_segments())
    }

    pub(crate) fn idle_close_expired_segments(&self, timeout: Duration) -> Result<()> {
        self.with_inner(|inner| inner.idle_close_expired_segments(timeout))
    }
}

#[cfg(test)]
impl DataSet {
    pub(crate) fn set_last_used_at_for_test(&self, at: Instant) {
        self.shared_state.set_last_used_at_for_test(at);
    }

    pub(crate) fn set_wall_clock_unix_seconds_for_test(&self, seconds: Option<i64>) {
        self.shared_state
            .set_wall_clock_unix_seconds_for_test(seconds);
    }

    pub(crate) fn set_idle_close_now_for_test(&self, now: Option<Instant>) {
        self.shared_state.set_idle_close_now_for_test(now);
    }

    pub(crate) fn idle_close_data_segments_for_test(&self) -> Result<()> {
        self.with_inner(|inner| inner.segments.idle_close_all())
    }

    pub(crate) fn set_data_segment_last_access_for_test(&self, at: Instant) {
        let inner = self.inner.lock().unwrap();
        for seg in inner.segments.open_segments() {
            seg.read().unwrap().set_last_access_at_for_test(at);
        }
    }

    pub(crate) fn data_segment_access_times_for_test(&self) -> Vec<(u64, Instant)> {
        let inner = self.inner.lock().unwrap();
        inner
            .segments
            .open_segments()
            .map(|seg| {
                let seg = seg.read().unwrap();
                (seg.file_offset, seg.last_access_at())
            })
            .collect()
    }
}

pub(crate) struct DataSetInner {
    pub id: DataSetKey,
    pub base_dir: PathBuf,
    identifier: u64,
    pub(crate) config: DataSetConfig,
    segments: DataSegmentSet,
    time_index: TimeIndex,
    committed_timestamp: CommittedTimestamp, // Highest published timestamp, not latest valid record
    prepared_tail_timestamp: Option<i64>,
    dataset_state: SharedDatasetState,
    shared_state: DatasetSharedState,
    close_complete: bool,
    queue_inner: Option<Arc<Mutex<QueueInner>>>,
    queue_notify: Option<Arc<QueueNotifier>>,
    runtime_context: DataSetRuntimeContext,
    dictionaries: HashMap<String, DatasetDictionary>,
    /// Permanent fence: once false, no new dictionary may be opened through
    /// this instance even if the dataset itself is not marked closed.
    dictionaries_available: bool,
}

impl DataSetInner {
    /// Create a new dataset (explicit creation, errors if already exists).
    ///
    /// Parameters are written to the meta file and are **immutable**; they cannot be changed
    /// after creation.
    #[cfg(test)]
    pub(crate) fn create(
        id: DataSetKey,
        base_dir: PathBuf,
        data_segment_size: u64,
        index_segment_size: u64,
        compress_level: u8,
        index_continuous: u8,
        initial_data_segment_size: u64,
        initial_index_segment_size: u64,
        retention_window: u64,
        timestamp_units_per_seconds: u64,
    ) -> Result<Self> {
        Self::create_with_compression(
            id,
            base_dir,
            data_segment_size,
            index_segment_size,
            compress_level,
            crate::compress::COMPRESS_TYPE_ZSTD,
            index_continuous,
            initial_data_segment_size,
            initial_index_segment_size,
            retention_window,
            timestamp_units_per_seconds,
            true,
            0,
            if index_continuous == 0 {
                DEFAULT_INDEX_RESERVED_SIZE
            } else {
                0
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_with_compression(
        id: DataSetKey,
        base_dir: PathBuf,
        data_segment_size: u64,
        index_segment_size: u64,
        compress_level: u8,
        compress_type: u8,
        index_continuous: u8,
        initial_data_segment_size: u64,
        initial_index_segment_size: u64,
        retention_window: u64,
        timestamp_units_per_seconds: u64,
        enable_journal: bool,
        index_data_size: u32,
        index_reserved_size: u64,
    ) -> Result<Self> {
        validate_dataset_config_values(
            data_segment_size,
            index_segment_size,
            compress_level,
            compress_type,
            index_continuous,
            initial_data_segment_size,
            initial_index_segment_size,
            retention_window,
            index_data_size,
        )?;
        validate_index_reserved_size(index_continuous, index_reserved_size)?;
        let meta_path = base_dir.join("meta");
        if meta_path.exists() {
            return Err(TmslError::AlreadyExists(format!(
                "dataset already exists at {:?}",
                base_dir
            )));
        }

        // Ensure data/ subdirectory exists
        let data_dir = base_dir.join("data");
        std::fs::create_dir_all(&data_dir)?;
        // Ensure index/ subdirectory exists
        let index_dir = base_dir.join("index");
        std::fs::create_dir_all(&index_dir)?;

        // Write meta file (immutable config, written only once)
        let meta = DataSetMeta::new_with_index_reserved_size(
            data_segment_size,
            index_segment_size,
            compress_level,
            compress_type,
            index_continuous,
            initial_data_segment_size,
            initial_index_segment_size,
            retention_window,
            enable_journal,
            timestamp_units_per_seconds,
            index_data_size,
            index_reserved_size,
        );
        meta.write_to_file(&meta_path)?;

        let segments = DataSegmentSet::new_with_compression(
            &base_dir,
            data_segment_size,
            initial_data_segment_size,
            compress_level,
            compress_type,
        )?;
        let mut time_index = TimeIndex::new_with_compression(
            &index_dir,
            index_segment_size,
            initial_index_segment_size,
            index_continuous != 0,
            compress_level,
            compress_type,
            index_data_size,
        )?;
        time_index.set_index_reserved_size(index_reserved_size);
        let dataset_state = SharedDatasetState::new(DatasetStateFile::open_or_create(&base_dir)?);
        let committed_timestamp = CommittedTimestamp::new(None);
        let shared_state = DatasetSharedState::new(
            id.clone(),
            retention_window,
            timestamp_units_per_seconds,
            committed_timestamp.clone(),
            dataset_state.clone(),
        );

        Ok(Self {
            id,
            base_dir,
            identifier: 0,
            config: DataSetConfig {
                data_segment_size,
                index_segment_size,
                compress_level,
                compress_type,
                index_continuous,
                initial_data_segment_size,
                initial_index_segment_size,
                retention_window,
                timestamp_units_per_seconds,
                enable_journal,
                create_time: meta.create_time,
                index_data_size,
                index_reserved_size,
            },
            segments,
            time_index,
            committed_timestamp,
            prepared_tail_timestamp: None,
            dataset_state,
            shared_state,
            close_complete: false,
            queue_inner: None,
            queue_notify: None,
            runtime_context: DataSetRuntimeContext::default(),
            dictionaries: HashMap::new(),
            dictionaries_available: true,
        })
    }

    /// Open an existing dataset (reads config from meta file).
    ///
    /// Fails if the dataset does not exist (no meta file).
    /// Segment sizes and compress_level are read from meta and cannot be overridden.
    pub(crate) fn open(id: DataSetKey, base_dir: PathBuf) -> Result<Self> {
        Self::open_with_read_only(id, base_dir, false)
    }

    pub(crate) fn open_read_only(id: DataSetKey, base_dir: PathBuf) -> Result<Self> {
        Self::open_with_read_only(id, base_dir, true)
    }

    fn open_with_read_only(id: DataSetKey, base_dir: PathBuf, read_only: bool) -> Result<Self> {
        let meta_path = base_dir.join("meta");
        if !meta_path.exists() {
            return Err(TmslError::NotFound(format!(
                "dataset meta not found at {:?}",
                meta_path
            )));
        }

        // Read meta file (immutable config)
        let meta = DataSetMeta::read_from_file(&meta_path)?;

        let config = DataSetConfig {
            data_segment_size: meta.data_segment_size,
            index_segment_size: meta.index_segment_size,
            compress_level: meta.compress_level,
            compress_type: meta.compress_type,
            index_continuous: meta.index_continuous,
            initial_data_segment_size: meta.initial_data_segment_size,
            initial_index_segment_size: meta.initial_index_segment_size,
            retention_window: meta.retention_window,
            timestamp_units_per_seconds: meta.timestamp_units_per_seconds,
            enable_journal: meta.enable_journal,
            create_time: meta.create_time,
            index_data_size: meta.index_data_size,
            index_reserved_size: meta.index_reserved_size,
        };
        config.validate()?;
        let retention_window = meta.retention_window;

        let segments = DataSegmentSet::load_existing_with_compression(
            &base_dir,
            config.data_segment_size,
            meta.initial_data_segment_size,
            config.compress_level,
            config.compress_type,
        )?;
        let index_dir = base_dir.join("index");
        let mut time_index = TimeIndex::load_existing_with_compression(
            &index_dir,
            config.index_segment_size,
            meta.initial_index_segment_size,
            config.index_continuous != 0,
            config.compress_level,
            config.compress_type,
            config.index_data_size,
        )?;
        time_index.set_index_reserved_size(config.index_reserved_size());
        let dataset_state = SharedDatasetState::new(if read_only {
            DatasetStateFile::open_read_only_or_default(&base_dir)?
        } else {
            DatasetStateFile::open_or_create(&base_dir)?
        });

        // Recover latest_written_timestamp from index segments
        let latest_written_timestamp = Self::recover_latest_timestamp(&time_index);
        let committed_timestamp = CommittedTimestamp::new(latest_written_timestamp);
        let shared_state = DatasetSharedState::new(
            id.clone(),
            retention_window,
            config.timestamp_units_per_seconds,
            committed_timestamp.clone(),
            dataset_state.clone(),
        );

        Ok(Self {
            id,
            base_dir,
            identifier: 0,
            config,
            segments,
            time_index,
            committed_timestamp,
            prepared_tail_timestamp: latest_written_timestamp,
            dataset_state,
            shared_state,
            close_complete: false,
            queue_inner: None,
            queue_notify: None,
            runtime_context: DataSetRuntimeContext::default(),
            dictionaries: HashMap::new(),
            dictionaries_available: true,
        })
    }

    pub(crate) fn set_runtime_context(&mut self, context: DataSetRuntimeContext) {
        let dirty_sink = context.segment_dirty_sink(&self.id);
        self.segments.set_dirty_sink(dirty_sink.clone());
        self.time_index.set_dirty_sink(dirty_sink);
        self.runtime_context = context;
        self.shared_state.set_block_cache(self.scoped_block_cache());
    }

    pub(crate) fn set_identifier(&mut self, identifier: u64) {
        self.identifier = identifier;
        self.segments.set_cache_scope_id(identifier);
        self.shared_state.set_block_cache(self.scoped_block_cache());
    }

    fn scoped_block_cache(&self) -> Option<Arc<BlockCache>> {
        Self::scoped_block_cache_from(self.identifier, &self.runtime_context)
    }

    fn scoped_block_cache_from(
        identifier: u64,
        runtime_context: &DataSetRuntimeContext,
    ) -> Option<Arc<BlockCache>> {
        (identifier != 0)
            .then(|| runtime_context.block_cache.clone())
            .flatten()
    }

    fn ensure_open(&self) -> Result<()> {
        self.shared_state.ensure_open()
    }

    pub fn identifier(&self) -> u64 {
        self.identifier
    }

    fn open_dictionary(&mut self, name: &str) -> Result<DatasetDictionary> {
        self.ensure_open()?;
        if !self.dictionaries_available {
            return Err(TmslError::InvalidData(format!(
                "dictionary access for dataset {}/{} is revoked",
                self.id.name, self.id.dataset_type
            )));
        }
        if let Some(existing) = self.dictionaries.get(name) {
            return Ok(existing.clone());
        }
        let dictionary_dir = self.base_dir.join("dictionary");
        let path = dictionary_dir.join(name);
        // Alias scan precedes any path access so a case-insensitive filesystem
        // cannot attach two dictionary names to the same file.
        crate::dictionary::ensure_no_case_alias(&dictionary_dir, name)?;
        let writable = !self.runtime_context.read_only;
        let dictionary =
            DatasetDictionary::load(name, path, &dictionary_dir, &self.base_dir, writable)?;
        self.dictionaries
            .insert(name.to_string(), dictionary.clone());
        Ok(dictionary)
    }

    /// Invalidate every dictionary handle while the dataset mutex is held. Each
    /// write lock waits for an in-flight append to finish before clearing state.
    fn invalidate_dictionaries(&self) {
        for dictionary in self.dictionaries.values() {
            dictionary.invalidate();
        }
    }

    /// Permanently revoke dictionary access and invalidate every live handle.
    fn revoke_dictionaries(&mut self) {
        self.dictionaries_available = false;
        self.invalidate_dictionaries();
    }

    fn data_segment_offset_for(&self, block_offset: u64) -> u64 {
        (block_offset / self.config.data_segment_size) * self.config.data_segment_size
    }

    fn add_archived_invalid_if_needed(&mut self, block_offset: u64) -> Result<()> {
        let seg_offset = self.data_segment_offset_for(block_offset);
        if seg_offset < self.dataset_state.archived_until_offset() {
            self.dataset_state.add_invalid_record()?;
        }
        Ok(())
    }

    fn refresh_archived_index_timestamp_range(&mut self) -> Result<()> {
        match self.time_index.archived_timestamp_range_snapshot() {
            Some((min_ts, max_ts)) => self.dataset_state.set_timestamp_range(min_ts, max_ts)?,
            None => self
                .dataset_state
                .set_timestamp_range(TIMESTAMP_MIN_SENTINEL, TIMESTAMP_MAX_SENTINEL)?,
        }
        Ok(())
    }

    fn inspect_timestamp_range(&self) -> (Option<i64>, Option<i64>) {
        if self.config.index_continuous == 0 {
            return self
                .time_index
                .timestamp_range_snapshot()
                .map_or((None, None), |(min, max)| (Some(min), Some(max)));
        }
        let archived = self.dataset_state.snapshot();
        let mut min_ts =
            (archived.min_timestamp != TIMESTAMP_MIN_SENTINEL).then_some(archived.min_timestamp);
        let mut max_ts =
            (archived.max_timestamp != TIMESTAMP_MAX_SENTINEL).then_some(archived.max_timestamp);

        if let Some((active_min, active_max)) = self.time_index.active_timestamp_range_snapshot() {
            min_ts = Some(min_ts.map_or(active_min, |min| min.min(active_min)));
            max_ts = Some(max_ts.map_or(active_max, |max| max.max(active_max)));
        }

        (min_ts, max_ts)
    }

    fn take_queued_flush_targets_for_self(&self) -> Vec<SegmentFlushTarget> {
        let Some(queue) = self.runtime_context.flush_queue.as_ref() else {
            return Vec::new();
        };
        let mut queue = queue.lock().unwrap();
        let mut targets = Vec::new();
        let mut retained = VecDeque::with_capacity(queue.len());
        while let Some(target) = queue.pop_front() {
            if target.dataset == self.id {
                targets.push(target.segment);
            } else {
                retained.push_back(target);
            }
        }
        *queue = retained;
        targets
    }

    pub(crate) fn sync_flush_target(&mut self, target: SegmentFlushTarget) -> Result<()> {
        #[cfg(test)]
        if flush_failure_hook::take_failure() {
            return Err(TmslError::Io(std::io::Error::other(
                "injected flush failure",
            )));
        }
        match target {
            SegmentFlushTarget::Data { file_offset } => self.segments.sync_segment(file_offset),
            SegmentFlushTarget::Index { start_timestamp } => {
                self.time_index.sync_segment(start_timestamp)
            }
            SegmentFlushTarget::QueueState { group_name } => {
                if let Some(ref inner) = self.queue_inner {
                    flush_queue_state_file(inner, &group_name)?;
                }
                Ok(())
            }
        }
    }

    pub(crate) fn flush_dirty_segments(&mut self) -> Result<()> {
        self.segments.sync_all()?;
        self.time_index.sync_all()?;
        self.dataset_state.sync()?;
        Ok(())
    }

    /// Synchronize queued targets, retaining the failed target plus every
    /// not-yet-attempted target in the runtime flush queue so any later flush
    /// pass (explicit `flush()` or the background executor) can retry them.
    pub(crate) fn sync_queued_flush_targets(
        &mut self,
        mut targets: Vec<SegmentFlushTarget>,
    ) -> Result<()> {
        targets.sort_by_key(|target| match target {
            SegmentFlushTarget::Data { .. } => 0,
            SegmentFlushTarget::Index { .. } => 1,
            SegmentFlushTarget::QueueState { .. } => 2,
        });
        let mut remaining = targets.into_iter();
        while let Some(target) = remaining.next() {
            match self.sync_flush_target(target.clone()) {
                Ok(()) => {}
                Err(err) => {
                    let mut retained = Vec::with_capacity(1 + remaining.len());
                    retained.push(target);
                    retained.extend(remaining);
                    self.requeue_flush_targets(retained);
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    fn requeue_flush_targets(&self, targets: Vec<SegmentFlushTarget>) {
        if targets.is_empty() {
            return;
        }
        let Some(queue) = self.runtime_context.flush_queue.as_ref() else {
            return;
        };
        let mut queue = queue.lock().unwrap();
        let queued: Vec<DataSetFlushTarget> = queue.drain(..).collect();
        for segment in targets {
            queue.push_back(DataSetFlushTarget {
                dataset: self.id.clone(),
                segment,
            });
        }
        queue.extend(queued);
    }

    #[cfg(test)]
    fn flush_queue_len(&self) -> usize {
        self.runtime_context
            .flush_queue
            .as_ref()
            .map(|queue| queue.lock().unwrap().len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    fn flush_queue_segments(&self) -> Vec<SegmentFlushTarget> {
        self.runtime_context
            .flush_queue
            .as_ref()
            .map(|queue| {
                queue
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|target| target.segment.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Delete an entire dataset directory (destructive, not recoverable).
    pub(crate) fn drop_dataset(base_dir: &std::path::Path) -> Result<()> {
        std::fs::remove_dir_all(base_dir)?;
        Ok(())
    }

    fn validate_explicit_index_data(&self, index_data: &[u8]) -> Result<()> {
        if index_data.len() != self.config.index_data_size as usize {
            return Err(TmslError::InvalidData(format!(
                "index data length {} does not match index_data_size {}",
                index_data.len(),
                self.config.index_data_size
            )));
        }
        Ok(())
    }

    /// Write a record to this dataset.
    ///
    /// # Timestamp dispatch (both indexing modes)
    ///
    /// - `latest_written_timestamp == Some(timestamp)`: **correction write**:
    ///   in-place overwrite of the data bytes in the last pending raw block of the latest
    ///   data segment. The index entry is unchanged. If the target block has already been
    ///   sealed and compressed, falls back to out-of-order write:
    ///   appends data to latest segment, updates index entry, and increments the old
    ///   segment's `invalid_record_count`.
    /// - `timestamp < latest_written_timestamp.unwrap()`: **out-of-order write**: appends data to
    ///   the latest data segment and updates the existing index position in place. In
    ///   continuous mode, sparse logical holes are materialized on demand.
    /// - `latest_written_timestamp.is_none()` or `timestamp > latest_written_timestamp.unwrap()`:
    ///   **normal write**. In continuous mode only materializes filler entries in the previous
    ///   and current edge index segments.
    #[cfg(test)]
    pub fn write(&mut self, timestamp: i64, data: &[u8]) -> Result<()> {
        self.write_inner(timestamp, data, None)
            .map(run_journal_callbacks)
    }

    #[cfg(test)]
    pub fn write_with_index_data(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: &[u8],
    ) -> Result<()> {
        self.validate_explicit_index_data(index_data)?;
        self.write_inner(timestamp, data, Some(index_data))
            .map(run_journal_callbacks)
    }

    fn write_index_data_inner(
        &mut self,
        timestamp: i64,
        index_data_offset: i32,
        index_data: &[u8],
    ) -> Result<Option<Arc<QueueNotifier>>> {
        if self.runtime_context.read_only {
            return Err(TmslError::InvalidData(
                "read-only dataset cannot be written".into(),
            ));
        }
        let wire_offset = u32::try_from(index_data_offset).map_err(|_| {
            TmslError::InvalidData(format!(
                "index data offset {} must be non-negative",
                index_data_offset
            ))
        })?;
        let offset = usize::try_from(wire_offset).map_err(|_| {
            TmslError::InvalidData("index data offset exceeds addressable range".into())
        })?;
        let end = offset
            .checked_add(index_data.len())
            .ok_or_else(|| TmslError::InvalidData("index data patch range overflow".into()))?;
        if end > self.config.index_data_size as usize {
            return Err(TmslError::InvalidData(format!(
                "index data patch [{}..{}) exceeds index_data_size {}",
                offset, end, self.config.index_data_size
            )));
        }
        self.ensure_not_expired(timestamp)?;
        let journal = self.runtime_context.journal.as_ref();
        self.time_index.with_prepared_index_data_patch(
            timestamp,
            offset,
            index_data,
            |prepared| match prepared {
                PreparedIndexDataUpdate::Real(guard) => {
                    if !index_data.is_empty() {
                        if let Some(journal) = journal {
                            journal.preflight_index_event(
                                JournalRecordKind::IndexDataWrite,
                                self.identifier,
                                index_data.len(),
                            )?;
                        }
                    }
                    guard.commit();
                    Ok(())
                }
                PreparedIndexDataUpdate::Filler => Err(TmslError::NotFound(format!(
                    "index entry at timestamp {} is deleted",
                    timestamp
                ))),
                PreparedIndexDataUpdate::Missing => Err(TmslError::NotFound(format!(
                    "index entry at timestamp {} not found",
                    timestamp
                ))),
            },
        )?;
        if !index_data.is_empty() {
            if let Some(journal) = journal {
                return journal.record_index_data_write(
                    self.identifier,
                    timestamp,
                    wire_offset,
                    index_data,
                );
            }
        }
        Ok(None)
    }

    /// Check read-only status and preflight an optional non-empty journal
    /// index event within the caller's existing lock boundary. Returns the
    /// journal sink captured at the same point for the later record call.
    fn preflight_mutation(
        &self,
        mutation: RecordMutation,
        index_data: Option<&[u8]>,
        preflight_journal: bool,
    ) -> Result<Option<Arc<dyn DataSetJournalSink>>> {
        if self.runtime_context.read_only {
            return Err(TmslError::InvalidData(mutation.read_only_error().into()));
        }
        let journal = self.runtime_context.journal.clone();
        if preflight_journal {
            if let (Some(journal), Some(bytes)) = (
                journal.as_ref(),
                index_data.filter(|bytes| !bytes.is_empty()),
            ) {
                journal.preflight_index_event(
                    mutation.journal_kind(),
                    self.identifier,
                    bytes.len(),
                )?;
            }
        }
        Ok(journal)
    }

    fn write_inner(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
    ) -> Result<Option<Arc<QueueNotifier>>> {
        let journal = self.preflight_mutation(RecordMutation::Write, index_data, true)?;
        let cache = self.scoped_block_cache();
        let outcome =
            self.write_with_cache_outcome_inner(timestamp, data, index_data, cache.as_deref())?;
        if let Some(journal) = journal.as_ref() {
            return journal.record_write(self.identifier, outcome.index_entry, index_data);
        }
        Ok(None)
    }

    /// Write a record and invalidate global cache entries affected by
    /// correction/out-of-order index rewrites.
    #[cfg(test)]
    pub(crate) fn write_with_cache(
        &mut self,
        timestamp: i64,
        data: &[u8],
        cache: Option<&BlockCache>,
    ) -> Result<()> {
        self.write_with_cache_outcome(timestamp, data, cache)
            .map(|_| ())
    }

    #[cfg(test)]
    pub(crate) fn write_with_cache_outcome(
        &mut self,
        timestamp: i64,
        data: &[u8],
        cache: Option<&BlockCache>,
    ) -> Result<WriteOutcome> {
        self.write_with_cache_outcome_inner(timestamp, data, None, cache)
    }

    fn write_with_cache_outcome_inner(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
        cache: Option<&BlockCache>,
    ) -> Result<WriteOutcome> {
        validate_record_data_len(data.len())?;
        self.ensure_not_expired(timestamp)?;

        let latest = self.materialized_latest()?;

        // Correction write: same timestamp as latest; in-place overwrite in
        // the last pending raw block of the latest data segment.
        if latest == Some(timestamp) {
            return self.correct_write(timestamp, data, index_data, cache);
        }

        // Out-of-order write: timestamp < latest; append to latest segment,
        // update existing index entry in place. May increment invalid_record_count
        // on the old data segment.
        if latest.is_some_and(|latest| timestamp < latest) {
            return self.out_of_order_write_with_index_data(timestamp, data, index_data, cache);
        }

        // Normal write: timestamp > latest
        self.write_forward(latest, timestamp, data, index_data)
    }

    /// Shared forward-write path for `write` and forward `append`.
    ///
    /// Callers have already validated the record length, retention, and
    /// timestamp ordering; this only appends the payload and publishes the
    /// index entry. The two indexing modes differ solely in how the index
    /// entry is materialized.
    fn write_forward(
        &mut self,
        previous_latest: Option<i64>,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
    ) -> Result<WriteOutcome> {
        let entry = self.prepare_forward_record(timestamp, data)?;
        let mut index_sink = self.dataset_state.index_archive_sink();
        if self.config.index_continuous == 0 {
            self.time_index
                .add_entry_with_index_data_and_archived_range_sink(
                    timestamp,
                    entry.block_offset,
                    entry.in_block_offset,
                    index_data,
                    Some(&mut index_sink as &mut dyn ArchivedIndexTimestampRangeSink),
                )?;
        } else {
            self.time_index
                .add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                    previous_latest,
                    timestamp,
                    entry.block_offset,
                    entry.in_block_offset,
                    index_data,
                    Some(&mut index_sink as &mut dyn ArchivedIndexTimestampRangeSink),
                )?;
        }
        self.committed_timestamp.publish(timestamp);
        self.notify_queue();
        Ok(WriteOutcome {
            index_entry: entry,
            branch: WriteBranch::Normal,
        })
    }

    fn prepare_forward_record(&mut self, timestamp: i64, data: &[u8]) -> Result<IndexEntry> {
        let mut data_sink = self.dataset_state.data_archive_sink();
        let (seg_offset, block_rel_offset, in_block_offset) =
            self.segments.append_with_archive_sink(
                timestamp,
                data,
                Some(&mut data_sink as &mut dyn DataSegmentArchiveSink),
            )?;
        self.prepared_tail_timestamp = Some(
            self.prepared_tail_timestamp
                .map_or(timestamp, |tail| tail.max(timestamp)),
        );
        Ok(IndexEntry::new(
            timestamp,
            seg_offset + block_rel_offset,
            in_block_offset,
        ))
    }

    fn prepare_forward_mutation(
        &mut self,
        mutation: RecordMutation,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
    ) -> Result<PreparedForwardWrite> {
        let journal = self.preflight_mutation(mutation, index_data, true)?;
        validate_record_data_len(data.len())?;
        self.ensure_not_expired(timestamp)?;
        let data_len = data_len_u32(data.len())?;
        let entry = self.prepare_forward_record(timestamp, data)?;
        Ok(PreparedForwardWrite {
            entry,
            archive_sink: self.dataset_state.index_archive_sink(),
            journal,
            identifier: self.identifier,
            notify: self.queue_notify.clone(),
            data_len,
        })
    }

    #[cfg(test)]
    pub fn append(&mut self, timestamp: i64, data: &[u8]) -> Result<()> {
        self.append_inner(timestamp, data, None)
            .map(run_journal_callbacks)
    }

    #[cfg(test)]
    pub fn append_with_index_data(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: &[u8],
    ) -> Result<()> {
        self.validate_explicit_index_data(index_data)?;
        self.append_inner(timestamp, data, Some(index_data))
            .map(run_journal_callbacks)
    }

    fn append_inner(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
    ) -> Result<Option<Arc<QueueNotifier>>> {
        let journal =
            self.preflight_mutation(RecordMutation::Append, index_data, !data.is_empty())?;
        let cache = self.scoped_block_cache();
        let outcome =
            self.append_with_cache_outcome_inner(timestamp, data, index_data, cache.as_deref())?;
        if let (Some(outcome), Some(journal)) = (outcome, journal.as_ref()) {
            return journal.record_append(
                self.identifier,
                outcome.index_entry,
                outcome.data_offset,
                outcome.data_len,
                index_data,
            );
        }
        Ok(None)
    }

    #[cfg(test)]
    pub(crate) fn append_with_cache_outcome(
        &mut self,
        timestamp: i64,
        data: &[u8],
        cache: Option<&BlockCache>,
    ) -> Result<Option<AppendOutcome>> {
        self.append_with_cache_outcome_inner(timestamp, data, None, cache)
    }

    fn append_with_cache_outcome_inner(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
        _cache: Option<&BlockCache>,
    ) -> Result<Option<AppendOutcome>> {
        validate_record_data_len(data.len())?;
        self.ensure_not_expired(timestamp)?;
        if timestamp < self.committed_timestamp.load() {
            return Err(TmslError::InvalidData(
                "append timestamp is older than latest_written_timestamp".into(),
            ));
        }
        if data.is_empty() {
            return Ok(None);
        }
        let latest = self.materialized_latest()?;
        if latest.is_none_or(|latest| timestamp > latest) {
            let outcome = self.write_forward(latest, timestamp, data, index_data)?;
            return Ok(Some(AppendOutcome {
                index_entry: outcome.index_entry,
                data_offset: 0,
                data_len: data_len_u32(data.len())?,
            }));
        }

        let data_len = data_len_u32(data.len())?;

        // Explicit nonempty custom bytes use one slot lookup under the segment
        // write guard: the prepared guard carries the real old entry, and the
        // custom region commits only after the payload append succeeds.
        if let Some(bytes) = index_data.filter(|bytes| !bytes.is_empty()) {
            let segments = &mut self.segments;
            let (entry, actual_offset) = self.time_index.with_prepared_index_data_update(
                timestamp,
                Some(bytes),
                |prepared| match prepared {
                    PreparedIndexDataUpdate::Real(guard) => {
                        let entry = guard.old_entry();
                        let actual_offset = segments.append_to_last_record(
                            entry.block_offset,
                            entry.in_block_offset,
                            data,
                        )?;
                        guard.commit();
                        Ok((entry, actual_offset))
                    }
                    PreparedIndexDataUpdate::Filler => Err(TmslError::NotFound(format!(
                        "latest index entry at timestamp {} is deleted",
                        timestamp
                    ))),
                    PreparedIndexDataUpdate::Missing => Err(TmslError::NotFound(format!(
                        "no index entry for append timestamp {}",
                        timestamp
                    ))),
                },
            )?;
            return Ok(Some(AppendOutcome {
                index_entry: entry,
                data_offset: actual_offset,
                data_len,
            }));
        }

        let entry = self.time_index.find_entry(timestamp)?.ok_or_else(|| {
            TmslError::NotFound(format!("no index entry for append timestamp {}", timestamp))
        })?;
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Err(TmslError::NotFound(format!(
                "latest index entry at timestamp {} is deleted",
                timestamp
            )));
        }
        let actual_offset =
            self.segments
                .append_to_last_record(entry.block_offset, entry.in_block_offset, data)?;
        Ok(Some(AppendOutcome {
            index_entry: entry,
            data_offset: actual_offset,
            data_len,
        }))
    }

    fn notify_queue(&self) {
        if let Some(ref notify) = self.queue_notify {
            let _ = notify.notify_waiters();
        }
    }

    /// Out-of-order write: timestamp < latest_written_timestamp (both modes).
    ///
    /// Appends data to the latest segment and updates the existing index entry
    /// in place with the new data location. If the old entry referenced real data,
    /// the old data segment's `invalid_record_count` is incremented.
    ///
    /// Non-continuous mode requires an existing index entry at `timestamp`.
    /// Continuous mode may update a real entry, replace a filler, or materialize
    /// a sparse logical hole on demand.
    #[cfg(test)]
    fn out_of_order_write(
        &mut self,
        timestamp: i64,
        data: &[u8],
        cache: Option<&BlockCache>,
    ) -> Result<WriteOutcome> {
        self.out_of_order_write_with_index_data(timestamp, data, None, cache)
    }

    fn out_of_order_write_with_index_data(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
        cache: Option<&BlockCache>,
    ) -> Result<WriteOutcome> {
        let (seg_offset, block_rel_offset, in_block_offset) = {
            let mut data_sink = self.dataset_state.data_archive_sink();
            self.segments.append_with_archive_sink(
                timestamp,
                data,
                Some(&mut data_sink as &mut dyn DataSegmentArchiveSink),
            )?
        };
        let new_block_offset = seg_offset + block_rel_offset;

        let mut index_sink = self.dataset_state.index_archive_sink();
        let sink = Some(&mut index_sink as &mut dyn ArchivedIndexTimestampRangeSink);
        let old_entry = if self.config.index_continuous == 0 {
            self.time_index.upsert_sparse_entry_with_index_data(
                timestamp,
                new_block_offset,
                in_block_offset,
                index_data,
                sink,
            )?
        } else {
            Some(
                self.time_index
                    .update_entry_with_index_data_and_archived_range_sink(
                        timestamp,
                        new_block_offset,
                        in_block_offset,
                        index_data,
                        sink,
                    )?,
            )
        };

        if let Some(old_entry) = old_entry.filter(|old| old.block_offset != BLOCK_OFFSET_FILLER) {
            self.invalidate_cache_for_entry(&old_entry, cache);
            self.segments
                .increment_invalid_record_count(old_entry.block_offset)?;
            self.add_archived_invalid_if_needed(old_entry.block_offset)?;
        }

        // latest_written_timestamp unchanged
        Ok(WriteOutcome {
            index_entry: IndexEntry::new(timestamp, new_block_offset, in_block_offset),
            branch: WriteBranch::OutOfOrder,
        })
    }

    /// Correction write: overwrite the data of an existing record in place.
    ///
    /// The record is located via the existing index entry, then its data bytes
    /// in the last pending raw block of the latest data segment are replaced.
    /// Supports variable data length; updates block + segment counters accordingly.
    ///
    /// If the target block has been sealed and compressed,
    /// falls back to out-of-order write: appends data to latest segment, updates
    /// the index entry, and increments `invalid_record_count` on the old segment.
    fn correct_write(
        &mut self,
        timestamp: i64,
        data: &[u8],
        index_data: Option<&[u8]>,
        cache: Option<&BlockCache>,
    ) -> Result<WriteOutcome> {
        enum CorrectionStep {
            Applied(IndexEntry),
            Fallback,
        }

        // Explicit nonempty custom bytes use one slot lookup under the segment
        // write guard. The prepared guard lives only inside the callback; the
        // out-of-order fallback runs after that guard has been released.
        if let Some(bytes) = index_data.filter(|bytes| !bytes.is_empty()) {
            let step = {
                let segments = &mut self.segments;
                self.time_index.with_prepared_index_data_update(
                    timestamp,
                    Some(bytes),
                    |prepared| match prepared {
                        PreparedIndexDataUpdate::Real(guard) => {
                            let entry = guard.old_entry();
                            match segments.overwrite_in_last_block(
                                entry.block_offset,
                                entry.in_block_offset,
                                timestamp,
                                data,
                            ) {
                                Ok(()) => {
                                    guard.commit();
                                    Ok(CorrectionStep::Applied(entry))
                                }
                                Err(_) => Ok(CorrectionStep::Fallback),
                            }
                        }
                        PreparedIndexDataUpdate::Filler => Ok(CorrectionStep::Fallback),
                        PreparedIndexDataUpdate::Missing => Err(TmslError::NotFound(format!(
                            "no index entry for correction timestamp {}",
                            timestamp
                        ))),
                    },
                )?
            };
            return match step {
                CorrectionStep::Applied(entry) => {
                    self.invalidate_cache_for_entry(&entry, cache);
                    Ok(WriteOutcome {
                        index_entry: entry,
                        branch: WriteBranch::Correction,
                    })
                }
                CorrectionStep::Fallback => {
                    self.out_of_order_write_with_index_data(timestamp, data, index_data, cache)
                }
            };
        }

        let entry = self.time_index.find_entry(timestamp)?.ok_or_else(|| {
            TmslError::NotFound(format!(
                "no index entry for correction timestamp {}",
                timestamp
            ))
        })?;
        match self.segments.overwrite_in_last_block(
            entry.block_offset,
            entry.in_block_offset,
            timestamp,
            data,
        ) {
            Ok(()) => {
                // latest_written_timestamp unchanged.
                self.invalidate_cache_for_entry(&entry, cache);
                Ok(WriteOutcome {
                    index_entry: entry,
                    branch: WriteBranch::Correction,
                })
            }
            Err(_) => self.out_of_order_write_with_index_data(timestamp, data, index_data, cache),
        }
    }

    /// Delete the record at the given timestamp.
    ///
    /// Marks the index entry as sentinel (block_offset = FILLER, in_block_offset = FILLER)
    /// and increments the data segment's `invalid_record_count` by 1.
    ///
    /// Returns `TmslError::NotFound` if:
    /// - `timestamp` is invalid (<= 0)
    /// - the dataset is empty
    /// - no entry exists at `timestamp`
    /// - the entry is already a filler (no real data)
    #[cfg(test)]
    pub fn delete(&mut self, timestamp: i64) -> Result<()> {
        self.delete_inner(timestamp).map(run_journal_callbacks)
    }

    fn delete_inner(&mut self, timestamp: i64) -> Result<Option<Arc<QueueNotifier>>> {
        if self.runtime_context.read_only {
            return Err(TmslError::InvalidData(
                "read-only dataset cannot be deleted".into(),
            ));
        }
        let cache = self.scoped_block_cache();
        let journal = self.runtime_context.journal.clone();
        let outcome = self.delete_with_cache_outcome(timestamp, cache.as_deref())?;
        if let Some(journal) = journal.as_ref() {
            return journal.record_delete(self.identifier, outcome.old_index_entry);
        }
        Ok(None)
    }

    /// Delete a record and invalidate any global cache entry for the old block.
    #[cfg(test)]
    pub(crate) fn delete_with_cache(
        &mut self,
        timestamp: i64,
        cache: Option<&BlockCache>,
    ) -> Result<()> {
        self.delete_with_cache_outcome(timestamp, cache).map(|_| ())
    }

    pub(crate) fn delete_with_cache_outcome(
        &mut self,
        timestamp: i64,
        cache: Option<&BlockCache>,
    ) -> Result<DeleteOutcome> {
        if self.materialized_latest()?.is_none() {
            return Err(TmslError::NotFound(format!(
                "no entry to delete at timestamp {} (dataset is empty)",
                timestamp
            )));
        }
        self.ensure_not_expired(timestamp)?;

        let old_entry = self.time_index.find_and_delete_entry(timestamp)?;
        self.invalidate_cache_for_entry(&old_entry, cache);
        // Old entry references real data; increment invalid_record_count on its segment
        self.segments
            .increment_invalid_record_count(old_entry.block_offset)?;
        self.add_archived_invalid_if_needed(old_entry.block_offset)?;

        Ok(DeleteOutcome {
            old_index_entry: old_entry,
        })
    }

    fn invalidate_cache_for_entry(&self, entry: &IndexEntry, cache: Option<&BlockCache>) {
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return;
        }
        if let Some(cache) = cache {
            let key = self
                .segments
                .cache_key_for_absolute_offset(entry.block_offset);
            cache.invalidate(&key);
        }
    }

    /// Read a single record by exact timestamp.
    ///
    /// Returns `Ok(Some((timestamp, data)))` if found, `Ok(None)` if not found
    /// or entry is a filler (deleted or never-written in continuous mode).
    #[cfg(test)]
    pub fn read(&mut self, timestamp: i64) -> Result<Option<(i64, Vec<u8>)>> {
        let cache = self.scoped_block_cache();
        self.read_with_cache(timestamp, cache.as_deref())
    }

    #[cfg(test)]
    pub(crate) fn read_with_cache(
        &mut self,
        timestamp: i64,
        cache: Option<&BlockCache>,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        if self.is_timestamp_expired(timestamp)? {
            return Ok(None);
        }

        let entry = match self.time_index.find_entry(timestamp)? {
            Some(e) => e,
            None => return Ok(None),
        };
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        // `read_at_index` validates the record timestamp against `entry`.
        let (ts, data) = self.segments.read_at_index(&re, cache)?;
        Ok(Some((ts, data)))
    }

    /// Guard hot-cache read paths: the record header timestamp must match the
    /// index entry used to locate it.
    fn ensure_entry_record_timestamp(entry: &IndexEntry, timestamp: i64) -> Result<()> {
        if entry.timestamp != timestamp {
            return Err(TmslError::InvalidData(format!(
                "record timestamp {timestamp} does not match index timestamp {} for block offset {}",
                entry.timestamp, entry.block_offset
            )));
        }
        Ok(())
    }

    /// Read the record at latest_written_timestamp without searching backward.
    #[cfg(test)]
    pub fn read_latest(&mut self) -> Result<Option<(i64, Vec<u8>)>> {
        let timestamp = self.committed_timestamp.load();
        let cache = self.scoped_block_cache();
        self.read_with_cache(timestamp, cache.as_deref())
    }

    /// Read a record together with a copy of its fixed-length index data.
    ///
    /// The custom bytes are copied only on this path; ordinary point reads use
    /// the entry-only index lookup and do not allocate them.
    #[allow(clippy::type_complexity)]
    #[cfg(test)]
    pub fn read_with_index_data(
        &mut self,
        timestamp: i64,
    ) -> Result<Option<(i64, Vec<u8>, Vec<u8>)>> {
        let cache = self.scoped_block_cache();
        if self.is_timestamp_expired(timestamp)? {
            return Ok(None);
        }
        let Some((entry, index_data)) = self
            .time_index
            .find_visible_entry_with_index_data(timestamp)?
        else {
            return Ok(None);
        };
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        // `read_at_index` validates the record timestamp against `entry`.
        let (ts, data) = self.segments.read_at_index(&re, cache.as_deref())?;
        Ok(Some((ts, data, index_data)))
    }

    /// Read the latest record with its index data; no fallback when deleted.
    #[allow(clippy::type_complexity)]
    #[cfg(test)]
    pub fn read_latest_with_index_data(&mut self) -> Result<Option<(i64, Vec<u8>, Vec<u8>)>> {
        self.read_with_index_data(self.committed_timestamp.load())
    }

    /// Read the logical data length for a timestamp.
    /// `timestamp` is exact; `-1` is not a latest shortcut.
    /// Returns Some(data_len) if record exists, None if not found, filler, or expired.
    #[cfg(test)]
    pub fn read_length(&mut self, timestamp: i64) -> Result<Option<u32>> {
        if self.is_timestamp_expired(timestamp)? {
            return Ok(None);
        }

        let entry = match self.time_index.find_entry(timestamp)? {
            Some(e) => e,
            None => return Ok(None),
        };
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        let cache = self.scoped_block_cache();
        let data_len = self.segments.read_record_data_len(&re, cache.as_deref())?;
        Ok(Some(data_len))
    }

    /// Count visible records in the inclusive range without reading data segments.
    #[cfg(test)]
    pub fn count(&mut self, start_ts: i64, end_ts: i64) -> Result<usize> {
        self.count_visible_index_entries(start_ts, end_ts, None)
    }

    /// Count visible records whose index data matches, without reading data
    /// segments.
    #[cfg(test)]
    pub fn count_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<usize> {
        index_filter.validate_size(self.config.index_data_size)?;
        self.count_visible_index_entries(start_ts, end_ts, Some(index_filter))
    }

    /// Shared count scan: clamp the retention range first, then let the index
    /// count one segment at a time without a per-entry cursor lookup.
    #[cfg(test)]
    fn count_visible_index_entries(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: Option<&CompiledIndexFilter>,
    ) -> Result<usize> {
        let (start_ts, end_ts) = self.clamp_query_range(start_ts, end_ts)?;
        if start_ts > end_ts {
            return Ok(0);
        }

        self.time_index
            .count_visible_entries_in_range(start_ts, end_ts, index_filter)
    }

    #[cfg(test)]
    pub(crate) fn read_entry_with_hot_cache(
        &mut self,
        entry: &IndexEntry,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        let cache = self.scoped_block_cache();
        let record = self.segments.read_at_index_with_hot_cache_after_probe(
            &re,
            cache.as_deref(),
            hot_block,
            scratch,
        )?;
        Self::ensure_entry_record_timestamp(entry, record.0)?;
        Ok(Some(record))
    }

    #[cfg(test)]
    pub(crate) fn try_read_entry_from_hot_cache(
        &self,
        entry: &IndexEntry,
        hot_block: &HotBlockCache,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let key = self
            .segments
            .cache_key_for_absolute_offset(entry.block_offset);
        let Some(block_data) = hot_block.hit_data(
            key.cache_scope_id,
            key.segment_file_offset,
            key.block_offset,
        ) else {
            return Ok(None);
        };
        let record =
            HotBlockCache::extract_record_from(block_data.as_slice(), entry.in_block_offset)?;
        Self::ensure_entry_record_timestamp(entry, record.0)?;
        Ok(Some(record))
    }

    #[cfg(test)]
    fn read_entry_data_len_with_hot_cache_inner(
        segments: &mut DataSegmentSet,
        cache: Option<&BlockCache>,
        entry: &IndexEntry,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<Option<u32>> {
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        let data_len = segments
            .read_record_data_len_with_hot_cache_after_probe(&re, cache, hot_block, scratch)?;
        Ok(Some(data_len))
    }

    #[cfg(test)]
    pub(crate) fn read_entry_data_len_with_hot_cache(
        &mut self,
        entry: &IndexEntry,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<Option<u32>> {
        let cache = self.scoped_block_cache();
        Self::read_entry_data_len_with_hot_cache_inner(
            &mut self.segments,
            cache.as_deref(),
            entry,
            hot_block,
            scratch,
        )
    }

    #[cfg(test)]
    fn try_read_entry_data_len_from_hot_cache_inner(
        segments: &DataSegmentSet,
        entry: &IndexEntry,
        hot_block: &HotBlockCache,
    ) -> Result<Option<u32>> {
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let key = segments.cache_key_for_absolute_offset(entry.block_offset);
        let Some(block_data) = hot_block.hit_data(
            key.cache_scope_id,
            key.segment_file_offset,
            key.block_offset,
        ) else {
            return Ok(None);
        };
        let (record_timestamp, data_len) =
            HotBlockCache::read_record_header_from(block_data.as_slice(), entry.in_block_offset)?;
        Self::ensure_entry_record_timestamp(entry, record_timestamp)?;
        Ok(Some(data_len))
    }

    #[cfg(test)]
    pub(crate) fn try_read_entry_data_len_from_hot_cache(
        &self,
        entry: &IndexEntry,
        hot_block: &HotBlockCache,
    ) -> Result<Option<u32>> {
        Self::try_read_entry_data_len_from_hot_cache_inner(&self.segments, entry, hot_block)
    }

    #[cfg(test)]
    fn project_entry_data_len_inner(
        segments: &mut DataSegmentSet,
        cache_context: (u64, &DataSetRuntimeContext),
        entry: &IndexEntry,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<Option<u32>> {
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let key = segments.cache_key_for_absolute_offset(entry.block_offset);
        if let Some(block_data) = hot_block.hit_data(
            key.cache_scope_id,
            key.segment_file_offset,
            key.block_offset,
        ) {
            let (record_timestamp, data_len) = HotBlockCache::read_record_header_from(
                block_data.as_slice(),
                entry.in_block_offset,
            )?;
            Self::ensure_entry_record_timestamp(entry, record_timestamp)?;
            return Ok(Some(data_len));
        }
        let (identifier, runtime_context) = cache_context;
        let cache = Self::scoped_block_cache_from(identifier, runtime_context);
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        let data_len = segments.read_record_data_len_with_hot_cache_for_scan(
            &re,
            &key,
            cache.as_deref(),
            hot_block,
            scratch,
            last_data_segment_offset,
        )?;
        Ok(Some(data_len))
    }

    #[cfg(test)]
    fn project_entry_record_inner(
        segments: &mut DataSegmentSet,
        cache_context: (u64, &DataSetRuntimeContext),
        entry: &IndexEntry,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<Option<(i64, Vec<u8>)>> {
        if entry.block_offset == BLOCK_OFFSET_FILLER {
            return Ok(None);
        }
        let key = segments.cache_key_for_absolute_offset(entry.block_offset);
        if let Some(block_data) = hot_block.hit_data(
            key.cache_scope_id,
            key.segment_file_offset,
            key.block_offset,
        ) {
            let record =
                HotBlockCache::extract_record_from(block_data.as_slice(), entry.in_block_offset)?;
            Self::ensure_entry_record_timestamp(entry, record.0)?;
            return Ok(Some(record));
        }
        let (identifier, runtime_context) = cache_context;
        let cache = Self::scoped_block_cache_from(identifier, runtime_context);
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        let record = segments.read_at_index_with_hot_cache_for_scan(
            &re,
            &key,
            cache.as_deref(),
            hot_block,
            scratch,
            last_data_segment_offset,
        )?;
        Self::ensure_entry_record_timestamp(entry, record.0)?;
        Ok(Some(record))
    }

    /// Query records in the time range [start_ts, end_ts].
    /// Filler entries (sentinel block_offset) are skipped.
    #[cfg(test)]
    pub fn query(&mut self, start_ts: i64, end_ts: i64) -> Result<Vec<(i64, Vec<u8>)>> {
        let (start_ts, end_ts) = self.clamp_query_range(start_ts, end_ts)?;
        if start_ts > end_ts {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        if start_ts == end_ts {
            let mut cursor = None;
            let mut next_ts = start_ts;
            while let Some(entry) = self.next_query_entry(end_ts, &mut cursor, &mut next_ts)? {
                if entry.block_offset == BLOCK_OFFSET_FILLER {
                    continue;
                }
                if let Some(record) = self.try_read_entry_from_hot_cache(&entry, &hot_block)? {
                    result.push(record);
                    continue;
                }
                if let Some(record) =
                    self.read_entry_with_hot_cache(&entry, &mut hot_block, Some(&mut scratch))?
                {
                    result.push(record);
                }
            }
            return Ok(result);
        }
        let Self {
            time_index,
            segments,
            identifier,
            runtime_context,
            ..
        } = self;
        let cache_context = (*identifier, &*runtime_context);
        let mut last_data_segment_offset = None;
        time_index.for_each_visible_entry_in_range(start_ts, end_ts, |entry| {
            if let Some(record) = Self::project_entry_record_inner(
                segments,
                cache_context,
                &entry,
                &mut hot_block,
                Some(&mut scratch),
                &mut last_data_segment_offset,
            )? {
                result.push(record);
            }
            Ok(())
        })?;
        Ok(result)
    }

    /// Query records in [start_ts, end_ts] whose index data matches.
    /// Non-matching candidates never reach the data segment.
    #[cfg(test)]
    pub fn query_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        index_filter.validate_size(self.config.index_data_size)?;
        let (start_ts, end_ts) = self.clamp_query_range(start_ts, end_ts)?;
        if start_ts > end_ts {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        if start_ts == end_ts {
            let mut cursor = None;
            let mut next_ts = start_ts;
            while let Some(entry) =
                self.next_filtered_query_entry(end_ts, &mut cursor, &mut next_ts, index_filter)?
            {
                #[cfg(test)]
                crate::query::test_hooks::record_projection_attempt();
                if let Some(record) = self.try_read_entry_from_hot_cache(&entry, &hot_block)? {
                    result.push(record);
                    continue;
                }
                if let Some(record) =
                    self.read_entry_with_hot_cache(&entry, &mut hot_block, Some(&mut scratch))?
                {
                    result.push(record);
                }
            }
            return Ok(result);
        }
        let Self {
            time_index,
            segments,
            identifier,
            runtime_context,
            ..
        } = self;
        let cache_context = (*identifier, &*runtime_context);
        let mut last_data_segment_offset = None;
        time_index.for_each_visible_filtered_entry_in_range(
            start_ts,
            end_ts,
            index_filter,
            |entry, _index_data| {
                #[cfg(test)]
                crate::query::test_hooks::record_projection_attempt();
                if let Some(record) = Self::project_entry_record_inner(
                    segments,
                    cache_context,
                    &entry,
                    &mut hot_block,
                    Some(&mut scratch),
                    &mut last_data_segment_offset,
                )? {
                    result.push(record);
                }
                Ok(())
            },
        )?;
        Ok(result)
    }

    /// Advance the cursor-based query scan without materializing the range.
    #[cfg(test)]
    fn next_query_entry(
        &mut self,
        end_ts: i64,
        cursor: &mut Option<IndexEntryPosition>,
        next_ts: &mut i64,
    ) -> Result<Option<IndexEntry>> {
        let Some((position, entry)) =
            self.time_index
                .next_query_entry_at_or_after(*next_ts, end_ts, cursor.as_ref())?
        else {
            return Ok(None);
        };
        *cursor = Some(position);
        *next_ts = entry.timestamp.saturating_add(1);
        Ok(Some(entry))
    }

    #[cfg(test)]
    fn next_filtered_query_entry(
        &mut self,
        end_ts: i64,
        cursor: &mut Option<IndexEntryPosition>,
        next_ts: &mut i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Option<IndexEntry>> {
        let Some((position, entry)) = self.time_index.next_filtered_query_entry_at_or_after(
            *next_ts,
            end_ts,
            cursor.as_ref(),
            index_filter,
        )?
        else {
            return Ok(None);
        };
        *cursor = Some(position);
        *next_ts = entry.timestamp.saturating_add(1);
        Ok(Some(entry))
    }

    #[cfg(test)]
    pub fn query_index_entries(&mut self, start_ts: i64, end_ts: i64) -> Result<Vec<IndexEntry>> {
        let (start_ts, end_ts) = self.clamp_query_range(start_ts, end_ts)?;
        if start_ts > end_ts {
            return Ok(vec![]);
        }
        self.time_index.query(start_ts, end_ts)
    }

    #[cfg(test)]
    pub fn query_index_entries_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<IndexEntry>> {
        index_filter.validate_size(self.config.index_data_size)?;
        let (start_ts, end_ts) = self.clamp_query_range(start_ts, end_ts)?;
        if start_ts > end_ts {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        self.time_index.for_each_visible_filtered_entry_in_range(
            start_ts,
            end_ts,
            index_filter,
            |entry, _index_data| {
                result.push(entry);
                Ok(())
            },
        )?;
        Ok(result)
    }

    /// Check visible data existence in [start_ts, end_ts].
    /// Returns bitmap as byte array. Bit i represents (start_ts + i).
    /// Bit is 1 if visible data exists, 0 otherwise.
    /// Bitmap allocation is capped at 4 MiB.
    #[cfg(test)]
    pub fn query_exist(&mut self, start_ts: i64, end_ts: i64) -> Result<Vec<u8>> {
        if start_ts > end_ts {
            return Ok(Vec::new());
        }
        let count = end_ts
            .checked_sub(start_ts)
            .and_then(|delta| delta.checked_add(1))
            .ok_or_else(|| TmslError::InvalidData("query_exist range overflow".into()))?
            as usize;
        let byte_count = count.div_ceil(8);
        if byte_count > QUERY_EXIST_MAX_BITMAP_BYTES {
            return Err(TmslError::InvalidData(format!(
                "query_exist bitmap exceeds 4 MiB limit: {byte_count} bytes"
            )));
        }
        let mut bitmap = vec![0u8; byte_count];

        let effective_start = self
            .retention_threshold()?
            .map_or(start_ts, |threshold| start_ts.max(threshold));
        if effective_start > end_ts {
            return Ok(bitmap);
        }

        self.time_index
            .for_each_entry_in_range(effective_start, end_ts, |entry| {
                if entry.block_offset == BLOCK_OFFSET_FILLER {
                    return;
                }
                let offset = (entry.timestamp - start_ts) as usize;
                let byte_index = offset / 8;
                let bit_index = offset % 8;
                if byte_index < bitmap.len() {
                    bitmap[byte_index] |= 1 << bit_index;
                }
            })?;
        Ok(bitmap)
    }

    /// Check visible data existence in [start_ts, end_ts] whose index data
    /// matches. The bitmap keeps its original `start_ts` origin; retention only
    /// moves the scan start.
    #[cfg(test)]
    pub fn query_exist_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<u8>> {
        index_filter.validate_size(self.config.index_data_size)?;
        if start_ts > end_ts {
            return Ok(Vec::new());
        }
        let count = end_ts
            .checked_sub(start_ts)
            .and_then(|delta| delta.checked_add(1))
            .ok_or_else(|| TmslError::InvalidData("query_exist range overflow".into()))?
            as usize;
        let byte_count = count.div_ceil(8);
        if byte_count > QUERY_EXIST_MAX_BITMAP_BYTES {
            return Err(TmslError::InvalidData(format!(
                "query_exist bitmap exceeds 4 MiB limit: {byte_count} bytes"
            )));
        }
        let mut bitmap = vec![0u8; byte_count];

        let effective_start = self
            .retention_threshold()?
            .map_or(start_ts, |threshold| start_ts.max(threshold));
        if effective_start > end_ts {
            return Ok(bitmap);
        }

        self.time_index.for_each_visible_filtered_entry_in_range(
            effective_start,
            end_ts,
            index_filter,
            |entry, _index_data| {
                let offset = (entry.timestamp - start_ts) as usize;
                let byte_index = offset / 8;
                let bit_index = offset % 8;
                if byte_index < bitmap.len() {
                    bitmap[byte_index] |= 1 << bit_index;
                }
                Ok(())
            },
        )?;
        Ok(bitmap)
    }

    /// Query data lengths for timestamps in [start_ts, end_ts].
    /// Returns Vec<(timestamp, data_len)> for valid records only (skips filler).
    #[cfg(test)]
    pub fn query_length(&mut self, start_ts: i64, end_ts: i64) -> Result<Vec<(i64, u32)>> {
        let (start_ts, end_ts) = self.clamp_query_range(start_ts, end_ts)?;
        if start_ts > end_ts {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let Self {
            time_index,
            segments,
            identifier,
            runtime_context,
            ..
        } = self;
        let cache_context = (*identifier, &*runtime_context);
        let mut last_data_segment_offset = None;
        time_index.for_each_visible_entry_in_range(start_ts, end_ts, |entry| {
            if let Some(data_len) = Self::project_entry_data_len_inner(
                segments,
                cache_context,
                &entry,
                &mut hot_block,
                Some(&mut scratch),
                &mut last_data_segment_offset,
            )? {
                result.push((entry.timestamp, data_len));
            }
            Ok(())
        })?;
        Ok(result)
    }

    /// Query data lengths for matching records in [start_ts, end_ts].
    /// Non-matching candidates never reach the data segment.
    #[cfg(test)]
    pub fn query_length_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<(i64, u32)>> {
        index_filter.validate_size(self.config.index_data_size)?;
        let (start_ts, end_ts) = self.clamp_query_range(start_ts, end_ts)?;
        if start_ts > end_ts {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let Self {
            time_index,
            segments,
            identifier,
            runtime_context,
            ..
        } = self;
        let cache_context = (*identifier, &*runtime_context);
        let mut last_data_segment_offset = None;
        time_index.for_each_visible_filtered_entry_in_range(
            start_ts,
            end_ts,
            index_filter,
            |entry, _index_data| {
                #[cfg(test)]
                crate::query::test_hooks::record_projection_attempt();
                if let Some(data_len) = Self::project_entry_data_len_inner(
                    segments,
                    cache_context,
                    &entry,
                    &mut hot_block,
                    Some(&mut scratch),
                    &mut last_data_segment_offset,
                )? {
                    result.push((entry.timestamp, data_len));
                }
                Ok(())
            },
        )?;
        Ok(result)
    }

    pub fn read_entry_at_index(&mut self, entry: &IndexEntry) -> Result<(i64, Vec<u8>)> {
        let cache = self.scoped_block_cache();
        self.read_entry_at_index_with_cache(entry, cache.as_deref())
    }

    pub(crate) fn read_entry_at_index_with_cache(
        &mut self,
        entry: &IndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        let re = ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        };
        // `read_at_index` validates the record timestamp against `entry`.
        let (timestamp, data) = self.segments.read_at_index(&re, cache)?;
        Ok((timestamp, data))
    }

    /// Flush all data.
    pub fn flush(&mut self) -> Result<()> {
        if self.runtime_context.read_only {
            return Ok(());
        }
        if self.runtime_context.flush_queue.is_some() {
            let targets = self.take_queued_flush_targets_for_self();
            self.sync_queued_flush_targets(targets)?;
            self.dataset_state.sync()?;
        } else {
            self.flush_dirty_segments()?;
            // Flush queue state files if open
            if let Some(ref inner) = self.queue_inner {
                if let Err(e) = flush_queue_state_files(inner) {
                    log::warn!("[flush] queue state flush failed: {}", e);
                }
            }
        }
        Ok(())
    }

    /// Close all segments.
    pub fn close(&mut self) -> Result<()> {
        if self.close_complete {
            return Ok(());
        }
        self.shared_state.mark_closed();
        self.revoke_dictionaries();
        self.segments.revoke_reader();
        self.time_index.reader().retire()?;
        if !self.runtime_context.read_only {
            self.close_queue()?;
        }
        self.idle_close_segments()?;
        self.dataset_state.close()?;
        if self.identifier != 0 {
            if let Some(cache) = self.runtime_context.block_cache.as_ref() {
                cache.invalidate_scope(self.identifier);
            }
        }
        self.close_complete = true;
        Ok(())
    }

    pub(crate) fn idle_close_segments(&mut self) -> Result<()> {
        self.flush()?;
        self.segments.idle_close_all()?;
        self.time_index.idle_close_all()?;
        Ok(())
    }

    pub(crate) fn idle_close_expired_segments(&mut self, timeout: Duration) -> Result<()> {
        if self.shared_state.is_closed() || self.runtime_context.read_only {
            return Ok(());
        }
        let now = self.shared_state.idle_close_now();
        self.segments.idle_close_expired(now, timeout)?;
        let data_is_clean = !self.segments.open_segments().any(|seg| {
            !seg.read()
                .expect("data segment lock poisoned while checking flush state")
                .is_flushed
        });
        self.time_index
            .idle_close_expired(now, timeout, data_is_clean)?;
        Ok(())
    }

    /// Return the queue directory path.
    pub(crate) fn queue_dir(&self) -> PathBuf {
        queue_dir_for(&self.base_dir)
    }

    /// Open the queue subsystem for this dataset.
    ///
    /// Returns (QueueInner, CondvarPair) for the caller to construct DatasetQueue.
    pub fn open_queue(&mut self) -> Result<(Arc<Mutex<QueueInner>>, QueueCondvarPair)> {
        if self.queue_inner.is_some() {
            return Err(TmslError::QueueAlreadyOpen(format!(
                "queue already open for dataset {}",
                self.id.name
            )));
        }
        let q_dir = self.queue_dir();
        std::fs::create_dir_all(&q_dir)?;

        let inner = Arc::new(Mutex::new(QueueInner::new()));
        let pair = Arc::new(QueueNotifier::new());
        self.queue_inner = Some(Arc::clone(&inner));
        self.queue_notify = Some(Arc::clone(&pair));
        Ok((inner, pair))
    }

    /// Close the queue subsystem.
    ///
    /// Syncs all consumer state files and marks the queue as closed.
    pub fn close_queue(&mut self) -> Result<()> {
        if let Some(inner) = self.queue_inner.as_ref() {
            let mut guard = inner
                .lock()
                .map_err(|_| TmslError::InvalidData("queue inner mutex poisoned".into()))?;
            guard.close()?;
        }
        self.queue_inner = None;
        if let Some(notify) = self.queue_notify.take() {
            let _ = notify.notify_waiters();
        }
        Ok(())
    }

    /// Recover the highest written timestamp from the index bounds already
    /// validated by `TimeIndex::load_existing*` (strict per-segment inspection
    /// plus cross-segment layout validation). Deleted/filler entries still
    /// define the written timestamp; no tail file is rescanned here.
    fn recover_latest_timestamp(time_index: &TimeIndex) -> Option<i64> {
        time_index.latest_materialized_timestamp()
    }

    /// Get the base directory.
    pub fn base_dir(&self) -> &PathBuf {
        &self.base_dir
    }

    /// Get the last used time.
    #[cfg(test)]
    pub fn last_used_at(&self) -> Instant {
        self.shared_state.last_used_at()
    }

    /// Data retention period (same unit as timestamp; 0 = no limit).
    pub fn retention_window(&self) -> u64 {
        self.shared_state.retention_window()
    }

    /// Whether this dataset records journal entries when Store journal is enabled.
    pub fn enable_journal(&self) -> bool {
        self.config.enable_journal
    }

    /// Latest successfully written timestamp, or `Some(i64::MIN)` when empty.
    ///
    /// Recovered from index segments on `open`, then maintained in memory.
    /// Used by `read_latest()` and retention threshold calculation.
    pub fn latest_written_timestamp(&self) -> Option<i64> {
        Some(self.committed_timestamp.load())
    }

    fn materialized_latest(&self) -> Result<Option<i64>> {
        let timestamp = self.committed_timestamp.load();
        if timestamp != i64::MIN {
            return Ok(Some(timestamp));
        }
        materialized_latest(timestamp, &self.time_index.reader())
    }

    /// Current wall-clock timestamp mapped into dataset timestamp units.
    fn wall_clock_timestamp(&self) -> Result<i64> {
        self.shared_state.wall_clock_timestamp()
    }

    /// Clamp an inclusive query range to the data retention window.
    /// Returns (effective_start, effective_end). When retention is disabled
    /// (or legacy mode has no latest write), returns the original range.
    #[cfg(test)]
    fn clamp_query_range(&self, start_ts: i64, end_ts: i64) -> Result<(i64, i64)> {
        match self.retention_threshold()? {
            Some(threshold) => Ok((start_ts.max(threshold), end_ts)),
            None => Ok((start_ts, end_ts)),
        }
    }

    /// Compute retention expiration threshold, if retention is enabled.
    fn retention_threshold(&self) -> Result<Option<i64>> {
        self.shared_state.retention_threshold()
    }

    #[cfg(test)]
    fn is_timestamp_expired(&self, timestamp: i64) -> Result<bool> {
        self.shared_state.is_expired(timestamp)
    }

    /// Reject timestamps below the effective retention threshold.
    fn ensure_not_expired(&self, timestamp: i64) -> Result<()> {
        if let Some(threshold) = self.shared_state.retention_threshold()? {
            if timestamp < threshold {
                return Err(TmslError::Expired(format!(
                    "timestamp {} is older than retention threshold {}",
                    timestamp, threshold
                )));
            }
        }
        Ok(())
    }

    /// Reclaim expired data & index segments whose entries fall entirely before the
    /// retention threshold. Idle-closes segments first so they enter closed registries.
    /// Returns the total number of segment files deleted.
    pub fn reclaim_expired_segments(&mut self) -> Result<usize> {
        let Some(threshold) = self.retention_threshold()? else {
            return Ok(0);
        };
        if self.config.timestamp_units_per_seconds == 0 && self.materialized_latest()?.is_none() {
            return Ok(0);
        }
        if self.config.timestamp_units_per_seconds != 0 {
            // Floor durability precedes physical reclaim: rollback, restart or a
            // failed reclaim must never lower the effective floor.
            self.dataset_state.advance_retention_floor(threshold)?;
        }
        // Close all open segments so they become Closed entries in the registries.
        self.idle_close_segments()?;

        // Reclaim index segments (read-only mmap per segment, released immediately)
        let idx_reclaimed = self
            .time_index
            .reclaim_expired_segments(threshold, self.config.index_segment_size)?;

        // Reclaim data segments using cached max_timestamp in Closed registry entries.
        let data_reclaimed_stats = self.segments.reclaim_expired_segments(threshold)?;
        let archived_until = self.dataset_state.archived_until_offset();
        for stats in &data_reclaimed_stats {
            if stats.file_offset < archived_until {
                self.dataset_state.subtract_data_segment(*stats)?;
            }
        }

        self.refresh_archived_index_timestamp_range()?;

        Ok(idx_reclaimed + data_reclaimed_stats.len())
    }

    /// Get detailed info and state of this dataset.
    ///
    /// Returns `DataSetInspectResult` containing immutable config (`DataSetInfo`)
    /// and mutable state (`DataSetState`).
    pub fn inspect(&self) -> Result<DataSetInspectResult> {
        let info = DataSetInfo {
            name: self.id.name.clone(),
            dataset_type: self.id.dataset_type.clone(),
            base_dir: self.base_dir.to_string_lossy().to_string(),
            identifier: self.identifier,
            data_segment_size: self.config.data_segment_size,
            index_segment_size: self.config.index_segment_size,
            initial_data_segment_size: self.config.initial_data_segment_size,
            initial_index_segment_size: self.config.initial_index_segment_size,
            compress_type: self.config.compress_type,
            compress_level: self.config.compress_level,
            index_continuous: self.config.index_continuous,
            retention_window: self.retention_window(),
            timestamp_units_per_seconds: self.config.timestamp_units_per_seconds,
            enable_journal: self.config.enable_journal,
            create_time: self.config.create_time,
            index_data_size: self.config.index_data_size,
        };

        let archived = self.dataset_state.snapshot();
        let active_tail = self.segments.active_tail_stats();
        let total_record_count =
            archived.total_record_count + active_tail.map(|stats| stats.record_count).unwrap_or(0);
        let total_data_size =
            archived.total_data_size + active_tail.map(|stats| stats.data_size).unwrap_or(0);
        let total_uncompressed_size = archived.total_uncompressed_size
            + active_tail
                .map(|stats| stats.total_uncompressed_size)
                .unwrap_or(0);
        let total_invalid_record_count = archived.total_invalid_record_count
            + active_tail
                .map(|stats| stats.invalid_record_count)
                .unwrap_or(0);

        let (min_timestamp, max_timestamp) = self.inspect_timestamp_range();

        // Aggregate index state
        let open_idx = self.time_index.open_len() as u32;
        let pending_entries = 0;
        let base_timestamp = self.time_index.reader().base_timestamp()?;

        // Queue state
        let has_queue = self.queue_inner.is_some();
        let queue_consumer_groups = if has_queue {
            self.queue_inner
                .as_ref()
                .and_then(|inner| inner.lock().ok())
                .map(|guard| guard.consumers().len() as u32)
                .unwrap_or(0)
        } else {
            0
        };

        let persisted_floor = self.dataset_state.snapshot().retention_floor;
        let state = DataSetState {
            latest_written_timestamp: self
                .latest_written_timestamp()
                .filter(|&timestamp| timestamp != i64::MIN || max_timestamp.is_some()),
            retention_floor: (persisted_floor != TIMESTAMP_MIN_SENTINEL).then_some(persisted_floor),
            open_data_segments: self.segments.open_len() as u32,
            data_segments: self.segments.total_len() as u32,
            total_record_count,
            total_data_size,
            total_uncompressed_size,
            total_invalid_record_count,
            min_timestamp,
            max_timestamp,
            open_index_segments: open_idx,
            index_segments: self.time_index.total_len() as u32,
            pending_index_entries: pending_entries,
            base_timestamp,
            read_only: self.runtime_context.read_only,
            has_block_cache: self.runtime_context.block_cache.is_some(),
            has_journal: self.runtime_context.journal.is_some(),
            has_queue,
            queue_consumer_groups,
        };

        Ok(DataSetInspectResult { info, state })
    }
}

/// Immutable dataset configuration info.
///
/// These values are set at dataset creation and never change.
#[derive(Debug, Clone)]
pub struct DataSetInfo {
    /// Dataset name
    pub name: String,
    /// Dataset type
    pub dataset_type: String,
    /// Dataset directory path
    pub base_dir: String,
    /// Store-assigned numeric dataset identifier (0 when not Store-managed)
    pub identifier: u64,
    /// Data segment file size limit (bytes)
    pub data_segment_size: u64,
    /// Index segment file size limit (bytes)
    pub index_segment_size: u64,
    /// Initial data segment file size (bytes, grows up to data_segment_size)
    pub initial_data_segment_size: u64,
    /// Initial index segment file size (bytes, grows up to index_segment_size)
    pub initial_index_segment_size: u64,
    /// Compression algorithm type (0=zstd, 1=deflate)
    pub compress_type: u8,
    /// Compression level (0-9)
    pub compress_level: u8,
    /// Index mode: 0=sparse, 1=continuous
    pub index_continuous: u8,
    /// Data retention window (same unit as timestamp, 0=no limit)
    pub retention_window: u64,
    /// Dataset timestamp units per Unix second (0=legacy retention, immutable)
    pub timestamp_units_per_seconds: u64,
    /// Whether this dataset records journal entries when Store journal is enabled.
    pub enable_journal: bool,
    /// Dataset creation time (Unix milliseconds)
    pub create_time: i64,
    /// Immutable per-entry custom index bytes.
    pub index_data_size: u32,
}

/// Mutable dataset state info.
///
/// These values reflect the current runtime state of the dataset.
#[derive(Debug, Clone)]
pub struct DataSetState {
    /// Highest written timestamp (not latest valid record, deletion doesn't roll back)
    pub latest_written_timestamp: Option<i64>,
    /// Persisted wall-clock retention floor; None = never advanced
    pub retention_floor: Option<i64>,
    /// Number of currently open data segments
    pub open_data_segments: u32,
    /// Total number of data segments
    pub data_segments: u32,
    /// Total record count across all data segments (includes deleted and expired)
    pub total_record_count: u64,
    /// Total used space across all data segments (bytes, excluding header)
    pub total_data_size: u64,
    /// Total uncompressed size across all data segments (bytes)
    pub total_uncompressed_size: u64,
    /// Total invalid record count across all data segments (deleted/expired/overwritten)
    pub total_invalid_record_count: u64,
    /// Global minimum timestamp from the index-visible range
    pub min_timestamp: Option<i64>,
    /// Global maximum timestamp from the index-visible range
    pub max_timestamp: Option<i64>,
    /// Number of currently open index segments
    pub open_index_segments: u32,
    /// Total number of index segments
    pub index_segments: u32,
    /// Number of index entries pending materialization into index segments.
    ///
    /// TimeIndex appends entries directly to mmap-backed index segments, so this
    /// is currently always 0 and is kept for inspect ABI compatibility.
    pub pending_index_entries: u32,
    /// Index base timestamp (first entry's timestamp), None if no data
    pub base_timestamp: Option<i64>,
    /// Whether the dataset is in read-only mode
    pub read_only: bool,
    /// Whether BlockCache is enabled
    pub has_block_cache: bool,
    /// Whether Journal is enabled
    pub has_journal: bool,
    /// Whether the dataset has an associated Queue
    pub has_queue: bool,
    /// Number of queue consumer groups (only meaningful when has_queue=true)
    pub queue_consumer_groups: u32,
}

/// Result of `DataSet::inspect()`.
#[derive(Debug, Clone)]
pub struct DataSetInspectResult {
    /// Immutable configuration info
    pub info: DataSetInfo,
    /// Mutable current state
    pub state: DataSetState,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join("timslite_dataset_test");
        let dir = d.join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn numeric_index_files(dir: &std::path::Path) -> Vec<i64> {
        let mut starts: Vec<i64> = std::fs::read_dir(dir.join("index"))
            .unwrap()
            .filter_map(|entry| {
                let path = entry.unwrap().path();
                path.file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.parse::<i64>().ok())
            })
            .collect();
        starts.sort_unstable();
        starts
    }

    fn make_cache_dataset(name: &str) -> DataSetInner {
        let dir = temp_dir(name);
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap()
    }

    #[test]
    fn point_read_does_not_wait_for_dataset_inner() {
        let dataset = DataSet::new(make_cache_dataset("point_read_without_inner"));
        dataset.write(42, b"history").unwrap();
        let guard = dataset.lock_inner().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let reader = dataset.clone();
        let worker = std::thread::spawn(move || send.send(reader.read(42)).unwrap());

        let observed = receive.recv_timeout(Duration::from_secs(2));
        drop(guard);
        worker.join().unwrap();
        assert_eq!(observed.unwrap().unwrap(), Some((42, b"history".to_vec())));
    }

    #[test]
    fn point_read_uses_selected_entry_after_replacement_or_delete() {
        let dataset = DataSet::new(make_cache_dataset("point_read_relocates"));
        dataset.write(42, b"before").unwrap();
        dataset.write(43, b"tail").unwrap();

        let writer = dataset.clone();
        AFTER_POINT_INDEX_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || writer.write(42, b"after").unwrap()));
        });
        assert_eq!(dataset.read(42).unwrap(), Some((42, b"before".to_vec())));
        assert_eq!(dataset.read(42).unwrap(), Some((42, b"after".to_vec())));

        let writer = dataset.clone();
        AFTER_POINT_INDEX_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || writer.delete(42).unwrap()));
        });
        assert_eq!(dataset.read(42).unwrap(), Some((42, b"after".to_vec())));
        assert_eq!(dataset.read(42).unwrap(), None);
    }

    #[test]
    fn point_read_captures_index_data_and_filter_before_in_place_update() {
        let (dataset, filter) = make_index_data_dataset("point_read_selected_metadata");
        let old = 10u32.to_le_bytes();
        let new = 20u32.to_le_bytes();
        let writer = dataset.clone();
        AFTER_POINT_INDEX_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                writer.write_with_index_data(103, b"new!", &new).unwrap();
            }));
        });
        assert_eq!(
            dataset.read_with_index_data(103).unwrap(),
            Some((103, b"new!".to_vec(), old.to_vec()))
        );

        let (dataset, _) = make_index_data_dataset("point_read_selected_filter");
        let writer = dataset.clone();
        AFTER_POINT_INDEX_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                writer.write_with_index_data(103, b"next", &new).unwrap();
            }));
        });
        assert_eq!(
            dataset.read_with_index_filter(103, &filter).unwrap(),
            Some((103, b"next".to_vec()))
        );
        assert_eq!(dataset.read_with_index_filter(103, &filter).unwrap(), None);
    }

    #[test]
    fn point_read_preserves_file_io_error_on_concurrent_index_delete() {
        let dataset = DataSet::new(make_cache_dataset("point_read_file_error"));
        dataset.write(42, b"before").unwrap();
        let file = dataset.base_dir().join("data/00000000000000000000");
        let writer = dataset.clone();
        AFTER_POINT_INDEX_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                writer.delete(42).unwrap();
                writer
                    .lock_inner()
                    .unwrap()
                    .segments
                    .idle_close_all()
                    .unwrap();
                std::fs::remove_file(file).unwrap();
            }));
        });
        assert!(matches!(
            dataset.read(42),
            Err(TmslError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
        ));
    }

    #[test]
    fn terminal_close_revokes_both_directories() {
        let dataset = DataSet::new(make_cache_dataset("terminal_close_revokes_readers"));
        dataset.write(42, b"history").unwrap();
        let index = dataset.index_reader.pin_entry(42).unwrap().unwrap();
        let entry = ReadIndexEntry {
            timestamp: 42,
            block_offset: index.entry.block_offset,
            in_block_offset: index.entry.in_block_offset,
        };
        let opened = dataset
            .data_reader
            .open_read_segment(entry.block_offset)
            .unwrap();
        dataset.close().unwrap();
        assert!(dataset.index_reader.pin_entry(42).is_err());
        assert!(index.reader.lock_checked_entry(42).is_err());
        assert!(dataset
            .data_reader
            .open_read_segment(entry.block_offset)
            .is_err());
        assert!(opened.lock_read().is_err());
        assert!(dataset.read(42).is_err());
        assert_eq!(dataset.latest_written_timestamp(), Some(42));
        dataset.close().unwrap();
    }

    #[test]
    fn terminal_close_failure_keeps_handles_revoked_until_cleanup_retry() {
        #[derive(Default)]
        struct ClosedCount(std::sync::atomic::AtomicUsize);

        impl DataSetLifecycleSink for ClosedCount {
            fn dataset_closed(&self, _key: &DataSetKey) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let dataset = DataSet::new(make_cache_dataset("terminal_close_failure_retry"));
        let count = Arc::new(ClosedCount::default());
        dataset
            .set_runtime_context(DataSetRuntimeContext::default().with_lifecycle(count.clone()))
            .unwrap();
        dataset.write(42, b"history").unwrap();
        crate::segment::data::test_hooks::arm_idle_close_failure();
        assert!(dataset.close().is_err());
        assert!(dataset.read(42).is_err());
        assert!(dataset.write(43, b"closed").is_err());
        assert_eq!(count.0.load(Ordering::Relaxed), 0);

        dataset.close().unwrap();
        dataset.close().unwrap();
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn forward_pipeline_overlaps_payload_and_orders_index_before_latest() {
        let dataset = DataSet::new(make_cache_dataset("forward_pipeline_overlap"));
        dataset.write(90, b"previous").unwrap();
        let (index_visible, visible) = std::sync::mpsc::channel();
        let (commit, allow_commit) = std::sync::mpsc::channel();
        let a = dataset.clone();
        let first = std::thread::spawn(move || {
            AFTER_FORWARD_INDEX_WRITE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    index_visible.send(()).unwrap();
                    allow_commit.recv().unwrap();
                }));
            });
            a.write(100, b"first")
        });
        visible.recv_timeout(Duration::from_secs(2)).unwrap();

        let (data_prepared, prepared) = std::sync::mpsc::channel();
        let b = dataset.clone();
        let second = std::thread::spawn(move || {
            AFTER_FORWARD_PREPARE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || data_prepared.send(()).unwrap()));
            });
            b.write_next_queue_record(b"second")
        });
        let overlapped = prepared.recv_timeout(Duration::from_secs(2));
        let (observed, state) = std::sync::mpsc::channel();
        let reader = dataset.clone();
        let read = std::thread::spawn(move || {
            observed
                .send((
                    reader.latest_written_timestamp(),
                    reader.read(100),
                    reader.read(101),
                ))
                .unwrap();
        });
        let state = state.recv_timeout(Duration::from_secs(2));
        commit.send(()).unwrap();
        first.join().unwrap().unwrap();
        assert_eq!(second.join().unwrap().unwrap(), 101);
        read.join().unwrap();

        overlapped.unwrap();
        let (latest, first_record, second_record) = state.unwrap();
        assert_eq!(latest, Some(90));
        assert_eq!(first_record.unwrap(), Some((100, b"first".to_vec())));
        assert_eq!(second_record.unwrap(), None);
        assert_eq!(
            dataset.read_latest().unwrap(),
            Some((101, b"second".to_vec()))
        );
    }

    #[test]
    fn forward_pipeline_skips_safe_prepublication_failure_in_both_index_modes() {
        for (name, continuous) in [("forward_sparse_hole", 0), ("forward_continuous_hole", 1)] {
            let (_, _, inner) = create_with_index_layout(name, 0, continuous, 4096, 0);
            let dataset = DataSet::new(inner);
            dataset.write(10, b"previous").unwrap();
            assert!(dataset
                .mutate_record_with(
                    RecordMutation::Write,
                    WriteTimestamp::Exact(11),
                    b"orphan",
                    None,
                    |_, _, _| Err(TmslError::InvalidData(
                        "injected prepublication failure".into()
                    )),
                )
                .is_err());
            assert_eq!(dataset.latest_written_timestamp(), Some(10));
            assert_eq!(dataset.read(11).unwrap(), None);
            assert_eq!(dataset.write_next_queue_record(b"after hole").unwrap(), 12);
            assert_eq!(dataset.read(11).unwrap(), None);
            assert_eq!(
                dataset.read_latest().unwrap(),
                Some((12, b"after hole".to_vec()))
            );
        }
    }

    #[test]
    fn index_publication_failure_does_not_fence_later_mutations() {
        let (_, _, inner) = create_with_index_layout("forward_failure_recovery", 0, 1, 4096, 0);
        let dataset = DataSet::new(inner);
        assert!(dataset
            .mutate_record_with(
                RecordMutation::Write,
                WriteTimestamp::Exact(10),
                b"orphan",
                None,
                |writer, previous, pending| writer.publish(
                    previous,
                    IndexEntry::new(pending.entry.timestamp, BLOCK_OFFSET_FILLER, 0),
                    None,
                    None
                ),
            )
            .is_err());
        assert_eq!(dataset.latest_written_timestamp(), Some(i64::MIN));
        assert_eq!(dataset.read(10).unwrap(), None);
        dataset.write(11, b"forward").unwrap();
        assert_eq!(
            dataset.read_latest().unwrap(),
            Some((11, b"forward".to_vec()))
        );
        dataset.delete(11).unwrap();
        assert_eq!(dataset.read(11).unwrap(), None);
    }

    #[test]
    fn sparse_open_recovery_uses_validated_index_bounds() {
        let dir = temp_dir("sparse_recovery_validated_bounds_index");
        let mut index = TimeIndex::new(&dir, 4096, 4096, false, 0).unwrap();
        index.add_entry(100, 1_000, 0).unwrap();
        index.add_entry(500, 5_000, 0).unwrap();
        index.sync_all().unwrap();
        index.idle_close_all().unwrap();
        let path = index
            .closed_index_segment_metas()
            .next()
            .expect("closed segment")
            .path;
        assert_eq!(DataSetInner::recover_latest_timestamp(&index), Some(500));
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            DataSetInner::recover_latest_timestamp(&index),
            Some(500),
            "recovery must use validated metadata bounds instead of rescanning the tail file"
        );
    }

    #[test]
    fn public_sparse_dataset_multisegment_forward_write_and_append_skip_latest_max_scan() {
        let dir = unique_temp_dir("timslite_sparse_forward_multisegment_");
        let mut store = unique_store(&dir);
        let config = crate::config::DataSetConfigBuilder::from_store(store.config())
            .data_segment_size(64 * 1024 * 1024)
            .index_segment_size(256)
            .initial_data_segment_size(64 * 1024)
            .initial_index_segment_size(256)
            .compress_level(6)
            .index_continuous(0)
            .retention_window(0)
            .index_reserved_size(0);
        let dataset = store
            .create_dataset_with_config("forward", "sparse", Some(config))
            .unwrap();

        crate::index::test_hooks::reset_latest_max_scans();
        crate::index::test_hooks::reset_latest_max_snapshots();
        for timestamp in 100..=108 {
            dataset.write(timestamp, b"payload").unwrap();
        }
        assert!(
            dataset.lock_inner().unwrap().time_index.total_len() >= 2,
            "forward writes must rotate into multiple sparse index segments"
        );
        dataset.append(109, b"appended").unwrap();
        dataset.append(110, b"appended").unwrap();
        assert_eq!(
            crate::index::test_hooks::latest_max_scans(),
            0,
            "serialized Dataset sparse forward write/append must not scan global max"
        );
        assert_eq!(crate::index::test_hooks::latest_max_snapshots(), 0);
        assert!(
            dataset.lock_inner().unwrap().time_index.total_len() >= 2,
            "append must stay multi-segment"
        );
        assert_eq!(dataset.latest_written_timestamp(), Some(110));
        assert_eq!(
            dataset.read_latest().unwrap(),
            Some((110, b"appended".to_vec()))
        );
        store.close().unwrap();
    }

    #[test]
    fn public_sparse_dataset_reopen_delete_and_min_preserve_committed_watermark() {
        let dir = unique_temp_dir("timslite_sparse_recovery_bounds_");
        let mut store = unique_store(&dir);
        let dataset = store
            .create_dataset("recover", "sparse", 64 * 1024 * 1024, 64 * 1024, 6, 0, 0)
            .unwrap();
        dataset.write(100, b"hundred").unwrap();
        dataset.write(200, b"two-hundred").unwrap();
        dataset.delete(200).unwrap();
        dataset.flush().unwrap();
        drop(dataset);
        store.close().unwrap();

        let mut store = unique_store(&dir);
        let dataset = store.open_dataset("recover", "sparse").unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(200));
        assert_eq!(dataset.read_latest().unwrap(), None);
        assert_eq!(dataset.read(100).unwrap(), Some((100, b"hundred".to_vec())));

        crate::index::test_hooks::reset_latest_max_scans();
        crate::index::test_hooks::reset_latest_max_snapshots();
        dataset.write(300, b"three-hundred").unwrap();
        assert_eq!(crate::index::test_hooks::latest_max_scans(), 0);
        assert_eq!(crate::index::test_hooks::latest_max_snapshots(), 0);
        dataset.flush().unwrap();
        drop(dataset);
        store.close().unwrap();

        let min_dir = unique_temp_dir("timslite_sparse_min_recovery_");
        let mut store = unique_store(&min_dir);
        let dataset = store
            .create_dataset("minimum", "sparse", 64 * 1024 * 1024, 64 * 1024, 6, 0, 0)
            .unwrap();
        dataset.write(i64::MIN, b"minimum").unwrap();
        dataset.flush().unwrap();
        drop(dataset);
        store.close().unwrap();

        let mut store = unique_store(&min_dir);
        let dataset = store.open_dataset("minimum", "sparse").unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(i64::MIN));
        assert_eq!(
            dataset.read_latest().unwrap(),
            Some((i64::MIN, b"minimum".to_vec()))
        );
        dataset.delete(i64::MIN).unwrap();
        dataset.flush().unwrap();
        drop(dataset);
        store.close().unwrap();

        let mut store = unique_store(&min_dir);
        let dataset = store.open_dataset("minimum", "sparse").unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(i64::MIN));
        assert_eq!(dataset.read_latest().unwrap(), None);
        assert!(dataset.append(i64::MIN, b"appended").is_err());
        dataset.write(i64::MIN + 1, b"next").unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(i64::MIN + 1));
        store.close().unwrap();
    }

    #[test]
    fn retained_sparse_dataset_owner_rejects_timestamp_below_foreign_materialized_max() {
        for refresh_read in [false, true] {
            let dir = unique_temp_dir("timslite_sparse_orphan_owner_");
            let mut store = unique_store(&dir);
            let dataset = store
                .create_dataset("owner", "sparse", 64 * 1024 * 1024, 64 * 1024, 6, 0, 0)
                .unwrap();
            dataset.write(100, b"hundred").unwrap();
            dataset.flush().unwrap();
            drop(dataset);
            store.close().unwrap();

            let mut store = unique_store(&dir);
            let retained = store.open_dataset("owner", "sparse").unwrap();
            // Drop the Store while the retained writable handle stays usable.
            drop(store);
            assert_eq!(retained.latest_written_timestamp(), Some(100));

            let mut other_store = unique_store(&dir);
            let other = other_store.open_dataset("owner", "sparse").unwrap();
            other.write(200, b"two-hundred").unwrap();
            other.flush().unwrap();
            drop(other);
            other_store.close().unwrap();

            if refresh_read {
                assert_eq!(
                    retained.read(200).unwrap(),
                    Some((200, b"two-hundred".to_vec()))
                );
                // The read cold-opens the Closed segment with wrote_count 2
                // while the retained committed watermark stays at 100.
                assert_eq!(retained.latest_written_timestamp(), Some(100));
            } else {
                assert_eq!(retained.latest_written_timestamp(), Some(100));
            }

            let err = retained.write(150, b"stale").unwrap_err();
            assert!(
                format!("{err}").contains("greater than latest 200"),
                "refresh_read={refresh_read}, err: {err}"
            );
            assert_eq!(retained.read(150).unwrap(), None);
            drop(retained);

            let mut reopen = unique_store(&dir);
            let owner = reopen.open_dataset("owner", "sparse").unwrap();
            assert_eq!(owner.latest_written_timestamp(), Some(200));
            assert_eq!(owner.read(100).unwrap(), Some((100, b"hundred".to_vec())));
            assert_eq!(
                owner.read(200).unwrap(),
                Some((200, b"two-hundred".to_vec()))
            );
            assert_eq!(owner.read(150).unwrap(), None);
            reopen.close().unwrap();
        }
    }

    #[test]
    fn historical_queries_do_not_wait_for_either_writer() {
        let dataset = DataSet::new(make_cache_dataset("detached_historical_queries"));
        dataset.write(-1, b"first").unwrap();
        dataset.write(2, b"last").unwrap();
        let data = dataset.lock_inner().unwrap();
        let index = dataset.lock_index_writer().unwrap();
        let (completed, result) = std::sync::mpsc::channel();
        let reader = dataset.clone();
        let worker = std::thread::spawn(move || {
            let results = (|| -> Result<_> {
                Ok((
                    reader.query(-1, 2)?,
                    reader.query_length(-1, 2)?,
                    reader.query_exist(-1, 2)?,
                    reader.count(-1, 2)?,
                    reader.query_iter(-1, 2)?.reverse().skip(1).collect_all()?,
                ))
            })();
            let _ = completed.send(results);
        });
        let observed = result.recv_timeout(Duration::from_secs(2));
        drop(index);
        drop(data);
        worker.join().unwrap();
        let (records, lengths, bitmap, count, skipped) = observed.unwrap().unwrap();
        assert_eq!(records, [(-1, b"first".to_vec()), (2, b"last".to_vec())]);
        assert_eq!(lengths, [(-1, 5), (2, 4)]);
        assert_eq!(bitmap, [0b1001]);
        assert_eq!(count, 2);
        assert_eq!(skipped, [(-1, b"first".to_vec())]);
    }

    #[test]
    fn range_projection_uses_selected_entry_after_slot_moves_or_is_replaced() {
        let dataset = DataSet::new(make_cache_dataset("range_projection_stale_slots"));
        dataset.write(10, b"first").unwrap();
        dataset.write(30, b"old").unwrap();
        dataset.write(40, b"tail").unwrap();
        let batch = dataset
            .index_reader
            .next_entry_batch_at_or_after(10, 30, None, IndexCursorSpec::visible(), 2)
            .unwrap();
        assert_eq!(batch.len(), 2);
        dataset.write(20, b"inserted").unwrap();

        let mut hot = HotBlockCache::new();
        let mut last = None;
        assert_eq!(
            dataset
                .read_iter_record(&batch[1].entry, &mut hot, &mut last)
                .unwrap(),
            Some((30, b"old".to_vec()))
        );
        dataset.write(30, b"replacement").unwrap();
        assert_eq!(
            dataset
                .read_iter_record(&batch[1].entry, &mut hot, &mut last)
                .unwrap(),
            Some((30, b"old".to_vec()))
        );
        dataset.idle_close_segments().unwrap();
        assert!(matches!(
            dataset.read_iter_record(&batch[0].entry, &mut hot, &mut last),
            Err(TmslError::MmapError(_))
        ));
    }

    #[test]
    fn filtered_range_projection_does_not_reopen_index_after_selection() {
        let (dataset, filter) = make_index_data_dataset("range_projection_selected_filter");
        let batch = dataset
            .index_reader
            .next_entry_batch_at_or_after(103, 103, None, IndexCursorSpec::filtered(&filter), 1)
            .unwrap();
        dataset
            .write_with_index_data(103, b"updated!", &20u32.to_le_bytes())
            .unwrap();
        let mut hot = HotBlockCache::new();
        let mut last = None;
        assert_eq!(
            dataset
                .read_iter_record(&batch[0].entry, &mut hot, &mut last)
                .unwrap(),
            Some((103, b"updated!".to_vec()))
        );
        dataset
            .lock_inner()
            .unwrap()
            .time_index
            .idle_close_all()
            .unwrap();
        assert_eq!(
            dataset
                .read_iter_length(&batch[0].entry, &mut hot, &mut last)
                .unwrap(),
            Some((103, 8))
        );
        assert_eq!(dataset.lock_inner().unwrap().time_index.open_len(), 0);
    }

    #[test]
    fn reclaim_between_index_lookup_and_data_pin_propagates_storage_error() {
        let dir = temp_dir("retention_during_detached_read");
        let key = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let dataset = DataSet::new(
            DataSetInner::create(key, dir.clone(), 188, 4096, 0, 0, 188, 4096, 15, 0).unwrap(),
        );
        dataset.write(10, &[0xAA; 32]).unwrap();
        dataset.write(20, &[0xBB; 32]).unwrap();
        let cursor = dataset.query_iter(10, 30).unwrap();

        let writer = dataset.clone();
        AFTER_POINT_INDEX_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                writer.write(30, &[0xCC; 32]).unwrap();
                assert_eq!(writer.reclaim_expired_segments().unwrap(), 1);
            }));
        });
        assert_eq!(dataset.read(10).unwrap(), None);
        assert!(!dir.join("data/00000000000000000000").exists());
        let err = cursor.collect_all().unwrap_err();
        assert!(
            matches!(err, TmslError::NotFound(ref msg) if msg.contains("no segment")),
            "err: {err}"
        );
    }

    fn assert_batch_scan_clamps_once(name: &str, length_scan: bool) {
        let dir = unique_temp_dir(name);
        let mut store = unique_store(&dir);
        let ds = store
            .create_dataset("batch", "data", 4096, 1024 * 1024, 6, 0, 300)
            .unwrap();
        let payload = vec![0x5Au8; 64];
        for ts in 0..=257 {
            ds.write(ts, &payload).unwrap();
        }
        assert!(ds.inspect().unwrap().state.data_segments >= 2);

        let writer = ds.clone();
        crate::segment::data::test_hooks::arm_read_at_index_hook(move || {
            writer.write(5000, &[0xEE; 64]).unwrap();
        });
        if length_scan {
            let result = ds.query_length(0, 257).unwrap();
            assert_eq!(result.len(), 258);
            assert_eq!(result.last(), Some(&(257, 64)));
        } else {
            let result = ds.query(0, 257).unwrap();
            assert_eq!(result.len(), 258);
            assert_eq!(result.last(), Some(&(257, payload)));
        }
        crate::segment::data::test_hooks::clear_read_at_index_hook();
    }

    #[test]
    fn query_and_query_length_clamp_retention_once_for_more_than_one_batch() {
        assert_batch_scan_clamps_once("timslite_batch_clamp_records_", false);
        assert_batch_scan_clamps_once("timslite_batch_clamp_lengths_", true);
    }

    #[test]
    fn close_during_forward_handoff_allows_admitted_writes_to_finish() {
        for (name, published) in [
            ("close_prepared_forward", false),
            ("close_published_forward", true),
        ] {
            let (key, dir, inner) = create_with_index_layout(name, 0, 0, 4096, 0);
            let dataset = DataSet::new(inner);
            dataset.write(10, b"previous").unwrap();
            let (paused, at_boundary) = std::sync::mpsc::channel();
            let (resume, proceed) = std::sync::mpsc::channel();
            let writer = dataset.clone();
            let write = std::thread::spawn(move || {
                let hook = if published {
                    &AFTER_FORWARD_INDEX_WRITE
                } else {
                    &AFTER_FORWARD_PREPARE
                };
                hook.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        paused.send(()).unwrap();
                        proceed.recv().unwrap();
                    }))
                });
                writer.write(11, b"pending")
            });
            at_boundary.recv_timeout(Duration::from_secs(2)).unwrap();
            let (closing, marked) = std::sync::mpsc::channel();
            let closer = dataset.clone();
            let close = std::thread::spawn(move || {
                AFTER_CLOSE_MARK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || closing.send(()).unwrap()))
                });
                closer.close()
            });
            marked.recv_timeout(Duration::from_secs(2)).unwrap();
            let read_on_closed = dataset.read(11);
            resume.send(()).unwrap();
            write.join().unwrap().unwrap();
            close.join().unwrap().unwrap();
            assert!(read_on_closed.is_err());
            assert!(dataset.write(12, b"closed").is_err());

            let latest = Some(11);
            assert_eq!(dataset.latest_written_timestamp(), latest);
            let reopened = DataSet::open(key, dir).unwrap();
            assert_eq!(reopened.latest_written_timestamp(), latest);
            assert_eq!(reopened.read(11).unwrap(), Some((11, b"pending".to_vec())));
            reopened.close().unwrap();
        }
    }

    #[test]
    fn retry_below_an_orphan_does_not_rewind_queue_allocation() {
        let dataset = DataSet::new(make_cache_dataset("queue_keeps_prepared_high_watermark"));
        dataset.write(10, b"past").unwrap();
        dataset
            .mutate_record_with(
                RecordMutation::Write,
                WriteTimestamp::Exact(20),
                b"orphan",
                None,
                |_, _, _| {
                    Err(TmslError::InvalidData(
                        "injected prepublication failure".into(),
                    ))
                },
            )
            .unwrap_err();
        dataset.append(15, b"retry").unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(15));
        assert_eq!(dataset.write_next_queue_record(b"next").unwrap(), 21);
        assert_eq!(dataset.read(20).unwrap(), None);
    }

    #[test]
    fn enqueue_queue_state_flush_does_not_wait_for_dataset_inner() {
        let dataset = DataSet::new(make_cache_dataset("queue_flush_without_inner"));
        let queue = DataSetRuntimeContext::new_flush_queue();
        dataset
            .set_runtime_context(DataSetRuntimeContext::new(None, None, Some(queue.clone())))
            .unwrap();
        let guard = dataset.lock_inner().unwrap();
        let key = guard.id.clone();
        let (started, ready) = std::sync::mpsc::sync_channel(0);
        let (send, received) = std::sync::mpsc::channel();
        let producer = dataset.clone();
        let worker = std::thread::spawn(move || {
            started.send(()).unwrap();
            send.send(producer.enqueue_queue_state_flush("consumer"))
                .unwrap();
        });
        ready.recv().unwrap();
        let observed = received.recv_timeout(Duration::from_secs(2));
        drop(guard);
        worker.join().unwrap();
        observed.unwrap().unwrap();
        assert_eq!(
            queue.lock().unwrap().pop_front(),
            Some(DataSetFlushTarget {
                dataset: key,
                segment: SegmentFlushTarget::QueueState {
                    group_name: "consumer".into(),
                },
            })
        );
    }

    #[test]
    fn last_used_at_and_retention_window_do_not_wait_for_dataset_inner() {
        let dir = temp_dir("shared_state_getters_without_inner");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let inner = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            123,
            0,
        )
        .unwrap();
        let dataset = DataSet::new(inner);
        let guard = dataset.lock_inner().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let reader = dataset.clone();
        let worker = std::thread::spawn(move || {
            ready_tx.send(()).unwrap();
            result_tx
                .send((reader.last_used_at(), reader.retention_window()))
                .unwrap();
        });
        ready_rx.recv().unwrap();
        let observed = result_rx.recv_timeout(std::time::Duration::from_secs(2));
        drop(guard);
        worker.join().unwrap();
        let (last_used, retention_window) =
            observed.expect("shared state getters must not wait for the legacy dataset mutex");
        assert_eq!(retention_window, 123);
        assert!(last_used <= Instant::now());
    }

    #[test]
    fn closed_read_rejects_without_waiting_for_dataset_inner() {
        let dataset = DataSet::new(make_cache_dataset("closed_read_without_inner"));
        dataset.write(1, b"value").unwrap();
        dataset.close().unwrap();
        let stale = mark_dataset_stale(&dataset);
        let guard = dataset.lock_inner().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let reader = dataset.clone();
        let worker = std::thread::spawn(move || {
            ready_tx.send(()).unwrap();
            result_tx.send(reader.read(1)).unwrap();
        });
        ready_rx.recv().unwrap();
        let observed = result_rx.recv_timeout(std::time::Duration::from_secs(2));
        drop(guard);
        worker.join().unwrap();
        let err = observed
            .expect("closed read must reject without waiting for the legacy dataset mutex")
            .unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert!(err.to_string().contains("is closed"), "err: {err}");
        assert_eq!(
            dataset.last_used_at(),
            stale,
            "closed handled read must not refresh activity"
        );
    }

    #[test]
    fn shared_state_uses_injected_wall_clock_and_persisted_floor() {
        let dir = temp_dir("shared_state_wall_clock_floor");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let inner = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50_000, // retention_window
            1_000,  // timestamp_units_per_seconds
        )
        .unwrap();
        let dataset = DataSet::new(inner);
        dataset.set_wall_clock_unix_seconds_for_test(Some(1_000));

        // now_units = 1_000_000; window = 50_000 -> threshold = 950_000.
        assert_eq!(
            dataset.shared_state.retention_threshold().unwrap(),
            Some(950_000)
        );
        assert!(!dataset.shared_state.is_expired(950_000).unwrap());
        assert!(dataset.shared_state.is_expired(949_999).unwrap());

        // Persisted floor wins after a clock rollback.
        dataset
            .inner
            .lock()
            .unwrap()
            .dataset_state
            .advance_retention_floor(980_000)
            .unwrap();
        dataset.set_wall_clock_unix_seconds_for_test(Some(900));
        assert_eq!(
            dataset.shared_state.retention_threshold().unwrap(),
            Some(980_000)
        );
        assert!(!dataset.shared_state.is_expired(980_000).unwrap());
        assert!(dataset.shared_state.is_expired(979_999).unwrap());
    }

    #[test]
    fn latest_timestamp_does_not_wait_for_dataset_inner() {
        let dataset = DataSet::new(make_cache_dataset("latest_without_inner"));
        dataset.write(-1, b"value").unwrap();
        let guard = dataset.lock_inner().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let reader = dataset.clone();
        let worker = std::thread::spawn(move || {
            ready_tx.send(()).unwrap();
            result_tx.send(reader.latest_written_timestamp()).unwrap();
        });
        ready_rx.recv().unwrap();
        let observed = result_rx.recv_timeout(std::time::Duration::from_secs(2));
        drop(guard);
        worker.join().unwrap();
        assert_eq!(observed, Ok(Some(-1)));
    }

    #[test]
    fn new_dataset_records_creation_time_relative_to_shared_start() {
        let _first = make_cache_dataset("activity_first_dataset");
        let before = Instant::now();
        let dataset = make_cache_dataset("activity_second_dataset");
        assert!((before..=Instant::now()).contains(&dataset.last_used_at()));
        assert!(dataset.shared_state.inner.activity_clock.get() > *ACTIVITY_START);
    }

    #[test]
    fn touch_replaces_last_used_at_with_current_time() {
        let dataset = DataSet::new(make_cache_dataset("activity_overwrite"));
        let newer = Instant::now() + Duration::from_secs(60);
        dataset.set_last_used_at_for_test(newer);
        let before = Instant::now();
        dataset.touch().unwrap();
        assert!((before..=Instant::now()).contains(&dataset.last_used_at()));
    }

    #[test]
    fn latest_timestamp_retains_full_domain_and_survives_delete_and_close() {
        let dataset = DataSet::new(make_cache_dataset("latest_timestamp_domain"));
        assert_eq!(dataset.latest_written_timestamp(), Some(i64::MIN));
        assert_eq!(dataset.read_latest().unwrap(), None);
        dataset.write(i64::MIN, b"minimum").unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(i64::MIN));
        assert_eq!(
            dataset.read_latest().unwrap(),
            Some((i64::MIN, b"minimum".to_vec()))
        );
        dataset.write(-1, b"minus one").unwrap();
        dataset.delete(-1).unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(-1));
        assert_eq!(dataset.read_latest().unwrap(), None);
        dataset.close().unwrap();
        assert_eq!(dataset.latest_written_timestamp(), Some(-1));
    }

    #[test]
    fn minimum_timestamp_can_be_first_append_and_recovered() {
        for continuous in [0, 1] {
            let (key, dir, inner) = create_with_index_layout(
                &format!("minimum_first_append_{continuous}"),
                0,
                continuous,
                4096,
                0,
            );
            let dataset = DataSet::new(inner);
            dataset.close().unwrap();
            let dataset = DataSet::open(key.clone(), dir.clone()).unwrap();
            assert_eq!(dataset.latest_written_timestamp(), Some(i64::MIN));
            assert_eq!(dataset.read_latest().unwrap(), None);
            assert_eq!(
                dataset.inspect().unwrap().state.latest_written_timestamp,
                None
            );
            dataset.append(i64::MIN, b"a").unwrap();
            dataset.append(i64::MIN, b"b").unwrap();
            dataset.close().unwrap();

            let reopened = DataSet::open(key, dir).unwrap();
            assert_eq!(reopened.latest_written_timestamp(), Some(i64::MIN));
            assert_eq!(
                reopened.read_latest().unwrap(),
                Some((i64::MIN, b"ab".to_vec()))
            );
            reopened.delete(i64::MIN).unwrap();
            assert_eq!(reopened.read_latest().unwrap(), None);
            assert_eq!(
                reopened.inspect().unwrap().state.latest_written_timestamp,
                Some(i64::MIN)
            );
            assert!(reopened.append(i64::MIN, b"deleted").is_err());
            reopened.write(i64::MIN + 1, b"next").unwrap();
            assert_eq!(reopened.latest_written_timestamp(), Some(i64::MIN + 1));
        }
    }

    #[test]
    fn historical_point_read_does_not_block_tail_write() {
        let dir = temp_dir("history_point_read_overlap");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let inner = DataSetInner::create(id, dir, 1024, 4096, 6, 0, 1024, 4096, 0, 0).unwrap();
        let dataset = DataSet::new(inner);
        let history_payload = vec![0xAAu8; 872];
        dataset.write(100, &history_payload).unwrap();
        dataset.write(200, b"tail0").unwrap();
        {
            let inner = dataset.lock_inner().unwrap();
            assert!(
                inner.segments.total_len() >= 2,
                "history and tail must live in different data segments"
            );
        }

        let (pinned_tx, pinned_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        crate::segment::data::test_hooks::arm_read_at_index_hook(move || {
            let _ = pinned_tx.send(());
            let _ = release_rx.recv();
        });

        let reader = dataset.clone();
        let reader_thread = std::thread::spawn(move || reader.read(100));
        let pinned = pinned_rx.recv_timeout(Duration::from_secs(2));

        let (writer_done_tx, writer_done_rx) = std::sync::mpsc::channel();
        let writer = dataset.clone();
        let writer_thread = std::thread::spawn(move || {
            let result = writer.write(300, b"tail1");
            let _ = writer_done_tx.send(result);
        });
        let write_finished = writer_done_rx.recv_timeout(Duration::from_secs(2));

        let _ = release_tx.send(());
        crate::segment::data::test_hooks::clear_read_at_index_hook();
        let read_result = reader_thread.join().unwrap();
        writer_thread.join().unwrap();

        assert!(
            pinned.is_ok(),
            "history read must reach the paused read hook"
        );
        assert!(
            write_finished.is_ok(),
            "tail write must finish while history point read is paused before reading mmap"
        );
        write_finished.unwrap().unwrap();
        let (ts, data) = read_result.unwrap().unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, history_payload);
        assert_eq!(dataset.read(300).unwrap().unwrap().1, b"tail1");
    }

    #[test]
    fn query_hot_cache_fast_path_reads_record_and_length() {
        let ds = make_cache_dataset("query_hot_cache_fast_path_reads_record_and_length");
        let entry = IndexEntry::new(42, 0, 0);
        let key = ds
            .segments
            .cache_key_for_absolute_offset(entry.block_offset);
        let mut block_data = Vec::new();
        block_data.extend_from_slice(&3u32.to_le_bytes());
        block_data.extend_from_slice(&42i64.to_le_bytes());
        block_data.extend_from_slice(b"abc");

        let shared = Arc::new(block_data);
        let mut hot_block = HotBlockCache::new();
        hot_block.fill(key, &shared);

        assert_eq!(
            ds.try_read_entry_from_hot_cache(&entry, &hot_block)
                .unwrap(),
            Some((42, b"abc".to_vec()))
        );
        assert_eq!(
            ds.try_read_entry_data_len_from_hot_cache(&entry, &hot_block)
                .unwrap(),
            Some(3)
        );
    }

    #[test]
    fn batch_projection_same_segment_reuses_mapping_without_access_refresh() {
        use crate::segment::test_hooks as segment_hooks;

        let (_id, _dir, mut ds) = create_with_index_data_and_data_segment_size(
            "batch_same_segment_access_refresh",
            4,
            1,
            512,
            512,
        );
        let rows = vec![
            (1i64, vec![1u8; 100]),
            (2i64, vec![2u8; 100]),
            (3i64, vec![3u8; 200]),
            (4i64, vec![4u8; 100]),
        ];
        for (ts, data) in &rows {
            ds.write_with_index_data(*ts, data, &10u32.to_le_bytes())
                .unwrap();
        }
        assert_eq!(
            ds.segments.total_len(),
            2,
            "writes must switch to a second data segment"
        );
        let expected_records = rows.clone();
        let expected_lengths = rows
            .iter()
            .map(|(ts, data)| (*ts, data.len() as u32))
            .collect::<Vec<_>>();
        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();

        let mut observed = Vec::new();
        segment_hooks::reset_find_or_open_segment_calls();
        segment_hooks::reset_access_refreshes();
        let records = ds.query(1, 4).unwrap();
        assert_eq!(records, expected_records);
        observed.push((
            "query",
            segment_hooks::access_refreshes(),
            segment_hooks::find_or_open_segment_calls(),
        ));

        segment_hooks::reset_find_or_open_segment_calls();
        segment_hooks::reset_access_refreshes();
        let records = ds.query_with_index_filter(1, 4, &filter).unwrap();
        assert_eq!(records, expected_records);
        observed.push((
            "query_with_index_filter",
            segment_hooks::access_refreshes(),
            segment_hooks::find_or_open_segment_calls(),
        ));

        segment_hooks::reset_find_or_open_segment_calls();
        segment_hooks::reset_access_refreshes();
        let lengths = ds.query_length(1, 4).unwrap();
        assert_eq!(lengths, expected_lengths);
        observed.push((
            "query_length",
            segment_hooks::access_refreshes(),
            segment_hooks::find_or_open_segment_calls(),
        ));

        segment_hooks::reset_find_or_open_segment_calls();
        segment_hooks::reset_access_refreshes();
        let lengths = ds.query_length_with_index_filter(1, 4, &filter).unwrap();
        assert_eq!(lengths, expected_lengths);
        observed.push((
            "query_length_with_index_filter",
            segment_hooks::access_refreshes(),
            segment_hooks::find_or_open_segment_calls(),
        ));

        assert_eq!(
            observed,
            vec![
                ("query", 2, 4),
                ("query_with_index_filter", 2, 4),
                ("query_length", 2, 4),
                ("query_length_with_index_filter", 2, 4),
            ],
            "one access refresh per segment run including the switch, one registry lookup per raw row"
        );
    }

    #[test]
    fn query_reuses_scan_scratch_when_global_cache_missing() {
        use crate::cache::test_hooks as cache_hooks;
        use crate::segment::data::test_hooks as data_hooks;
        use crate::segment::test_hooks as segment_hooks;

        let mut ds = make_cache_dataset("query_scan_scratch_missing_cache");
        write_aggregated_records(&mut ds);

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();

        let records = ds.query(1, 20).unwrap();
        assert_eq!(records.len(), 20);
        assert_eq!(records[0].0, 1);
        assert_eq!(records[19].0, 20);
        assert_eq!(
            data_hooks::decompressions(),
            1,
            "the 13-record sealed block must decompress once inside one batch lock"
        );
        assert_eq!(cache_hooks::scan_fills(), 1);
        assert_eq!(
            segment_hooks::find_or_open_segment_calls(),
            8,
            "one lookup for the sealed block plus one per pending raw entry"
        );
        assert_eq!(data_hooks::block_header_reads(), 8);

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();
        let lengths = ds.query_length(1, 20).unwrap();
        assert_eq!(lengths.len(), 20);
        assert_eq!(lengths[0], (1, 20_000));
        assert_eq!(lengths[19], (20, 20_000));
        assert_eq!(data_hooks::decompressions(), 1);
        assert_eq!(cache_hooks::scan_fills(), 1);
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 8);
        assert_eq!(data_hooks::block_header_reads(), 8);
    }

    #[test]
    fn query_uses_scan_scratch_when_global_cache_disabled() {
        use crate::cache::test_hooks as cache_hooks;
        use crate::segment::data::test_hooks as data_hooks;
        use crate::segment::test_hooks as segment_hooks;

        let mut ds = make_cache_dataset("query_scan_scratch_disabled_cache");
        write_aggregated_records(&mut ds);
        let cache = Arc::new(BlockCache::new(0));
        attach_cache(&mut ds, Arc::clone(&cache));

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();

        let records = ds.query(1, 20).unwrap();
        assert_eq!(records.len(), 20);
        assert_eq!(data_hooks::decompressions(), 1);
        assert_eq!(cache.stats().entry_count, 0);
        assert_eq!(cache_hooks::scan_fills(), 1);
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 8);
        assert_eq!(data_hooks::block_header_reads(), 8);
    }

    #[test]
    fn query_uses_scan_scratch_when_global_cache_rejects_oversized_block() {
        use crate::cache::test_hooks as cache_hooks;
        use crate::segment::data::test_hooks as data_hooks;
        use crate::segment::test_hooks as segment_hooks;

        let mut ds = make_cache_dataset("query_scan_scratch_oversized_cache");
        write_aggregated_records(&mut ds);
        let cache = Arc::new(BlockCache::new(1024));
        attach_cache(&mut ds, Arc::clone(&cache));

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();

        let records = ds.query(1, 20).unwrap();
        assert_eq!(records.len(), 20);
        assert_eq!(data_hooks::decompressions(), 1);
        assert_eq!(cache.stats().entry_count, 0);
        assert_eq!(cache_hooks::scan_fills(), 1);
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 8);
        assert_eq!(data_hooks::block_header_reads(), 8);
    }

    #[test]
    fn query_keeps_global_weak_path_when_cache_stores_block() {
        use crate::cache::test_hooks as cache_hooks;
        use crate::segment::data::test_hooks as data_hooks;

        let mut ds = make_cache_dataset("query_global_cache_stores_block");
        write_aggregated_records(&mut ds);
        let cache = Arc::new(BlockCache::new(1024 * 1024));
        attach_cache(&mut ds, Arc::clone(&cache));

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();

        let records = ds.query(1, 20).unwrap();
        assert_eq!(records.len(), 20);
        assert_eq!(data_hooks::decompressions(), 1);
        assert!(cache.stats().entry_count >= 1);
        assert_eq!(
            cache_hooks::scan_fills(),
            0,
            "globally retained blocks stay weak-only in the hot cache"
        );
    }

    #[test]
    fn query_scan_scratch_skips_segment_and_header_work_across_blocks() {
        use crate::cache::test_hooks as cache_hooks;
        use crate::segment::data::test_hooks as data_hooks;
        use crate::segment::test_hooks as segment_hooks;

        let mut ds = make_cache_dataset("query_scan_scratch_cross_blocks");
        let payload = vec![0x5A; 20_000];
        for ts in 1..=27 {
            ds.write(ts, &payload).unwrap();
        }

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();

        let records = ds.query(1, 26).unwrap();
        assert_eq!(
            records.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            (1..=26).collect::<Vec<_>>()
        );
        assert_eq!(data_hooks::decompressions(), 2);
        assert_eq!(cache_hooks::scan_fills(), 2);
        assert_eq!(
            segment_hooks::find_or_open_segment_calls(),
            2,
            "only the first entry of each sealed block locates a segment"
        );
        assert_eq!(
            data_hooks::block_header_reads(),
            2,
            "only the first entry of each sealed block parses a block header"
        );

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();

        let lengths = ds.query_length(1, 26).unwrap();
        assert_eq!(
            lengths.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            (1..=26).collect::<Vec<_>>()
        );
        assert!(lengths.iter().all(|(_, len)| *len == 20_000));
        assert_eq!(data_hooks::decompressions(), 2);
        assert_eq!(cache_hooks::scan_fills(), 2);
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 2);
        assert_eq!(data_hooks::block_header_reads(), 2);
    }

    #[test]
    fn query_scan_scratch_filtered_skips_segment_and_header_work() {
        use crate::cache::test_hooks as cache_hooks;
        use crate::segment::data::test_hooks as data_hooks;
        use crate::segment::test_hooks as segment_hooks;

        let (_id, _dir, mut ds) = create_with_index_data_size("query_scan_scratch_filtered", 4, 1);
        let payload = vec![0x5A; 20_000];
        for ts in 1..=27 {
            let index_data = if ts % 2 == 1 {
                10u32.to_le_bytes()
            } else {
                20u32.to_le_bytes()
            };
            ds.write_with_index_data(ts, &payload, &index_data).unwrap();
        }
        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();

        let records = ds.query_with_index_filter(1, 26, &filter).unwrap();
        assert_eq!(
            records.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            (1..=26).step_by(2).collect::<Vec<_>>()
        );
        assert_eq!(data_hooks::decompressions(), 2);
        assert_eq!(cache_hooks::scan_fills(), 2);
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 2);
        assert_eq!(data_hooks::block_header_reads(), 2);

        cache_hooks::reset_hot_cache_probes();
        data_hooks::reset_decompressions();
        data_hooks::reset_block_header_reads();
        segment_hooks::reset_find_or_open_segment_calls();

        let lengths = ds.query_length_with_index_filter(1, 26, &filter).unwrap();
        assert_eq!(
            lengths.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            (1..=26).step_by(2).collect::<Vec<_>>()
        );
        assert!(lengths.iter().all(|(_, len)| *len == 20_000));
        assert_eq!(data_hooks::decompressions(), 2);
        assert_eq!(cache_hooks::scan_fills(), 2);
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 2);
        assert_eq!(data_hooks::block_header_reads(), 2);
    }

    #[test]
    fn query_records_locate_each_segment_once() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 3;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_records_segment_lookup", 4, 0, index_segment_size, 0);
        for ts in 100..=107 {
            ds.write_with_index_data(ts, b"abcd", &10u32.to_le_bytes())
                .unwrap();
        }
        assert_eq!(ds.time_index.index_segments.len(), 3);

        ds.time_index.reset_cursor_lookups();
        let records = ds.query(100, 107).unwrap();
        assert_eq!(
            records.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            (100..=107).collect::<Vec<_>>()
        );
        assert_eq!(
            ds.time_index.cursor_lookups(),
            3,
            "query must locate each overlapping segment once"
        );

        ds.time_index.reset_cursor_lookups();
        let short = ds.query(100, 102).unwrap();
        assert_eq!(
            short.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![100, 101, 102]
        );
        assert_eq!(
            ds.time_index.cursor_lookups(),
            1,
            "a 3-record short query must not locate the segment per entry"
        );

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        ds.time_index.reset_cursor_lookups();
        let filtered = ds.query_with_index_filter(100, 107, &filter).unwrap();
        assert_eq!(filtered.len(), 8);
        assert_eq!(
            ds.time_index.cursor_lookups(),
            3,
            "filtered query must locate each overlapping segment once"
        );
    }

    #[test]
    fn query_filtered_skips_non_matching_payload_projection() {
        use crate::query::test_hooks as query_hooks;

        let (_id, _dir, mut ds) =
            create_with_index_data_size("query_filtered_projection_attempts", 4, 0);
        for ts in 100..=105 {
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            ds.write_with_index_data(ts, b"payload", &value.to_le_bytes())
                .unwrap();
        }
        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();

        query_hooks::reset_projection_attempts();
        let records = ds.query_with_index_filter(99, 106, &filter).unwrap();
        assert_eq!(
            records.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![100, 102, 104]
        );
        assert_eq!(
            query_hooks::projection_attempts(),
            3,
            "non-matching candidates must not reach payload projection"
        );
    }

    fn record_field_pos(seg: &crate::segment::data::DataSegment, entry: &IndexEntry) -> usize {
        seg.header_size as usize
            + entry.block_offset as usize
            + crate::block::BLOCK_HEADER_SIZE as usize
            + entry.in_block_offset as usize * crate::block::RECORD_OFFSET_UNIT_BYTES
    }

    fn seal_open_segment_pending(ds: &mut DataSetInner) {
        let handle = ds.segments.open_segments().last().unwrap();
        let mut seg = handle.write().unwrap();
        seg.seal_pending_block(6).unwrap();
        seg.clear_pending();
    }

    #[test]
    fn query_scan_scratch_malformed_record_matches_cold_errors() {
        use crate::segment::data::test_hooks as data_hooks;
        use crate::segment::test_hooks as segment_hooks;

        let mut ds = make_cache_dataset("query_scan_scratch_malformed_parity");
        ds.write(100, b"first").unwrap();
        ds.write(200, b"second").unwrap();
        let entries = ds.query_index_entries(100, 200).unwrap();
        assert_eq!(entries.len(), 2);
        {
            let handle = ds.segments.open_segments().last().unwrap();
            let mut seg = handle.write().unwrap();
            let pos = record_field_pos(&seg, &entries[1]);
            seg.mmap.as_mut().unwrap()[pos..pos + 4].copy_from_slice(&0xFFFFu32.to_le_bytes());
        }
        seal_open_segment_pending(&mut ds);

        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        assert_eq!(
            ds.read_entry_with_hot_cache(&entries[0], &mut hot, Some(&mut scratch))
                .unwrap(),
            Some((100, b"first".to_vec()))
        );

        let cold_record_err = ds
            .read_entry_with_hot_cache(&entries[1], &mut HotBlockCache::new(), None)
            .unwrap_err();
        let cold_len_err = ds
            .read_entry_data_len_with_hot_cache(&entries[1], &mut HotBlockCache::new(), None)
            .unwrap_err();

        segment_hooks::reset_find_or_open_segment_calls();
        data_hooks::reset_block_header_reads();
        let scratch_record_err = ds
            .read_entry_with_hot_cache(&entries[1], &mut hot, Some(&mut scratch))
            .unwrap_err();
        assert_eq!(
            format!("{cold_record_err:?}"),
            format!("{scratch_record_err:?}")
        );
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 0);
        assert_eq!(data_hooks::block_header_reads(), 0);

        let scratch_len_err = ds
            .read_entry_data_len_with_hot_cache(&entries[1], &mut hot, Some(&mut scratch))
            .unwrap_err();
        assert_eq!(format!("{cold_len_err:?}"), format!("{scratch_len_err:?}"));
    }

    #[test]
    fn query_scan_scratch_timestamp_mismatch_matches_cold_errors() {
        let mut ds = make_cache_dataset("query_scan_scratch_mismatch_parity");
        ds.write(100, b"first").unwrap();
        ds.write(200, b"second").unwrap();
        let entries = ds.query_index_entries(100, 200).unwrap();
        seal_open_segment_pending(&mut ds);

        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        ds.read_entry_with_hot_cache(&entries[0], &mut hot, Some(&mut scratch))
            .unwrap();

        let mut mismatched = entries[1];
        mismatched.timestamp += 1;
        let cold_record_err = ds
            .read_entry_with_hot_cache(&mismatched, &mut HotBlockCache::new(), None)
            .unwrap_err();
        let cold_len_err = ds
            .read_entry_data_len_with_hot_cache(&mismatched, &mut HotBlockCache::new(), None)
            .unwrap_err();
        let scratch_record_err = ds
            .read_entry_with_hot_cache(&mismatched, &mut hot, Some(&mut scratch))
            .unwrap_err();
        let scratch_len_err = ds
            .read_entry_data_len_with_hot_cache(&mismatched, &mut hot, Some(&mut scratch))
            .unwrap_err();

        assert_eq!(
            format!("{cold_record_err:?}"),
            format!("{scratch_record_err:?}")
        );
        assert_eq!(format!("{cold_len_err:?}"), format!("{scratch_len_err:?}"));
    }

    #[test]
    fn query_scan_scratch_over_cap_record_matches_cold_errors() {
        let mut ds = make_cache_dataset("query_scan_scratch_over_cap_parity");
        ds.write(100, b"first").unwrap();
        ds.write(200, b"second").unwrap();
        let entries = ds.query_index_entries(100, 200).unwrap();
        {
            let handle = ds.segments.open_segments().last().unwrap();
            let mut seg = handle.write().unwrap();
            let pos = record_field_pos(&seg, &entries[1]);
            let over_cap = u32::try_from(MAX_RECORD_DATA_SIZE).unwrap() + 1;
            seg.mmap.as_mut().unwrap()[pos..pos + 4].copy_from_slice(&over_cap.to_le_bytes());
        }
        seal_open_segment_pending(&mut ds);

        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        ds.read_entry_with_hot_cache(&entries[0], &mut hot, Some(&mut scratch))
            .unwrap();

        let cold_record_err = ds
            .read_entry_with_hot_cache(&entries[1], &mut HotBlockCache::new(), None)
            .unwrap_err();
        let cold_len_err = ds
            .read_entry_data_len_with_hot_cache(&entries[1], &mut HotBlockCache::new(), None)
            .unwrap_err();
        let scratch_record_err = ds
            .read_entry_with_hot_cache(&entries[1], &mut hot, Some(&mut scratch))
            .unwrap_err();
        let scratch_len_err = ds
            .read_entry_data_len_with_hot_cache(&entries[1], &mut hot, Some(&mut scratch))
            .unwrap_err();

        assert_eq!(
            format!("{cold_record_err:?}"),
            format!("{scratch_record_err:?}")
        );
        assert_eq!(format!("{cold_len_err:?}"), format!("{scratch_len_err:?}"));
        assert!(format!("{cold_record_err:?}").contains("4MiB"));
    }

    fn attach_cache(ds: &mut DataSetInner, cache: Arc<BlockCache>) {
        ds.set_identifier(1);
        ds.set_runtime_context(DataSetRuntimeContext::new(Some(cache), None, None));
    }

    fn write_aggregated_records(ds: &mut DataSetInner) {
        let payload = vec![0x5A; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &payload).unwrap();
        }
    }

    fn make_dirty_queue_dataset(name: &str, data_segment_size: u64) -> DataSetInner {
        let dir = temp_dir(name);
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir,
            data_segment_size,
            4096,
            0,
            0,
            data_segment_size,
            4096,
            0,
            0,
        )
        .unwrap();
        ds.set_runtime_context(DataSetRuntimeContext::new(
            None,
            None,
            Some(Default::default()),
        ));
        ds
    }

    #[test]
    fn test_create_rejects_invalid_index_mode_before_writing_meta() {
        let dir = temp_dir("invalid_index_mode_create");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };

        let result = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            2,
            256 * 1024,
            4 * 1024,
            0,
            0,
        );

        assert!(matches!(result, Err(TmslError::InvalidData(_))));
        assert!(
            !dir.join("meta").exists(),
            "invalid create parameters must not persist unreadable meta"
        );
    }

    #[test]
    fn test_dirty_flush_queue_enqueues_once_and_flushes_targets() {
        let mut ds = make_dirty_queue_dataset("dirty_queue_once", 4096);

        ds.write(100, b"first").unwrap();
        let targets = ds.flush_queue_segments();
        assert_eq!(targets.len(), 2);
        assert!(targets
            .iter()
            .any(|target| matches!(target, SegmentFlushTarget::Data { .. })));
        assert!(targets
            .iter()
            .any(|target| matches!(target, SegmentFlushTarget::Index { .. })));
        assert!(
            !ds.segments
                .open_segments()
                .next()
                .unwrap()
                .read()
                .unwrap()
                .is_flushed
        );

        ds.write(200, b"second").unwrap();
        assert_eq!(
            ds.flush_queue_len(),
            2,
            "same dirty data/index segments should not be queued twice"
        );

        ds.flush().unwrap();
        assert_eq!(ds.flush_queue_len(), 0);
        assert!(ds
            .segments
            .open_segments()
            .all(|seg| seg.read().unwrap().is_flushed));
        assert!(ds
            .time_index
            .open_index_segments()
            .all(|seg| seg.read().unwrap().is_flushed));
    }

    #[test]
    fn test_same_timestamp_append_enqueues_only_touched_data_segment() {
        let mut ds = make_dirty_queue_dataset("dirty_queue_append_latest_precise", 4096);

        ds.write(100, b"first").unwrap();
        ds.flush().unwrap();
        assert_eq!(ds.flush_queue_len(), 0);

        ds.append(100, b"_tail").unwrap();

        let targets = ds.flush_queue_segments();
        assert_eq!(targets.len(), 1);
        assert!(matches!(
            targets[0],
            SegmentFlushTarget::Data { file_offset: 0 }
        ));
    }

    #[test]
    fn test_precise_enqueue_without_runtime_queue_does_not_consume_marker() {
        let dir = temp_dir("dirty_queue_late_runtime_context");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(id, dir, 4096, 512, 0, 0, 4096, 512, 0, 0).unwrap();

        ds.write(100, b"first").unwrap();
        ds.set_runtime_context(DataSetRuntimeContext::new(
            None,
            None,
            Some(Default::default()),
        ));
        ds.write(200, b"second").unwrap();

        let targets = ds.flush_queue_segments();
        assert!(targets
            .iter()
            .any(|target| matches!(target, SegmentFlushTarget::Data { .. })));
        assert!(targets
            .iter()
            .any(|target| matches!(target, SegmentFlushTarget::Index { .. })));
    }

    #[test]
    fn test_data_rollover_flushes_completed_previous_segment() {
        let mut ds = make_dirty_queue_dataset("dirty_queue_rollover", 188);

        ds.write(100, &[0xAA; 32]).unwrap();
        let first_offset = ds
            .segments
            .open_segments()
            .next()
            .unwrap()
            .read()
            .unwrap()
            .file_offset;
        assert!(
            !ds.segments
                .open_segments()
                .next()
                .unwrap()
                .read()
                .unwrap()
                .is_flushed
        );

        ds.write(200, &[0xBB; 32]).unwrap();
        let targets = ds.flush_queue_segments();
        assert!(targets.iter().all(|target| matches!(
            target,
            SegmentFlushTarget::Data { .. } | SegmentFlushTarget::Index { .. }
        )));
        assert!(
            !ds.dataset_state.is_dirty(),
            "dataset state should be synced immediately when it changes"
        );

        let first = ds
            .segments
            .open_segments()
            .find(|seg| seg.read().unwrap().file_offset == first_offset)
            .unwrap();
        assert!(
            first.read().unwrap().is_flushed,
            "creating a new data segment must directly flush the completed previous segment"
        );
    }

    #[test]
    fn write_rollover_persists_data_and_index_archive_state_on_reopen() {
        let dir = temp_dir("rollover_archive_state_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let data_segment_size = 188u64;
        let index_segment_size = 160u64; // header + two 16-byte slots
        let mut ds = DataSetInner::create(
            id.clone(),
            dir.clone(),
            data_segment_size,
            index_segment_size,
            0,
            0,
            data_segment_size,
            index_segment_size,
            0,
            0,
        )
        .unwrap();

        for ts in [100, 200, 300, 400] {
            ds.write(ts, &[0xAB; 32]).unwrap();
        }
        ds.flush().unwrap();

        let archived = ds.dataset_state.snapshot();
        assert!(archived.archived_until_offset > 0);
        assert!(archived.total_record_count > 0);
        assert_ne!(archived.min_timestamp, TIMESTAMP_MIN_SENTINEL);
        assert_ne!(archived.max_timestamp, TIMESTAMP_MAX_SENTINEL);
        assert!(archived.min_timestamp < archived.max_timestamp);

        ds.close().unwrap();
        let reopened = DataSetInner::open(id, dir).unwrap();
        let reopened_state = reopened.dataset_state.snapshot();
        assert_eq!(
            reopened_state.archived_until_offset,
            archived.archived_until_offset
        );
        assert_eq!(
            reopened_state.total_record_count,
            archived.total_record_count
        );
        assert_eq!(reopened_state.total_data_size, archived.total_data_size);
        assert_eq!(
            reopened_state.total_uncompressed_size,
            archived.total_uncompressed_size
        );
        assert_eq!(
            reopened_state.total_invalid_record_count,
            archived.total_invalid_record_count
        );
        assert_eq!(reopened_state.min_timestamp, archived.min_timestamp);
        assert_eq!(reopened_state.max_timestamp, archived.max_timestamp);
    }

    #[test]
    fn shared_state_data_and_index_archive_sinks_persist_both_domains() {
        let dir = temp_dir("shared_state_archive_sinks");
        let shared = SharedDatasetState::new(DatasetStateFile::open_or_create(&dir).unwrap());
        let mut data_sink = shared.data_archive_sink();
        let mut index_sink = shared.index_archive_sink();

        let stats = SegmentStats {
            file_offset: 0,
            record_count: 3,
            data_size: 300,
            total_uncompressed_size: 450,
            invalid_record_count: 1,
            min_timestamp: 100,
            max_timestamp: 200,
        };
        data_sink.archive_data_segments(4096, &[stats]).unwrap();
        assert_eq!(data_sink.archived_until_offset(), 4096);

        index_sink
            .set_archived_index_timestamp_range(Some((100, 900)))
            .unwrap();
        assert_eq!(shared.advance_retention_floor(555).unwrap(), 555);

        // Both adapters hold clones of the same state handle, so each domain's
        // update remains visible instead of being lost to a separate instance.
        let snapshot = shared.snapshot();
        assert_eq!(snapshot.archived_until_offset, 4096);
        assert_eq!(snapshot.total_record_count, 3);
        assert_eq!(snapshot.total_data_size, 300);
        assert_eq!(snapshot.total_uncompressed_size, 450);
        assert_eq!(snapshot.total_invalid_record_count, 1);
        assert_eq!(snapshot.min_timestamp, 100);
        assert_eq!(snapshot.max_timestamp, 900);
        assert_eq!(snapshot.retention_floor, 555);

        shared.sync().unwrap();
        shared.close().unwrap();
        drop((data_sink, index_sink, shared));

        let reopened = DatasetStateFile::open_or_create(&dir).unwrap();
        let snapshot = reopened.snapshot();
        assert_eq!(snapshot.archived_until_offset, 4096);
        assert_eq!(snapshot.total_record_count, 3);
        assert_eq!(snapshot.total_data_size, 300);
        assert_eq!(snapshot.total_uncompressed_size, 450);
        assert_eq!(snapshot.total_invalid_record_count, 1);
        assert_eq!(snapshot.min_timestamp, 100);
        assert_eq!(snapshot.max_timestamp, 900);
        assert_eq!(snapshot.retention_floor, 555);
    }

    #[test]
    fn test_dirty_flush_queue_skips_idle_closed_stale_target() {
        let mut ds = make_dirty_queue_dataset("dirty_queue_idle_stale", 4096);

        ds.write(100, b"first").unwrap();
        assert_eq!(ds.flush_queue_len(), 2);
        // An already queued index may be dirtied again by a write whose new
        // data target was enqueued later. FIFO does not encode dependencies.
        ds.runtime_context
            .flush_queue
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .make_contiguous()
            .reverse();

        ds.segments.idle_close_all().unwrap();
        assert!(ds.segments.open_len() == 0);

        ds.flush().unwrap();

        assert_eq!(ds.flush_queue_len(), 0);
    }

    #[test]
    fn test_queue_state_flush_target_persists_ack_without_segment_dirty() {
        let ds_inner = make_dirty_queue_dataset("dirty_queue_state_ack", 4096);
        let flush_queue = ds_inner
            .runtime_context
            .flush_queue
            .as_ref()
            .unwrap()
            .clone();
        let ds_arc = Arc::new(DataSet::new(ds_inner));
        let (inner, notify) = ds_arc.open_queue_components().unwrap();
        let queue = crate::queue::DatasetQueue::new(Arc::clone(&ds_arc), inner, notify);
        let consumer = queue.open_consumer("group1").unwrap();

        let ts = queue.push(b"row").unwrap();
        let polled = consumer
            .poll(std::time::Duration::from_millis(0))
            .unwrap()
            .unwrap();
        assert_eq!(polled.0, ts);

        ds_arc.flush().unwrap();
        assert_eq!(flush_queue.lock().unwrap().len(), 0);

        consumer.ack(ts).unwrap();
        {
            let guard = flush_queue.lock().unwrap();
            assert_eq!(guard.len(), 1);
            assert!(matches!(
                &guard[0].segment,
                SegmentFlushTarget::QueueState { group_name } if group_name == "group1"
            ));
        }

        ds_arc
            .sync_flush_target(SegmentFlushTarget::QueueState {
                group_name: "group1".to_string(),
            })
            .unwrap();

        let state_path = ds_arc.queue_dir().unwrap().join("group1");
        let persisted = crate::queue::ConsumerStateFile::open_or_create(state_path, 0).unwrap();
        assert_eq!(persisted.processed_ts(), ts);
        assert_eq!(persisted.pending_count(), 0);
    }

    #[test]
    fn test_flush_with_runtime_queue_syncs_only_queued_queue_state_targets() {
        let ds_inner = make_dirty_queue_dataset("dirty_queue_state_precise_flush", 4096);
        let flush_queue = ds_inner
            .runtime_context
            .flush_queue
            .as_ref()
            .unwrap()
            .clone();
        let ds_arc = Arc::new(DataSet::new(ds_inner));
        let (inner, notify) = ds_arc.open_queue_components().unwrap();
        let queue = crate::queue::DatasetQueue::new(Arc::clone(&ds_arc), inner, notify);
        let group1 = queue.open_consumer("group1").unwrap();
        let group2 = queue.open_consumer("group2").unwrap();

        let ts = queue.push(b"row").unwrap();
        assert_eq!(
            group1
                .poll(std::time::Duration::from_millis(0))
                .unwrap()
                .unwrap()
                .0,
            ts
        );
        assert_eq!(
            group2
                .poll(std::time::Duration::from_millis(0))
                .unwrap()
                .unwrap()
                .0,
            ts
        );
        ds_arc.flush().unwrap();

        group1.ack(ts).unwrap();
        group2.ack(ts).unwrap();
        {
            let mut guard = flush_queue.lock().unwrap();
            guard.retain(|target| {
                matches!(
                    &target.segment,
                    SegmentFlushTarget::QueueState { group_name } if group_name == "group1"
                )
            });
            assert_eq!(guard.len(), 1);
        }

        ds_arc.flush().unwrap();
        assert_eq!(flush_queue.lock().unwrap().len(), 0);

        let group1_state = crate::queue::ConsumerStateFile::open_or_create(
            ds_arc.queue_dir().unwrap().join("group1"),
            0,
        )
        .unwrap();
        assert_eq!(group1_state.processed_ts(), ts);
        assert_eq!(group1_state.pending_count(), 0);

        let group2_state = crate::queue::ConsumerStateFile::open_or_create(
            ds_arc.queue_dir().unwrap().join("group2"),
            0,
        )
        .unwrap();
        assert_eq!(group2_state.processed_ts(), TIMESTAMP_MAX_SENTINEL);
        assert_eq!(group2_state.pending_count(), 1);
    }

    #[test]
    fn test_append_new_timestamp_creates_record() {
        let mut ds = make_cache_dataset("append_new_timestamp");

        let outcome = ds
            .append_with_cache_outcome(100, b"hello", None)
            .unwrap()
            .unwrap();

        assert_eq!(outcome.index_entry.timestamp, 100);
        assert_eq!(outcome.data_offset, 0);
        assert_eq!(outcome.data_len, 5);
        assert_eq!(ds.latest_written_timestamp(), Some(100));
        assert_eq!(ds.read(100).unwrap().unwrap().1, b"hello");
    }

    #[test]
    fn test_append_latest_tail_in_place() {
        let mut ds = make_cache_dataset("append_latest_tail_in_place");
        ds.write(100, b"ab").unwrap();
        let before = {
            let seg = ds.segments.open_segments().last().unwrap();
            let seg = seg.read().unwrap();
            (
                seg.data_wrote_position,
                seg.pending_wrote_position,
                seg.total_uncompressed_size,
            )
        };

        let outcome = ds
            .append_with_cache_outcome(100, b"cd", None)
            .unwrap()
            .unwrap();

        assert_eq!(outcome.data_offset, 2);
        assert_eq!(outcome.data_len, 2);
        assert_eq!(ds.latest_written_timestamp(), Some(100));
        assert_eq!(ds.read(100).unwrap().unwrap().1, b"abcd");
        let seg = ds.segments.open_segments().last().unwrap();
        let seg = seg.read().unwrap();
        // "ab" span = align_up(14,4) = 16; "abcd" span = align_up(16,4) = 16,
        // so the append is absorbed by zero padding: physical growth is 0.
        assert_eq!(seg.data_wrote_position, before.0);
        assert_eq!(seg.pending_wrote_position, before.1);
        assert_eq!(seg.total_uncompressed_size, before.2 + 2);
        assert_eq!(seg.invalid_record_count, 0);
    }

    #[test]
    fn test_append_notifies_queue_only_when_creating_new_timestamp() {
        let mut ds = make_cache_dataset("append_notify_queue");
        let (_inner, notify) = ds.open_queue().unwrap();

        ds.append(100, b"first").unwrap();
        {
            let (lock, _) = notify.wait_parts();
            let mut flag = lock.lock().unwrap();
            assert!(*flag, "append creating a new timestamp must notify queue");
            *flag = false;
        }

        ds.append(100, b"_tail").unwrap();
        {
            let (lock, _) = notify.wait_parts();
            let flag = lock.lock().unwrap();
            assert!(
                !*flag,
                "append modifying the existing latest timestamp must not notify queue"
            );
        }
    }

    #[test]
    fn test_append_old_timestamp_returns_error() {
        let mut ds = make_cache_dataset("append_old_timestamp");
        ds.write(100, b"a").unwrap();
        ds.write(200, b"b").unwrap();

        assert!(ds.append(100, b"x").is_err());
        assert_eq!(ds.read(100).unwrap().unwrap().1, b"a");
    }

    #[test]
    fn test_empty_append_old_timestamp_returns_error_before_noop() {
        let mut ds = make_cache_dataset("empty_append_old_timestamp");
        ds.write(100, b"a").unwrap();
        ds.write(200, b"b").unwrap();

        assert!(
            ds.append(100, b"").is_err(),
            "empty append must still enforce timestamp ordering"
        );
        assert_eq!(ds.latest_written_timestamp(), Some(200));
        assert_eq!(ds.read(100).unwrap().unwrap().1, b"a");
    }

    #[test]
    fn test_append_new_timestamp_large_record_uses_normal_write_path() {
        let mut ds = make_cache_dataset("append_new_large_record");
        let data = vec![0x44; 50_000];

        let outcome = ds
            .append_with_cache_outcome(100, &data, None)
            .unwrap()
            .unwrap();

        assert_eq!(outcome.data_offset, 0);
        assert_eq!(outcome.data_len, data.len() as u32);
        ds.write(200, b"tail").unwrap();
        let next = ds.time_index.find_entry(200).unwrap().unwrap();
        assert_eq!(next.block_offset, outcome.index_entry.block_offset);
        assert!(next.in_block_offset > 0);
    }

    #[test]
    fn test_append_compressed_latest_returns_error() {
        let mut ds = make_cache_dataset("append_compressed_latest");
        let data = vec![0xAB; 300_000];
        ds.write(100, &data).unwrap();

        assert!(ds.append(100, b"x").is_err());
        assert_eq!(ds.read(100).unwrap().unwrap().1, data);
    }

    #[test]
    fn test_append_crossing_old_threshold_stays_in_place() {
        let mut ds = make_cache_dataset("append_old_threshold_in_place");
        let old_len = 46_000;
        let old = vec![0x11; old_len];
        ds.write(100, &old).unwrap();
        let before_entry = ds.time_index.find_entry(100).unwrap().unwrap();

        let outcome = ds
            .append_with_cache_outcome(100, &[0x22, 0x33], None)
            .unwrap()
            .unwrap();

        assert_eq!(outcome.data_offset, old_len as u32);
        assert_eq!(outcome.data_len, 2);
        assert_eq!(outcome.index_entry, before_entry);
        let mut expected = old;
        expected.extend_from_slice(&[0x22, 0x33]);
        assert_eq!(ds.read(100).unwrap().unwrap().1, expected);
        let seg = ds.segments.open_segments().last().unwrap();
        assert_eq!(seg.read().unwrap().invalid_record_count, 0);
    }

    #[test]
    fn test_append_existing_latest_over_block_capacity_returns_error() {
        let mut ds = make_cache_dataset("append_over_block_capacity");
        let old_len =
            crate::block::BLOCK_MAX_SIZE as usize - crate::segment::data::RECORD_HEADER_SIZE - 1;
        let old = vec![0x11; old_len];
        ds.write(100, &old).unwrap();
        let before_entry = ds.time_index.find_entry(100).unwrap().unwrap();

        assert!(ds.append(100, &[0x22, 0x33]).is_err());

        assert_eq!(
            ds.time_index.find_entry(100).unwrap().unwrap(),
            before_entry
        );
        assert_eq!(ds.read(100).unwrap().unwrap().1, old);
        let seg = ds.segments.open_segments().last().unwrap();
        assert_eq!(seg.read().unwrap().invalid_record_count, 0);
    }

    #[test]
    fn test_write_and_append_reject_record_over_4mib() {
        let mut ds = make_cache_dataset("append_4mib_limit");
        let too_large = vec![0u8; MAX_RECORD_DATA_SIZE + 1];
        assert!(ds.write(100, &too_large).is_err());

        ds.write(100, b"a").unwrap();
        let almost_too_large = vec![0u8; MAX_RECORD_DATA_SIZE];
        assert!(ds.append(100, &almost_too_large).is_err());
    }

    struct RecordingJournalSink {
        preflights: Mutex<Vec<(JournalRecordKind, u64, usize)>>,
    }

    impl DataSetJournalSink for RecordingJournalSink {
        fn preflight_index_event(
            &self,
            kind: JournalRecordKind,
            identifier: u64,
            index_data_len: usize,
        ) -> Result<()> {
            self.preflights
                .lock()
                .unwrap()
                .push((kind, identifier, index_data_len));
            Ok(())
        }

        fn record_write(
            &self,
            _identifier: u64,
            _entry: IndexEntry,
            _index_data: Option<&[u8]>,
        ) -> Result<Option<Arc<QueueNotifier>>> {
            Ok(None)
        }

        fn record_delete(
            &self,
            _identifier: u64,
            _entry: IndexEntry,
        ) -> Result<Option<Arc<QueueNotifier>>> {
            Ok(None)
        }

        fn record_append(
            &self,
            _identifier: u64,
            _entry: IndexEntry,
            _data_offset: u32,
            _data_len: u32,
            _index_data: Option<&[u8]>,
        ) -> Result<Option<Arc<QueueNotifier>>> {
            Ok(None)
        }

        fn record_index_data_write(
            &self,
            _identifier: u64,
            _timestamp: i64,
            _index_data_offset: u32,
            _index_data: &[u8],
        ) -> Result<Option<Arc<QueueNotifier>>> {
            Ok(None)
        }
    }

    #[test]
    fn mutation_preflight_preserves_read_only_and_empty_append_checks() {
        let (_id, _dir, mut ds) = create_with_index_data_size("mutation_preflight_dedupe", 4, 0);
        let sink = Arc::new(RecordingJournalSink {
            preflights: Mutex::new(Vec::new()),
        });
        ds.runtime_context.journal = Some(sink.clone());
        let identifier = ds.identifier;
        let bytes = [1u8, 2, 3, 4];

        ds.write_inner(10, b"first", Some(&bytes)).unwrap();
        assert_eq!(
            *sink.preflights.lock().unwrap(),
            vec![(JournalRecordKind::DataWrite, identifier, 4)]
        );

        let before = sink.preflights.lock().unwrap().len();
        assert!(matches!(ds.append_inner(10, b"", Some(&bytes)), Ok(None)));
        let err = match ds.append_inner(5, b"", Some(&bytes)) {
            Err(err) => err,
            Ok(_) => panic!("empty append with an older timestamp must fail"),
        };
        assert!(
            matches!(err, TmslError::InvalidData(ref msg)
                if msg == "append timestamp is older than latest_written_timestamp"),
            "err: {err}"
        );
        assert_eq!(
            sink.preflights.lock().unwrap().len(),
            before,
            "empty append must skip journal preflight but keep order validation"
        );

        ds.append_inner(20, b"more", Some(&bytes)).unwrap();
        ds.write_inner(30, b"", Some(&bytes)).unwrap();
        let preflights = sink.preflights.lock().unwrap().clone();
        assert_eq!(
            preflights,
            vec![
                (JournalRecordKind::DataWrite, identifier, 4),
                (JournalRecordKind::DataAppend, identifier, 4),
                (JournalRecordKind::DataWrite, identifier, 4),
            ]
        );

        let (_id, _dir, mut write_only) =
            create_with_index_data_size("mutation_preflight_write_only", 4, 0);
        write_only.set_runtime_context(DataSetRuntimeContext::read_only());
        let err = match write_only.write_inner(1, b"x", Some(&bytes)) {
            Err(err) => err,
            Ok(_) => panic!("read-only write must fail"),
        };
        assert!(
            matches!(err, TmslError::InvalidData(ref msg)
                if msg == "read-only dataset cannot be written"),
            "err: {err}"
        );
        let err = match write_only.append_inner(1, b"", Some(&bytes)) {
            Err(err) => err,
            Ok(_) => panic!("read-only append must fail"),
        };
        assert!(
            matches!(err, TmslError::InvalidData(ref msg)
                if msg == "read-only dataset cannot be appended"),
            "err: {err}"
        );

        let (_id, _dir, inner) =
            create_with_index_data_size("mutation_preflight_forward_read_only", 4, 1);
        let forward_read_only = DataSet::new(inner);
        forward_read_only
            .set_runtime_context(DataSetRuntimeContext::read_only())
            .unwrap();
        for err in [
            forward_read_only.write(1, b"x").unwrap_err(),
            forward_read_only.append(1, b"x").unwrap_err(),
        ] {
            assert!(
                matches!(err, TmslError::InvalidData(_)),
                "read-only forward mutation must fail: {err}"
            );
        }
    }

    #[test]
    fn test_block_offset_routes_to_next_data_segment_after_rollover() {
        let dir = temp_dir("block_offset_segment_rollover");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        // Byte budget per segment:
        //   DATA_HEADER_SIZE = 116, BLOCK_HEADER_SIZE = 16, RECORD_OVERHEAD = 12
        //   Available payload = data_segment_size - DATA_HEADER_SIZE
        //   Per-record cost   = BLOCK_HEADER_SIZE + RECORD_OVERHEAD + data_len
        //                     = 16 + 12 + 32 = 60 bytes
        // With data_segment_size = 200:
        //   Available = 200 - 116 = 84 >= 60  (1st record fits, 24 bytes left)
        //   2nd record needs 60 > 24  閳?rollover to next segment.
        let data_segment_size = 200;
        let mut ds = DataSetInner::create(
            id,
            dir,
            data_segment_size,
            4 * 1024,
            6,
            0,
            data_segment_size,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        let first = vec![0x11; 32];
        let second = vec![0x22; 32];

        ds.write(10, &first).unwrap();
        ds.write(20, &second).unwrap();

        let index_entries = ds.query_index_entries(10, 20).unwrap();
        assert_eq!(index_entries.len(), 2);
        assert_eq!(index_entries[0].block_offset, 0);
        assert_eq!(index_entries[1].block_offset, data_segment_size);

        let rows = ds.query(10, 20).unwrap();
        assert_eq!(rows, vec![(10, first), (20, second)]);
    }

    #[test]
    fn test_continuous_first_write_does_not_fill_from_zero() {
        let dir = temp_dir("continuous_first_write_sparse");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"first").unwrap();

        let index_entries = ds.time_index.query(100, 100).unwrap();
        assert_eq!(index_entries.len(), 1);
        assert_eq!(index_entries[0].timestamp, 100);
        assert!(!index_entries[0].is_filler());
        assert!(!dir.join("index").join("base").exists());
    }

    #[test]
    fn test_continuous_large_gap_filler_is_bounded_by_edge_segments() {
        let dir = temp_dir("continuous_large_gap_sparse");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let index_segment_size = 512;
        let segment_capacity = ((index_segment_size - crate::INDEX_HEADER_SIZE)
            / crate::INDEX_ENTRY_SIZE as u64) as usize;
        let first_ts = 10;
        let second_ts = first_ts + segment_capacity as i64 * 4 + 5;
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            index_segment_size,
            6,
            1,
            256 * 1024,
            512,
            0,
            0,
        )
        .unwrap();

        ds.write(first_ts, b"first").unwrap();
        ds.write(second_ts, b"second").unwrap();

        let filler_count = ds
            .time_index
            .query(first_ts, second_ts)
            .unwrap()
            .iter()
            .filter(|entry| entry.is_filler())
            .count();
        // Sparse continuous mode only materializes fillers at the edges of the
        // previous and current segments; middle segments are skipped entirely.
        //   prev_segment: fillers from (first_ts+1) to (prev_segment_start + capacity - 1)
        //   curr_segment: fillers from curr_segment_start to (second_ts - 1)
        let base = first_ts;
        let capacity = segment_capacity as i64;
        let prev_seg_start = base + ((first_ts - base) / capacity) * capacity;
        let curr_seg_start = base + ((second_ts - base) / capacity) * capacity;
        let prev_seg_end_fillers = (prev_seg_start + capacity - 1 - first_ts) as usize;
        let curr_seg_start_fillers = (second_ts - curr_seg_start) as usize;
        let expected_fillers = prev_seg_end_fillers + curr_seg_start_fillers;
        assert_eq!(
            filler_count, expected_fillers,
            "fillers should only cover edge-segment gaps, not the full gap"
        );
    }

    #[test]
    fn test_continuous_large_gap_flush_skips_middle_segments() {
        let dir = temp_dir("continuous_large_gap_flush");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let index_segment_size = 512;
        let segment_capacity = ((index_segment_size - crate::INDEX_HEADER_SIZE)
            / crate::INDEX_ENTRY_SIZE as u64) as i64;
        let first_ts = 10;
        let second_ts = first_ts + segment_capacity * 4 + 5;
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            index_segment_size,
            6,
            1,
            256 * 1024,
            512,
            0,
            0,
        )
        .unwrap();

        ds.write(first_ts, b"first").unwrap();
        ds.write(second_ts, b"second").unwrap();
        ds.flush().unwrap();

        assert!(!dir.join("index").join("base").exists());
        assert_eq!(
            numeric_index_files(&dir),
            vec![first_ts, first_ts + segment_capacity * 4]
        );
        assert!(ds.read(first_ts + segment_capacity * 2).unwrap().is_none());

        let entries = ds.query(first_ts, second_ts).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, first_ts);
        assert_eq!(entries[1].0, second_ts);
    }

    #[test]
    fn test_flush_keeps_existing_pure_filler_index_segments() {
        let dir = temp_dir("continuous_flush_keeps_pure_filler");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let index_segment_size = 512;
        let capacity = ((index_segment_size - crate::INDEX_HEADER_SIZE)
            / crate::INDEX_ENTRY_SIZE as u64) as i64;
        let first_ts = 10;
        let filler_start = first_ts + capacity;
        let mut ds = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            index_segment_size,
            6,
            1,
            256 * 1024,
            512,
            0,
            0,
        )
        .unwrap();

        ds.write(first_ts, b"first").unwrap();
        ds.time_index.add_filler_entry(filler_start, 0).unwrap();
        ds.time_index.add_filler_entry(filler_start + 1, 0).unwrap();
        assert!(ds.time_index.index_segments.contains_key(&filler_start));

        ds.flush().unwrap();

        assert!(
            ds.time_index.index_segments.contains_key(&filler_start),
            "flush must not run pure-filler index cleanup"
        );
    }

    #[test]
    fn test_continuous_backfill_logical_hole_creates_target_segment() {
        let dir = temp_dir("continuous_backfill_logical_hole");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let index_segment_size = 512;
        let segment_capacity = ((index_segment_size - crate::INDEX_HEADER_SIZE)
            / crate::INDEX_ENTRY_SIZE as u64) as i64;
        let first_ts = 10;
        let hole_ts = first_ts + segment_capacity * 2;
        let second_ts = first_ts + segment_capacity * 4 + 5;

        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                index_segment_size,
                6,
                1,
                256 * 1024,
                512,
                0,
                0,
            )
            .unwrap();

            ds.write(first_ts, b"first").unwrap();
            ds.write(second_ts, b"second").unwrap();
            ds.flush().unwrap();
            ds.write(hole_ts, b"hole").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }

        assert_eq!(
            numeric_index_files(&dir),
            vec![
                first_ts,
                first_ts + segment_capacity * 2,
                first_ts + segment_capacity * 4
            ]
        );

        let mut ds = DataSetInner::open(id, dir.clone()).unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(second_ts));
        let entries = ds.query(first_ts, second_ts).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].0, first_ts);
        assert_eq!(entries[1].0, hole_ts);
        assert_eq!(entries[1].1, b"hole");
        assert_eq!(entries[2].0, second_ts);
    }

    #[test]
    fn test_continuous_mode_filler_filling() {
        let dir = temp_dir("continuous_filler");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1,          // continuous
            256 * 1024, // initial_data_segment_size
            4 * 1024,   // initial_index_segment_size
            0,          // retention_window
            0,          // timestamp_units_per_seconds
        )
        .unwrap();

        // Write ts=100
        ds.write(100, b"hello").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(100));

        // Write ts=110 -> should fill ts=101..109 with filler
        ds.write(110, b"world").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(110));

        // Flush to disk
        ds.flush().unwrap();

        // Query should return only 2 real entries (filler filtered)
        let entries = ds.query(100, 110).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 100);
        assert_eq!(entries[1].0, 110);
    }

    #[test]
    fn test_continuous_mode_backfill_replaces_filler() {
        let dir = temp_dir("continuous_backfill");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1,          // continuous
            256 * 1024, // initial_data_segment_size
            4 * 1024,   // initial_index_segment_size
            0,          // retention_window
            0,          // timestamp_units_per_seconds
        )
        .unwrap();

        // Write ts=100
        ds.write(100, b"first").unwrap();
        // Write ts=150 -> fills ts=101..149
        ds.write(150, b"last").unwrap();

        // Back-fill ts=125 (replaces filler)
        ds.write(125, b"middle").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(150)); // unchanged

        // Query should return 3 real entries
        let entries = ds.query(100, 150).unwrap();
        assert_eq!(entries.len(), 3);
        let ts_values: Vec<i64> = entries.iter().map(|e| e.0).collect();
        assert_eq!(ts_values, vec![100, 125, 150]);
    }

    #[test]
    fn test_correction_write_continuous_mode() {
        let dir = temp_dir("correction_continuous");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1, // continuous mode
            256 * 1024,
            4 * 1024,
            0,
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(100, b"first").unwrap();
        ds.write(150, b"second").unwrap();

        // Same ts=150: correction write (in-place overwrite)
        ds.write(150, b"corrected").unwrap();

        let entries = ds.query(100, 150).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].0, 150);
        assert_eq!(entries[1].1, b"corrected");
        // latest_written_timestamp should be unchanged
        assert_eq!(ds.latest_written_timestamp(), Some(150));
    }

    #[test]
    fn test_correction_write_non_continuous_mode() {
        let dir = temp_dir("correction_noncontinuous");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0, // non-continuous mode
            256 * 1024,
            4 * 1024,
            0,
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(100, b"first").unwrap();
        ds.write(150, b"second").unwrap();

        // Same ts=150: correction write
        ds.write(150, b"corrected").unwrap();

        let entries = ds.query(100, 150).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].0, 150);
        assert_eq!(entries[1].1, b"corrected");
        assert_eq!(ds.latest_written_timestamp(), Some(150));
    }

    #[test]
    fn test_correction_write_resize_larger() {
        let dir = temp_dir("correction_resize_larger");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"short").unwrap();

        // Resize to larger
        let big_data = vec![0xABu8; 200];
        ds.write(100, &big_data).unwrap();

        let entries = ds.query(100, 100).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1.len(), 200);
        assert_eq!(entries[0].1, big_data);
    }

    #[test]
    fn test_correction_write_resize_smaller() {
        let dir = temp_dir("correction_resize_smaller");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        let big_data = vec![0xCDu8; 200];
        ds.write(100, &big_data).unwrap();

        // Resize to smaller
        ds.write(100, b"tiny").unwrap();

        let entries = ds.query(100, 100).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1, b"tiny");
    }

    #[test]
    fn test_correction_write_multiple_times() {
        let dir = temp_dir("correction_multi");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"v1").unwrap();
        ds.write(100, b"v2_").unwrap();
        ds.write(100, b"v3__").unwrap();

        let entries = ds.query(100, 100).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1, b"v3__");
    }

    #[test]
    fn test_correction_write_then_new_write() {
        let dir = temp_dir("correction_then_new");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"first").unwrap();
        ds.write(100, b"corrected_first").unwrap();
        ds.write(200, b"second").unwrap();

        let entries = ds.query(100, 200).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 100);
        assert_eq!(entries[0].1, b"corrected_first");
        assert_eq!(entries[1].0, 200);
        assert_eq!(entries[1].1, b"second");
    }

    #[test]
    fn test_correction_write_reopen_persistence() {
        let dir = temp_dir("correction_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();

            ds.write(100, b"original").unwrap();
            ds.write(100, b"corrected").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }
        // Reopen and verify
        let mut ds = DataSetInner::open(id, dir.clone()).unwrap();
        let entries = ds.query(100, 100).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1, b"corrected");
    }

    #[test]
    fn test_noncontinuous_mode_out_of_order_inserts_missing_entry() {
        let dir = temp_dir("noncontinuous_ooo_no_entry");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0, // non-continuous
            256 * 1024,
            4 * 1024,
            0,
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(100, b"first").unwrap();
        ds.write(150, b"second").unwrap();

        ds.write(120, b"middle").unwrap();
        assert_eq!(ds.read(120).unwrap(), Some((120, b"middle".to_vec())));
        assert_eq!(ds.latest_written_timestamp(), Some(150));
    }

    #[test]
    fn test_noncontinuous_mode_out_of_order_succeeds_with_existing_entry() {
        // In non-continuous mode, out-of-order write SUCCEEDS if an entry at
        // the target timestamp already exists. New data is appended; old data
        // becomes an orphan (invalid_record_count++).
        let dir = temp_dir("noncontinuous_ooo_with_entry");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0, // non-continuous
            256 * 1024,
            4 * 1024,
            0,
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(100, b"first").unwrap();
        ds.write(200, b"second").unwrap();
        // Out-of-order write at ts=100 (entry exists from earlier write)
        ds.write(100, b"updated_first").unwrap();

        assert_eq!(ds.latest_written_timestamp(), Some(200)); // unchanged
        let entries = ds.query(100, 200).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 100);
        assert_eq!(entries[0].1, b"updated_first");
        assert_eq!(entries[1].0, 200);
    }

    #[test]
    fn test_zero_and_negative_timestamps_are_valid() {
        let dir = temp_dir("ts_zero");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1,
            256 * 1024, // initial_data_segment_size
            4 * 1024,   // initial_index_segment_size
            0,          // retention_window
            0,          // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(-1, b"negative").unwrap();
        ds.write(0, b"zero").unwrap();

        assert_eq!(ds.latest_written_timestamp(), Some(0));
        assert_eq!(ds.read(-1).unwrap().unwrap().1, b"negative");
        assert_eq!(ds.read(0).unwrap().unwrap().1, b"zero");
    }

    #[test]
    fn test_out_of_order_write_overwrites_real_entry() {
        // Out-of-order write at an existing real entry succeeds: data is
        // appended to latest segment, index entry is updated in place, and
        // the old data segment's invalid_record_count is incremented.
        let dir = temp_dir("ooo_overwrite_real");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1, // continuous
            256 * 1024,
            4 * 1024,
            0,
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(100, b"first").unwrap();
        ds.write(150, b"last").unwrap();

        // Out-of-order at ts=100 (real entry); succeeds via out_of_order_write
        ds.write(100, b"updated_first").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(150)); // unchanged

        // Query should still return ts=100 and ts=150 with updated data
        let entries = ds.query(100, 150).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 100);
        assert_eq!(entries[0].1, b"updated_first");
        assert_eq!(entries[1].0, 150);
    }

    #[test]
    fn test_out_of_order_increments_invalid_record_count() {
        // Out-of-order writes that replace real data increment invalid_record_count
        // on the old data segment, and the count is persisted across reopen.
        let dir = temp_dir("ooo_invalid_count");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                1,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();

            ds.write(100, b"v1").unwrap();
            ds.write(200, b"latest").unwrap();

            // Two out-of-order writes at ts=100; each increments invalid_record_count
            ds.write(100, b"v2").unwrap();
            ds.write(100, b"v3").unwrap();

            // The old data segment (only one segment here, everything fits) should have
            // invalid_record_count = 2 after two out-of-order writes.
            {
                let seg = ds.segments.open_segments().last().unwrap();
                let seg = seg.read().unwrap();
                assert_eq!(
                    seg.invalid_record_count, 2,
                    "expected invalid_record_count=2, got {}",
                    seg.invalid_record_count
                );
            }

            ds.flush().unwrap();
            ds.close().unwrap();
        }
        // Reopen and verify the count persists. Trigger segment open via query.
        let mut ds2 = DataSetInner::open(id, dir).unwrap();
        // Query forces segment open; after open, invalid_record_count is read from file header.
        let entries = ds2.query(100, 200).unwrap();
        assert_eq!(entries.len(), 2); // ts=100 ("v3") and ts=200 ("latest")
        let seg2 = ds2.segments.open_segments().last().unwrap();
        assert_eq!(seg2.read().unwrap().invalid_record_count, 2);
    }

    #[test]
    fn test_continuous_backfill_not_found() {
        let dir = temp_dir("backfill_nofound");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1,
            256 * 1024, // initial_data_segment_size
            4 * 1024,   // initial_index_segment_size
            0,          // retention_window
            0,          // timestamp_units_per_seconds
        )
        .unwrap();

        // Write ts=1 (filler range is empty since latest=0)
        ds.write(1, b"first").unwrap();
        // Write ts=10 -> fillers for ts=2..9
        ds.write(10, b"last").unwrap();

        // Backfill at ts=2 (which IS a filler) should succeed
        ds.write(2, b"filled").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(10)); // unchanged

        // Verify 3 real entries
        let entries = ds.query(1, 10).unwrap();
        assert_eq!(entries.len(), 3);
    }

    #[test]
    fn test_continuous_open_recovery_latest_timestamp() {
        let dir = temp_dir("continuous_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };

        // Create and write
        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                1,
                256 * 1024, // initial_data_segment_size
                4 * 1024,   // initial_index_segment_size
                0,          // retention_window
                0,          // timestamp_units_per_seconds
            )
            .unwrap();
            ds.write(100, b"first").unwrap();
            ds.write(150, b"last").unwrap();
            ds.close().unwrap();
        }

        // Open and check latest_written_timestamp recovered
        let ds2 = DataSetInner::open(id, dir).unwrap();
        assert_eq!(ds2.latest_written_timestamp(), Some(150));
    }

    #[test]
    fn test_retention_window_no_reclaim_when_zero() {
        let dir = temp_dir("retention_no_reclaim");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0, // retention_window = 0 (no limit)
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        // Write old data, then idle-close all segments
        ds.write(100, b"old").unwrap();
        ds.flush().unwrap();
        ds.segments.idle_close_all().unwrap();
        ds.time_index.idle_close_all().unwrap();

        // Write new data to force different segment
        ds.write(200, b"new").unwrap();

        // reclaim should do nothing because retention_window = 0
        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert_eq!(reclaimed, 0);
        assert!(ds.retention_window() == 0);
    }

    #[test]
    fn test_retention_window_stored_and_roundtrip() {
        let dir = temp_dir("retention_stored");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        // data_segment_size=188 forces one record per segment (same as reclaim test).
        // retention_window=15 閳?threshold = latest_ts(30) - 15 = 15.
        let data_segment_size = 188u64;
        let ret = 15u64;
        let mut ds = DataSetInner::create(
            id.clone(),
            dir.clone(),
            data_segment_size,
            4096,
            0,
            0,
            data_segment_size,
            4096,
            ret,
            0,
        )
        .unwrap();
        assert_eq!(ds.retention_window(), ret);

        // Write 3 records, each forcing a new segment
        ds.write(10, &[0xAA; 32]).unwrap();
        ds.write(20, &[0xBB; 32]).unwrap();
        ds.write(30, &[0xCC; 32]).unwrap();

        // Segment 0 (max_ts=10): 10 < 15 閳?expired
        // Segment 1 (max_ts=20): 20 >= 15 閳?kept
        // Segment 2 (max_ts=30): 30 >= 15 閳?kept
        let data_dir = dir.join("data");
        let count_before = std::fs::read_dir(&data_dir).unwrap().count();
        assert_eq!(count_before, 3);

        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert_eq!(reclaimed, 1, "segment with max_ts=10 should be expired");

        let count_after = std::fs::read_dir(&data_dir).unwrap().count();
        assert_eq!(count_after, 2, "one segment file should be deleted");

        // Reopen and verify retention_window persists
        let ds2 = DataSetInner::open(id, dir).unwrap();
        assert_eq!(ds2.retention_window(), ret);
    }

    #[test]
    fn test_retention_reclaim_basic() {
        let dir = temp_dir("retention_basic");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        // retention = 50 (same unit as timestamps)
        let mut ds = DataSetInner::create(
            id.clone(),
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50,
            0,
        )
        .unwrap();

        // Write multiple records ALL within retention window of latest (200)
        // threshold = 200 - 50 = 150. All of [150, 200] must be queryable.
        ds.write(150, b"a").unwrap();
        ds.write(180, b"b").unwrap();
        ds.write(200, b"c").unwrap();

        assert_eq!(ds.latest_written_timestamp(), Some(200));

        // Query [150, 200]; clamp to [max(150,150)=150, 200]; 3 records
        let entries = ds.query(150, 200).unwrap();
        assert_eq!(entries.len(), 3);

        // Query [100, 200]; clamp to [max(100,150)=150, 200]; 3 records
        let entries_before = ds.query(100, 200).unwrap();
        assert_eq!(entries_before.len(), 3);

        // Single data segment with max_ts=200 >= threshold; no reclaim
        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert_eq!(reclaimed, 0);

        // After reclaim, still queryable
        let entries_after = ds.query(150, 200).unwrap();
        assert_eq!(entries_after.len(), 3);
    }

    #[test]
    fn test_retention_reclaim_removes_all_when_expired() {
        // This test confirms that when retention is 0 (no limit), nothing is reclaimed
        // regardless of how old the data is.
        let dir = temp_dir("retention_zero_no_reclaim");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id.clone(),
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0, // retention_window = 0
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(100, b"a").unwrap();
        ds.write(130, b"b").unwrap();
        ds.write(500, b"c").unwrap();

        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert_eq!(reclaimed, 0);

        let entries = ds.query(100, 500).unwrap();
        assert_eq!(entries.len(), 3);
    }

    #[test]
    fn test_retention_reclaim_actually_deletes_expired_segments() {
        let dir = temp_dir("retention_actual_reclaim");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        // data_segment_size=188, initial=188: each 32-byte record fills one segment.
        // total_needed = BLOCK_HEADER_SIZE(16) + RECORD_OVERHEAD(12) + 32 = 60.
        // Available = 188 - 124 = 64 >= 60 (fits), but 2nd record triggers rollover.
        let data_segment_size = 188u64;
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            data_segment_size,
            4096,              // index_segment_size
            0,                 // compress_level
            0,                 // index_continuous
            data_segment_size, // initial = segment_size
            4096,              // initial_index_segment_size
            15,                // retention_window: threshold = latest_ts - 15
            0,                 // timestamp_units_per_seconds
        )
        .unwrap();

        // Write 3 records, each forcing a new segment
        ds.write(10, &[0xAA; 32]).unwrap();
        ds.write(20, &[0xBB; 32]).unwrap();
        ds.write(30, &[0xCC; 32]).unwrap();

        let data_dir = dir.join("data");
        let count_before = std::fs::read_dir(&data_dir).unwrap().count();
        assert_eq!(count_before, 3, "should have 3 data segment files");

        // retention_threshold = 30 - 15 = 15
        // Segment 0 (max_ts=10): 10 < 15 閳?expired, deleted
        // Segment 1 (max_ts=20): 20 >= 15 閳?kept
        // Segment 2 (max_ts=30): 30 >= 15 閳?kept
        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert_eq!(reclaimed, 1, "exactly 1 segment should be reclaimed");

        let count_after = std::fs::read_dir(&data_dir).unwrap().count();
        assert_eq!(
            count_after, 2,
            "should have 2 data segment files after reclaim"
        );

        // Verify the correct segment was deleted (segment at offset 0)
        let expired_path = data_dir.join(format!("{:020}", 0));
        assert!(
            !expired_path.exists(),
            "expired segment file should be physically deleted"
        );

        // Verify remaining segments are still present
        assert!(
            data_dir.join(format!("{:020}", data_segment_size)).exists(),
            "segment at offset {} should remain",
            data_segment_size
        );
        assert!(
            data_dir
                .join(format!("{:020}", data_segment_size * 2))
                .exists(),
            "segment at offset {} should remain",
            data_segment_size * 2
        );
    }

    #[test]
    fn test_scale_unix_seconds_uses_requested_units() {
        assert_eq!(scale_unix_seconds(123, 0).unwrap(), 123);
        assert_eq!(scale_unix_seconds(123, 1).unwrap(), 123);
        assert_eq!(scale_unix_seconds(123, 1_000).unwrap(), 123_000);
    }

    #[test]
    fn test_scale_unix_seconds_overflow_is_invalid_data() {
        assert!(matches!(
            scale_unix_seconds(i64::MAX, u64::MAX),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            scale_unix_seconds(i64::MAX, 2),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn test_scale_unix_seconds_pre_epoch_is_invalid_data() {
        assert!(matches!(
            scale_unix_seconds(-1, 1_000),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn test_wall_clock_expired_write_rejected_without_latest_history() {
        let dir = temp_dir("wallclock_expired_write");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50_000, // retention_window
            1_000,  // timestamp_units_per_seconds
        )
        .unwrap();

        // No timestamp has been written, so the legacy threshold would be
        // "no limit"; the wall-clock floor (now * 1000 - 50_000) must reject ts 100.
        assert!(matches!(ds.write(100, b"old"), Err(TmslError::Expired(_))));

        let now_s = current_unix_seconds().unwrap();
        ds.write(now_s * 1_000, b"fresh").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(now_s * 1_000));
        assert!(matches!(ds.write(100, b"old"), Err(TmslError::Expired(_))));
    }

    #[test]
    fn test_wall_clock_reclaim_advances_persisted_floor() {
        let dir = temp_dir("wallclock_floor_persist");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id.clone(),
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50_000, // retention_window
            1_000,  // timestamp_units_per_seconds
        )
        .unwrap();

        let before_s = current_unix_seconds().unwrap();
        ds.write(before_s * 1_000, b"fresh").unwrap();
        assert_eq!(
            ds.dataset_state.snapshot().retention_floor,
            TIMESTAMP_MIN_SENTINEL,
            "no floor before reclaim"
        );

        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert_eq!(reclaimed, 0, "fresh record must not be reclaimed");

        let after_s = current_unix_seconds().unwrap();
        let floor = ds.dataset_state.snapshot().retention_floor;
        assert!(
            floor >= before_s * 1_000 - 50_000 && floor <= after_s * 1_000 - 50_000,
            "floor must equal the wall-clock candidate {floor}"
        );

        ds.close().unwrap();
        let reopened = DataSetInner::open(id, dir).unwrap();
        assert_eq!(reopened.dataset_state.snapshot().retention_floor, floor);
    }

    #[test]
    fn test_wall_clock_zero_window_keeps_floor_untouched() {
        let dir = temp_dir("wallclock_zero_window");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,     // retention_window = 0 (no limit)
            1_000, // timestamp_units_per_seconds
        )
        .unwrap();

        let now_s = current_unix_seconds().unwrap();
        ds.write(now_s * 1_000, b"x").unwrap();
        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert_eq!(reclaimed, 0);
        assert_eq!(
            ds.dataset_state.snapshot().retention_floor,
            TIMESTAMP_MIN_SENTINEL,
            "retention_window == 0 must never advance the floor"
        );
    }

    #[test]
    fn test_retention_reclaim_does_not_refresh_last_used_at() {
        let dir = temp_dir("retention_no_touch");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let data_segment_size = 188u64;
        let mut ds = DataSetInner::create(
            id,
            dir,
            data_segment_size,
            4096,
            0,
            0,
            data_segment_size,
            4096,
            15,
            0,
        )
        .unwrap();

        ds.write(10, &[0xAA; 32]).unwrap();
        ds.write(20, &[0xBB; 32]).unwrap();
        ds.write(30, &[0xCC; 32]).unwrap();
        let last_used_before_reclaim = ds.last_used_at();
        std::thread::sleep(std::time::Duration::from_millis(2));

        assert_eq!(ds.reclaim_expired_segments().unwrap(), 1);
        assert_eq!(ds.last_used_at(), last_used_before_reclaim);
    }

    #[test]
    fn test_retention_query_clamped() {
        let dir = temp_dir("retention_clamped");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50, // retention_window = 50
            0,  // timestamp_units_per_seconds
        )
        .unwrap();

        // Write old ts=100, then new ts=200
        ds.write(100, b"old").unwrap();
        ds.write(200, b"new").unwrap();

        // threshold = 200 - 50 = 150
        // Query [100, 200] should be clamped to [150, 200], returning only 1 record
        let entries = ds.query(100, 200).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, 200);

        // Query entirely within expired range; empty
        let empty = ds.query(50, 130).unwrap();
        assert!(empty.is_empty());

        // Query fully within valid range
        let valid = ds.query(180, 200).unwrap();
        assert_eq!(valid.len(), 1);
    }

    #[test]
    fn test_retention_read_expired_returns_none() {
        let dir = temp_dir("retention_read_expired");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50,
            0,
        )
        .unwrap();

        ds.write(100, b"old").unwrap();
        ds.write(200, b"new").unwrap();

        assert!(ds.read(100).unwrap().is_none());
        assert_eq!(ds.read(200).unwrap().unwrap().1, b"new");
    }

    #[test]
    fn test_retention_read_entry_at_index_is_unchecked_after_entry_filter() {
        let dir = temp_dir("retention_read_entry_expired");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50,
            0,
        )
        .unwrap();

        ds.write(100, b"old").unwrap();
        let old_entry = ds.time_index.find_entry(100).unwrap().unwrap();
        ds.write(200, b"new").unwrap();

        assert!(ds.read(100).unwrap().is_none());
        assert_eq!(
            ds.read_entry_at_index(&old_entry).unwrap(),
            (100, b"old".to_vec())
        );
    }

    #[test]
    fn test_retention_delete_expired_rejected() {
        let dir = temp_dir("retention_delete_expired");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50,
            0,
        )
        .unwrap();

        ds.write(100, b"old").unwrap();
        ds.write(200, b"new").unwrap();

        let err = ds.delete(100).unwrap_err();
        assert!(matches!(err, TmslError::Expired(_)));
        assert!(ds.read(100).unwrap().is_none());
    }

    #[test]
    fn test_retention_out_of_order_rewrite_expired_rejected() {
        let dir = temp_dir("retention_ooo_expired");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            50,
            0,
        )
        .unwrap();

        ds.write(100, b"old").unwrap();
        ds.write(200, b"new").unwrap();

        let err = ds.write(100, b"rewrite").unwrap_err();
        assert!(matches!(err, TmslError::Expired(_)));
        assert!(ds.read(100).unwrap().is_none());
    }

    #[test]
    fn test_delete_existing_entry() {
        let dir = temp_dir("delete_existing");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"a").unwrap();
        ds.write(200, b"b").unwrap();

        ds.delete(100).unwrap();

        // Query should return only ts=200
        let entries = ds.query(100, 200).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, 200);
        assert_eq!(entries[0].1, b"b");
    }

    #[test]
    fn test_delete_filler_entry_error() {
        // In continuous mode, a filler position has no real data.
        // Delete should reject it with NotFound.
        let dir = temp_dir("delete_filler");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1, // continuous
            256 * 1024,
            4 * 1024,
            0,
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(1, b"first").unwrap();
        ds.write(5, b"last").unwrap();
        // ts=3 is a filler
        let result = ds.delete(3);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("filler"),
            "expected filler error"
        );
    }

    #[test]
    fn test_delete_nonexistent_error() {
        let dir = temp_dir("delete_nonexistent");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"a").unwrap();
        ds.write(200, b"b").unwrap();

        let result = ds.delete(999);
        assert!(result.is_err());
    }

    #[test]
    fn test_delete_idempotent_error() {
        // Deleting the same timestamp twice; second delete errors.
        let dir = temp_dir("delete_idempotent");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"a").unwrap();
        ds.delete(100).unwrap();

        // Second delete on same timestamp should fail
        let result = ds.delete(100);
        assert!(result.is_err());
    }

    #[test]
    fn test_delete_increments_invalid_record_count() {
        let dir = temp_dir("delete_increments_count");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"a").unwrap();
        ds.write(200, b"b").unwrap();
        ds.write(300, b"c").unwrap();

        ds.delete(100).unwrap();
        ds.delete(200).unwrap();

        // Both deletes target the same segment; count = 2
        let seg = ds.segments.open_segments().last().unwrap();
        assert_eq!(seg.read().unwrap().invalid_record_count, 2);

        // Only ts=300 should remain queryable
        let entries = ds.query(100, 300).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, 300);
    }

    #[test]
    fn test_delete_then_out_of_order_rewrite() {
        // After delete(ts), rewrite at ts becomes out-of-order; replaces filler.
        // invalid_record_count should NOT increase on the rewrite (filler to real).
        let dir = temp_dir("delete_then_ooo");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        // Continuous: writes ts=100 and ts=150 with filler in between
        ds.write(100, b"first").unwrap();
        ds.write(150, b"last").unwrap();

        ds.delete(100).unwrap();
        // After delete: entry at 100 is filler, invalid_record_count=1

        // Rewrite at ts=100: out-of-order, replaces filler (FILLER to real):
        // invalid_record_count unchanged
        ds.write(100, b"replaced").unwrap();

        {
            let seg = ds.segments.open_segments().last().unwrap();
            let seg = seg.read().unwrap();
            assert_eq!(
                seg.invalid_record_count, 1,
                "expected 1, got {}",
                seg.invalid_record_count
            );
        }

        let entries = ds.query(100, 150).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 100);
        assert_eq!(entries[0].1, b"replaced");
    }

    #[test]
    fn test_delete_persists_across_reopen() {
        let dir = temp_dir("delete_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();
            ds.write(100, b"a").unwrap();
            ds.write(200, b"b").unwrap();
            ds.delete(100).unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }
        // Reopen
        let mut ds2 = DataSetInner::open(id, dir).unwrap();
        let entries = ds2.query(100, 200).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, 200);

        // Reopened segment should preserve invalid_record_count
        let seg2 = ds2.segments.open_segments().last().unwrap();
        assert_eq!(seg2.read().unwrap().invalid_record_count, 1);
    }

    #[test]
    fn test_correction_write_preserves_pending_after_reopen() {
        // close/open preserves pending raw state, so same-timestamp correction can
        // still overwrite in place after reopen.
        let dir = temp_dir("correction_pending_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();
            ds.write(100, b"original").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }
        {
            let mut ds = DataSetInner::open(id, dir.clone()).unwrap();
            ds.write(100, b"corrected").unwrap();

            // Query should return the corrected data
            let entries = ds.query(100, 100).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].0, 100);
            assert_eq!(entries[0].1, b"corrected");

            // latest_written_timestamp unchanged
            assert_eq!(ds.latest_written_timestamp(), Some(100));

            let seg = ds.segments.open_segments().last().unwrap();
            assert_eq!(seg.read().unwrap().invalid_record_count, 0);
        }
    }

    #[test]
    fn test_correction_write_falls_back_on_compressed_block() {
        // When a correction write targets a SEALED+COMPRESSED single-record block,
        // in-place overwrite fails and falls back to an out-of-order write.
        let dir = temp_dir("correction_fallback_compressed");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        // Exceed the fixed block payload limit to force a compressed single-record block.
        let compressible = vec![0xAB_u8; 300_000];
        ds.write(100, &compressible).unwrap();

        // Correction write at ts=100 targets a SEALED+COMPRESSED block and falls back.
        let corrected = vec![0xCD_u8; 300_100];
        ds.write(100, &corrected).unwrap();

        // Query should return the corrected data
        let entries = ds.query(100, 100).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1, corrected);

        // latest_written_timestamp unchanged
        assert_eq!(ds.latest_written_timestamp(), Some(100));

        // invalid_record_count should be 1 (old data orphaned)
        let seg = ds.segments.open_segments().last().unwrap();
        assert_eq!(seg.read().unwrap().invalid_record_count, 1);
    }

    #[test]
    fn test_correction_fallback_invalidates_cached_compressed_block() {
        let mut ds = make_cache_dataset("cache_correction_fallback");
        let cache = BlockCache::new(1024 * 1024);
        let original = vec![0xAB_u8; 300_000];
        let corrected = vec![0xCD_u8; 300_100];

        ds.write(100, &original).unwrap();
        assert_eq!(
            ds.read_with_cache(100, Some(&cache)).unwrap().unwrap().1,
            original
        );
        assert_eq!(cache.stats().entry_count, 1);

        ds.write_with_cache(100, &corrected, Some(&cache)).unwrap();

        assert_eq!(cache.stats().entry_count, 0);
        assert_eq!(ds.read(100).unwrap().unwrap().1, corrected);
    }

    #[test]
    fn test_out_of_order_invalidates_cached_compressed_block() {
        let mut ds = make_cache_dataset("cache_out_of_order");
        let cache = BlockCache::new(1024 * 1024);
        let original = vec![0xAB_u8; 300_000];
        let updated = vec![0xEF_u8; 300_100];

        ds.write(100, &original).unwrap();
        ds.write(200, b"latest").unwrap();
        assert_eq!(
            ds.read_with_cache(100, Some(&cache)).unwrap().unwrap().1,
            original
        );
        assert_eq!(cache.stats().entry_count, 1);

        ds.write_with_cache(100, &updated, Some(&cache)).unwrap();

        assert_eq!(cache.stats().entry_count, 0);
        assert_eq!(ds.read(100).unwrap().unwrap().1, updated);
    }

    #[test]
    fn test_delete_invalidates_cached_compressed_block() {
        let mut ds = make_cache_dataset("cache_delete");
        let cache = BlockCache::new(1024 * 1024);
        let original = vec![0xAB_u8; 300_000];

        ds.write(100, &original).unwrap();
        assert_eq!(
            ds.read_with_cache(100, Some(&cache)).unwrap().unwrap().1,
            original
        );
        assert_eq!(cache.stats().entry_count, 1);

        ds.delete_with_cache(100, Some(&cache)).unwrap();

        assert_eq!(cache.stats().entry_count, 0);
        assert!(ds.read(100).unwrap().is_none());
    }

    #[test]
    fn test_correction_write_fallback_reopen_persistence() {
        // Correction-write fallback result must persist across close+reopen.
        let dir = temp_dir("correction_fallback_persist");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        // Phase 1: write multiple records, then close
        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();
            ds.write(100, b"first").unwrap();
            ds.write(200, b"last").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }
        // Phase 2: reopen and rewrite ts=100. This is out-of-order because latest is 200.
        {
            let mut ds = DataSetInner::open(id.clone(), dir.clone()).unwrap();
            ds.write(100, b"corrected_100").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }
        // Phase 3: reopen and verify
        {
            let mut ds = DataSetInner::open(id, dir).unwrap();
            let entries = ds.query(100, 200).unwrap();
            assert_eq!(entries.len(), 2);
            assert_eq!(entries[0].0, 100);
            assert_eq!(entries[0].1, b"corrected_100");
            assert_eq!(entries[1].0, 200);
            assert_eq!(entries[1].1, b"last");

            let invalid_count: u64 = ds
                .segments
                .open_segments()
                .map(|seg| seg.read().unwrap().invalid_record_count)
                .sum();
            assert_eq!(invalid_count, 1);
        }
    }

    #[test]
    fn test_read_found() {
        let dir = temp_dir("read_found");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"hello").unwrap();
        ds.write(200, b"world").unwrap();

        // Read existing timestamp
        let result = ds.read(100).unwrap();
        assert!(result.is_some());
        let (ts, data) = result.unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"hello");

        // Read second timestamp
        let result = ds.read(200).unwrap();
        assert!(result.is_some());
        let (ts, data) = result.unwrap();
        assert_eq!(ts, 200);
        assert_eq!(data, b"world");
    }

    #[test]
    fn test_read_not_found() {
        let dir = temp_dir("read_not_found");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"hello").unwrap();

        // Read non-existent timestamp; None
        let result = ds.read(999).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_read_deleted_returns_none() {
        let dir = temp_dir("read_deleted");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"hello").unwrap();
        ds.write(200, b"world").unwrap();

        // Delete ts=100
        ds.delete(100).unwrap();

        // Read deleted timestamp; None (filler)
        let result = ds.read(100).unwrap();
        assert!(result.is_none());

        // Other timestamp still readable
        let result = ds.read(200).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().1, b"world");
    }

    #[test]
    fn test_read_continuous_filler_returns_none() {
        let dir = temp_dir("read_continuous_filler");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            1, // continuous mode
            256 * 1024,
            4 * 1024,
            0,
            0, // timestamp_units_per_seconds
        )
        .unwrap();

        ds.write(100, b"hello").unwrap();
        ds.write(110, b"world").unwrap();
        ds.flush().unwrap();

        // Filler positions (101..109); None
        let result = ds.read(105).unwrap();
        assert!(result.is_none());

        // Real positions (100, 110); Some
        let result = ds.read(100).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().1, b"hello");

        let result = ds.read(110).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().1, b"world");
    }

    #[test]
    fn test_read_after_reopen() {
        let dir = temp_dir("read_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };

        // Phase 1: write + close
        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();
            ds.write(100, b"persistent").unwrap();
            ds.write(200, b"data").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }

        // Phase 2: reopen and read
        {
            let mut ds = DataSetInner::open(id, dir).unwrap();

            let result = ds.read(100).unwrap();
            assert!(result.is_some());
            assert_eq!(result.unwrap().1, b"persistent");

            let result = ds.read(200).unwrap();
            assert!(result.is_some());
            assert_eq!(result.unwrap().1, b"data");

            let result = ds.read(999).unwrap();
            assert!(result.is_none());
        }
    }

    #[test]
    fn test_latest_written_timestamp_after_writes() {
        let dir = temp_dir("latest_ts_writes");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        // Empty dataset
        assert_eq!(ds.latest_written_timestamp(), Some(i64::MIN));

        // First write sets latest
        ds.write(100, b"a").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(100));

        ds.write(150, b"b").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(150));

        // Correction write at 150 (== latest) keeps latest unchanged
        ds.write(150, b"corrected").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(150));

        // Out-of-order write at an existing timestamp keeps latest unchanged
        ds.write(100, b"ooo_at_100").unwrap();
        assert_eq!(ds.latest_written_timestamp(), Some(150));
    }

    #[test]
    fn test_latest_written_timestamp_after_reopen() {
        let dir = temp_dir("latest_ts_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };

        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();
            ds.write(100, b"a").unwrap();
            ds.write(250, b"b").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }

        // Reopen; latest_written_timestamp recovered from index
        {
            let ds = DataSetInner::open(id, dir).unwrap();
            assert_eq!(ds.latest_written_timestamp(), Some(250));
        }
    }

    #[test]
    fn test_read_latest_empty_dataset_and_minus_one_is_exact() {
        let dir = temp_dir("read_minus_one_empty");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        assert_eq!(ds.latest_written_timestamp(), Some(i64::MIN));
        assert!(ds.read_latest().unwrap().is_none());
        assert!(ds.read(-1).unwrap().is_none());
    }

    #[test]
    fn test_signed_timestamps_and_read_latest() {
        let dir = temp_dir("read_minus_one_latest");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id,
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(-1, b"minus-one").unwrap();
        ds.write(0, b"zero").unwrap();
        ds.write(300, b"latest").unwrap();

        let (ts, data) = ds.read(-1).unwrap().unwrap();
        assert_eq!(ts, -1);
        assert_eq!(data, b"minus-one");

        let (ts, data) = ds.read(0).unwrap().unwrap();
        assert_eq!(ts, 0);
        assert_eq!(data, b"zero");

        let (ts, data) = ds.read_latest().unwrap().unwrap();
        assert_eq!(ts, 300);
        assert_eq!(data, b"latest");
        assert_eq!(ds.latest_written_timestamp(), Some(300));
    }

    #[test]
    fn test_read_latest_after_delete_latest() {
        // After deleting the latest, latest_written_timestamp still points to it
        // but the index entry is a filler, so read_latest returns None.
        let dir = temp_dir("read_minus_one_deleted_latest");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            id.clone(),
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();

        ds.write(100, b"first").unwrap();
        ds.write(200, b"later").unwrap();
        ds.delete(200).unwrap();

        assert_eq!(ds.latest_written_timestamp(), Some(200));
        assert!(ds.read_latest().unwrap().is_none());

        // Earlier record still reachable via explicit timestamp
        let r = ds.read(100).unwrap().unwrap();
        assert_eq!(r.1, b"first");

        ds.close().unwrap();

        let mut reopened = DataSetInner::open(id, dir).unwrap();
        assert_eq!(reopened.latest_written_timestamp(), Some(200));
        assert!(reopened.read_latest().unwrap().is_none());
    }

    #[test]
    fn test_retention_with_epoch_second_timestamps() {
        // Validates retention semantics using realistic Unix-epoch-second timestamps.
        // retention_window is in timestamp units; when timestamps are epoch seconds,
        // the window must also be in seconds.
        let dir = temp_dir("retention_epoch_secs");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let data_segment_size = 188u64;
        let retention_window = 86_400u64; // 1 day in seconds
        let mut ds = DataSetInner::create(
            id.clone(),
            dir.clone(),
            data_segment_size,
            4096,
            0,
            0,
            data_segment_size,
            4096,
            retention_window,
            0,
        )
        .unwrap();

        // Day 1 (Nov 14 2023 ~10:00 UTC)
        let day1 = 1_700_000_000i64;
        ds.write(day1, &[0xAA; 32]).unwrap();

        // Day 2 (Nov 15 2023 ~10:00 UTC)
        let day2 = day1 + 86_400;
        ds.write(day2, &[0xBB; 32]).unwrap();

        // Day 3 (Nov 16 2023 ~10:00 UTC)
        let day3 = day2 + 86_400;
        ds.write(day3, &[0xCC; 32]).unwrap();

        // threshold = latest(=day3) - 86400 = day2
        // day1 segment has max_ts = day1 < day2 閳?expired
        let reclaimed = ds.reclaim_expired_segments().unwrap();
        assert!(reclaimed >= 1, "day-1 segment should be expired");

        // Reopen and verify day-1 data is gone but day-2 and day-3 survive
        let mut ds2 = DataSetInner::open(id, dir).unwrap();
        assert!(
            ds2.read(day1).unwrap().is_none(),
            "day-1 data should be reclaimed"
        );
        assert!(
            ds2.read(day2).unwrap().is_some(),
            "day-2 data should survive"
        );
        assert!(
            ds2.read(day3).unwrap().is_some(),
            "day-3 data should survive"
        );
    }

    #[test]
    fn test_read_latest_after_reopen_and_minus_one_is_exact() {
        let dir = temp_dir("read_minus_one_reopen");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };

        {
            let mut ds = DataSetInner::create(
                id.clone(),
                dir.clone(),
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                256 * 1024,
                4 * 1024,
                0,
                0,
            )
            .unwrap();
            ds.write(-1, b"minus-one").unwrap();
            ds.write(100, b"a").unwrap();
            ds.write(500, b"latest").unwrap();
            ds.flush().unwrap();
            ds.close().unwrap();
        }

        {
            let mut ds = DataSetInner::open(id, dir).unwrap();
            assert_eq!(ds.latest_written_timestamp(), Some(500));

            let r = ds.read(-1).unwrap().unwrap();
            assert_eq!(r.0, -1);
            assert_eq!(r.1, b"minus-one");

            let r = ds.read_latest().unwrap().unwrap();
            assert_eq!(r.0, 500);
            assert_eq!(r.1, b"latest");
        }
    }

    fn create_with_index_data_size(
        name: &str,
        index_data_size: u32,
        index_continuous: u8,
    ) -> (DataSetKey, PathBuf, DataSetInner) {
        let dir = temp_dir(name);
        let id = DataSetKey {
            name: name.into(),
            dataset_type: "data".into(),
        };
        let ds = DataSetInner::create_with_compression(
            id.clone(),
            dir.clone(),
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            index_continuous,
            256 * 1024,
            4 * 1024,
            0,
            0,
            false,
            index_data_size,
            0,
        )
        .unwrap();
        (id, dir, ds)
    }

    fn create_with_index_data_and_data_segment_size(
        name: &str,
        index_data_size: u32,
        index_continuous: u8,
        data_segment_size: u64,
        initial_data_segment_size: u64,
    ) -> (DataSetKey, PathBuf, DataSetInner) {
        let dir = temp_dir(name);
        let id = DataSetKey {
            name: name.into(),
            dataset_type: "data".into(),
        };
        let ds = DataSetInner::create_with_compression(
            id.clone(),
            dir.clone(),
            data_segment_size,
            4 * 1024 * 1024,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            index_continuous,
            initial_data_segment_size,
            4 * 1024,
            0,
            0,
            false,
            index_data_size,
            0,
        )
        .unwrap();
        (id, dir, ds)
    }

    fn create_with_index_layout(
        name: &str,
        index_data_size: u32,
        index_continuous: u8,
        index_segment_size: u64,
        retention_window: u64,
    ) -> (DataSetKey, PathBuf, DataSetInner) {
        let dir = temp_dir(name);
        let id = DataSetKey {
            name: name.into(),
            dataset_type: "data".into(),
        };
        let ds = DataSetInner::create_with_compression(
            id.clone(),
            dir.clone(),
            64 * 1024 * 1024,
            index_segment_size,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            index_continuous,
            256 * 1024,
            index_segment_size,
            retention_window,
            0,
            false,
            index_data_size,
            0,
        )
        .unwrap();
        (id, dir, ds)
    }

    #[test]
    fn test_index_data_size_roundtrip_and_reopen() {
        let (id, dir, mut ds) = create_with_index_data_size("index_data_size_reopen", 16, 0);
        ds.write(100, b"a").unwrap();
        ds.write(200, b"bb").unwrap();
        ds.write(200, b"corrected").unwrap();
        ds.flush().unwrap();
        drop(ds);

        let mut reopened = DataSetInner::open(id, dir).unwrap();
        assert_eq!(reopened.inspect().unwrap().info.index_data_size, 16);
        assert_eq!(reopened.read(100).unwrap().unwrap().1, b"a");
        assert_eq!(reopened.read(200).unwrap().unwrap().1, b"corrected");

        // Same-index-segment correction after lazy close/reopen.
        reopened.time_index.idle_close_all().unwrap();
        reopened.write(200, b"again").unwrap();
        assert_eq!(reopened.read(200).unwrap().unwrap().1, b"again");
    }

    #[test]
    fn test_delete_and_reinsert_with_custom_index_bytes() {
        let (_id, _dir, mut ds) =
            create_with_index_data_size("index_data_size_delete_reinsert", 16, 1);
        ds.write(100, b"a").unwrap();
        ds.write(200, b"b").unwrap();
        ds.write(300, b"c").unwrap();
        ds.delete(200).unwrap();
        assert!(ds.read(200).unwrap().is_none());
        ds.out_of_order_write(200, b"reinserted", None).unwrap();
        assert_eq!(ds.read(200).unwrap().unwrap().1, b"reinserted");
        assert_eq!(ds.read(300).unwrap().unwrap().1, b"c");
    }

    #[test]
    fn test_index_filter_bulk_projection_attempts_and_index_entries() {
        use crate::query::test_hooks;
        use crate::{CompiledIndexFilter, IndexFilterValue};

        let (_id, _dir, mut ds) = create_with_index_data_size("index_filter_bulk_projection", 4, 1);
        ds.write_with_index_data(100, b"a", &10u32.to_le_bytes())
            .unwrap();
        ds.write_with_index_data(101, b"bb", &20u32.to_le_bytes())
            .unwrap();
        ds.write_with_index_data(102, b"ccc", &10u32.to_le_bytes())
            .unwrap();
        ds.write_with_index_data(103, b"dddd", &20u32.to_le_bytes())
            .unwrap();

        let filter =
            CompiledIndexFilter::compile(&vec![("<I0".to_string(), IndexFilterValue::U64(10))], 4)
                .unwrap();

        test_hooks::reset_projection_attempts();
        let entries = ds
            .query_index_entries_with_index_filter(100, 103, &filter)
            .unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.timestamp)
                .collect::<Vec<_>>(),
            vec![100, 102]
        );
        assert_eq!(test_hooks::projection_attempts(), 0);

        test_hooks::reset_projection_attempts();
        assert_eq!(
            ds.query_with_index_filter(100, 103, &filter).unwrap(),
            vec![(100, b"a".to_vec()), (102, b"ccc".to_vec())]
        );
        assert_eq!(test_hooks::projection_attempts(), 2);

        test_hooks::reset_projection_attempts();
        assert_eq!(
            ds.query_length_with_index_filter(100, 103, &filter)
                .unwrap(),
            vec![(100, 1u32), (102, 3u32)]
        );
        assert_eq!(test_hooks::projection_attempts(), 2);

        test_hooks::reset_projection_attempts();
        assert_eq!(
            ds.query_exist_with_index_filter(100, 103, &filter).unwrap(),
            vec![0b0000_0101]
        );
        assert_eq!(test_hooks::projection_attempts(), 0);

        let rejected =
            CompiledIndexFilter::compile(&vec![("<I0".to_string(), IndexFilterValue::U64(999))], 4)
                .unwrap();
        test_hooks::reset_projection_attempts();
        assert!(ds
            .query_with_index_filter(100, 103, &rejected)
            .unwrap()
            .is_empty());
        assert!(ds
            .query_length_with_index_filter(100, 103, &rejected)
            .unwrap()
            .is_empty());
        assert!(ds
            .query_index_entries_with_index_filter(100, 103, &rejected)
            .unwrap()
            .is_empty());
        assert_eq!(test_hooks::projection_attempts(), 0);

        let (_other_id, _other_dir, mut other) =
            create_with_index_data_size("index_filter_width_mismatch", 2, 1);
        assert!(matches!(
            other.query_index_entries_with_index_filter(200, 199, &filter),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn filtered_index_entries_and_exist_match_cursor_reference() {
        use crate::{CompiledIndexFilter, IndexFilterValue};

        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::INDEX_HEADER_SIZE + stride * 3;
        let (_id, _dir, mut ds) = create_with_index_layout(
            "filtered_exist_cursor_equivalent",
            4,
            1,
            index_segment_size,
            0,
        );
        for ts in 100..=107 {
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            ds.write_with_index_data(ts, b"x", &value.to_le_bytes())
                .unwrap();
        }
        let filter =
            CompiledIndexFilter::compile(&vec![("<I0".to_string(), IndexFilterValue::U64(10))], 4)
                .unwrap();
        assert!(ds.time_index.open_len() >= 2);

        let mut reference = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some(entry) = ds
            .next_filtered_query_entry(107, &mut cursor, &mut next_ts, &filter)
            .unwrap()
        {
            reference.push(entry);
        }
        let entries = ds
            .query_index_entries_with_index_filter(100, 107, &filter)
            .unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.timestamp)
                .collect::<Vec<_>>(),
            reference
                .iter()
                .map(|entry| entry.timestamp)
                .collect::<Vec<_>>()
        );

        let mut expected_bitmap = vec![0u8; (107 - 100 + 1usize).div_ceil(8)];
        for entry in &reference {
            let offset = (entry.timestamp - 100) as usize;
            expected_bitmap[offset / 8] |= 1 << (offset % 8);
        }
        assert_eq!(
            ds.query_exist_with_index_filter(100, 107, &filter).unwrap(),
            expected_bitmap
        );

        let (_id, _dir, mut retained) = create_with_index_layout(
            "filtered_exist_cursor_retention",
            4,
            1,
            index_segment_size,
            5,
        );
        for ts in 100..=110 {
            retained
                .write_with_index_data(ts, b"x", &10u32.to_le_bytes())
                .unwrap();
        }
        let entries = retained
            .query_index_entries_with_index_filter(0, 200, &filter)
            .unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.timestamp)
                .collect::<Vec<_>>(),
            vec![105, 106, 107, 108, 109, 110]
        );
        let bitmap = retained
            .query_exist_with_index_filter(0, 200, &filter)
            .unwrap();
        assert_eq!(bitmap.len(), (200 + 1usize).div_ceil(8));
        for ts in 100..=110 {
            let offset = ts as usize;
            let set = bitmap[offset / 8] & (1 << (offset % 8)) != 0;
            assert_eq!(set, ts >= 105, "bitmap bit {ts}");
        }

        let (_id, _dir, mut corrupt) =
            create_with_index_data_size("filtered_exist_cursor_corrupt", 4, 1);
        for ts in 100..=103 {
            corrupt
                .write_with_index_data(ts, b"x", &10u32.to_le_bytes())
                .unwrap();
        }
        match corrupt.time_index.index_segments.get(&100).unwrap() {
            crate::index::IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(1)
            }
            crate::index::IndexSegmentEntryState::Closed(_) => panic!("segment must be open"),
        }
        assert!(corrupt
            .query_index_entries_with_index_filter(100, 103, &filter)
            .is_err());
        assert!(corrupt
            .query_exist_with_index_filter(100, 103, &filter)
            .is_err());
    }

    #[test]
    fn query_exist_does_not_collect_intermediate_index_entries() {
        let (_id, _dir, mut ds) =
            create_with_index_data_size("query_exist_no_intermediate_collect", 0, 0);
        for ts in 100..=103 {
            ds.write(ts, b"x").unwrap();
        }

        crate::index::test_hooks::reset_intermediate_index_collections();
        assert_eq!(ds.query_exist(100, 103).unwrap(), vec![0b0000_1111]);
        assert_eq!(
            crate::index::test_hooks::intermediate_index_collections(),
            0,
            "query_exist must stream entries instead of collecting a Vec<IndexEntry>"
        );
    }

    #[test]
    fn query_exist_sparse_across_segments_sets_every_real_bit() {
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_exist_sparse_cross_segment", 0, 0, 128 + 16 * 4, 0);
        for ts in 100..=107 {
            ds.write(ts, b"x").unwrap();
        }
        assert_eq!(ds.query_exist(100, 107).unwrap(), vec![0xFF]);
    }

    #[test]
    fn query_exist_continuous_skips_fillers_across_segments() {
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_exist_continuous_fillers", 0, 1, 128 + 16 * 4, 0);
        ds.write(100, b"a").unwrap();
        ds.write(109, b"b").unwrap();
        // Fillers 101..=108 are skipped; only 100 and 109 contribute.
        assert_eq!(
            ds.query_exist(100, 109).unwrap(),
            vec![0b0000_0001, 0b0000_0010]
        );
    }

    #[test]
    fn query_exist_retention_keeps_bitmap_origin() {
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_exist_retention_origin", 0, 0, 4 * 1024 * 1024, 2);
        for ts in 100..=102 {
            ds.write(ts, b"x").unwrap();
        }
        let bitmap = ds.query_exist(50, 102).unwrap();
        assert_eq!(bitmap.len(), 7);
        assert_eq!(bitmap[..6], [0u8; 6]);
        assert_eq!(bitmap[6], 0b0001_1100);
    }

    #[test]
    fn query_exist_honors_range_boundaries() {
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_exist_boundaries", 0, 0, 4 * 1024 * 1024, 0);
        ds.write(100, b"a").unwrap();
        ds.write(102, b"b").unwrap();
        assert_eq!(ds.query_exist(100, 100).unwrap(), vec![0b0000_0001]);
        assert_eq!(ds.query_exist(101, 101).unwrap(), vec![0b0000_0000]);
        assert_eq!(ds.query_exist(99, 100).unwrap(), vec![0b0000_0010]);
        assert_eq!(ds.query_exist(102, 102).unwrap(), vec![0b0000_0001]);
        assert!(ds.query_exist(103, 102).unwrap().is_empty());
    }

    #[test]
    fn query_exist_skips_malformed_slot_and_keeps_following() {
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_exist_malformed_slot", 1, 0, 128 + 24 * 4, 0);
        for ts in 100..=102 {
            ds.write_with_index_data(ts, b"x", b"i").unwrap();
        }
        match ds.time_index.index_segments.get(&100).unwrap() {
            crate::index::IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(1)
            }
            _ => panic!("index segment should be open"),
        }
        // Slot 101 is malformed and skipped; slot 102 still contributes.
        assert_eq!(ds.query_exist(100, 102).unwrap(), vec![0b0000_0101]);
    }

    #[test]
    fn test_dataset_open_rejects_corrupt_discovered_index_segment() {
        let (id, dir, mut ds) = create_with_index_data_size("strict_index_load_dataset", 3, 0);
        ds.write(100, b"a").unwrap();
        ds.flush().unwrap();
        drop(ds);

        let start = numeric_index_files(&dir)[0];
        let path = dir.join("index").join(format!("{:020}", start));
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            // stride 24 for N=3; padding starts at 128 + 16 + 3.
            file.seek(SeekFrom::Start(128 + 16 + 3)).unwrap();
            file.write_all(&[1]).unwrap();
            file.sync_all().unwrap();
        }

        let err = DataSetInner::open(id, dir.clone()).err().unwrap();
        assert!(format!("{err}").contains("padding"), "err: {err}");
    }

    #[test]
    fn test_write_read_index_data_exact_and_nonaligned() {
        for continuous in [0u8, 1] {
            for size in [0u32, 3, 5] {
                let name = format!("index_data_exact_n{size}_c{continuous}");
                let (_id, _dir, mut ds) = create_with_index_data_size(&name, size, continuous);
                let custom = vec![0x5Au8; size as usize];

                ds.write_with_index_data(100, b"alpha", &custom).unwrap();
                let (ts, data, got) = ds.read_with_index_data(100).unwrap().unwrap();
                assert_eq!(ts, 100);
                assert_eq!(data, b"alpha");
                assert_eq!(got, custom);
                assert_eq!(got.len(), size as usize);

                // Ordinary point read still returns body only.
                assert_eq!(ds.read(100).unwrap().unwrap().1, b"alpha");

                if size > 0 {
                    // 0x5A is a legal value, distinct from an absent custom region.
                    assert!(got.iter().all(|b| *b == 0x5A));
                }

                assert!(ds.read_with_index_data(101).unwrap().is_none());
            }
        }
    }

    #[test]
    fn test_explicit_index_data_length_validation_has_no_side_effects() {
        let (_id, _dir, mut ds) = create_with_index_data_size("index_data_bad_len", 3, 0);
        ds.write_with_index_data(100, b"body", &[1, 2, 3]).unwrap();

        let err = ds
            .write_with_index_data(100, b"replaced", &[1, 2])
            .unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert_eq!(ds.read(100).unwrap().unwrap().1, b"body");
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![1, 2, 3]
        );

        let err = ds.write_with_index_data(200, b"new", &[]).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert!(ds.read(200).unwrap().is_none());

        // Empty append validates its explicit index length even though it is a no-op.
        let err = ds.append_with_index_data(100, b"", &[1, 2]).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert_eq!(ds.read(100).unwrap().unwrap().1, b"body");
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![1, 2, 3]
        );

        // N = 0 accepts only an empty slice.
        let (_id0, _dir0, mut zero) = create_with_index_data_size("index_data_bad_len_zero", 0, 0);
        assert!(zero.write_with_index_data(1, b"a", &[9]).is_err());
        zero.write_with_index_data(1, b"a", &[]).unwrap();
        assert!(zero.read_with_index_data(1).unwrap().unwrap().2.is_empty());
    }

    #[test]
    fn test_ordinary_writes_preserve_or_zero_custom_region() {
        let (_id, _dir, mut ds) = create_with_index_data_size("index_data_ordinary_preserve", 3, 0);
        ds.write_with_index_data(100, b"a", &[1, 2, 3]).unwrap();

        // Ordinary correction and same-timestamp append preserve real custom bytes.
        ds.write(100, b"corrected").unwrap();
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![1, 2, 3]
        );
        ds.append(100, b"!").unwrap();
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![1, 2, 3]
        );

        // Explicit same-timestamp append replaces, never concatenates.
        ds.append_with_index_data(100, b"?", &[4, 5, 6]).unwrap();
        let (_, data, custom) = ds.read_with_index_data(100).unwrap().unwrap();
        assert_eq!(data, b"corrected!?");
        assert_eq!(custom, vec![4, 5, 6]);

        // Explicit ordinary correction replaces too.
        ds.write_with_index_data(100, b"again", &[7, 8, 9]).unwrap();
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![7, 8, 9]
        );

        // New record from the ordinary API starts with zeroed custom bytes.
        ds.write(200, b"b").unwrap();
        assert_eq!(
            ds.read_with_index_data(200).unwrap().unwrap().2,
            vec![0, 0, 0]
        );
    }

    #[test]
    fn test_correction_in_place_and_fallback_replace_index_data() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_correction_c{continuous}");
            let (_id, _dir, mut ds) = create_with_index_data_size(&name, 4, continuous);

            // In-place correction of the pending tail block.
            ds.write_with_index_data(100, b"one", &[1, 1, 1, 1])
                .unwrap();
            ds.write_with_index_data(100, b"two", &[2, 2, 2, 2])
                .unwrap();
            let (_, data, custom) = ds.read_with_index_data(100).unwrap().unwrap();
            assert_eq!(data, b"two");
            assert_eq!(custom, vec![2, 2, 2, 2]);

            // A single-record block over BLOCK_MAX_SIZE is sealed and compressed,
            // forcing correction to fall back to an out-of-order rewrite.
            let big = vec![0xABu8; crate::BLOCK_MAX_SIZE as usize + 1];
            ds.write_with_index_data(200, &big, &[3, 3, 3, 3]).unwrap();
            ds.write_with_index_data(200, b"small", &[4, 4, 4, 4])
                .unwrap();
            let (_, data, custom) = ds.read_with_index_data(200).unwrap().unwrap();
            assert_eq!(data, b"small");
            assert_eq!(custom, vec![4, 4, 4, 4]);
        }
    }

    #[test]
    fn test_failed_append_does_not_update_index_data() {
        let (_id, _dir, mut ds) = create_with_index_data_size("index_data_failed_append", 3, 0);
        let big = vec![0xABu8; crate::BLOCK_MAX_SIZE as usize + 1];
        ds.write_with_index_data(100, &big, &[1, 2, 3]).unwrap();

        // The latest record lives in a sealed+compressed single-record block, so
        // appending in place fails after the prepared index update is dropped.
        assert!(ds.append_with_index_data(100, b"x", &[4, 5, 6]).is_err());
        let (_, data, custom) = ds.read_with_index_data(100).unwrap().unwrap();
        assert_eq!(data, big);
        assert_eq!(custom, vec![1, 2, 3]);
    }

    #[test]
    fn test_historical_upsert_replaces_index_data() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_historical_c{continuous}");
            let (_id, _dir, mut ds) = create_with_index_data_size(&name, 3, continuous);
            ds.write_with_index_data(100, b"first", &[1, 2, 3]).unwrap();
            ds.write_with_index_data(300, b"last", &[7, 8, 9]).unwrap();

            ds.write_with_index_data(200, b"middle", &[4, 5, 6])
                .unwrap();
            assert_eq!(ds.latest_written_timestamp(), Some(300));

            let (ts, data, custom) = ds.read_with_index_data(200).unwrap().unwrap();
            assert_eq!(ts, 200);
            assert_eq!(data, b"middle");
            assert_eq!(custom, vec![4, 5, 6]);
        }
    }

    #[test]
    fn test_append_with_index_data_rules() {
        let (_id, _dir, mut ds) = create_with_index_data_size("index_data_append_rules", 3, 0);
        ds.write_with_index_data(100, b"A", &[1, 2, 3]).unwrap();

        // Same timestamp, nonempty: payload concatenates, custom bytes replace.
        ds.append_with_index_data(100, b"B", &[4, 5, 6]).unwrap();
        let (_, data, custom) = ds.read_with_index_data(100).unwrap().unwrap();
        assert_eq!(data, b"AB");
        assert_eq!(custom, vec![4, 5, 6]);

        // Empty append is a no-op but still validates the explicit length.
        ds.append_with_index_data(100, b"", &[7, 8, 9]).unwrap();
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![4, 5, 6]
        );

        // Forward append creates a new record with the supplied bytes.
        ds.append_with_index_data(200, b"C", &[9, 8, 7]).unwrap();
        let (_, data, custom) = ds.read_with_index_data(200).unwrap().unwrap();
        assert_eq!(data, b"C");
        assert_eq!(custom, vec![9, 8, 7]);

        // Failed older append cannot mutate the index.
        assert!(ds.append_with_index_data(50, b"old", &[1, 1, 1]).is_err());
        assert!(ds.read_with_index_data(50).unwrap().is_none());
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![4, 5, 6]
        );
    }

    #[test]
    fn test_deleted_latest_index_data_and_reinsert() {
        let (_id, _dir, mut ds) = create_with_index_data_size("index_data_deleted_latest", 3, 1);
        ds.write_with_index_data(100, b"a", &[1, 1, 1]).unwrap();
        ds.write_with_index_data(200, b"b", &[2, 2, 2]).unwrap();
        ds.delete(200).unwrap();

        assert_eq!(ds.latest_written_timestamp(), Some(200));
        assert!(ds.read_with_index_data(200).unwrap().is_none());
        assert!(ds.read_latest_with_index_data().unwrap().is_none());

        // Deletion clears the slot's custom region; reinserting a real value
        // writes the explicit bytes.
        let (entry, cleared) = ds
            .time_index
            .find_entry_with_index_data(200)
            .unwrap()
            .unwrap();
        assert!(entry.is_filler());
        assert_eq!(cleared, vec![0, 0, 0]);

        ds.write_with_index_data(200, b"reinserted", &[3, 3, 3])
            .unwrap();
        let (_, data, custom) = ds.read_with_index_data(200).unwrap().unwrap();
        assert_eq!(data, b"reinserted");
        assert_eq!(custom, vec![3, 3, 3]);
    }

    #[test]
    fn test_point_reads_reject_record_timestamp_mismatch() {
        let (_id, _dir, mut ds) = create_with_index_data_size("point_read_ts_mismatch", 3, 0);
        ds.write_with_index_data(100, b"payload", &[1, 2, 3])
            .unwrap();
        let entry = ds.time_index.find_entry(100).unwrap().unwrap();

        // Forge a visible index entry that resolves to the ts=100 record while
        // claiming timestamp 101. `record_at` must reject the mismatch on every
        // point-read path, including the index-data lookup.
        ds.time_index
            .add_entry(101, entry.block_offset, entry.in_block_offset)
            .unwrap();

        assert!(ds.read(100).unwrap().is_some());
        assert!(matches!(ds.read(101), Err(TmslError::InvalidData(_))));
        assert!(matches!(
            ds.read_with_index_data(101),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            ds.read_length(101),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn test_retention_expiry_hides_index_data() {
        let dir = temp_dir("index_data_retention");
        let id = DataSetKey {
            name: "retention".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create_with_compression(
            id,
            dir,
            64 * 1024 * 1024,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            0,
            256 * 1024,
            4096,
            10, // threshold = latest - 10
            0,
            false,
            3,
            0,
        )
        .unwrap();

        ds.write_with_index_data(100, b"old", &[1, 2, 3]).unwrap();
        ds.write_with_index_data(200, b"new", &[4, 5, 6]).unwrap();

        assert!(ds.read_with_index_data(100).unwrap().is_none());
        assert!(ds.read(100).unwrap().is_none());
        let err = ds.write_with_index_data(100, b"x", &[7, 8, 9]).unwrap_err();
        assert!(matches!(err, TmslError::Expired(_)), "err: {err}");
        let (_, data, custom) = ds.read_with_index_data(200).unwrap().unwrap();
        assert_eq!(data, b"new");
        assert_eq!(custom, vec![4, 5, 6]);
    }

    #[test]
    fn test_reopen_preserves_nonaligned_index_data() {
        let (id, dir, mut ds) = create_with_index_data_size("index_data_reopen_nonaligned", 5, 0);
        ds.write_with_index_data(100, b"first", &[1, 2, 3, 4, 5])
            .unwrap();
        ds.write_with_index_data(200, b"second", &[9, 8, 7, 6, 5])
            .unwrap();
        ds.flush().unwrap();
        drop(ds);

        let mut reopened = DataSetInner::open(id.clone(), dir.clone()).unwrap();
        let (ts, data, custom) = reopened.read_with_index_data(100).unwrap().unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"first");
        assert_eq!(custom, vec![1, 2, 3, 4, 5]);
        assert_eq!(custom.len(), 5); // no alignment padding returned
        assert_eq!(
            reopened.read_latest_with_index_data().unwrap().unwrap().2,
            vec![9, 8, 7, 6, 5]
        );

        // Lazy-closed index segment reload still exposes exact custom bytes.
        reopened.time_index.idle_close_all().unwrap();
        assert_eq!(
            reopened.read_with_index_data(200).unwrap().unwrap().2,
            vec![9, 8, 7, 6, 5]
        );

        // Read-only reopen may read index data but must reject explicit writes.
        drop(reopened);
        let mut read_only = DataSetInner::open_read_only(id, dir).unwrap();
        read_only.set_runtime_context(DataSetRuntimeContext::read_only());
        assert_eq!(
            read_only.read_with_index_data(100).unwrap().unwrap().2,
            vec![1, 2, 3, 4, 5]
        );
        assert!(read_only
            .write_with_index_data(300, b"x", &[0, 0, 0, 0, 0])
            .is_err());
        assert!(read_only
            .append_with_index_data(100, b"x", &[0, 0, 0, 0, 0])
            .is_err());
    }

    fn mark_dataset_stale(ds: &DataSet) -> Instant {
        let stale = *ACTIVITY_START;
        ds.set_last_used_at_for_test(stale);
        stale
    }

    fn index_data_filter_4(bytes: [u8; 4]) -> CompiledIndexFilter {
        CompiledIndexFilter::compile(
            &vec![(
                "<I0".to_string(),
                crate::IndexFilterValue::U64(u32::from_le_bytes(bytes) as u64),
            )],
            4,
        )
        .unwrap()
    }

    fn make_hot_cache_dataset(name: &str) -> DataSet {
        let mut inner = make_cache_dataset(name);
        attach_cache(&mut inner, Arc::new(BlockCache::new(1024 * 1024)));
        let payload = [0xABu8; 20_000];
        for ts in 1..=20 {
            inner.write(ts, &payload).unwrap();
        }
        DataSet::new(inner)
    }

    fn make_index_data_dataset(name: &str) -> (DataSet, CompiledIndexFilter) {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 8;
        let (_id, _dir, inner) = create_with_index_layout(name, 4, 0, index_segment_size, 0);
        let ds = DataSet::new(inner);
        for ts in 100..=103 {
            ds.write_with_index_data(ts, b"data", &10u32.to_le_bytes())
                .unwrap();
        }
        let filter = index_data_filter_4(10u32.to_le_bytes());
        (ds, filter)
    }

    type BatchQueryOp<'a> = Box<dyn Fn(i64, i64) -> Result<usize> + 'a>;

    fn batch_query_ops<'a>(
        ds: &'a DataSet,
        filter: &'a CompiledIndexFilter,
    ) -> Vec<(&'static str, BatchQueryOp<'a>)> {
        vec![
            (
                "query",
                Box::new(move |start, end| ds.query(start, end).map(|v| v.len())),
            ),
            (
                "query_length",
                Box::new(move |start, end| ds.query_length(start, end).map(|v| v.len())),
            ),
            (
                "query_filtered",
                Box::new(move |start, end| {
                    ds.query_with_index_filter(start, end, filter)
                        .map(|v| v.len())
                }),
            ),
            (
                "query_length_filtered",
                Box::new(move |start, end| {
                    ds.query_length_with_index_filter(start, end, filter)
                        .map(|v| v.len())
                }),
            ),
        ]
    }

    fn corrupt_index_slot(ds: &DataSet, slot: usize) {
        let inner = ds.inner.lock().unwrap();
        match inner.time_index.index_segments.get(&100).unwrap() {
            crate::index::IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(slot)
            }
            crate::index::IndexSegmentEntryState::Closed(_) => panic!("segment must be open"),
        }
    }

    #[test]
    fn foreground_api_entry_refreshes_last_used_at_for_empty_missing_and_errors() {
        type Case<'a> = (&'a str, Box<dyn Fn() + 'a>);
        let (ds, filter) = make_index_data_dataset("foreground_entry_refresh");
        let cases: Vec<Case> = vec![
            (
                "query empty",
                Box::new(|| assert!(ds.query(200, 300).unwrap().is_empty())),
            ),
            (
                "query filtered empty",
                Box::new(|| {
                    assert!(ds
                        .query_with_index_filter(200, 300, &filter)
                        .unwrap()
                        .is_empty())
                }),
            ),
            (
                "count empty",
                Box::new(|| assert_eq!(ds.count(200, 300).unwrap(), 0)),
            ),
            (
                "read miss",
                Box::new(|| assert!(ds.read(999).unwrap().is_none())),
            ),
            (
                "read filtered miss",
                Box::new(|| assert!(ds.read_with_index_filter(999, &filter).unwrap().is_none())),
            ),
            (
                "write index data size error",
                Box::new(|| assert!(ds.write_with_index_data(101, b"x", &[1, 2]).is_err())),
            ),
            (
                "append order error",
                Box::new(|| assert!(ds.append(100, b"x").is_err())),
            ),
            (
                "delete missing error",
                Box::new(|| assert!(ds.delete(999).is_err())),
            ),
            (
                "write index data empty noop",
                Box::new(|| assert!(ds.write_index_data(100, 0, &[]).is_ok())),
            ),
        ];
        for (name, op) in &cases {
            let stale = mark_dataset_stale(&ds);
            op();
            assert!(ds.last_used_at() > stale, "{name} must refresh on entry");
        }
    }

    #[test]
    fn query_iter_creation_refreshes_and_progression_does_not_refresh_last_used_at() {
        use crate::segment::test_hooks as segment_hooks;

        let ds = make_hot_cache_dataset("query_iter_creation_refresh");
        let stale = mark_dataset_stale(&ds);
        let mut iter = ds.query_iter(1, 2).unwrap();
        assert!(ds.last_used_at() > stale, "iterator creation must refresh");

        let stale = mark_dataset_stale(&ds);
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 1);
        assert_eq!(ds.last_used_at(), stale, "iterator miss must not refresh");

        let stale = mark_dataset_stale(&ds);
        segment_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 2);
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 0);
        assert_eq!(
            ds.last_used_at(),
            stale,
            "iterator hot-cache hit must not refresh"
        );

        let stale = mark_dataset_stale(&ds);
        assert!(iter.next_entry().unwrap().is_none());
        assert_eq!(
            ds.last_used_at(),
            stale,
            "iterator exhausted next must not refresh"
        );
    }

    #[test]
    fn query_length_iter_creation_refreshes_and_progression_does_not_refresh_last_used_at() {
        use crate::segment::test_hooks as segment_hooks;

        let ds = make_hot_cache_dataset("query_length_iter_creation_refresh");
        let stale = mark_dataset_stale(&ds);
        let mut iter = ds.query_length_iter(1, 2).unwrap();
        assert!(ds.last_used_at() > stale, "iterator creation must refresh");

        let stale = mark_dataset_stale(&ds);
        assert_eq!(iter.next_entry().unwrap(), Some((1, 20_000)));
        assert_eq!(ds.last_used_at(), stale, "iterator miss must not refresh");

        let stale = mark_dataset_stale(&ds);
        segment_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap(), Some((2, 20_000)));
        assert_eq!(segment_hooks::find_or_open_segment_calls(), 0);
        assert_eq!(
            ds.last_used_at(),
            stale,
            "iterator hot-cache hit must not refresh"
        );

        let stale = mark_dataset_stale(&ds);
        assert!(iter.next_entry().unwrap().is_none());
        assert_eq!(
            ds.last_used_at(),
            stale,
            "iterator exhausted next must not refresh"
        );
    }

    #[test]
    fn batch_query_refreshes_last_used_at_on_entry_including_empty() {
        let (ds, filter) = make_index_data_dataset("batch_query_refresh_activity");
        let ops = batch_query_ops(&ds, &filter);

        for (name, op) in &ops {
            let stale = mark_dataset_stale(&ds);
            assert_eq!(op(200, 300).unwrap(), 0, "{name} empty");
            assert!(ds.last_used_at() > stale, "{name} empty must refresh");

            let stale = mark_dataset_stale(&ds);
            assert_eq!(op(100, 103).unwrap(), 4, "{name} batch");
            assert!(ds.last_used_at() > stale, "{name} batch must refresh");

            let stale = mark_dataset_stale(&ds);
            assert_eq!(op(100, 100).unwrap(), 1, "{name} exact");
            assert!(ds.last_used_at() > stale, "{name} exact must refresh");
        }
    }

    #[test]
    fn batch_query_refreshes_last_used_at_on_entry_including_error() {
        let (ds, filter) = make_index_data_dataset("batch_query_error_refresh");
        let ops = batch_query_ops(&ds, &filter);

        corrupt_index_slot(&ds, 1);
        for (name, op) in &ops {
            let stale = mark_dataset_stale(&ds);
            assert!(op(100, 103).is_err(), "{name} late error");
            assert!(ds.last_used_at() > stale, "{name} late error must refresh");
        }

        corrupt_index_slot(&ds, 0);
        for (name, op) in &ops {
            let stale = mark_dataset_stale(&ds);
            assert!(op(100, 103).is_err(), "{name} early error");
            assert!(ds.last_used_at() > stale, "{name} early error must refresh");
        }
    }

    fn bg_for_dataset_test(
        key: DataSetKey,
        ds: Arc<DataSet>,
        flush_queue: SegmentFlushQueue,
        idle_timeout: Duration,
    ) -> crate::bg::BackgroundTasks {
        let datasets = Arc::new(std::sync::RwLock::new(HashMap::from([(key, ds)])));
        crate::bg::BackgroundTasks::new(
            datasets,
            flush_queue,
            Arc::new(crate::journal::JournalManager::Disabled),
            Arc::new(BlockCache::new(0)),
            Duration::from_secs(3600),
            idle_timeout,
            Duration::from_secs(3600),
            0,
        )
    }

    #[test]
    fn bg_tick_closes_only_expired_segments_of_recent_dataset() {
        let dir = temp_dir("bg_idle_selective_tick");
        let key = DataSetKey {
            name: "bg_idle_selective".into(),
            dataset_type: "data".into(),
        };
        let inner = DataSetInner::create_with_compression(
            key.clone(),
            dir,
            4096,
            192,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            1,
            4096,
            192,
            0,
            0,
            false,
            0,
            0,
        )
        .unwrap();
        let ds = Arc::new(DataSet::new(inner));
        let payload = vec![0x5Au8; 900];
        for ts in 1..=12 {
            ds.write(ts, &payload).unwrap();
        }
        ds.flush().unwrap();
        let before = ds.inspect().unwrap().state;
        assert!(
            before.open_data_segments >= 2,
            "need multiple data segments"
        );
        assert!(
            before.open_index_segments >= 2,
            "need multiple index segments"
        );

        let stale = *ACTIVITY_START;
        let fresh_segment = stale + Duration::from_secs(140);
        let idle_now = stale + Duration::from_secs(150);
        let fresh = Instant::now();
        {
            let inner = ds.inner.lock().unwrap();
            for (data_seen, seg) in inner.segments.open_segments().enumerate() {
                seg.read()
                    .unwrap()
                    .set_last_access_at_for_test(if data_seen == 0 {
                        stale
                    } else {
                        fresh_segment
                    });
            }
            for (index_seen, seg) in inner.time_index.open_index_segments().enumerate() {
                seg.write()
                    .unwrap()
                    .set_last_accessed_at(if index_seen == 0 {
                        stale
                    } else {
                        fresh_segment
                    });
            }
        }
        ds.set_last_used_at_for_test(fresh);
        ds.set_idle_close_now_for_test(Some(idle_now));

        let bg = bg_for_dataset_test(
            key.clone(),
            Arc::clone(&ds),
            DataSetRuntimeContext::new_flush_queue(),
            Duration::from_secs(30),
        );
        bg.force_idle_check_due_for_test();
        let tick = bg.tick();
        ds.set_idle_close_now_for_test(None);
        assert!(tick.executed_tasks >= 1, "idle task should run");

        let after = ds.inspect().unwrap().state;
        assert_eq!(after.open_data_segments, before.open_data_segments - 1);
        assert_eq!(after.open_index_segments, before.open_index_segments - 1);
        assert_eq!(after.data_segments, before.data_segments);
        assert_eq!(after.index_segments, before.index_segments);
        assert_eq!(
            ds.last_used_at(),
            fresh,
            "background idle check must not refresh dataset activity"
        );

        // Foreground historical read reopens both cold segments and refreshes
        // only the Dataset API activity clock.
        let (ts, record) = ds.read(1).unwrap().unwrap();
        assert_eq!(ts, 1);
        assert_eq!(record, payload);
        assert!(ds.last_used_at() > fresh);
        let reopened = ds.inspect().unwrap().state;
        assert_eq!(reopened.open_data_segments, before.open_data_segments);
        assert_eq!(reopened.open_index_segments, before.open_index_segments);
    }

    #[test]
    fn bg_idle_close_dirty_reopen_replays_stale_flush_targets() {
        let inner = make_dirty_queue_dataset("bg_idle_dirty_replay", 4096);
        let flush_queue = inner.runtime_context.flush_queue.clone().unwrap();
        let key = inner.id.clone();
        let ds = Arc::new(DataSet::new(inner));
        ds.write(100, b"first").unwrap();
        assert!(!flush_queue.lock().unwrap().is_empty());

        let stale = *ACTIVITY_START;
        let idle_now = stale + Duration::from_secs(120);
        {
            let inner = ds.inner.lock().unwrap();
            for seg in inner.segments.open_segments() {
                seg.read().unwrap().set_last_access_at_for_test(stale);
            }
            for seg in inner.time_index.open_index_segments() {
                seg.write().unwrap().set_last_accessed_at(stale);
            }
        }
        ds.set_last_used_at_for_test(Instant::now());
        ds.set_idle_close_now_for_test(Some(idle_now));

        let bg = bg_for_dataset_test(
            key.clone(),
            Arc::clone(&ds),
            Arc::clone(&flush_queue),
            Duration::from_secs(30),
        );
        bg.force_idle_check_due_for_test();
        bg.tick();
        ds.set_idle_close_now_for_test(None);
        let closed = ds.inspect().unwrap().state;
        assert_eq!(closed.open_data_segments, 0);
        assert_eq!(closed.open_index_segments, 0);
        assert!(
            !flush_queue.lock().unwrap().is_empty(),
            "idle close must leave queued stale targets for later replay"
        );

        // Foreground reopen makes the logical segment dirty again while stale
        // targets for the same logical ids remain queued.
        ds.write(101, b"second").unwrap();
        assert_eq!(ds.read(100).unwrap().unwrap().1, b"first");

        bg.force_flush_due_for_test();
        bg.tick();
        assert!(
            flush_queue.lock().unwrap().is_empty(),
            "stale targets must drain after reopen"
        );
        {
            let inner = ds.inner.lock().unwrap();
            assert!(inner
                .segments
                .open_segments()
                .all(|seg| seg.read().unwrap().is_flushed));
            assert!(inner
                .time_index
                .open_index_segments()
                .all(|seg| seg.read().unwrap().is_flushed));
        }

        let dir = ds.base_dir();
        ds.close().unwrap();
        drop(bg);
        let reopened = DataSet::open(key, dir).unwrap();
        assert_eq!(reopened.read(100).unwrap().unwrap().1, b"first");
        assert_eq!(reopened.read(101).unwrap().unwrap().1, b"second");
    }

    #[test]
    fn bg_idle_data_close_failure_skips_index_and_continues_other_datasets() {
        let (key_fail, _dir_fail, inner_fail) =
            create_with_index_layout("bg_idle_fail_dataset", 0, 0, 4096, 0);
        let ds_fail = Arc::new(DataSet::new(inner_fail));
        ds_fail.write(100, b"a").unwrap();
        ds_fail.write(101, b"b").unwrap();
        let fail_before = ds_fail.inspect().unwrap().state;

        let (key_ok, _dir_ok, inner_ok) =
            create_with_index_layout("bg_idle_ok_dataset", 0, 0, 4096, 0);
        let ds_ok = Arc::new(DataSet::new(inner_ok));
        ds_ok.write(200, b"c").unwrap();
        ds_ok.write(201, b"d").unwrap();
        let ok_before = ds_ok.inspect().unwrap().state;

        let stale = *ACTIVITY_START;
        let idle_now = stale + Duration::from_secs(120);
        let fresh = Instant::now();
        for ds in [&ds_fail, &ds_ok] {
            {
                let inner = ds.inner.lock().unwrap();
                for seg in inner.segments.open_segments() {
                    seg.read().unwrap().set_last_access_at_for_test(stale);
                }
                for seg in inner.time_index.open_index_segments() {
                    seg.write().unwrap().set_last_accessed_at(stale);
                }
            }
            ds.set_last_used_at_for_test(fresh);
            ds.set_idle_close_now_for_test(Some(idle_now));
        }

        let datasets = Arc::new(std::sync::RwLock::new(HashMap::from([
            (key_fail, Arc::clone(&ds_fail)),
            (key_ok, Arc::clone(&ds_ok)),
        ])));
        let bg = crate::bg::BackgroundTasks::new(
            datasets,
            DataSetRuntimeContext::new_flush_queue(),
            Arc::new(crate::journal::JournalManager::Disabled),
            Arc::new(BlockCache::new(0)),
            Duration::from_secs(3600),
            Duration::from_secs(30),
            Duration::from_secs(3600),
            0,
        );

        crate::segment::data::test_hooks::arm_idle_close_failure();
        bg.force_idle_check_due_for_test();
        bg.tick();

        let fail_after = ds_fail.inspect().unwrap().state;
        let ok_after = ds_ok.inspect().unwrap().state;
        let fail_skipped = fail_after.open_data_segments > 0
            && fail_after.open_index_segments == fail_before.open_index_segments;
        let ok_skipped = ok_after.open_data_segments > 0
            && ok_after.open_index_segments == ok_before.open_index_segments;
        assert!(
            fail_skipped ^ ok_skipped,
            "exactly one dataset must hit the injected data close failure"
        );
        let (failed_ds, successful_after) = if fail_skipped {
            (&ds_fail, &ok_after)
        } else {
            (&ds_ok, &fail_after)
        };
        assert_eq!(successful_after.open_data_segments, 0);
        assert_eq!(
            successful_after.open_index_segments, 0,
            "later dataset must still close after earlier data failure"
        );
        {
            let inner = failed_ds.inner.lock().unwrap();
            assert!(inner
                .segments
                .open_segments()
                .any(|seg| !seg.read().unwrap().is_flushed));
        }

        bg.force_idle_check_due_for_test();
        bg.tick();
        ds_fail.set_idle_close_now_for_test(None);
        ds_ok.set_idle_close_now_for_test(None);
        let fail_retry = failed_ds.inspect().unwrap().state;
        assert_eq!(fail_retry.open_data_segments, 0);
        assert_eq!(fail_retry.open_index_segments, 0);
        assert!(fail_before.open_data_segments > 0 && ok_before.open_data_segments > 0);
    }

    #[test]
    fn idle_close_expired_segments_skips_read_only_and_closed_datasets() {
        let (_id, _dir, inner) = create_with_index_layout("idle_close_skip_modes", 0, 0, 4096, 0);
        let ds = DataSet::new(inner);
        ds.write(100, b"a").unwrap();
        ds.write(101, b"b").unwrap();
        ds.set_runtime_context(DataSetRuntimeContext::read_only())
            .unwrap();
        let before = ds.inspect().unwrap().state;
        let stale = *ACTIVITY_START;
        {
            let inner = ds.inner.lock().unwrap();
            for seg in inner.segments.open_segments() {
                seg.read().unwrap().set_last_access_at_for_test(stale);
            }
            for seg in inner.time_index.open_index_segments() {
                seg.write().unwrap().set_last_accessed_at(stale);
            }
        }
        let stale = mark_dataset_stale(&ds);
        ds.idle_close_expired_segments(Duration::ZERO).unwrap();
        let after = ds.inspect().unwrap().state;
        assert_eq!(after.open_data_segments, before.open_data_segments);
        assert_eq!(after.open_index_segments, before.open_index_segments);
        assert_eq!(ds.last_used_at(), stale);

        ds.close().unwrap();
        ds.idle_close_expired_segments(Duration::ZERO).unwrap();
        assert_eq!(ds.last_used_at(), stale);
    }

    #[test]
    fn admin_and_maintenance_paths_do_not_refresh_last_used_at() {
        let (ds, _filter) = make_index_data_dataset("admin_no_refresh");
        let stale = mark_dataset_stale(&ds);
        let _ = ds.inspect().unwrap();
        assert_eq!(ds.last_used_at(), stale, "inspect must not refresh");

        let _ =
            ds.compile_index_filter(&vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))]);
        assert_eq!(ds.last_used_at(), stale, "filter compile must not refresh");

        ds.flush().unwrap();
        assert_eq!(ds.last_used_at(), stale, "flush must not refresh");

        let _ = ds.find_next_visible_index_entry(100, 103).unwrap();
        assert_eq!(ds.last_used_at(), stale, "queue gap scan must not refresh");

        let stale = mark_dataset_stale(&ds);
        ds.touch().unwrap();
        assert!(ds.last_used_at() > stale, "explicit touch must refresh");

        let stale = mark_dataset_stale(&ds);
        ds.close().unwrap();
        assert_eq!(ds.last_used_at(), stale, "close must not refresh");
        assert!(ds.read(100).is_err());
        assert_eq!(ds.last_used_at(), stale, "closed handle must not refresh");
    }

    fn create_index_data_only_io_layout(
        name: &str,
        index_data_size: u32,
        continuous: u8,
        retention_window: u64,
    ) -> (DataSetKey, PathBuf, DataSetInner) {
        let stride = crate::config::index_entry_stride(index_data_size).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 2;
        create_with_index_layout(
            name,
            index_data_size,
            continuous,
            index_segment_size,
            retention_window,
        )
    }

    fn assert_index_data_write_not_found(ds: &DataSet, timestamp: i64) {
        for bytes in [&[9][..], &[][..]] {
            assert!(matches!(
                ds.write_index_data(timestamp, 0, bytes),
                Err(TmslError::NotFound(_))
            ));
        }
    }

    fn assert_index_data_missing(ds: &DataSet, timestamp: i64) {
        assert!(ds.read_index_data(timestamp).unwrap().is_none());
        assert_index_data_write_not_found(ds, timestamp);
    }

    #[test]
    fn index_data_only_io_patch_and_filter() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_patch_c{continuous}");
            let (_id, _dir, inner) = create_index_data_only_io_layout(&name, 4, continuous, 0);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(100, b"body-100", &[1, 2, 3, 4])
                .unwrap();
            ds.write_with_index_data(101, b"body-101", &[5, 6, 7, 8])
                .unwrap();

            let old_filter = index_data_filter_4([1, 2, 3, 4]);
            let new_filter = index_data_filter_4([1, 9, 8, 4]);
            assert!(ds.read_exist_with_index_filter(100, &old_filter).unwrap());

            let stale = mark_dataset_stale(&ds);
            ds.write_index_data(100, 1, &[9, 8]).unwrap();
            assert!(ds.last_used_at() > stale);

            let (ts, patched) = ds.read_index_data(100).unwrap().unwrap();
            assert_eq!(ts, 100);
            assert_eq!(patched, vec![1, 9, 8, 4]);
            assert_eq!(ds.read(100).unwrap().unwrap().1, b"body-100");
            assert_eq!(
                ds.read_index_data(101).unwrap().unwrap().1,
                vec![5, 6, 7, 8]
            );
            assert_eq!(ds.latest_written_timestamp(), Some(101));
            assert!(!ds.read_exist_with_index_filter(100, &old_filter).unwrap());
            assert!(ds.read_exist_with_index_filter(100, &new_filter).unwrap());
            assert_eq!(
                ds.read_with_index_filter(100, &new_filter)
                    .unwrap()
                    .unwrap()
                    .1,
                b"body-100"
            );
        }
    }

    #[test]
    fn index_data_only_io_reads_and_access_time() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_reads_c{continuous}");
            let (_id, _dir, inner) = create_index_data_only_io_layout(&name, 4, continuous, 0);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(100, b"body-100", &[1, 2, 3, 4])
                .unwrap();
            ds.write_with_index_data(101, b"body-101", &[5, 6, 7, 8])
                .unwrap();

            let stale = mark_dataset_stale(&ds);
            let (ts, bytes) = ds.read_index_data(100).unwrap().unwrap();
            assert_eq!((ts, bytes), (100, vec![1, 2, 3, 4]));
            assert!(ds.last_used_at() > stale);

            let stale = mark_dataset_stale(&ds);
            let (ts, bytes) = ds.read_latest_index_data().unwrap().unwrap();
            assert_eq!((ts, bytes), (101, vec![5, 6, 7, 8]));
            assert!(ds.last_used_at() > stale);
        }
    }

    #[test]
    fn index_data_only_io_boundaries_and_empty_patch() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_boundaries_c{continuous}");
            let (_id, _dir, inner) = create_index_data_only_io_layout(&name, 4, continuous, 0);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(100, b"body", &[1, 2, 3, 4])
                .unwrap();

            ds.write_index_data(100, 0, &[0xAA]).unwrap();
            ds.write_index_data(100, 3, &[0xBB]).unwrap();
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![0xAA, 2, 3, 0xBB]
            );
            assert!(ds
                .inner
                .lock()
                .unwrap()
                .time_index
                .open_index_segments()
                .any(|seg| !seg.read().unwrap().is_flushed));

            for (offset, bytes) in [
                (-1, &[][..]),
                (4, &[1][..]),
                (5, &[][..]),
                (3, &[1, 2][..]),
                (0, &[1, 2, 3, 4, 5][..]),
                (i32::MAX, &[][..]),
            ] {
                let err = ds.write_index_data(100, offset, bytes).unwrap_err();
                assert!(
                    matches!(err, TmslError::InvalidData(_)),
                    "offset={offset} len={} err={err}",
                    bytes.len()
                );
            }
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![0xAA, 2, 3, 0xBB]
            );

            ds.flush().unwrap();
            let stale = mark_dataset_stale(&ds);
            ds.write_index_data(100, 4, &[]).unwrap();
            assert!(ds.last_used_at() > stale, "empty patch must refresh");
            let stale = mark_dataset_stale(&ds);
            ds.write_index_data(100, 0, &[]).unwrap();
            assert!(ds.last_used_at() > stale, "empty patch must refresh");
            assert!(ds
                .inner
                .lock()
                .unwrap()
                .time_index
                .open_index_segments()
                .all(|seg| seg.read().unwrap().is_flushed));
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![0xAA, 2, 3, 0xBB]
            );
        }
    }

    #[test]
    fn index_data_only_io_missing_deleted_and_latest_no_fallback() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_missing_c{continuous}");
            let (_id, _dir, inner) = create_index_data_only_io_layout(&name, 4, continuous, 0);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(100, b"first", &[1, 2, 3, 4])
                .unwrap();
            ds.write_with_index_data(102, b"latest", &[5, 6, 7, 8])
                .unwrap();

            assert_index_data_missing(&ds, 50);
            assert_index_data_missing(&ds, 999);

            ds.delete(102).unwrap();
            assert_eq!(ds.latest_written_timestamp(), Some(102));
            assert_index_data_missing(&ds, 102);
            assert!(ds.read_latest_index_data().unwrap().is_none());
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![1, 2, 3, 4]
            );

            ds.delete(100).unwrap();
            assert_index_data_missing(&ds, 100);
            assert!(ds.read_latest_index_data().unwrap().is_none());
        }
    }

    #[test]
    fn index_data_only_io_continuous_logical_holes() {
        let (_id, _dir, inner) =
            create_index_data_only_io_layout("index_data_only_io_holes", 4, 1, 0);
        let ds = DataSet::new(inner);
        ds.write_with_index_data(100, b"a", &[1, 2, 3, 4]).unwrap();
        ds.write_with_index_data(110, b"b", &[5, 6, 7, 8]).unwrap();

        assert_index_data_missing(&ds, 104);
        assert_index_data_missing(&ds, 111);
        ds.write_index_data(100, 1, &[9, 8]).unwrap();
        assert_eq!(
            ds.read_index_data(100).unwrap().unwrap().1,
            vec![1, 9, 8, 4]
        );
        assert_eq!(
            ds.read_index_data(110).unwrap().unwrap().1,
            vec![5, 6, 7, 8]
        );
    }

    #[test]
    fn index_data_only_io_zero_width() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_zero_c{continuous}");
            let (_id, _dir, inner) = create_with_index_data_size(&name, 0, continuous);
            let ds = DataSet::new(inner);
            ds.write(7, b"zero-body").unwrap();

            assert_eq!(ds.read_index_data(7).unwrap(), Some((7, Vec::<u8>::new())));
            assert_eq!(
                ds.read_latest_index_data().unwrap(),
                Some((7, Vec::<u8>::new()))
            );
            ds.write_index_data(7, 0, &[]).unwrap();
            assert!(ds.read_index_data(8).unwrap().is_none());
            assert!(matches!(
                ds.write_index_data(8, 0, &[]),
                Err(TmslError::NotFound(_))
            ));
            assert!(matches!(
                ds.write_index_data(7, 1, &[]),
                Err(TmslError::InvalidData(_))
            ));
            assert!(matches!(
                ds.write_index_data(7, 0, &[9]),
                Err(TmslError::InvalidData(_))
            ));
        }
    }

    #[test]
    fn index_data_only_io_read_only_and_closed_handles() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_ro_c{continuous}");
            let (id, dir, inner) = create_index_data_only_io_layout(&name, 4, continuous, 0);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(7, b"body-7", &[1, 2, 3, 4])
                .unwrap();
            ds.flush().unwrap();
            drop(ds);

            let mut ro_inner = DataSetInner::open_read_only(id.clone(), dir.clone()).unwrap();
            ro_inner.set_runtime_context(DataSetRuntimeContext::read_only());
            let ro = DataSet::new(ro_inner);
            assert_eq!(ro.read_index_data(7).unwrap().unwrap().1, vec![1, 2, 3, 4]);
            assert_eq!(
                ro.read_latest_index_data().unwrap().unwrap().1,
                vec![1, 2, 3, 4]
            );
            for bytes in [&[][..], &[0][..]] {
                let err = ro.write_index_data(7, 0, bytes).unwrap_err();
                assert!(matches!(err, TmslError::InvalidData(_)), "err={err}");
            }
            drop(ro);

            let inner = DataSetInner::open(id, dir).unwrap();
            let closed = DataSet::new(inner);
            closed.close().unwrap();
            for err in [
                closed.read_index_data(7).unwrap_err(),
                closed.read_latest_index_data().unwrap_err(),
                closed.write_index_data(7, 0, &[]).unwrap_err(),
            ] {
                assert!(matches!(err, TmslError::InvalidData(_)), "err={err}");
            }
        }
    }

    #[test]
    fn index_data_only_io_historical_flush_reopen_and_closed_segment() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_history_c{continuous}");
            let (id, dir, inner) = create_index_data_only_io_layout(&name, 4, continuous, 0);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(100, b"body-100", &[1, 2, 3, 4])
                .unwrap();
            ds.write_with_index_data(101, b"body-101", &[5, 6, 7, 8])
                .unwrap();
            ds.write_with_index_data(102, b"body-102", &[10, 20, 30, 40])
                .unwrap();
            ds.write_with_index_data(103, b"body-103", &[11, 12, 13, 14])
                .unwrap();
            ds.write_index_data(100, 1, &[9, 8]).unwrap();
            ds.flush().unwrap();
            drop(ds);

            let inner = DataSetInner::open(id.clone(), dir.clone()).unwrap();
            let ds = DataSet::new(inner);
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![1, 9, 8, 4]
            );
            assert_eq!(ds.read(100).unwrap().unwrap().1, b"body-100");
            assert_eq!(
                ds.read_index_data(101).unwrap().unwrap().1,
                vec![5, 6, 7, 8]
            );
            assert_eq!(
                ds.read_latest_index_data().unwrap().unwrap().1,
                vec![11, 12, 13, 14]
            );
            let reopened_filter = index_data_filter_4([1, 9, 8, 4]);
            assert!(ds
                .read_exist_with_index_filter(100, &reopened_filter)
                .unwrap());

            ds.write_index_data(100, 3, &[0xEE]).unwrap();
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![1, 9, 8, 0xEE]
            );
            ds.idle_close_segments().unwrap();
            ds.write_index_data(100, 0, &[0xD0]).unwrap();
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![0xD0, 9, 8, 0xEE]
            );
            assert_eq!(ds.read(100).unwrap().unwrap().1, b"body-100");
            assert_eq!(
                ds.read_index_data(101).unwrap().unwrap().1,
                vec![5, 6, 7, 8]
            );
            let closed_filter = index_data_filter_4([0xD0, 9, 8, 0xEE]);
            assert!(ds
                .read_exist_with_index_filter(100, &closed_filter)
                .unwrap());
            ds.flush().unwrap();
            drop(ds);

            let inner = DataSetInner::open(id, dir).unwrap();
            let ds = DataSet::new(inner);
            assert_eq!(
                ds.read_index_data(100).unwrap().unwrap().1,
                vec![0xD0, 9, 8, 0xEE]
            );
            assert_eq!(ds.read(100).unwrap().unwrap().1, b"body-100");
            assert_eq!(
                ds.read_index_data(101).unwrap().unwrap().1,
                vec![5, 6, 7, 8]
            );
            assert_eq!(
                ds.read_latest_index_data().unwrap().unwrap().1,
                vec![11, 12, 13, 14]
            );
            assert!(ds
                .read_exist_with_index_filter(100, &closed_filter)
                .unwrap());
        }
    }

    #[test]
    fn index_data_only_io_read_does_not_require_body() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_body_c{continuous}");
            let (id, dir, inner) = create_index_data_only_io_layout(&name, 4, continuous, 0);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(7, b"body-7", &[1, 2, 3, 4])
                .unwrap();
            ds.flush().unwrap();
            drop(ds);

            let inner = DataSetInner::open(id, dir.clone()).unwrap();
            let ds = DataSet::new(inner);
            ds.idle_close_segments().unwrap();
            let data_dir = dir.join("data");
            for entry in std::fs::read_dir(&data_dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_file() {
                    std::fs::remove_file(path).unwrap();
                }
            }
            assert_eq!(ds.read_index_data(7).unwrap().unwrap().1, vec![1, 2, 3, 4]);
            assert_eq!(
                ds.read_latest_index_data().unwrap().unwrap().1,
                vec![1, 2, 3, 4]
            );
            assert!(ds.read(7).is_err());
            assert!(ds.read_with_index_data(7).is_err());
        }
    }

    #[test]
    fn index_data_only_io_negative_timestamps() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_negative_c{continuous}");
            let (_id, _dir, inner) = create_with_index_data_size(&name, 4, continuous);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(-1, b"neg", &[1, 2, 3, 4]).unwrap();
            ds.write_with_index_data(100, b"pos", &[5, 6, 7, 8])
                .unwrap();

            assert_eq!(
                ds.read_index_data(-1).unwrap(),
                Some((-1, vec![1, 2, 3, 4]))
            );
            assert!(ds.read_index_data(-2).unwrap().is_none());
            assert_eq!(
                ds.read_latest_index_data().unwrap(),
                Some((100, vec![5, 6, 7, 8]))
            );
            ds.write_index_data(-1, 1, &[9, 8]).unwrap();
            assert_eq!(
                ds.read_index_data(-1).unwrap(),
                Some((-1, vec![1, 9, 8, 4]))
            );
            assert_eq!(ds.read(-1).unwrap().unwrap().1, b"neg");
            assert!(matches!(
                ds.write_index_data(-2, 0, &[9]),
                Err(TmslError::NotFound(_))
            ));
        }
    }

    #[test]
    fn index_data_only_io_retention_expiry() {
        for continuous in [0u8, 1] {
            let name = format!("index_data_only_io_retention_c{continuous}");
            let (_id, _dir, inner) = create_index_data_only_io_layout(&name, 3, continuous, 10);
            let ds = DataSet::new(inner);
            ds.write_with_index_data(100, b"old", &[1, 2, 3]).unwrap();
            ds.write_with_index_data(200, b"new", &[4, 5, 6]).unwrap();

            assert!(ds.read_index_data(100).unwrap().is_none());
            assert_eq!(
                ds.read_latest_index_data().unwrap(),
                Some((200, vec![4, 5, 6]))
            );
            for bytes in [&[9][..], &[][..]] {
                let err = ds.write_index_data(100, 0, bytes).unwrap_err();
                assert!(matches!(err, TmslError::Expired(_)), "err={err}");
            }
            ds.write_index_data(200, 1, &[9]).unwrap();
            assert_eq!(ds.read_index_data(200).unwrap().unwrap().1, vec![4, 9, 6]);
            assert_eq!(ds.read(200).unwrap().unwrap().1, b"new");
        }
    }

    // ── Lane D regressions (unique tempfile dirs; safe to run standalone) ──

    fn unique_temp_dir(prefix: &str) -> tempfile::TempDir {
        tempfile::Builder::new().prefix(prefix).tempdir().unwrap()
    }

    fn unique_store(dir: &tempfile::TempDir) -> crate::Store {
        let config = crate::StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        crate::Store::open(dir.path(), config).unwrap()
    }

    #[test]
    fn find_next_visible_index_entry_skips_fillers_and_clamps_retention() {
        let dir = unique_temp_dir("timslite_lane_d_find_next_");
        let mut store = unique_store(&dir);
        // Continuous mode materializes filler entries between written timestamps.
        let ds = store
            .create_dataset("visible", "gap", 64 * 1024 * 1024, 256, 6, 1, 0)
            .unwrap();
        ds.write(10, b"ten").unwrap();
        ds.write(30, b"thirty").unwrap();

        let first = ds.find_next_visible_index_entry(10, 30).unwrap().unwrap();
        assert_eq!(first.timestamp, 10);
        assert!(!first.is_filler());

        // Start inside the filler run: helper must skip fillers without materializing.
        let second = ds.find_next_visible_index_entry(11, 30).unwrap().unwrap();
        assert_eq!(second.timestamp, 30);
        assert!(!second.is_filler());

        assert!(ds.find_next_visible_index_entry(31, 100).unwrap().is_none());
        assert!(ds.find_next_visible_index_entry(30, 10).unwrap().is_none());

        // Legacy retention clamps the effective start to latest - window.
        let retained = store
            .create_dataset("visible", "retained", 64 * 1024 * 1024, 256, 6, 1, 50)
            .unwrap();
        retained.write(100, b"a").unwrap();
        retained.write(200, b"b").unwrap();
        assert_eq!(
            retained
                .find_next_visible_index_entry(0, 200)
                .unwrap()
                .unwrap()
                .timestamp,
            200
        );
        assert!(retained
            .find_next_visible_index_entry(0, 199)
            .unwrap()
            .is_none());
    }

    #[test]
    fn lazy_iterators_skip_fillers_without_projection_in_both_directions() {
        use crate::query::test_hooks;

        let (_, _, inner) = create_with_index_layout("lazy_iter_visible_fillers", 0, 1, 256, 0);
        let ds = DataSet::new(inner);
        ds.write(10, b"ten").unwrap();
        ds.write(30, b"thirty").unwrap();
        ds.write(50, b"fifty").unwrap();

        test_hooks::reset_projection_attempts();
        let forward = ds.query_iter(10, 50).unwrap().collect_all().unwrap();
        assert_eq!(
            forward.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![10, 30, 50]
        );
        assert_eq!(
            test_hooks::projection_attempts(),
            3,
            "fillers must not reach payload projection"
        );

        test_hooks::reset_projection_attempts();
        let reverse = ds
            .query_iter(10, 50)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap();
        assert_eq!(
            reverse.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![50, 30, 10]
        );
        assert_eq!(test_hooks::projection_attempts(), 3);

        test_hooks::reset_projection_attempts();
        let skipped = ds
            .query_iter(10, 50)
            .unwrap()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(
            skipped.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![30, 50]
        );
        assert_eq!(test_hooks::projection_attempts(), 2);

        test_hooks::reset_projection_attempts();
        let reverse_skipped = ds
            .query_iter(10, 50)
            .unwrap()
            .reverse()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(
            reverse_skipped
                .iter()
                .map(|(ts, _)| *ts)
                .collect::<Vec<_>>(),
            vec![30, 10]
        );
        assert_eq!(test_hooks::projection_attempts(), 2);

        test_hooks::reset_projection_attempts();
        let mut iter = ds.query_iter(10, 50).unwrap();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 10);
        let skipped_after_cursor = iter.skip(1).collect_all().unwrap();
        assert_eq!(
            skipped_after_cursor
                .iter()
                .map(|(ts, _)| *ts)
                .collect::<Vec<_>>(),
            vec![50]
        );
        assert_eq!(test_hooks::projection_attempts(), 2);

        test_hooks::reset_projection_attempts();
        assert!(ds
            .query_iter(11, 29)
            .unwrap()
            .collect_all()
            .unwrap()
            .is_empty());
        assert!(ds
            .query_iter(11, 29)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap()
            .is_empty());
        assert_eq!(test_hooks::projection_attempts(), 0);

        test_hooks::reset_projection_attempts();
        let lengths = ds
            .query_length_iter(10, 50)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap();
        assert_eq!(lengths, vec![(50, 5u32), (30, 6u32), (10, 3u32)]);
        assert_eq!(test_hooks::projection_attempts(), 3);
    }

    #[test]
    fn query_and_query_length_stream_fillers_and_deleted_records() {
        let dir = unique_temp_dir("timslite_lane_d_query_stream_");
        let mut store = unique_store(&dir);
        let ds = store
            .create_dataset("stream", "data", 64 * 1024 * 1024, 256, 6, 1, 0)
            .unwrap();
        ds.write(10, b"ten").unwrap();
        ds.write(20, b"twenty").unwrap();
        ds.write(30, b"thirtyfive").unwrap();
        ds.delete(20).unwrap();

        let records = ds.query(10, 30).unwrap();
        assert_eq!(
            records.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![10, 30]
        );
        assert_eq!(records[0].1, b"ten");
        assert_eq!(records[1].1, b"thirtyfive");

        // query_length is per-record length, not an aggregate count.
        assert_eq!(
            ds.query_length(10, 30).unwrap(),
            vec![(10, 3u32), (30, 10u32)]
        );

        let iter_records = ds.query_iter(10, 30).unwrap().collect_all().unwrap();
        assert_eq!(iter_records, records);
        let reversed = ds
            .query_iter(10, 30)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap();
        assert_eq!(
            reversed.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![30, 10]
        );
    }

    #[test]
    fn query_handles_negative_and_i64_boundary_timestamps() {
        let dir = unique_temp_dir("timslite_lane_d_query_bounds_");
        let mut store = unique_store(&dir);
        // Non-continuous mode avoids materializing a timestamp-per-unit filler run.
        let ds = store
            .create_dataset("bounds", "data", 64 * 1024 * 1024, 256, 6, 0, 0)
            .unwrap();
        ds.write(-5, b"neg").unwrap();
        ds.write(0, b"zero").unwrap();
        ds.write(i64::MAX - 1, b"max").unwrap();

        let records = ds.query(-5, i64::MAX).unwrap();
        assert_eq!(
            records.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![-5, 0, i64::MAX - 1]
        );
        assert_eq!(
            ds.query_length(-5, i64::MAX).unwrap(),
            vec![(-5, 3u32), (0, 4u32), (i64::MAX - 1, 3u32)]
        );

        assert_eq!(
            ds.find_next_visible_index_entry(i64::MAX - 2, i64::MAX)
                .unwrap()
                .unwrap()
                .timestamp,
            i64::MAX - 1
        );
        assert!(ds
            .find_next_visible_index_entry(i64::MAX, i64::MAX)
            .unwrap()
            .is_none());
    }

    #[test]
    fn flush_retains_failed_and_unattempted_targets_for_retry() {
        let dir = unique_temp_dir("timslite_lane_d_flush_retry_");
        let key = DataSetKey {
            name: "flush_retry".into(),
            dataset_type: "data".into(),
        };
        let mut ds = DataSetInner::create(
            key,
            dir.path().to_path_buf(),
            4096,
            512,
            0,
            0,
            4096,
            512,
            0,
            0,
        )
        .unwrap();
        ds.set_runtime_context(DataSetRuntimeContext::new(
            None,
            None,
            Some(DataSetRuntimeContext::new_flush_queue()),
        ));
        ds.write(100, b"first").unwrap();
        assert_eq!(ds.flush_queue_len(), 2);

        {
            let _guard = flush_failure_hook::arm_once();
            let err = ds.flush().unwrap_err();
            assert!(matches!(err, TmslError::Io(_)), "err: {err}");
        }

        let retained = ds.flush_queue_segments();
        assert_eq!(
            retained.len(),
            2,
            "failed and unattempted targets must remain queued for retry"
        );
        assert!(matches!(
            retained.as_slice(),
            [
                SegmentFlushTarget::Data { file_offset: 0 },
                SegmentFlushTarget::Index { .. }
            ]
        ));

        ds.flush().unwrap();
        assert_eq!(ds.flush_queue_len(), 0);
        assert!(ds
            .segments
            .open_segments()
            .all(|seg| seg.read().unwrap().is_flushed));
        assert!(ds
            .time_index
            .open_index_segments()
            .all(|seg| seg.read().unwrap().is_flushed));
    }

    #[test]
    fn hot_cache_length_hit_rejects_mismatched_record_timestamp() {
        use crate::cache::{BlockCache, CacheKey};

        let dir = unique_temp_dir("timslite_lane_d_hot_len_");
        let key = DataSetKey {
            name: "hot_len".into(),
            dataset_type: "data".into(),
        };
        let ds = DataSetInner::create(
            key,
            dir.path().to_path_buf(),
            4096,
            512,
            0,
            0,
            4096,
            512,
            0,
            0,
        )
        .unwrap();

        // record: data_len=5, ts=100, 5 payload bytes
        let mut block = Vec::new();
        block.extend_from_slice(&5u32.to_le_bytes());
        block.extend_from_slice(&100i64.to_le_bytes());
        block.extend_from_slice(&[1, 2, 3, 4, 5]);

        let block_cache = BlockCache::new(1024);
        let cache_key = CacheKey::new(0, 0, 0);
        let stored = block_cache
            .put_shared(cache_key.clone(), Arc::new(block))
            .unwrap();
        let mut hot_block = HotBlockCache::new();
        hot_block.fill(cache_key, &stored);

        // Matching timestamp reads the length from the cached header only.
        let matching = IndexEntry::new(100, 0, 0);
        assert_eq!(
            ds.try_read_entry_data_len_from_hot_cache(&matching, &hot_block)
                .unwrap(),
            Some(5)
        );

        // A hot-hit must not bypass the index/record timestamp check.
        let mismatched = IndexEntry::new(101, 0, 0);
        let err = ds
            .try_read_entry_data_len_from_hot_cache(&mismatched, &hot_block)
            .unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert!(format!("{err}").contains("does not match"), "err: {err}");
    }

    #[test]
    fn dictionary_lookup_does_not_require_dataset_mutex() {
        let dir = temp_dir("dictionary_lookup_no_dataset_lock");
        let id = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let ds = DataSet::create(
            id,
            dir,
            64 * 1024 * 1024,
            4 * 1024 * 1024,
            0,
            0,
            256 * 1024,
            4 * 1024,
            0,
            0,
        )
        .unwrap();
        let dict = ds.open_dictionary("station").unwrap();
        assert_eq!(dict.key_identifier("north").unwrap(), 1);

        // Hold the owner dataset mutex in the main thread. A known-key lookup
        // must still complete from the dictionary read lock alone.
        let inner_arc = ds.inner_arc();
        let guard = inner_arc.lock().unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let worker_dict = dict.clone();
        let worker = std::thread::spawn(move || {
            let result = worker_dict.key_identifier("north");
            tx.send(result).unwrap();
        });

        let result = rx.recv_timeout(std::time::Duration::from_secs(2));
        drop(guard);
        worker.join().unwrap();

        assert_eq!(
            result
                .expect("lookup must not wait for the dataset mutex")
                .unwrap(),
            1
        );
    }

    #[test]
    fn test_count_matches_cursor_reference_across_segments() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("count_reference_segments", 4, 0, index_segment_size, 0);
        let payload = vec![0x5A; 16];
        for ts in 100..=109 {
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            ds.write_with_index_data(ts, &payload, &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(102).unwrap();
        ds.delete(107).unwrap();
        assert!(
            ds.time_index.index_segments.len() > 1,
            "small index segments must roll over"
        );

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        for (start, end) in [
            (0, 200),
            (100, 109),
            (101, 108),
            (102, 102),
            (103, 106),
            (99, 100),
            (109, 109),
            (200, 300),
            (110, 100),
        ] {
            let expected = ds
                .time_index
                .count_visible_entries_cursor_reference(start, end, None)
                .unwrap();
            assert_eq!(
                ds.count(start, end).unwrap(),
                expected,
                "unfiltered dataset range {start}..={end}"
            );

            let expected = ds
                .time_index
                .count_visible_entries_cursor_reference(start, end, Some(&filter))
                .unwrap();
            assert_eq!(
                ds.count_with_index_filter(start, end, &filter).unwrap(),
                expected,
                "filtered dataset range {start}..={end}"
            );
        }
        assert_eq!(ds.count(100, 109).unwrap(), 8);
        assert_eq!(
            ds.count_with_index_filter(100, 109, &filter).unwrap(),
            4,
            "deleted and non-matching entries are excluded"
        );
    }

    #[test]
    fn test_count_matches_cursor_reference_for_continuous_dataset() {
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + 24 * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("count_reference_continuous", 4, 1, index_segment_size, 0);
        let payload = vec![0x33; 8];
        for (ts, value) in [(200, 10u32), (201, 20), (205, 10), (206, 20)] {
            ds.write_with_index_data(ts, &payload, &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(201).unwrap();

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        for (start, end) in [(200, 206), (201, 205), (202, 204), (203, 203)] {
            let expected = ds
                .time_index
                .count_visible_entries_cursor_reference(start, end, None)
                .unwrap();
            assert_eq!(
                ds.count(start, end).unwrap(),
                expected,
                "continuous dataset range {start}..={end}"
            );

            let expected = ds
                .time_index
                .count_visible_entries_cursor_reference(start, end, Some(&filter))
                .unwrap();
            assert_eq!(
                ds.count_with_index_filter(start, end, &filter).unwrap(),
                expected,
                "continuous filtered dataset range {start}..={end}"
            );
        }
        assert_eq!(ds.count(200, 206).unwrap(), 3);
        assert_eq!(ds.count_with_index_filter(200, 206, &filter).unwrap(), 2);
    }

    fn query_cursor_reference(
        ds: &mut DataSetInner,
        start_ts: i64,
        end_ts: i64,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        let (start_ts, end_ts) = ds.clamp_query_range(start_ts, end_ts)?;
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let mut cursor = None;
        let mut next_ts = start_ts;
        while let Some(entry) = ds.next_query_entry(end_ts, &mut cursor, &mut next_ts)? {
            if entry.block_offset == BLOCK_OFFSET_FILLER {
                continue;
            }
            if let Some(record) = ds.try_read_entry_from_hot_cache(&entry, &hot_block)? {
                result.push(record);
                continue;
            }
            if let Some(record) =
                ds.read_entry_with_hot_cache(&entry, &mut hot_block, Some(&mut scratch))?
            {
                result.push(record);
            }
        }
        Ok(result)
    }

    fn query_cursor_reference_with_index_filter(
        ds: &mut DataSetInner,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        index_filter.validate_size(ds.config.index_data_size)?;
        let (start_ts, end_ts) = ds.clamp_query_range(start_ts, end_ts)?;
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let mut cursor = None;
        let mut next_ts = start_ts;
        while let Some(entry) =
            ds.next_filtered_query_entry(end_ts, &mut cursor, &mut next_ts, index_filter)?
        {
            if let Some(record) = ds.try_read_entry_from_hot_cache(&entry, &hot_block)? {
                result.push(record);
                continue;
            }
            if let Some(record) =
                ds.read_entry_with_hot_cache(&entry, &mut hot_block, Some(&mut scratch))?
            {
                result.push(record);
            }
        }
        Ok(result)
    }

    fn query_length_cursor_reference(
        ds: &mut DataSetInner,
        start_ts: i64,
        end_ts: i64,
    ) -> Result<Vec<(i64, u32)>> {
        let (start_ts, end_ts) = ds.clamp_query_range(start_ts, end_ts)?;
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let mut cursor = None;
        let mut next_ts = start_ts;
        while let Some(entry) = ds.next_query_entry(end_ts, &mut cursor, &mut next_ts)? {
            if entry.block_offset == BLOCK_OFFSET_FILLER {
                continue;
            }
            if let Some(data_len) = ds.try_read_entry_data_len_from_hot_cache(&entry, &hot_block)? {
                result.push((entry.timestamp, data_len));
                continue;
            }
            if let Some(data_len) =
                ds.read_entry_data_len_with_hot_cache(&entry, &mut hot_block, Some(&mut scratch))?
            {
                result.push((entry.timestamp, data_len));
            }
        }
        Ok(result)
    }

    fn query_length_cursor_reference_with_index_filter(
        ds: &mut DataSetInner,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
    ) -> Result<Vec<(i64, u32)>> {
        index_filter.validate_size(ds.config.index_data_size)?;
        let (start_ts, end_ts) = ds.clamp_query_range(start_ts, end_ts)?;
        let mut result = Vec::new();
        let mut hot_block = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let mut cursor = None;
        let mut next_ts = start_ts;
        while let Some(entry) =
            ds.next_filtered_query_entry(end_ts, &mut cursor, &mut next_ts, index_filter)?
        {
            if let Some(data_len) = ds.try_read_entry_data_len_from_hot_cache(&entry, &hot_block)? {
                result.push((entry.timestamp, data_len));
                continue;
            }
            if let Some(data_len) =
                ds.read_entry_data_len_with_hot_cache(&entry, &mut hot_block, Some(&mut scratch))?
            {
                result.push((entry.timestamp, data_len));
            }
        }
        Ok(result)
    }

    #[test]
    fn test_query_length_matches_cursor_reference_across_segments() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 4;
        let (_id, _dir, mut ds) = create_with_index_layout(
            "query_length_reference_segments",
            4,
            0,
            index_segment_size,
            0,
        );
        for (ts, len) in [(100, 1usize), (101, 2), (102, 3), (103, 4), (105, 5)] {
            let payload = vec![0x5A; len];
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            ds.write_with_index_data(ts, &payload, &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(102).unwrap();
        assert!(
            ds.time_index.index_segments.len() > 1,
            "small index segments must roll over"
        );

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        for (start, end) in [
            (0, 200),
            (100, 105),
            (101, 104),
            (102, 102),
            (103, 105),
            (99, 100),
            (105, 105),
            (200, 300),
            (110, 100),
        ] {
            let expected = query_length_cursor_reference(&mut ds, start, end).unwrap();
            assert_eq!(
                ds.query_length(start, end).unwrap(),
                expected,
                "unfiltered range {start}..={end}"
            );

            let expected =
                query_length_cursor_reference_with_index_filter(&mut ds, start, end, &filter)
                    .unwrap();
            assert_eq!(
                ds.query_length_with_index_filter(start, end, &filter)
                    .unwrap(),
                expected,
                "filtered range {start}..={end}"
            );
        }
        assert_eq!(
            ds.query_length(100, 105)
                .unwrap()
                .iter()
                .map(|(ts, _)| *ts)
                .collect::<Vec<_>>(),
            vec![100, 101, 103, 105]
        );
    }

    #[test]
    fn test_query_length_returns_max_timestamp_once() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let segment_size = crate::header::INDEX_HEADER_SIZE + stride * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_length_max_timestamp", 4, 0, segment_size, 0);
        ds.write_with_index_data(i64::MAX, b"last", &10u32.to_le_bytes())
            .unwrap();
        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        assert_eq!(
            ds.query_length(i64::MAX, i64::MAX).unwrap(),
            [(i64::MAX, 4)]
        );
        assert_eq!(
            ds.query_length_with_index_filter(i64::MAX, i64::MAX, &filter)
                .unwrap(),
            [(i64::MAX, 4)]
        );
    }

    #[test]
    fn test_query_length_matches_cursor_reference_for_continuous_fillers() {
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + 24 * 4;
        let (_id, _dir, mut ds) = create_with_index_layout(
            "query_length_reference_continuous",
            4,
            1,
            index_segment_size,
            0,
        );
        let payload = vec![0x33; 8];
        for (ts, value) in [(200, 10u32), (201, 20), (205, 10), (206, 20)] {
            ds.write_with_index_data(ts, &payload, &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(201).unwrap();

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        for (start, end) in [(200, 206), (201, 205), (202, 204), (203, 203)] {
            let expected = query_length_cursor_reference(&mut ds, start, end).unwrap();
            assert_eq!(
                ds.query_length(start, end).unwrap(),
                expected,
                "continuous range {start}..={end}"
            );

            let expected =
                query_length_cursor_reference_with_index_filter(&mut ds, start, end, &filter)
                    .unwrap();
            assert_eq!(
                ds.query_length_with_index_filter(start, end, &filter)
                    .unwrap(),
                expected,
                "continuous filtered range {start}..={end}"
            );
        }
    }

    #[test]
    fn query_matches_cursor_reference_across_segments() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 4;
        let (_id, _dir, mut ds) = create_with_index_layout(
            "query_record_reference_segments",
            4,
            0,
            index_segment_size,
            0,
        );
        for (ts, len) in [(100, 1usize), (101, 2), (102, 3), (103, 4), (105, 5)] {
            let payload = vec![0x5A; len];
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            ds.write_with_index_data(ts, &payload, &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(102).unwrap();
        assert!(
            ds.time_index.index_segments.len() > 1,
            "small index segments must roll over"
        );

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        for (start, end) in [
            (0, 200),
            (100, 105),
            (101, 104),
            (102, 102),
            (103, 105),
            (99, 100),
            (105, 105),
            (104, 104),
        ] {
            let expected = query_cursor_reference(&mut ds, start, end).unwrap();
            assert_eq!(
                ds.query(start, end).unwrap(),
                expected,
                "range {start}..={end}"
            );

            let expected =
                query_cursor_reference_with_index_filter(&mut ds, start, end, &filter).unwrap();
            assert_eq!(
                ds.query_with_index_filter(start, end, &filter).unwrap(),
                expected,
                "filtered range {start}..={end}"
            );
        }

        assert_eq!(
            ds.query(100, 105)
                .unwrap()
                .iter()
                .map(|(ts, _)| *ts)
                .collect::<Vec<_>>(),
            vec![100, 101, 103, 105]
        );
    }

    #[test]
    fn query_matches_cursor_reference_for_continuous_fillers() {
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + 24 * 4;
        let (_id, _dir, mut ds) = create_with_index_layout(
            "query_record_reference_continuous",
            4,
            1,
            index_segment_size,
            0,
        );
        let payload = vec![0x33; 8];
        for (ts, value) in [(200, 10u32), (201, 20), (205, 10), (206, 20)] {
            ds.write_with_index_data(ts, &payload, &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(201).unwrap();

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        for (start, end) in [(200, 206), (201, 205), (202, 204), (203, 203)] {
            let expected = query_cursor_reference(&mut ds, start, end).unwrap();
            assert_eq!(
                ds.query(start, end).unwrap(),
                expected,
                "continuous range {start}..={end}"
            );

            let expected =
                query_cursor_reference_with_index_filter(&mut ds, start, end, &filter).unwrap();
            assert_eq!(
                ds.query_with_index_filter(start, end, &filter).unwrap(),
                expected,
                "continuous filtered range {start}..={end}"
            );
        }
    }

    #[test]
    fn query_exact_timestamp_matches_cursor_reference_across_segments() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_record_exact_reference", 4, 0, index_segment_size, 0);
        for (ts, len) in [(100i64, 1usize), (101, 2), (102, 3), (103, 4), (105, 5)] {
            let payload = vec![0x5A; len];
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            ds.write_with_index_data(ts, &payload, &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(102).unwrap();
        assert!(ds.time_index.index_segments.len() > 1);

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        for ts in 99..=106 {
            let expected = query_cursor_reference(&mut ds, ts, ts).unwrap();
            assert_eq!(ds.query(ts, ts).unwrap(), expected, "exact timestamp {ts}");

            let expected =
                query_cursor_reference_with_index_filter(&mut ds, ts, ts, &filter).unwrap();
            assert_eq!(
                ds.query_with_index_filter(ts, ts, &filter).unwrap(),
                expected,
                "filtered exact timestamp {ts}"
            );
        }
    }

    #[test]
    fn query_returns_max_timestamp_once() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_record_max_timestamp", 4, 0, index_segment_size, 0);
        ds.write_with_index_data(i64::MAX, b"last", &10u32.to_le_bytes())
            .unwrap();

        assert_eq!(
            ds.query(i64::MAX, i64::MAX).unwrap(),
            vec![(i64::MAX, b"last".to_vec())]
        );
        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        assert_eq!(
            ds.query_with_index_filter(i64::MAX, i64::MAX, &filter)
                .unwrap(),
            vec![(i64::MAX, b"last".to_vec())]
        );
    }

    #[test]
    fn test_query_length_clamps_retention_before_scanning() {
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + 16 * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_length_retention_clamp", 0, 0, index_segment_size, 5);
        for ts in 100..=110 {
            ds.write(ts, b"x").unwrap();
        }

        let lengths = ds.query_length(0, 200).unwrap();
        assert_eq!(lengths.first().unwrap().0, 105);
        assert_eq!(
            lengths,
            query_length_cursor_reference(&mut ds, 0, 200).unwrap()
        );
        assert!(ds.query_length(0, 104).unwrap().is_empty());
    }

    #[test]
    fn test_query_length_locates_each_segment_once() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 3;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_length_segment_lookup", 4, 0, index_segment_size, 0);
        for ts in 100..=107 {
            ds.write_with_index_data(ts, b"abcd", &10u32.to_le_bytes())
                .unwrap();
        }
        assert_eq!(ds.time_index.index_segments.len(), 3);

        ds.time_index.reset_cursor_lookups();
        let lengths = ds.query_length(100, 107).unwrap();
        assert_eq!(lengths.len(), 8);
        assert_eq!(
            ds.time_index.cursor_lookups(),
            3,
            "query_length must locate each overlapping segment once"
        );

        ds.time_index.reset_cursor_lookups();
        let reference = query_length_cursor_reference(&mut ds, 100, 107).unwrap();
        assert_eq!(reference, lengths);
        assert_eq!(
            ds.time_index.cursor_lookups(),
            3,
            "cursor reference also retains the current segment"
        );
    }

    #[test]
    fn test_query_length_does_not_collect_intermediate_index_entries() {
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + 24 * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_length_no_intermediate", 4, 0, index_segment_size, 0);
        for ts in 100..=103 {
            ds.write_with_index_data(ts, b"data", &10u32.to_le_bytes())
                .unwrap();
        }

        crate::index::test_hooks::reset_intermediate_index_collections();
        assert_eq!(ds.query_length(100, 103).unwrap().len(), 4);
        assert_eq!(
            crate::index::test_hooks::intermediate_index_collections(),
            0,
            "query_length must stream index slots instead of collecting entries"
        );
    }

    #[test]
    fn test_query_length_keeps_data_error_before_later_index_error() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 8;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_length_error_priority", 4, 0, index_segment_size, 0);
        for ts in 100..=103 {
            ds.write_with_index_data(ts, b"data", &10u32.to_le_bytes())
                .unwrap();
        }
        let entries = ds.query_index_entries(100, 103).unwrap();
        assert_eq!(entries.len(), 4);

        {
            let handle = ds.segments.open_segments().last().unwrap();
            let mut seg = handle.write().unwrap();
            let pos = record_field_pos(&seg, &entries[0]);
            seg.mmap.as_mut().unwrap()[pos..pos + 4].copy_from_slice(&0xFFFFu32.to_le_bytes());
        }
        match ds.time_index.index_segments.get(&100).unwrap() {
            crate::index::IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(1)
            }
            crate::index::IndexSegmentEntryState::Closed(_) => panic!("segment must be open"),
        }

        let data_err = ds
            .read_entry_data_len_with_hot_cache(&entries[0], &mut HotBlockCache::new(), None)
            .unwrap_err();
        let scan_err = ds.query_length(100, 103).unwrap_err();
        assert_eq!(
            scan_err.to_string(),
            data_err.to_string(),
            "projecting entry 0 must fail before decoding entry 1's corrupt slot"
        );

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        let scan_err = ds
            .query_length_with_index_filter(100, 103, &filter)
            .unwrap_err();
        assert_eq!(
            scan_err.to_string(),
            data_err.to_string(),
            "filtered projection must keep the same error ordering"
        );
    }

    #[test]
    fn test_query_keeps_data_error_before_later_index_error() {
        let stride = crate::config::index_entry_stride(4).unwrap() as u64;
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + stride * 8;
        let (_id, _dir, mut ds) =
            create_with_index_layout("query_record_error_order", 4, 0, index_segment_size, 0);
        for ts in 100..=103 {
            ds.write_with_index_data(ts, b"data", &10u32.to_le_bytes())
                .unwrap();
        }
        let entries = ds.query_index_entries(100, 103).unwrap();
        assert_eq!(entries.len(), 4);

        {
            let handle = ds.segments.open_segments().last().unwrap();
            let mut seg = handle.write().unwrap();
            let pos = record_field_pos(&seg, &entries[0]);
            seg.mmap.as_mut().unwrap()[pos..pos + 4].copy_from_slice(&0xFFFFu32.to_le_bytes());
        }
        match ds.time_index.index_segments.get(&100).unwrap() {
            crate::index::IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(1)
            }
            crate::index::IndexSegmentEntryState::Closed(_) => panic!("segment must be open"),
        }

        let data_err = ds
            .read_entry_with_hot_cache(&entries[0], &mut HotBlockCache::new(), None)
            .unwrap_err();
        let scan_err = ds.query(100, 103).unwrap_err();
        assert_eq!(
            scan_err.to_string(),
            data_err.to_string(),
            "reading entry 0's payload must fail before decoding entry 1's corrupt slot"
        );

        let filter = CompiledIndexFilter::compile(
            &vec![("<I0".to_string(), crate::IndexFilterValue::U64(10))],
            4,
        )
        .unwrap();
        let scan_err = ds.query_with_index_filter(100, 103, &filter).unwrap_err();
        assert_eq!(
            scan_err.to_string(),
            data_err.to_string(),
            "filtered query must keep the same error ordering"
        );
    }

    #[test]
    fn test_count_clamps_retention_before_scanning() {
        let index_segment_size = crate::header::INDEX_HEADER_SIZE + 16 * 4;
        let (_id, _dir, mut ds) =
            create_with_index_layout("count_retention_clamp", 0, 0, index_segment_size, 5);
        for ts in 100..=110 {
            ds.write(ts, b"x").unwrap();
        }

        // Legacy retention clamps the start to latest - window (105).
        assert_eq!(ds.count(0, 200).unwrap(), 6);
        assert_eq!(ds.count(0, 104).unwrap(), 0);
        let expected = ds
            .time_index
            .count_visible_entries_cursor_reference(105, 200, None)
            .unwrap();
        assert_eq!(ds.count(0, 200).unwrap(), expected);
    }

    #[test]
    fn test_count_preserves_open_check_before_scanning() {
        let dir = unique_temp_dir("timslite_count_open_check");
        let mut store = unique_store(&dir);
        let ds = store
            .create_dataset("count", "open", 64 * 1024 * 1024, 256, 6, 0, 0)
            .unwrap();
        ds.write(100, b"a").unwrap();
        ds.write(110, b"b").unwrap();
        assert_eq!(ds.count(0, 200).unwrap(), 2);

        ds.close().unwrap();
        assert!(
            ds.count(0, 200).is_err(),
            "count must keep the dataset open check"
        );
    }
}

/// Test-only failure injection for queued flush synchronization.
#[cfg(test)]
pub(crate) mod flush_failure_hook {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static FAILURE_BUDGET: AtomicUsize = AtomicUsize::new(0);

    pub(crate) struct FailureGuard;

    impl Drop for FailureGuard {
        fn drop(&mut self) {
            FAILURE_BUDGET.store(0, Ordering::SeqCst);
        }
    }

    /// Fail the next queued sync attempt once. The guard resets the budget on drop.
    pub(crate) fn arm_once() -> FailureGuard {
        FAILURE_BUDGET.store(1, Ordering::SeqCst);
        FailureGuard
    }

    pub(crate) fn take_failure() -> bool {
        FAILURE_BUDGET.swap(0, Ordering::SeqCst) != 0
    }
}
