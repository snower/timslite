//! TimeIndex: manages index segments with lazy lifecycle and time-range queries.
//!
//! Index entries are appended directly to mmap-backed index segments. Segments
//! are filled sequentially (not by hash).

pub mod segment;

mod codec;
mod field;
mod filter;

pub use self::codec::{CompiledIndexStruct, IndexStructValue};
pub use self::filter::{CompiledIndexFilter, IndexFilter, IndexFilterValue};

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

pub use self::segment::INDEX_ENTRY_SIZE;
use self::segment::{
    inspect_index_file, IndexEntry, IndexResizeResult, IndexSegment, IndexSegmentMeta,
    IndexSegmentResizeError, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER,
};
use crate::bg::SegmentDirtySink;
use crate::config::index_entry_stride;
use crate::error::{Result, TmslError};
use crate::header::INDEX_HEADER_SIZE;

/// Instrumentation for index hot-path tests.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static INDEX_BOUND_SEARCHES: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static SLOT_BUFFER_ENCODINGS: Cell<usize> = const { Cell::new(0) };
        static INTERMEDIATE_INDEX_COLLECTIONS: Cell<usize> = const { Cell::new(0) };
        static LATEST_MAX_SCANS: Cell<usize> = const { Cell::new(0) };
        static LATEST_MAX_SNAPSHOTS: Cell<usize> = const { Cell::new(0) };
        static ARCHIVED_RANGE_REFRESHES: Cell<usize> = const { Cell::new(0) };
        static INDEX_SEGMENT_ACCESSES: Cell<usize> = const { Cell::new(0) };
        static INDEX_SEGMENT_READS: Cell<usize> = const { Cell::new(0) };
        static CURSOR_DIRECTORY_CLONES: Cell<usize> = const { Cell::new(0) };
        static CURSOR_READER_CLONES: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn reset_intermediate_index_collections() {
        INTERMEDIATE_INDEX_COLLECTIONS.set(0);
    }

    pub(crate) fn intermediate_index_collections() -> usize {
        INTERMEDIATE_INDEX_COLLECTIONS.get()
    }

    pub(crate) fn record_intermediate_index_collection() {
        INTERMEDIATE_INDEX_COLLECTIONS.set(INTERMEDIATE_INDEX_COLLECTIONS.get() + 1);
    }

    pub(crate) fn reset_index_bound_searches() {
        INDEX_BOUND_SEARCHES.store(0, Ordering::SeqCst);
    }

    pub(crate) fn index_bound_searches() -> usize {
        INDEX_BOUND_SEARCHES.load(Ordering::SeqCst)
    }

    pub(super) fn record_index_bound_search() {
        INDEX_BOUND_SEARCHES.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn reset_index_segment_accesses() {
        INDEX_SEGMENT_ACCESSES.set(0);
    }

    pub(crate) fn index_segment_accesses() -> usize {
        INDEX_SEGMENT_ACCESSES.get()
    }

    pub(super) fn record_index_segment_access() {
        INDEX_SEGMENT_ACCESSES.set(INDEX_SEGMENT_ACCESSES.get() + 1);
    }

    pub(crate) fn reset_index_segment_reads() {
        INDEX_SEGMENT_READS.set(0);
    }

    pub(crate) fn index_segment_reads() -> usize {
        INDEX_SEGMENT_READS.get()
    }

    pub(super) fn record_index_segment_read() {
        INDEX_SEGMENT_READS.set(INDEX_SEGMENT_READS.get() + 1);
    }

    pub(crate) fn reset_cursor_clones() {
        CURSOR_DIRECTORY_CLONES.set(0);
        CURSOR_READER_CLONES.set(0);
    }

    pub(crate) fn cursor_directory_clones() -> usize {
        CURSOR_DIRECTORY_CLONES.get()
    }

    pub(crate) fn cursor_reader_clones() -> usize {
        CURSOR_READER_CLONES.get()
    }

    pub(super) fn record_cursor_directory_clone() {
        CURSOR_DIRECTORY_CLONES.set(CURSOR_DIRECTORY_CLONES.get() + 1);
    }

    pub(super) fn record_cursor_reader_clone() {
        CURSOR_READER_CLONES.set(CURSOR_READER_CLONES.get() + 1);
    }

    pub(super) fn reset_slot_buffer_encodings() {
        SLOT_BUFFER_ENCODINGS.set(0);
    }

    pub(super) fn slot_buffer_encodings() -> usize {
        SLOT_BUFFER_ENCODINGS.get()
    }

    pub(super) fn record_slot_buffer_encoding() {
        SLOT_BUFFER_ENCODINGS.set(SLOT_BUFFER_ENCODINGS.get() + 1);
    }

    pub(crate) fn reset_latest_max_scans() {
        LATEST_MAX_SCANS.set(0);
    }

    pub(crate) fn latest_max_scans() -> usize {
        LATEST_MAX_SCANS.get()
    }

    pub(super) fn record_latest_max_scan() {
        LATEST_MAX_SCANS.set(LATEST_MAX_SCANS.get() + 1);
    }

    pub(crate) fn reset_latest_max_snapshots() {
        LATEST_MAX_SNAPSHOTS.set(0);
    }

    pub(crate) fn latest_max_snapshots() -> usize {
        LATEST_MAX_SNAPSHOTS.get()
    }

    pub(super) fn record_latest_max_snapshot() {
        LATEST_MAX_SNAPSHOTS.set(LATEST_MAX_SNAPSHOTS.get() + 1);
    }

    pub(crate) fn reset_archived_range_refreshes() {
        ARCHIVED_RANGE_REFRESHES.set(0);
    }

    pub(crate) fn archived_range_refreshes() -> usize {
        ARCHIVED_RANGE_REFRESHES.get()
    }

    pub(super) fn record_archived_range_refresh() {
        ARCHIVED_RANGE_REFRESHES.set(ARCHIVED_RANGE_REFRESHES.get() + 1);
    }

    struct ColdOpenPause {
        timestamp: i64,
        reached: bool,
        released: bool,
    }

    static COLD_OPEN_STARTS: AtomicUsize = AtomicUsize::new(0);
    static COLD_OPEN_PAUSE: std::sync::Mutex<Option<ColdOpenPause>> = std::sync::Mutex::new(None);
    static COLD_OPEN_PAUSE_CV: std::sync::Condvar = std::sync::Condvar::new();

    pub(crate) fn reset_cold_open_starts() {
        COLD_OPEN_STARTS.store(0, Ordering::SeqCst);
    }

    pub(crate) fn cold_open_starts() -> usize {
        COLD_OPEN_STARTS.load(Ordering::SeqCst)
    }

    pub(super) fn note_cold_open_start(_timestamp: i64) {
        COLD_OPEN_STARTS.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn arm_cold_open_pause(timestamp: i64) {
        let mut guard = COLD_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(ColdOpenPause {
            timestamp,
            reached: false,
            released: false,
        });
    }

    pub(crate) fn wait_cold_open_pause_reached() {
        let mut guard = COLD_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !guard.as_ref().is_some_and(|pause| pause.reached) {
            guard = COLD_OPEN_PAUSE_CV
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    pub(crate) fn release_cold_open_pause() {
        let mut guard = COLD_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(pause) = guard.as_mut() {
            pause.released = true;
        }
        COLD_OPEN_PAUSE_CV.notify_all();
    }

    pub(crate) fn clear_cold_open_pause() {
        let mut guard = COLD_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(pause) = guard.as_mut() {
            pause.released = true;
        }
        *guard = None;
        COLD_OPEN_PAUSE_CV.notify_all();
    }

    pub(super) fn maybe_pause_cold_open(timestamp: i64) {
        let mut guard = COLD_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let matches_pause = guard
            .as_ref()
            .is_some_and(|pause| pause.timestamp == timestamp && !pause.released);
        if !matches_pause {
            return;
        }
        if let Some(pause) = guard.as_mut() {
            pause.reached = true;
        }
        COLD_OPEN_PAUSE_CV.notify_all();
        while guard
            .as_ref()
            .is_some_and(|pause| pause.timestamp == timestamp && !pause.released)
        {
            guard = COLD_OPEN_PAUSE_CV
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        if guard
            .as_ref()
            .is_some_and(|pause| pause.timestamp == timestamp)
        {
            *guard = None;
        }
    }

    struct PinAfterOpenPause {
        timestamp: i64,
        reached: bool,
        released: bool,
    }

    static PIN_AFTER_OPEN_PAUSE: std::sync::Mutex<Option<PinAfterOpenPause>> =
        std::sync::Mutex::new(None);
    static PIN_AFTER_OPEN_PAUSE_CV: std::sync::Condvar = std::sync::Condvar::new();

    pub(crate) fn arm_pin_after_open_pause(timestamp: i64) {
        let mut guard = PIN_AFTER_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(PinAfterOpenPause {
            timestamp,
            reached: false,
            released: false,
        });
    }

    pub(crate) fn wait_pin_after_open_pause_reached() {
        let mut guard = PIN_AFTER_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !guard.as_ref().is_some_and(|pause| pause.reached) {
            guard = PIN_AFTER_OPEN_PAUSE_CV
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    pub(crate) fn release_pin_after_open_pause() {
        let mut guard = PIN_AFTER_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(pause) = guard.as_mut() {
            pause.released = true;
        }
        PIN_AFTER_OPEN_PAUSE_CV.notify_all();
    }

    pub(crate) fn clear_pin_after_open_pause() {
        let mut guard = PIN_AFTER_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(pause) = guard.as_mut() {
            pause.released = true;
        }
        *guard = None;
        PIN_AFTER_OPEN_PAUSE_CV.notify_all();
    }

    pub(super) fn maybe_pause_pin_after_open(timestamp: i64) {
        let mut guard = PIN_AFTER_OPEN_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let matches_pause = guard
            .as_ref()
            .is_some_and(|pause| pause.timestamp == timestamp && !pause.released);
        if !matches_pause {
            return;
        }
        if let Some(pause) = guard.as_mut() {
            pause.reached = true;
        }
        PIN_AFTER_OPEN_PAUSE_CV.notify_all();
        while guard
            .as_ref()
            .is_some_and(|pause| pause.timestamp == timestamp && !pause.released)
        {
            guard = PIN_AFTER_OPEN_PAUSE_CV
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        if guard
            .as_ref()
            .is_some_and(|pause| pause.timestamp == timestamp)
        {
            *guard = None;
        }
    }

    struct ReclaimPause {
        key: i64,
        reached: bool,
        released: bool,
    }

    static RECLAIM_PAUSE: std::sync::Mutex<Option<ReclaimPause>> = std::sync::Mutex::new(None);
    static RECLAIM_PAUSE_CV: std::sync::Condvar = std::sync::Condvar::new();

    pub(crate) fn arm_reclaim_pause(key: i64) {
        let mut guard = RECLAIM_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(ReclaimPause {
            key,
            reached: false,
            released: false,
        });
    }

    pub(crate) fn wait_reclaim_pause_reached() {
        let mut guard = RECLAIM_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !guard.as_ref().is_some_and(|pause| pause.reached) {
            guard = RECLAIM_PAUSE_CV
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    pub(crate) fn release_reclaim_pause() {
        let mut guard = RECLAIM_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(pause) = guard.as_mut() {
            pause.released = true;
        }
        RECLAIM_PAUSE_CV.notify_all();
    }

    pub(crate) fn clear_reclaim_pause() {
        let mut guard = RECLAIM_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(pause) = guard.as_mut() {
            pause.released = true;
        }
        *guard = None;
        RECLAIM_PAUSE_CV.notify_all();
    }

    pub(super) fn maybe_pause_reclaim(key: i64) {
        let mut guard = RECLAIM_PAUSE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let matches_pause = guard
            .as_ref()
            .is_some_and(|pause| pause.key == key && !pause.released);
        if !matches_pause {
            return;
        }
        if let Some(pause) = guard.as_mut() {
            pause.reached = true;
        }
        RECLAIM_PAUSE_CV.notify_all();
        while guard
            .as_ref()
            .is_some_and(|pause| pause.key == key && !pause.released)
        {
            guard = RECLAIM_PAUSE_CV
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        if guard.as_ref().is_some_and(|pause| pause.key == key) {
            *guard = None;
        }
    }
}

pub(crate) type IndexSegmentHandle = Arc<RwLock<IndexSegment>>;

fn index_reader_retired_error() -> TmslError {
    TmslError::InvalidData("index reader is retired".into())
}

/// Read guard that keeps the index segment read lock alive for the callback
/// scope. The guard never holds the directory lock.
pub(crate) struct IndexEntryReadGuard<'a> {
    segment: RwLockReadGuard<'a, IndexSegment>,
    entry: IndexEntry,
    entry_index: usize,
}

impl IndexEntryReadGuard<'_> {
    pub(crate) fn entry(&self) -> &IndexEntry {
        &self.entry
    }

    /// Copy the exact slot's custom index region while the segment read lock
    /// is held. The slot was already decoded and validated under this read
    /// lock, so it is read directly without re-probing the timestamp.
    pub(crate) fn index_data(&self) -> Result<Vec<u8>> {
        Ok(self
            .segment
            .custom_index_data_at_slot(self.entry_index)?
            .to_vec())
    }

    /// Evaluate `filter` against the borrowed custom bytes of the exact slot
    /// while the segment read lock is held. The filter width is validated
    /// before accessing the slot and fillers never match.
    pub(crate) fn matches_filter(&self, filter: &CompiledIndexFilter) -> Result<bool> {
        filter.validate_size(self.segment.index_data_size)?;
        if self.entry.is_filler() {
            return Ok(false);
        }
        let custom = self.segment.custom_index_data_at_slot(self.entry_index)?;
        Ok(filter.matches(self.entry.timestamp, custom))
    }
}

/// Owned, stable read handle for one mapped index segment. It can be kept
/// after releasing the directory lock; each read takes the segment read lock
/// and fails with `MmapError` if the segment was idle-closed concurrently.
pub(crate) struct IndexSegmentReader {
    handle: IndexSegmentHandle,
    index_continuous: bool,
    retired: Arc<AtomicBool>,
}

impl Clone for IndexSegmentReader {
    fn clone(&self) -> Self {
        #[cfg(test)]
        test_hooks::record_cursor_reader_clone();
        Self {
            handle: self.handle.clone(),
            index_continuous: self.index_continuous,
            retired: Arc::clone(&self.retired),
        }
    }
}

impl IndexSegmentReader {
    fn new(handle: IndexSegmentHandle, index_continuous: bool, retired: Arc<AtomicBool>) -> Self {
        Self {
            handle,
            index_continuous,
            retired,
        }
    }

    fn read_mapped(&self) -> Result<RwLockReadGuard<'_, IndexSegment>> {
        let seg = read_index_segment(&self.handle)?;
        if self.retired.load(Ordering::SeqCst) {
            return Err(index_reader_retired_error());
        }
        if seg.mmap.is_none() {
            return Err(TmslError::MmapError("index segment closed".into()));
        }
        Ok(seg)
    }

    #[cfg(test)]
    pub(crate) fn start_timestamp(&self) -> Result<i64> {
        let seg = self.read_mapped()?;
        Ok(seg.start_timestamp)
    }

    #[cfg(test)]
    pub(crate) fn find_exact(
        &self,
        timestamp: i64,
        index_continuous: bool,
    ) -> Result<Option<IndexEntry>> {
        let seg = self.read_mapped()?;
        Ok(seg.find_exact_cs(timestamp, index_continuous))
    }

    #[cfg(test)]
    pub(crate) fn find_visible_entry_with_index_data(
        &self,
        timestamp: i64,
        index_continuous: bool,
    ) -> Result<Option<(IndexEntry, Vec<u8>)>> {
        let seg = self.read_mapped()?;
        Ok(seg.find_visible_entry_with_index_data_cs(timestamp, index_continuous))
    }

    /// Re-read the exact entry while holding the segment read lock. The
    /// returned guard keeps the lock alive for the caller's callback; no
    /// directory lock is held at any point.
    pub(crate) fn lock_checked_entry(
        &self,
        timestamp: i64,
    ) -> Result<Option<IndexEntryReadGuard<'_>>> {
        let seg = self.read_mapped()?;
        seg.touch();
        #[cfg(test)]
        test_hooks::record_index_segment_access();
        let Some((entry_index, entry)) =
            seg.find_entry_index_and_entry_cs(timestamp, self.index_continuous, None)
        else {
            return Ok(None);
        };
        Ok(Some(IndexEntryReadGuard {
            segment: seg,
            entry,
            entry_index,
        }))
    }

    #[cfg(test)]
    pub(crate) fn same_segment(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.handle, &other.handle)
    }
}

/// Pinned point lookup: the owning segment handle plus the exact entry decoded
/// from it, without holding the directory lock or a segment lock across calls.
pub(crate) struct PinnedIndexEntry {
    #[cfg(test)]
    pub(crate) reader: IndexSegmentReader,
    pub(crate) entry: IndexEntry,
}

#[derive(Clone)]
pub(crate) enum IndexSegmentEntryState {
    Open(IndexSegmentHandle),
    Closed(IndexSegmentMeta),
}

fn index_segment_lock_poisoned() -> TmslError {
    TmslError::InvalidData("index segment lock poisoned".into())
}

fn read_index_segment(handle: &IndexSegmentHandle) -> Result<RwLockReadGuard<'_, IndexSegment>> {
    #[cfg(test)]
    test_hooks::record_index_segment_read();
    handle.read().map_err(|_| index_segment_lock_poisoned())
}

fn write_index_segment(handle: &IndexSegmentHandle) -> Result<RwLockWriteGuard<'_, IndexSegment>> {
    handle.write().map_err(|_| index_segment_lock_poisoned())
}

struct IndexDirectoryState {
    segments: BTreeMap<i64, IndexSegmentEntryState>,
    segment_generations: HashMap<i64, u64>,
    next_segment_generation: u64,
    dirty_sink: Option<SegmentDirtySink>,
    base_timestamp: Option<i64>,
}

/// Shared index segment directory. Cloning this handle shares the same stable
/// directory, continuous base timestamp and retirement state. Directory write
/// operations serialize cold open, install, close and removal; the directory
/// lock is never held while waiting on a published segment lock.
pub(crate) struct IndexDirectory {
    inner: Arc<RwLock<IndexDirectoryState>>,
    retired: Arc<AtomicBool>,
}

impl Clone for IndexDirectory {
    fn clone(&self) -> Self {
        #[cfg(test)]
        test_hooks::record_cursor_directory_clone();
        Self {
            inner: Arc::clone(&self.inner),
            retired: Arc::clone(&self.retired),
        }
    }
}

impl IndexDirectory {
    fn new(dirty_sink: Option<SegmentDirtySink>, base_timestamp: Option<i64>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(IndexDirectoryState {
                segments: BTreeMap::new(),
                segment_generations: HashMap::new(),
                next_segment_generation: 0,
                dirty_sink,
                base_timestamp,
            })),
            retired: Arc::new(AtomicBool::new(false)),
        }
    }

    fn from_closed_metas(
        metas: Vec<IndexSegmentMeta>,
        dirty_sink: Option<SegmentDirtySink>,
        base_timestamp: Option<i64>,
    ) -> Self {
        let mut segments = BTreeMap::new();
        let mut segment_generations = HashMap::new();
        let mut next_segment_generation = 0u64;
        for meta in metas {
            next_segment_generation = next_segment_generation.saturating_add(1);
            let key = meta.start_timestamp;
            segment_generations.insert(key, next_segment_generation);
            segments.insert(key, IndexSegmentEntryState::Closed(meta));
        }
        Self {
            inner: Arc::new(RwLock::new(IndexDirectoryState {
                segments,
                segment_generations,
                next_segment_generation,
                dirty_sink,
                base_timestamp,
            })),
            retired: Arc::new(AtomicBool::new(false)),
        }
    }

    fn bump_generation(state: &mut IndexDirectoryState, key: i64) -> u64 {
        state.next_segment_generation = state.next_segment_generation.saturating_add(1);
        let generation = state.next_segment_generation;
        state.segment_generations.insert(key, generation);
        generation
    }

    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::SeqCst)
    }

    fn ensure_not_retired(&self) -> Result<()> {
        if self.is_retired() {
            return Err(index_reader_retired_error());
        }
        Ok(())
    }

    /// Retire this directory: refuse mapped access and installs, not metadata lookups.
    /// The retired flag is published before waiting for the directory write
    /// lock so an in-flight cold open observes retirement and aborts install.
    pub(crate) fn retire(&self) -> Result<()> {
        self.retired.store(true, Ordering::SeqCst);
        let _state = self.write()?;
        Ok(())
    }

    pub(crate) fn base_timestamp(&self) -> Result<Option<i64>> {
        Ok(self.read()?.base_timestamp)
    }

    fn read(&self) -> Result<RwLockReadGuard<'_, IndexDirectoryState>> {
        self.inner
            .read()
            .map_err(|_| TmslError::InvalidData("index segment directory lock poisoned".into()))
    }

    fn write(&self) -> Result<RwLockWriteGuard<'_, IndexDirectoryState>> {
        self.inner
            .write()
            .map_err(|_| TmslError::InvalidData("index segment directory lock poisoned".into()))
    }

    // Snapshot helpers kept for cross-module read compatibility. They clone the
    // stable entry identity under a short directory read lock; callers then lock
    // the returned segment handle themselves.
    pub(crate) fn get(&self, key: &i64) -> Option<IndexSegmentEntryState> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.segments.get(key).cloned()
    }

    pub(crate) fn len(&self) -> usize {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.segments.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn contains_key(&self, key: &i64) -> bool {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.segments.contains_key(key)
    }

    pub(crate) fn keys(&self) -> Vec<i64> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.segments.keys().copied().collect()
    }

    pub(crate) fn insert(
        &self,
        key: i64,
        entry: IndexSegmentEntryState,
    ) -> Result<Option<IndexSegmentEntryState>> {
        let mut state = self.write()?;
        self.ensure_not_retired()?;
        let old = state.segments.insert(key, entry);
        Self::bump_generation(&mut state, key);
        Ok(old)
    }

    #[cfg(test)]
    pub(crate) fn remove(&self, key: &i64) -> Option<IndexSegmentEntryState> {
        let mut state = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let old = state.segments.remove(key);
        state.segment_generations.remove(key);
        old
    }

    /// Remove an exact closed generation. The slot must still hold the same
    /// closed generation observed in the snapshot; an open entry or newer
    /// generation is left untouched.
    fn remove_closed_generation(
        &self,
        key: i64,
        expected_generation: u64,
    ) -> Result<Option<IndexSegmentMeta>> {
        let mut state = self.write()?;
        let same = matches!(
            state.segments.get(&key),
            Some(IndexSegmentEntryState::Closed(_))
        ) && state
            .segment_generations
            .get(&key)
            .is_some_and(|generation| *generation == expected_generation);
        if !same {
            return Ok(None);
        }
        let removed = match state.segments.remove(&key) {
            Some(IndexSegmentEntryState::Closed(meta)) => meta,
            _ => return Ok(None),
        };
        state.segment_generations.remove(&key);
        Ok(Some(removed))
    }

    pub(crate) fn last_key(&self) -> Option<i64> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.segments.keys().next_back().copied()
    }

    fn first_key_in_range(&self, start_ts: i64, end_ts: i64) -> Option<i64> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .range(..start_ts)
            .next_back()
            .or_else(|| state.segments.range(start_ts..=end_ts).next())
            .map(|(key, _)| *key)
    }

    fn last_key_in_range(&self, end_ts: i64) -> Option<i64> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .range(..=end_ts)
            .next_back()
            .map(|(key, _)| *key)
    }

    fn next_key_after(&self, segment_start_timestamp: i64) -> Option<i64> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .range((
                std::ops::Bound::Excluded(segment_start_timestamp),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .map(|(key, _)| *key)
    }

    /// Clone the first directory entry whose segment key is greater than
    /// `timestamp`. The directory guard is released before the caller inspects
    /// the entry (which may lock an open segment).
    fn first_entry_after(&self, timestamp: i64) -> Option<IndexSegmentEntryState> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .range((
                std::ops::Bound::Excluded(timestamp),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .map(|(_, entry)| entry.clone())
    }

    fn previous_key_before(&self, segment_start_timestamp: i64) -> Option<i64> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .range(..segment_start_timestamp)
            .next_back()
            .map(|(key, _)| *key)
    }

    fn open_entries_snapshot(&self) -> Vec<(i64, IndexSegmentHandle)> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .iter()
            .filter_map(|(key, entry)| match entry {
                IndexSegmentEntryState::Open(handle) => Some((*key, Arc::clone(handle))),
                IndexSegmentEntryState::Closed(_) => None,
            })
            .collect()
    }

    fn closed_entries_snapshot(&self) -> Vec<(i64, IndexSegmentMeta, u64)> {
        let state = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .iter()
            .filter_map(|(key, entry)| match entry {
                IndexSegmentEntryState::Closed(meta) => state
                    .segment_generations
                    .get(key)
                    .copied()
                    .map(|generation| (*key, meta.clone(), generation)),
                IndexSegmentEntryState::Open(_) => None,
            })
            .collect()
    }

    /// Permanently retire the directory and unmap every open index segment.
    ///
    /// `read_only` skips sync before unmapping so read-only datasets release
    /// their mappings without attempting any file flush. Writable shutdown
    /// attempts sync first and retains the old mapping for any segment whose
    /// sync fails; all remaining segments are still attempted and the first
    /// error is returned.
    #[cfg(test)]
    pub(crate) fn close_all(&self, read_only: bool) -> Result<()> {
        self.retire()?;
        let handles = self.open_entries_snapshot();
        let mut first_error = None;
        for (key, handle) in handles {
            if let Err(error) = self.close_open_segment_for_shutdown(key, &handle, read_only) {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    #[cfg(test)]
    fn close_open_segment_for_shutdown(
        &self,
        key: i64,
        handle: &IndexSegmentHandle,
        read_only: bool,
    ) -> Result<()> {
        let mut seg = write_index_segment(handle)?;
        if seg.mmap.is_none() {
            return Ok(());
        }
        let mut directory = self.write()?;
        let same = matches!(
            directory.segments.get(&key),
            Some(IndexSegmentEntryState::Open(current)) if Arc::ptr_eq(current, handle)
        );
        if !same {
            return Ok(());
        }
        if !read_only {
            seg.sync()?;
        }
        let last_timestamp = seg.last_timestamp();
        let first_timestamp = seg.first_timestamp_cached();
        let meta = IndexSegmentMeta::new_with_timestamp_range(
            seg.path.clone(),
            seg.start_timestamp,
            seg.entries_capacity,
            seg.wrote_count,
            seg.header_size,
            seg.base_block_offset,
            seg.index_data_size,
            first_timestamp,
            last_timestamp,
        );
        seg.close_for_shutdown();
        directory
            .segments
            .insert(key, IndexSegmentEntryState::Closed(meta));
        Self::bump_generation(&mut directory, key);
        Ok(())
    }

    fn validate_open_handle(
        &self,
        handle: &IndexSegmentHandle,
        refresh: bool,
    ) -> Result<IndexSegmentHandle> {
        let seg = read_index_segment(handle)?;
        if self.is_retired() {
            return Err(index_reader_retired_error());
        }
        if seg.mmap.is_none() {
            return Err(TmslError::MmapError("index segment closed".into()));
        }
        if refresh {
            seg.touch();
            #[cfg(test)]
            test_hooks::record_index_segment_access();
        }
        drop(seg);
        Ok(Arc::clone(handle))
    }

    /// Resolve an index segment for both reader and writer paths.
    ///
    /// Already-open entries clone their handle under a short directory read
    /// lock and validate the mapping under the segment read lock after the
    /// directory lock is released. A closed entry performs file I/O and install
    /// while holding the directory write lock; the new segment is private until
    /// installed, so the directory lock never waits on a published segment lock.
    /// An unmapped open handle is never remapped in place and returns MmapError.
    fn open_or_get_segment(
        &self,
        start_timestamp: i64,
        segment_size: u64,
        index_data_size: u32,
        index_continuous: bool,
        refresh: bool,
    ) -> Result<Option<IndexSegmentHandle>> {
        self.open_or_get_segment_with_access(
            start_timestamp,
            segment_size,
            index_data_size,
            index_continuous,
            refresh,
            false,
        )
    }

    /// Resolve a point segment without taking the published segment lock.
    /// Validation, touch and access accounting happen in the checked-entry
    /// guard under a single segment read lock.
    fn open_or_get_segment_for_point(
        &self,
        start_timestamp: i64,
        segment_size: u64,
        index_data_size: u32,
        index_continuous: bool,
    ) -> Result<Option<IndexSegmentHandle>> {
        self.open_or_get_segment_with_access(
            start_timestamp,
            segment_size,
            index_data_size,
            index_continuous,
            false,
            true,
        )
    }

    fn open_or_get_segment_with_access(
        &self,
        start_timestamp: i64,
        segment_size: u64,
        index_data_size: u32,
        index_continuous: bool,
        refresh: bool,
        deferred_access: bool,
    ) -> Result<Option<IndexSegmentHandle>> {
        let existing = {
            let directory = self.read()?;
            match directory.segments.get(&start_timestamp) {
                Some(IndexSegmentEntryState::Open(handle)) => Some(Arc::clone(handle)),
                Some(IndexSegmentEntryState::Closed(_)) => None,
                None => return Ok(None),
            }
        };
        if let Some(handle) = existing {
            if deferred_access {
                return Ok(Some(handle));
            }
            return self.validate_open_handle(&handle, refresh).map(Some);
        }

        let mut directory = self.write()?;
        let meta = match directory.segments.get(&start_timestamp) {
            Some(IndexSegmentEntryState::Open(handle)) => {
                let handle = Arc::clone(handle);
                drop(directory);
                if deferred_access {
                    return Ok(Some(handle));
                }
                return self.validate_open_handle(&handle, refresh).map(Some);
            }
            Some(IndexSegmentEntryState::Closed(meta)) => meta.clone(),
            None => return Ok(None),
        };
        let path = meta.path.clone();
        let meta_start = meta.start_timestamp;
        let dirty_sink = directory.dirty_sink.clone();

        #[cfg(test)]
        {
            test_hooks::note_cold_open_start(meta_start);
            test_hooks::maybe_pause_cold_open(meta_start);
        }
        if self.is_retired() {
            return Err(index_reader_retired_error());
        }
        let mut seg = IndexSegment::open_with_continuous(
            &path,
            meta_start,
            segment_size,
            index_data_size,
            index_continuous,
        )?;
        seg.set_dirty_sink(dirty_sink);
        if self.is_retired() {
            return Err(index_reader_retired_error());
        }
        let handle = Arc::new(RwLock::new(seg));
        directory.segments.insert(
            start_timestamp,
            IndexSegmentEntryState::Open(Arc::clone(&handle)),
        );
        Self::bump_generation(&mut directory, start_timestamp);
        drop(directory);
        #[cfg(test)]
        if !deferred_access {
            test_hooks::record_index_segment_access();
        }
        Ok(Some(handle))
    }
}

/// Result of preparing an in-place custom-region update for one timestamp.
///
/// `Real` holds an exclusive segment borrow until `commit` or drop; `Filler`
/// and `Missing` distinguish a deleted slot from an absent one.
pub(crate) enum PreparedIndexDataUpdate<'a> {
    Real(segment::IndexDataUpdateGuard<'a>),
    Filler,
    Missing,
}

enum IndexDataUpdateInput<'a> {
    Whole(Option<&'a [u8]>),
    Patch { offset: usize, data: &'a [u8] },
}

fn validate_index_data(index_data: Option<&[u8]>, index_data_size: u32) -> Result<()> {
    if let Some(bytes) = index_data {
        if bytes.len() != index_data_size as usize {
            return Err(TmslError::InvalidData(format!(
                "index data length {} does not match index_data_size {}",
                bytes.len(),
                index_data_size
            )));
        }
    }
    Ok(())
}

fn validate_index_data_patch(offset: usize, index_data: &[u8], index_data_size: u32) -> Result<()> {
    let end = offset
        .checked_add(index_data.len())
        .ok_or_else(|| TmslError::InvalidData("index data patch range overflow".into()))?;
    if end > index_data_size as usize {
        return Err(TmslError::InvalidData(format!(
            "index data patch [{}..{}) exceeds index_data_size {}",
            offset, end, index_data_size
        )));
    }
    Ok(())
}

pub(crate) trait ArchivedIndexTimestampRangeSink {
    fn set_archived_index_timestamp_range(&mut self, range: Option<(i64, i64)>) -> Result<()>;
}

#[derive(Clone)]
pub(crate) struct IndexEntryPosition {
    pub(crate) segment_start_timestamp: i64,
    pub(crate) entry_index: usize,
    pub(crate) timestamp: i64,
    pub(crate) segment: IndexSegmentReader,
    /// Internal seek hint: reuse `segment` only if the directory selects the
    /// same segment key, without treating `timestamp` as a continuation in
    /// this direction.
    pub(crate) held_only: bool,
}

impl std::fmt::Debug for IndexEntryPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexEntryPosition")
            .field("segment_start_timestamp", &self.segment_start_timestamp)
            .field("entry_index", &self.entry_index)
            .field("timestamp", &self.timestamp)
            .finish()
    }
}

impl PartialEq for IndexEntryPosition {
    fn eq(&self, other: &Self) -> bool {
        self.segment_start_timestamp == other.segment_start_timestamp
            && self.entry_index == other.entry_index
            && self.timestamp == other.timestamp
    }
}

impl Eq for IndexEntryPosition {}

fn index_segment_capacity_entries(
    segment_size: u64,
    index_header_size: u64,
    entry_stride: usize,
) -> Result<usize> {
    if segment_size <= index_header_size {
        return Err(TmslError::InvalidData(format!(
            "index segment size {} is too small",
            segment_size
        )));
    }
    let capacity = ((segment_size - index_header_size) / entry_stride as u64) as usize;
    if capacity == 0 {
        return Err(TmslError::InvalidData(format!(
            "index segment size {} cannot hold an index entry",
            segment_size
        )));
    }
    Ok(capacity)
}

fn continuous_segment_start_for(timestamp: i64, base: i64, capacity: usize) -> Result<i64> {
    if timestamp < base {
        return Err(TmslError::NotFound(format!(
            "timestamp {} is before continuous index base {}",
            timestamp, base
        )));
    }
    // base and timestamp are valid i64 values whose span can exceed the
    // i64 range; segment math runs in i128 and the boundary must stay
    // representable as an i64 timestamp.
    let capacity = capacity as i128;
    let ordinal = (timestamp as i128 - base as i128) / capacity;
    let start = base as i128 + ordinal * capacity;
    i64::try_from(start).map_err(|_| {
        TmslError::InvalidData(format!(
            "continuous segment boundary {} for timestamp {} is not representable",
            start, timestamp
        ))
    })
}

/// Range-cursor behavior for shared index navigation.
#[derive(Clone, Copy, Default)]
pub(crate) struct IndexCursorSpec<'a> {
    visible_only: bool,
    filter: Option<&'a CompiledIndexFilter>,
}

impl<'a> IndexCursorSpec<'a> {
    /// Match the legacy unfiltered cursor: all slots, including filler.
    #[cfg(test)]
    pub(crate) fn all() -> Self {
        Self::default()
    }

    /// Match visible entries only: filler slots are skipped.
    pub(crate) fn visible() -> Self {
        Self {
            visible_only: true,
            filter: None,
        }
    }

    /// Match visible entries whose custom index bytes satisfy `filter`.
    pub(crate) fn filtered(filter: &'a CompiledIndexFilter) -> Self {
        Self {
            visible_only: true,
            filter: Some(filter),
        }
    }

    fn validate(&self, index_data_size: u32) -> Result<()> {
        if let Some(filter) = self.filter {
            filter.validate_size(index_data_size)?;
        }
        Ok(())
    }
}

/// Selected index entry and position for advancing the cursor. No lock is held.
pub(crate) struct IndexCursorEntry {
    pub(crate) position: IndexEntryPosition,
    pub(crate) entry: IndexEntry,
}

struct IndexCursorMatch {
    position: IndexEntryPosition,
    entry: IndexEntry,
}

fn cursor_not_found(segment_start_timestamp: i64) -> TmslError {
    TmslError::NotFound(format!("no index segment at {}", segment_start_timestamp))
}

fn cursor_forward_start_index(
    seg: &IndexSegment,
    ic: bool,
    same: Option<&IndexEntryPosition>,
    scan_start: i64,
) -> Option<(i64, Option<usize>)> {
    let Some(position) = same else {
        return Some((
            scan_start,
            Some(TimeIndex::lower_bound_cs_probed(seg, scan_start, ic)),
        ));
    };
    // A stale out-of-range slot hint falls back to ordinary range resolution.
    if position.entry_index >= seg.wrote_count {
        return Some((
            scan_start,
            Some(TimeIndex::lower_bound_cs_probed(seg, scan_start, ic)),
        ));
    }
    let bound = scan_start.max(position.timestamp.checked_add(1)?);
    let Some(next_index) = position.entry_index.checked_add(1) else {
        return Some((
            bound,
            Some(TimeIndex::lower_bound_cs_probed(seg, bound, ic)),
        ));
    };
    if next_index >= seg.wrote_count {
        return Some((bound, None));
    }
    if ic {
        let slot_matches = (seg.start_timestamp as i128) + position.entry_index as i128
            == position.timestamp as i128;
        let next_timestamp = (seg.start_timestamp as i128) + next_index as i128;
        if slot_matches && next_timestamp >= bound as i128 {
            return Some((bound, Some(next_index)));
        }
        return Some((
            bound,
            Some(TimeIndex::lower_bound_cs_probed(seg, bound, ic)),
        ));
    }
    let slot_matches = TimeIndex::cursor_slot_matches(seg, position);
    if slot_matches
        && seg
            .read_timestamp_at_index(next_index)
            .is_some_and(|timestamp| timestamp >= bound)
    {
        Some((bound, Some(next_index)))
    } else {
        Some((
            bound,
            Some(TimeIndex::lower_bound_cs_probed(seg, bound, ic)),
        ))
    }
}

enum CursorSegmentScan {
    Found {
        entry_index: usize,
        entry: IndexEntry,
    },
    NextSegment,
    Done,
}

fn scan_forward_segment(
    seg: &IndexSegment,
    ic: bool,
    same: Option<&IndexEntryPosition>,
    scan_start: i64,
    end_ts: i64,
    visible_only: bool,
    filter: Option<&CompiledIndexFilter>,
) -> Result<CursorSegmentScan> {
    let Some((bound, start_index)) = cursor_forward_start_index(seg, ic, same, scan_start) else {
        return Ok(CursorSegmentScan::Done);
    };
    let Some(start_index) = start_index else {
        return Ok(CursorSegmentScan::NextSegment);
    };

    let mut fast_filler_start = None;
    for entry_index in start_index..seg.wrote_count {
        if filter.is_some() {
            let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
            if entry.timestamp < bound {
                continue;
            }
            if entry.timestamp > end_ts {
                return Ok(CursorSegmentScan::Done);
            }
            if entry.is_filler() {
                fast_filler_start = Some(entry_index + 1);
                break;
            }
            if let Some(filter) = filter {
                if !filter.matches(entry.timestamp, index_data) {
                    continue;
                }
            }
            return Ok(CursorSegmentScan::Found { entry_index, entry });
        }
        let entry = seg.read_entry_at_index(entry_index)?;
        if entry.timestamp < bound {
            continue;
        }
        if entry.timestamp > end_ts {
            return Ok(CursorSegmentScan::Done);
        }
        if visible_only && entry.is_filler() {
            fast_filler_start = Some(entry_index + 1);
            break;
        }
        return Ok(CursorSegmentScan::Found { entry_index, entry });
    }
    if let Some(fast_start) = fast_filler_start {
        for entry_index in fast_start..seg.wrote_count {
            if filter.is_some() {
                let (entry, index_data) = seg.read_cursor_entry_and_index_data_at(entry_index)?;
                if entry.timestamp < bound {
                    continue;
                }
                if entry.timestamp > end_ts {
                    return Ok(CursorSegmentScan::Done);
                }
                if entry.is_filler() {
                    continue;
                }
                if let Some(filter) = filter {
                    if !filter.matches(entry.timestamp, index_data) {
                        continue;
                    }
                }
                return Ok(CursorSegmentScan::Found { entry_index, entry });
            }
            let entry = seg.read_cursor_entry_at_index(entry_index)?;
            if entry.timestamp < bound {
                continue;
            }
            if entry.timestamp > end_ts {
                return Ok(CursorSegmentScan::Done);
            }
            if visible_only && entry.is_filler() {
                continue;
            }
            return Ok(CursorSegmentScan::Found { entry_index, entry });
        }
    }

    Ok(CursorSegmentScan::NextSegment)
}

fn cursor_next_forward_in_place<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: &mut Option<IndexEntryPosition>,
    visible_only: bool,
    filter: Option<&CompiledIndexFilter>,
) -> Result<Option<IndexEntry>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    if start_ts > end_ts {
        return Ok(None);
    }

    let scan_start = start_ts;
    let mut active = cursor.as_ref().is_some_and(|position| !position.held_only);
    let mut key = if active {
        cursor
            .as_ref()
            .map(|position| position.segment_start_timestamp)
    } else {
        directory.first_key_in_range(scan_start, end_ts)
    };

    while let Some(segment_start_timestamp) = key {
        if segment_start_timestamp > end_ts {
            return Ok(None);
        }
        let reuse_held = cursor
            .as_ref()
            .is_some_and(|position| position.segment_start_timestamp == segment_start_timestamp);
        if reuse_held {
            let outcome = {
                let position = cursor.as_ref().expect("cursor checked above");
                let seg = position.segment.read_mapped()?;
                let same = if active { Some(position) } else { None };
                scan_forward_segment(&seg, ic, same, scan_start, end_ts, visible_only, filter)?
            };
            match outcome {
                CursorSegmentScan::Found { entry_index, entry } => {
                    let position = cursor.as_mut().expect("cursor checked above");
                    position.entry_index = entry_index;
                    position.timestamp = entry.timestamp;
                    position.held_only = false;
                    return Ok(Some(entry));
                }
                CursorSegmentScan::Done => return Ok(None),
                CursorSegmentScan::NextSegment => {
                    key = directory.next_key_after(segment_start_timestamp);
                    active = false;
                    continue;
                }
            }
        }

        let reader = match lookup(segment_start_timestamp, true)? {
            Some(reader) => {
                #[cfg(test)]
                test_hooks::maybe_pause_pin_after_open(segment_start_timestamp);
                reader
            }
            None => return Err(cursor_not_found(segment_start_timestamp)),
        };
        let outcome = {
            let seg = reader.read_mapped()?;
            scan_forward_segment(&seg, ic, None, scan_start, end_ts, visible_only, filter)?
        };
        match outcome {
            CursorSegmentScan::Found { entry_index, entry } => {
                *cursor = Some(IndexEntryPosition {
                    segment_start_timestamp,
                    entry_index,
                    timestamp: entry.timestamp,
                    segment: reader,
                    held_only: false,
                });
                return Ok(Some(entry));
            }
            CursorSegmentScan::Done => return Ok(None),
            CursorSegmentScan::NextSegment => {
                key = directory.next_key_after(segment_start_timestamp);
                active = false;
            }
        }
    }

    Ok(None)
}

fn cursor_next_forward<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<&IndexEntryPosition>,
    visible_only: bool,
    filter: Option<&CompiledIndexFilter>,
) -> Result<Option<IndexCursorMatch>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    let mut owned = cursor.cloned();
    let entry = cursor_next_forward_in_place(
        directory,
        ic,
        lookup,
        start_ts,
        end_ts,
        &mut owned,
        visible_only,
        filter,
    )?;
    Ok(entry.map(|entry| IndexCursorMatch {
        position: owned.expect("matched entry updates the cursor"),
        entry,
    }))
}

fn cursor_next_at_or_after<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<&IndexEntryPosition>,
    spec: IndexCursorSpec<'_>,
) -> Result<Option<IndexCursorMatch>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    cursor_next_forward(
        directory,
        ic,
        lookup,
        start_ts,
        end_ts,
        cursor,
        spec.visible_only,
        spec.filter,
    )
}

fn cursor_next_batch_forward<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<&IndexEntryPosition>,
    visible_only: bool,
    filter: Option<&CompiledIndexFilter>,
    limit: usize,
) -> Result<Vec<IndexCursorMatch>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    if limit == 0 || start_ts > end_ts {
        return Ok(Vec::new());
    }

    let mut matches = Vec::with_capacity(limit.min(1024));
    let mut scan_start = start_ts;
    let held = cursor;
    let mut active = cursor.filter(|position| !position.held_only);
    let mut key = active
        .map(|position| position.segment_start_timestamp)
        .or_else(|| directory.first_key_in_range(scan_start, end_ts));

    while let Some(segment_start_timestamp) = key {
        if segment_start_timestamp > end_ts {
            break;
        }
        let reader = match held {
            Some(position) if position.segment_start_timestamp == segment_start_timestamp => {
                position.segment.clone()
            }
            _ => match lookup(segment_start_timestamp, true)? {
                Some(reader) => {
                    #[cfg(test)]
                    test_hooks::maybe_pause_pin_after_open(segment_start_timestamp);
                    reader
                }
                None => return Err(cursor_not_found(segment_start_timestamp)),
            },
        };
        let seg = reader.read_mapped()?;
        let same =
            active.filter(|position| position.segment_start_timestamp == segment_start_timestamp);
        let Some((bound, start_index)) = cursor_forward_start_index(&seg, ic, same, scan_start)
        else {
            return Ok(matches);
        };
        let Some(start_index) = start_index else {
            drop(seg);
            key = directory.next_key_after(segment_start_timestamp);
            active = None;
            continue;
        };

        for entry_index in start_index..seg.wrote_count {
            if filter.is_some() {
                let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
                if entry.timestamp < bound {
                    continue;
                }
                if entry.timestamp > end_ts {
                    return Ok(matches);
                }
                if entry.is_filler() {
                    continue;
                }
                if let Some(filter) = filter {
                    if !filter.matches(entry.timestamp, index_data) {
                        continue;
                    }
                }
                let timestamp = entry.timestamp;
                matches.push(IndexCursorMatch {
                    position: IndexEntryPosition {
                        segment_start_timestamp,
                        entry_index,
                        timestamp,
                        segment: reader.clone(),
                        held_only: false,
                    },
                    entry,
                });
                if matches.len() == limit {
                    return Ok(matches);
                }
                let Some(next_start) = timestamp.checked_add(1) else {
                    return Ok(matches);
                };
                if next_start > end_ts {
                    return Ok(matches);
                }
                scan_start = next_start;
            } else {
                let entry = seg.read_entry_at_index(entry_index)?;
                if entry.timestamp < bound {
                    continue;
                }
                if entry.timestamp > end_ts {
                    return Ok(matches);
                }
                if visible_only && entry.is_filler() {
                    continue;
                }
                let timestamp = entry.timestamp;
                matches.push(IndexCursorMatch {
                    position: IndexEntryPosition {
                        segment_start_timestamp,
                        entry_index,
                        timestamp,
                        segment: reader.clone(),
                        held_only: false,
                    },
                    entry,
                });
                if matches.len() == limit {
                    return Ok(matches);
                }
                let Some(next_start) = timestamp.checked_add(1) else {
                    return Ok(matches);
                };
                if next_start > end_ts {
                    return Ok(matches);
                }
                scan_start = next_start;
            }
        }

        drop(seg);
        key = directory.next_key_after(segment_start_timestamp);
        active = None;
    }

    Ok(matches)
}

fn cursor_next_batch_at_or_after<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<&IndexEntryPosition>,
    spec: IndexCursorSpec<'_>,
    limit: usize,
) -> Result<Vec<IndexCursorMatch>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    cursor_next_batch_forward(
        directory,
        ic,
        lookup,
        start_ts,
        end_ts,
        cursor,
        spec.visible_only,
        spec.filter,
        limit,
    )
}

enum ReverseSegmentBounds {
    Range(usize, usize, i64),
    NextSegment,
    Done,
}

fn reverse_segment_bounds(
    seg: &IndexSegment,
    ic: bool,
    same: Option<&IndexEntryPosition>,
    start_ts: i64,
    end_ts: i64,
) -> ReverseSegmentBounds {
    let same_in_bounds = same.filter(|position| position.entry_index < seg.wrote_count);
    let bound_end = match same_in_bounds {
        Some(position) => match position.timestamp.checked_sub(1) {
            Some(exclusive) => end_ts.min(exclusive),
            None => return ReverseSegmentBounds::Done,
        },
        None => end_ts,
    };

    let (lower_bound, last_index) = if ic {
        let lower_bound = TimeIndex::lower_bound_cs_probed(seg, start_ts, ic);
        let upper_bound = TimeIndex::upper_bound_cs_probed(seg, bound_end, ic);
        if lower_bound >= upper_bound {
            return ReverseSegmentBounds::NextSegment;
        }
        (lower_bound, upper_bound - 1)
    } else {
        let lower_bound = TimeIndex::lower_bound_cs_probed(seg, start_ts, ic);
        let slot_matches =
            same_in_bounds.is_some_and(|position| TimeIndex::cursor_slot_matches(seg, position));
        let before_index = same_in_bounds.and_then(|position| position.entry_index.checked_sub(1));
        let adjacent_upper_index = if !slot_matches {
            None
        } else {
            before_index.filter(|index| {
                seg.read_timestamp_at_index(*index)
                    .is_some_and(|timestamp| timestamp <= bound_end)
            })
        };
        let last_index = match adjacent_upper_index {
            Some(index) => index,
            None => {
                let upper_bound = TimeIndex::upper_bound_cs_probed(seg, bound_end, ic);
                if lower_bound >= upper_bound {
                    return ReverseSegmentBounds::NextSegment;
                }
                match (same_in_bounds, slot_matches) {
                    (Some(_), true) => match before_index {
                        Some(index) => index.min(upper_bound - 1),
                        None => return ReverseSegmentBounds::NextSegment,
                    },
                    _ => upper_bound - 1,
                }
            }
        };
        (lower_bound, last_index)
    };
    if last_index < lower_bound {
        return ReverseSegmentBounds::NextSegment;
    }
    ReverseSegmentBounds::Range(lower_bound, last_index, bound_end)
}

fn scan_reverse_segment(
    seg: &IndexSegment,
    ic: bool,
    same: Option<&IndexEntryPosition>,
    start_ts: i64,
    end_ts: i64,
    visible_only: bool,
    filter: Option<&CompiledIndexFilter>,
) -> Result<CursorSegmentScan> {
    let (lower_bound, last_index, bound_end) =
        match reverse_segment_bounds(seg, ic, same, start_ts, end_ts) {
            ReverseSegmentBounds::Range(lower, last, end) => (lower, last, end),
            ReverseSegmentBounds::NextSegment => return Ok(CursorSegmentScan::NextSegment),
            ReverseSegmentBounds::Done => return Ok(CursorSegmentScan::Done),
        };
    let mut fast_filler_before = None;
    for entry_index in (lower_bound..=last_index).rev() {
        if filter.is_some() {
            let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
            if entry.timestamp > bound_end {
                continue;
            }
            if entry.timestamp < start_ts {
                return Ok(CursorSegmentScan::Done);
            }
            if entry.is_filler() {
                fast_filler_before = Some(entry_index);
                break;
            }
            if let Some(filter) = filter {
                if !filter.matches(entry.timestamp, index_data) {
                    continue;
                }
            }
            return Ok(CursorSegmentScan::Found { entry_index, entry });
        }
        let entry = seg.read_entry_at_index(entry_index)?;
        if entry.timestamp > bound_end {
            continue;
        }
        if entry.timestamp < start_ts {
            return Ok(CursorSegmentScan::Done);
        }
        if visible_only && entry.is_filler() {
            fast_filler_before = Some(entry_index);
            break;
        }
        return Ok(CursorSegmentScan::Found { entry_index, entry });
    }
    if let Some(fast_before) = fast_filler_before {
        for entry_index in (lower_bound..fast_before).rev() {
            if filter.is_some() {
                let (entry, index_data) = seg.read_cursor_entry_and_index_data_at(entry_index)?;
                if entry.timestamp > bound_end {
                    continue;
                }
                if entry.timestamp < start_ts {
                    return Ok(CursorSegmentScan::Done);
                }
                if entry.is_filler() {
                    continue;
                }
                if let Some(filter) = filter {
                    if !filter.matches(entry.timestamp, index_data) {
                        continue;
                    }
                }
                return Ok(CursorSegmentScan::Found { entry_index, entry });
            }
            let entry = seg.read_cursor_entry_at_index(entry_index)?;
            if entry.timestamp > bound_end {
                continue;
            }
            if entry.timestamp < start_ts {
                return Ok(CursorSegmentScan::Done);
            }
            if visible_only && entry.is_filler() {
                continue;
            }
            return Ok(CursorSegmentScan::Found { entry_index, entry });
        }
    }

    Ok(CursorSegmentScan::NextSegment)
}

fn cursor_next_reverse_in_place<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: &mut Option<IndexEntryPosition>,
    visible_only: bool,
    filter: Option<&CompiledIndexFilter>,
) -> Result<Option<IndexEntry>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    if start_ts > end_ts {
        return Ok(None);
    }

    let mut active = cursor.as_ref().is_some_and(|position| !position.held_only);
    let mut key = if active {
        cursor
            .as_ref()
            .map(|position| position.segment_start_timestamp)
    } else {
        directory.last_key_in_range(end_ts)
    };

    while let Some(segment_start_timestamp) = key {
        let reuse_held = cursor
            .as_ref()
            .is_some_and(|position| position.segment_start_timestamp == segment_start_timestamp);
        if reuse_held {
            let outcome = {
                let position = cursor.as_ref().expect("cursor checked above");
                let seg = position.segment.read_mapped()?;
                let same = if active { Some(position) } else { None };
                scan_reverse_segment(&seg, ic, same, start_ts, end_ts, visible_only, filter)?
            };
            match outcome {
                CursorSegmentScan::Found { entry_index, entry } => {
                    let position = cursor.as_mut().expect("cursor checked above");
                    position.entry_index = entry_index;
                    position.timestamp = entry.timestamp;
                    position.held_only = false;
                    return Ok(Some(entry));
                }
                CursorSegmentScan::Done => return Ok(None),
                CursorSegmentScan::NextSegment => {
                    key = directory.previous_key_before(segment_start_timestamp);
                    active = false;
                    continue;
                }
            }
        }

        let reader = match lookup(segment_start_timestamp, true)? {
            Some(reader) => {
                #[cfg(test)]
                test_hooks::maybe_pause_pin_after_open(segment_start_timestamp);
                reader
            }
            None => return Err(cursor_not_found(segment_start_timestamp)),
        };
        let outcome = {
            let seg = reader.read_mapped()?;
            scan_reverse_segment(&seg, ic, None, start_ts, end_ts, visible_only, filter)?
        };
        match outcome {
            CursorSegmentScan::Found { entry_index, entry } => {
                *cursor = Some(IndexEntryPosition {
                    segment_start_timestamp,
                    entry_index,
                    timestamp: entry.timestamp,
                    segment: reader,
                    held_only: false,
                });
                return Ok(Some(entry));
            }
            CursorSegmentScan::Done => return Ok(None),
            CursorSegmentScan::NextSegment => {
                key = directory.previous_key_before(segment_start_timestamp);
                active = false;
            }
        }
    }

    Ok(None)
}

fn cursor_next_reverse<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<&IndexEntryPosition>,
    visible_only: bool,
    filter: Option<&CompiledIndexFilter>,
) -> Result<Option<IndexCursorMatch>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    let mut owned = cursor.cloned();
    let entry = cursor_next_reverse_in_place(
        directory,
        ic,
        lookup,
        start_ts,
        end_ts,
        &mut owned,
        visible_only,
        filter,
    )?;
    Ok(entry.map(|entry| IndexCursorMatch {
        position: owned.expect("matched entry updates the cursor"),
        entry,
    }))
}

fn cursor_next_at_or_before<F>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<&IndexEntryPosition>,
    spec: IndexCursorSpec<'_>,
) -> Result<Option<IndexCursorMatch>>
where
    F: FnMut(i64, bool) -> Result<Option<IndexSegmentReader>>,
{
    cursor_next_reverse(
        directory,
        ic,
        lookup,
        start_ts,
        end_ts,
        cursor,
        spec.visible_only,
        spec.filter,
    )
}

/// Shared segment-at-a-time forward visible-range scan.
///
/// Each covered segment is located and opened once; the lower bound advances
/// monotonically across segments. `visit` receives each visible entry (and its
/// borrowed custom index bytes when a filter is present) and returns `false` to
/// stop the scan early.
fn scan_visible_range_forward<F, V>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    filter: Option<&CompiledIndexFilter>,
    mut visit: V,
) -> Result<()>
where
    F: FnMut(i64) -> Result<Option<IndexSegmentHandle>>,
    V: FnMut(IndexEntry, &[u8]) -> Result<bool>,
{
    if start_ts > end_ts {
        return Ok(());
    }

    let mut scan_start = start_ts;
    let mut key = directory.first_key_in_range(start_ts, end_ts);
    while let Some(segment_start_timestamp) = key {
        if segment_start_timestamp > end_ts {
            break;
        }
        let next_key = directory.next_key_after(segment_start_timestamp);
        let handle = lookup(segment_start_timestamp)?.ok_or_else(|| {
            TmslError::NotFound(format!("no index segment at {}", segment_start_timestamp))
        })?;
        let seg = read_index_segment(&handle)?;
        directory.ensure_not_retired()?;
        let start_index = TimeIndex::lower_bound_cs_probed(&seg, scan_start, ic);

        for entry_index in start_index..seg.wrote_count {
            match filter {
                Some(filter) => {
                    let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
                    if entry.timestamp < scan_start {
                        continue;
                    }
                    if entry.timestamp > end_ts {
                        return Ok(());
                    }
                    if entry.is_filler() || !filter.matches(entry.timestamp, index_data) {
                        continue;
                    }
                    let entry_timestamp = entry.timestamp;
                    if !visit(entry, index_data)? {
                        return Ok(());
                    }
                    scan_start = match entry_timestamp.checked_add(1) {
                        Some(next) => next,
                        None => return Ok(()),
                    };
                }
                None => {
                    let entry = seg.read_entry_at_index(entry_index)?;
                    if entry.timestamp < scan_start {
                        continue;
                    }
                    if entry.timestamp > end_ts {
                        return Ok(());
                    }
                    let entry_timestamp = entry.timestamp;
                    if !entry.is_filler() && !visit(entry, &[])? {
                        return Ok(());
                    }
                    scan_start = match entry_timestamp.checked_add(1) {
                        Some(next) => next,
                        None => return Ok(()),
                    };
                }
            }
        }

        key = next_key;
    }

    Ok(())
}

/// Shared segment-at-a-time reverse visible-range scan.
///
/// Mirrors the reverse cursor's segment selection, upper bound and
/// `scan_end` roll-off semantics. `visit` returns `false` to stop early.
fn scan_visible_range_reverse<F, V>(
    directory: &IndexDirectory,
    ic: bool,
    lookup: &mut F,
    start_ts: i64,
    end_ts: i64,
    filter: Option<&CompiledIndexFilter>,
    mut visit: V,
) -> Result<()>
where
    F: FnMut(i64) -> Result<Option<IndexSegmentHandle>>,
    V: FnMut(IndexEntry, &[u8]) -> Result<bool>,
{
    if start_ts > end_ts {
        return Ok(());
    }

    let mut scan_end = end_ts;
    let mut key = directory.last_key_in_range(scan_end);
    while let Some(segment_start_timestamp) = key {
        if scan_end < start_ts {
            return Ok(());
        }
        let handle = lookup(segment_start_timestamp)?.ok_or_else(|| {
            TmslError::NotFound(format!("no index segment at {}", segment_start_timestamp))
        })?;
        let seg = read_index_segment(&handle)?;
        directory.ensure_not_retired()?;
        let lower_bound = TimeIndex::lower_bound_cs_probed(&seg, start_ts, ic);
        let upper_bound = TimeIndex::upper_bound_cs_probed(&seg, scan_end, ic);

        if lower_bound < upper_bound {
            for entry_index in (lower_bound..upper_bound).rev() {
                match filter {
                    Some(filter) => {
                        let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
                        if entry.timestamp > scan_end {
                            continue;
                        }
                        if entry.timestamp < start_ts {
                            return Ok(());
                        }
                        if entry.is_filler() || !filter.matches(entry.timestamp, index_data) {
                            continue;
                        }
                        let entry_timestamp = entry.timestamp;
                        if !visit(entry, index_data)? {
                            return Ok(());
                        }
                        scan_end = match entry_timestamp.checked_sub(1) {
                            Some(previous) => previous,
                            None => return Ok(()),
                        };
                        if scan_end < start_ts {
                            return Ok(());
                        }
                    }
                    None => {
                        let entry = seg.read_entry_at_index(entry_index)?;
                        if entry.timestamp > scan_end {
                            continue;
                        }
                        if entry.timestamp < start_ts {
                            return Ok(());
                        }
                        let entry_timestamp = entry.timestamp;
                        if !entry.is_filler() && !visit(entry, &[])? {
                            return Ok(());
                        }
                        scan_end = match entry_timestamp.checked_sub(1) {
                            Some(previous) => previous,
                            None => return Ok(()),
                        };
                        if scan_end < start_ts {
                            return Ok(());
                        }
                    }
                }
            }
        }

        key = directory.previous_key_before(segment_start_timestamp);
    }

    Ok(())
}

/// Owning read handle for the shared index directory.
///
/// Clones share the same directory, continuous base timestamp and retirement
/// state; no metadata map is copied. Point lookups resolve a segment handle
/// under short directory locks and never hold the directory lock across file
/// I/O, segment locks or caller callbacks.
#[derive(Clone)]
pub(crate) struct IndexReader {
    directory: IndexDirectory,
    segment_size: u64,
    index_continuous: bool,
    index_header_size: u64,
    index_data_size: u32,
    entry_stride: usize,
}

impl IndexReader {
    fn new(
        directory: IndexDirectory,
        segment_size: u64,
        index_continuous: bool,
        index_header_size: u64,
        index_data_size: u32,
        entry_stride: usize,
    ) -> Self {
        Self {
            directory,
            segment_size,
            index_continuous,
            index_header_size,
            index_data_size,
            entry_stride,
        }
    }

    pub(crate) fn base_timestamp(&self) -> Result<Option<i64>> {
        self.directory.base_timestamp()
    }

    /// Refuse mapped access and installs, and cancel in-flight cold opens.
    pub(crate) fn retire(&self) -> Result<()> {
        self.directory.retire()
    }

    fn segment_capacity(&self) -> Result<usize> {
        index_segment_capacity_entries(self.segment_size, self.index_header_size, self.entry_stride)
    }

    fn segment_start_for(&self, timestamp: i64) -> Result<i64> {
        let base = self
            .directory
            .base_timestamp()?
            .ok_or_else(|| TmslError::NotFound("continuous index base timestamp missing".into()))?;
        continuous_segment_start_for(timestamp, base, self.segment_capacity()?)
    }

    fn point_lookup_segment_start(&self, timestamp: i64) -> Result<Option<i64>> {
        if self.index_continuous {
            match self.segment_start_for(timestamp) {
                Ok(start) => Ok(Some(start)),
                Err(TmslError::NotFound(_)) => Ok(None),
                Err(err) => Err(err),
            }
        } else {
            let directory = self.directory.read()?;
            Ok(directory
                .segments
                .range(..=timestamp)
                .next_back()
                .map(|(start, _)| *start))
        }
    }

    fn open_segment(&self, start_timestamp: i64) -> Result<Option<IndexSegmentHandle>> {
        self.open_segment_with_refresh(start_timestamp, true)
    }

    fn open_segment_with_refresh(
        &self,
        start_timestamp: i64,
        refresh: bool,
    ) -> Result<Option<IndexSegmentHandle>> {
        self.directory.open_or_get_segment(
            start_timestamp,
            self.segment_size,
            self.index_data_size,
            self.index_continuous,
            refresh,
        )
    }

    fn open_segment_for_point(&self, start_timestamp: i64) -> Result<Option<IndexSegmentHandle>> {
        self.directory.open_or_get_segment_for_point(
            start_timestamp,
            self.segment_size,
            self.index_data_size,
            self.index_continuous,
        )
    }

    fn segment_reader(&self, handle: IndexSegmentHandle) -> IndexSegmentReader {
        IndexSegmentReader::new(
            handle,
            self.index_continuous,
            Arc::clone(&self.directory.retired),
        )
    }

    fn cursor_entry(&self, matched: IndexCursorMatch) -> IndexCursorEntry {
        IndexCursorEntry {
            position: matched.position,
            entry: matched.entry,
        }
    }

    /// Permanently retire the shared directory and unmap every open index
    /// segment. `read_only` skips sync before unmapping. See
    /// [`IndexDirectory::close_all`].
    #[cfg(test)]
    pub(crate) fn close_all(&self, read_only: bool) -> Result<()> {
        self.directory.close_all(read_only)
    }

    /// Resolve and pin the exact index entry together with an owned reader.
    ///
    /// A mapping idle-closed before the exact read returns `MmapError` instead
    /// of retrying through the directory.
    #[cfg(test)]
    pub(crate) fn pin_entry(&self, timestamp: i64) -> Result<Option<PinnedIndexEntry>> {
        let Some(segment_start) = self.point_lookup_segment_start(timestamp)? else {
            return Ok(None);
        };
        let Some(handle) = self.open_segment(segment_start)? else {
            return Ok(None);
        };
        let reader = self.segment_reader(handle);
        #[cfg(test)]
        test_hooks::maybe_pause_pin_after_open(timestamp);
        reader
            .find_exact(timestamp, self.index_continuous)
            .map(|entry| entry.map(|entry| PinnedIndexEntry { reader, entry }))
    }

    /// Locate or cold-open the index segment covering `timestamp` without
    /// reading an entry or holding a segment guard.
    pub(crate) fn point_segment(&self, timestamp: i64) -> Result<Option<IndexSegmentReader>> {
        let Some(segment_start) = self.point_lookup_segment_start(timestamp)? else {
            return Ok(None);
        };
        let Some(handle) = self.open_segment_for_point(segment_start)? else {
            return Ok(None);
        };
        Ok(Some(self.segment_reader(handle)))
    }

    /// Shared single-step forward range cursor. Returns the exact position,
    /// entry and owned segment reader without pre-materializing the segment or
    /// holding any lock between steps.
    pub(crate) fn next_entry_at_or_after(
        &self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
        spec: IndexCursorSpec<'_>,
    ) -> Result<Option<IndexCursorEntry>> {
        spec.validate(self.index_data_size)?;
        let directory = &self.directory;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            self.open_segment_with_refresh(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        let matched =
            cursor_next_at_or_after(directory, ic, &mut lookup, start_ts, end_ts, cursor, spec)?;
        Ok(matched.map(|matched| self.cursor_entry(matched)))
    }

    /// Shared single-step forward range cursor updating `cursor` in place.
    ///
    /// Same-segment continuation borrows the held reader; crossing segments
    /// moves the newly opened reader into the cursor. No directory or segment
    /// guard is retained after the call returns.
    pub(crate) fn next_entry_at_or_after_in_place(
        &self,
        start_ts: i64,
        end_ts: i64,
        cursor: &mut Option<IndexEntryPosition>,
        spec: IndexCursorSpec<'_>,
    ) -> Result<Option<IndexEntry>> {
        spec.validate(self.index_data_size)?;
        let directory = &self.directory;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            self.open_segment_with_refresh(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        cursor_next_forward_in_place(
            directory,
            ic,
            &mut lookup,
            start_ts,
            end_ts,
            cursor,
            spec.visible_only,
            spec.filter,
        )
    }

    /// Shared single-step reverse range cursor.
    pub(crate) fn next_entry_at_or_before(
        &self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
        spec: IndexCursorSpec<'_>,
    ) -> Result<Option<IndexCursorEntry>> {
        spec.validate(self.index_data_size)?;
        let directory = &self.directory;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            self.open_segment_with_refresh(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        let matched =
            cursor_next_at_or_before(directory, ic, &mut lookup, start_ts, end_ts, cursor, spec)?;
        Ok(matched.map(|matched| self.cursor_entry(matched)))
    }

    /// Shared single-step reverse range cursor updating `cursor` in place.
    pub(crate) fn next_entry_at_or_before_in_place(
        &self,
        start_ts: i64,
        end_ts: i64,
        cursor: &mut Option<IndexEntryPosition>,
        spec: IndexCursorSpec<'_>,
    ) -> Result<Option<IndexEntry>> {
        spec.validate(self.index_data_size)?;
        let directory = &self.directory;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            self.open_segment_with_refresh(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        cursor_next_reverse_in_place(
            directory,
            ic,
            &mut lookup,
            start_ts,
            end_ts,
            cursor,
            spec.visible_only,
            spec.filter,
        )
    }

    /// Consume at most `limit` forward cursor entries without materializing the
    /// whole range. `limit == 0` returns an empty batch without scanning.
    ///
    /// Each covered segment is resolved and scanned once under a shared segment
    /// read lock. Returned entries keep the existing `IndexCursorEntry` shape
    /// and cursor advancement: pass the last entry's position plus its
    /// `timestamp + 1` to continue. A mapping idle-closed before the slot scan
    /// returns `MmapError`; real format errors surface unchanged.
    pub(crate) fn next_entry_batch_at_or_after(
        &self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
        spec: IndexCursorSpec<'_>,
        limit: usize,
    ) -> Result<Vec<IndexCursorEntry>> {
        spec.validate(self.index_data_size)?;
        if limit == 0 || start_ts > end_ts {
            return Ok(Vec::new());
        }
        let directory = &self.directory;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            self.open_segment_with_refresh(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        let matches = cursor_next_batch_at_or_after(
            directory,
            ic,
            &mut lookup,
            start_ts,
            end_ts,
            cursor,
            spec,
            limit,
        )?;
        Ok(matches
            .into_iter()
            .map(|matched| self.cursor_entry(matched))
            .collect())
    }

    /// Fill one batch from the first segment with matches. Retain the reader
    /// only in the cursor, and leave any matches before an error in `entries`.
    pub(crate) fn fill_reverse_batch(
        &self,
        start: i64,
        end: i64,
        cursor: &mut Option<IndexEntryPosition>,
        filter: Option<&CompiledIndexFilter>,
        entries: &mut Vec<IndexEntry>,
        limit: usize,
    ) -> Result<()> {
        debug_assert!(entries.is_empty() && limit > 0);
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        let mut active = cursor.as_ref().filter(|position| !position.held_only);
        let mut key = active
            .map(|position| position.segment_start_timestamp)
            .or_else(|| self.directory.last_key_in_range(end));
        while let Some(segment_key) = key {
            let held = cursor
                .as_ref()
                .filter(|pos| pos.segment_start_timestamp == segment_key);
            let opened = if held.is_none() {
                let handle = self
                    .open_segment_with_refresh(segment_key, true)?
                    .ok_or_else(|| cursor_not_found(segment_key))?;
                #[cfg(test)]
                test_hooks::maybe_pause_pin_after_open(segment_key);
                Some(self.segment_reader(handle))
            } else {
                None
            };
            let reader = held
                .map(|pos| &pos.segment)
                .or(opened.as_ref())
                .expect("segment reader");
            let seg = reader.read_mapped()?;
            let (lower, last, mut bound) =
                match reverse_segment_bounds(&seg, self.index_continuous, active, start, end) {
                    ReverseSegmentBounds::Range(lower, last, bound) => (lower, last, bound),
                    ReverseSegmentBounds::Done => return Ok(()),
                    ReverseSegmentBounds::NextSegment => {
                        drop(seg);
                        key = self.directory.previous_key_before(segment_key);
                        active = None;
                        continue;
                    }
                };
            let mut last_match = None;
            for slot in (lower..=last).rev() {
                let (entry, custom) = if filter.is_some() {
                    seg.read_cursor_entry_and_index_data_at(slot)?
                } else {
                    (seg.read_cursor_entry_at_index(slot)?, &[][..])
                };
                if entry.timestamp < start {
                    if entries.is_empty() {
                        return Ok(());
                    }
                    break;
                }
                if entry.timestamp > bound
                    || entry.is_filler()
                    || filter.is_some_and(|filter| !filter.matches(entry.timestamp, custom))
                {
                    continue;
                }
                entries.push(entry);
                last_match = Some((slot, entry.timestamp));
                let Some(previous) = entry.timestamp.checked_sub(1) else {
                    break;
                };
                if previous < start || entries.len() == limit {
                    break;
                }
                bound = previous;
            }
            drop(seg);
            if let Some((entry_index, timestamp)) = last_match {
                if let Some(segment) = opened {
                    *cursor = Some(IndexEntryPosition {
                        segment_start_timestamp: segment_key,
                        entry_index,
                        timestamp,
                        segment,
                        held_only: false,
                    });
                } else if let Some(position) = cursor.as_mut() {
                    position.entry_index = entry_index;
                    position.timestamp = timestamp;
                    position.held_only = false;
                }
                return Ok(());
            }
            key = self.directory.previous_key_before(segment_key);
            active = None;
        }
        Ok(())
    }

    /// Consume at most `limit` reverse cursor entries without materializing the
    /// whole range. `limit == 0` returns an empty batch without scanning.
    #[cfg(test)]
    pub(crate) fn next_entry_batch_at_or_before(
        &self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
        spec: IndexCursorSpec<'_>,
        limit: usize,
    ) -> Result<Vec<IndexCursorEntry>> {
        spec.validate(self.index_data_size)?;
        if limit == 0 || start_ts > end_ts {
            return Ok(Vec::new());
        }
        let mut entries = Vec::with_capacity(limit.min(1024));
        let mut cursor = cursor.cloned();
        let mut scan_end = end_ts;
        while entries.len() < limit {
            let Some(matched) =
                self.next_entry_at_or_before(start_ts, scan_end, cursor.as_ref(), spec)?
            else {
                break;
            };
            let timestamp = matched.entry.timestamp;
            cursor = Some(matched.position.clone());
            entries.push(matched);
            let Some(next_end) = timestamp.checked_sub(1) else {
                break;
            };
            if next_end < start_ts {
                break;
            }
            scan_end = next_end;
        }
        Ok(entries)
    }

    /// Count visible entries in `[start_ts, end_ts]` one segment at a time.
    /// Optional `filter` applies to borrowed custom index bytes.
    pub(crate) fn count_visible(
        &self,
        start_ts: i64,
        end_ts: i64,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<usize> {
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        if start_ts > end_ts {
            return Ok(0);
        }

        let directory = &self.directory;
        let mut lookup = |key: i64| self.open_segment(key);
        let mut count = 0usize;
        scan_visible_range_forward(
            directory,
            self.index_continuous,
            &mut lookup,
            start_ts,
            end_ts,
            filter,
            |_, _| {
                count += 1;
                Ok(true)
            },
        )?;
        Ok(count)
    }

    /// Stream visible entries in `[start_ts, end_ts]` one segment at a time.
    /// Optional `filter` applies to borrowed custom index bytes.
    pub(crate) fn for_each_visible(
        &self,
        start_ts: i64,
        end_ts: i64,
        filter: Option<&CompiledIndexFilter>,
        mut visit: impl FnMut(IndexEntry) -> Result<()>,
    ) -> Result<()> {
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        if start_ts > end_ts {
            return Ok(());
        }

        let directory = &self.directory;
        let mut lookup = |key: i64| self.open_segment(key);
        scan_visible_range_forward(
            directory,
            self.index_continuous,
            &mut lookup,
            start_ts,
            end_ts,
            filter,
            |entry, _| {
                visit(entry)?;
                Ok(true)
            },
        )
    }

    /// Skip `count` visible entries from one end of `[start, end]` and return
    /// the next scannable boundary, or `None` when the range is exhausted.
    ///
    /// Forward returns the timestamp after the last skipped entry (`start` for
    /// `count == 0`); reverse returns the timestamp before it (`end` for
    /// `count == 0`). Filler slots never count as visible entries.
    pub(crate) fn skip_visible(
        &self,
        start: i64,
        end: i64,
        count: usize,
        reverse: bool,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Option<i64>> {
        if let Some(filter) = filter {
            filter.validate_size(self.index_data_size)?;
        }
        if start > end {
            return Ok(None);
        }
        if count == 0 {
            return Ok(Some(if reverse { end } else { start }));
        }

        let directory = &self.directory;
        let mut lookup = |key: i64| self.open_segment(key);
        let mut skipped = 0usize;
        let mut boundary = None;
        if reverse {
            scan_visible_range_reverse(
                directory,
                self.index_continuous,
                &mut lookup,
                start,
                end,
                filter,
                |entry, _| {
                    skipped += 1;
                    if skipped == count {
                        boundary = entry.timestamp.checked_sub(1);
                        return Ok(false);
                    }
                    Ok(true)
                },
            )?;
        } else {
            scan_visible_range_forward(
                directory,
                self.index_continuous,
                &mut lookup,
                start,
                end,
                filter,
                |entry, _| {
                    skipped += 1;
                    if skipped == count {
                        boundary = entry.timestamp.checked_add(1);
                        return Ok(false);
                    }
                    Ok(true)
                },
            )?;
        }
        Ok(boundary)
    }
}

pub struct TimeIndex {
    pub base_dir: std::path::PathBuf,
    pub segment_size: u64,
    pub initial_segment_size: u64,
    pub compress_level: u8,
    pub compress_type: u8,
    pub(crate) index_segments: IndexDirectory,
    pub index_continuous: bool, // true = continuous mode (O(1) lookup enabled)
    pub base_timestamp: Option<i64>,
    pub index_header_size: u64,
    pub index_data_size: u32,
    pub entry_stride: usize,
    index_reserved_size: u64,
    #[cfg(test)]
    cursor_lookups: AtomicUsize,
}

impl TimeIndex {
    fn directory_read(&self) -> Result<RwLockReadGuard<'_, IndexDirectoryState>> {
        self.index_segments.read()
    }

    fn directory_write(&self) -> Result<RwLockWriteGuard<'_, IndexDirectoryState>> {
        self.index_segments.write()
    }

    /// Detached private view sharing this index directory and immutable
    /// configuration. `TimeIndex` has no `Drop` that closes the shared
    /// directory; the only mutable state is the inert legacy `base_timestamp`
    /// mirror, while every production algorithm reads the shared directory.
    fn private_view(&self) -> TimeIndex {
        TimeIndex {
            base_dir: self.base_dir.clone(),
            segment_size: self.segment_size,
            initial_segment_size: self.initial_segment_size,
            compress_level: self.compress_level,
            compress_type: self.compress_type,
            index_segments: self.index_segments.clone(),
            index_continuous: self.index_continuous,
            base_timestamp: None,
            index_header_size: self.index_header_size,
            index_data_size: self.index_data_size,
            entry_stride: self.entry_stride,
            index_reserved_size: self.index_reserved_size,
            #[cfg(test)]
            cursor_lookups: AtomicUsize::new(0),
        }
    }

    /// Create an ordered forward-publish handle sharing this index directory
    /// and immutable index configuration. The writer reads the continuous base
    /// timestamp from the shared directory, never from the legacy
    /// `base_timestamp` mirror.
    pub(crate) fn forward_writer(&self) -> IndexForwardWriter {
        IndexForwardWriter {
            index: self.private_view(),
        }
    }

    /// Create a detached read handle sharing this index directory and
    /// continuous base timestamp. It does not borrow `TimeIndex`.
    pub(crate) fn reader(&self) -> IndexReader {
        IndexReader::new(
            self.index_segments.clone(),
            self.segment_size,
            self.index_continuous,
            self.index_header_size,
            self.index_data_size,
            self.entry_stride,
        )
    }

    fn directory_entries_snapshot(&self) -> Vec<(i64, IndexSegmentEntryState)> {
        let state = self
            .index_segments
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .segments
            .iter()
            .map(|(key, entry)| (*key, entry.clone()))
            .collect()
    }

    fn dirty_sink_snapshot(&self) -> Result<Option<SegmentDirtySink>> {
        Ok(self.directory_read()?.dirty_sink.clone())
    }

    pub(crate) fn open_index_segments(&self) -> impl Iterator<Item = IndexSegmentHandle> + '_ {
        let handles: Vec<IndexSegmentHandle> = {
            let state = self
                .index_segments
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state
                .segments
                .values()
                .filter_map(|entry| match entry {
                    IndexSegmentEntryState::Open(seg) => Some(Arc::clone(seg)),
                    IndexSegmentEntryState::Closed(_) => None,
                })
                .collect()
        };
        handles.into_iter()
    }

    #[cfg(test)]
    pub(crate) fn closed_index_segment_metas(&self) -> impl Iterator<Item = IndexSegmentMeta> {
        let metas: Vec<IndexSegmentMeta> = {
            let state = self
                .index_segments
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state
                .segments
                .values()
                .filter_map(|entry| match entry {
                    IndexSegmentEntryState::Open(_) => None,
                    IndexSegmentEntryState::Closed(meta) => Some(meta.clone()),
                })
                .collect()
        };
        metas.into_iter()
    }

    pub(crate) fn open_len(&self) -> usize {
        self.open_index_segments().count()
    }

    #[cfg(test)]
    pub(crate) fn closed_len(&self) -> usize {
        self.closed_index_segment_metas().count()
    }

    pub(crate) fn total_len(&self) -> usize {
        self.index_segments.len()
    }

    pub(crate) fn set_dirty_sink(&mut self, dirty_sink: Option<SegmentDirtySink>) {
        {
            let mut state = self
                .index_segments
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.dirty_sink = dirty_sink.clone();
        }
        let handles: Vec<IndexSegmentHandle> = self.open_index_segments().collect();
        for handle in handles {
            handle
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .set_dirty_sink(dirty_sink.clone());
        }
    }

    /// Set the byte budget reserved at the tail of sparse index segments.
    pub(crate) fn set_index_reserved_size(&mut self, size: u64) {
        self.index_reserved_size = size;
    }

    pub(crate) fn reserved_slot_count(&self) -> usize {
        if self.index_continuous {
            return 0;
        }
        let capacity = self.segment_capacity_entries();
        let stride = self.entry_stride as u64;
        ((self.index_reserved_size / stride) as usize).min(capacity.saturating_sub(1))
    }

    fn segment_capacity_entries(&self) -> usize {
        ((self.segment_size - self.index_header_size) / self.entry_stride as u64) as usize
    }

    fn forward_append_limit(&self) -> usize {
        self.segment_capacity_entries()
            .saturating_sub(self.reserved_slot_count())
            .max(1)
    }

    fn cursor_slot_matches(seg: &IndexSegment, cursor: &IndexEntryPosition) -> bool {
        seg.read_timestamp_at_index(cursor.entry_index) == Some(cursor.timestamp)
    }

    fn lower_bound_cs_probed(seg: &IndexSegment, target_ts: i64, index_continuous: bool) -> usize {
        #[cfg(test)]
        if !index_continuous {
            test_hooks::record_index_bound_search();
        }
        seg.lower_bound_cs(target_ts, index_continuous)
    }

    fn upper_bound_cs_probed(seg: &IndexSegment, target_ts: i64, index_continuous: bool) -> usize {
        #[cfg(test)]
        if !index_continuous {
            test_hooks::record_index_bound_search();
        }
        seg.upper_bound_cs(target_ts, index_continuous)
    }

    fn segment_timestamp_range(entry: &IndexSegmentEntryState) -> Option<(i64, i64)> {
        match entry {
            IndexSegmentEntryState::Open(seg) => {
                let seg = seg.read().unwrap_or_else(|poisoned| poisoned.into_inner());
                if seg.wrote_count == 0 {
                    None
                } else {
                    Some((seg.first_timestamp_cached()?, seg.last_timestamp_cached()?))
                }
            }
            IndexSegmentEntryState::Closed(meta) => {
                if meta.wrote_count == 0 {
                    None
                } else {
                    Some((meta.first_timestamp?, meta.last_timestamp?))
                }
            }
        }
    }

    pub(crate) fn timestamp_range_snapshot(&self) -> Option<(i64, i64)> {
        let mut min_ts: Option<i64> = None;
        let mut max_ts: Option<i64> = None;

        for (_, entry) in self.directory_entries_snapshot() {
            if let Some((seg_min, seg_max)) = Self::segment_timestamp_range(&entry) {
                min_ts = Some(min_ts.map_or(seg_min, |min| min.min(seg_min)));
                max_ts = Some(max_ts.map_or(seg_max, |max| max.max(seg_max)));
            }
        }

        match (min_ts, max_ts) {
            (Some(min), Some(max)) => Some((min, max)),
            _ => None,
        }
    }

    pub(crate) fn archived_timestamp_range_snapshot(&self) -> Option<(i64, i64)> {
        let entries = self.directory_entries_snapshot();
        let active_key = entries.last().map(|(key, _)| *key);
        let mut min_ts: Option<i64> = None;
        let mut max_ts: Option<i64> = None;

        for (key, entry) in &entries {
            if Some(*key) == active_key {
                continue;
            }
            if let Some((seg_min, seg_max)) = Self::segment_timestamp_range(entry) {
                min_ts = Some(min_ts.map_or(seg_min, |min| min.min(seg_min)));
                max_ts = Some(max_ts.map_or(seg_max, |max| max.max(seg_max)));
            }
        }

        match (min_ts, max_ts) {
            (Some(min), Some(max)) => Some((min, max)),
            _ => None,
        }
    }

    pub(crate) fn active_timestamp_range_snapshot(&self) -> Option<(i64, i64)> {
        let entries = self.directory_entries_snapshot();
        let mut min_ts: Option<i64> = None;
        let mut max_ts: Option<i64> = None;

        if let Some((_, entry)) = entries.last() {
            if let Some((seg_min, seg_max)) = Self::segment_timestamp_range(entry) {
                min_ts = Some(seg_min);
                max_ts = Some(seg_max);
            }
        }

        match (min_ts, max_ts) {
            (Some(min), Some(max)) => Some((min, max)),
            _ => None,
        }
    }

    pub(crate) fn latest_materialized_timestamp(&self) -> Option<i64> {
        #[cfg(test)]
        test_hooks::record_latest_max_scan();
        enum SoleSegment {
            Empty,
            Closed(Option<i64>),
            Open(IndexSegmentHandle),
            Multiple,
        }
        let sole = {
            let state = self
                .index_segments
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut entries = state.segments.values();
            match (entries.next(), entries.next()) {
                (None, _) => SoleSegment::Empty,
                (Some(IndexSegmentEntryState::Closed(meta)), None) => {
                    SoleSegment::Closed(if meta.wrote_count == 0 {
                        None
                    } else {
                        meta.first_timestamp.and(meta.last_timestamp)
                    })
                }
                (Some(IndexSegmentEntryState::Open(handle)), None) => {
                    SoleSegment::Open(Arc::clone(handle))
                }
                _ => SoleSegment::Multiple,
            }
        };
        match sole {
            SoleSegment::Empty => None,
            SoleSegment::Closed(last) => last,
            SoleSegment::Open(handle) => {
                let entry = IndexSegmentEntryState::Open(handle);
                Self::segment_timestamp_range(&entry).map(|(_, max)| max)
            }
            SoleSegment::Multiple => {
                #[cfg(test)]
                test_hooks::record_latest_max_snapshot();
                self.directory_entries_snapshot()
                    .iter()
                    .filter_map(|(_, entry)| Self::segment_timestamp_range(entry))
                    .map(|(_, max)| max)
                    .max()
            }
        }
    }

    fn try_open_index_segment(&self, start_timestamp: i64) -> Result<Option<IndexSegmentHandle>> {
        self.try_open_index_segment_with_refresh(start_timestamp, true)
    }

    fn try_open_index_segment_with_refresh(
        &self,
        start_timestamp: i64,
        refresh: bool,
    ) -> Result<Option<IndexSegmentHandle>> {
        #[cfg(test)]
        {
            self.cursor_lookups.fetch_add(1, Ordering::SeqCst);
        }
        self.open_index_segment_shared(start_timestamp, refresh)
    }

    fn open_index_segment(&self, start_timestamp: i64) -> Result<IndexSegmentHandle> {
        self.try_open_index_segment(start_timestamp)?
            .ok_or_else(|| TmslError::NotFound(format!("no index segment at {}", start_timestamp)))
    }

    fn open_index_segment_shared(
        &self,
        start_timestamp: i64,
        refresh: bool,
    ) -> Result<Option<IndexSegmentHandle>> {
        self.index_segments.open_or_get_segment(
            start_timestamp,
            self.segment_size,
            self.index_data_size,
            self.index_continuous,
            refresh,
        )
    }

    #[cfg(test)]
    fn segment_reader(&self, handle: IndexSegmentHandle) -> IndexSegmentReader {
        IndexSegmentReader::new(
            handle,
            self.index_continuous,
            Arc::clone(&self.index_segments.retired),
        )
    }

    fn segment_start_candidate_for_ts(&self, timestamp: i64) -> Option<i64> {
        let directory = self
            .index_segments
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        directory
            .segments
            .range(..=timestamp)
            .next_back()
            .map(|(start, _)| *start)
    }

    #[cfg(test)]
    fn segment_keys_for_range(&self, start_ts: i64, end_ts: i64) -> Vec<i64> {
        let directory = self
            .index_segments
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut keys = Vec::new();
        if let Some((key, _)) = directory.segments.range(..start_ts).next_back() {
            keys.push(*key);
        }
        keys.extend(
            directory
                .segments
                .range(start_ts..=end_ts)
                .map(|(key, _)| *key),
        );
        keys.sort_unstable();
        keys.dedup();
        keys
    }

    /// Create a new TimeIndex.
    #[cfg(test)]
    pub fn new(
        base_dir: &Path,
        segment_size: u64,
        initial_segment_size: u64,
        index_continuous: bool,
        index_data_size: u32,
    ) -> Result<Self> {
        Self::new_with_compression(
            base_dir,
            segment_size,
            initial_segment_size,
            index_continuous,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            index_data_size,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_compression(
        base_dir: &Path,
        segment_size: u64,
        initial_segment_size: u64,
        index_continuous: bool,
        compress_level: u8,
        compress_type: u8,
        index_data_size: u32,
    ) -> Result<Self> {
        std::fs::create_dir_all(base_dir)?;
        let entry_stride = index_entry_stride(index_data_size)?;
        let min_size = INDEX_HEADER_SIZE + entry_stride as u64;
        if segment_size < min_size || initial_segment_size < min_size {
            return Err(TmslError::InvalidData(format!(
                "index segment sizes must be >= {min_size} for {entry_stride}-byte entries"
            )));
        }
        if initial_segment_size > segment_size {
            return Err(TmslError::InvalidData(
                "initial_index_segment_size must be <= index_segment_size".into(),
            ));
        }
        Ok(Self {
            base_dir: base_dir.to_path_buf(),
            segment_size,
            initial_segment_size,
            compress_level,
            compress_type,
            index_segments: IndexDirectory::new(None, None),
            index_continuous,
            base_timestamp: None,
            index_header_size: INDEX_HEADER_SIZE,
            index_data_size,
            entry_stride,
            index_reserved_size: 0,
            #[cfg(test)]
            cursor_lookups: AtomicUsize::new(0),
        })
    }

    /// Add a filler entry (sentinel for continuous mode).
    ///
    /// `base_block_offset` is the triggering real entry's absolute block start;
    /// filler-only segment creation must never capture a post-write cursor.
    pub fn add_filler_entry(&mut self, timestamp: i64, base_block_offset: u64) -> Result<()> {
        let entry = IndexEntry::new(
            timestamp,
            crate::index::segment::BLOCK_OFFSET_FILLER,
            crate::index::segment::IN_BLOCK_OFFSET_FILLER,
        );
        if self.index_continuous {
            self.ensure_base_timestamp(timestamp)?;
            self.append_continuous_entry_to_disk(&entry, base_block_offset, None, None)
        } else {
            self.append_noncontinuous_entry_to_disk(&entry, base_block_offset, None, None)
        }
    }

    /// Add an entry directly to the mmap-backed index segment.
    #[cfg(test)]
    pub fn add_entry(
        &mut self,
        timestamp: i64,
        block_offset: u64,
        in_block_offset: u16,
    ) -> Result<()> {
        self.add_entry_with_archived_range_sink(timestamp, block_offset, in_block_offset, None)
    }

    #[cfg(test)]
    pub(crate) fn add_entry_with_archived_range_sink(
        &mut self,
        timestamp: i64,
        block_offset: u64,
        in_block_offset: u16,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        self.add_entry_with_index_data_and_archived_range_sink(
            timestamp,
            block_offset,
            in_block_offset,
            None,
            archived_range_sink,
        )
    }

    pub(crate) fn add_entry_with_index_data_and_archived_range_sink(
        &mut self,
        timestamp: i64,
        block_offset: u64,
        in_block_offset: u16,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        validate_index_data(index_data, self.index_data_size)?;
        if self.index_continuous && self.index_segments.base_timestamp()?.is_none() {
            self.ensure_base_timestamp(timestamp)?;
        }
        let entry = IndexEntry::new(timestamp, block_offset, in_block_offset);
        if self.index_continuous {
            self.append_continuous_entry_to_disk(
                &entry,
                block_offset,
                index_data,
                archived_range_sink,
            )?;
        } else {
            self.append_noncontinuous_entry_to_disk(
                &entry,
                block_offset,
                index_data,
                archived_range_sink,
            )?;
        }
        Ok(())
    }

    /// Add a real entry in continuous mode without materializing full middle gaps.
    #[cfg(test)]
    pub fn add_sparse_continuous_entry(
        &mut self,
        previous_latest: Option<i64>,
        timestamp: i64,
        block_offset: u64,
        in_block_offset: u16,
    ) -> Result<()> {
        self.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            previous_latest,
            timestamp,
            block_offset,
            in_block_offset,
            None,
            None,
        )
    }

    pub(crate) fn add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
        &mut self,
        previous_latest: Option<i64>,
        timestamp: i64,
        block_offset: u64,
        in_block_offset: u16,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        validate_index_data(index_data, self.index_data_size)?;
        self.add_sparse_continuous_entry_with_index_data_and_archived_range_sink_validated(
            previous_latest,
            timestamp,
            block_offset,
            in_block_offset,
            index_data,
            archived_range_sink,
        )
    }

    /// Caller has already validated immutable index-data width.
    pub(crate) fn add_sparse_continuous_entry_with_index_data_and_archived_range_sink_validated(
        &mut self,
        previous_latest: Option<i64>,
        timestamp: i64,
        block_offset: u64,
        in_block_offset: u16,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        if !self.index_continuous {
            return self.add_entry_with_index_data_and_archived_range_sink(
                timestamp,
                block_offset,
                in_block_offset,
                index_data,
                archived_range_sink,
            );
        }

        self.ensure_base_timestamp(timestamp)?;
        let real_entry = IndexEntry::new(timestamp, block_offset, in_block_offset);

        // Preflight the real entry before filler materialization or archived
        // range publication.
        let curr_segment_start = self.segment_start_for(timestamp)?;
        self.preflight_real_entry(&real_entry, curr_segment_start)?;

        let previous_segment_start = match previous_latest {
            Some(previous_latest) => Some(self.segment_start_for(previous_latest)?),
            None => None,
        };
        let same_segment_hint = previous_segment_start == Some(curr_segment_start);
        let capacity = self.segment_capacity()?;
        let capacity_i64 = i64::try_from(capacity).map_err(|_| {
            TmslError::InvalidData("continuous index segment capacity overflow".into())
        })?;
        let target_entry_index = (timestamp - curr_segment_start) as usize;

        // Previous relative to committed is only a same-segment fast-path
        // hint. For a crossing, resume the actual nearest existing segment
        // before the target instead of trusting the committed watermark.
        if !same_segment_hint {
            if let Some(pred_start) = self.index_segments.previous_key_before(curr_segment_start) {
                let pred_count = self.materialized_count_for_segment(pred_start)?;
                if pred_count < capacity {
                    let pred_end = pred_start.saturating_add(capacity_i64.saturating_sub(1));
                    self.fill_continuous_segment_missing_fillers(
                        pred_start,
                        pred_end,
                        block_offset,
                    )?;
                }
            }
        }

        // Filler start per segment comes from its published wrote_count, so a
        // retry resumes a partially materialized prefix. Consecutive same
        // segment appends have no filler gap to inspect or open.
        let consecutive_with_previous =
            previous_latest.and_then(|previous| previous.checked_add(1)) == Some(timestamp);
        if target_entry_index > 0 && !(same_segment_hint && consecutive_with_previous) {
            let gap_end = timestamp.checked_sub(1).ok_or_else(|| {
                TmslError::InvalidData("continuous filler range underflow".into())
            })?;
            self.fill_continuous_segment_missing_fillers(
                curr_segment_start,
                gap_end,
                block_offset,
            )?;
        }

        self.append_continuous_entry_to_disk(
            &real_entry,
            block_offset,
            index_data,
            archived_range_sink,
        )?;
        Ok(())
    }

    fn ensure_base_timestamp(&mut self, timestamp: i64) -> Result<i64> {
        let base = {
            let mut state = self.directory_write()?;
            self.index_segments.ensure_not_retired()?;
            if let Some(base) = state.base_timestamp {
                base
            } else {
                state.base_timestamp = Some(timestamp);
                timestamp
            }
        };
        self.base_timestamp = Some(base);
        if timestamp < base {
            return Err(TmslError::NotFound(format!(
                "timestamp {} is before continuous index base {}",
                timestamp, base
            )));
        }
        Ok(base)
    }

    fn segment_capacity(&self) -> Result<usize> {
        index_segment_capacity_entries(self.segment_size, self.index_header_size, self.entry_stride)
    }

    pub fn segment_start_for(&self, timestamp: i64) -> Result<i64> {
        let base = self
            .index_segments
            .base_timestamp()?
            .ok_or_else(|| TmslError::NotFound("continuous index base timestamp missing".into()))?;
        continuous_segment_start_for(timestamp, base, self.segment_capacity()?)
    }

    fn entry_index_for(&self, timestamp: i64) -> Result<usize> {
        let segment_start = self.segment_start_for(timestamp)?;
        Ok((timestamp - segment_start) as usize)
    }

    fn push_filler_range(&mut self, start: i64, end: i64, base_block_offset: u64) -> Result<()> {
        if start > end {
            return Ok(());
        }
        if self.index_continuous {
            // Keep the first-slot base initialization/validation before any
            // write, then reuse the located segment only when the whole range
            // is provably inside one grid segment.
            self.ensure_base_timestamp(start)?;
            let capacity = self.segment_capacity()?;
            if let Ok(capacity) = i64::try_from(capacity) {
                let segment_start = self.segment_start_for(start)?;
                let segment_end = segment_start.saturating_add(capacity - 1);
                if end <= segment_end {
                    return self.fill_continuous_segment_missing_fillers(
                        segment_start,
                        end,
                        base_block_offset,
                    );
                }
            }
        }
        for ts in start..=end {
            self.add_filler_entry(ts, base_block_offset)?;
        }
        Ok(())
    }

    /// Fill missing filler slots in one continuous grid segment up to
    /// `end_timestamp` (inclusive), resuming from the segment's actual
    /// published `wrote_count`.
    ///
    /// The segment is located once and every filler still keeps its own
    /// wrote-position update, expansion attempt and published write.
    fn fill_continuous_segment_missing_fillers(
        &mut self,
        segment_start: i64,
        end_timestamp: i64,
        base_block_offset: u64,
    ) -> Result<()> {
        if end_timestamp < segment_start {
            return Ok(());
        }
        let capacity = self.segment_capacity()?;
        let capacity_i64 = i64::try_from(capacity).map_err(|_| {
            TmslError::InvalidData("continuous index segment capacity overflow".into())
        })?;
        let segment_end = segment_start.saturating_add(capacity_i64.saturating_sub(1));
        let end = end_timestamp.min(segment_end);
        let end_index = (end - segment_start) as usize;

        let handle = self.get_or_create_segment_by_start(segment_start, base_block_offset)?;
        let mut seg = write_index_segment(&handle)?;
        let start_index = seg.wrote_count;
        if start_index > end_index {
            return Ok(());
        }
        for entry_index in start_index..=end_index {
            let offset = i64::try_from(entry_index).map_err(|_| {
                TmslError::InvalidData("continuous index entry index overflow".into())
            })?;
            let ts = segment_start.checked_add(offset).ok_or_else(|| {
                TmslError::InvalidData("continuous index filler timestamp overflow".into())
            })?;
            let entry = IndexEntry::new(ts, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER);
            if let Err(failure) = Self::append_with_expansion(&mut seg, &entry, None) {
                let error = self.resize_failure_error(&handle, failure);
                return Err(match error {
                    TmslError::SegmentFull => TmslError::InvalidData(format!(
                        "continuous index segment {} is full before timestamp {}",
                        segment_start, ts
                    )),
                    other => other,
                });
            }
        }
        Ok(())
    }

    fn materialized_count_for_segment(&self, segment_start: i64) -> Result<usize> {
        let entry = {
            let directory = self.directory_read()?;
            directory.segments.get(&segment_start).cloned()
        };
        let mut count = 0usize;
        if let Some(entry) = entry {
            match entry {
                IndexSegmentEntryState::Open(seg) => {
                    count = count.max(read_index_segment(&seg)?.wrote_count)
                }
                IndexSegmentEntryState::Closed(meta) => count = count.max(meta.wrote_count),
            }
        }

        Ok(count)
    }

    /// Find the IndexEntry at the given timestamp (for correction write).
    ///
    /// Searches the unified segment registry.
    /// Returns `Ok(None)` if not found.
    pub fn find_entry(&self, timestamp: i64) -> Result<Option<IndexEntry>> {
        Ok(self.pin_entry(timestamp)?.map(|pinned| pinned.entry))
    }

    /// Pin the exact index entry together with an owned reader for its segment.
    ///
    /// The directory lock is only held while cloning the segment handle; any
    /// cold-open I/O and the segment read lock happen after it is released.
    pub(crate) fn pin_entry(&self, timestamp: i64) -> Result<Option<PinnedIndexEntry>> {
        let ic = self.index_continuous;
        let Some(segment_start) = self.point_lookup_segment_start(timestamp, ic)? else {
            return Ok(None);
        };
        let handle = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let entry = {
            let seg = read_index_segment(&handle)?;
            if seg.mmap.is_none() {
                return Err(TmslError::MmapError("index segment closed".into()));
            }
            seg.find_exact_cs(timestamp, ic)
        };
        Ok(entry.map(|entry| PinnedIndexEntry {
            #[cfg(test)]
            reader: IndexSegmentReader::new(
                handle,
                self.index_continuous,
                Arc::clone(&self.index_segments.retired),
            ),
            entry,
        }))
    }

    fn point_lookup_segment_start(&self, timestamp: i64, ic: bool) -> Result<Option<i64>> {
        if ic {
            match self.segment_start_for(timestamp) {
                Ok(start) => Ok(Some(start)),
                Err(TmslError::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            }
        } else {
            self.segment_start_candidate_for_ts_result(timestamp)
        }
    }

    fn segment_start_candidate_for_ts_result(&self, timestamp: i64) -> Result<Option<i64>> {
        let directory = self.directory_read()?;
        Ok(directory
            .segments
            .range(..=timestamp)
            .next_back()
            .map(|(start, _)| *start))
    }

    /// Find an exact visible entry whose custom index data satisfies `filter`.
    ///
    /// Filler slots are rejected before the predicate runs and the caller
    /// validates the filter width against the dataset index width.
    #[cfg(test)]
    pub(crate) fn find_entry_with_index_filter(
        &self,
        timestamp: i64,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<IndexEntry>> {
        let ic = self.index_continuous;
        let Some(segment_start) = self.point_lookup_segment_start(timestamp, ic)? else {
            return Ok(None);
        };
        let handle = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let seg = read_index_segment(&handle)?;
        let Some(entry) = seg.find_entry_with_index_filter_cs(timestamp, ic, filter) else {
            return Ok(None);
        };
        Ok(Some(entry))
    }

    /// Find an exact entry and copy its custom index region in one lookup.
    #[cfg(test)]
    pub(crate) fn find_entry_with_index_data(
        &self,
        timestamp: i64,
    ) -> Result<Option<(IndexEntry, Vec<u8>)>> {
        let ic = self.index_continuous;
        let Some(segment_start) = self.point_lookup_segment_start(timestamp, ic)? else {
            return Ok(None);
        };
        let handle = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let seg = read_index_segment(&handle)?;
        Ok(seg.find_entry_with_index_data_cs(timestamp, ic))
    }

    /// Find an exact visible (non-filler) entry and copy its custom index
    /// region. Filler slots are skipped without copying their custom bytes.
    #[cfg(test)]
    pub(crate) fn find_visible_entry_with_index_data(
        &self,
        timestamp: i64,
    ) -> Result<Option<(IndexEntry, Vec<u8>)>> {
        let ic = self.index_continuous;
        let Some(segment_start) = self.point_lookup_segment_start(timestamp, ic)? else {
            return Ok(None);
        };
        let handle = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let seg = read_index_segment(&handle)?;
        Ok(seg.find_visible_entry_with_index_data_cs(timestamp, ic))
    }

    /// Run an in-place custom-region update for an existing real slot while
    /// holding the segment write lock for the callback's lexical scope.
    ///
    /// `validate_index_data` and the target checks run before the callback
    /// mutates the payload. `Filler` and `Missing` are non-error outcomes.
    pub(crate) fn with_prepared_index_data_update<R>(
        &self,
        timestamp: i64,
        index_data: Option<&[u8]>,
        f: impl FnOnce(PreparedIndexDataUpdate<'_>) -> Result<R>,
    ) -> Result<R> {
        validate_index_data(index_data, self.index_data_size)?;
        self.with_prepared_index_data_update_inner(
            timestamp,
            IndexDataUpdateInput::Whole(index_data),
            f,
        )
    }

    /// Run an in-place partial custom-region update for an existing real slot
    /// under the segment write lock. `Filler` and `Missing` are non-error
    /// outcomes so callers can distinguish a deleted slot from an absent one.
    pub(crate) fn with_prepared_index_data_patch<R>(
        &self,
        timestamp: i64,
        offset: usize,
        index_data: &[u8],
        f: impl FnOnce(PreparedIndexDataUpdate<'_>) -> Result<R>,
    ) -> Result<R> {
        validate_index_data_patch(offset, index_data, self.index_data_size)?;
        self.with_prepared_index_data_update_inner(
            timestamp,
            IndexDataUpdateInput::Patch {
                offset,
                data: index_data,
            },
            f,
        )
    }

    fn with_prepared_index_data_update_inner<R>(
        &self,
        timestamp: i64,
        input: IndexDataUpdateInput<'_>,
        f: impl FnOnce(PreparedIndexDataUpdate<'_>) -> Result<R>,
    ) -> Result<R> {
        let ic = self.index_continuous;
        let Some(segment_start) = self.point_lookup_segment_start(timestamp, ic)? else {
            return f(PreparedIndexDataUpdate::Missing);
        };
        let handle = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return f(PreparedIndexDataUpdate::Missing),
            Err(e) => return Err(e),
        };
        let mut seg = write_index_segment(&handle)?;
        let Some((entry_index, old_entry)) = seg.find_entry_index_and_entry_cs(timestamp, ic, None)
        else {
            drop(seg);
            return f(PreparedIndexDataUpdate::Missing);
        };
        if old_entry.is_filler() {
            drop(seg);
            return f(PreparedIndexDataUpdate::Filler);
        }
        // Reuse the slot decoded by the exact lookup; the guard borrows the
        // caller's custom bytes until `commit`.
        let guard = match input {
            IndexDataUpdateInput::Whole(index_data) => {
                seg.prepare_index_data_update(entry_index, old_entry, index_data)?
            }
            IndexDataUpdateInput::Patch { offset, data } => {
                seg.prepare_index_data_patch(entry_index, old_entry, offset, data)?
            }
        };
        f(PreparedIndexDataUpdate::Real(guard))
    }

    /// Update the index entry at `timestamp` with a new (block_offset, in_block_offset),
    /// returning the old entry. Used for out-of-order writes.
    ///
    /// The caller is responsible for examining the returned old entry to determine
    /// whether `invalid_record_count` should be incremented on the old data segment
    /// (i.e. when old_entry.block_offset != BLOCK_OFFSET_FILLER).
    ///
    /// Returns Err(NotFound) if no entry exists at `timestamp`.
    #[cfg(test)]
    pub fn update_entry(
        &mut self,
        timestamp: i64,
        new_block_offset: u64,
        new_in_block_offset: u16,
    ) -> Result<IndexEntry> {
        self.update_entry_with_index_data_and_archived_range_sink(
            timestamp,
            new_block_offset,
            new_in_block_offset,
            None,
            None,
        )
    }

    pub(crate) fn update_entry_with_index_data_and_archived_range_sink(
        &mut self,
        timestamp: i64,
        new_block_offset: u64,
        new_in_block_offset: u16,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<IndexEntry> {
        validate_index_data(index_data, self.index_data_size)?;
        let ic = self.index_continuous;
        let new_entry = IndexEntry::new(timestamp, new_block_offset, new_in_block_offset);

        let segment_start = if ic {
            Some(self.segment_start_for(timestamp)?)
        } else {
            self.segment_start_candidate_for_ts(timestamp)
        };
        if let Some(segment_start) = segment_start {
            let handle = match self.open_index_segment(segment_start) {
                Ok(seg) => seg,
                Err(TmslError::NotFound(_)) => {
                    return self.upsert_or_not_found(
                        ic,
                        timestamp,
                        new_block_offset,
                        new_in_block_offset,
                        index_data,
                        archived_range_sink,
                    )
                }
                Err(e) => return Err(e),
            };
            let mut seg = write_index_segment(&handle)?;
            if let Some((idx, old)) = seg.find_entry_index_and_entry_cs(timestamp, ic, None) {
                seg.overwrite_entry_with_index_data(idx, &new_entry, index_data)?;
                return Ok(old);
            }
        }

        self.upsert_or_not_found(
            ic,
            timestamp,
            new_block_offset,
            new_in_block_offset,
            index_data,
            archived_range_sink,
        )
    }

    /// Insert or overwrite a sparse (non-continuous) index entry without moving
    /// payload data. Returns the previous entry when the timestamp already
    /// existed, or `None` for a newly inserted timestamp.
    #[cfg(test)]
    pub(crate) fn upsert_sparse_entry(
        &mut self,
        timestamp: i64,
        new_block_offset: u64,
        new_in_block_offset: u16,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<Option<IndexEntry>> {
        self.upsert_sparse_entry_with_index_data(
            timestamp,
            new_block_offset,
            new_in_block_offset,
            None,
            archived_range_sink,
        )
    }

    /// Sparse/continuous upsert with optional explicit index data replacement.
    pub(crate) fn upsert_sparse_entry_with_index_data(
        &mut self,
        timestamp: i64,
        new_block_offset: u64,
        new_in_block_offset: u16,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<Option<IndexEntry>> {
        validate_index_data(index_data, self.index_data_size)?;
        if self.index_continuous {
            let old = self.update_entry_with_index_data_and_archived_range_sink(
                timestamp,
                new_block_offset,
                new_in_block_offset,
                index_data,
                archived_range_sink,
            )?;
            return Ok(Some(old));
        }

        let entry = IndexEntry::new(timestamp, new_block_offset, new_in_block_offset);
        let candidate = self.segment_start_candidate_for_ts(timestamp);
        let mut proven_historical = false;
        if let Some(start) = candidate {
            let handle = self.open_index_segment(start)?;
            let mut seg = write_index_segment(&handle)?;
            if let Some(old_entry) = seg.overwrite_sparse_entry_if_present(&entry, index_data)? {
                return Ok(Some(old_entry));
            }
            // The opened candidate is the only segment that may hold `timestamp`.
            // A strictly larger actual tail therefore proves the insertion is
            // historical without scanning the whole directory.
            proven_historical = seg
                .last_timestamp_cached()
                .is_some_and(|tail| tail > timestamp);
        }
        if !proven_historical {
            // The first later segment proves historical insertion only when its
            // validated materialized range exceeds `timestamp`; empty or
            // ambiguous metadata falls back to the exact global maximum.
            proven_historical = self
                .index_segments
                .first_entry_after(timestamp)
                .and_then(|entry| Self::segment_timestamp_range(&entry))
                .is_some_and(|(_, max)| max > timestamp);
        }

        let forward = !proven_historical
            && (self.index_segments.is_empty()
                || self
                    .latest_materialized_timestamp()
                    .is_none_or(|latest| timestamp > latest));
        if forward {
            self.append_noncontinuous_entry_to_disk_forward_checked(
                &entry,
                new_block_offset,
                index_data,
                archived_range_sink,
            )?;
            return Ok(None);
        }

        match candidate {
            Some(start) => {
                self.insert_sparse_into_segment(start, &entry, index_data, archived_range_sink)?;
            }
            None => {
                self.insert_sparse_prelude_segment(&entry, index_data, archived_range_sink)?;
            }
        }
        Ok(None)
    }

    /// Insert into an existing sparse segment. When all `C` nominal slots are used,
    /// the physical file grows in place by a fixed number of complete slots. The
    /// segment key, routing lower bound and base block offset stay unchanged.
    fn insert_sparse_into_segment(
        &mut self,
        segment_start: i64,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        let max_capacity = self.segment_capacity_entries();
        let growth_slots = (self.index_reserved_size / self.entry_stride as u64).max(16);

        let handle = self.open_index_segment(segment_start)?;
        let extends_boundary = {
            let mut seg = write_index_segment(&handle)?;
            let insert_index = seg.lower_bound_cs(entry.timestamp, false);
            let wrote_count_before = seg.wrote_count;

            // Validation and any needed expansion happen before the segment moves a
            // slot. The fixed prefix is written directly with borrowed custom bytes,
            // so implicit zero extension does not allocate a temporary slot buffer.
            let insert_result = if seg.wrote_count < max_capacity {
                seg.insert_entry_slot_at(insert_index, entry, index_data)
            } else {
                seg.insert_entry_slot_at_growing(insert_index, entry, index_data, growth_slots)
            };
            if let Err(failure) = insert_result {
                return Err(self.resize_failure_error(&handle, failure));
            }
            insert_index == 0 || insert_index == wrote_count_before
        };

        // The archived range excludes the active (last) segment. Only a boundary
        // insert into a non-active segment can move that range's first or last
        // timestamp; interior inserts and the active segment never change it, so
        // skip the O(segment count) snapshot in those cases.
        if archived_range_sink.is_some()
            && extends_boundary
            && self
                .index_segments
                .last_key()
                .is_some_and(|key| key != segment_start)
        {
            self.publish_archived_range_after_commit(archived_range_sink);
        }
        Ok(())
    }

    /// Create a new first segment below the current first segment. The lower
    /// bound is a saturating half-capacity time span heuristic; the segment only
    /// contains the real entry being inserted.
    fn insert_sparse_prelude_segment(
        &mut self,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        self.index_segments.ensure_not_retired()?;
        let first_start = self
            .index_segments
            .keys()
            .into_iter()
            .next()
            .ok_or_else(|| {
                TmslError::InvalidData("cannot create prelude segment for empty index".into())
            })?;
        let span = (self.segment_capacity_entries() / 2).max(1);
        let span = i64::try_from(span).unwrap_or(i64::MAX);
        let prelude_start = entry.timestamp.min(first_start.saturating_sub(span));
        if self.index_segments.contains_key(&prelude_start) {
            return Err(TmslError::AlreadyExists(format!(
                "index segment {prelude_start} already exists"
            )));
        }

        let base_dir = self.base_dir.clone();
        let initial_segment_size = self.initial_segment_size;
        let segment_size = self.segment_size;
        let compress_level = self.compress_level;
        let compress_type = self.compress_type;
        let index_data_size = self.index_data_size;
        let stride = self.entry_stride;
        let dirty_sink = self.dirty_sink_snapshot()?;

        // Validate the stride and fixed prefix before creating the file, then
        // append with borrowed custom bytes. This keeps the previous
        // encode-before-create failure order without a temporary full slot.
        entry.validate_slot_prefix(entry.block_offset, stride, index_data_size)?;
        let mut prelude = IndexSegment::create_exclusive_with_compression(
            &base_dir,
            prelude_start,
            initial_segment_size,
            segment_size,
            compress_level,
            compress_type,
            entry.block_offset,
            index_data_size,
        )?;
        let prelude_path = prelude.path.clone();
        let prepared = (|| -> Result<()> {
            prelude.append_entry_with_index_data(entry, index_data)?;
            prelude.sync()?;
            Ok(())
        })();
        if let Err(error) = prepared {
            drop(prelude);
            let _ = std::fs::remove_file(&prelude_path);
            return Err(error);
        }
        prelude.set_dirty_sink(dirty_sink);
        let handle = Arc::new(RwLock::new(prelude));
        if let Err(err) = self.index_segments.insert(
            prelude_start,
            IndexSegmentEntryState::Open(Arc::clone(&handle)),
        ) {
            drop(handle);
            let _ = std::fs::remove_file(&prelude_path);
            return Err(err);
        }
        self.publish_archived_range_after_commit(archived_range_sink);
        Ok(())
    }

    /// Historical sparse segment creation/growth refresh the archived range from
    /// the final registry. The index is already committed, so a sink failure is
    /// logged rather than returned as an uncommitted error.
    fn publish_archived_range_after_commit(
        &self,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) {
        let Some(sink) = archived_range_sink else {
            return;
        };
        #[cfg(test)]
        test_hooks::record_archived_range_refresh();
        if let Err(error) =
            sink.set_archived_index_timestamp_range(self.archived_timestamp_range_snapshot())
        {
            log::error!(
                "archived index timestamp range refresh failed after sparse index commit: {}",
                error
            );
        }
    }

    fn upsert_or_not_found(
        &mut self,
        index_continuous: bool,
        timestamp: i64,
        new_block_offset: u64,
        new_in_block_offset: u16,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<IndexEntry> {
        if index_continuous {
            return self.upsert_sparse_continuous_entry(
                timestamp,
                new_block_offset,
                new_in_block_offset,
                index_data,
                archived_range_sink,
            );
        }

        Err(TmslError::NotFound(format!(
            "no index entry at timestamp {} (required for out-of-order write)",
            timestamp
        )))
    }

    fn upsert_sparse_continuous_entry(
        &mut self,
        timestamp: i64,
        new_block_offset: u64,
        new_in_block_offset: u16,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<IndexEntry> {
        let segment_start = self.segment_start_for(timestamp)?;
        let entry_index = self.entry_index_for(timestamp)?;
        let materialized_count = self.materialized_count_for_segment(segment_start)?;

        if materialized_count > entry_index {
            return Err(TmslError::InvalidData(format!(
                "continuous index hole invariant violated at timestamp {}",
                timestamp
            )));
        }

        let entry = IndexEntry::new(timestamp, new_block_offset, new_in_block_offset);
        // Preflight before any filler materialization.
        self.preflight_real_entry(&entry, segment_start)?;

        // checked_sub: timestamp i64::MIN leaves no room for a gap before it.
        if let Some(gap_end) = timestamp.checked_sub(1) {
            self.push_filler_range(
                segment_start + materialized_count as i64,
                gap_end,
                new_block_offset,
            )?;
        }
        self.append_continuous_entry_to_disk(
            &entry,
            new_block_offset,
            index_data,
            archived_range_sink,
        )?;

        Ok(IndexEntry::new(
            timestamp,
            BLOCK_OFFSET_FILLER,
            IN_BLOCK_OFFSET_FILLER,
        ))
    }

    /// Find the index entry at `timestamp` and mark it as sentinel (deleted).
    /// Returns the old entry so the caller can locate its data segment and
    /// increment `invalid_record_count` there.
    ///
    /// Returns Err(NotFound) if no entry exists or the entry is already a filler.
    pub fn find_and_delete_entry(&mut self, timestamp: i64) -> Result<IndexEntry> {
        let ic = self.index_continuous;
        let sentinel = IndexEntry::new(timestamp, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER);

        let segment_start = if ic {
            Some(self.segment_start_for(timestamp)?)
        } else {
            self.segment_start_candidate_for_ts(timestamp)
        };
        if let Some(segment_start) = segment_start {
            let handle = match self.open_index_segment(segment_start) {
                Ok(seg) => seg,
                Err(TmslError::NotFound(_)) => {
                    return Err(TmslError::NotFound(format!(
                        "no entry at timestamp {} to delete",
                        timestamp
                    )));
                }
                Err(e) => return Err(e),
            };
            let mut seg = write_index_segment(&handle)?;
            if let Some((idx, old)) = seg.find_entry_index_and_entry_cs(timestamp, ic, None) {
                if old.is_filler() {
                    return Err(TmslError::NotFound(format!(
                        "no real data at timestamp {} (filler)",
                        timestamp
                    )));
                }
                seg.overwrite_entry(idx, &sentinel)?;
                return Ok(old);
            }
        }

        Err(TmslError::NotFound(format!(
            "no entry at timestamp {} to delete",
            timestamp
        )))
    }

    /// Publish locally captured Closed(meta) when a resize dropped the mapping
    /// and failed. The caller holds the segment write lock, matching the
    /// idle-close order (segment, then directory); only the exact current Open
    /// handle is replaced.
    fn publish_closed_segment_after_resize(
        &self,
        handle: &IndexSegmentHandle,
        meta: IndexSegmentMeta,
    ) {
        let Ok(mut directory) = self.index_segments.write() else {
            return;
        };
        let key = meta.start_timestamp;
        let same = matches!(
            directory.segments.get(&key),
            Some(IndexSegmentEntryState::Open(current)) if Arc::ptr_eq(current, handle)
        );
        if !same {
            return;
        }
        directory
            .segments
            .insert(key, IndexSegmentEntryState::Closed(meta));
        IndexDirectory::bump_generation(&mut directory, key);
    }

    /// Publish any Closed metadata carried by a resize-specific failure and
    /// preserve the original operation error.
    fn resize_failure_error(
        &self,
        handle: &IndexSegmentHandle,
        failure: IndexSegmentResizeError,
    ) -> TmslError {
        if let Some(meta) = failure.closed_meta {
            self.publish_closed_segment_after_resize(handle, *meta);
        }
        failure.error
    }

    fn append_with_expansion(
        seg: &mut IndexSegment,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
    ) -> IndexResizeResult<()> {
        loop {
            match seg.append_entry_with_index_data(entry, index_data) {
                Ok(()) => return Ok(()),
                Err(TmslError::SegmentFull) => {
                    if seg.current_file_size >= seg.max_file_size {
                        seg.seal()?;
                        seg.sync()?;
                        return Err(TmslError::SegmentFull.into());
                    }
                    seg.expand_with_resize()?;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    fn preflight_against_base(&self, entry: &IndexEntry, base_block_offset: u64) -> Result<()> {
        Self::preflight_against_base_parts(
            entry,
            base_block_offset,
            self.entry_stride,
            self.index_data_size,
        )
    }

    fn preflight_against_base_parts(
        entry: &IndexEntry,
        base_block_offset: u64,
        entry_stride: usize,
        index_data_size: u32,
    ) -> Result<()> {
        if entry.is_filler() {
            return Ok(());
        }
        entry.validate_slot_prefix(base_block_offset, entry_stride, index_data_size)
    }

    fn segment_base_for_start(&self, segment_start: i64) -> Result<Option<u64>> {
        match self.index_segments.get(&segment_start) {
            Some(IndexSegmentEntryState::Open(seg)) => {
                Ok(Some(read_index_segment(&seg)?.base_block_offset))
            }
            Some(IndexSegmentEntryState::Closed(meta)) => Ok(Some(meta.base_block_offset)),
            None => Ok(None),
        }
    }

    /// Validate a real entry against the base of its target segment (or the
    /// entry's own block start when the segment does not exist yet) before any
    /// index/filler/archive side effect.
    fn preflight_real_entry(&self, entry: &IndexEntry, segment_start: i64) -> Result<()> {
        if entry.is_filler() {
            return Ok(());
        }
        let base = self
            .segment_base_for_start(segment_start)?
            .unwrap_or(entry.block_offset);
        self.preflight_against_base(entry, base)
    }

    fn append_noncontinuous_entry_to_disk(
        &mut self,
        entry: &IndexEntry,
        creation_base_block_offset: u64,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        if let Some(latest) = self.latest_materialized_timestamp() {
            self.ensure_noncontinuous_append_forward(entry, latest)?;
        }
        self.append_noncontinuous_entry_to_disk_forward_checked(
            entry,
            creation_base_block_offset,
            index_data,
            archived_range_sink,
        )
    }

    fn ensure_noncontinuous_append_forward(&self, entry: &IndexEntry, latest: i64) -> Result<()> {
        if entry.timestamp <= latest {
            return Err(TmslError::InvalidData(format!(
                "non-continuous index append timestamp {} must be greater than latest {}",
                entry.timestamp, latest
            )));
        }
        Ok(())
    }

    fn append_noncontinuous_entry_to_disk_forward_checked(
        &mut self,
        entry: &IndexEntry,
        creation_base_block_offset: u64,
        index_data: Option<&[u8]>,
        mut archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        // Determine the exact base that will be used by the first append and
        // preflight before creating/syncing/publishing any segment state.
        // An open tail with room is reused for the first append; the slow path
        // below still owns rotation and retries.
        let entry_stride = self.entry_stride;
        let index_data_size = self.index_data_size;
        if let Some(latest_key) = self.index_segments.last_key() {
            let forward_limit = self.forward_append_limit();
            let handle = self.open_index_segment(latest_key)?;
            let (has_room, preflight_base, published_latest) = {
                let latest = read_index_segment(&handle)?;
                let has_room = latest.wrote_count < forward_limit;
                let preflight_base = if has_room {
                    latest.base_block_offset
                } else {
                    creation_base_block_offset
                };
                let published_latest = if latest.wrote_count == 0 {
                    None
                } else {
                    Some(latest.last_timestamp_cached().ok_or_else(|| {
                        TmslError::MmapError(
                            "index segment closed while checking latest timestamp".into(),
                        )
                    })?)
                };
                (has_room, preflight_base, published_latest)
            };
            Self::preflight_against_base_parts(
                entry,
                preflight_base,
                entry_stride,
                index_data_size,
            )?;
            if let Some(latest) = published_latest {
                self.ensure_noncontinuous_append_forward(entry, latest)?;
            }
            if has_room {
                let mut latest = write_index_segment(&handle)?;
                match Self::append_with_expansion(&mut latest, entry, index_data) {
                    Ok(()) => return Ok(()),
                    Err(failure) => {
                        let error = self.resize_failure_error(&handle, failure);
                        match error {
                            TmslError::SegmentFull => {}
                            other => return Err(other),
                        }
                    }
                }
            }
        } else {
            Self::preflight_against_base_parts(
                entry,
                creation_base_block_offset,
                entry_stride,
                index_data_size,
            )?;
        }

        loop {
            let handle = self.get_or_create_segment_for_ts_with_sink(
                entry.timestamp,
                creation_base_block_offset,
                &mut archived_range_sink,
            )?;
            let mut seg = write_index_segment(&handle)?;
            match Self::append_with_expansion(&mut seg, entry, index_data) {
                Ok(()) => return Ok(()),
                Err(failure) => {
                    let error = self.resize_failure_error(&handle, failure);
                    match error {
                        TmslError::SegmentFull => continue,
                        other => return Err(other),
                    }
                }
            }
        }
    }

    fn append_continuous_entry_to_disk(
        &mut self,
        entry: &IndexEntry,
        creation_base_block_offset: u64,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        let segment_start = self.segment_start_for(entry.timestamp)?;
        let entry_index = self.entry_index_for(entry.timestamp)?;
        let base = self
            .segment_base_for_start(segment_start)?
            .unwrap_or(creation_base_block_offset);
        self.preflight_against_base(entry, base)?;

        let mut archived_range_sink = archived_range_sink;
        let handle = self.get_or_create_segment_by_start_with_sink(
            segment_start,
            creation_base_block_offset,
            &mut archived_range_sink,
        )?;
        let mut seg = write_index_segment(&handle)?;
        if seg.wrote_count != entry_index {
            // A retry may find the target timestamp already materialized as a
            // filler while committed watermark has not advanced. Replace that
            // filler in place with validation, but never overwrite a real slot.
            if seg.wrote_count > entry_index && !entry.is_filler() {
                if let Some((found_index, old_entry)) =
                    seg.find_entry_index_and_entry_cs(entry.timestamp, true, None)
                {
                    if found_index == entry_index && old_entry.is_filler() {
                        seg.overwrite_entry_with_index_data(entry_index, entry, index_data)?;
                        return Ok(());
                    }
                }
            }
            return Err(TmslError::InvalidData(format!(
                "continuous index append expected entry_index {}, got wrote_count {}",
                entry_index, seg.wrote_count
            )));
        }
        match Self::append_with_expansion(&mut seg, entry, index_data) {
            Ok(()) => Ok(()),
            Err(failure) => {
                let error = self.resize_failure_error(&handle, failure);
                Err(match error {
                    TmslError::SegmentFull => TmslError::InvalidData(format!(
                        "continuous index segment {} is full before timestamp {}",
                        segment_start, entry.timestamp
                    )),
                    other => other,
                })
            }
        }
    }

    fn get_or_create_segment_for_ts_with_sink(
        &mut self,
        start_ts: i64,
        creation_base_block_offset: u64,
        archived_range_sink: &mut Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<IndexSegmentHandle> {
        if let Some(latest_key) = self.index_segments.last_key() {
            let forward_limit = self.forward_append_limit();
            let max_capacity = self.segment_capacity_entries();
            let handle = self.open_index_segment(latest_key)?;
            let latest_available = read_index_segment(&handle)?.wrote_count < forward_limit;
            if latest_available {
                return Ok(handle);
            }
            // Make the reserved tail physically present before rotating.
            {
                let mut latest = write_index_segment(&handle)?;
                if latest.wrote_count > 0 {
                    if let Err(failure) = latest.ensure_min_capacity(max_capacity) {
                        return Err(self.resize_failure_error(&handle, failure));
                    }
                    latest.sync()?;
                }
            }
        }

        self.get_or_create_segment_by_start_with_sink(
            start_ts,
            creation_base_block_offset,
            archived_range_sink,
        )
    }

    fn get_or_create_segment_by_start(
        &mut self,
        segment_start: i64,
        creation_base_block_offset: u64,
    ) -> Result<IndexSegmentHandle> {
        let mut archived_range_sink = None;
        self.get_or_create_segment_by_start_with_sink(
            segment_start,
            creation_base_block_offset,
            &mut archived_range_sink,
        )
    }

    fn get_or_create_segment_by_start_with_sink(
        &mut self,
        segment_start: i64,
        creation_base_block_offset: u64,
        archived_range_sink: &mut Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<IndexSegmentHandle> {
        if self.index_segments.contains_key(&segment_start) {
            return self.open_index_segment(segment_start);
        }
        self.index_segments.ensure_not_retired()?;

        if let Some(latest_key) = self.index_segments.last_key() {
            if let Some(IndexSegmentEntryState::Open(handle)) = self.index_segments.get(&latest_key)
            {
                write_index_segment(&handle)?.sync()?;
            }
        }

        self.refresh_archived_range_before_segment_create(archived_range_sink)?;
        let mut seg = IndexSegment::create_with_compression(
            &self.base_dir,
            segment_start,
            self.initial_segment_size,
            self.segment_size,
            self.compress_level,
            self.compress_type,
            creation_base_block_offset,
            self.index_data_size,
        )?;
        seg.set_dirty_sink(self.dirty_sink_snapshot()?);
        let path = seg.path.clone();
        let handle = Arc::new(RwLock::new(seg));
        if let Err(err) = self.index_segments.insert(
            segment_start,
            IndexSegmentEntryState::Open(Arc::clone(&handle)),
        ) {
            drop(handle);
            let _ = std::fs::remove_file(&path);
            return Err(err);
        }
        Ok(handle)
    }

    fn refresh_archived_range_before_segment_create(
        &self,
        archived_range_sink: &mut Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        let Some(sink) = archived_range_sink.as_mut() else {
            return Ok(());
        };
        sink.set_archived_index_timestamp_range(self.timestamp_range_snapshot())
    }

    /// Stream entries in the time range [start_ts, end_ts].
    ///
    /// Uses the same per-segment opening order, open errors and invalid-slot
    /// skip as [`Self::query`], but hands each entry to `visit` instead of
    /// materializing a `Vec<IndexEntry>`.
    #[cfg(test)]
    pub(crate) fn for_each_entry_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        mut visit: impl FnMut(IndexEntry),
    ) -> Result<()> {
        let ic = self.index_continuous;
        for key in self.segment_keys_for_range(start_ts, end_ts) {
            let handle = self.open_index_segment(key)?;
            let seg = read_index_segment(&handle)?;
            seg.for_each_entry_in_range(start_ts, end_ts, ic, &mut visit);
        }
        Ok(())
    }

    /// Query entries in the time range [start_ts, end_ts].
    /// In continuous mode, uses O(1) direct calculation for segment lookups.
    #[cfg(test)]
    pub fn query(&mut self, start_ts: i64, end_ts: i64) -> Result<Vec<IndexEntry>> {
        let mut results = Vec::new();
        self.for_each_entry_in_range(start_ts, end_ts, |entry| {
            #[cfg(test)]
            test_hooks::record_intermediate_index_collection();
            results.push(entry);
        })?;
        Ok(results)
    }

    /// Count visible entries in `[start_ts, end_ts]` one segment at a time.
    ///
    /// Each segment is located once and the scan keeps a strictly increasing
    /// lower bound across segments, so multiple entries in one segment do not
    /// re-locate it. Filler rejection, filter evaluation, the first
    /// out-of-range termination and failable slot decoding mirror the cursor
    /// scan.
    #[cfg(test)]
    pub(crate) fn count_visible_entries_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: Option<&CompiledIndexFilter>,
    ) -> Result<usize> {
        let directory = &self.index_segments;
        let mut lookup = |key: i64| self.try_open_index_segment(key);
        let mut count = 0usize;
        scan_visible_range_forward(
            directory,
            self.index_continuous,
            &mut lookup,
            start_ts,
            end_ts,
            index_filter,
            |_, _| {
                count += 1;
                Ok(true)
            },
        )?;
        Ok(count)
    }

    /// Stream visible entries in `[start_ts, end_ts]` one segment at a time.
    ///
    /// Mirrors [`Self::count_visible_entries_in_range`]: each segment is opened
    /// once, the lower bound moves monotonically across segments, filler entries
    /// are rejected, and slot decoding is failable. The visitor runs before the
    /// next slot is decoded so index errors keep the cursor scan's ordering.
    #[cfg(test)]
    pub(crate) fn for_each_visible_entry_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        mut visit: impl FnMut(IndexEntry) -> Result<()>,
    ) -> Result<()> {
        let directory = &self.index_segments;
        let mut lookup = |key: i64| self.try_open_index_segment(key);
        scan_visible_range_forward(
            directory,
            self.index_continuous,
            &mut lookup,
            start_ts,
            end_ts,
            None,
            |entry, _| {
                visit(entry)?;
                Ok(true)
            },
        )
    }

    /// Stream visible filtered entries in `[start_ts, end_ts]` one segment at
    /// a time, evaluating the filter on the borrowed slot before the visit.
    #[cfg(test)]
    pub(crate) fn for_each_visible_filtered_entry_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
        mut visit: impl FnMut(IndexEntry, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let directory = &self.index_segments;
        let mut lookup = |key: i64| self.try_open_index_segment(key);
        scan_visible_range_forward(
            directory,
            self.index_continuous,
            &mut lookup,
            start_ts,
            end_ts,
            Some(index_filter),
            |entry, index_data| {
                visit(entry, index_data)?;
                Ok(true)
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn next_query_entry_at_or_after(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        let directory = &self.index_segments;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            #[cfg(test)]
            self.cursor_lookups.fetch_add(1, Ordering::SeqCst);
            self.open_index_segment_shared(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        let matched = cursor_next_at_or_after(
            directory,
            ic,
            &mut lookup,
            start_ts,
            end_ts,
            cursor,
            IndexCursorSpec::all(),
        )?;
        Ok(matched.map(|matched| (matched.position, matched.entry)))
    }

    #[cfg(test)]
    pub(crate) fn next_query_entry_at_or_before(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        let directory = &self.index_segments;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            #[cfg(test)]
            self.cursor_lookups.fetch_add(1, Ordering::SeqCst);
            self.open_index_segment_shared(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        let matched = cursor_next_at_or_before(
            directory,
            ic,
            &mut lookup,
            start_ts,
            end_ts,
            cursor,
            IndexCursorSpec::all(),
        )?;
        Ok(matched.map(|matched| (matched.position, matched.entry)))
    }

    #[cfg(test)]
    pub(crate) fn next_filtered_query_entry_at_or_after(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        let directory = &self.index_segments;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            #[cfg(test)]
            self.cursor_lookups.fetch_add(1, Ordering::SeqCst);
            self.open_index_segment_shared(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        let matched = cursor_next_at_or_after(
            directory,
            ic,
            &mut lookup,
            start_ts,
            end_ts,
            cursor,
            IndexCursorSpec::filtered(filter),
        )?;
        Ok(matched.map(|matched| (matched.position, matched.entry)))
    }

    #[cfg(test)]
    pub(crate) fn next_filtered_query_entry_at_or_before(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<&IndexEntryPosition>,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        let directory = &self.index_segments;
        let ic = self.index_continuous;
        let mut lookup = |key: i64, refresh: bool| {
            #[cfg(test)]
            self.cursor_lookups.fetch_add(1, Ordering::SeqCst);
            self.open_index_segment_shared(key, refresh)
                .map(|handle| handle.map(|handle| self.segment_reader(handle)))
        };
        let matched = cursor_next_at_or_before(
            directory,
            ic,
            &mut lookup,
            start_ts,
            end_ts,
            cursor,
            IndexCursorSpec::filtered(filter),
        )?;
        Ok(matched.map(|matched| (matched.position, matched.entry)))
    }

    /// Permanently retire the shared index directory and unmap every open
    /// index segment. `read_only` skips sync before unmapping. See
    /// [`IndexDirectory::close_all`].
    #[cfg(test)]
    pub(crate) fn close_all(&self, read_only: bool) -> Result<()> {
        self.index_segments.close_all(read_only)
    }

    pub fn sync_all(&mut self) -> Result<()> {
        let handles: Vec<IndexSegmentHandle> = self.open_index_segments().collect();
        for handle in handles {
            write_index_segment(&handle)?.sync()?;
        }
        Ok(())
    }

    pub(crate) fn sync_segment(&mut self, start_timestamp: i64) -> Result<()> {
        let handle = match self.index_segments.get(&start_timestamp) {
            Some(IndexSegmentEntryState::Open(handle)) => Some(handle),
            _ => None,
        };
        if let Some(handle) = handle {
            let mut seg = write_index_segment(&handle)?;
            if !seg.is_flushed {
                seg.sync()?;
            }
        }
        Ok(())
    }

    /// Idle-close open index segments whose foreground access time has expired.
    ///
    /// Every expired segment is attempted; the first error is returned after the
    /// remaining segments were handled. A segment whose sync fails stays open in
    /// place with its dirty state so a later pass can retry.
    ///
    /// Eligibility is re-checked under the segment write lock so a concurrent
    /// access or dirty state cannot be closed based on a stale snapshot.
    pub fn idle_close_expired(
        &mut self,
        now: Instant,
        timeout: Duration,
        data_is_clean: bool,
    ) -> Result<()> {
        let handles = self.index_segments.open_entries_snapshot();
        let mut first_error = None;
        for (key, handle) in handles {
            let result =
                self.close_idle_index_segment(key, handle, Some((now, timeout, data_is_clean)));
            if let Err(error) = result {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn idle_close_all(&mut self) -> Result<()> {
        let handles = self.index_segments.open_entries_snapshot();
        let mut first_error = None;
        for (key, handle) in handles {
            if let Err(error) = self.close_idle_index_segment(key, handle, None) {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn close_idle_index_segment(
        &mut self,
        key: i64,
        handle: IndexSegmentHandle,
        expiry: Option<(Instant, Duration, bool)>,
    ) -> Result<()> {
        let mut seg = write_index_segment(&handle)?;
        if let Some((now, timeout, data_is_clean)) = expiry {
            if now.saturating_duration_since(seg.last_accessed_at()) < timeout
                || !(data_is_clean || seg.is_flushed)
            {
                return Ok(());
            }
        }
        if seg.mmap.is_none() {
            return Ok(());
        }
        // Lock order: target segment write lock, then directory write lock.
        // Confirm the handle is still current before syncing/unmapping.
        let mut directory = self.index_segments.write()?;
        let same = matches!(
            directory.segments.get(&key),
            Some(IndexSegmentEntryState::Open(current)) if Arc::ptr_eq(current, &handle)
        );
        if !same {
            return Ok(());
        }
        seg.sync()?;
        let last_timestamp = seg.last_timestamp();
        let first_timestamp = seg.first_timestamp_cached();
        let meta = IndexSegmentMeta::new_with_timestamp_range(
            seg.path.clone(),
            seg.start_timestamp,
            seg.entries_capacity,
            seg.wrote_count,
            seg.header_size,
            seg.base_block_offset,
            seg.index_data_size,
            first_timestamp,
            last_timestamp,
        );
        seg.close_after_sync();
        directory
            .segments
            .insert(key, IndexSegmentEntryState::Closed(meta));
        IndexDirectory::bump_generation(&mut directory, key);
        Ok(())
    }

    /// Delete index segments whose last entry timestamp is strictly less than `threshold`.
    /// Must be called only when all segments are closed (via idle_close_all).
    /// Returns the number of closed generations removed.
    pub fn reclaim_expired_segments(
        &mut self,
        threshold: i64,
        _max_file_size: u64,
    ) -> Result<usize> {
        let closed = self.index_segments.closed_entries_snapshot();
        let index_continuous = self.index_continuous;
        let mut removed = 0usize;
        for (key, meta, generation) in closed {
            let expired = match segment::last_entry_timestamp_for_mode(&meta.path, index_continuous)
            {
                Ok(Some(last_ts)) if last_ts < threshold => true,
                Ok(None) => true,
                Ok(_) => false,
                Err(e) => {
                    log::warn!(
                        "[retention] failed to read {:?}: {} (keeping)",
                        meta.path,
                        e
                    );
                    false
                }
            };
            if !expired {
                continue;
            }
            #[cfg(test)]
            test_hooks::maybe_pause_reclaim(key);
            let Some(removed_meta) = self
                .index_segments
                .remove_closed_generation(key, generation)?
            else {
                continue;
            };
            match std::fs::remove_file(&removed_meta.path) {
                Ok(()) => log::info!("[retention] deleted index segment: {:?}", removed_meta.path),
                Err(e) => log::warn!(
                    "[retention] failed to delete index segment {:?}: {} (removed from directory)",
                    removed_meta.path,
                    e
                ),
            }
            removed += 1;
        }
        Ok(removed)
    }

    /// Load existing index segments from disk.
    /// Index files are in the `index/` subdirectory.
    #[cfg(test)]
    pub fn load_existing(
        base_dir: &Path,
        segment_size: u64,
        initial_segment_size: u64,
        index_continuous: bool,
        index_data_size: u32,
    ) -> Result<Self> {
        Self::load_existing_with_compression(
            base_dir,
            segment_size,
            initial_segment_size,
            index_continuous,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            index_data_size,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn load_existing_with_compression(
        base_dir: &Path,
        segment_size: u64,
        initial_segment_size: u64,
        index_continuous: bool,
        compress_level: u8,
        compress_type: u8,
        index_data_size: u32,
    ) -> Result<Self> {
        let entry_stride = index_entry_stride(index_data_size)?;
        let mut metas: Vec<IndexSegmentMeta> = Vec::new();
        if base_dir.exists() {
            for entry in std::fs::read_dir(base_dir)? {
                let p = entry?.path();
                if !p.is_file() {
                    continue;
                }
                if let Some(stem) = p.file_stem().and_then(|n| n.to_str()) {
                    if let Ok(start_ts) = stem.parse::<i64>() {
                        let file_size = std::fs::metadata(&p)?.len();
                        let (
                            wrote_count,
                            header_size,
                            first_timestamp,
                            last_timestamp,
                            base_block_offset,
                        ) = inspect_index_file(
                            &p,
                            start_ts,
                            index_data_size,
                            segment_size,
                            index_continuous,
                        )
                        .map_err(|e| {
                            TmslError::InvalidData(format!("malformed index segment {:?}: {e}", p))
                        })?;
                        let entries_capacity = ((file_size.saturating_sub(header_size))
                            / entry_stride as u64)
                            as usize;
                        metas.push(IndexSegmentMeta::new_with_timestamp_range(
                            p,
                            start_ts,
                            entries_capacity,
                            wrote_count,
                            header_size,
                            base_block_offset,
                            index_data_size,
                            first_timestamp,
                            last_timestamp,
                        ));
                    }
                }
            }
        }
        metas.sort_by_key(|m| m.start_timestamp);
        validate_loaded_segment_layout(&metas, segment_size, entry_stride, index_continuous)?;
        let base_timestamp = if index_continuous {
            metas.first().map(|meta| meta.start_timestamp)
        } else {
            None
        };
        let index_header_size = metas
            .first()
            .map(|meta| meta.header_size)
            .unwrap_or(INDEX_HEADER_SIZE);

        Ok(Self {
            base_dir: base_dir.to_path_buf(),
            segment_size,
            initial_segment_size,
            compress_level,
            compress_type,
            index_segments: IndexDirectory::from_closed_metas(metas, None, base_timestamp),
            index_continuous,
            base_timestamp,
            index_header_size,
            index_data_size,
            entry_stride,
            index_reserved_size: 0,
            #[cfg(test)]
            cursor_lookups: AtomicUsize::new(0),
        })
    }
}

/// Minimal ordered forward-publish handle sharing a [`TimeIndex`] directory.
///
/// The writer snapshots immutable index configuration and shares the real
/// `IndexDirectory` (segments, cold-open gates, dirty sink and continuous base
/// timestamp). Callers serialize all index mutations with their own lock; slow
/// paths may keep using the original `TimeIndex` on the same directory.
pub(crate) struct IndexForwardWriter {
    /// Private `TimeIndex` view created once; reusing it avoids per-publish
    /// `PathBuf` and directory `Arc` clones. It owns no independent segment
    /// state and closes nothing on drop.
    index: TimeIndex,
}

impl IndexForwardWriter {
    /// Publish one ordered forward index entry.
    ///
    /// Pre-mutation rejections (index-data width, retired directory, ordering
    /// or continuous base validation) fail before any index mutation. Later
    /// failures leave any published filler prefix visible only as logical
    /// holes; a retry resumes from each segment's actual published wrote count.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn publish(
        &mut self,
        previous_committed: Option<i64>,
        entry: IndexEntry,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        validate_index_data(index_data, self.index.index_data_size)?;
        self.publish_prevalidated(previous_committed, entry, index_data, archived_range_sink)
    }

    /// Publish after the caller has validated immutable index-data width.
    pub(crate) fn publish_prevalidated(
        &mut self,
        previous_committed: Option<i64>,
        entry: IndexEntry,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        self.publish_prevalidated_impl(
            previous_committed,
            entry,
            index_data,
            archived_range_sink,
            true,
        )
    }

    /// Publish one prevalidated entry from the serialized Dataset forward
    /// pipeline. Its caller holds the index writer lock and supplies the
    /// captured committed watermark; the shared implementation validates
    /// ordering against it before sparse mode skips the whole-directory
    /// maximum scan. Continuous mode is unchanged.
    pub(crate) fn publish_dataset_forward(
        &mut self,
        previous_committed: Option<i64>,
        entry: IndexEntry,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<()> {
        self.publish_prevalidated_impl(
            previous_committed,
            entry,
            index_data,
            archived_range_sink,
            false,
        )
    }

    fn publish_prevalidated_impl(
        &mut self,
        previous_committed: Option<i64>,
        entry: IndexEntry,
        index_data: Option<&[u8]>,
        archived_range_sink: Option<&mut dyn ArchivedIndexTimestampRangeSink>,
        check_sparse_latest: bool,
    ) -> Result<()> {
        let index = &mut self.index;
        index.index_segments.ensure_not_retired()?;

        if let Some(previous) = previous_committed {
            if entry.timestamp <= previous {
                return Err(TmslError::InvalidData(format!(
                    "forward index publish timestamp {} must be greater than previous committed timestamp {}",
                    entry.timestamp, previous
                )));
            }
        }

        if index.index_continuous {
            match index.index_segments.base_timestamp()? {
                Some(base) => {
                    let capacity = index_segment_capacity_entries(
                        index.segment_size,
                        index.index_header_size,
                        index.entry_stride,
                    )?;
                    continuous_segment_start_for(entry.timestamp, base, capacity)?;
                    if let Some(previous) = previous_committed {
                        continuous_segment_start_for(previous, base, capacity)?;
                    }
                }
                None => {
                    if let Some(previous) = previous_committed {
                        // Reject before the delegate installs `entry.timestamp`
                        // as the base; otherwise this ordering error would
                        // leave partial index state behind.
                        return Err(TmslError::NotFound(format!(
                            "timestamp {} is before continuous index base {}",
                            previous, entry.timestamp
                        )));
                    }
                }
            }
            index.add_sparse_continuous_entry_with_index_data_and_archived_range_sink_validated(
                previous_committed,
                entry.timestamp,
                entry.block_offset,
                entry.in_block_offset,
                index_data,
                archived_range_sink,
            )
        } else {
            if check_sparse_latest {
                if let Some(latest) = index.latest_materialized_timestamp() {
                    if entry.timestamp <= latest {
                        return Err(TmslError::InvalidData(format!(
                            "non-continuous index append timestamp {} must be greater than latest {}",
                            entry.timestamp, latest
                        )));
                    }
                }
            }
            let normalized =
                IndexEntry::new(entry.timestamp, entry.block_offset, entry.in_block_offset);
            index.append_noncontinuous_entry_to_disk_forward_checked(
                &normalized,
                normalized.block_offset,
                index_data,
                archived_range_sink,
            )
        }
    }
}

#[cfg(test)]
impl TimeIndex {
    /// Test-only replica of the previous per-entry cursor count loop, used to
    /// assert the segment-at-a-time path has identical counts.
    pub(crate) fn count_visible_entries_cursor_reference(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: Option<&CompiledIndexFilter>,
    ) -> Result<usize> {
        if start_ts > end_ts {
            return Ok(0);
        }

        let mut count = 0usize;
        let mut cursor = None;
        let mut next_ts = start_ts;
        loop {
            let next = match index_filter {
                Some(filter) => self.next_filtered_query_entry_at_or_after(
                    next_ts,
                    end_ts,
                    cursor.as_ref(),
                    filter,
                )?,
                None => self.next_query_entry_at_or_after(next_ts, end_ts, cursor.as_ref())?,
            };
            let Some((position, entry)) = next else {
                break;
            };
            cursor = Some(position);
            if !entry.is_filler() {
                count += 1;
            }
            next_ts = match entry.timestamp.checked_add(1) {
                Some(next) => next,
                None => break,
            };
        }
        Ok(count)
    }

    /// Reference cursor scan that materializes the visible entries in order.
    /// Used to assert the segment-at-a-time scan has identical sequence and
    /// error ordering.
    pub(crate) fn visible_entries_cursor_reference(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: Option<&CompiledIndexFilter>,
    ) -> Result<Vec<IndexEntry>> {
        if start_ts > end_ts {
            return Ok(Vec::new());
        }

        let mut entries = Vec::new();
        let mut cursor = None;
        let mut next_ts = start_ts;
        loop {
            let next = match index_filter {
                Some(filter) => self.next_filtered_query_entry_at_or_after(
                    next_ts,
                    end_ts,
                    cursor.as_ref(),
                    filter,
                )?,
                None => self.next_query_entry_at_or_after(next_ts, end_ts, cursor.as_ref())?,
            };
            let Some((position, entry)) = next else {
                break;
            };
            cursor = Some(position);
            if !entry.is_filler() {
                entries.push(entry);
            }
            next_ts = match entry.timestamp.checked_add(1) {
                Some(next) => next,
                None => break,
            };
        }
        Ok(entries)
    }

    pub(crate) fn reset_cursor_lookups(&self) {
        self.cursor_lookups.store(0, Ordering::SeqCst);
    }

    pub(crate) fn cursor_lookups(&self) -> usize {
        self.cursor_lookups.load(Ordering::SeqCst)
    }
}

/// Validate cross-segment timestamp layout after strict inspection.
///
/// Continuous segments must start on the dataset base grid
/// (`base_timestamp + ordinal * max_capacity`); non-continuous segments must
/// stay strictly ordered with each segment ending before the next start.
fn validate_loaded_segment_layout(
    metas: &[IndexSegmentMeta],
    segment_size: u64,
    entry_stride: usize,
    index_continuous: bool,
) -> Result<()> {
    if metas.is_empty() {
        return Ok(());
    }
    if index_continuous {
        let capacity =
            segment::capacity_for_file_size(segment_size, INDEX_HEADER_SIZE, entry_stride)? as i128;
        let base = metas[0].start_timestamp as i128;
        for meta in metas {
            let delta = meta.start_timestamp as i128 - base;
            if delta < 0 || delta % capacity != 0 {
                return Err(TmslError::InvalidData(format!(
                    "continuous index segment start {} is not on base {} capacity {} grid",
                    meta.start_timestamp, base, capacity
                )));
            }
        }
    } else {
        for pair in metas.windows(2) {
            if let Some(previous_last) = pair[0].last_timestamp {
                if previous_last >= pair[1].start_timestamp {
                    return Err(TmslError::InvalidData(format!(
                        "non-continuous index segment range ending {} overlaps next segment start {}",
                        previous_last, pair[1].start_timestamp
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bg::{DataSetFlushTarget, SegmentDirtySink, SegmentFlushTarget};
    use crate::dataset::DataSetKey;
    use crate::util::ACTIVITY_START;
    use std::fs;
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct CaptureArchivedRangeSink {
        calls: Vec<Option<(i64, i64)>>,
    }

    impl ArchivedIndexTimestampRangeSink for CaptureArchivedRangeSink {
        fn set_archived_index_timestamp_range(&mut self, range: Option<(i64, i64)>) -> Result<()> {
            self.calls.push(range);
            Ok(())
        }
    }

    fn temp_dir() -> std::path::PathBuf {
        let d = std::env::temp_dir().join("timslite_test_index");
        fs::create_dir_all(&d).unwrap();
        d
    }

    fn fresh_subdir(name: &str) -> std::path::PathBuf {
        let sub = temp_dir().join(name);
        let _ = fs::remove_dir_all(&sub);
        fs::create_dir_all(&sub).unwrap();
        sub
    }

    fn missing_meta(dir: &Path, start_timestamp: i64) -> IndexSegmentMeta {
        IndexSegmentMeta::new(
            dir.join(format!("missing_{}", start_timestamp)),
            start_timestamp,
            4,
            4,
            INDEX_HEADER_SIZE,
            0,
            0,
        )
    }

    #[test]
    fn test_time_index_dirty_sink_enqueues_from_index_write() {
        let sub = fresh_subdir("dirty_sink_index_append");
        let mut idx = TimeIndex::new(&sub, 512, 512, false, 0).unwrap();
        let dataset = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let queue: Arc<Mutex<std::collections::VecDeque<DataSetFlushTarget>>> =
            Arc::new(Mutex::new(std::collections::VecDeque::new()));
        idx.set_dirty_sink(Some(SegmentDirtySink::new(dataset.clone(), queue.clone())));

        idx.add_entry(100, 0, 0).unwrap();
        idx.add_entry(200, 32, 0).unwrap();

        let queue = queue.lock().unwrap();
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].dataset, dataset);
        assert!(matches!(
            queue[0].segment,
            SegmentFlushTarget::Index {
                start_timestamp: 100
            }
        ));
    }

    #[test]
    fn test_reopened_index_segment_retains_dirty_notification() {
        let sub = fresh_subdir("reopen_index_segment_dirty");
        let mut idx = TimeIndex::new(&sub, 208, 208, false, 0).unwrap();
        let dataset = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let queue: Arc<Mutex<std::collections::VecDeque<DataSetFlushTarget>>> =
            Arc::new(Mutex::new(std::collections::VecDeque::new()));
        idx.set_dirty_sink(Some(SegmentDirtySink::new(dataset.clone(), queue.clone())));

        idx.add_entry(100, 0, 0).unwrap();
        idx.sync_all().unwrap();
        queue.lock().unwrap().clear();
        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);
        assert!(queue.lock().unwrap().is_empty());

        // A point lookup lazily reopens the closed segment; reopening a clean
        // segment must not enqueue a flush target.
        assert_eq!(idx.find_entry(100).unwrap().unwrap().timestamp, 100);
        assert_eq!(idx.open_len(), 1);
        assert!(queue.lock().unwrap().is_empty());

        // The reopened segment must still carry the dirty sink so later writes
        // resume dirty notifications.
        idx.update_entry(100, 64, 0).unwrap();
        let queue = queue.lock().unwrap();
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].dataset, dataset);
        assert!(matches!(
            queue[0].segment,
            SegmentFlushTarget::Index {
                start_timestamp: 100
            }
        ));
    }

    #[test]
    fn test_time_index_archived_range_sink_runs_before_new_segment_create() {
        let sub = fresh_subdir("archived_range_sink_before_index_create");
        // 208-byte segment = capacity 5 with 16-byte entries.
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        let mut sink = CaptureArchivedRangeSink::default();

        for ts in 100..105 {
            idx.add_entry_with_archived_range_sink(ts, ts as u64, 0, Some(&mut sink))
                .unwrap();
        }
        assert_eq!(sink.calls, vec![None]);
        assert_eq!(idx.total_len(), 1);

        idx.add_entry_with_archived_range_sink(105, 105, 0, Some(&mut sink))
            .unwrap();

        assert_eq!(sink.calls, vec![None, Some((100, 104))]);
        assert_eq!(idx.total_len(), 2);
    }

    #[test]
    fn test_index_entry_roundtrip() {
        let entry = IndexEntry::new(1234567890, 1024, 42);
        let bytes = entry.to_bytes_for_disk(1000, 16, 0, &[]).unwrap();
        let parsed = IndexEntry::from_bytes_for_disk(&bytes, 1000, 16, 0).unwrap();
        assert_eq!(entry, parsed);
    }

    #[test]
    fn test_index_entry_binary_size() {
        assert_eq!(INDEX_ENTRY_SIZE, 16);
        let entry = IndexEntry::new(42, 1000, u16::MAX - 1);
        assert_eq!(entry.to_bytes_for_disk(1000, 16, 0, &[]).unwrap().len(), 16);
        assert_eq!(
            entry
                .to_bytes_for_disk(1000, 32, 16, &[0; 16])
                .unwrap()
                .len(),
            32
        );
    }

    fn assert_preflight_matches_full_slot(name: &str, preflight: Result<()>, full: Result<()>) {
        match (&preflight, &full) {
            (Ok(()), Ok(())) => {}
            (Err(preflight_err), Err(full_err)) => {
                assert_eq!(preflight_err.to_string(), full_err.to_string(), "{name}")
            }
            _ => panic!("{name}: preflight={preflight:?} full={full:?}"),
        }
    }

    #[test]
    fn test_preflight_parity_with_full_slot_encoding() {
        let base = 10_000u64;
        for index_data_size in [0u32, 3, 16] {
            let cases = [
                ("zero_delta", IndexEntry::new(1, base, 0)),
                ("nonzero_delta", IndexEntry::new(2, base + 500, 1)),
                ("below_base", IndexEntry::new(3, base - 1, 0)),
                (
                    "over_limit",
                    IndexEntry::new(4, base + segment::MAX_REAL_BLOCK_OFFSET_DELTA + 1, 0),
                ),
                ("block_sentinel", IndexEntry::new(5, BLOCK_OFFSET_FILLER, 0)),
                (
                    "units_sentinel",
                    IndexEntry::new(6, base + 1, IN_BLOCK_OFFSET_FILLER),
                ),
                (
                    "filler",
                    IndexEntry::new(7, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER),
                ),
            ];
            for (label, entry) in cases {
                let name = format!("preflight_parity_{index_data_size}_{label}");
                let sub = fresh_subdir(&name);
                let idx = TimeIndex::new(&sub, 4096, 4096, false, index_data_size).unwrap();
                let preflight = idx.preflight_against_base(&entry, base);
                let custom = vec![0u8; index_data_size as usize];
                let full = entry
                    .to_bytes_for_disk(base, idx.entry_stride, index_data_size, &custom)
                    .map(|_| ());
                assert_preflight_matches_full_slot(&name, preflight, full);
            }
        }
    }

    #[test]
    fn test_preflight_stride_mismatch_and_filler_short_circuit() {
        let base = 1_000u64;
        let sub = fresh_subdir("preflight_stride_mismatch");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 3).unwrap();
        assert_eq!(idx.entry_stride, 24);
        idx.entry_stride = 16;

        let entry = IndexEntry::new(10, base + 5, 0);
        let preflight = idx.preflight_against_base(&entry, base);
        let full = entry.to_bytes_for_disk(base, 16, 3, &[0, 0, 0]).map(|_| ());
        assert_preflight_matches_full_slot("stride_mismatch", preflight, full);

        let filler = IndexEntry::new(11, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER);
        assert!(idx.preflight_against_base(&filler, base).is_ok());
    }

    #[test]
    fn test_preflight_does_not_encode_slot_buffer() {
        let sub = fresh_subdir("preflight_no_slot_buffer");
        let idx = TimeIndex::new(&sub, 4096, 4096, false, 3).unwrap();
        let base = 1_000u64;
        let entry = IndexEntry::new(10, base + 128, 2);

        super::test_hooks::reset_slot_buffer_encodings();
        assert!(idx.preflight_against_base(&entry, base).is_ok());
        assert_eq!(super::test_hooks::slot_buffer_encodings(), 0);

        let rejected = IndexEntry::new(11, base - 1, 0);
        super::test_hooks::reset_slot_buffer_encodings();
        assert!(idx.preflight_against_base(&rejected, base).is_err());
        assert_eq!(super::test_hooks::slot_buffer_encodings(), 0);

        super::test_hooks::reset_slot_buffer_encodings();
        let custom = vec![0u8; 3];
        entry
            .to_bytes_for_disk(base, idx.entry_stride, 3, &custom)
            .unwrap();
        assert_eq!(super::test_hooks::slot_buffer_encodings(), 1);
    }

    #[test]
    fn test_continuous_segment_capacity_uses_fixed_index_area_start() {
        let dir = temp_dir();
        let sub = dir.join("continuous_fixed_index_area_start");
        let _ = fs::remove_dir_all(&sub);
        fs::create_dir_all(&sub).unwrap();

        // 288-byte segment = capacity 10 with 16-byte entries.
        let mut idx = TimeIndex::new(&sub, 288, 288, true, 0).unwrap();
        idx.ensure_base_timestamp(1000).unwrap();

        assert_eq!(idx.segment_capacity().unwrap(), 10);
        assert_eq!(idx.segment_start_for(1003).unwrap(), 1000);
        assert_eq!(idx.segment_start_for(1009).unwrap(), 1000);
        assert_eq!(idx.segment_start_for(1010).unwrap(), 1010);
    }

    #[test]
    fn test_index_segment_append_and_query() {
        let dir = temp_dir();
        let sub = dir.join("append_query");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 1000, 4096, 4096, 0, 0).unwrap();

        for i in 0..50 {
            let entry = IndexEntry::new(1000 + i, 128 + i as u64 * 100, (i * 5) as u16);
            seg.append_entry(&entry).unwrap();
        }

        let entries = seg.query_range_cs(1010, 1020, false);
        assert_eq!(entries.len(), 11);
        assert_eq!(entries[0].timestamp, 1010);
        assert_eq!(entries.last().unwrap().timestamp, 1020);
    }

    #[test]
    fn test_time_index_registries_stay_sorted_across_lazy_open() {
        let sub = fresh_subdir("ordered_registry_lazy_open");
        // 208-byte segment = capacity 5 with 16-byte entries.
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        for ts in 100..108 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        idx.sync_all().unwrap();
        assert_eq!(
            idx.open_index_segments()
                .map(|seg| seg.read().unwrap().start_timestamp)
                .collect::<Vec<_>>(),
            vec![100, 105]
        );

        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(
            idx.closed_index_segment_metas()
                .map(|meta| meta.start_timestamp)
                .collect::<Vec<_>>(),
            vec![100, 105]
        );

        idx.get_or_create_segment_by_start(105, 0).unwrap();
        idx.get_or_create_segment_by_start(100, 0).unwrap();
        assert_eq!(
            idx.open_index_segments()
                .map(|seg| seg.read().unwrap().start_timestamp)
                .collect::<Vec<_>>(),
            vec![100, 105]
        );
    }

    #[test]
    fn test_add_entry_writes_index_segment_immediately() {
        let sub = fresh_subdir("add_entry_immediate_segment_write");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();

        idx.add_entry(100, 2048, 7).unwrap();

        assert_eq!(idx.total_len(), 1);
        let segment_path = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.read().unwrap().path.clone(),
            IndexSegmentEntryState::Closed(meta) => meta.path.clone(),
        };
        let reopened = IndexSegment::open(&segment_path, 100, 4096, 0).unwrap();
        let entry = reopened.find_exact(100).unwrap();
        assert_eq!(entry.block_offset, 2048);
        assert_eq!(entry.in_block_offset, 7);
    }

    #[test]
    fn test_sparse_continuous_add_does_not_cleanup_pure_filler_segments() {
        let sub = fresh_subdir("sparse_continuous_add_no_inline_cleanup");
        let mut idx = TimeIndex::new(&sub, 512, 512, true, 0).unwrap();

        idx.ensure_base_timestamp(100).unwrap();
        let capacity = idx.segment_capacity().unwrap() as i64;
        idx.push_filler_range(100 + capacity, 100 + capacity + 1, 0)
            .unwrap();
        assert!(idx.index_segments.contains_key(&(100 + capacity)));

        idx.add_sparse_continuous_entry(None, 100 + capacity * 2, 2048, 7)
            .unwrap();

        assert!(
            idx.index_segments.contains_key(&(100 + capacity)),
            "index writes must not run pure-filler cleanup inline"
        );
    }

    #[test]
    fn test_sparse_continuous_add_flushes_previous_edge_segment() {
        let sub = fresh_subdir("sparse_continuous_add_flushes_previous_edge");
        let mut idx = TimeIndex::new(&sub, 512, 512, true, 0).unwrap();

        idx.add_sparse_continuous_entry(None, 100, 1000, 0).unwrap();
        idx.sync_segment(100).unwrap();
        let capacity = idx.segment_capacity().unwrap() as i64;
        let target_ts = 100 + capacity * 2 + 1;

        idx.add_sparse_continuous_entry(Some(100), target_ts, 2000, 0)
            .unwrap();

        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert!(
                seg.read().unwrap().is_flushed,
                "previous edge segment should be flushed after filler completion"
            ),
            IndexSegmentEntryState::Closed(_) => unreachable!(),
        }

        let target_start = idx.segment_start_for(target_ts).unwrap();
        match idx.index_segments.get(&target_start).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert!(
                !seg.read().unwrap().is_flushed,
                "target segment remains dirty for normal enqueue"
            ),
            IndexSegmentEntryState::Closed(_) => unreachable!(),
        }
    }

    #[test]
    fn test_add_entry_rejects_out_of_order_direct_append() {
        let sub = fresh_subdir("add_entry_rejects_out_of_order");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();

        idx.add_entry(100, 1000, 0).unwrap();
        idx.add_entry(200, 2000, 0).unwrap();

        assert!(idx.add_entry(150, 1500, 0).is_err());
    }

    #[test]
    fn test_noncontinuous_append_reuses_open_available_segment_lookup() {
        let sub = fresh_subdir("noncontinuous_append_reuse_open_segment");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();

        // The open, non-full tail is the append target; preparation for
        // preflight and the append itself must share that one segment lookup.
        idx.reset_cursor_lookups();
        idx.add_entry(101, 1_010, 4).unwrap();
        assert_eq!(
            idx.cursor_lookups(),
            1,
            "open non-full sparse tail must be located once for preflight and append"
        );
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 2);
        assert_eq!(
            idx.find_entry(101).unwrap(),
            Some(IndexEntry::new(101, 1_010, 4))
        );
    }

    #[test]
    fn test_noncontinuous_append_empty_table_skips_tail_lookup() {
        let sub = fresh_subdir("noncontinuous_append_empty_table");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();

        // No tail exists yet, so preflight uses the creation base and the
        // first segment is created without opening an existing segment.
        idx.reset_cursor_lookups();
        idx.add_entry(100, 1_000, 0).unwrap();
        assert_eq!(idx.cursor_lookups(), 0);
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 1);
    }

    #[test]
    fn test_noncontinuous_append_lazy_reopen_uses_one_lookup() {
        let sub = fresh_subdir("noncontinuous_append_lazy_reopen");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(101, 1_010, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);

        idx.reset_cursor_lookups();
        idx.add_entry(102, 1_020, 0).unwrap();
        assert_eq!(
            idx.cursor_lookups(),
            1,
            "lazy reopen of an open non-full sparse tail must happen once"
        );
        assert_eq!(idx.open_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 3);
    }

    #[test]
    fn test_noncontinuous_append_expands_reused_open_segment() {
        let sub = fresh_subdir("noncontinuous_append_expand_reused_segment");
        let max = segment_capacity_size(8);
        let initial = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, max, initial, false, 0).unwrap();
        for ts in 100..104 {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert_eq!(segment_entries_capacity(&idx, 100), 4);
        assert_eq!(segment_wrote_count(&idx, 100), 4);

        // The reused segment is below the forward limit and expands in place
        // inside the normal append retry, without a second segment lookup.
        idx.reset_cursor_lookups();
        idx.add_entry(104, 1_040, 0).unwrap();
        assert_eq!(idx.cursor_lookups(), 1);
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_entries_capacity(&idx, 100), 8);
        assert_eq!(segment_wrote_count(&idx, 100), 5);
    }

    #[test]
    fn test_noncontinuous_append_reserved_boundary_rotates_after_reuse() {
        let sub = fresh_subdir("noncontinuous_append_reserved_boundary");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.set_index_reserved_size(2 * INDEX_ENTRY_SIZE as u64);
        assert_eq!(idx.forward_append_limit(), 6);

        for ts in 100..105 {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        // Last forward slot stays in the reused tail.
        idx.reset_cursor_lookups();
        idx.add_entry(105, 1_050, 0).unwrap();
        assert_eq!(idx.cursor_lookups(), 1);
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 6);

        // The reservation boundary is unchanged: the next append rotates,
        // synchronizes the reserved tail, and creates a new segment.
        idx.reset_cursor_lookups();
        idx.add_entry(106, 1_060, 0).unwrap();
        assert_eq!(idx.total_len(), 2);
        assert_eq!(segment_wrote_count(&idx, 100), 6);
        assert_eq!(segment_entries_capacity(&idx, 100), 8);
        assert_eq!(segment_wrote_count(&idx, 106), 1);
    }

    #[test]
    fn test_noncontinuous_append_preflight_failure_keeps_partial_state() {
        let sub = fresh_subdir("noncontinuous_append_preflight_failure");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();

        // A below-base offset fails preflight before the reused segment is
        // mutated; the error and written state match the old path.
        let err = idx.add_entry(101, 1, 0).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 1);
        assert!(idx.find_entry(101).unwrap().is_none());
    }

    #[test]
    fn test_noncontinuous_append_keeps_global_max_over_divergent_old_segment() {
        let sub = fresh_subdir("noncontinuous_append_divergent_old_max");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(200, 2_000, 0).unwrap();
        idx.index_segments
            .insert(
                100,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new_with_timestamp_range(
                    sub.join("older_key_larger_range"),
                    100,
                    8,
                    2,
                    INDEX_HEADER_SIZE,
                    0,
                    0,
                    Some(100),
                    Some(500),
                )),
            )
            .unwrap();

        // Rejection uses the whole-registry materialized maximum, not the
        // newest segment key, and happens before any tail lookup or append.
        idx.reset_cursor_lookups();
        let err = idx.add_entry(400, 4_000, 0).unwrap_err();
        assert!(
            format!("{err}").contains("must be greater than latest 500"),
            "err: {err}"
        );
        assert_eq!(idx.cursor_lookups(), 0);
        assert_eq!(idx.total_len(), 2);
        assert_eq!(segment_wrote_count(&idx, 200), 1);

        idx.add_entry(600, 6_000, 0).unwrap();
        assert_eq!(idx.latest_materialized_timestamp(), Some(600));
        assert_eq!(idx.total_len(), 2);
        assert_eq!(segment_wrote_count(&idx, 200), 2);
    }

    #[test]
    fn test_continuous_find_entry_uses_computed_closed_segment() {
        let sub = fresh_subdir("continuous_direct_closed_lookup");
        let mut idx = TimeIndex::new(&sub, 200, 200, true, 0).unwrap();
        for ts in 100..108 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let meta = missing_meta(&sub, 50);
        idx.index_segments
            .insert(meta.start_timestamp, IndexSegmentEntryState::Closed(meta))
            .unwrap();

        let entry = idx.find_entry(102).unwrap().unwrap();
        assert_eq!(entry.timestamp, 102);
        assert_eq!(entry.block_offset, 102);
    }

    #[test]
    fn test_noncontinuous_update_delete_skip_unrelated_closed_segment() {
        let sub = fresh_subdir("noncontinuous_candidate_closed_lookup");
        let mut idx = TimeIndex::new(&sub, 200, 200, false, 0).unwrap();
        idx.add_entry(100, 1000, 1).unwrap();
        idx.add_entry(101, 1001, 1).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let meta = missing_meta(&sub, 0);
        idx.index_segments
            .insert(meta.start_timestamp, IndexSegmentEntryState::Closed(meta))
            .unwrap();

        let old = idx.update_entry(101, 9001, 9).unwrap();
        assert_eq!(old.block_offset, 1001);

        let updated = idx.find_entry(101).unwrap().unwrap();
        assert_eq!(updated.block_offset, 9001);
        assert_eq!(updated.in_block_offset, 9);

        let deleted = idx.find_and_delete_entry(101).unwrap();
        assert_eq!(deleted.block_offset, 9001);
        assert!(idx.find_and_delete_entry(101).is_err());
    }

    // Global i64 entry timestamps: a delta beyond u32 range no longer forces a
    // timestamp-range segment split; growth is capacity-driven, not time-range-driven.
    #[test]
    fn test_noncontinuous_global_i64_timestamp_does_not_split_segment() {
        let sub = fresh_subdir("noncontinuous_global_ts_no_split");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();

        idx.add_entry(0, 100, 0).unwrap();
        idx.add_entry(u32::MAX as i64 + 1, 200, 0).unwrap();
        idx.sync_all().unwrap();

        assert_eq!(idx.total_len(), 1);
        assert!(idx.index_segments.contains_key(&0));
        assert_eq!(
            idx.find_entry(u32::MAX as i64 + 1)
                .unwrap()
                .unwrap()
                .block_offset,
            200
        );
    }

    #[test]
    fn test_index_segment_lower_bound() {
        let dir = temp_dir();
        let sub = dir.join("lower_bound");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 0, 0).unwrap();
        for i in 0..10 {
            seg.append_entry(&IndexEntry::new(i * 10, i as u64, 0))
                .unwrap();
        }

        assert_eq!(seg.lower_bound_cs(25, false), 3);
        assert_eq!(seg.lower_bound_cs(20, false), 2);
        assert_eq!(seg.lower_bound_cs(-5, false), 0);
        assert_eq!(seg.lower_bound_cs(100, false), 10);

        // Continuous mode (entries are contiguous from 0): O(1)
        // Continuous: range [0..9], target 25 鈫?out of range 鈫?wrote_count
        assert_eq!(seg.lower_bound_cs(9, true), 9);
        assert_eq!(seg.lower_bound_cs(10, true), 10); // out of range 鈫?wrote_count
        assert_eq!(seg.lower_bound_cs(-5, true), 0);
        assert_eq!(seg.lower_bound_cs(25, true), 10); // out of range 鈫?wrote_count
    }

    #[test]
    fn test_index_segment_direct_lookup() {
        let dir = temp_dir();
        let sub = dir.join("direct_lookup");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        // Create segment starting at ts=100, continuous entries
        let mut seg = IndexSegment::create(&sub, 100, 4096, 4096, 0, 0).unwrap();
        for i in 0..20 {
            seg.append_entry(&IndexEntry::new(100 + i, i as u64, (i * 3) as u16))
                .unwrap();
        }

        // Direct lookup within range
        let entry = seg.direct_lookup(105).unwrap();
        assert_eq!(entry.timestamp, 105);
        assert_eq!(entry.block_offset, 5);

        let entry = seg.direct_lookup(100).unwrap();
        assert_eq!(entry.timestamp, 100);
        assert_eq!(entry.block_offset, 0);

        let entry = seg.direct_lookup(119).unwrap();
        assert_eq!(entry.timestamp, 119);
        assert_eq!(entry.block_offset, 19);

        // Out of range
        assert!(seg.direct_lookup(99).is_none());
        assert!(seg.direct_lookup(120).is_none());
        assert!(seg.direct_lookup(0).is_none());
    }

    #[test]
    fn test_index_segment_find_entry_index_cs() {
        let dir = temp_dir();
        let sub = dir.join("find_entry_index_cs");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 10, 4096, 4096, 0, 0).unwrap();
        for i in 0..10 {
            seg.append_entry(&IndexEntry::new(10 + i, i as u64, 0))
                .unwrap();
        }

        // Non-continuous mode (binary search)
        assert_eq!(seg.find_entry_index_cs(15, false, None), Some(5));
        assert_eq!(seg.find_entry_index_cs(99, false, None), None);

        // Continuous mode (O(1) direct calculation)
        assert_eq!(seg.find_entry_index_cs(10, true, None), Some(0));
        assert_eq!(seg.find_entry_index_cs(15, true, None), Some(5));
        assert_eq!(seg.find_entry_index_cs(19, true, None), Some(9));
        assert_eq!(seg.find_entry_index_cs(9, true, None), None);
        assert_eq!(seg.find_entry_index_cs(20, true, None), None);
    }

    #[test]
    fn test_index_segment_find_exact_cs() {
        let dir = temp_dir();
        let sub = dir.join("find_exact_cs");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 10, 4096, 4096, 0, 0).unwrap();
        for i in 0..10 {
            seg.append_entry(&IndexEntry::new(10 + i, i as u64 * 100, 0))
                .unwrap();
        }

        // Non-continuous
        let e = seg.find_exact_cs(13, false).unwrap();
        assert_eq!(e.block_offset, 300);

        // Continuous
        let e = seg.find_exact_cs(17, true).unwrap();
        assert_eq!(e.block_offset, 700);
        assert!(seg.find_exact_cs(99, true).is_none());
    }

    #[test]
    fn test_index_segment_query_range_cs() {
        let dir = temp_dir();
        let sub = dir.join("query_range_cs");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 10, 4096, 4096, 0, 0).unwrap();
        for i in 0..20 {
            seg.append_entry(&IndexEntry::new(10 + i, i as u64, 0))
                .unwrap();
        }

        // Non-continuous
        let r = seg.query_range_cs(15, 19, false);
        assert_eq!(r.len(), 5);

        // Continuous
        let r = seg.query_range_cs(15, 19, true);
        assert_eq!(r.len(), 5);
        assert_eq!(r[0].timestamp, 15);
        assert_eq!(r[4].timestamp, 19);

        // Edge: start before segment
        let r = seg.query_range_cs(0, 13, true);
        assert_eq!(r.len(), 4); // 10, 11, 12, 13

        // Edge: end after segment (range 25..50, segment has 10..29)
        let r = seg.query_range_cs(25, 50, true);
        assert_eq!(r.len(), 5); // timestamps 25, 26, 27, 28, 29
    }

    #[test]
    fn test_for_each_entry_in_range_streams_sparse_cross_segment() {
        let sub = fresh_subdir("for_each_sparse_cross_segment");
        // 192-byte segment = capacity 4 with 16-byte entries.
        let mut idx = TimeIndex::new(&sub, 192, 192, false, 0).unwrap();
        for ts in 100..108 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        assert_eq!(idx.total_len(), 2);

        let mut seen = Vec::new();
        idx.for_each_entry_in_range(100, 107, |entry| seen.push(entry.timestamp))
            .unwrap();
        assert_eq!(seen, (100..108).collect::<Vec<_>>());

        seen.clear();
        idx.for_each_entry_in_range(101, 103, |entry| seen.push(entry.timestamp))
            .unwrap();
        assert_eq!(seen, vec![101, 102, 103]);

        seen.clear();
        idx.for_each_entry_in_range(108, 200, |entry| seen.push(entry.timestamp))
            .unwrap();
        assert!(seen.is_empty());

        seen.clear();
        idx.for_each_entry_in_range(99, 100, |entry| seen.push(entry.timestamp))
            .unwrap();
        assert_eq!(seen, vec![100]);

        // The collecting query keeps the same per-segment walk.
        assert_eq!(idx.query(102, 106).unwrap().len(), 5);
    }

    #[test]
    fn test_for_each_entry_in_range_streams_continuous_fillers() {
        let sub = fresh_subdir("for_each_continuous_fillers");
        // 192-byte segment = capacity 4 with 16-byte entries.
        let mut idx = TimeIndex::new(&sub, 192, 192, true, 0).unwrap();
        idx.add_entry(100, 100, 0).unwrap();
        idx.add_sparse_continuous_entry(Some(100), 104, 104, 0)
            .unwrap();
        idx.add_sparse_continuous_entry(Some(104), 108, 108, 0)
            .unwrap();
        idx.add_sparse_continuous_entry(Some(108), 109, 109, 0)
            .unwrap();
        assert_eq!(idx.total_len(), 3);

        let mut seen = Vec::new();
        idx.for_each_entry_in_range(100, 109, |entry| {
            seen.push((entry.timestamp, entry.block_offset == BLOCK_OFFSET_FILLER))
        })
        .unwrap();
        assert_eq!(seen.len(), 10);
        assert_eq!(
            seen.iter()
                .filter(|(_, filler)| !*filler)
                .map(|(ts, _)| *ts)
                .collect::<Vec<_>>(),
            vec![100, 104, 108, 109]
        );
        assert_eq!(seen.iter().filter(|(_, filler)| *filler).count(), 6);
    }

    #[test]
    fn test_for_each_entry_in_range_skips_malformed_slot_and_keeps_following() {
        let sub = fresh_subdir("for_each_malformed_slot_continue");
        // stride 24 (index_data_size 1), capacity 4.
        let mut idx = TimeIndex::new(&sub, 128 + 24 * 4, 128 + 24 * 4, false, 1).unwrap();
        for ts in 100..103 {
            idx.add_entry_with_index_data_and_archived_range_sink(
                ts,
                ts as u64,
                0,
                Some(b"i".as_slice()),
                None,
            )
            .unwrap();
        }
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(1)
            }
            _ => panic!("index segment should be open"),
        }

        let mut seen = Vec::new();
        idx.for_each_entry_in_range(100, 102, |entry| seen.push(entry.timestamp))
            .unwrap();
        assert_eq!(
            seen,
            vec![100, 102],
            "malformed slot is skipped, not surfaced as Err"
        );

        // The collecting query shares the same skip.
        let collected = idx.query(100, 102).unwrap();
        assert_eq!(
            collected
                .iter()
                .map(|entry| entry.timestamp)
                .collect::<Vec<_>>(),
            vec![100, 102]
        );
    }

    #[test]
    fn test_index_segment_upper_bound_cs() {
        let dir = temp_dir();
        let sub = dir.join("upper_bound_cs");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 10, 4096, 4096, 0, 0).unwrap();
        for i in 0..10 {
            seg.append_entry(&IndexEntry::new(10 + i, i as u64, 0))
                .unwrap();
        }

        // Non-continuous
        assert_eq!(seg.upper_bound_cs(15, false), 6);
        assert_eq!(seg.upper_bound_cs(9, false), 0);
        assert_eq!(seg.upper_bound_cs(20, false), 10);

        // Continuous
        assert_eq!(seg.upper_bound_cs(15, true), 6); // 10+1-10+6
        assert_eq!(seg.upper_bound_cs(9, true), 0); // before range
        assert_eq!(seg.upper_bound_cs(19, true), 10); // at last entry -> return wrote_count
        assert_eq!(seg.upper_bound_cs(20, true), 10); // after range
    }

    #[test]
    fn test_time_index_add_and_query() {
        let dir = temp_dir();
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut idx = TimeIndex::new(&dir, 4096, 4096, false, 0).unwrap();

        for i in 0..20 {
            idx.add_entry(1000 + i, i as u64 * 200, (i * 3) as u16)
                .unwrap();
        }

        // Query should find all 20 directly from index segments.
        let entries = idx.query(1000, 1019).unwrap();
        assert_eq!(entries.len(), 20);
    }

    #[test]
    fn test_time_index_flush_and_reopen() {
        let dir = temp_dir();
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut idx = TimeIndex::new(&dir, 4096, 4096, false, 0).unwrap();

        for i in 0..100 {
            idx.add_entry(2000 + i, i as u64 * 300, (i * 7) as u16)
                .unwrap();
        }
        idx.sync_all().unwrap();

        // Load fresh
        let mut idx2 = TimeIndex::load_existing(&dir, 4096, 4096, false, 0).unwrap();
        // Query all
        let entries = idx2.query(2000, 2099).unwrap();
        assert_eq!(entries.len(), 100);
    }

    #[test]
    fn test_time_index_sync_keeps_pure_filler_segments() {
        let sub = fresh_subdir("pure_filler_retained");
        let mut idx = TimeIndex::new(&sub, 512, 512, true, 0).unwrap();

        idx.ensure_base_timestamp(1000).unwrap();
        let capacity = idx.segment_capacity().unwrap() as i64;
        let filler_start = 1000 + capacity;
        idx.push_filler_range(filler_start, filler_start + 2, 0)
            .unwrap();
        assert!(idx.index_segments.contains_key(&filler_start));

        idx.sync_all().unwrap();

        assert!(
            idx.index_segments.contains_key(&filler_start),
            "index sync must not remove pure-filler segments"
        );
        let entries = idx.query(filler_start, filler_start + 1).unwrap();
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(IndexEntry::is_filler));
    }

    #[test]
    fn test_latest_materialized_timestamp_scans_all_segments_for_divergent_ranges() {
        let sub = fresh_subdir("latest_materialized_divergent_ranges");
        let idx = TimeIndex::new(&sub, 208, 208, false, 0).unwrap();

        // Low-level reopen/mutation routes can leave an older-key segment with
        // a larger materialized range than the newest-key segment; registry
        // order is therefore not a protected invariant. Model that state with
        // closed metadata (no simultaneous mmaps) and require the full max.
        idx.index_segments
            .insert(
                100,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new_with_timestamp_range(
                    sub.join("older_key_larger_range"),
                    100,
                    8,
                    6,
                    INDEX_HEADER_SIZE,
                    0,
                    0,
                    Some(100),
                    Some(500),
                )),
            )
            .unwrap();
        idx.index_segments
            .insert(
                200,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new_with_timestamp_range(
                    sub.join("newer_key_smaller_range"),
                    200,
                    8,
                    2,
                    INDEX_HEADER_SIZE,
                    0,
                    0,
                    Some(200),
                    Some(201),
                )),
            )
            .unwrap();

        assert_eq!(idx.latest_materialized_timestamp(), Some(500));
    }

    #[test]
    fn test_timestamp_range_snapshot() {
        let sub = fresh_subdir("ts_range_snapshot");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();

        // Empty index has no range
        assert_eq!(idx.timestamp_range_snapshot(), None);

        // Entries are immediately visible through index segments.
        idx.add_entry(100, 1000, 0).unwrap();
        idx.add_entry(150, 1500, 0).unwrap();
        idx.add_entry(200, 2000, 0).unwrap();
        assert_eq!(idx.timestamp_range_snapshot(), Some((100, 200)));

        // Flush to disk and check range across segments
        idx.sync_all().unwrap();
        assert_eq!(idx.timestamp_range_snapshot(), Some((100, 200)));

        // Add more entries after flush
        idx.add_entry(300, 3000, 0).unwrap();
        assert_eq!(idx.timestamp_range_snapshot(), Some((100, 300)));
    }

    #[test]
    fn test_archived_timestamp_range_snapshot() {
        let sub = fresh_subdir("archived_ts_range");
        let mut idx = TimeIndex::new(&sub, 200, 200, true, 0).unwrap();

        // Single segment 鈥?nothing is archived (the only segment is active)
        idx.add_entry(100, 100, 0).unwrap();
        idx.add_entry(101, 101, 0).unwrap();
        idx.sync_all().unwrap();
        assert_eq!(idx.archived_timestamp_range_snapshot(), None);

        // Force second segment by writing beyond first segment capacity
        for ts in 102..107 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        idx.sync_all().unwrap();

        // Now first segment should be archived
        let archived = idx.archived_timestamp_range_snapshot();
        assert!(archived.is_some());
        let (min, max) = archived.unwrap();
        assert!(min <= 101);
        assert!(max >= 100);
    }

    #[test]
    fn test_active_timestamp_range_snapshot() {
        let sub = fresh_subdir("active_ts_range");
        // 288-byte segment = capacity 5 with 32-byte entries.
        let mut idx = TimeIndex::new(&sub, 288, 288, true, 0).unwrap();

        // Nothing active when empty
        assert_eq!(idx.active_timestamp_range_snapshot(), None);

        // Use sequential timestamps for continuous mode.
        idx.add_entry(100, 100, 0).unwrap();
        idx.add_entry(101, 101, 0).unwrap();
        idx.add_entry(102, 102, 0).unwrap();
        assert_eq!(idx.active_timestamp_range_snapshot(), Some((100, 102)));

        // Flush to disk 鈥?active timestamp range should still be correct
        idx.sync_all().unwrap();
        let range = idx.active_timestamp_range_snapshot();
        assert!(range.is_some());
        let (min, max) = range.unwrap();
        assert!(min >= 100);
        assert!(max <= 102);
    }

    #[test]
    fn test_open_len_closed_len() {
        let sub = fresh_subdir("open_closed_len");
        // 288-byte segment = capacity 5 with 32-byte entries.
        let mut idx = TimeIndex::new(&sub, 288, 288, true, 0).unwrap();

        // Start: all segments are open, none closed
        idx.add_entry(100, 100, 0).unwrap();
        idx.add_entry(101, 101, 0).unwrap();
        idx.add_entry(102, 102, 0).unwrap();
        idx.sync_all().unwrap();
        assert_eq!(idx.open_len(), 1);
        assert_eq!(idx.closed_len(), 0);

        // After idle_close_all: all become closed
        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 1);

        // Re-open a segment
        idx.get_or_create_segment_by_start(100, 0).unwrap();
        assert_eq!(idx.open_len(), 1);
        assert_eq!(idx.closed_len(), 0);
    }

    #[test]
    fn test_timestamp_range_snapshot_with_closed_segments() {
        let sub = fresh_subdir("ts_range_closed");
        // 288-byte segment = capacity 5 with 32-byte entries.
        let mut idx = TimeIndex::new(&sub, 288, 288, true, 0).unwrap();

        for ts in 100..108 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        idx.sync_all().unwrap();

        // Verify range before closing
        let range = idx.timestamp_range_snapshot();
        assert_eq!(range, Some((100, 107)));

        // Close all and verify range still works
        idx.idle_close_all().unwrap();
        assert_eq!(idx.timestamp_range_snapshot(), Some((100, 107)));
    }

    #[test]
    fn test_compact_index_roundtrip_for_n_0_3_16() {
        for index_data_size in [0u32, 3, 16] {
            let sub = fresh_subdir(&format!("compact_roundtrip_n{index_data_size}"));
            let mut idx = TimeIndex::new(&sub, 4096, 4096, true, index_data_size).unwrap();
            // Same-block rollover: identical block offset, increasing units.
            idx.add_sparse_continuous_entry(None, 100, 5_000, 0)
                .unwrap();
            idx.add_entry(101, 5_000, 1).unwrap();
            idx.add_entry(102, 5_000, 2).unwrap();
            idx.add_sparse_continuous_entry(Some(102), 105, 7_000, 3)
                .unwrap();
            idx.sync_all().unwrap();
            idx.idle_close_all().unwrap();

            let mut reopened =
                TimeIndex::load_existing(&sub, 4096, 4096, true, index_data_size).unwrap();
            let entries = reopened.query(100, 105).unwrap();
            assert_eq!(entries.len(), 6);
            assert_eq!(entries[0].block_offset, 5_000);
            assert_eq!(entries[0].in_block_offset, 0);
            assert_eq!(entries[1].block_offset, 5_000);
            assert_eq!(entries[1].in_block_offset, 1);
            assert_eq!(entries[2].in_block_offset, 2);
            assert!(entries[3].is_filler());
            assert!(entries[4].is_filler());
            assert_eq!(entries[5].block_offset, 7_000);
            assert_eq!(entries[5].in_block_offset, 3);
        }
    }

    #[test]
    fn test_sparse_filler_segment_uses_triggering_real_block_base() {
        let sub = fresh_subdir("sparse_filler_base");
        // 208 bytes => 5 entries of stride 16.
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 1_000, 0)
            .unwrap();
        idx.add_sparse_continuous_entry(Some(100), 112, 9_000, 4)
            .unwrap();

        match idx.index_segments.get(&110).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                let seg = seg.read().unwrap();
                assert_eq!(seg.base_block_offset, 9_000);
                assert_eq!(seg.wrote_count, 3); // fillers 110,111 + real 112
                assert!(seg.find_exact(110).unwrap().is_filler());
            }
            IndexSegmentEntryState::Closed(meta) => {
                panic!("expected open filler segment, got closed {:?}", meta.path)
            }
        }

        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        match idx.index_segments.get(&110).unwrap() {
            IndexSegmentEntryState::Closed(meta) => assert_eq!(meta.base_block_offset, 9_000),
            IndexSegmentEntryState::Open(_) => panic!("expected closed"),
        }

        let mut reopened = TimeIndex::load_existing(&sub, 208, 208, true, 0).unwrap();
        let entries = reopened.query(110, 112).unwrap();
        assert_eq!(entries.len(), 3);
        assert!(entries[0].is_filler());
        assert!(entries[1].is_filler());
        assert_eq!(entries[2].block_offset, 9_000);
        assert_eq!(entries[2].in_block_offset, 4);
    }

    #[test]
    fn test_continuous_filler_range_empty_gap_is_noop() {
        let sub = fresh_subdir("continuous_filler_range_empty_gap");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();

        // A reversed range publishes nothing and does not initialize the base.
        idx.reset_cursor_lookups();
        idx.push_filler_range(101, 100, 5_000).unwrap();
        assert_eq!(idx.cursor_lookups(), 0);
        assert!(idx.index_segments.is_empty());
        assert_eq!(idx.base_timestamp, None);

        // A single-slot range still publishes exactly one filler.
        idx.push_filler_range(100, 100, 5_000).unwrap();
        assert_eq!(segment_wrote_count(&idx, 100), 1);
        assert!(idx.find_entry(100).unwrap().unwrap().is_filler());
    }

    #[test]
    fn test_continuous_filler_range_reuses_single_segment_location() {
        let size = segment_capacity_size(8);

        // Legacy per-slot fillers relocate the open segment for every slot.
        let old_sub = fresh_subdir("continuous_filler_range_old_work");
        let mut old = TimeIndex::new(&old_sub, size, size, true, 0).unwrap();
        old.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();
        old.reset_cursor_lookups();
        for ts in 101..=106 {
            old.add_filler_entry(ts, 5_000).unwrap();
        }
        assert_eq!(
            old.cursor_lookups(),
            6,
            "legacy per-slot fillers must resolve the open segment once per slot"
        );
        assert_eq!(segment_wrote_count(&old, 100), 7);

        // The single-segment range resolves the segment once for all slots.
        let new_sub = fresh_subdir("continuous_filler_range_new_work");
        let mut new = TimeIndex::new(&new_sub, size, size, true, 0).unwrap();
        new.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();
        new.reset_cursor_lookups();
        new.push_filler_range(101, 106, 5_000).unwrap();
        assert_eq!(
            new.cursor_lookups(),
            1,
            "a single-segment filler range must locate its segment once"
        );
        assert_eq!(segment_wrote_count(&new, 100), 7);

        // Published order and filler sentinels match the legacy loop.
        let old_entries = old.query(100, 106).unwrap();
        let new_entries = new.query(100, 106).unwrap();
        assert_eq!(old_entries, new_entries);
        let timestamps: Vec<i64> = new_entries.iter().map(|entry| entry.timestamp).collect();
        assert_eq!(timestamps, (100..=106).collect::<Vec<_>>());
        assert_eq!(new_entries[0], IndexEntry::new(100, 4_000, 0));
        for ts in 101..=106 {
            assert_eq!(
                new.find_entry(ts).unwrap().unwrap(),
                IndexEntry::new(ts, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER)
            );
        }

        // Creating a filler-only segment also locates it once (zero lookups),
        // and keeps the triggering real entry's block offset as its base.
        let create_old_sub = fresh_subdir("continuous_filler_range_create_old");
        let mut create_old = TimeIndex::new(&create_old_sub, size, size, true, 0).unwrap();
        create_old.ensure_base_timestamp(200).unwrap();
        create_old.reset_cursor_lookups();
        for ts in 200..=204 {
            create_old.add_filler_entry(ts, 6_000).unwrap();
        }
        assert_eq!(create_old.cursor_lookups(), 4);

        let create_new_sub = fresh_subdir("continuous_filler_range_create_new");
        let mut create_new = TimeIndex::new(&create_new_sub, size, size, true, 0).unwrap();
        create_new.ensure_base_timestamp(200).unwrap();
        create_new.reset_cursor_lookups();
        create_new.push_filler_range(200, 204, 6_000).unwrap();
        assert_eq!(create_new.cursor_lookups(), 0);
        assert_eq!(
            create_new.query(200, 204).unwrap(),
            create_old.query(200, 204).unwrap()
        );
        match create_new.index_segments.get(&200).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                assert_eq!(seg.read().unwrap().base_block_offset, 6_000)
            }
            IndexSegmentEntryState::Closed(_) => panic!("expected open filler segment"),
        }
    }

    #[test]
    fn test_continuous_filler_range_across_segment_boundary_falls_back() {
        let sub = fresh_subdir("continuous_filler_range_cross_boundary");
        let size = segment_capacity_size(5);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        // Grid: [100, 104], [105, 109].
        idx.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();

        idx.reset_cursor_lookups();
        idx.push_filler_range(101, 107, 5_000).unwrap();
        assert_eq!(segment_wrote_count(&idx, 100), 5);
        assert_eq!(segment_wrote_count(&idx, 105), 3);
        assert!(
            idx.cursor_lookups() > 1,
            "a boundary-crossing range must keep the legacy per-slot loop"
        );

        let entries = idx.query(101, 107).unwrap();
        let timestamps: Vec<i64> = entries.iter().map(|entry| entry.timestamp).collect();
        assert_eq!(timestamps, vec![101, 102, 103, 104, 105, 106, 107]);
        assert!(entries.iter().all(IndexEntry::is_filler));
    }

    #[test]
    fn test_continuous_filler_range_expands_reused_segment() {
        let sub = fresh_subdir("continuous_filler_range_expand");
        let size = segment_capacity_size(8);
        let initial = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, initial, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();
        assert_eq!(segment_entries_capacity(&idx, 100), 4);

        // The range fills the rest of the grid segment and expands the reused
        // open handle in place.
        idx.reset_cursor_lookups();
        idx.push_filler_range(101, 107, 5_000).unwrap();
        assert_eq!(idx.cursor_lookups(), 1);
        assert_eq!(segment_entries_capacity(&idx, 100), 8);
        assert_eq!(segment_wrote_count(&idx, 100), 8);

        let entries = idx.query(101, 107).unwrap();
        assert_eq!(entries.len(), 7);
        assert!(entries.iter().all(IndexEntry::is_filler));
    }

    #[test]
    fn test_continuous_filler_range_near_i64_max_boundary() {
        let sub = fresh_subdir("continuous_filler_range_i64_max");
        let capacity = 5usize;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        let base = i64::MAX - (capacity as i64 - 1);
        idx.add_sparse_continuous_entry(None, base, 4_000, 0)
            .unwrap();

        idx.reset_cursor_lookups();
        idx.push_filler_range(base + 1, i64::MAX, 5_000).unwrap();
        assert_eq!(idx.cursor_lookups(), 1);
        assert_eq!(segment_wrote_count(&idx, base), capacity);

        let entries = idx.query(base, i64::MAX).unwrap();
        assert_eq!(entries.len(), capacity);
        assert_eq!(entries.first().unwrap().timestamp, base);
        assert_eq!(entries.last().unwrap().timestamp, i64::MAX);
        assert!(entries[1..].iter().all(IndexEntry::is_filler));
    }

    #[test]
    fn test_continuous_filler_range_near_i64_min_boundary() {
        let sub = fresh_subdir("continuous_filler_range_i64_min");
        let capacity = 5usize;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, i64::MIN, 4_000, 0)
            .unwrap();

        idx.reset_cursor_lookups();
        idx.push_filler_range(i64::MIN + 1, i64::MIN + 4, 5_000)
            .unwrap();
        assert_eq!(idx.cursor_lookups(), 1);
        assert_eq!(segment_wrote_count(&idx, i64::MIN), capacity);

        let entries = idx.query(i64::MIN, i64::MIN + 4).unwrap();
        assert_eq!(entries.len(), capacity);
        assert_eq!(entries.first().unwrap().timestamp, i64::MIN);
        assert_eq!(entries.last().unwrap().timestamp, i64::MIN + 4);
        assert!(entries[1..].iter().all(IndexEntry::is_filler));
    }

    #[test]
    fn test_continuous_filler_range_partial_failure_keeps_published_prefix() {
        // Clamp the physical max below the configured grid so a range that is
        // still inside one logical segment runs out mid-way.
        fn seeded(name: &str) -> TimeIndex {
            let size = segment_capacity_size(8);
            let initial = segment_capacity_size(4);
            let mut idx = TimeIndex::new(&fresh_subdir(name), size, initial, true, 0).unwrap();
            idx.add_sparse_continuous_entry(None, 100, 4_000, 0)
                .unwrap();
            let handle = idx.open_index_segment(100).unwrap();
            handle.write().unwrap().max_file_size = segment_capacity_size(4);
            idx
        }

        let mut new = seeded("continuous_filler_partial_new");
        new.reset_cursor_lookups();
        let err = new.push_filler_range(101, 105, 5_000).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert!(
            format!("{err}").contains("full before timestamp 104"),
            "err: {err}"
        );
        assert_eq!(segment_wrote_count(&new, 100), 4);
        let new_entries = new.query(100, 105).unwrap();
        let timestamps: Vec<i64> = new_entries.iter().map(|entry| entry.timestamp).collect();
        assert_eq!(timestamps, vec![100, 101, 102, 103]);
        assert!(new_entries[1..].iter().all(IndexEntry::is_filler));
        assert!(new.find_entry(104).unwrap().is_none());

        // The legacy per-slot loop leaves the same published prefix and error.
        let mut old = seeded("continuous_filler_partial_old");
        old.reset_cursor_lookups();
        let mut old_err = None;
        for ts in 101..=105 {
            if let Err(error) = old.add_filler_entry(ts, 5_000) {
                old_err = Some(error);
                break;
            }
        }
        let old_err = old_err.expect("legacy per-slot fillers must fail at the clamped max");
        assert_eq!(format!("{old_err}"), format!("{err}"));
        assert_eq!(
            segment_wrote_count(&old, 100),
            segment_wrote_count(&new, 100)
        );
        assert_eq!(old.query(100, 105).unwrap(), new_entries);
    }

    #[test]
    fn test_continuous_filler_cross_segment_write_keeps_archive_order() {
        let sub = fresh_subdir("continuous_filler_cross_segment_order");
        let size = segment_capacity_size(5);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();

        // Fill the previous grid tail, then the target prefix, then publish the
        // real entry. The previous edge is archived before the new segment.
        idx.add_sparse_continuous_entry(Some(100), 112, 9_000, 4)
            .unwrap();

        assert_eq!(idx.segment_start_for(112).unwrap(), 110);
        assert_eq!(segment_wrote_count(&idx, 100), 5);
        assert_eq!(segment_wrote_count(&idx, 110), 3);
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert!(seg.read().unwrap().is_flushed),
            IndexSegmentEntryState::Closed(_) => panic!("expected open previous edge"),
        }
        match idx.index_segments.get(&110).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert!(!seg.read().unwrap().is_flushed),
            IndexSegmentEntryState::Closed(_) => panic!("expected open target segment"),
        }
        assert_eq!(idx.index_segments.keys(), vec![100, 110]);

        // The middle grid segment stays a logical hole (no file, no fillers).
        let entries = idx.query(100, 112).unwrap();
        let timestamps: Vec<i64> = entries.iter().map(|entry| entry.timestamp).collect();
        assert_eq!(timestamps, vec![100, 101, 102, 103, 104, 110, 111, 112]);
        assert!(entries[1..7].iter().all(IndexEntry::is_filler));
        assert_eq!(entries[7], IndexEntry::new(112, 9_000, 4));
    }

    #[test]
    fn test_continuous_sparse_add_resumes_partial_same_segment_fillers() {
        let sub = fresh_subdir("continuous_sparse_resume_same_segment");
        let size = segment_capacity_size(8);
        let initial = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, initial, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();
        idx.open_index_segment(100)
            .unwrap()
            .write()
            .unwrap()
            .max_file_size = segment_capacity_size(4);

        let err = idx
            .add_sparse_continuous_entry(Some(100), 105, 5_000, 0)
            .unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert!(
            format!("{err}").contains("full before timestamp 104"),
            "err: {err}"
        );
        assert_eq!(segment_wrote_count(&idx, 100), 4);
        assert!(idx.find_entry(104).unwrap().is_none());

        idx.open_index_segment(100)
            .unwrap()
            .write()
            .unwrap()
            .max_file_size = size;
        idx.add_sparse_continuous_entry(Some(100), 105, 5_000, 0)
            .unwrap();

        assert_eq!(segment_wrote_count(&idx, 100), 6);
        for ts in 101..=104 {
            assert!(idx.find_entry(ts).unwrap().unwrap().is_filler());
        }
        assert_eq!(
            idx.find_entry(105).unwrap().unwrap(),
            IndexEntry::new(105, 5_000, 0)
        );
    }

    #[test]
    fn test_continuous_sparse_add_resumes_partial_cross_segment_fillers() {
        let sub = fresh_subdir("continuous_sparse_resume_cross_segment");
        let size = segment_capacity_size(5);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();
        // Simulate an interrupted earlier crossing: the predecessor has a
        // partial filler tail and the target has a partial filler head while
        // the fully absent middle segment stays a logical hole.
        idx.add_filler_entry(101, 4_500).unwrap();
        idx.add_filler_entry(102, 4_500).unwrap();
        idx.add_filler_entry(110, 9_000).unwrap();
        assert_eq!(segment_wrote_count(&idx, 100), 3);
        assert_eq!(segment_wrote_count(&idx, 110), 1);

        idx.add_sparse_continuous_entry(Some(100), 112, 9_000, 4)
            .unwrap();

        assert_eq!(idx.index_segments.keys(), vec![100, 110]);
        assert_eq!(segment_wrote_count(&idx, 100), 5);
        assert_eq!(segment_wrote_count(&idx, 110), 3);
        for ts in 101..=104 {
            assert!(idx.find_entry(ts).unwrap().unwrap().is_filler());
        }
        assert!(idx.find_entry(110).unwrap().unwrap().is_filler());
        assert!(idx.find_entry(111).unwrap().unwrap().is_filler());
        assert_eq!(
            idx.find_entry(112).unwrap().unwrap(),
            IndexEntry::new(112, 9_000, 4)
        );
    }

    #[test]
    fn test_continuous_sparse_add_completes_nearest_existing_predecessor_tail() {
        let sub = fresh_subdir("continuous_sparse_nearest_predecessor");
        let size = segment_capacity_size(5);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 1_000, 0)
            .unwrap();
        // A failed forward attempt toward 112 already completed the committed
        // predecessor tail and materialized a partial segment at 110.
        for ts in [101, 102, 103, 104, 110] {
            idx.add_filler_entry(ts, 2_000).unwrap();
        }
        assert_eq!(segment_wrote_count(&idx, 100), 5);
        assert_eq!(segment_wrote_count(&idx, 110), 1);
        assert!(!idx.index_segments.contains_key(&105));
        assert!(!idx.index_segments.contains_key(&115));

        idx.add_sparse_continuous_entry(Some(100), 120, 3_000, 0)
            .unwrap();

        assert_eq!(idx.index_segments.keys(), vec![100, 110, 120]);
        assert!(!idx.index_segments.contains_key(&105));
        assert!(!idx.index_segments.contains_key(&115));
        assert_eq!(segment_wrote_count(&idx, 110), 5);
        for ts in 110..=114 {
            assert!(idx.find_entry(ts).unwrap().unwrap().is_filler());
        }
        assert_eq!(
            idx.find_entry(120).unwrap().unwrap(),
            IndexEntry::new(120, 3_000, 0)
        );
    }

    #[test]
    fn test_continuous_sparse_add_replaces_filler_target_but_never_real_slot() {
        let sub = fresh_subdir("continuous_sparse_replace_filler_target");
        let size = index_data_segment_capacity_size(8, 2);
        let mut idx = TimeIndex::new(&sub, size, size, true, 2).unwrap();
        idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            None,
            100,
            1_000,
            0,
            Some(&[1, 2]),
            None,
        )
        .unwrap();
        // Simulate an interrupted forward write at 106 that materialized
        // fillers 101..=105 before failing to publish the real record.
        idx.push_filler_range(101, 105, 2_000).unwrap();
        assert_eq!(segment_wrote_count(&idx, 100), 6);
        assert!(idx.find_entry(105).unwrap().unwrap().is_filler());

        let err = idx
            .add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                Some(100),
                105,
                9_000,
                3,
                Some(&[7]),
                None,
            )
            .unwrap_err();
        assert!(format!("{err}").contains("index data length"), "err: {err}");
        let err = idx
            .add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                Some(100),
                105,
                500,
                3,
                Some(&[7, 8]),
                None,
            )
            .unwrap_err();
        assert!(
            format!("{err}").contains("below segment base"),
            "err: {err}"
        );
        let (entry, custom) = idx.find_entry_with_index_data(105).unwrap().unwrap();
        assert!(entry.is_filler());
        assert_eq!(custom, vec![0, 0]);

        idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            Some(100),
            105,
            9_000,
            3,
            Some(&[7, 8]),
            None,
        )
        .unwrap();
        assert_eq!(segment_wrote_count(&idx, 100), 6);
        let (entry, custom) = idx.find_entry_with_index_data(105).unwrap().unwrap();
        assert_eq!(entry, IndexEntry::new(105, 9_000, 3));
        assert_eq!(custom, vec![7, 8]);
        let (filler, custom) = idx.find_entry_with_index_data(104).unwrap().unwrap();
        assert!(filler.is_filler());
        assert_eq!(custom, vec![0, 0]);

        // A target slot that already holds a real entry must never be replaced.
        let err = idx
            .add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                Some(100),
                105,
                9_500,
                4,
                Some(&[5, 6]),
                None,
            )
            .unwrap_err();
        assert!(
            format!("{err}").contains("expected entry_index 5"),
            "err: {err}"
        );
        let (entry, custom) = idx.find_entry_with_index_data(105).unwrap().unwrap();
        assert_eq!(entry, IndexEntry::new(105, 9_000, 3));
        assert_eq!(custom, vec![7, 8]);
    }

    #[test]
    fn test_historical_overwrite_out_of_range_preserves_old_entry() {
        let sub = fresh_subdir("historical_overwrite_range");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(200, 2_000, 1).unwrap();
        let before = idx.find_entry(200).unwrap().unwrap();

        // 500 is below the segment's immutable base block offset.
        assert!(idx.update_entry(200, 500, 9).is_err());
        assert_eq!(idx.find_entry(200).unwrap().unwrap(), before);
        assert_eq!(idx.total_len(), 1);

        // Excessive delta is also rejected without touching the slot.
        assert!(idx
            .update_entry(
                200,
                1_000 + crate::index::segment::MAX_REAL_BLOCK_OFFSET_DELTA + 1,
                9
            )
            .is_err());
        assert_eq!(idx.find_entry(200).unwrap().unwrap(), before);
    }

    #[test]
    fn test_load_existing_rejects_discovered_corrupt_segment() {
        let sub = fresh_subdir("strict_load_corrupt");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 3).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        let path = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => meta.path.clone(),
            IndexSegmentEntryState::Open(seg) => seg.read().unwrap().path.clone(),
        };
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            // stride 24 (N=3): padding begins at 128 + 16 + 3.
            file.seek(SeekFrom::Start(128 + 16 + 3)).unwrap();
            file.write_all(&[1]).unwrap();
            file.sync_all().unwrap();
        }
        let err = TimeIndex::load_existing(&sub, 4096, 4096, false, 3)
            .err()
            .expect("corrupt discovered segment must fail load");
        assert!(format!("{err}").contains("padding"), "err: {err}");
        // Sizing metadata mismatch is also rejected.
        assert!(TimeIndex::load_existing(&sub, 4096, 4096, false, 0).is_err());
    }

    #[test]
    fn test_continuous_segment_start_for_i64_extremes() {
        let sub = fresh_subdir("continuous_i64_extremes");
        // segment_size 512 -> capacity = (512 - 128) / 32 = 12 entries.
        let mut idx = TimeIndex::new(&sub, 512, 512, true, 0).unwrap();
        idx.add_filler_entry(i64::MIN, 0).unwrap();

        // MAX - MIN exceeds i64 range: boundary math must not overflow/panic.
        let start = idx.segment_start_for(i64::MAX).unwrap();
        let cap = ((512 - INDEX_HEADER_SIZE) / INDEX_ENTRY_SIZE as u64) as i128;
        let diff = i64::MAX as i128 - i64::MIN as i128;
        assert_eq!(start as i128, i64::MIN as i128 + (diff / cap) * cap);
        let entry_index = idx.entry_index_for(i64::MAX).unwrap();
        assert!((entry_index as i128) < cap);
        assert_eq!(start as i128 + entry_index as i128, i64::MAX as i128);
    }

    #[test]
    fn test_load_existing_validates_continuous_grid_at_i64_extremes() {
        for (name, start) in [("grid_min", i64::MIN), ("grid_max", i64::MAX - 2)] {
            let sub = fresh_subdir(name);
            // 208 bytes => 5 entries of stride 16.
            let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
            idx.add_entry(start, 1_000, 0).unwrap();
            idx.add_entry(start + 1, 1_016, 0).unwrap();
            idx.sync_all().unwrap();
            idx.idle_close_all().unwrap();

            let loaded = TimeIndex::load_existing(&sub, 208, 208, true, 0).unwrap();
            assert!(loaded.index_segments.contains_key(&start));
        }
    }

    #[test]
    fn test_load_existing_rejects_off_grid_continuous_segment_start() {
        let sub = fresh_subdir("off_grid_start");
        // 208 bytes => 5 entry capacity; valid segment starts are 0 and 5.
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        for ts in 0..10 {
            idx.add_entry(ts, 1_000 + ts as u64 * 16, 0).unwrap();
        }
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        // A self-consistent segment whose start (7) is not on the 0/5 grid.
        let mut off_grid = IndexSegment::create(&sub, 7, 208, 208, 9_000, 0).unwrap();
        off_grid
            .append_entry(&IndexEntry::new(7, 9_000, 0))
            .unwrap();
        off_grid.sync().unwrap();
        drop(off_grid);

        let err = TimeIndex::load_existing(&sub, 208, 208, true, 0)
            .err()
            .expect("off-grid continuous segment start must fail load");
        assert!(format!("{err}").contains("grid"), "err: {err}");
    }

    #[test]
    fn test_load_existing_rejects_overlapping_noncontinuous_segments() {
        let sub = fresh_subdir("overlap_noncontinuous");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(200, 1_016, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        // Segment starting at 150 overlaps the [100, 200] range already loaded.
        let mut overlapping = IndexSegment::create(&sub, 150, 4096, 4096, 5_000, 0).unwrap();
        overlapping
            .append_entry(&IndexEntry::new(150, 5_000, 0))
            .unwrap();
        overlapping.sync().unwrap();
        drop(overlapping);

        let err = TimeIndex::load_existing(&sub, 4096, 4096, false, 0)
            .err()
            .expect("overlapping non-continuous segments must fail load");
        assert!(format!("{err}").contains("overlaps"), "err: {err}");
    }

    // ─── Phase 50 sparse backfill ───────────────────────────────────────

    fn segment_capacity_size(capacity: usize) -> u64 {
        INDEX_HEADER_SIZE + capacity as u64 * INDEX_ENTRY_SIZE as u64
    }

    fn segment_path(idx: &TimeIndex, start_timestamp: i64) -> std::path::PathBuf {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.read().unwrap().path.clone(),
            IndexSegmentEntryState::Closed(meta) => meta.path.clone(),
        }
    }

    fn segment_wrote_count(idx: &TimeIndex, start_timestamp: i64) -> usize {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.read().unwrap().wrote_count,
            IndexSegmentEntryState::Closed(meta) => meta.wrote_count,
        }
    }

    fn segment_entries_capacity(idx: &TimeIndex, start_timestamp: i64) -> usize {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.read().unwrap().entries_capacity,
            IndexSegmentEntryState::Closed(meta) => meta.entries_capacity,
        }
    }

    fn visible_timestamps(idx: &mut TimeIndex, start: i64, end: i64) -> Vec<i64> {
        idx.query(start, end)
            .unwrap()
            .into_iter()
            .filter(|entry| !entry.is_filler())
            .map(|entry| entry.timestamp)
            .collect()
    }

    #[test]
    fn test_sparse_upsert_inserts_missing_middle_entry() {
        let sub = fresh_subdir("sparse_upsert_middle");
        let size = segment_capacity_size(6);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for (ts, off) in [(100, 1_000), (110, 1_100), (120, 1_200)] {
            idx.add_entry(ts, off, 0).unwrap();
        }

        assert_eq!(idx.upsert_sparse_entry(105, 1_050, 3, None).unwrap(), None);
        assert_eq!(
            visible_timestamps(&mut idx, 100, 120),
            vec![100, 105, 110, 120]
        );
        assert_eq!(segment_wrote_count(&idx, 100), 4);
    }

    #[test]
    fn test_sparse_upsert_overwrites_existing_and_returns_old_entry() {
        let sub = fresh_subdir("sparse_upsert_existing");
        let size = segment_capacity_size(6);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(200, 2_000, 0).unwrap();

        let old = idx
            .upsert_sparse_entry(100, 1_500, 4, None)
            .unwrap()
            .unwrap();
        assert_eq!(old.block_offset, 1_000);
        let current = idx.find_entry(100).unwrap().unwrap();
        assert_eq!(current.block_offset, 1_500);
        assert_eq!(current.in_block_offset, 4);
    }

    #[test]
    fn test_sparse_upsert_existing_reuses_one_segment_borrow() {
        let sub = fresh_subdir("sparse_upsert_single_borrow");
        let size = index_data_segment_capacity_size(6, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        idx.add_entry_with_index_data_and_archived_range_sink(
            100,
            1_000,
            0,
            Some(&[1, 2, 3]),
            None,
        )
        .unwrap();
        idx.add_entry_with_index_data_and_archived_range_sink(
            200,
            2_000,
            0,
            Some(&[4, 5, 6]),
            None,
        )
        .unwrap();

        // An exact overwrite opens the candidate segment once for both the
        // lookup and the write.
        idx.reset_cursor_lookups();
        let old = idx
            .upsert_sparse_entry_with_index_data(100, 1_500, 4, Some(&[7, 8, 9]), None)
            .unwrap()
            .unwrap();
        assert_eq!(old, IndexEntry::new(100, 1_000, 0));
        assert_eq!(
            idx.cursor_lookups(),
            1,
            "existing sparse overwrite must not open the segment twice"
        );
        let (current, custom) = idx.find_entry_with_index_data(100).unwrap().unwrap();
        assert_eq!(current, IndexEntry::new(100, 1_500, 4));
        assert_eq!(custom, vec![7, 8, 9]);

        // A repeated identical timestamp with default custom bytes is a no-op
        // and still uses a single segment borrow.
        idx.reset_cursor_lookups();
        let old = idx
            .upsert_sparse_entry_with_index_data(100, 1_500, 4, None, None)
            .unwrap()
            .unwrap();
        assert_eq!(old, IndexEntry::new(100, 1_500, 4));
        assert_eq!(idx.cursor_lookups(), 1);
        assert_eq!(
            idx.find_entry_with_index_data(100).unwrap().unwrap().1,
            vec![7, 8, 9]
        );
    }

    #[test]
    fn test_sparse_forward_upsert_scans_global_max_once() {
        let sub = fresh_subdir("sparse_upsert_forward_max_once");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(200, 2_000, 0).unwrap();
        idx.index_segments
            .insert(
                100,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new_with_timestamp_range(
                    sub.join("older_key_larger_range"),
                    100,
                    8,
                    2,
                    INDEX_HEADER_SIZE,
                    0,
                    0,
                    Some(100),
                    Some(500),
                )),
            )
            .unwrap();

        // The forward branch still uses the whole-registry maximum, but the
        // value it already scanned must be reused instead of scanning twice.
        super::test_hooks::reset_latest_max_scans();
        assert_eq!(idx.upsert_sparse_entry(600, 6_000, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            1,
            "forward sparse upsert must reuse the global maximum it already scanned"
        );
        assert_eq!(idx.latest_materialized_timestamp(), Some(600));
        assert_eq!(idx.total_len(), 2);
        assert_eq!(segment_wrote_count(&idx, 200), 2);
    }

    #[test]
    fn test_sparse_upsert_candidate_open_failure_skips_max_scan() {
        let sub = fresh_subdir("sparse_upsert_candidate_open_failure");
        let size = segment_capacity_size(6);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        idx.index_segments
            .insert(
                100,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new_with_timestamp_range(
                    sub.join("missing_candidate_segment"),
                    100,
                    6,
                    1,
                    INDEX_HEADER_SIZE,
                    0,
                    0,
                    Some(100),
                    Some(100),
                )),
            )
            .unwrap();

        // Candidate open failure keeps the original order: it surfaces before
        // any global maximum scan or forward append attempt.
        super::test_hooks::reset_latest_max_scans();
        let err = idx.upsert_sparse_entry(105, 1_050, 0, None).unwrap_err();
        assert!(matches!(err, TmslError::Io(_)), "err: {err}");
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            0,
            "candidate open failure must surface before any global maximum scan"
        );
        assert_eq!(idx.total_len(), 1);
    }

    #[test]
    fn test_sparse_upsert_reopened_candidate_uses_actual_global_max() {
        let sub = fresh_subdir("sparse_upsert_reopened_range");
        let size = segment_capacity_size(6);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(150, 1_500, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        // Closed metadata understates the real last timestamp (120 vs 150). The
        // reopened candidate must expose its actual tail so 140 stays an
        // in-segment insert instead of being appended behind 150.
        let meta = match idx.index_segments.remove(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => meta,
            _ => panic!("expected closed segment"),
        };
        idx.index_segments
            .insert(
                100,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new_with_timestamp_range(
                    meta.path,
                    meta.start_timestamp,
                    meta.entries_capacity,
                    meta.wrote_count,
                    meta.header_size,
                    meta.base_block_offset,
                    meta.index_data_size,
                    Some(100),
                    Some(120),
                )),
            )
            .unwrap();

        super::test_hooks::reset_latest_max_scans();
        assert_eq!(idx.upsert_sparse_entry(140, 1_400, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            0,
            "reopened candidate actual tail 150 proves 140 is historical"
        );
        assert_eq!(visible_timestamps(&mut idx, 100, 150), vec![100, 140, 150]);
    }

    #[test]
    fn test_sparse_upsert_multisegment_interior_insert_skips_global_max_scan() {
        let sub = fresh_subdir("sparse_upsert_multisegment_interior");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 150, 200, 250] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert_eq!(idx.total_len(), 2);

        super::test_hooks::reset_latest_max_scans();
        super::test_hooks::reset_latest_max_snapshots();
        assert_eq!(idx.upsert_sparse_entry(140, 1_400, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            0,
            "candidate tail 150 > 140 proves historical insertion without a global scan"
        );
        assert_eq!(super::test_hooks::latest_max_snapshots(), 0);
        assert_eq!(
            visible_timestamps(&mut idx, 100, 250),
            vec![100, 140, 150, 200, 250]
        );
    }

    #[test]
    fn test_sparse_upsert_gap_between_segments_uses_materialized_successor() {
        let sub = fresh_subdir("sparse_upsert_gap_successor");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 150, 200, 250] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert_eq!(idx.total_len(), 2);

        super::test_hooks::reset_latest_max_scans();
        super::test_hooks::reset_latest_max_snapshots();
        assert_eq!(idx.upsert_sparse_entry(180, 1_800, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            0,
            "materialized successor range 200..250 proves 180 is historical"
        );
        assert_eq!(super::test_hooks::latest_max_snapshots(), 0);
        assert_eq!(
            visible_timestamps(&mut idx, 100, 250),
            vec![100, 150, 180, 200, 250]
        );
    }

    #[test]
    fn test_sparse_upsert_closed_materialized_successor_proves_history() {
        let sub = fresh_subdir("sparse_upsert_closed_successor");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 150, 200, 250] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        assert_eq!(idx.total_len(), 2);

        super::test_hooks::reset_latest_max_scans();
        super::test_hooks::reset_latest_max_snapshots();
        assert_eq!(idx.upsert_sparse_entry(180, 1_800, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            0,
            "closed materialized successor metadata range proves historical insertion"
        );
        assert_eq!(super::test_hooks::latest_max_snapshots(), 0);
        assert_eq!(
            visible_timestamps(&mut idx, 100, 250),
            vec![100, 150, 180, 200, 250]
        );
    }

    #[test]
    fn test_sparse_upsert_candidate_tail_smaller_falls_back_to_global_max_scan() {
        let sub = fresh_subdir("sparse_upsert_candidate_tail_fallback");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 150, 300, 350] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        // Empty successor right after the gap cannot prove history even though
        // its key is larger than 180; the later segment still holds the maximum.
        idx.index_segments
            .insert(
                200,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new(
                    sub.join("empty_successor_200"),
                    200,
                    2,
                    0,
                    INDEX_HEADER_SIZE,
                    0,
                    0,
                )),
            )
            .unwrap();
        assert_eq!(idx.total_len(), 3);

        super::test_hooks::reset_latest_max_scans();
        assert_eq!(idx.upsert_sparse_entry(180, 1_800, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            1,
            "empty successor cannot prove historical insertion; global max must be scanned"
        );
        assert_eq!(visible_timestamps(&mut idx, 100, 180), vec![100, 150, 180]);
        assert_eq!(idx.find_entry(300).unwrap().unwrap().timestamp, 300);
        assert_eq!(idx.find_entry(350).unwrap().unwrap().timestamp, 350);
    }

    #[test]
    fn test_sparse_upsert_unproven_closed_successor_falls_back_to_global_max_scan() {
        let sub = fresh_subdir("sparse_upsert_unproven_closed_successor");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 150, 300, 350] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        // Materialized count without validated timestamp bounds is ambiguous.
        idx.index_segments
            .insert(
                200,
                IndexSegmentEntryState::Closed(IndexSegmentMeta::new(
                    sub.join("unproven_successor_200"),
                    200,
                    2,
                    2,
                    INDEX_HEADER_SIZE,
                    0,
                    0,
                )),
            )
            .unwrap();

        super::test_hooks::reset_latest_max_scans();
        assert_eq!(idx.upsert_sparse_entry(180, 1_800, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            1,
            "closed successor without validated range bounds must fall back to global max"
        );
        assert_eq!(visible_timestamps(&mut idx, 100, 180), vec![100, 150, 180]);
        assert_eq!(idx.find_entry(300).unwrap().unwrap().timestamp, 300);
    }

    #[test]
    fn test_sparse_upsert_archived_range_refresh_count_boundary_and_interior() {
        let sub = fresh_subdir("sparse_upsert_archived_refresh_count");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 110, 200, 210] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert_eq!(idx.total_len(), 2);

        let mut sink = CaptureArchivedRangeSink::default();
        super::test_hooks::reset_latest_max_scans();
        super::test_hooks::reset_archived_range_refreshes();
        assert_eq!(
            idx.upsert_sparse_entry(150, 1_500, 0, Some(&mut sink))
                .unwrap(),
            None
        );
        assert_eq!(super::test_hooks::latest_max_scans(), 0);
        assert_eq!(
            super::test_hooks::archived_range_refreshes(),
            1,
            "boundary insert into the non-active segment must refresh archived range once"
        );
        assert_eq!(sink.calls, vec![Some((100, 150))]);

        super::test_hooks::reset_latest_max_scans();
        super::test_hooks::reset_archived_range_refreshes();
        assert_eq!(
            idx.upsert_sparse_entry(105, 1_050, 0, Some(&mut sink))
                .unwrap(),
            None
        );
        assert_eq!(super::test_hooks::latest_max_scans(), 0);
        assert_eq!(
            super::test_hooks::archived_range_refreshes(),
            0,
            "interior insert into the non-active segment must not refresh archived range"
        );
        assert_eq!(sink.calls, vec![Some((100, 150))]);
        assert_eq!(
            visible_timestamps(&mut idx, 100, 210),
            vec![100, 105, 110, 150, 200, 210]
        );
    }

    #[test]
    fn test_sparse_insert_writes_slots_without_full_slot_encoding() {
        let sub = fresh_subdir("sparse_insert_no_slot_buffer");
        let size = index_data_segment_capacity_size(8, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        for ts in [100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        super::test_hooks::reset_slot_buffer_encodings();
        assert_eq!(
            idx.upsert_sparse_entry_with_index_data(150, 1_050, 2, None, None)
                .unwrap(),
            None
        );
        assert_eq!(
            super::test_hooks::slot_buffer_encodings(),
            0,
            "implicit zero extension must not encode a temporary full slot"
        );
        assert_eq!(
            idx.find_entry_with_index_data(150).unwrap().unwrap().1,
            vec![0, 0, 0]
        );

        super::test_hooks::reset_slot_buffer_encodings();
        assert_eq!(
            idx.upsert_sparse_entry_with_index_data(250, 1_250, 1, Some(&[21, 22, 23]), None)
                .unwrap(),
            None
        );
        assert_eq!(
            super::test_hooks::slot_buffer_encodings(),
            0,
            "explicit extension must borrow caller bytes instead of a full slot"
        );
        assert_eq!(
            idx.find_entry_with_index_data(250).unwrap().unwrap().1,
            vec![21, 22, 23]
        );

        // Prelude creation keeps the existing create/sync flow but appends the
        // entry directly.
        super::test_hooks::reset_slot_buffer_encodings();
        assert_eq!(
            idx.upsert_sparse_entry_with_index_data(90, 900, 0, Some(&[7, 8, 9]), None)
                .unwrap(),
            None
        );
        assert_eq!(super::test_hooks::slot_buffer_encodings(), 0);
        assert_eq!(
            idx.find_entry_with_index_data(90).unwrap().unwrap().1,
            vec![7, 8, 9]
        );
        assert!(segment_path(&idx, 90).exists());
    }

    #[test]
    fn test_sparse_insert_growth_path_does_not_encode_full_slot() {
        let sub = fresh_subdir("sparse_insert_growth_no_slot_buffer");
        let size = index_data_segment_capacity_size(4, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        super::test_hooks::reset_slot_buffer_encodings();
        assert_eq!(idx.upsert_sparse_entry(150, 1_050, 2, None).unwrap(), None);
        assert_eq!(super::test_hooks::slot_buffer_encodings(), 0);
        assert_eq!(segment_entries_capacity(&idx, 100), 20);
        assert_eq!(
            visible_timestamps(&mut idx, 100, 400),
            vec![100, 150, 200, 300, 400]
        );
    }

    #[test]
    fn test_sparse_insert_validation_failure_keeps_file_slots_and_count() {
        let sub = fresh_subdir("sparse_insert_failure_state");
        let size = index_data_segment_capacity_size(8, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        for ts in [100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        let path = segment_path(&idx, 100);
        let before = fs::read(&path).unwrap();
        let before_count = segment_wrote_count(&idx, 100);
        let before_timestamps = visible_timestamps(&mut idx, 100, 300);

        let err = idx
            .upsert_sparse_entry_with_index_data(150, 999, 2, Some(&[7, 8, 9]), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("below segment base"),
            "err: {err}"
        );
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(segment_wrote_count(&idx, 100), before_count);
        assert_eq!(visible_timestamps(&mut idx, 100, 300), before_timestamps);
        assert!(idx.find_entry(150).unwrap().is_none());

        let err = idx
            .upsert_sparse_entry_with_index_data(150, 1_050, 2, Some(&[1, 2]), None)
            .unwrap_err();
        assert!(format!("{err}").contains("index data length"), "err: {err}");
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(segment_wrote_count(&idx, 100), before_count);
        assert_eq!(visible_timestamps(&mut idx, 100, 300), before_timestamps);
    }

    #[test]
    fn test_sparse_backfill_grows_full_segment_in_place() {
        let sub = fresh_subdir("sparse_backfill_growth");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        // Zero reserve: growth increment is max(16, 0) = 16 slots.
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        let path = segment_path(&idx, 100);
        assert_eq!(fs::metadata(&path).unwrap().len(), size);

        assert_eq!(idx.upsert_sparse_entry(101, 1_010, 2, None).unwrap(), None);

        // Same segment key, no split, exact +16 slot growth.
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 5);
        assert_eq!(segment_entries_capacity(&idx, 100), 20);
        assert_eq!(
            fs::metadata(&path).unwrap().len(),
            segment_capacity_size(20)
        );
        assert_eq!(
            visible_timestamps(&mut idx, 100, 400),
            vec![100, 101, 200, 300, 400]
        );

        // Fill to the grown capacity; the next insert grows exactly once more.
        for ts in 102..=116 {
            assert_eq!(
                idx.upsert_sparse_entry(ts, ts as u64 * 10, 2, None)
                    .unwrap(),
                None
            );
        }
        assert_eq!(segment_wrote_count(&idx, 100), 20);
        assert_eq!(segment_entries_capacity(&idx, 100), 20);
        assert_eq!(idx.upsert_sparse_entry(117, 1_170, 2, None).unwrap(), None);
        assert_eq!(segment_entries_capacity(&idx, 100), 36);
        assert_eq!(
            fs::metadata(&path).unwrap().len(),
            segment_capacity_size(36)
        );

        for ts in 118..=132 {
            assert_eq!(
                idx.upsert_sparse_entry(ts, ts as u64 * 10, 2, None)
                    .unwrap(),
                None
            );
        }
        assert_eq!(segment_wrote_count(&idx, 100), 36);
        assert_eq!(idx.upsert_sparse_entry(133, 1_330, 2, None).unwrap(), None);
        assert_eq!(segment_entries_capacity(&idx, 100), 52);
        assert_eq!(
            fs::metadata(&path).unwrap().len(),
            segment_capacity_size(52)
        );

        // Reopen accepts the aligned physical overflow and keeps the physical capacity.
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let reopened = TimeIndex::load_existing(&sub, size, size, false, 0).unwrap();
        assert_eq!(reopened.total_len(), 1);
        let reopened_seg = match reopened.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => meta,
            IndexSegmentEntryState::Open(_) => panic!("expected closed segment after load"),
        };
        assert_eq!(reopened_seg.entries_capacity, 52);
        assert_eq!(reopened_seg.wrote_count, 37);
    }

    #[test]
    fn test_sparse_backfill_positive_reserve_growth_increment() {
        let sub = fresh_subdir("sparse_backfill_positive_reserve");
        let capacity = 40;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        // 320 bytes / 16-byte stride = 20 slots, so growth is max(16, 20) = 20.
        idx.set_index_reserved_size(320);

        // Forward append limit is C - R = 40 - 20 = 20.
        for i in 0..20 {
            let ts = 100 + i * 4;
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert_eq!(segment_wrote_count(&idx, 100), 20);
        assert_eq!(segment_entries_capacity(&idx, 100), capacity);

        let path = segment_path(&idx, 100);
        let mut inserted = 0usize;
        let mut ts = 101i64;
        while inserted < 41 {
            if ts % 4 != 0 {
                assert!(ts < 176);
                idx.upsert_sparse_entry(ts, ts as u64 * 10, 0, None)
                    .unwrap();
                inserted += 1;
                if inserted == 20 {
                    // Reached nominal C without growth.
                    assert_eq!(segment_entries_capacity(&idx, 100), 40);
                } else if inserted == 21 {
                    assert_eq!(segment_entries_capacity(&idx, 100), 60);
                    assert_eq!(
                        fs::metadata(&path).unwrap().len(),
                        segment_capacity_size(60)
                    );
                } else if inserted == 41 {
                    assert_eq!(segment_entries_capacity(&idx, 100), 80);
                    assert_eq!(
                        fs::metadata(&path).unwrap().len(),
                        segment_capacity_size(80)
                    );
                }
            }
            ts += 1;
        }
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 61);
    }

    #[test]
    fn test_sparse_backfill_growth_failure_preserves_mapping_and_entries() {
        let sub = fresh_subdir("sparse_backfill_growth_failure");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        // Force the growth target to overflow checked capacity arithmetic. No
        // slot may be moved or published when preparation fails.
        idx.set_index_reserved_size(u64::MAX);
        assert!(idx.upsert_sparse_entry(101, 1_010, 2, None).is_err());

        assert_eq!(segment_wrote_count(&idx, 100), capacity);
        assert_eq!(segment_entries_capacity(&idx, 100), capacity);
        assert_eq!(idx.find_entry(100).unwrap().unwrap().block_offset, 1_000);
        assert_eq!(idx.find_entry(400).unwrap().unwrap().block_offset, 4_000);
        assert!(idx.find_entry(101).unwrap().is_none());
    }

    #[test]
    fn unmapped_resize_failure_closes_continuous_segment_and_cold_reopens() {
        let sub = fresh_subdir("unmapped_resize_failure_continuous");
        let max_size = segment_capacity_size(8);
        let initial_size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, max_size, initial_size, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 1_000, 0)
            .unwrap();
        let old_handle = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => {
                handle
                    .write()
                    .unwrap()
                    .inject_next_resize_remap_failure_dropping_mapping();
                handle
            }
            IndexSegmentEntryState::Closed(_) => panic!("segment must start open"),
        };

        // Filling 101 succeeds; growing for 102 drops the mapping then fails.
        let err = idx
            .add_sparse_continuous_entry(Some(100), 105, 1_005, 0)
            .unwrap_err();
        assert!(format!("{err}").contains("injected"), "err: {err}");
        let closed_meta = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => meta,
            IndexSegmentEntryState::Open(_) => panic!("unmapped failure must publish Closed"),
        };
        assert_eq!(closed_meta.wrote_count, 2);
        assert_eq!(closed_meta.first_timestamp, Some(100));
        assert_eq!(closed_meta.last_timestamp, Some(101));
        assert_eq!(
            closed_meta.entries_capacity, 2,
            "failed resize must not publish new capacity"
        );
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.timestamp_range_snapshot(), Some((100, 101)));

        // Already-published prefix reads via a fresh cold open, without a
        // dataset reopen.
        assert_eq!(
            idx.find_entry(100).unwrap().unwrap(),
            IndexEntry::new(100, 1_000, 0)
        );
        let reopened = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => handle,
            IndexSegmentEntryState::Closed(_) => panic!("lookup must cold reopen"),
        };
        assert!(!Arc::ptr_eq(&old_handle, &reopened));
        assert_eq!(visible_timestamps(&mut idx, 100, 105), vec![100]);

        // The next write resumes from the preserved wrote_count and can use the
        // partially enlarged file, then grow again once it is full.
        idx.add_sparse_continuous_entry(Some(100), 105, 1_005, 0)
            .unwrap();
        assert_eq!(segment_wrote_count(&idx, 100), 6);
        assert_eq!(visible_timestamps(&mut idx, 100, 105), vec![100, 105]);
    }

    #[test]
    fn unmapped_resize_failure_closes_sparse_segment_and_reuses_enlarged_file() {
        let sub = fresh_subdir("unmapped_resize_failure_sparse");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        let old_handle = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => {
                handle
                    .write()
                    .unwrap()
                    .inject_next_resize_remap_failure_dropping_mapping();
                handle
            }
            IndexSegmentEntryState::Closed(_) => panic!("segment must start open"),
        };

        let err = idx.upsert_sparse_entry(101, 1_010, 2, None).unwrap_err();
        assert!(format!("{err}").contains("injected"), "err: {err}");
        let closed_meta = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => meta,
            IndexSegmentEntryState::Open(_) => panic!("unmapped failure must publish Closed"),
        };
        assert_eq!(closed_meta.wrote_count, capacity);
        assert_eq!(closed_meta.entries_capacity, capacity);
        assert_eq!(closed_meta.first_timestamp, Some(100));
        assert_eq!(closed_meta.last_timestamp, Some(400));
        assert_eq!(idx.timestamp_range_snapshot(), Some((100, 400)));

        // Existing entries cold-open and remain readable on the same handle.
        assert_eq!(idx.find_entry(400).unwrap().unwrap().block_offset, 4_000);
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => assert!(!Arc::ptr_eq(&old_handle, &handle)),
            IndexSegmentEntryState::Closed(_) => panic!("lookup must cold reopen"),
        }
        // The file was enlarged before the failed remap; the next sparse insert
        // reuses that aligned capacity without dataset reopen.
        assert_eq!(idx.upsert_sparse_entry(101, 1_010, 2, None).unwrap(), None);
        assert_eq!(segment_wrote_count(&idx, 100), capacity + 1);
        assert_eq!(segment_entries_capacity(&idx, 100), capacity + 16);
        assert_eq!(
            visible_timestamps(&mut idx, 100, 400),
            vec![100, 101, 200, 300, 400]
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_remap_failure_retaining_mapping_keeps_segment_open() {
        let sub = fresh_subdir("unix_remap_failure_keeps_open");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        let old_handle = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => {
                handle.write().unwrap().inject_next_resize_remap_failure();
                handle
            }
            IndexSegmentEntryState::Closed(_) => panic!("segment must start open"),
        };

        let err = idx.upsert_sparse_entry(101, 1_010, 2, None).unwrap_err();
        assert!(format!("{err}").contains("injected"), "err: {err}");
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => {
                assert!(Arc::ptr_eq(&old_handle, &handle));
                let seg = handle.read().unwrap();
                assert!(seg.mmap.is_some());
                assert_eq!(seg.wrote_count, capacity);
                assert_eq!(seg.entries_capacity, capacity);
            }
            IndexSegmentEntryState::Closed(_) => {
                panic!("failure with retained mapping must stay Open")
            }
        }
        assert_eq!(idx.find_entry(100).unwrap().unwrap().block_offset, 1_000);
        assert_eq!(idx.upsert_sparse_entry(101, 1_010, 2, None).unwrap(), None);
        assert_eq!(segment_wrote_count(&idx, 100), capacity + 1);
    }

    #[test]
    fn stale_closed_handle_does_not_replace_newer_closed_generation() {
        let sub = fresh_subdir("stale_closed_handle_resize_failure");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(200, 2_000, 0).unwrap();
        let old_handle = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => handle,
            IndexSegmentEntryState::Closed(_) => panic!("segment must start open"),
        };
        idx.idle_close_all().unwrap();
        let before = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => meta.clone(),
            IndexSegmentEntryState::Open(_) => panic!("idle close must publish Closed"),
        };

        let meta = IndexSegmentMeta::new_with_timestamp_range(
            before.path.clone(),
            before.start_timestamp,
            99,
            99,
            before.header_size,
            before.base_block_offset,
            before.index_data_size,
            Some(1),
            Some(2),
        );
        {
            let seg = old_handle.read().unwrap();
            assert!(seg.mmap.is_none());
        }
        let result = idx.resize_failure_error(
            &old_handle,
            IndexSegmentResizeError {
                error: TmslError::MmapError("stale".into()),
                closed_meta: Some(Box::new(meta)),
            },
        );
        assert!(matches!(result, TmslError::MmapError(_)));
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => {
                assert_eq!(meta.wrote_count, before.wrote_count);
                assert_eq!(meta.entries_capacity, before.entries_capacity);
                assert_eq!(meta.first_timestamp, before.first_timestamp);
                assert_eq!(meta.last_timestamp, before.last_timestamp);
            }
            IndexSegmentEntryState::Open(_) => panic!("stale handle must not revive Open"),
        }
        assert_eq!(idx.find_entry(100).unwrap().unwrap().block_offset, 1_000);
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => assert!(!Arc::ptr_eq(&old_handle, &handle)),
            IndexSegmentEntryState::Closed(_) => panic!("read must cold reopen"),
        }
    }

    #[test]
    fn retired_directory_remains_unreopenable_after_unmapped_transition() {
        let sub = fresh_subdir("retired_unmapped_transition");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let handle = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => handle,
            IndexSegmentEntryState::Closed(_) => panic!("segment must start open"),
        };
        let reader = idx.reader();
        reader.retire().unwrap();

        let meta = {
            let mut seg = handle.write().unwrap();
            seg.mmap = None;
            IndexSegmentMeta::new_with_timestamp_range(
                seg.path.clone(),
                seg.start_timestamp,
                seg.entries_capacity,
                seg.wrote_count,
                seg.header_size,
                seg.base_block_offset,
                seg.index_data_size,
                Some(100),
                Some(100),
            )
        };
        let result = idx.resize_failure_error(
            &handle,
            IndexSegmentResizeError {
                error: TmslError::MmapError("injected".into()),
                closed_meta: Some(Box::new(meta)),
            },
        );
        assert!(matches!(result, TmslError::MmapError(_)));
        assert!(matches!(
            idx.index_segments.get(&100),
            Some(IndexSegmentEntryState::Closed(_))
        ));
        assert_eq!(idx.open_len(), 0);
        let err = match reader.pin_entry(100) {
            Err(err) => err,
            Ok(_) => panic!("retired directory must not revive the segment"),
        };
        assert!(format!("{err}").contains("retired"), "err: {err}");
    }

    #[test]
    fn test_sparse_upsert_prelude_span_actual_range_and_reuse() {
        let sub = fresh_subdir("sparse_upsert_prelude");
        let capacity = 64;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(101, 1_016, 0).unwrap();

        assert_eq!(idx.upsert_sparse_entry(85, 8_500, 1, None).unwrap(), None);
        assert_eq!(idx.index_segments.keys(), vec![68, 100]);
        match idx.index_segments.get(&68).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                let seg = seg.read().unwrap();
                assert_eq!(seg.wrote_count, 1);
                assert_eq!(seg.base_block_offset, 8_500);
                assert_eq!(seg.first_timestamp_cached(), Some(85));
            }
            IndexSegmentEntryState::Closed(_) => panic!("expected open prelude"),
        }
        // Actual range uses the first materialized entry, not the artificial lower bound.
        assert_eq!(idx.timestamp_range_snapshot(), Some((85, 101)));

        // A second late point fills the gap inside the existing prelude segment.
        assert_eq!(idx.upsert_sparse_entry(70, 8_700, 0, None).unwrap(), None);
        assert_eq!(idx.total_len(), 2);
        assert_eq!(segment_wrote_count(&idx, 68), 2);
        assert_eq!(visible_timestamps(&mut idx, 0, 200), vec![70, 85, 100, 101]);

        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let mut reopened = TimeIndex::load_existing(&sub, size, size, false, 0).unwrap();
        assert_eq!(reopened.timestamp_range_snapshot(), Some((70, 101)));
        assert_eq!(reopened.archived_timestamp_range_snapshot(), Some((70, 85)));
        assert_eq!(reopened.active_timestamp_range_snapshot(), Some((100, 101)));
        assert_eq!(
            visible_timestamps(&mut reopened, 0, 200),
            vec![70, 85, 100, 101]
        );
    }

    #[test]
    fn test_sparse_upsert_prelude_saturates_near_i64_min() {
        let sub = fresh_subdir("sparse_upsert_prelude_i64_min");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(i64::MIN + 10, 1_000, 0).unwrap();

        assert_eq!(
            idx.upsert_sparse_entry(i64::MIN, 500, 0, None).unwrap(),
            None
        );
        assert_eq!(idx.index_segments.keys(), vec![i64::MIN, i64::MIN + 10]);
        assert_eq!(
            visible_timestamps(&mut idx, i64::MIN, i64::MIN + 10),
            vec![i64::MIN, i64::MIN + 10]
        );
    }

    #[test]
    fn test_sparse_upsert_prelude_prep_failure_keeps_registry_and_foreign_file() {
        let sub = fresh_subdir("sparse_upsert_prelude_prep_failure");
        let capacity = 64;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let foreign = sub.join(format!("{:020}", 68i64));
        fs::write(&foreign, b"foreign").unwrap();

        assert!(idx.upsert_sparse_entry(85, 8_500, 1, None).is_err());
        assert_eq!(idx.index_segments.keys(), vec![100]);
        assert_eq!(segment_wrote_count(&idx, 100), 1);
        assert_eq!(fs::read(&foreign).unwrap(), b"foreign");
    }

    #[test]
    fn test_forward_append_reserve_limit_rolls_after_physical_expansion() {
        let sub = fresh_subdir("forward_reserve_limit");
        let capacity = 5;
        let max = segment_capacity_size(capacity);
        let initial = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, max, initial, false, 0).unwrap();
        // 32 bytes / 16-byte stride => 2 reserved slots; forward limit is 3.
        idx.set_index_reserved_size(32);

        for ts in [100, 101, 102] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 3);
        let old_path = segment_path(&idx, 100);
        let old_len = fs::metadata(&old_path).unwrap().len();
        assert!(
            old_len < max,
            "initial segment should still be smaller than max"
        );

        idx.add_entry(103, 1_030, 0).unwrap();

        assert_eq!(idx.total_len(), 2);
        assert_eq!(idx.index_segments.keys(), vec![100, 103]);
        assert_eq!(segment_wrote_count(&idx, 100), 3);
        assert_eq!(fs::metadata(&old_path).unwrap().len(), max);
        match idx.index_segments.get(&103).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert_eq!(seg.read().unwrap().wrote_count, 1),
            IndexSegmentEntryState::Closed(_) => panic!("expected open latest"),
        }
    }

    #[test]
    fn test_cursor_timestamp_slot_check_forward_does_not_skip_moved_entry() {
        let sub = fresh_subdir("cursor_slot_check_forward");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [50, 100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (position, entry) = idx
            .next_query_entry_at_or_after(100, 400, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 100);
        assert_eq!(position.timestamp, 100);

        // Simulate a moved/replaced slot at the cursor index. A stale physical
        // cursor must fall back to the timestamp boundary instead of skipping.
        match idx.index_segments.get(&50).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg
                .write()
                .unwrap()
                .overwrite_entry(position.entry_index, &IndexEntry::new(250, 2_500, 0))
                .unwrap(),
            IndexSegmentEntryState::Closed(_) => panic!("expected open segment"),
        }

        let (_, found) = idx
            .next_query_entry_at_or_after(101, 400, Some(&position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 250);
    }

    #[test]
    fn test_cursor_timestamp_slot_check_reverse_does_not_skip_moved_entry() {
        let sub = fresh_subdir("cursor_slot_check_reverse");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [50, 100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (position, entry) = idx
            .next_query_entry_at_or_before(0, 300, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 300);
        assert_eq!(position.timestamp, 300);

        match idx.index_segments.get(&50).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg
                .write()
                .unwrap()
                .overwrite_entry(position.entry_index, &IndexEntry::new(150, 1_500, 0))
                .unwrap(),
            IndexSegmentEntryState::Closed(_) => panic!("expected open segment"),
        }

        let (_, found) = idx
            .next_query_entry_at_or_before(0, 299, Some(&position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 150);
    }

    #[test]
    fn test_cursor_falls_back_when_cursor_segment_is_gone() {
        let sub = fresh_subdir("cursor_segment_gone_forward");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 101, 200, 201] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (forward_position, _) = idx
            .next_query_entry_at_or_after(100, 300, None)
            .unwrap()
            .unwrap();
        idx.index_segments.remove(&100);
        // The held mapping remains usable for the rest of its segment even
        // when the directory no longer lists the key; only crossing segments
        // consults the directory again.
        let (held_position, found) = idx
            .next_query_entry_at_or_after(101, 300, Some(&forward_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 101);
        assert_eq!(held_position.segment_start_timestamp, 100);
        let (_, found) = idx
            .next_query_entry_at_or_after(102, 300, Some(&held_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);

        let sub = fresh_subdir("cursor_segment_gone_reverse");
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 101, 200, 201] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        let (reverse_position, _) = idx
            .next_query_entry_at_or_before(0, 201, None)
            .unwrap()
            .unwrap();
        idx.index_segments.remove(&200);
        let (held_position, found) = idx
            .next_query_entry_at_or_before(0, 200, Some(&reverse_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(held_position.segment_start_timestamp, 200);
        let (_, found) = idx
            .next_query_entry_at_or_before(0, 199, Some(&held_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 101);
    }

    #[test]
    fn test_cursor_same_segment_forward_uses_single_segment_lookup() {
        let sub = fresh_subdir("cursor_single_lookup_forward");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [50, 100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (position, entry) = idx
            .next_query_entry_at_or_after(100, 400, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 100);

        idx.reset_cursor_lookups();
        let (_, found) = idx
            .next_query_entry_at_or_after(101, 400, Some(&position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(
            idx.cursor_lookups(),
            0,
            "steady same-segment forward advance must reuse the held segment handle"
        );
    }

    #[test]
    fn test_cursor_same_segment_reverse_uses_single_segment_lookup() {
        let sub = fresh_subdir("cursor_single_lookup_reverse");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [50, 100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (position, entry) = idx
            .next_query_entry_at_or_before(0, 300, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 300);

        idx.reset_cursor_lookups();
        let (_, found) = idx
            .next_query_entry_at_or_before(0, 299, Some(&position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(
            idx.cursor_lookups(),
            0,
            "steady same-segment reverse advance must reuse the held segment handle"
        );
    }

    #[test]
    fn test_sparse_cursor_forward_advance_skips_repeated_bound_search() {
        let sub = fresh_subdir("sparse_cursor_forward_bound_search");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [50, 100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (position, entry) = idx
            .next_query_entry_at_or_after(100, 400, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 100);

        super::test_hooks::reset_index_bound_searches();
        let (_, found) = idx
            .next_query_entry_at_or_after(101, 400, Some(&position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(
            super::test_hooks::index_bound_searches(),
            0,
            "a valid same-segment forward cursor must not repeat the sparse lower-bound search"
        );
    }

    #[test]
    fn test_sparse_cursor_reverse_advance_skips_repeated_bound_search() {
        let sub = fresh_subdir("sparse_cursor_reverse_bound_search");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [50, 100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (position, entry) = idx
            .next_query_entry_at_or_before(0, 300, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 300);

        super::test_hooks::reset_index_bound_searches();
        let (_, found) = idx
            .next_query_entry_at_or_before(0, 299, Some(&position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(
            super::test_hooks::index_bound_searches(),
            1,
            "reverse advance must keep the lower-bound cutoff but skip the redundant upper-bound search"
        );
    }

    #[test]
    fn test_sparse_cursor_shifted_bounds_still_seek() {
        let sub = fresh_subdir("sparse_cursor_shifted_bounds");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [50, 100, 200, 300] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (forward_position, _) = idx
            .next_query_entry_at_or_after(100, 400, None)
            .unwrap()
            .unwrap();
        super::test_hooks::reset_index_bound_searches();
        let (_, found) = idx
            .next_query_entry_at_or_after(250, 400, Some(&forward_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 300);
        assert_eq!(
            super::test_hooks::index_bound_searches(),
            1,
            "an adjacent slot below the shifted start bound must fall back to the lower-bound search"
        );

        let (reverse_position, _) = idx
            .next_query_entry_at_or_before(0, 300, None)
            .unwrap()
            .unwrap();
        super::test_hooks::reset_index_bound_searches();
        let (_, found) = idx
            .next_query_entry_at_or_before(0, 199, Some(&reverse_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 100);
        assert_eq!(
            super::test_hooks::index_bound_searches(),
            2,
            "an adjacent slot above the shifted end bound must fall back to both bound searches"
        );
    }

    #[test]
    fn test_sparse_cursor_advance_at_segment_edges() {
        let sub = fresh_subdir("sparse_cursor_segment_edges");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 101, 200, 201] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        // Last slot of a segment advances into the next segment without a
        // redundant lower-bound search in the exhausted segment.
        let (forward_position, entry) = idx
            .next_query_entry_at_or_after(101, 300, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 101);
        super::test_hooks::reset_index_bound_searches();
        let (_, found) = idx
            .next_query_entry_at_or_after(102, 300, Some(&forward_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(
            super::test_hooks::index_bound_searches(),
            1,
            "only the next segment needs a lower-bound search"
        );

        // Reverse from the first slot of a segment crosses to the previous
        // segment; the caller's exclusive end keeps the exhausted segment from
        // being rescanned.
        let (reverse_position, entry) = idx
            .next_query_entry_at_or_before(0, 200, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 200);
        let (_, found) = idx
            .next_query_entry_at_or_before(0, 199, Some(&reverse_position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 101);
    }

    #[test]
    fn test_sparse_cursor_scan_handles_i64_extremes() {
        let sub = fresh_subdir("sparse_cursor_i64_extremes");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for (offset, ts) in [
            (10u64, i64::MIN),
            (20, i64::MIN + 1),
            (30, i64::MAX - 1),
            (40, i64::MAX),
        ] {
            idx.add_entry(ts, offset, 0).unwrap();
        }
        let expected = vec![i64::MIN, i64::MIN + 1, i64::MAX - 1, i64::MAX];

        let mut forward = Vec::new();
        let mut cursor = None;
        let mut next_ts = i64::MIN;
        while let Some((position, entry)) = idx
            .next_query_entry_at_or_after(next_ts, i64::MAX, cursor.as_ref())
            .unwrap()
        {
            forward.push(entry.timestamp);
            cursor = Some(position);
            next_ts = match entry.timestamp.checked_add(1) {
                Some(next) => next,
                None => break,
            };
        }
        assert_eq!(forward, expected);

        let mut reverse = Vec::new();
        let mut cursor = None;
        let mut end_ts = i64::MAX;
        while let Some((position, entry)) = idx
            .next_query_entry_at_or_before(i64::MIN, end_ts, cursor.as_ref())
            .unwrap()
        {
            reverse.push(entry.timestamp);
            cursor = Some(position);
            end_ts = match entry.timestamp.checked_sub(1) {
                Some(previous) => previous,
                None => break,
            };
        }
        let expected_reverse: Vec<i64> = expected.into_iter().rev().collect();
        assert_eq!(reverse, expected_reverse);
    }

    fn compiled_u8_eq(value: u64) -> CompiledIndexFilter {
        let filter: crate::IndexFilter =
            vec![("<B0".to_string(), crate::IndexFilterValue::U64(value))];
        CompiledIndexFilter::compile(&filter, 1).unwrap()
    }

    fn add_u8_index_data_entry(idx: &mut TimeIndex, timestamp: i64, value: u8) {
        idx.add_entry_with_index_data_and_archived_range_sink(
            timestamp,
            timestamp as u64 * 10,
            0,
            Some(&[value]),
            None,
        )
        .unwrap();
    }

    fn collect_filtered_forward(
        idx: &mut TimeIndex,
        start_ts: i64,
        end_ts: i64,
        filter: &CompiledIndexFilter,
    ) -> Vec<i64> {
        let mut found = Vec::new();
        let mut cursor = None;
        let mut steps = 0usize;
        while let Some((position, entry)) = idx
            .next_filtered_query_entry_at_or_after(start_ts, end_ts, cursor.as_ref(), filter)
            .unwrap()
        {
            if let Some(previous) = cursor.as_ref() {
                assert!(
                    position.timestamp > previous.timestamp,
                    "forward filtered cursor did not advance: {} after {}",
                    position.timestamp,
                    previous.timestamp
                );
            }
            found.push(entry.timestamp);
            cursor = Some(position);
            steps += 1;
            assert!(steps <= 256, "forward filtered scan did not terminate");
        }
        found
    }

    fn collect_filtered_reverse(
        idx: &mut TimeIndex,
        start_ts: i64,
        end_ts: i64,
        filter: &CompiledIndexFilter,
    ) -> Vec<i64> {
        let mut found = Vec::new();
        let mut cursor = None;
        let mut steps = 0usize;
        while let Some((position, entry)) = idx
            .next_filtered_query_entry_at_or_before(start_ts, end_ts, cursor.as_ref(), filter)
            .unwrap()
        {
            if let Some(previous) = cursor.as_ref() {
                assert!(
                    position.timestamp < previous.timestamp,
                    "reverse filtered cursor did not advance: {} after {}",
                    position.timestamp,
                    previous.timestamp
                );
            }
            found.push(entry.timestamp);
            cursor = Some(position);
            steps += 1;
            assert!(steps <= 256, "reverse filtered scan did not terminate");
        }
        found
    }

    #[test]
    fn test_find_entry_with_index_filter_open_closed_absent_and_slots() {
        let sub = fresh_subdir("find_filtered_entry_states");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 1u8), (101, 2), (102, 2)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }

        let filter_one = compiled_u8_eq(1);
        let filter_two = compiled_u8_eq(2);

        // Open segment: a matching real slot returns its entry.
        assert_eq!(
            idx.find_entry_with_index_filter(100, &filter_one)
                .unwrap()
                .unwrap()
                .timestamp,
            100
        );
        // Miss: a real slot whose custom bytes do not match.
        assert!(idx
            .find_entry_with_index_filter(101, &filter_one)
            .unwrap()
            .is_none());
        // Absent segment: no candidate segment at or below the timestamp.
        assert!(idx
            .find_entry_with_index_filter(50, &filter_one)
            .unwrap()
            .is_none());

        // Filler slots are rejected before the filter runs, even when the
        // zeroed custom region would match.
        idx.find_and_delete_entry(101).unwrap();
        let filter_zero = compiled_u8_eq(0);
        assert!(idx
            .find_entry_with_index_filter(101, &filter_zero)
            .unwrap()
            .is_none());

        // Closed segment: the same point lookup lazily reopens and matches.
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(
            idx.find_entry_with_index_filter(102, &filter_two)
                .unwrap()
                .unwrap()
                .timestamp,
            102
        );
        assert_eq!(idx.open_len(), 1);

        // Already-open point write keeps working after the filtered lookup.
        idx.update_entry(100, 1_200, 0).unwrap();
        assert_eq!(idx.find_entry(100).unwrap().unwrap().block_offset, 1_200);

        // A malformed slot is a miss, matching the exact-lookup decode path.
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(segment) => {
                segment.write().unwrap().corrupt_alignment_padding_at(2)
            }
            IndexSegmentEntryState::Closed(_) => panic!("filtered lookup must reopen the segment"),
        }
        assert!(idx
            .find_entry_with_index_filter(102, &filter_two)
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_index_filtered_forward_and_reverse_alternating_matches() {
        let sub = fresh_subdir("filtered_alternating_matches");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 1u8), (101, 0), (102, 1), (103, 0)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }

        let filter = compiled_u8_eq(1);
        assert_eq!(
            collect_filtered_forward(&mut idx, 100, 103, &filter),
            vec![100, 102]
        );
        assert_eq!(
            collect_filtered_reverse(&mut idx, 100, 103, &filter),
            vec![102, 100]
        );
    }

    #[test]
    fn test_index_filtered_rejects_filler_and_deleted_slots() {
        let sub = fresh_subdir("filtered_rejects_filler");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 0u8), (101, 1), (102, 0)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }
        idx.find_and_delete_entry(101).unwrap();

        // The deleted slot's custom region is zero, so a zero-matching filter
        // would accept it unless filler slots are rejected first.
        let filter = compiled_u8_eq(0);
        assert_eq!(
            collect_filtered_forward(&mut idx, 100, 102, &filter),
            vec![100, 102]
        );
        assert_eq!(
            collect_filtered_reverse(&mut idx, 100, 102, &filter),
            vec![102, 100]
        );
    }

    #[test]
    fn test_index_filtered_in_range_malformed_padding_surfaces_error() {
        let sub = fresh_subdir("filtered_malformed_padding");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in [100, 101, 102] {
            add_u8_index_data_entry(&mut idx, timestamp, 0);
        }
        // Corrupt the alignment padding of an in-range slot. A filtered scan
        // that reaches it must decode the slot and report the malformed entry
        // instead of silently skipping it.
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(0)
            }
            IndexSegmentEntryState::Closed(_) => panic!("expected open segment"),
        }

        let filter = compiled_u8_eq(9);
        let err = idx
            .next_filtered_query_entry_at_or_after(100, 102, None, &filter)
            .unwrap_err();
        assert!(format!("{err}").contains("padding"), "err: {err}");
        let err = idx
            .next_filtered_query_entry_at_or_before(100, 102, None, &filter)
            .unwrap_err();
        assert!(format!("{err}").contains("padding"), "err: {err}");
    }

    #[test]
    fn test_index_filtered_reverse_ignores_corrupt_predecessor_below_start() {
        let sub = fresh_subdir("filtered_reverse_corrupt_below_start");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(50, 0u8), (100, 0), (200, 0), (300, 1)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }

        // Slot 0 (ts 50) is below the reverse scan's start bound and must never
        // be decoded, so corrupt padding there cannot affect a scan from 100.
        match idx.index_segments.get(&50).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                seg.write().unwrap().corrupt_alignment_padding_at(0)
            }
            IndexSegmentEntryState::Closed(_) => panic!("expected open segment"),
        }
        let filter = compiled_u8_eq(1);
        let (position, entry) = idx
            .next_filtered_query_entry_at_or_before(100, 300, None, &filter)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 300);
        assert_eq!(position.timestamp, 300);
    }

    #[test]
    fn test_index_filtered_cross_segment_forward_and_reverse() {
        let sub = fresh_subdir("filtered_cross_segment");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in 100..108 {
            add_u8_index_data_entry(&mut idx, timestamp, (timestamp % 2) as u8);
        }
        assert_eq!(idx.total_len(), 2);

        let filter = compiled_u8_eq(1);
        assert_eq!(
            collect_filtered_forward(&mut idx, 100, 107, &filter),
            vec![101, 103, 105, 107]
        );
        assert_eq!(
            collect_filtered_reverse(&mut idx, 100, 107, &filter),
            vec![107, 105, 103, 101]
        );
    }

    #[test]
    fn test_index_filtered_forward_reseek_after_insert_uses_exclusive_bound() {
        let sub = fresh_subdir("filtered_forward_insert_reseek");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 0u8), (105, 1), (110, 1), (120, 0)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }

        let filter = compiled_u8_eq(1);
        let (cursor, entry) = idx
            .next_filtered_query_entry_at_or_after(100, 130, None, &filter)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 105);

        // Inserting into the full segment shifts the cursor slot. Resuming must
        // use 106 as an exclusive bound, so the earlier match at 102 is never
        // returned again.
        idx.upsert_sparse_entry_with_index_data(102, 1_020, 0, Some(&[1u8]), None)
            .unwrap();
        let (_, next) = idx
            .next_filtered_query_entry_at_or_after(100, 130, Some(&cursor), &filter)
            .unwrap()
            .unwrap();
        assert_eq!(next.timestamp, 110);
    }

    #[test]
    fn test_index_filtered_reverse_reseek_after_insert_uses_exclusive_bound() {
        let sub = fresh_subdir("filtered_reverse_insert_reseek");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 0u8), (105, 0), (110, 1), (120, 0)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }

        let filter = compiled_u8_eq(1);
        let (cursor, entry) = idx
            .next_filtered_query_entry_at_or_before(100, 130, None, &filter)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 110);

        // The insert moves the cursor slot; resuming before 110 must not return
        // 110 again and must reach the newly inserted match at 102.
        idx.upsert_sparse_entry_with_index_data(102, 1_020, 0, Some(&[1u8]), None)
            .unwrap();
        let (_, next) = idx
            .next_filtered_query_entry_at_or_before(100, 130, Some(&cursor), &filter)
            .unwrap()
            .unwrap();
        assert_eq!(next.timestamp, 102);
    }

    #[test]
    fn test_index_filtered_scan_exhausts_and_rejects_all() {
        let sub = fresh_subdir("filtered_exhausted");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in [100, 110, 120] {
            add_u8_index_data_entry(&mut idx, timestamp, 0);
        }

        let filter = compiled_u8_eq(1);
        assert!(collect_filtered_forward(&mut idx, 100, 120, &filter).is_empty());
        assert!(collect_filtered_reverse(&mut idx, 100, 120, &filter).is_empty());
        assert!(idx
            .next_filtered_query_entry_at_or_after(200, 100, None, &filter)
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_index_filtered_cursor_reseek_bound_overflow_exhausts() {
        let sub = fresh_subdir("filtered_bound_overflow");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        add_u8_index_data_entry(&mut idx, 100, 1);
        let filter = compiled_u8_eq(1);

        let segment_reader = idx.reader().point_segment(100).unwrap().unwrap();
        let forward_cursor = IndexEntryPosition {
            segment_start_timestamp: 250,
            entry_index: 0,
            timestamp: i64::MAX,
            segment: segment_reader.clone(),
            held_only: false,
        };
        assert!(idx
            .next_filtered_query_entry_at_or_after(100, 300, Some(&forward_cursor), &filter)
            .unwrap()
            .is_none());

        let reverse_cursor = IndexEntryPosition {
            segment_start_timestamp: 50,
            entry_index: 0,
            timestamp: i64::MIN,
            segment: segment_reader,
            held_only: false,
        };
        assert!(idx
            .next_filtered_query_entry_at_or_before(100, 300, Some(&reverse_cursor), &filter)
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_index_filtered_cursor_same_segment_uses_single_lookup() {
        let sub = fresh_subdir("filtered_single_lookup");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(50, 0u8), (100, 1), (200, 1), (300, 0)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }
        let filter = compiled_u8_eq(1);

        let (forward_position, entry) = idx
            .next_filtered_query_entry_at_or_after(50, 400, None, &filter)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 100);
        idx.reset_cursor_lookups();
        let (_, found) = idx
            .next_filtered_query_entry_at_or_after(50, 400, Some(&forward_position), &filter)
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(idx.cursor_lookups(), 0);

        let (reverse_position, entry) = idx
            .next_filtered_query_entry_at_or_before(0, 400, None, &filter)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 200);
        idx.reset_cursor_lookups();
        let (_, found) = idx
            .next_filtered_query_entry_at_or_before(0, 400, Some(&reverse_position), &filter)
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 100);
        assert_eq!(idx.cursor_lookups(), 0);
    }

    fn index_data_segment_capacity_size(capacity: usize, index_data_size: u32) -> u64 {
        let stride = crate::config::index_entry_stride(index_data_size).unwrap();
        INDEX_HEADER_SIZE + capacity as u64 * stride as u64
    }

    #[test]
    fn test_sparse_backfill_growth_preserves_custom_payload_and_reopen() {
        let sub = fresh_subdir("sparse_backfill_index_data");
        let capacity = 4;
        let size = index_data_segment_capacity_size(capacity, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        let original = [
            (100, [1u8, 2, 3]),
            (200, [4, 5, 6]),
            (300, [7, 8, 9]),
            (400, [10, 11, 12]),
        ];
        for (ts, bytes) in original {
            idx.add_entry_with_index_data_and_archived_range_sink(
                ts,
                ts as u64 * 10,
                0,
                Some(&bytes),
                None,
            )
            .unwrap();
        }
        // 24-byte stride, zero reserve: growth is max(16, 0) = 16 slots.
        assert_eq!(
            idx.upsert_sparse_entry_with_index_data(150, 1_050, 2, Some(&[21, 22, 23]), None)
                .unwrap(),
            None
        );
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_entries_capacity(&idx, 100), 20);
        let path = segment_path(&idx, 100);
        assert_eq!(
            fs::metadata(&path).unwrap().len(),
            index_data_segment_capacity_size(20, 3)
        );

        let expected = [
            (100, vec![1, 2, 3]),
            (150, vec![21, 22, 23]),
            (200, vec![4, 5, 6]),
            (300, vec![7, 8, 9]),
            (400, vec![10, 11, 12]),
        ];
        for (ts, bytes) in &expected {
            let (_, actual) = idx.find_entry_with_index_data(*ts).unwrap().unwrap();
            assert_eq!(actual, *bytes, "index data at timestamp {ts}");
        }

        // Base block offset is unchanged by in-place growth.
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                assert_eq!(seg.read().unwrap().base_block_offset, 1_000)
            }
            IndexSegmentEntryState::Closed(meta) => assert_eq!(meta.base_block_offset, 1_000),
        }

        // Writable reopen keeps custom payloads and physical capacity.
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let reopened = TimeIndex::load_existing(&sub, size, size, false, 3).unwrap();
        assert_eq!(reopened.total_len(), 1);
        for (ts, bytes) in &expected {
            let (_, actual) = reopened.find_entry_with_index_data(*ts).unwrap().unwrap();
            assert_eq!(actual, *bytes, "reopened index data at timestamp {ts}");
        }

        // Read-only inspection accepts the aligned physical overflow.
        let (wrote_count, _, first, last, _) =
            inspect_index_file(&path, 100, 3, size, false).unwrap();
        assert_eq!(wrote_count, 5);
        assert_eq!(first, Some(100));
        assert_eq!(last, Some(400));
        let reopened_seg = IndexSegment::open(&path, 100, size, 3).unwrap();
        assert_eq!(reopened_seg.entries_capacity, 20);
        assert_eq!(reopened_seg.wrote_count, 5);
    }

    #[test]
    fn test_sparse_index_data_default_preserves_and_explicit_replaces() {
        let sub = fresh_subdir("sparse_index_data_upsert");
        let capacity = 6;
        let size = index_data_segment_capacity_size(capacity, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        idx.add_entry_with_index_data_and_archived_range_sink(
            100,
            1_000,
            0,
            Some(&[1, 2, 3]),
            None,
        )
        .unwrap();

        // Ordinary update (None) changes the core but preserves custom bytes.
        let old = idx.update_entry(100, 1_010, 1).unwrap();
        assert_eq!(old.block_offset, 1_000);
        let (entry, bytes) = idx.find_entry_with_index_data(100).unwrap().unwrap();
        assert_eq!(entry.block_offset, 1_010);
        assert_eq!(bytes, vec![1, 2, 3]);

        // Explicit update replaces the whole region.
        idx.update_entry_with_index_data_and_archived_range_sink(
            100,
            1_020,
            2,
            Some(&[4, 5, 6]),
            None,
        )
        .unwrap();
        let (_, bytes) = idx.find_entry_with_index_data(100).unwrap().unwrap();
        assert_eq!(bytes, vec![4, 5, 6]);

        // Ordinary new entries fill zeros.
        idx.add_entry(200, 2_000, 0).unwrap();
        let (_, bytes) = idx.find_entry_with_index_data(200).unwrap().unwrap();
        assert_eq!(bytes, vec![0, 0, 0]);
    }

    #[test]
    fn test_prepare_index_data_update_distinguishes_filler_and_missing() {
        let sub = fresh_subdir("prepared_index_data_targets");
        let size = index_data_segment_capacity_size(6, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        idx.add_entry_with_index_data_and_archived_range_sink(
            100,
            1_000,
            0,
            Some(&[1, 2, 3]),
            None,
        )
        .unwrap();
        idx.add_entry_with_index_data_and_archived_range_sink(
            200,
            2_000,
            0,
            Some(&[4, 5, 6]),
            None,
        )
        .unwrap();

        let missing = idx
            .with_prepared_index_data_update(150, Some(&[9, 9, 9]), |prepared| {
                Ok(matches!(prepared, PreparedIndexDataUpdate::Missing))
            })
            .unwrap();
        assert!(missing);

        idx.find_and_delete_entry(200).unwrap();
        let filler = idx
            .with_prepared_index_data_update(200, Some(&[9, 9, 9]), |prepared| {
                Ok(matches!(prepared, PreparedIndexDataUpdate::Filler))
            })
            .unwrap();
        assert!(filler);

        let replacement = [7u8, 8, 9];
        idx.with_prepared_index_data_update(100, Some(&replacement), |prepared| {
            let PreparedIndexDataUpdate::Real(guard) = prepared else {
                panic!("expected a real prepared target")
            };
            assert_eq!(guard.old_entry(), IndexEntry::new(100, 1_000, 0));
            guard.commit();
            Ok(())
        })
        .unwrap();
        let (_, bytes) = idx.find_entry_with_index_data(100).unwrap().unwrap();
        assert_eq!(bytes, vec![7, 8, 9]);

        // Invalid explicit length is rejected before any slot change.
        assert!(idx
            .with_prepared_index_data_update(100, Some(&[1]), |_| Ok(()))
            .is_err());
        let (_, bytes) = idx.find_entry_with_index_data(100).unwrap().unwrap();
        assert_eq!(bytes, vec![7, 8, 9]);
    }

    #[test]
    fn test_sparse_prelude_preserves_explicit_index_data() {
        let sub = fresh_subdir("sparse_prelude_index_data");
        let capacity = 64;
        let size = index_data_segment_capacity_size(capacity, 3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 3).unwrap();
        idx.add_entry_with_index_data_and_archived_range_sink(
            100,
            1_000,
            0,
            Some(&[1, 2, 3]),
            None,
        )
        .unwrap();
        idx.add_entry_with_index_data_and_archived_range_sink(
            101,
            1_016,
            0,
            Some(&[4, 5, 6]),
            None,
        )
        .unwrap();

        idx.upsert_sparse_entry_with_index_data(85, 850, 1, Some(&[7, 8, 9]), None)
            .unwrap();
        let (_, bytes) = idx.find_entry_with_index_data(85).unwrap().unwrap();
        assert_eq!(bytes, vec![7, 8, 9]);
    }

    #[test]
    fn test_continuous_sparse_index_data_fillers_are_zero() {
        let sub = fresh_subdir("continuous_sparse_index_data_filler");
        // 208 bytes => capacity 3 with 24-byte stride (N=3).
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 3).unwrap();
        idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            None,
            100,
            1_000,
            0,
            Some(&[1, 2, 3]),
            None,
        )
        .unwrap();
        idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            Some(100),
            102,
            2_000,
            0,
            Some(&[4, 5, 6]),
            None,
        )
        .unwrap();

        let (filler, bytes) = idx.find_entry_with_index_data(101).unwrap().unwrap();
        assert!(filler.is_filler());
        assert_eq!(bytes, vec![0, 0, 0]);
        let (real, bytes) = idx.find_entry_with_index_data(102).unwrap().unwrap();
        assert_eq!(real.block_offset, 2_000);
        assert_eq!(bytes, vec![4, 5, 6]);
    }

    #[test]
    fn test_sparse_backfill_growth_refreshes_archived_range() {
        let sub = fresh_subdir("sparse_backfill_archived_range");
        let capacity = 2;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(110, 1_100, 1).unwrap();
        // The first segment is full, so the next forward write rolls.
        idx.add_entry(200, 2_000, 0).unwrap();
        idx.add_entry(210, 2_100, 1).unwrap();
        assert_eq!(idx.total_len(), 2);
        assert_eq!(idx.archived_timestamp_range_snapshot(), Some((100, 110)));

        let mut sink = CaptureArchivedRangeSink { calls: Vec::new() };
        assert_eq!(
            idx.upsert_sparse_entry(150, 1_500, 2, Some(&mut sink))
                .unwrap(),
            None
        );

        // Growth happens in the historical segment; its final layout, not the
        // forward-roll snapshot, must refresh the archived range.
        assert_eq!(idx.total_len(), 2);
        assert_eq!(segment_entries_capacity(&idx, 100), capacity + 16);
        assert_eq!(sink.calls.last(), Some(&Some((100, 150))));
        assert_eq!(idx.archived_timestamp_range_snapshot(), Some((100, 150)));
    }

    #[test]
    fn test_sparse_backfill_growth_then_forward_roll() {
        let sub = fresh_subdir("sparse_backfill_then_roll");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert_eq!(idx.upsert_sparse_entry(101, 1_010, 1, None).unwrap(), None);
        let grown = segment_entries_capacity(&idx, 100);
        assert_eq!(grown, 20);

        // A later forward append still rolls at the ordinary reserve threshold.
        idx.add_entry(500, 5_000, 0).unwrap();
        assert_eq!(idx.total_len(), 2);
        assert_eq!(segment_wrote_count(&idx, 500), 1);
        assert_eq!(segment_entries_capacity(&idx, 500), capacity);
        // The grown historical segment keeps its physical capacity.
        assert_eq!(segment_entries_capacity(&idx, 100), grown);
    }

    #[test]
    fn test_sparse_backfill_growth_forward_and_reverse_cursor() {
        let sub = fresh_subdir("sparse_backfill_cursor");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }

        let (forward_cursor, entry) = idx
            .next_query_entry_at_or_after(200, 400, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 200);
        let (reverse_cursor, entry) = idx
            .next_query_entry_at_or_before(100, 300, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 300);

        // Insertions into the full segment grow it and shift later slots.
        assert_eq!(idx.upsert_sparse_entry(150, 1_500, 1, None).unwrap(), None);
        assert_eq!(idx.upsert_sparse_entry(250, 2_500, 1, None).unwrap(), None);
        assert_eq!(segment_entries_capacity(&idx, 100), capacity + 16);

        // The live query iterator advances `start_ts` past the cursor timestamp
        // (checked_add(1)); a slot shift forces a global re-seek from there.
        let (_, next) = idx
            .next_query_entry_at_or_after(201, 400, Some(&forward_cursor))
            .unwrap()
            .unwrap();
        assert_eq!(next.timestamp, 250);
        let (_, next) = idx
            .next_query_entry_at_or_before(100, 299, Some(&reverse_cursor))
            .unwrap()
            .unwrap();
        assert_eq!(next.timestamp, 250);
    }

    #[test]
    fn test_continuous_rejects_physical_overflow() {
        let sub = fresh_subdir("continuous_physical_overflow");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let path = segment_path(&idx, 100);
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        // Extend the physical file past the immutable nominal size.
        let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(size + 16).unwrap();
        drop(file);

        assert!(inspect_index_file(&path, 100, 0, size, true).is_err());
        // Sparse validation tolerates the same aligned overflow.
        assert!(inspect_index_file(&path, 100, 0, size, false).is_ok());
    }

    #[test]
    fn test_sparse_retention_reclaims_grown_segment() {
        let sub = fresh_subdir("sparse_growth_retention");
        let capacity = 4;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in [100, 200, 300, 400] {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        idx.upsert_sparse_entry(101, 1_010, 1, None).unwrap();
        assert_eq!(segment_entries_capacity(&idx, 100), capacity + 16);
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        // last=400: at threshold 400 the mixed/grown segment is retained.
        assert_eq!(idx.reclaim_expired_segments(400, size).unwrap(), 0);
        assert_eq!(idx.total_len(), 1);
        // At 401 the whole grown segment is expired and reclaimed.
        assert_eq!(idx.reclaim_expired_segments(401, size).unwrap(), 1);
        assert_eq!(idx.total_len(), 0);
    }

    fn corrupt_slot(idx: &mut TimeIndex, segment_start: i64, entry_index: usize) {
        match idx.index_segments.get(&segment_start).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg
                .write()
                .unwrap()
                .corrupt_alignment_padding_at(entry_index),
            IndexSegmentEntryState::Closed(_) => panic!("index segment must be open"),
        }
    }

    #[test]
    fn test_count_visible_entries_matches_cursor_reference_for_sparse_segments() {
        let sub = fresh_subdir("count_sparse_cursor_reference");
        let size = segment_capacity_size(3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in 100..=107 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        idx.find_and_delete_entry(102).unwrap();
        idx.find_and_delete_entry(105).unwrap();
        assert!(idx.index_segments.len() > 1);

        for (start, end) in [
            (0, 200),
            (100, 107),
            (101, 106),
            (102, 102),
            (103, 104),
            (99, 100),
            (107, 107),
            (200, 300),
            (110, 100),
        ] {
            let expected = idx
                .count_visible_entries_cursor_reference(start, end, None)
                .unwrap();
            let actual = idx
                .count_visible_entries_in_range(start, end, None)
                .unwrap();
            assert_eq!(actual, expected, "sparse range {start}..={end}");
        }
        assert_eq!(
            idx.count_visible_entries_in_range(100, 107, None).unwrap(),
            6,
            "two deleted entries stay invisible across segments"
        );
    }

    #[test]
    fn test_count_visible_entries_matches_cursor_reference_for_continuous_fillers() {
        let sub = fresh_subdir("count_continuous_cursor_reference");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_sparse_continuous_entry(None, 100, 1_000, 0)
            .unwrap();
        idx.add_entry(101, 1_001, 0).unwrap();
        idx.add_sparse_continuous_entry(Some(101), 105, 1_005, 0)
            .unwrap();
        idx.find_and_delete_entry(101).unwrap();

        for (start, end) in [
            (0, 200),
            (100, 100),
            (101, 105),
            (102, 104),
            (103, 103),
            (105, 105),
            (200, 300),
        ] {
            let expected = idx
                .count_visible_entries_cursor_reference(start, end, None)
                .unwrap();
            let actual = idx
                .count_visible_entries_in_range(start, end, None)
                .unwrap();
            assert_eq!(actual, expected, "continuous range {start}..={end}");
        }

        // i64::MAX must terminate after counting instead of overflowing.
        let sub = fresh_subdir("count_continuous_i64_max");
        let size = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        let base = i64::MAX - 1;
        idx.add_sparse_continuous_entry(None, base, base as u64, 0)
            .unwrap();
        idx.add_sparse_continuous_entry(Some(base), i64::MAX, i64::MAX as u64, 1)
            .unwrap();
        for (start, end) in [(base, i64::MAX), (i64::MAX, i64::MAX), (0, i64::MAX)] {
            let expected = idx
                .count_visible_entries_cursor_reference(start, end, None)
                .unwrap();
            let actual = idx
                .count_visible_entries_in_range(start, end, None)
                .unwrap();
            assert_eq!(actual, expected, "i64::MAX range {start}..={end}");
        }
        assert_eq!(
            idx.count_visible_entries_in_range(base, i64::MAX, None)
                .unwrap(),
            2
        );
    }

    #[test]
    fn test_count_visible_entries_matches_cursor_reference_with_filter() {
        let sub = fresh_subdir("count_filter_cursor_reference");
        // stride 24 (index_data_size 4), capacity 4.
        let size = 128 + 24 * 4;
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();
        for ts in 100..=106 {
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            idx.add_entry_with_index_data_and_archived_range_sink(
                ts,
                ts as u64,
                0,
                Some(value.to_le_bytes().as_slice()),
                None,
            )
            .unwrap();
        }
        idx.find_and_delete_entry(102).unwrap();
        let filter =
            CompiledIndexFilter::compile(&vec![("<I0".to_string(), IndexFilterValue::U64(10))], 4)
                .unwrap();

        for (start, end) in [
            (0, 200),
            (100, 106),
            (101, 105),
            (102, 102),
            (103, 106),
            (99, 100),
            (200, 300),
        ] {
            let expected = idx
                .count_visible_entries_cursor_reference(start, end, Some(&filter))
                .unwrap();
            let actual = idx
                .count_visible_entries_in_range(start, end, Some(&filter))
                .unwrap();
            assert_eq!(actual, expected, "filtered range {start}..={end}");
        }
        assert_eq!(
            idx.count_visible_entries_in_range(100, 106, Some(&filter))
                .unwrap(),
            3,
            "deleted and non-matching entries are excluded"
        );

        // Continuous filter scan with gaps and a deleted entry.
        let sub = fresh_subdir("count_filter_continuous_cursor_reference");
        let size = 128 + 24 * 8;
        let mut idx = TimeIndex::new(&sub, size, size, true, 4).unwrap();
        let mut previous = None;
        for (ts, value) in [(200, 10u32), (201, 20), (205, 10), (206, 20)] {
            idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                previous,
                ts,
                ts as u64,
                0,
                Some(value.to_le_bytes().as_slice()),
                None,
            )
            .unwrap();
            previous = Some(ts);
        }
        idx.find_and_delete_entry(201).unwrap();
        for (start, end) in [(200, 206), (201, 205), (202, 204), (203, 203)] {
            let expected = idx
                .count_visible_entries_cursor_reference(start, end, Some(&filter))
                .unwrap();
            let actual = idx
                .count_visible_entries_in_range(start, end, Some(&filter))
                .unwrap();
            assert_eq!(
                actual, expected,
                "continuous filtered range {start}..={end}"
            );
        }
    }

    #[test]
    fn test_count_visible_entries_preserves_failable_slot_decoding() {
        let sub = fresh_subdir("count_failable_slots");
        let size = 128 + 24 * 8;
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();
        for ts in 100..=105 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }

        // A bad slot inside the scanned range fails both scans.
        corrupt_slot(&mut idx, 100, 3);
        assert!(idx
            .count_visible_entries_cursor_reference(100, 105, None)
            .is_err());
        assert!(idx.count_visible_entries_in_range(100, 105, None).is_err());

        // A bad slot below the active lower bound is never scanned.
        let sub = fresh_subdir("count_bad_slot_below_bound");
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();
        for ts in 100..=105 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        corrupt_slot(&mut idx, 100, 0);
        let expected = idx
            .count_visible_entries_cursor_reference(102, 105, None)
            .unwrap();
        let actual = idx.count_visible_entries_in_range(102, 105, None).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual, 4);

        // A bad slot above the range is decoded before the bound check when the
        // next lower bound still falls inside the range.
        let sub = fresh_subdir("count_bad_slot_above_range");
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();
        for ts in [100, 101, 110, 111] {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        corrupt_slot(&mut idx, 100, 2);
        assert!(idx
            .count_visible_entries_cursor_reference(100, 105, None)
            .is_err());
        assert!(idx.count_visible_entries_in_range(100, 105, None).is_err());

        // A bad slot beyond the first out-of-range entry is never reached.
        let sub = fresh_subdir("count_bad_slot_beyond_range");
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();
        for ts in 100..=105 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        corrupt_slot(&mut idx, 100, 5);
        let expected = idx
            .count_visible_entries_cursor_reference(100, 103, None)
            .unwrap();
        let actual = idx.count_visible_entries_in_range(100, 103, None).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual, 4);

        // Corruption in a slot above wrote_count is outside the active bound.
        let sub = fresh_subdir("count_bad_slot_above_wrote_count");
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();
        for ts in 100..=105 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        corrupt_slot(&mut idx, 100, 6);
        let expected = idx
            .count_visible_entries_cursor_reference(100, 105, None)
            .unwrap();
        let actual = idx.count_visible_entries_in_range(100, 105, None).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual, 6);
    }

    #[test]
    fn test_count_visible_entries_locates_each_segment_once() {
        let sub = fresh_subdir("count_segment_lookups");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in 100..106 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }

        idx.reset_cursor_lookups();
        let expected = idx
            .count_visible_entries_cursor_reference(100, 105, None)
            .unwrap();
        assert_eq!(expected, 6);
        assert_eq!(
            idx.cursor_lookups(),
            1,
            "cursor path locates the first segment once and reuses the held handle"
        );

        idx.reset_cursor_lookups();
        let actual = idx.count_visible_entries_in_range(100, 105, None).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            idx.cursor_lookups(),
            1,
            "multiple entries in one segment share one segment lookup"
        );

        // Multi-segment counts locate each segment exactly once.
        for ts in 106..112 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        idx.reset_cursor_lookups();
        let actual = idx.count_visible_entries_in_range(100, 111, None).unwrap();
        assert_eq!(actual, 12);
        assert_eq!(
            idx.cursor_lookups(),
            idx.index_segments.len(),
            "one segment lookup per crossed segment"
        );
    }

    #[test]
    fn test_count_visible_entries_matches_cursor_reference_for_overlapping_sparse_segments() {
        let sub = fresh_subdir("count_overlapping_sparse_ranges");
        let size = 128 + 24 * 6;
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();

        // Real mmap-backed sparse segments with divergent ranges: key 103 owns
        // entries starting at 100, overlapping key 100's range. This cannot be
        // produced by the normal append path, which keeps segment ranges ordered.
        let mut first = IndexSegment::create(&sub, 100, size, size, 1_000, 4).unwrap();
        first
            .append_entry_with_index_data(
                &IndexEntry::new(100, 1_100, 0),
                Some(&10u32.to_le_bytes()),
            )
            .unwrap();
        first
            .append_entry_with_index_data(
                &IndexEntry::new(101, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER),
                None,
            )
            .unwrap();
        first
            .append_entry_with_index_data(
                &IndexEntry::new(102, 1_102, 0),
                Some(&20u32.to_le_bytes()),
            )
            .unwrap();
        idx.index_segments
            .insert(
                100,
                IndexSegmentEntryState::Open(Arc::new(RwLock::new(first))),
            )
            .unwrap();

        let mut second = IndexSegment::create(&sub, 103, size, size, 1_000, 4).unwrap();
        for (ts, value) in [(100, 10u32), (101, 20), (102, 10), (103, 10), (104, 20)] {
            second
                .append_entry_with_index_data(
                    &IndexEntry::new(ts, 1_000 + ts as u64, 0),
                    Some(&value.to_le_bytes()),
                )
                .unwrap();
        }
        idx.index_segments
            .insert(
                103,
                IndexSegmentEntryState::Open(Arc::new(RwLock::new(second))),
            )
            .unwrap();

        // Unfiltered: after key 100 reaches 102, scan_start=103 suppresses the
        // later segment's 100..102 and 103..104 remain eligible.
        let expected = idx
            .count_visible_entries_cursor_reference(100, 104, None)
            .unwrap();
        let actual = idx.count_visible_entries_in_range(100, 104, None).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual, 4);

        // Filtered: the filler and non-matching entry leave scan_start at 101,
        // so the later segment's 100 is suppressed while its 102/103 count.
        let filter =
            CompiledIndexFilter::compile(&vec![("<I0".to_string(), IndexFilterValue::U64(10))], 4)
                .unwrap();
        let expected = idx
            .count_visible_entries_cursor_reference(100, 104, Some(&filter))
            .unwrap();
        let actual = idx
            .count_visible_entries_in_range(100, 104, Some(&filter))
            .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual, 3);

        let expected = idx
            .visible_entries_cursor_reference(100, 104, None)
            .unwrap();
        let mut actual = Vec::new();
        idx.for_each_visible_entry_in_range(100, 104, |entry| {
            actual.push(entry);
            Ok(())
        })
        .unwrap();
        assert_eq!(actual, expected);

        let expected = idx
            .visible_entries_cursor_reference(100, 104, Some(&filter))
            .unwrap();
        let mut actual = Vec::new();
        idx.for_each_visible_filtered_entry_in_range(100, 104, &filter, |entry, _| {
            actual.push(entry);
            Ok(())
        })
        .unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_visible_entry_scan_matches_cursor_sequence_and_lookups() {
        let sub = fresh_subdir("visible_scan_cursor_sequence");
        let size = segment_capacity_size(3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in 100..=107 {
            idx.add_entry(ts, 1_000 + ts as u64, 0).unwrap();
        }
        idx.find_and_delete_entry(102).unwrap();
        idx.find_and_delete_entry(105).unwrap();
        assert_eq!(idx.index_segments.len(), 3);

        for (start, end) in [(0, 200), (100, 107), (102, 104), (105, 105)] {
            idx.reset_cursor_lookups();
            let expected = idx
                .visible_entries_cursor_reference(start, end, None)
                .unwrap();
            let reference_lookups = idx.cursor_lookups();

            idx.reset_cursor_lookups();
            let mut actual = Vec::new();
            idx.for_each_visible_entry_in_range(start, end, |entry| {
                actual.push(entry);
                Ok(())
            })
            .unwrap();
            assert_eq!(actual, expected, "range {start}..={end}");
            assert!(
                idx.cursor_lookups() <= reference_lookups,
                "segment scan must not add lookups for range {start}..={end}"
            );
        }

        idx.reset_cursor_lookups();
        let mut visible = 0;
        idx.for_each_visible_entry_in_range(100, 107, |_| {
            visible += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(visible, 6);
        assert_eq!(
            idx.cursor_lookups(),
            idx.index_segments.len(),
            "each covered segment is located once"
        );

        // Filtered sequence and one lookup per segment.
        let sub = fresh_subdir("visible_scan_cursor_sequence_filtered");
        let size = 128 + 24 * 4;
        let mut idx = TimeIndex::new(&sub, size, size, false, 4).unwrap();
        for ts in 100..=107 {
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            idx.add_entry_with_index_data_and_archived_range_sink(
                ts,
                1_000 + ts as u64,
                0,
                Some(&value.to_le_bytes()),
                None,
            )
            .unwrap();
        }
        idx.find_and_delete_entry(103).unwrap();
        let filter =
            CompiledIndexFilter::compile(&vec![("<I0".to_string(), IndexFilterValue::U64(10))], 4)
                .unwrap();

        for (start, end) in [(0, 200), (100, 107), (103, 106)] {
            idx.reset_cursor_lookups();
            let expected = idx
                .visible_entries_cursor_reference(start, end, Some(&filter))
                .unwrap();
            let reference_lookups = idx.cursor_lookups();

            idx.reset_cursor_lookups();
            let mut actual = Vec::new();
            idx.for_each_visible_filtered_entry_in_range(start, end, &filter, |entry, _| {
                actual.push(entry);
                Ok(())
            })
            .unwrap();
            assert_eq!(actual, expected, "filtered range {start}..={end}");
            assert!(
                idx.cursor_lookups() <= reference_lookups,
                "filtered segment scan must not add lookups for {start}..={end}"
            );
        }
    }

    fn stale_segment_instant() -> Instant {
        *ACTIVITY_START
    }

    fn set_all_index_segments_accessed_at(idx: &mut TimeIndex, at: Instant) {
        for seg in idx.open_index_segments() {
            seg.write().unwrap().set_last_accessed_at(at);
        }
    }

    fn set_index_segment_accessed_at(idx: &mut TimeIndex, start_timestamp: i64, at: Instant) {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.write().unwrap().set_last_accessed_at(at),
            IndexSegmentEntryState::Closed(_) => panic!("segment {start_timestamp} must be open"),
        }
    }

    fn index_segment_accessed_at(idx: &TimeIndex, start_timestamp: i64) -> Instant {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.read().unwrap().last_accessed_at(),
            IndexSegmentEntryState::Closed(_) => panic!("segment {start_timestamp} must be open"),
        }
    }

    fn lazy_cursor_step(
        idx: &mut TimeIndex,
        forward: bool,
        filtered: bool,
        filter: &CompiledIndexFilter,
        start_ts: &mut i64,
        end_ts: &mut i64,
        cursor: &mut Option<IndexEntryPosition>,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        let next = if forward {
            if filtered {
                idx.next_filtered_query_entry_at_or_after(
                    *start_ts,
                    *end_ts,
                    cursor.as_ref(),
                    filter,
                )?
            } else {
                idx.next_query_entry_at_or_after(*start_ts, *end_ts, cursor.as_ref())?
            }
        } else if filtered {
            idx.next_filtered_query_entry_at_or_before(*start_ts, *end_ts, cursor.as_ref(), filter)?
        } else {
            idx.next_query_entry_at_or_before(*start_ts, *end_ts, cursor.as_ref())?
        };
        let Some((position, entry)) = next else {
            return Ok(None);
        };
        *cursor = Some(position.clone());
        if forward {
            *start_ts = entry.timestamp.checked_add(1).unwrap();
        } else {
            *end_ts = entry.timestamp.checked_sub(1).unwrap();
        }
        Ok(Some((position, entry)))
    }

    #[test]
    fn test_lazy_cursor_refreshes_only_on_selection_or_reopen() {
        for forward in [true, false] {
            for filtered in [true, false] {
                let name = format!("lazy_cursor_refresh_forward_{forward}_filtered_{filtered}");
                let sub = fresh_subdir(&name);
                let size = index_data_segment_capacity_size(3, 1);
                let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
                for ts in [100, 101, 102, 200, 201, 202] {
                    add_u8_index_data_entry(&mut idx, ts, 1);
                }
                assert_eq!(idx.index_segments.len(), 2);
                let filter = compiled_u8_eq(1);
                let stale = stale_segment_instant();
                set_all_index_segments_accessed_at(&mut idx, stale);

                let mut cursor = None;
                let mut start_ts = 100;
                let mut end_ts = 300;
                let mut seen = Vec::new();
                let (selected_segment, other_segment) =
                    if forward { (100, 200) } else { (200, 100) };

                // Initial real selection refreshes the selected segment only.
                let (position, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                seen.push(entry.timestamp);
                assert_eq!(position.segment_start_timestamp, selected_segment);
                assert_eq!(entry.timestamp, if forward { 100 } else { 202 });
                assert!(index_segment_accessed_at(&idx, selected_segment) > stale);
                assert_eq!(index_segment_accessed_at(&idx, other_segment), stale);

                // Reusing the same open cursor segment does not refresh its time.
                set_index_segment_accessed_at(&mut idx, selected_segment, stale);
                let (position, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                seen.push(entry.timestamp);
                assert_eq!(position.segment_start_timestamp, selected_segment);
                assert_eq!(entry.timestamp, if forward { 101 } else { 201 });
                assert_eq!(
                    index_segment_accessed_at(&idx, selected_segment),
                    stale,
                    "forward={forward} filtered={filtered} same-segment advance must not refresh"
                );

                let (_, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                seen.push(entry.timestamp);
                assert_eq!(entry.timestamp, if forward { 102 } else { 200 });
                assert_eq!(index_segment_accessed_at(&idx, selected_segment), stale);

                // Crossing refreshes the newly selected segment, not the old one.
                let (position, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                seen.push(entry.timestamp);
                assert_eq!(position.segment_start_timestamp, other_segment);
                assert_eq!(entry.timestamp, if forward { 200 } else { 102 });
                assert!(index_segment_accessed_at(&idx, other_segment) > stale);
                assert_eq!(index_segment_accessed_at(&idx, selected_segment), stale);

                // Expiring the crossed segment unmaps the held cursor handle.
                // The next step must surface the closed mapping instead of
                // silently reopening that generation.
                set_index_segment_accessed_at(&mut idx, other_segment, stale);
                idx.idle_close_expired(
                    stale + Duration::from_secs(120),
                    Duration::from_secs(30),
                    true,
                )
                .unwrap();
                assert!(matches!(
                    idx.index_segments.get(&other_segment),
                    Some(IndexSegmentEntryState::Closed(_))
                ));

                let err = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap_err();
                assert!(
                    matches!(err, TmslError::MmapError(ref msg) if msg == "index segment closed"),
                    "forward={forward} filtered={filtered} err: {err}"
                );
                assert!(matches!(
                    idx.index_segments.get(&other_segment),
                    Some(IndexSegmentEntryState::Closed(_))
                ));

                // A new cursor selects a fresh generation and finishes the range.
                cursor = None;
                let (position, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                seen.push(entry.timestamp);
                assert_eq!(position.segment_start_timestamp, other_segment);
                assert_eq!(entry.timestamp, if forward { 201 } else { 101 });
                assert!(index_segment_accessed_at(&idx, other_segment) > stale);

                while let Some((_, entry)) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                {
                    seen.push(entry.timestamp);
                }

                let mut expected = vec![100, 101, 102, 200, 201, 202];
                if !forward {
                    expected.reverse();
                }
                assert_eq!(
                    seen, expected,
                    "forward={forward} filtered={filtered} cursor sequence changed"
                );
            }
        }
    }

    #[test]
    fn test_lazy_cursor_held_segment_crosses_removed_directory_key() {
        for forward in [true, false] {
            for filtered in [true, false] {
                let name =
                    format!("lazy_cursor_held_removed_forward_{forward}_filtered_{filtered}");
                let sub = fresh_subdir(&name);
                let size = index_data_segment_capacity_size(2, 1);
                let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
                for ts in [100, 101, 200, 201] {
                    add_u8_index_data_entry(&mut idx, ts, 1);
                }
                assert_eq!(idx.index_segments.len(), 2);
                let filter = compiled_u8_eq(1);
                let stale = stale_segment_instant();
                set_all_index_segments_accessed_at(&mut idx, stale);

                let mut cursor = None;
                let mut start_ts = 100;
                let mut end_ts = 300;
                let (position, _) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                let missing_segment = position.segment_start_timestamp;
                let reseek_segment = if forward { 200 } else { 100 };
                idx.index_segments.remove(&missing_segment);
                set_index_segment_accessed_at(&mut idx, reseek_segment, stale);

                // The held mapping continues within its own segment without
                // consulting the directory or touching the other segment.
                let (held_position, held_entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                assert_eq!(held_position.segment_start_timestamp, missing_segment);
                assert_eq!(held_entry.timestamp, if forward { 101 } else { 200 });
                assert_eq!(index_segment_accessed_at(&idx, reseek_segment), stale);

                let (position, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap()
                .unwrap();
                assert_eq!(position.segment_start_timestamp, reseek_segment);
                assert_eq!(entry.timestamp, if forward { 200 } else { 101 });
                assert!(
                    index_segment_accessed_at(&idx, reseek_segment) > stale,
                    "forward={forward} filtered={filtered} crossing must refresh the selected segment"
                );
            }
        }
    }

    #[test]
    fn test_time_index_idle_close_expired_selective_close_and_scan_reopen() {
        let sub = fresh_subdir("idle_close_expired_selective_scan");
        // 208 bytes => capacity 5 entries at 16 bytes each.
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        for ts in 100..110 {
            idx.add_entry(ts, ts as u64 * 16, 0).unwrap();
        }
        idx.sync_all().unwrap();
        assert_eq!(idx.open_len(), 2);

        let stale = stale_segment_instant();
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.write().unwrap().set_last_accessed_at(stale),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must start open"),
        }
        let fresh = stale + Duration::from_secs(100);
        match idx.index_segments.get(&105).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.write().unwrap().set_last_accessed_at(fresh),
            IndexSegmentEntryState::Closed(_) => panic!("segment 105 must start open"),
        }

        let now = stale + Duration::from_secs(120);
        idx.idle_close_expired(now, Duration::from_secs(30), true)
            .unwrap();
        assert!(matches!(
            idx.index_segments.get(&100),
            Some(IndexSegmentEntryState::Closed(_))
        ));
        assert!(matches!(
            idx.index_segments.get(&105),
            Some(IndexSegmentEntryState::Open(_))
        ));

        super::test_hooks::reset_index_segment_accesses();
        let entries = idx.query(100, 103).unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(
            super::test_hooks::index_segment_accesses(),
            1,
            "batch index scan must refresh a segment once, not per slot"
        );
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                assert!(seg.read().unwrap().last_accessed_at() > stale)
            }
            IndexSegmentEntryState::Closed(_) => panic!("historical segment must reopen"),
        }
        assert!(matches!(
            idx.index_segments.get(&105),
            Some(IndexSegmentEntryState::Open(_))
        ));
    }

    #[test]
    fn access_refresh_does_not_wait_for_index_segment_readers() {
        let sub = fresh_subdir("access_refresh_shared_guard");
        let mut index = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();
        index.add_entry(100, 1_000, 0).unwrap();
        let handle = index.open_index_segment(100).unwrap();
        let held = handle.read().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            send.send(index.find_entry(100).unwrap().map(|entry| entry.timestamp))
                .unwrap();
        });

        let result = receive.recv_timeout(Duration::from_secs(2));
        drop(held);
        reader.join().unwrap();
        assert_eq!(result, Ok(Some(100)));
    }

    #[test]
    fn test_time_index_idle_close_expired_miss_refreshes_but_flush_does_not() {
        let sub = fresh_subdir("idle_close_expired_miss_and_flush");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(200, 2_000, 0).unwrap();
        assert_eq!(idx.open_len(), 1);

        let stale = stale_segment_instant();
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.write().unwrap().set_last_accessed_at(stale),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must start open"),
        }
        assert!(idx.find_entry(150).unwrap().is_none());
        let after_miss = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.read().unwrap().last_accessed_at(),
            IndexSegmentEntryState::Closed(_) => panic!("miss lookup must keep segment open"),
        };
        assert!(after_miss > stale);

        // A maintenance sync must not make the segment look recently used.
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.write().unwrap().set_last_accessed_at(stale),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must stay open"),
        }
        idx.sync_all().unwrap();
        idx.idle_close_expired(
            stale + Duration::from_secs(120),
            Duration::from_secs(30),
            true,
        )
        .unwrap();
        assert!(matches!(
            idx.index_segments.get(&100),
            Some(IndexSegmentEntryState::Closed(_))
        ));
    }

    #[test]
    fn test_time_index_idle_close_expired_skips_dirty_when_data_not_clean() {
        let sub = fresh_subdir("idle_close_expired_dirty_data_guard");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        for ts in 100..110 {
            idx.add_entry(ts, ts as u64 * 16, 0).unwrap();
        }
        assert_eq!(idx.open_len(), 2);
        // Rotation flushed segment 100; make it dirty again. Flush segment 105
        // so the first expired segment is dirty and the second is clean.
        idx.update_entry(100, 1_600, 0).unwrap();
        idx.sync_segment(105).unwrap();

        let stale = stale_segment_instant();
        for seg in idx.open_index_segments() {
            seg.write().unwrap().set_last_accessed_at(stale);
        }

        let now = stale + Duration::from_secs(120);
        idx.idle_close_expired(now, Duration::from_secs(30), false)
            .unwrap();
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert!(!seg.read().unwrap().is_flushed),
            IndexSegmentEntryState::Closed(_) => {
                panic!("dirty segment must stay open while data is not clean")
            }
        }
        assert!(matches!(
            idx.index_segments.get(&105),
            Some(IndexSegmentEntryState::Closed(_))
        ));

        idx.idle_close_expired(now, Duration::from_secs(30), true)
            .unwrap();
        assert!(matches!(
            idx.index_segments.get(&100),
            Some(IndexSegmentEntryState::Closed(_))
        ));
    }

    #[test]
    fn test_time_index_idle_close_expired_sync_failure_retains_open_dirty() {
        let sub = fresh_subdir("idle_close_expired_sync_failure");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        let dataset = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let queue: Arc<Mutex<std::collections::VecDeque<DataSetFlushTarget>>> =
            Arc::new(Mutex::new(std::collections::VecDeque::new()));
        idx.set_dirty_sink(Some(SegmentDirtySink::new(dataset, queue)));
        for ts in 100..115 {
            idx.add_entry(ts, ts as u64 * 16, 0).unwrap();
        }
        assert_eq!(idx.open_len(), 3);
        // Rotation flushed earlier tails; make the first segment dirty again.
        idx.update_entry(100, 1_600, 0).unwrap();

        let stale = stale_segment_instant();
        for seg in idx.open_index_segments() {
            seg.write().unwrap().set_last_accessed_at(stale);
        }
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.write().unwrap().inject_next_sync_failure(),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must start open"),
        }

        let err = idx
            .idle_close_expired(
                stale + Duration::from_secs(120),
                Duration::from_secs(30),
                true,
            )
            .unwrap_err();
        assert!(matches!(err, TmslError::MmapError(_)), "err: {err}");
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                let seg = seg.read().unwrap();
                assert!(seg.mmap.is_some());
                assert!(!seg.is_flushed);
                assert!(seg.queued_for_flush);
            }
            IndexSegmentEntryState::Closed(_) => panic!("failed sync must keep segment open"),
        }
        // The failing segment must not stop the remaining expired segments.
        assert!(matches!(
            idx.index_segments.get(&105),
            Some(IndexSegmentEntryState::Closed(_))
        ));
        assert!(matches!(
            idx.index_segments.get(&110),
            Some(IndexSegmentEntryState::Closed(_))
        ));

        // The dirty open segment is retried on the next pass and closes cleanly.
        idx.idle_close_expired(
            stale + Duration::from_secs(120),
            Duration::from_secs(30),
            true,
        )
        .unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 3);
    }

    #[test]
    fn segment_handle_blocks_concurrent_write_and_stale_handle_fails_after_idle_close() {
        let sub = fresh_subdir("segment_handle_lock_and_idle_close");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let handle = idx.open_index_segment(100).unwrap();
        let expected = IndexEntry::new(100, 1_000, 0);
        {
            let seg = handle.read().expect("index segment lock poisoned");
            assert_eq!(seg.read_entry_at_index(0).unwrap(), expected);
        }

        // A second writer on the same segment handle must wait for the read
        // guard to drop instead of racing the mapping.
        let read_guard = handle.read().expect("index segment lock poisoned");
        let (tx, rx) = std::sync::mpsc::channel();
        let writer = {
            let handle = Arc::clone(&handle);
            std::thread::spawn(move || {
                let _write_guard = handle.write().expect("index segment lock poisoned");
                let _ = tx.send(());
            })
        };
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "write guard must block while a read guard is held"
        );
        drop(read_guard);
        rx.recv_timeout(Duration::from_secs(5))
            .expect("write guard must proceed after read guard drops");
        writer.join().unwrap();

        // Idle-close unmaps the segment under the same guard; the old handle
        // observes a closed mapping and cannot reopen itself.
        idx.idle_close_all().unwrap();
        {
            let stale = handle.read().expect("index segment lock poisoned");
            assert!(stale.mmap.is_none());
            assert!(matches!(
                stale.read_entry_at_index(0),
                Err(TmslError::MmapError(_))
            ));
        }

        let reopened = idx.open_index_segment(100).unwrap();
        assert!(!Arc::ptr_eq(&handle, &reopened));
        {
            let seg = reopened.read().expect("index segment lock poisoned");
            assert!(seg.mmap.is_some());
            assert_eq!(seg.read_entry_at_index(0).unwrap(), expected);
        }
        {
            let stale = handle.read().expect("index segment lock poisoned");
            assert!(stale.mmap.is_none());
            assert!(matches!(
                stale.read_entry_at_index(0),
                Err(TmslError::MmapError(_))
            ));
        }
    }

    #[test]
    fn shared_pin_entry_returns_owned_reader_and_reuses_segment_handle() {
        let sub = fresh_subdir("pin_entry_owned_reader");
        // 208 bytes => capacity 5 entries at 16 bytes each in continuous mode.
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(101, 1_016, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        let first = idx.pin_entry(100).unwrap().unwrap();
        assert_eq!(first.entry.timestamp, 100);
        assert_eq!(first.reader.start_timestamp().unwrap(), 100);
        assert_eq!(
            first.reader.find_exact(100, true).unwrap(),
            Some(IndexEntry::new(100, 1_000, 0))
        );
        assert_eq!(
            first
                .reader
                .find_visible_entry_with_index_data(100, true)
                .unwrap()
                .map(|(entry, data)| (entry, data.len())),
            Some((IndexEntry::new(100, 1_000, 0), 0))
        );

        let second = idx.pin_entry(101).unwrap().unwrap();
        assert_eq!(second.entry.timestamp, 101);
        assert!(first.reader.same_segment(&second.reader));

        // An idle-close after pinning makes the owned reader fail explicitly
        // instead of reopening the mapping or reporting a missing entry.
        idx.idle_close_all().unwrap();
        assert!(matches!(
            first.reader.find_exact(100, true),
            Err(TmslError::MmapError(_))
        ));
        assert!(matches!(
            first.reader.find_visible_entry_with_index_data(100, true),
            Err(TmslError::MmapError(_))
        ));
    }

    #[test]
    fn concurrent_cold_open_is_single_flight_and_blocks_same_directory_lookup() {
        let sub = fresh_subdir("cold_open_single_flight");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        for ts in 100..110 {
            idx.add_entry(ts, ts as u64 * 16, 0).unwrap();
        }
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 2);

        super::test_hooks::reset_cold_open_starts();
        super::test_hooks::arm_cold_open_pause(100);
        let shared = Arc::new(idx);

        let (first_tx, first_rx) = std::sync::mpsc::channel();
        let first = {
            let idx = Arc::clone(&shared);
            std::thread::spawn(move || {
                let result = idx
                    .pin_entry(100)
                    .map(|pinned| pinned.map(|pinned| pinned.reader));
                let _ = first_tx.send(result);
            })
        };
        super::test_hooks::wait_cold_open_pause_reached();

        // Directory writes serialize cold opens, so another closed-segment
        // lookup in the same directory waits until the paused cold open
        // installs or aborts.
        let (other_tx, other_rx) = std::sync::mpsc::channel();
        let other = {
            let idx = Arc::clone(&shared);
            std::thread::spawn(move || {
                let _ = other_tx.send(idx.find_entry(105).map(|entry| entry.map(|e| e.timestamp)));
            })
        };
        let other_early = other_rx.recv_timeout(Duration::from_millis(200));

        // A second lookup of the paused segment must also wait behind the
        // directory write instead of opening a second mapping.
        let (second_tx, second_rx) = std::sync::mpsc::channel();
        let second = {
            let idx = Arc::clone(&shared);
            std::thread::spawn(move || {
                let result = idx
                    .pin_entry(100)
                    .map(|pinned| pinned.map(|pinned| pinned.reader));
                let _ = second_tx.send(result);
            })
        };
        let second_early = second_rx.recv_timeout(Duration::from_millis(200));
        let starts_while_paused = super::test_hooks::cold_open_starts();

        super::test_hooks::release_cold_open_pause();
        let first_reader = first_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("first cold open must finish after release")
            .unwrap()
            .expect("segment 100 must contain timestamp 100");
        let other_result = other_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("unrelated segment lookup must finish after cold open releases")
            .unwrap();
        let second_reader = second_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("second lookup must finish after install")
            .unwrap()
            .expect("segment 100 must contain timestamp 100");
        other.join().unwrap();
        first.join().unwrap();
        second.join().unwrap();
        super::test_hooks::clear_cold_open_pause();

        assert!(
            other_early.is_err(),
            "same-directory lookup must wait while cold open holds the directory write lock"
        );
        assert!(
            second_early.is_err(),
            "same-segment lookup must wait behind the cold-open gate"
        );
        assert_eq!(other_result, Some(105));
        // Only the first cold open starts while paused; the waiting lookups
        // serialize behind it.
        assert_eq!(starts_while_paused, 1);
        assert!(first_reader.same_segment(&second_reader));
        assert_eq!(
            super::test_hooks::cold_open_starts(),
            2,
            "waiting same-segment lookup must reuse the installed mapping"
        );
        assert_eq!(shared.open_len(), 2);
    }

    #[test]
    fn index_reader_clone_shares_directory_and_continuous_base() {
        let sub = fresh_subdir("index_reader_shared_base");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        let reader = idx.reader();
        let clone = reader.clone();
        assert_eq!(reader.base_timestamp().unwrap(), None);
        assert_eq!(clone.base_timestamp().unwrap(), None);

        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(101, 1_016, 0).unwrap();
        assert_eq!(reader.base_timestamp().unwrap(), Some(100));
        assert_eq!(clone.base_timestamp().unwrap(), Some(100));
        assert_eq!(idx.base_timestamp, Some(100));

        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);

        let pinned = clone.pin_entry(101).unwrap().unwrap();
        assert_eq!(pinned.entry.timestamp, 101);
        assert_eq!(
            idx.open_len(),
            1,
            "detached reader must install into the shared directory"
        );
        let again = reader.pin_entry(101).unwrap().unwrap();
        assert!(pinned.reader.same_segment(&again.reader));
    }

    #[test]
    fn index_reader_shared_base_accepts_i64_min() {
        let sub = fresh_subdir("index_reader_shared_base_i64_min");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        let reader = idx.reader();
        assert_eq!(reader.base_timestamp().unwrap(), None);

        idx.add_entry(i64::MIN, 1_000, 0).unwrap();
        assert_eq!(reader.base_timestamp().unwrap(), Some(i64::MIN));
        assert_eq!(idx.base_timestamp, Some(i64::MIN));
        let pinned = reader.pin_entry(i64::MIN).unwrap().unwrap();
        assert_eq!(pinned.entry.timestamp, i64::MIN);
    }

    #[test]
    fn checked_entry_guard_holds_segment_read_lock_and_skips_missing() {
        let sub = fresh_subdir("checked_entry_guard");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let reader = idx.reader();
        let pinned = reader.pin_entry(100).unwrap().unwrap();
        let handle = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(handle) => handle,
            IndexSegmentEntryState::Closed(_) => panic!("segment must be open"),
        };

        let guard = pinned.reader.lock_checked_entry(100).unwrap().unwrap();
        assert_eq!(guard.entry().timestamp, 100);
        let (send, receive) = std::sync::mpsc::channel();
        let writer = {
            let handle = Arc::clone(&handle);
            std::thread::spawn(move || {
                let _write = handle.write().unwrap();
                let _ = send.send(());
            })
        };
        assert!(
            receive.recv_timeout(Duration::from_millis(100)).is_err(),
            "checked guard must keep the index segment read lock"
        );
        drop(guard);
        receive
            .recv_timeout(Duration::from_secs(5))
            .expect("writer must proceed after guard drop");
        writer.join().unwrap();

        let segment = reader.point_segment(100).unwrap().unwrap();
        let guard = segment.lock_checked_entry(100).unwrap().unwrap();
        assert_eq!(guard.entry().block_offset, 1_000);
        drop(guard);
        let segment = reader.point_segment(101).unwrap().unwrap();
        assert!(segment.lock_checked_entry(101).unwrap().is_none());
    }

    #[test]
    fn checked_entry_callback_runs_without_index_directory_lock() {
        let sub = fresh_subdir("checked_entry_callback_no_directory_lock");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let reader = idx.reader();
        let (send, receive) = std::sync::mpsc::channel();
        let callback_reader = reader.clone();
        let callback = std::thread::spawn(move || {
            let probe = callback_reader.clone();
            let result = (|| {
                let segment = callback_reader.point_segment(100)?.expect("segment");
                let guard = segment.lock_checked_entry(100)?.expect("entry");
                probe.retire()?;
                Ok::<_, TmslError>(guard.entry().timestamp)
            })();
            let _ = send.send(result);
        });
        let result = receive
            .recv_timeout(Duration::from_secs(2))
            .expect("callback must not hold the index directory lock");
        callback.join().unwrap();
        assert_eq!(result.unwrap(), 100);
        assert!(matches!(
            reader.pin_entry(100),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn retired_index_reader_refuses_lookup_and_install() {
        let sub = fresh_subdir("retired_index_reader_refuses");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();

        let reader = idx.reader();
        reader.retire().unwrap();
        assert!(matches!(
            reader.pin_entry(100),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            reader.point_segment(100),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            idx.find_entry(100),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            idx.add_entry(200, 2_000, 0),
            Err(TmslError::InvalidData(_))
        ));
        assert_eq!(idx.total_len(), 1);
        assert_eq!(idx.open_len(), 0);

        let fresh_sub = fresh_subdir("retired_index_reader_refuses_install");
        let mut fresh = TimeIndex::new(&fresh_sub, 208, 208, true, 0).unwrap();
        fresh.reader().retire().unwrap();
        assert!(matches!(
            fresh.add_entry(100, 1_000, 0),
            Err(TmslError::InvalidData(_))
        ));
        assert!(fresh.index_segments.is_empty());
    }

    #[test]
    fn retirement_cancels_paused_cold_open_without_install() {
        let sub = fresh_subdir("retirement_cancels_cold_open");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let reader = idx.reader();

        super::test_hooks::arm_cold_open_pause(100);
        let (send, receive) = std::sync::mpsc::channel();
        let opener = {
            let reader = reader.clone();
            std::thread::spawn(move || {
                let _ = send.send(reader.pin_entry(100));
            })
        };
        super::test_hooks::wait_cold_open_pause_reached();
        let retire = {
            let reader = reader.clone();
            std::thread::spawn(move || reader.retire())
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !idx.index_segments.is_retired() {
            assert!(
                std::time::Instant::now() < deadline,
                "retirement flag must publish before waiting on the paused cold open"
            );
            std::thread::yield_now();
        }
        super::test_hooks::release_cold_open_pause();
        let result = receive
            .recv_timeout(Duration::from_secs(5))
            .expect("paused cold open must finish after retirement");
        retire.join().unwrap().unwrap();
        opener.join().unwrap();
        super::test_hooks::clear_cold_open_pause();

        assert!(matches!(result, Err(TmslError::InvalidData(_))));
        assert_eq!(idx.open_len(), 0);
        assert!(matches!(
            idx.index_segments.get(&100),
            Some(IndexSegmentEntryState::Closed(_))
        ));
    }

    #[test]
    fn reader_and_writer_share_cold_open_mapping() {
        let sub = fresh_subdir("reader_writer_share_cold_open");
        let mut idx = TimeIndex::new(&sub, 208, 208, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let idx = Arc::new(idx);
        let reader = idx.reader();

        super::test_hooks::reset_cold_open_starts();
        super::test_hooks::arm_cold_open_pause(100);
        let (reader_send, reader_receive) = std::sync::mpsc::channel();
        let reader_thread = {
            let reader = reader.clone();
            std::thread::spawn(move || {
                let result = reader
                    .pin_entry(100)
                    .map(|pinned| pinned.map(|pinned| pinned.reader));
                let _ = reader_send.send(result);
            })
        };
        super::test_hooks::wait_cold_open_pause_reached();

        let (writer_send, writer_receive) = std::sync::mpsc::channel();
        let writer_thread = {
            let idx = Arc::clone(&idx);
            std::thread::spawn(move || {
                let _ = writer_send.send(idx.open_index_segment(100));
            })
        };
        assert!(
            writer_receive
                .recv_timeout(Duration::from_millis(200))
                .is_err(),
            "writer cold open must wait behind the reader's gate"
        );
        let starts_while_paused = super::test_hooks::cold_open_starts();
        super::test_hooks::release_cold_open_pause();
        let reader_result = reader_receive
            .recv_timeout(Duration::from_secs(5))
            .expect("reader cold open must finish after release")
            .unwrap()
            .expect("segment must contain timestamp 100");
        let writer_result = writer_receive
            .recv_timeout(Duration::from_secs(5))
            .expect("writer cold open must finish after release")
            .unwrap();
        reader_thread.join().unwrap();
        writer_thread.join().unwrap();
        super::test_hooks::clear_cold_open_pause();

        assert_eq!(starts_while_paused, 1);
        assert_eq!(super::test_hooks::cold_open_starts(), 1);
        assert_eq!(reader_result.start_timestamp().unwrap(), 100);
        assert_eq!(writer_result.read().unwrap().start_timestamp, 100);
        assert_eq!(idx.open_len(), 1);
    }

    #[test]
    fn reclaim_waits_for_paused_cold_open_and_keeps_generation() {
        let sub = fresh_subdir("reclaim_waits_cold_open_generation");
        let size = segment_capacity_size(5);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let path = segment_path(&idx, 100);
        let reader = idx.reader();

        super::test_hooks::arm_cold_open_pause(100);
        let (send, receive) = std::sync::mpsc::channel();
        let opener = {
            let reader = reader.clone();
            std::thread::spawn(move || {
                let _ = send.send(reader.pin_entry(100));
            })
        };
        super::test_hooks::wait_cold_open_pause_reached();
        let (reclaim_send, reclaim_receive) = std::sync::mpsc::channel();
        let reclaim = std::thread::scope(|scope| {
            let reclaim = scope.spawn(|| {
                let result = idx.reclaim_expired_segments(200, size);
                let _ = reclaim_send.send(result);
            });
            assert!(
                reclaim_receive
                    .recv_timeout(Duration::from_millis(100))
                    .is_err(),
                "reclaim must wait while cold open holds the directory write lock"
            );
            super::test_hooks::release_cold_open_pause();
            let result = receive
                .recv_timeout(Duration::from_secs(5))
                .expect("paused cold open must finish after release");
            let removed = reclaim_receive
                .recv_timeout(Duration::from_secs(5))
                .expect("reclaim must finish after cold open releases");
            reclaim.join().unwrap();
            (result, removed)
        });
        opener.join().unwrap();
        super::test_hooks::clear_cold_open_pause();

        let (opened, removed) = reclaim;
        assert_eq!(opened.unwrap().unwrap().entry.timestamp, 100);
        assert_eq!(removed.unwrap(), 0);
        assert!(path.exists());
        assert_eq!(idx.open_len(), 1);
        assert_eq!(idx.total_len(), 1);
    }

    #[test]
    fn reclaim_expired_segments_keeps_reopened_open_generation() {
        let sub = fresh_subdir("reclaim_keeps_reopened_open_generation");
        let size = segment_capacity_size(5);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let path = segment_path(&idx, 100);
        let reader = idx.reader();

        super::test_hooks::arm_reclaim_pause(100);
        let (removed, pinned) = std::thread::scope(|scope| {
            let claim = scope.spawn(|| idx.reclaim_expired_segments(200, size));
            super::test_hooks::wait_reclaim_pause_reached();
            let pinned = reader.pin_entry(100).unwrap().expect("must reopen segment");
            assert_eq!(pinned.entry.timestamp, 100);
            super::test_hooks::release_reclaim_pause();
            let removed = claim.join().unwrap().unwrap();
            (removed, pinned)
        });
        super::test_hooks::clear_reclaim_pause();

        assert_eq!(removed, 0);
        assert!(path.exists());
        assert!(matches!(
            idx.index_segments.get(&100),
            Some(IndexSegmentEntryState::Open(_))
        ));
        assert_eq!(pinned.entry.timestamp, 100);
        assert_eq!(idx.find_entry(100).unwrap().unwrap().timestamp, 100);
    }
    // ─── Shared cursor, guard and permanent close cleanup ────────────────

    #[test]
    fn shared_cursor_matches_legacy_sparse_visible_and_filtered() {
        let sub = fresh_subdir("shared_cursor_sparse_legacy_parity");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 0u8), (101, 1), (102, 0)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }
        idx.find_and_delete_entry(101).unwrap();
        let reader = idx.reader();

        let mut legacy_forward = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some((position, entry)) = idx
            .next_query_entry_at_or_after(next_ts, 102, cursor.as_ref())
            .unwrap()
        {
            legacy_forward.push((entry.timestamp, entry.is_filler()));
            cursor = Some(position);
            next_ts = entry.timestamp.checked_add(1).unwrap();
        }

        let mut shared_forward = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some(found) = reader
            .next_entry_at_or_after(next_ts, 102, cursor.as_ref(), IndexCursorSpec::all())
            .unwrap()
        {
            let guard = found
                .position
                .segment
                .lock_checked_entry(found.entry.timestamp)
                .unwrap()
                .unwrap();
            assert_eq!(guard.entry(), &found.entry);
            shared_forward.push((found.entry.timestamp, found.entry.is_filler()));
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_add(1).unwrap();
        }
        assert_eq!(
            legacy_forward,
            vec![(100, false), (101, true), (102, false)]
        );
        assert_eq!(shared_forward, legacy_forward);

        let mut legacy_reverse = Vec::new();
        let mut cursor = None;
        let mut next_ts = 102;
        while let Some((position, entry)) = idx
            .next_query_entry_at_or_before(100, next_ts, cursor.as_ref())
            .unwrap()
        {
            legacy_reverse.push((entry.timestamp, entry.is_filler()));
            cursor = Some(position);
            next_ts = entry.timestamp.checked_sub(1).unwrap();
        }

        let mut shared_reverse = Vec::new();
        let mut cursor = None;
        let mut next_ts = 102;
        while let Some(found) = reader
            .next_entry_at_or_before(100, next_ts, cursor.as_ref(), IndexCursorSpec::all())
            .unwrap()
        {
            shared_reverse.push((found.entry.timestamp, found.entry.is_filler()));
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_sub(1).unwrap();
        }
        assert_eq!(
            legacy_reverse,
            vec![(102, false), (101, true), (100, false)]
        );
        assert_eq!(shared_reverse, legacy_reverse);

        let mut visible_forward = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some(found) = reader
            .next_entry_at_or_after(next_ts, 102, cursor.as_ref(), IndexCursorSpec::visible())
            .unwrap()
        {
            visible_forward.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_add(1).unwrap();
        }
        assert_eq!(visible_forward, vec![100, 102]);

        let mut visible_reverse = Vec::new();
        let mut cursor = None;
        let mut next_ts = 102;
        while let Some(found) = reader
            .next_entry_at_or_before(100, next_ts, cursor.as_ref(), IndexCursorSpec::visible())
            .unwrap()
        {
            visible_reverse.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_sub(1).unwrap();
        }
        assert_eq!(visible_reverse, vec![102, 100]);

        let filter = compiled_u8_eq(0);
        let mut filtered_forward = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some(found) = reader
            .next_entry_at_or_after(
                next_ts,
                102,
                cursor.as_ref(),
                IndexCursorSpec::filtered(&filter),
            )
            .unwrap()
        {
            filtered_forward.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_add(1).unwrap();
        }
        assert_eq!(filtered_forward, vec![100, 102]);

        let mut filtered_reverse = Vec::new();
        let mut cursor = None;
        let mut next_ts = 102;
        while let Some(found) = reader
            .next_entry_at_or_before(
                100,
                next_ts,
                cursor.as_ref(),
                IndexCursorSpec::filtered(&filter),
            )
            .unwrap()
        {
            filtered_reverse.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_sub(1).unwrap();
        }
        assert_eq!(filtered_reverse, vec![102, 100]);
    }

    #[test]
    fn shared_cursor_continuous_skips_fillers_and_respects_exact_bounds() {
        let sub = fresh_subdir("shared_cursor_continuous_fillers");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, true, 1).unwrap();
        idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            None,
            100,
            1_000,
            0,
            Some(&[1]),
            None,
        )
        .unwrap();
        idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            Some(100),
            103,
            1_030,
            0,
            Some(&[2]),
            None,
        )
        .unwrap();
        idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
            Some(103),
            107,
            1_070,
            0,
            Some(&[1]),
            None,
        )
        .unwrap();
        let reader = idx.reader();
        assert_eq!(reader.base_timestamp().unwrap(), Some(100));

        let mut visible = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some(found) = reader
            .next_entry_at_or_after(next_ts, 107, cursor.as_ref(), IndexCursorSpec::visible())
            .unwrap()
        {
            visible.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_add(1).unwrap();
        }
        assert_eq!(visible, vec![100, 103, 107]);

        let filter = compiled_u8_eq(1);
        let mut filtered_forward = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some(found) = reader
            .next_entry_at_or_after(
                next_ts,
                107,
                cursor.as_ref(),
                IndexCursorSpec::filtered(&filter),
            )
            .unwrap()
        {
            filtered_forward.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_add(1).unwrap();
        }
        assert_eq!(filtered_forward, vec![100, 107]);

        let mut filtered_reverse = Vec::new();
        let mut cursor = None;
        let mut next_ts = 107;
        while let Some(found) = reader
            .next_entry_at_or_before(
                100,
                next_ts,
                cursor.as_ref(),
                IndexCursorSpec::filtered(&filter),
            )
            .unwrap()
        {
            filtered_reverse.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_sub(1).unwrap();
        }
        assert_eq!(filtered_reverse, vec![107, 100]);

        let exact = reader
            .next_entry_at_or_after(103, 103, None, IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(exact.entry.timestamp, 103);
        assert!(reader
            .next_entry_at_or_after(101, 102, None, IndexCursorSpec::visible())
            .unwrap()
            .is_none());
        let exact_reverse = reader
            .next_entry_at_or_before(103, 103, None, IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(exact_reverse.entry.timestamp, 103);
    }

    #[test]
    fn shared_cursor_batches_continue_across_segments_with_bounded_limits() {
        let sub = fresh_subdir("shared_cursor_batches_across_segments");
        let size = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for timestamp in [100, 200, 300, 400, 500, 600] {
            idx.add_entry(timestamp, timestamp as u64 * 10, 0).unwrap();
        }
        assert!(idx.total_len() >= 2);
        let reader = idx.reader();

        let first = reader
            .next_entry_batch_at_or_after(100, 600, None, IndexCursorSpec::visible(), 2)
            .unwrap();
        assert_eq!(
            first.iter().map(|e| e.entry.timestamp).collect::<Vec<_>>(),
            vec![100, 200]
        );
        for found in &first {
            assert!(found
                .position
                .segment
                .lock_checked_entry(found.entry.timestamp)
                .unwrap()
                .is_some());
        }

        let second = reader
            .next_entry_batch_at_or_after(
                201,
                600,
                Some(&first[1].position),
                IndexCursorSpec::visible(),
                2,
            )
            .unwrap();
        assert_eq!(
            second.iter().map(|e| e.entry.timestamp).collect::<Vec<_>>(),
            vec![300, 400]
        );

        let third = reader
            .next_entry_batch_at_or_after(
                401,
                600,
                Some(&second[1].position),
                IndexCursorSpec::visible(),
                2,
            )
            .unwrap();
        assert_eq!(
            third.iter().map(|e| e.entry.timestamp).collect::<Vec<_>>(),
            vec![500, 600]
        );

        let exhausted = reader
            .next_entry_batch_at_or_after(
                601,
                600,
                Some(&third[1].position),
                IndexCursorSpec::visible(),
                2,
            )
            .unwrap();
        assert!(exhausted.is_empty());

        let reverse_first = reader
            .next_entry_batch_at_or_before(100, 600, None, IndexCursorSpec::visible(), 2)
            .unwrap();
        assert_eq!(
            reverse_first
                .iter()
                .map(|e| e.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![600, 500]
        );
        let reverse_second = reader
            .next_entry_batch_at_or_before(
                100,
                499,
                Some(&reverse_first[1].position),
                IndexCursorSpec::visible(),
                2,
            )
            .unwrap();
        assert_eq!(
            reverse_second
                .iter()
                .map(|e| e.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![400, 300]
        );
        let reverse_third = reader
            .next_entry_batch_at_or_before(
                100,
                299,
                Some(&reverse_second[1].position),
                IndexCursorSpec::visible(),
                2,
            )
            .unwrap();
        assert_eq!(
            reverse_third
                .iter()
                .map(|e| e.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![200, 100]
        );

        assert!(reader
            .next_entry_batch_at_or_after(100, 600, None, IndexCursorSpec::visible(), 0)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn shared_cursor_handles_i64_timestamp_extremes() {
        let sub = fresh_subdir("shared_cursor_i64_extremes");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for timestamp in [i64::MIN, 0, i64::MAX] {
            idx.add_entry(timestamp, 1_000, 0).unwrap();
        }
        let reader = idx.reader();

        let forward = reader
            .next_entry_batch_at_or_after(i64::MIN, i64::MAX, None, IndexCursorSpec::visible(), 10)
            .unwrap();
        assert_eq!(
            forward
                .iter()
                .map(|e| e.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![i64::MIN, 0, i64::MAX]
        );

        let reverse = reader
            .next_entry_batch_at_or_before(i64::MIN, i64::MAX, None, IndexCursorSpec::visible(), 10)
            .unwrap();
        assert_eq!(
            reverse
                .iter()
                .map(|e| e.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![i64::MAX, 0, i64::MIN]
        );

        let single = reader
            .next_entry_at_or_after(i64::MIN, i64::MIN, None, IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(single.entry.timestamp, i64::MIN);
        let single_reverse = reader
            .next_entry_at_or_before(i64::MAX, i64::MAX, None, IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(single_reverse.entry.timestamp, i64::MAX);
    }

    #[test]
    fn checked_guard_index_data_and_matches_filter_contract() {
        let sub = fresh_subdir("checked_guard_index_data_filter");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 7u8), (101, 9), (102, 7)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }
        idx.find_and_delete_entry(101).unwrap();
        let reader = idx.reader();

        let pinned = reader.pin_entry(100).unwrap().unwrap();
        let guard = pinned.reader.lock_checked_entry(100).unwrap().unwrap();
        assert_eq!(guard.index_data().unwrap(), vec![7u8]);
        assert!(guard.matches_filter(&compiled_u8_eq(7)).unwrap());
        assert!(!guard.matches_filter(&compiled_u8_eq(9)).unwrap());

        let wrong_width = CompiledIndexFilter::compile(
            &vec![("<B0".to_string(), crate::IndexFilterValue::U64(7))],
            2,
        )
        .unwrap();
        let err = guard.matches_filter(&wrong_width).unwrap_err();
        assert!(format!("{err}").contains("width"), "err: {err}");
        assert!(matches!(err, TmslError::InvalidData(_)));

        let filler = reader.pin_entry(101).unwrap().unwrap();
        let filler_guard = filler.reader.lock_checked_entry(101).unwrap().unwrap();
        assert!(filler_guard.entry().is_filler());
        assert_eq!(filler_guard.index_data().unwrap(), vec![0u8]);
        assert!(!filler_guard.matches_filter(&compiled_u8_eq(0)).unwrap());
    }

    #[test]
    fn index_reader_pin_entry_fails_fast_after_idle_close() {
        let sub = fresh_subdir("pin_entry_fails_fast_closed_mapping");
        let size = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let reader = idx.reader();

        super::test_hooks::arm_pin_after_open_pause(100);
        let result = std::thread::scope(|scope| {
            let pin = scope.spawn(|| reader.pin_entry(100));
            super::test_hooks::wait_pin_after_open_pause_reached();
            let close_result = idx.idle_close_all();
            let open_after_close = idx.open_len();
            super::test_hooks::release_pin_after_open_pause();
            let pin_result = pin.join().unwrap();
            close_result.unwrap();
            assert_eq!(open_after_close, 0);
            pin_result
        });
        super::test_hooks::clear_pin_after_open_pause();

        let err = match result {
            Err(err) => err,
            Ok(_) => panic!("closed mapping must fail without reopening"),
        };
        assert!(
            matches!(err, TmslError::MmapError(ref msg) if msg == "index segment closed"),
            "err: {err}"
        );
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 1);
    }

    #[test]
    fn index_reader_pin_entry_surfaces_open_io_error() {
        let sub = fresh_subdir("pin_entry_open_io_error");
        let size = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let path = segment_path(&idx, 100);
        fs::remove_file(&path).unwrap();
        let reader = idx.reader();

        let err = match reader.pin_entry(100) {
            Err(err) => err,
            Ok(_) => panic!("missing segment file must surface open error"),
        };
        assert!(matches!(err, TmslError::Io(_)), "err: {err}");
        assert_eq!(idx.open_len(), 0);
    }

    #[test]
    fn retire_does_not_block_idle_close_all() {
        let sub = fresh_subdir("retire_then_idle_close_all");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for timestamp in [100, 101, 102] {
            idx.add_entry(timestamp, timestamp as u64 * 10, 0).unwrap();
        }
        let reader = idx.reader();
        reader.retire().unwrap();

        idx.idle_close_all().unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 2);
        let err = match reader.pin_entry(100) {
            Err(err) => err,
            Ok(_) => panic!("retired reader must refuse pin"),
        };
        assert!(format!("{err}").contains("retired"), "err: {err}");
    }

    #[test]
    fn close_all_read_only_skips_sync_and_unmaps_every_segment() {
        let sub = fresh_subdir("close_all_read_only_unmaps");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for timestamp in [100, 101, 102] {
            idx.add_entry(timestamp, timestamp as u64 * 10, 0).unwrap();
        }
        let handles: Vec<IndexSegmentHandle> = idx.open_index_segments().collect();
        assert_eq!(handles.len(), 2);
        for handle in &handles {
            handle.write().unwrap().inject_next_sync_failure();
        }
        let reader = idx.reader();

        reader.close_all(true).unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 2);
        for handle in &handles {
            assert!(handle.read().unwrap().mmap.is_none());
        }
        assert!(reader.pin_entry(100).is_err());
        assert!(reader
            .next_entry_at_or_after(100, 102, None, IndexCursorSpec::visible())
            .is_err());
    }

    #[test]
    fn close_all_writable_retains_failed_sync_mapping_until_retry() {
        let sub = fresh_subdir("close_all_writable_sync_failure");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for timestamp in [100, 101, 102] {
            idx.add_entry(timestamp, timestamp as u64 * 10, 0).unwrap();
        }
        let handles: Vec<IndexSegmentHandle> = idx.open_index_segments().collect();
        assert_eq!(handles.len(), 2);
        handles[0].write().unwrap().inject_next_sync_failure();

        let err = idx.close_all(false).unwrap_err();
        assert!(format!("{err}").contains("injected"), "err: {err}");
        assert_eq!(idx.open_len(), 1);
        assert_eq!(idx.closed_len(), 1);
        assert!(handles[0].read().unwrap().mmap.is_some());
        assert!(handles[1].read().unwrap().mmap.is_none());

        // The failed segment retains its mapping and can be closed on retry.
        idx.close_all(false).unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 2);
        for handle in &handles {
            assert!(handle.read().unwrap().mmap.is_none());
        }
    }
    // ─── Ordered forward writer entry ───────────────────────────────────

    #[test]
    fn forward_writer_shares_directory_with_time_index_and_slow_paths() {
        let sub = fresh_subdir("forward_writer_shared_directory");
        let size = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        let reader = idx.reader();
        let mut writer = idx.forward_writer();

        writer
            .publish(None, IndexEntry::new(100, 1_000, 0), None, None)
            .unwrap();
        assert_eq!(idx.find_entry(100).unwrap().unwrap().timestamp, 100);
        assert_eq!(reader.pin_entry(100).unwrap().unwrap().entry.timestamp, 100);

        // A slow-path write on the original TimeIndex stays visible to the
        // writer because both share the same real directory.
        idx.add_entry(200, 2_000, 0).unwrap();
        writer
            .publish(Some(200), IndexEntry::new(300, 3_000, 0), None, None)
            .unwrap();
        assert_eq!(idx.find_entry(300).unwrap().unwrap().timestamp, 300);
        assert_eq!(idx.total_len(), 1);
    }

    #[test]
    fn forward_writer_continuous_base_and_fillers_use_shared_directory() {
        let sub = fresh_subdir("forward_writer_continuous_base");
        let size = index_data_segment_capacity_size(8, 1);
        let idx = TimeIndex::new(&sub, size, size, true, 1).unwrap();
        let reader = idx.reader();
        let mut writer = idx.forward_writer();

        writer
            .publish(None, IndexEntry::new(100, 1_000, 0), Some(&[1]), None)
            .unwrap();
        assert_eq!(reader.base_timestamp().unwrap(), Some(100));
        // The legacy mirror is not a production fact source for the writer.
        assert_eq!(idx.base_timestamp, None);

        writer
            .publish(Some(100), IndexEntry::new(104, 1_040, 0), Some(&[2]), None)
            .unwrap();
        assert_eq!(reader.base_timestamp().unwrap(), Some(100));
        assert_eq!(idx.base_timestamp, None);
        let filler = reader.pin_entry(102).unwrap().unwrap();
        assert!(filler.entry.is_filler());
        let real = reader.pin_entry(104).unwrap().unwrap();
        assert!(!real.entry.is_filler());
        let guard = real.reader.lock_checked_entry(104).unwrap().unwrap();
        assert_eq!(guard.index_data().unwrap(), vec![2u8]);

        let mut visible = Vec::new();
        let mut cursor = None;
        let mut next_ts = 100;
        while let Some(found) = reader
            .next_entry_at_or_after(next_ts, 104, cursor.as_ref(), IndexCursorSpec::visible())
            .unwrap()
        {
            visible.push(found.entry.timestamp);
            cursor = Some(found.position.clone());
            next_ts = found.entry.timestamp.checked_add(1).unwrap();
        }
        assert_eq!(visible, vec![100, 104]);
    }

    #[test]
    fn forward_writer_forwards_archive_sink_on_segment_rotation() {
        let sub = fresh_subdir("forward_writer_archive_sink");
        let size = segment_capacity_size(2);
        let idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        let mut writer = idx.forward_writer();
        let mut sink = CaptureArchivedRangeSink::default();

        writer
            .publish(None, IndexEntry::new(100, 1_000, 0), None, None)
            .unwrap();
        writer
            .publish(Some(100), IndexEntry::new(200, 2_000, 0), None, None)
            .unwrap();
        writer
            .publish(
                Some(200),
                IndexEntry::new(300, 3_000, 0),
                None,
                Some(&mut sink),
            )
            .unwrap();
        assert!(
            sink.calls.iter().any(|range| range.is_some()),
            "segment rotation must notify archive sink, calls: {:?}",
            sink.calls
        );
    }

    #[test]
    fn forward_writer_pure_validation_errors_keep_writer_usable() {
        let sub = fresh_subdir("forward_writer_pure_errors");
        let size = index_data_segment_capacity_size(4, 1);
        let idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        let mut writer = idx.forward_writer();

        let err = writer
            .publish(None, IndexEntry::new(100, 1_000, 0), Some(&[1, 2]), None)
            .unwrap_err();
        assert!(format!("{err}").contains("index data length"), "err: {err}");

        writer
            .publish(None, IndexEntry::new(100, 1_000, 0), Some(&[1]), None)
            .unwrap();
        let err = writer
            .publish(Some(100), IndexEntry::new(100, 1_001, 0), Some(&[1]), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("previous committed"),
            "err: {err}"
        );

        // Sparse ordering against the materialized directory state is also a
        // pure rejection and does not poison the writer.
        let err = writer
            .publish(None, IndexEntry::new(100, 1_001, 0), Some(&[1]), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("greater than latest"),
            "err: {err}"
        );

        writer
            .publish(Some(100), IndexEntry::new(200, 2_000, 0), Some(&[2]), None)
            .unwrap();
        assert_eq!(idx.find_entry(200).unwrap().unwrap().timestamp, 200);
    }

    #[test]
    fn forward_writer_continuous_previous_without_base_does_not_mutate_base() {
        let sub = fresh_subdir("forward_writer_continuous_prev_no_base");
        let size = segment_capacity_size(4);
        let idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        let reader = idx.reader();
        let mut writer = idx.forward_writer();

        let err = writer
            .publish(Some(100), IndexEntry::new(200, 2_000, 0), None, None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("before continuous index base"),
            "err: {err}"
        );
        assert_eq!(reader.base_timestamp().unwrap(), None);

        writer
            .publish(None, IndexEntry::new(100, 1_000, 0), None, None)
            .unwrap();
        assert_eq!(reader.base_timestamp().unwrap(), Some(100));
    }

    // ─── IndexReader range skip / count / for_each ───────────────────────

    fn skip_visible_cursor_reference(
        idx: &mut TimeIndex,
        start: i64,
        end: i64,
        count: usize,
        reverse: bool,
        filter: Option<&CompiledIndexFilter>,
    ) -> Result<Option<i64>> {
        if start > end {
            return Ok(None);
        }
        if count == 0 {
            return Ok(Some(if reverse { end } else { start }));
        }

        let mut skipped = 0usize;
        let mut cursor = None;
        let mut bound = if reverse { end } else { start };
        loop {
            let next = match (reverse, filter) {
                (false, Some(filter)) => {
                    idx.next_filtered_query_entry_at_or_after(bound, end, cursor.as_ref(), filter)?
                }
                (true, Some(filter)) => idx.next_filtered_query_entry_at_or_before(
                    start,
                    bound,
                    cursor.as_ref(),
                    filter,
                )?,
                (false, None) => idx.next_query_entry_at_or_after(bound, end, cursor.as_ref())?,
                (true, None) => idx.next_query_entry_at_or_before(start, bound, cursor.as_ref())?,
            };
            let Some((position, entry)) = next else {
                return Ok(None);
            };
            cursor = Some(position);
            bound = if reverse {
                match entry.timestamp.checked_sub(1) {
                    Some(previous) => previous,
                    None => return Ok(None),
                }
            } else {
                match entry.timestamp.checked_add(1) {
                    Some(next) => next,
                    None => return Ok(None),
                }
            };
            if entry.is_filler() {
                continue;
            }
            skipped += 1;
            if skipped == count {
                return Ok(Some(bound));
            }
        }
    }

    fn assert_skip_visible_matches_cursor_reference(
        idx: &mut TimeIndex,
        start: i64,
        end: i64,
        filter: Option<&CompiledIndexFilter>,
    ) {
        let reader = idx.reader();
        for reverse in [false, true] {
            for count in 0..=8 {
                let expected =
                    skip_visible_cursor_reference(idx, start, end, count, reverse, filter).unwrap();
                let actual = reader
                    .skip_visible(start, end, count, reverse, filter)
                    .unwrap();
                assert_eq!(
                    actual,
                    expected,
                    "skip start={start} end={end} count={count} reverse={reverse} filtered={}",
                    filter.is_some()
                );
            }
        }
    }

    #[test]
    fn index_reader_skip_visible_matches_cursor_reference_sparse_and_filtered() {
        let sub = fresh_subdir("reader_skip_visible_sparse");
        let size = index_data_segment_capacity_size(3, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for ts in 100..=110 {
            add_u8_index_data_entry(&mut idx, ts, if ts % 2 == 0 { 1 } else { 2 });
        }
        idx.find_and_delete_entry(102).unwrap();
        idx.find_and_delete_entry(107).unwrap();
        assert!(idx.total_len() > 1);

        let filter = compiled_u8_eq(1);
        for filter_opt in [None, Some(&filter)] {
            for (start, end) in [
                (0, 200),
                (100, 110),
                (102, 107),
                (103, 105),
                (110, 110),
                (99, 100),
                (200, 300),
                (111, 100),
            ] {
                assert_skip_visible_matches_cursor_reference(&mut idx, start, end, filter_opt);
            }
        }
    }

    #[test]
    fn index_reader_skip_visible_matches_cursor_reference_continuous_fillers() {
        let sub = fresh_subdir("reader_skip_visible_continuous");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, true, 1).unwrap();
        let mut previous = None;
        for (ts, value) in [(100, 1u8), (101, 2), (105, 1), (110, 2)] {
            idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                previous,
                ts,
                ts as u64 * 10,
                0,
                Some(&[value]),
                None,
            )
            .unwrap();
            previous = Some(ts);
        }
        idx.find_and_delete_entry(101).unwrap();
        assert!(idx.total_len() > 1);

        let filter = compiled_u8_eq(1);
        for filter_opt in [None, Some(&filter)] {
            for (start, end) in [
                (0, 200),
                (100, 110),
                (101, 105),
                (102, 104),
                (105, 105),
                (110, 110),
                (200, 300),
                (111, 100),
            ] {
                assert_skip_visible_matches_cursor_reference(&mut idx, start, end, filter_opt);
            }
        }
    }

    #[test]
    fn index_reader_skip_visible_handles_timestamp_extremes() {
        let sub = fresh_subdir("reader_skip_visible_extremes");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for (index, timestamp) in [i64::MIN, 0, i64::MAX].into_iter().enumerate() {
            idx.add_entry(timestamp, 1_000 + index as u64, 0).unwrap();
        }
        let reader = idx.reader();

        assert_eq!(
            reader
                .skip_visible(i64::MIN, i64::MAX, 1, false, None)
                .unwrap(),
            Some(i64::MIN + 1)
        );
        assert_eq!(
            reader
                .skip_visible(i64::MAX, i64::MAX, 1, false, None)
                .unwrap(),
            None
        );
        assert_eq!(
            reader
                .skip_visible(i64::MIN, i64::MAX, 1, true, None)
                .unwrap(),
            Some(i64::MAX - 1)
        );
        assert_eq!(
            reader
                .skip_visible(i64::MIN, i64::MIN, 1, true, None)
                .unwrap(),
            None
        );
        assert_eq!(
            reader
                .skip_visible(i64::MIN, i64::MAX, 0, false, None)
                .unwrap(),
            Some(i64::MIN)
        );
        assert_eq!(
            reader
                .skip_visible(i64::MIN, i64::MAX, 0, true, None)
                .unwrap(),
            Some(i64::MAX)
        );
        assert_eq!(
            reader
                .skip_visible(i64::MAX, i64::MIN, 0, false, None)
                .unwrap(),
            None
        );
    }

    #[test]
    fn index_reader_count_and_for_each_visible_match_time_index_scans() {
        let sub = fresh_subdir("reader_count_for_each_sparse");
        let size = index_data_segment_capacity_size(3, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for ts in 100..=110 {
            add_u8_index_data_entry(&mut idx, ts, if ts % 2 == 0 { 1 } else { 2 });
        }
        idx.find_and_delete_entry(102).unwrap();
        idx.find_and_delete_entry(107).unwrap();
        let reader = idx.reader();
        let filter = compiled_u8_eq(1);

        for filter_opt in [None, Some(&filter)] {
            for (start, end) in [
                (0, 200),
                (100, 110),
                (102, 107),
                (103, 105),
                (110, 110),
                (200, 300),
                (111, 100),
            ] {
                let expected_count = idx
                    .count_visible_entries_in_range(start, end, filter_opt)
                    .unwrap();
                assert_eq!(
                    reader.count_visible(start, end, filter_opt).unwrap(),
                    expected_count,
                    "count start={start} end={end} filtered={}",
                    filter_opt.is_some()
                );

                let mut expected_entries = Vec::new();
                match filter_opt {
                    Some(filter) => idx
                        .for_each_visible_filtered_entry_in_range(start, end, filter, |entry, _| {
                            expected_entries.push(entry);
                            Ok(())
                        })
                        .unwrap(),
                    None => idx
                        .for_each_visible_entry_in_range(start, end, |entry| {
                            expected_entries.push(entry);
                            Ok(())
                        })
                        .unwrap(),
                }
                let mut actual = Vec::new();
                reader
                    .for_each_visible(start, end, filter_opt, |entry| {
                        actual.push(entry);
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(
                    actual,
                    expected_entries,
                    "for_each start={start} end={end} filtered={}",
                    filter_opt.is_some()
                );
            }
        }

        let err = reader
            .for_each_visible(100, 110, None, |_| {
                Err(TmslError::InvalidData("visitor stop".into()))
            })
            .unwrap_err();
        assert!(format!("{err}").contains("visitor stop"), "err: {err}");

        let wrong_width = CompiledIndexFilter::compile(
            &vec![("<B0".to_string(), crate::IndexFilterValue::U64(1))],
            2,
        )
        .unwrap();
        for err in [
            reader
                .count_visible(100, 110, Some(&wrong_width))
                .unwrap_err(),
            reader
                .for_each_visible(100, 110, Some(&wrong_width), |_| Ok(()))
                .unwrap_err(),
            reader
                .skip_visible(100, 110, 1, false, Some(&wrong_width))
                .unwrap_err(),
        ] {
            assert!(format!("{err}").contains("width"), "err: {err}");
            assert!(matches!(err, TmslError::InvalidData(_)));
        }
    }

    #[test]
    fn index_reader_count_and_for_each_visible_continuous_fillers_and_filters() {
        let sub = fresh_subdir("reader_count_for_each_continuous");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, true, 1).unwrap();
        let mut previous = None;
        for (ts, value) in [(100, 1u8), (101, 2), (105, 1), (110, 2)] {
            idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                previous,
                ts,
                ts as u64 * 10,
                0,
                Some(&[value]),
                None,
            )
            .unwrap();
            previous = Some(ts);
        }
        idx.find_and_delete_entry(101).unwrap();
        let reader = idx.reader();
        let filter = compiled_u8_eq(1);

        assert_eq!(reader.count_visible(100, 110, None).unwrap(), 3);
        assert_eq!(reader.count_visible(100, 110, Some(&filter)).unwrap(), 2);
        let mut timestamps = Vec::new();
        reader
            .for_each_visible(100, 110, Some(&filter), |entry| {
                timestamps.push(entry.timestamp);
                Ok(())
            })
            .unwrap();
        assert_eq!(timestamps, vec![100, 105]);
    }

    #[test]
    fn index_reader_range_scan_opens_each_segment_once() {
        let sub = fresh_subdir("reader_range_scan_segment_access");
        let size = segment_capacity_size(3);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for ts in 100..=110 {
            idx.add_entry(ts, ts as u64 * 10, 0).unwrap();
        }
        assert!(idx.total_len() > 1);
        let segments = idx.total_len();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let reader = idx.reader();

        super::test_hooks::reset_cold_open_starts();
        super::test_hooks::reset_index_segment_accesses();
        assert_eq!(reader.count_visible(100, 110, None).unwrap(), 11);
        assert_eq!(super::test_hooks::cold_open_starts(), segments);
        assert_eq!(super::test_hooks::index_segment_accesses(), segments);

        super::test_hooks::reset_index_segment_accesses();
        let mut visited = 0usize;
        reader
            .for_each_visible(100, 110, None, |_| {
                visited += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(visited, 11);
        assert_eq!(super::test_hooks::index_segment_accesses(), segments);
    }

    #[test]
    fn retired_empty_index_point_lookups_are_noop() {
        for continuous in [false, true] {
            let mode = if continuous { "continuous" } else { "sparse" };
            let sub = fresh_subdir(&format!("retired_empty_point_{mode}"));
            let size = segment_capacity_size(2);
            let idx = TimeIndex::new(&sub, size, size, continuous, 0).unwrap();
            let reader = idx.reader();
            reader.retire().unwrap();

            assert!(reader.pin_entry(100).unwrap().is_none());
            assert!(reader.point_segment(100).unwrap().is_none());
            assert!(idx.find_entry(100).unwrap().is_none());
            assert!(idx.find_entry_with_index_data(100).unwrap().is_none());
            assert!(idx
                .find_visible_entry_with_index_data(100)
                .unwrap()
                .is_none());
        }
    }

    #[test]
    fn retired_metadata_segment_calculations_succeed_in_both_flows() {
        let sparse_sub = fresh_subdir("retired_metadata_sparse");
        let size = segment_capacity_size(2);
        let mut sparse = TimeIndex::new(&sparse_sub, size, size, false, 0).unwrap();
        sparse.add_entry(100, 1_000, 0).unwrap();
        let sparse_reader = sparse.reader();
        sparse_reader.retire().unwrap();
        assert_eq!(
            sparse_reader.point_lookup_segment_start(100).unwrap(),
            Some(100)
        );
        assert_eq!(
            sparse.point_lookup_segment_start(100, false).unwrap(),
            Some(100)
        );
        assert_eq!(sparse.segment_start_candidate_for_ts(100), Some(100));

        let continuous_sub = fresh_subdir("retired_metadata_continuous");
        let mut continuous = TimeIndex::new(&continuous_sub, size, size, true, 0).unwrap();
        continuous.add_entry(100, 1_000, 0).unwrap();
        let continuous_reader = continuous.reader();
        continuous_reader.retire().unwrap();
        assert_eq!(continuous_reader.segment_start_for(100).unwrap(), 100);
        assert_eq!(
            continuous_reader.point_lookup_segment_start(100).unwrap(),
            Some(100)
        );
        assert_eq!(
            continuous.point_lookup_segment_start(100, true).unwrap(),
            Some(100)
        );
        assert_eq!(continuous.segment_start_for(100).unwrap(), 100);
        assert_eq!(continuous.entry_index_for(101).unwrap(), 1);
    }

    #[test]
    fn retired_reader_read_mapped_rejects_stale_reader() {
        let sub = fresh_subdir("retired_stale_reader");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let reader = idx.reader();
        let pinned = reader.pin_entry(100).unwrap().expect("entry pinned");
        reader.retire().unwrap();

        for err in [
            pinned.reader.start_timestamp().unwrap_err(),
            pinned.reader.find_exact(100, false).unwrap_err(),
            pinned
                .reader
                .find_visible_entry_with_index_data(100, false)
                .unwrap_err(),
        ] {
            assert!(format!("{err}").contains("retired"), "err: {err}");
        }
    }

    #[test]
    fn index_reader_range_methods_allow_noop_paths_but_reject_mapped_range_after_retire() {
        let sub = fresh_subdir("reader_range_retired");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        let reader = idx.reader();
        reader.retire().unwrap();

        // No-op paths that do not touch a mapped segment return normally.
        assert_eq!(reader.count_visible(0, 0, None).unwrap(), 0);
        assert_eq!(reader.count_visible(10, 5, None).unwrap(), 0);
        reader.for_each_visible(0, 0, None, |_| Ok(())).unwrap();
        reader
            .for_each_visible(10, 5, None, |_| panic!("empty range must not visit"))
            .unwrap();
        assert_eq!(reader.skip_visible(0, 0, 0, false, None).unwrap(), Some(0));
        assert_eq!(reader.skip_visible(0, 0, 0, true, None).unwrap(), Some(0));
        assert_eq!(reader.skip_visible(10, 5, 1, false, None).unwrap(), None);
        assert_eq!(reader.skip_visible(10, 5, 1, true, None).unwrap(), None);
        assert!(reader
            .next_entry_at_or_after(10, 5, None, IndexCursorSpec::all())
            .unwrap()
            .is_none());
        assert!(reader
            .next_entry_at_or_before(10, 5, None, IndexCursorSpec::all())
            .unwrap()
            .is_none());
        assert!(reader
            .next_entry_batch_at_or_after(100, 100, None, IndexCursorSpec::all(), 0)
            .unwrap()
            .is_empty());
        assert!(reader
            .next_entry_batch_at_or_before(100, 100, None, IndexCursorSpec::all(), 0)
            .unwrap()
            .is_empty());

        // Any path that resolves the mapped segment still fails with retired.
        for err in [
            reader.count_visible(100, 100, None).unwrap_err(),
            reader
                .for_each_visible(100, 100, None, |_| Ok(()))
                .unwrap_err(),
            reader.skip_visible(100, 100, 1, false, None).unwrap_err(),
            idx.find_entry(100).unwrap_err(),
        ] {
            assert!(format!("{err}").contains("retired"), "err: {err}");
        }
        assert!(matches!(
            reader.next_entry_at_or_after(100, 100, None, IndexCursorSpec::all()),
            Err(TmslError::InvalidData(_))
        ));
    }
    // ─── Batch cursor, checked position and eager-scan helpers ───────────

    fn collect_forward_single_step(
        reader: &IndexReader,
        start: i64,
        end: i64,
        spec: IndexCursorSpec<'_>,
    ) -> Vec<(i64, bool, IndexEntryPosition, u64)> {
        let mut output = Vec::new();
        let mut cursor = None;
        let mut scan_start = start;
        while scan_start <= end {
            let Some(found) = reader
                .next_entry_at_or_after(scan_start, end, cursor.as_ref(), spec)
                .unwrap()
            else {
                break;
            };
            let timestamp = found.entry.timestamp;
            output.push((
                timestamp,
                found.entry.is_filler(),
                found.position.clone(),
                found.entry.block_offset,
            ));
            cursor = Some(found.position);
            match timestamp.checked_add(1) {
                Some(next) if next <= end => scan_start = next,
                _ => break,
            }
        }
        output
    }

    fn collect_forward_batches(
        reader: &IndexReader,
        start: i64,
        end: i64,
        spec: IndexCursorSpec<'_>,
        limit: usize,
    ) -> Vec<(i64, bool, IndexEntryPosition, u64)> {
        let mut output = Vec::new();
        let mut cursor = None;
        let mut scan_start = start;
        while scan_start <= end {
            let batch = reader
                .next_entry_batch_at_or_after(scan_start, end, cursor.as_ref(), spec, limit)
                .unwrap();
            let Some(last) = batch.last() else {
                break;
            };
            let last_timestamp = last.entry.timestamp;
            cursor = Some(last.position.clone());
            output.extend(batch.into_iter().map(|entry| {
                (
                    entry.entry.timestamp,
                    entry.entry.is_filler(),
                    entry.position,
                    entry.entry.block_offset,
                )
            }));
            match last_timestamp.checked_add(1) {
                Some(next) if next <= end => scan_start = next,
                _ => break,
            }
        }
        output
    }

    #[test]
    fn shared_cursor_batch_forward_matches_single_step_sparse_and_filtered() {
        let sub = fresh_subdir("shared_cursor_batch_sparse_parity");
        let size = index_data_segment_capacity_size(3, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for ts in 100..=110 {
            add_u8_index_data_entry(&mut idx, ts, if ts % 2 == 0 { 1 } else { 2 });
        }
        idx.find_and_delete_entry(102).unwrap();
        idx.find_and_delete_entry(107).unwrap();
        assert!(idx.total_len() > 1);
        let reader = idx.reader();
        let filter = compiled_u8_eq(1);
        let specs = [
            IndexCursorSpec::all(),
            IndexCursorSpec::visible(),
            IndexCursorSpec::filtered(&filter),
        ];
        for spec in specs {
            for (start, end) in [
                (0, 200),
                (100, 110),
                (102, 107),
                (103, 105),
                (110, 110),
                (99, 100),
                (200, 300),
                (111, 100),
            ] {
                let expected = collect_forward_single_step(&reader, start, end, spec);
                for limit in [1, 2, 3, 100] {
                    let actual = collect_forward_batches(&reader, start, end, spec, limit);
                    assert_eq!(
                        actual,
                        expected,
                        "batch parity start={start} end={end} limit={limit} visible={} filtered={}",
                        spec.visible_only,
                        spec.filter.is_some()
                    );
                }
                assert!(reader
                    .next_entry_batch_at_or_after(start, end, None, spec, 0)
                    .unwrap()
                    .is_empty());
            }
        }
    }

    #[test]
    fn shared_cursor_batch_forward_matches_single_step_continuous_fillers() {
        let sub = fresh_subdir("shared_cursor_batch_continuous_parity");
        let size = index_data_segment_capacity_size(4, 1);
        let mut idx = TimeIndex::new(&sub, size, size, true, 1).unwrap();
        let mut previous = None;
        for (ts, value) in [(100, 1u8), (101, 2), (105, 1), (110, 2)] {
            idx.add_sparse_continuous_entry_with_index_data_and_archived_range_sink(
                previous,
                ts,
                ts as u64 * 10,
                0,
                Some(&[value]),
                None,
            )
            .unwrap();
            previous = Some(ts);
        }
        idx.find_and_delete_entry(101).unwrap();
        assert!(idx.total_len() > 1);
        let reader = idx.reader();
        let filter = compiled_u8_eq(1);
        let specs = [
            IndexCursorSpec::all(),
            IndexCursorSpec::visible(),
            IndexCursorSpec::filtered(&filter),
        ];
        for spec in specs {
            for (start, end) in [
                (0, 200),
                (100, 110),
                (101, 105),
                (102, 104),
                (105, 105),
                (110, 110),
                (200, 300),
                (111, 100),
            ] {
                let expected = collect_forward_single_step(&reader, start, end, spec);
                for limit in [1, 2, 3, 100] {
                    let actual = collect_forward_batches(&reader, start, end, spec, limit);
                    assert_eq!(
                        actual, expected,
                        "continuous batch parity start={start} end={end} limit={limit} visible={} filtered={}",
                        spec.visible_only,
                        spec.filter.is_some()
                    );
                }
            }
        }
    }

    #[test]
    fn shared_cursor_batch_forward_handles_extremes_and_stale_cursor() {
        let sub = fresh_subdir("shared_cursor_batch_extremes");
        let size = segment_capacity_size(2);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for timestamp in [i64::MIN, 0, i64::MAX] {
            idx.add_entry(timestamp, 1_000, 0).unwrap();
        }
        let reader = idx.reader();
        let forward = reader
            .next_entry_batch_at_or_after(i64::MIN, i64::MAX, None, IndexCursorSpec::all(), 10)
            .unwrap();
        assert_eq!(
            forward
                .iter()
                .map(|entry| entry.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![i64::MIN, 0, i64::MAX]
        );

        // A stale cursor whose position is out of bounds must fall back to
        // ordinary range resolution instead of erroring.
        let stale_segment = reader.point_segment(0).unwrap().unwrap();
        let stale = IndexEntryPosition {
            segment_start_timestamp: 0,
            entry_index: usize::MAX,
            timestamp: 0,
            segment: stale_segment,
            held_only: false,
        };
        let recovered = reader
            .next_entry_batch_at_or_after(0, i64::MAX, Some(&stale), IndexCursorSpec::visible(), 10)
            .unwrap();
        assert_eq!(
            recovered
                .iter()
                .map(|entry| entry.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![0, i64::MAX]
        );
    }

    #[test]
    fn shared_cursor_batch_forward_surfaces_malformed_slots() {
        let sub = fresh_subdir("shared_cursor_batch_malformed");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in 100..=104 {
            add_u8_index_data_entry(&mut idx, timestamp, 0);
        }
        corrupt_slot(&mut idx, 100, 2);
        let reader = idx.reader();
        let filter = compiled_u8_eq(9);
        for spec in [
            IndexCursorSpec::all(),
            IndexCursorSpec::visible(),
            IndexCursorSpec::filtered(&filter),
        ] {
            let err = match reader.next_entry_batch_at_or_after(100, 104, None, spec, 10) {
                Err(err) => err,
                Ok(_) => panic!("malformed slot must surface an error"),
            };
            assert!(format!("{err}").contains("padding"), "err: {err}");
        }

        let sub = fresh_subdir("shared_cursor_batch_malformed_below_start");
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in 100..=104 {
            add_u8_index_data_entry(&mut idx, timestamp, 0);
        }
        corrupt_slot(&mut idx, 100, 0);
        let reader = idx.reader();
        let batch = reader
            .next_entry_batch_at_or_after(103, 104, None, IndexCursorSpec::visible(), 10)
            .unwrap();
        assert_eq!(
            batch
                .iter()
                .map(|entry| entry.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![103, 104]
        );

        let sub = fresh_subdir("shared_cursor_batch_malformed_beyond_range");
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in 100..=104 {
            add_u8_index_data_entry(&mut idx, timestamp, 0);
        }
        corrupt_slot(&mut idx, 100, 4);
        let reader = idx.reader();
        let batch = reader
            .next_entry_batch_at_or_after(100, 102, None, IndexCursorSpec::visible(), 10)
            .unwrap();
        assert_eq!(
            batch
                .iter()
                .map(|entry| entry.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![100, 101, 102]
        );
    }

    #[test]
    fn shared_cursor_batch_forward_fails_fast_after_idle_close() {
        let sub = fresh_subdir("shared_cursor_batch_fails_fast_closed");
        let size = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        for timestamp in [100, 101, 102] {
            idx.add_entry(timestamp, timestamp as u64 * 10, 0).unwrap();
        }
        let reader = idx.reader();

        super::test_hooks::arm_pin_after_open_pause(100);
        let result = std::thread::scope(|scope| {
            let batch = scope.spawn(|| {
                reader.next_entry_batch_at_or_after(100, 102, None, IndexCursorSpec::visible(), 10)
            });
            super::test_hooks::wait_pin_after_open_pause_reached();
            let close_result = idx.idle_close_all();
            let open_after_close = idx.open_len();
            super::test_hooks::release_pin_after_open_pause();
            let batch_result = batch.join().unwrap();
            close_result.unwrap();
            assert_eq!(open_after_close, 0);
            batch_result
        });
        super::test_hooks::clear_pin_after_open_pause();

        let err = match result {
            Err(err) => err,
            Ok(_) => panic!("closed mapping must fail without reopening"),
        };
        assert!(
            matches!(err, TmslError::MmapError(ref msg) if msg == "index segment closed"),
            "err: {err}"
        );
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 1);
    }

    #[test]
    fn checked_point_entry_reads_custom_data_and_matches_filter() {
        let sub = fresh_subdir("checked_point_entry_custom_data");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 7u8), (101, 9), (102, 7)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }
        let reader = idx.reader();
        let filter = compiled_u8_eq(7);
        let segment = reader.point_segment(102).unwrap().unwrap();
        let guard = segment.lock_checked_entry(102).unwrap().unwrap();
        assert_eq!(guard.entry().timestamp, 102);
        assert_eq!(guard.index_data().unwrap(), vec![7u8]);
        assert!(guard.matches_filter(&filter).unwrap());
        assert!(!guard.matches_filter(&compiled_u8_eq(9)).unwrap());
        let wrong_width = CompiledIndexFilter::compile(
            &vec![("<B0".to_string(), crate::IndexFilterValue::U64(7))],
            2,
        )
        .unwrap();
        let err = guard.matches_filter(&wrong_width).unwrap_err();
        assert!(format!("{err}").contains("width"), "err: {err}");
        drop(guard);

        assert!(segment.lock_checked_entry(999).unwrap().is_none());

        // After idle close the owned reader reports the closed mapping.
        idx.idle_close_all().unwrap();
        let err = match segment.lock_checked_entry(102) {
            Err(err) => err,
            Ok(_) => panic!("closed mapping must fail point lookup"),
        };
        assert!(matches!(err, TmslError::MmapError(ref msg) if msg == "index segment closed"));
    }

    #[test]
    fn forward_writer_publish_scans_global_max_once_and_keeps_precedence() {
        let sub = fresh_subdir("forward_writer_publish_max_once");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(200, 2_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let mut writer = idx.forward_writer();

        super::test_hooks::reset_latest_max_scans();
        let err = writer
            .publish(None, IndexEntry::new(300, 3_000, 0), Some(&[1, 2]), None)
            .unwrap_err();
        assert!(format!("{err}").contains("index data length"), "err: {err}");
        assert_eq!(super::test_hooks::latest_max_scans(), 0);

        super::test_hooks::reset_latest_max_scans();
        let err = writer
            .publish(Some(300), IndexEntry::new(300, 3_000, 0), Some(&[1]), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("previous committed"),
            "err: {err}"
        );
        assert_eq!(super::test_hooks::latest_max_scans(), 0);

        super::test_hooks::reset_latest_max_scans();
        let err = writer
            .publish(None, IndexEntry::new(150, 1_500, 0), Some(&[1]), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("greater than latest"),
            "err: {err}"
        );
        assert_eq!(super::test_hooks::latest_max_scans(), 1);

        super::test_hooks::reset_latest_max_scans();
        writer
            .publish(None, IndexEntry::new(300, 3_000, 0), Some(&[1]), None)
            .unwrap();
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            1,
            "sparse forward publish must scan the materialized maximum once"
        );
        assert_eq!(idx.find_entry(300).unwrap().unwrap().timestamp, 300);

        let retired_sub = fresh_subdir("forward_writer_publish_retired_precedence");
        let mut retired = TimeIndex::new(&retired_sub, size, size, false, 1).unwrap();
        retired.add_entry(100, 1_000, 0).unwrap();
        let reader = retired.reader();
        let mut retired_writer = retired.forward_writer();
        reader.retire().unwrap();
        super::test_hooks::reset_latest_max_scans();
        let err = retired_writer
            .publish(None, IndexEntry::new(200, 2_000, 0), Some(&[1]), None)
            .unwrap_err();
        assert!(format!("{err}").contains("retired"), "err: {err}");
        assert_eq!(super::test_hooks::latest_max_scans(), 0);
    }

    #[test]
    fn forward_writer_publish_prevalidated_keeps_non_width_validation() {
        let sub = fresh_subdir("forward_writer_publish_prevalidated");
        let size = index_data_segment_capacity_size(4, 1);
        let idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        let mut writer = idx.forward_writer();

        super::test_hooks::reset_latest_max_scans();
        let err = writer
            .publish_prevalidated(Some(100), IndexEntry::new(100, 1_000, 0), Some(&[1]), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("previous committed"),
            "err: {err}"
        );
        assert_eq!(super::test_hooks::latest_max_scans(), 0);

        super::test_hooks::reset_latest_max_scans();
        writer
            .publish_prevalidated(None, IndexEntry::new(100, 1_000, 0), Some(&[1]), None)
            .unwrap();
        assert_eq!(super::test_hooks::latest_max_scans(), 1);

        super::test_hooks::reset_latest_max_scans();
        let err = writer
            .publish_prevalidated(None, IndexEntry::new(100, 1_100, 0), Some(&[1]), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("greater than latest"),
            "err: {err}"
        );
        assert_eq!(super::test_hooks::latest_max_scans(), 1);
    }

    #[test]
    fn point_lookup_hot_path_uses_single_lock_touch_and_slot_reuse() {
        let sub = fresh_subdir("point_single_lock_slot_reuse");
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for (timestamp, value) in [(100, 7u8), (101, 9), (102, 7)] {
            add_u8_index_data_entry(&mut idx, timestamp, value);
        }
        let stale = stale_segment_instant();
        set_index_segment_accessed_at(&mut idx, 100, stale);
        let reader = idx.reader();
        super::test_hooks::reset_index_segment_reads();
        super::test_hooks::reset_index_segment_accesses();
        super::segment::reset_index_slot_decodes();

        let segment = reader.point_segment(102).unwrap().unwrap();
        assert_eq!(super::test_hooks::index_segment_reads(), 0);
        assert_eq!(super::test_hooks::index_segment_accesses(), 0);
        assert_eq!(super::segment::index_slot_decodes(), 0);
        assert_eq!(index_segment_accessed_at(&idx, 100), stale);

        let guard = segment.lock_checked_entry(102).unwrap().unwrap();
        assert_eq!(super::test_hooks::index_segment_reads(), 1);
        assert_eq!(super::test_hooks::index_segment_accesses(), 1);
        assert_eq!(super::segment::index_slot_decodes(), 1);
        assert_eq!(guard.entry().timestamp, 102);
        assert_eq!(guard.index_data().unwrap(), vec![7u8]);
        let filter = compiled_u8_eq(7);
        assert!(guard.matches_filter(&filter).unwrap());
        assert!(!guard.matches_filter(&compiled_u8_eq(9)).unwrap());
        let wrong_width = CompiledIndexFilter::compile(
            &vec![("<B0".to_string(), crate::IndexFilterValue::U64(7))],
            2,
        )
        .unwrap();
        let err = guard.matches_filter(&wrong_width).unwrap_err();
        assert!(format!("{err}").contains("width"), "err: {err}");
        assert_eq!(super::segment::index_slot_decodes(), 1);
        assert_eq!(super::test_hooks::index_segment_reads(), 1);
        assert_eq!(super::test_hooks::index_segment_accesses(), 1);
        drop(guard);
        assert!(index_segment_accessed_at(&idx, 100) > stale);
    }

    #[test]
    fn point_lookup_cold_open_defers_and_counts_single_access() {
        let sub = fresh_subdir("point_cold_open_single_access");
        let size = segment_capacity_size(4);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let reader = idx.reader();
        super::test_hooks::reset_index_segment_reads();
        super::test_hooks::reset_index_segment_accesses();

        let segment = reader.point_segment(100).unwrap().unwrap();
        assert_eq!(idx.open_len(), 1);
        assert_eq!(super::test_hooks::index_segment_reads(), 0);
        assert_eq!(super::test_hooks::index_segment_accesses(), 0);
        let guard = segment.lock_checked_entry(100).unwrap().unwrap();
        assert_eq!(guard.entry().timestamp, 100);
        assert_eq!(super::test_hooks::index_segment_reads(), 1);
        assert_eq!(super::test_hooks::index_segment_accesses(), 1);
        drop(guard);

        let reader = idx.reader();
        reader.retire().unwrap();
        let segment = reader.point_segment(100).unwrap().unwrap();
        let err = match segment.lock_checked_entry(100) {
            Err(err) => err,
            Ok(_) => panic!("retired segment guard must reject lookup"),
        };
        assert!(format!("{err}").contains("retired"), "err: {err}");
    }

    #[test]
    fn continuous_cursor_uses_grid_arithmetic_and_preserves_held_bounds() {
        let sub = fresh_subdir("continuous_cursor_grid_probes");
        let size = segment_capacity_size(8);
        let mut idx = TimeIndex::new(&sub, size, size, true, 0).unwrap();
        let mut previous = None;
        for (ts, off) in [(100, 1_000u64), (101, 1_010), (105, 1_050)] {
            idx.add_sparse_continuous_entry(previous, ts, off, 0)
                .unwrap();
            previous = Some(ts);
        }
        let reader = idx.reader();
        let first = reader
            .next_entry_at_or_after(100, 105, None, IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(first.entry.timestamp, 100);
        let last = reader
            .next_entry_at_or_before(100, 105, None, IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(last.entry.timestamp, 105);

        super::segment::reset_index_slot_timestamp_probes();
        let next = reader
            .next_entry_at_or_after(100, 105, Some(&first.position), IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(next.entry.timestamp, 101);
        let prev = reader
            .next_entry_at_or_before(100, 105, Some(&last.position), IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(prev.entry.timestamp, 101);

        let batch_forward = reader
            .next_entry_batch_at_or_after(
                100,
                105,
                Some(&first.position),
                IndexCursorSpec::visible(),
                5,
            )
            .unwrap();
        assert_eq!(
            batch_forward
                .iter()
                .map(|found| found.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![101, 105]
        );
        let batch_reverse = reader
            .next_entry_batch_at_or_before(
                100,
                105,
                Some(&last.position),
                IndexCursorSpec::visible(),
                5,
            )
            .unwrap();
        assert_eq!(
            batch_reverse
                .iter()
                .map(|found| found.entry.timestamp)
                .collect::<Vec<_>>(),
            vec![101, 100]
        );
        assert_eq!(
            super::segment::index_slot_timestamp_probes(),
            0,
            "continuous same-segment cursor continuation must use grid arithmetic"
        );

        let overflow_sub = fresh_subdir("continuous_cursor_grid_overflow");
        let mut overflow = TimeIndex::new(&overflow_sub, size, size, true, 0).unwrap();
        overflow
            .add_sparse_continuous_entry(None, i64::MAX, 1_000, 0)
            .unwrap();
        let overflow_reader = overflow.reader();
        let max_entry = overflow_reader
            .next_entry_at_or_after(i64::MAX, i64::MAX, None, IndexCursorSpec::visible())
            .unwrap()
            .unwrap();
        assert_eq!(max_entry.entry.timestamp, i64::MAX);
        assert!(overflow_reader
            .next_entry_at_or_after(
                i64::MAX,
                i64::MAX,
                Some(&max_entry.position),
                IndexCursorSpec::visible(),
            )
            .unwrap()
            .is_none());
    }

    // ─── Filler-fast lazy cursor decoding ────────────────────────────────

    fn filler_dense_sparse_index(name: &str) -> TimeIndex {
        let sub = fresh_subdir(name);
        let size = index_data_segment_capacity_size(16, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in 100..=110 {
            add_u8_index_data_entry(
                &mut idx,
                timestamp,
                if timestamp == 100 || timestamp == 110 {
                    1
                } else {
                    0
                },
            );
        }
        for timestamp in 101..=109 {
            idx.find_and_delete_entry(timestamp).unwrap();
        }
        assert_eq!(segment_wrote_count(&idx, 100), 11);
        idx
    }

    fn collect_reverse_single_step(
        reader: &IndexReader,
        start: i64,
        end: i64,
        spec: IndexCursorSpec<'_>,
    ) -> Vec<(i64, bool, IndexEntryPosition, u64)> {
        let mut output = Vec::new();
        let mut cursor = None;
        let mut scan_end = end;
        while scan_end >= start {
            let Some(found) = reader
                .next_entry_at_or_before(start, scan_end, cursor.as_ref(), spec)
                .unwrap()
            else {
                break;
            };
            let timestamp = found.entry.timestamp;
            output.push((
                timestamp,
                found.entry.is_filler(),
                found.position.clone(),
                found.entry.block_offset,
            ));
            cursor = Some(found.position);
            match timestamp.checked_sub(1) {
                Some(previous) if previous >= start => scan_end = previous,
                _ => break,
            }
        }
        output
    }

    fn corrupt_filler_slot_bytes(
        idx: &mut TimeIndex,
        segment_start: i64,
        entry_index: usize,
        mutate: impl FnOnce(&mut [u8]),
    ) {
        match idx.index_segments.get(&segment_start).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
                let mut seg = seg.write().unwrap();
                let stride = seg.entry_stride;
                let pos = seg.header_size as usize + entry_index * stride;
                let mmap = seg.mmap.as_mut().expect("index segment must be open");
                mutate(&mut mmap[pos..pos + stride]);
            }
            IndexSegmentEntryState::Closed(_) => panic!("index segment must be open"),
        }
    }

    #[test]
    fn lazy_cursor_filler_fast_path_skips_full_decodes_forward_and_reverse() {
        let idx = filler_dense_sparse_index("lazy_cursor_filler_decode_counts");
        let reader = idx.reader();
        let filter = compiled_u8_eq(1);
        let specs = [
            IndexCursorSpec::visible(),
            IndexCursorSpec::filtered(&filter),
        ];
        for spec in specs {
            super::segment::reset_index_slot_decodes();
            let forward = collect_forward_single_step(&reader, 100, 110, spec);
            assert_eq!(
                forward
                    .iter()
                    .map(|(timestamp, _, _, _)| *timestamp)
                    .collect::<Vec<_>>(),
                vec![100, 110]
            );
            assert_eq!(
                super::segment::index_slot_decodes(),
                3,
                "forward should decode only the first filler per seek"
            );

            super::segment::reset_index_slot_decodes();
            let reverse = collect_reverse_single_step(&reader, 100, 110, spec);
            assert_eq!(
                reverse
                    .iter()
                    .map(|(timestamp, _, _, _)| *timestamp)
                    .collect::<Vec<_>>(),
                vec![110, 100]
            );
            assert_eq!(
                super::segment::index_slot_decodes(),
                3,
                "reverse should decode only the first filler per seek"
            );
        }
    }

    #[test]
    fn lazy_cursor_filler_fast_path_preserves_bounds_without_decode() {
        let idx = filler_dense_sparse_index("lazy_cursor_filler_bounds");
        let reader = idx.reader();
        let filter = compiled_u8_eq(1);
        let specs = [
            IndexCursorSpec::visible(),
            IndexCursorSpec::filtered(&filter),
        ];
        for spec in specs {
            for (start, end) in [(102, 105), (101, 101)] {
                super::segment::reset_index_slot_decodes();
                assert!(collect_forward_single_step(&reader, start, end, spec).is_empty());
                assert_eq!(
                    super::segment::index_slot_decodes(),
                    1,
                    "forward filler-only range {start}..={end} should decode only the first filler"
                );

                super::segment::reset_index_slot_decodes();
                assert!(collect_reverse_single_step(&reader, start, end, spec).is_empty());
                assert_eq!(
                    super::segment::index_slot_decodes(),
                    1,
                    "reverse filler-only range {start}..={end} should decode only the first filler"
                );
            }
        }
    }

    fn filler_surrounded_target_index(name: &str) -> TimeIndex {
        let sub = fresh_subdir(name);
        let size = index_data_segment_capacity_size(8, 1);
        let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
        for timestamp in 100..=103 {
            add_u8_index_data_entry(&mut idx, timestamp, 0);
        }
        for timestamp in 101..=103 {
            idx.find_and_delete_entry(timestamp).unwrap();
        }
        idx
    }

    #[test]
    fn lazy_cursor_filler_fast_path_falls_back_for_corrupt_padding() {
        let mut idx = filler_surrounded_target_index("lazy_cursor_filler_corrupt_padding");
        corrupt_slot(&mut idx, 100, 2);
        let reader = idx.reader();
        let filter = compiled_u8_eq(9);
        let specs = [
            IndexCursorSpec::visible(),
            IndexCursorSpec::filtered(&filter),
        ];
        for spec in specs {
            super::segment::reset_index_slot_decodes();
            let err = match reader.next_entry_at_or_after(101, 103, None, spec) {
                Err(err) => err,
                Ok(_) => panic!("corrupt filler padding must fail forward"),
            };
            assert!(format!("{err}").contains("padding"), "err: {err}");
            assert_eq!(super::segment::index_slot_decodes(), 2);

            super::segment::reset_index_slot_decodes();
            let err = match reader.next_entry_at_or_before(101, 103, None, spec) {
                Err(err) => err,
                Ok(_) => panic!("corrupt filler padding must fail reverse"),
            };
            assert!(format!("{err}").contains("padding"), "err: {err}");
            assert_eq!(super::segment::index_slot_decodes(), 2);
        }
    }

    #[test]
    fn lazy_cursor_filler_fast_path_falls_back_for_corrupt_sentinels() {
        for (label, units_zero, expected) in [
            ("delta_unpaired", true, "unpaired filler delta"),
            ("units_unpaired", false, "unpaired filler in-block offset"),
        ] {
            let mut idx =
                filler_surrounded_target_index(&format!("lazy_cursor_filler_sentinel_{label}"));
            corrupt_filler_slot_bytes(&mut idx, 100, 2, |slot| {
                if units_zero {
                    slot[14..16].copy_from_slice(&0u16.to_le_bytes());
                } else {
                    slot[8..14].fill(0);
                }
            });
            let reader = idx.reader();
            let filter = compiled_u8_eq(9);
            let specs = [
                IndexCursorSpec::visible(),
                IndexCursorSpec::filtered(&filter),
            ];
            for spec in specs {
                super::segment::reset_index_slot_decodes();
                let err = match reader.next_entry_at_or_after(101, 103, None, spec) {
                    Err(err) => err,
                    Ok(_) => panic!("corrupt filler sentinel must fail forward"),
                };
                assert!(format!("{err}").contains(expected), "err: {err}");
                assert_eq!(
                    super::segment::index_slot_decodes(),
                    2,
                    "malformed filler must fall back to the decoder forward {label}"
                );

                super::segment::reset_index_slot_decodes();
                let err = match reader.next_entry_at_or_before(101, 103, None, spec) {
                    Err(err) => err,
                    Ok(_) => panic!("corrupt filler sentinel must fail reverse"),
                };
                assert!(format!("{err}").contains(expected), "err: {err}");
                assert_eq!(
                    super::segment::index_slot_decodes(),
                    2,
                    "malformed filler must fall back to the decoder reverse {label}"
                );
            }
        }
    }

    #[test]
    fn lazy_cursor_filler_fast_path_accepts_nonzero_custom_bytes() {
        let mut idx = filler_surrounded_target_index("lazy_cursor_filler_custom_bytes");
        corrupt_filler_slot_bytes(&mut idx, 100, 2, |slot| slot[16] = 1);
        let reader = idx.reader();
        let filter = compiled_u8_eq(1);
        let specs = [
            IndexCursorSpec::visible(),
            IndexCursorSpec::filtered(&filter),
        ];
        for spec in specs {
            super::segment::reset_index_slot_decodes();
            assert!(collect_forward_single_step(&reader, 101, 103, spec).is_empty());
            assert_eq!(super::segment::index_slot_decodes(), 1);

            super::segment::reset_index_slot_decodes();
            assert!(collect_reverse_single_step(&reader, 101, 103, spec).is_empty());
            assert_eq!(super::segment::index_slot_decodes(), 1);
        }
    }

    #[test]
    fn lazy_cursor_filler_fast_path_preserves_closed_mapping_error() {
        for reverse in [false, true] {
            let name = format!("lazy_cursor_filler_closed_mapping_{reverse}");
            let sub = fresh_subdir(&name);
            let size = index_data_segment_capacity_size(16, 1);
            let mut idx = TimeIndex::new(&sub, size, size, false, 1).unwrap();
            for timestamp in 100..=110 {
                add_u8_index_data_entry(&mut idx, timestamp, 0);
            }
            for timestamp in 101..=109 {
                idx.find_and_delete_entry(timestamp).unwrap();
            }
            let reader = idx.reader();

            super::test_hooks::arm_pin_after_open_pause(100);
            let result = std::thread::scope(|scope| {
                let call = scope.spawn(|| {
                    if reverse {
                        reader.next_entry_at_or_before(100, 110, None, IndexCursorSpec::visible())
                    } else {
                        reader.next_entry_at_or_after(100, 110, None, IndexCursorSpec::visible())
                    }
                });
                super::test_hooks::wait_pin_after_open_pause_reached();
                let close_result = idx.idle_close_all();
                let open_after_close = idx.open_len();
                super::test_hooks::release_pin_after_open_pause();
                let cursor_result = call.join().unwrap();
                close_result.unwrap();
                assert_eq!(open_after_close, 0);
                cursor_result
            });
            super::test_hooks::clear_pin_after_open_pause();

            let err = match result {
                Err(err) => err,
                Ok(_) => panic!("closed mapping must fail without reopening"),
            };
            assert!(
                matches!(err, TmslError::MmapError(ref msg) if msg == "index segment closed"),
                "err: {err}"
            );
            assert_eq!(idx.open_len(), 0);
            assert_eq!(idx.closed_len(), 1);
        }
    }
}
