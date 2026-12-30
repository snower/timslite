//! DataSegmentSet: manages multiple DataSegment files for a single dataset.
//!
//! Handles lazy open, idle close, append, and cross-segment reads.

pub mod data;

use std::collections::BTreeMap;
use std::ops::Deref;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use crate::bg::SegmentDirtySink;
use crate::error::Result;
use crate::error::TmslError;
use crate::header::{DataFileMetadata, TIMESTAMP_MAX_SENTINEL, TIMESTAMP_MIN_SENTINEL};

pub use self::data::{DataSegment, ReadIndexEntry};
use self::data::{DataSegment as DS, SegmentLifecycle as SL};

use crate::cache::{BlockCache, CacheKey, HotBlockCache, ScanBlockCache};

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::Cell;
    use std::sync::{Mutex, OnceLock};

    use super::{AtomicUsize, Ordering};

    type ResolveHook = Box<dyn FnOnce() + Send>;
    static RESOLVE_AFTER_LOOKUP_HOOK: OnceLock<Mutex<Option<ResolveHook>>> = OnceLock::new();

    fn resolve_hook_slot() -> &'static Mutex<Option<ResolveHook>> {
        RESOLVE_AFTER_LOOKUP_HOOK.get_or_init(|| Mutex::new(None))
    }

    pub(crate) fn arm_resolve_after_lookup_hook(hook: impl FnOnce() + Send + 'static) {
        *resolve_hook_slot().lock().unwrap() = Some(Box::new(hook));
    }

    pub(crate) fn clear_resolve_after_lookup_hook() {
        *resolve_hook_slot().lock().unwrap() = None;
    }

    pub(super) fn run_resolve_after_lookup_hook() {
        let hook = resolve_hook_slot().lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    static FIND_OR_OPEN_SEGMENT_CALLS: AtomicUsize = AtomicUsize::new(0);
    static APPEND_SEGMENT_LOOKUPS: AtomicUsize = AtomicUsize::new(0);

    thread_local! {
        static ACCESS_REFRESHES: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn reset_find_or_open_segment_calls() {
        FIND_OR_OPEN_SEGMENT_CALLS.store(0, Ordering::SeqCst);
    }

    pub(crate) fn find_or_open_segment_calls() -> usize {
        FIND_OR_OPEN_SEGMENT_CALLS.load(Ordering::SeqCst)
    }

    pub(super) fn record_find_or_open_segment() {
        FIND_OR_OPEN_SEGMENT_CALLS.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn reset_access_refreshes() {
        ACCESS_REFRESHES.with(|count| count.set(0));
    }

    pub(crate) fn access_refreshes() -> usize {
        ACCESS_REFRESHES.with(Cell::get)
    }

    pub(super) fn record_access_refresh() {
        ACCESS_REFRESHES.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn reset_append_segment_lookups() {
        APPEND_SEGMENT_LOOKUPS.store(0, Ordering::SeqCst);
    }

    pub(crate) fn append_segment_lookups() -> usize {
        APPEND_SEGMENT_LOOKUPS.load(Ordering::SeqCst)
    }

    pub(super) fn record_append_segment_lookup() {
        APPEND_SEGMENT_LOOKUPS.fetch_add(1, Ordering::SeqCst);
    }
}

/// Metadata for a closed data segment.
#[derive(Clone)]
pub(crate) struct DataSegmentMeta {
    pub path: PathBuf,
    pub file_offset: u64,
    pub file_size: u64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
    pub record_count: u64,
    pub data_size: u64,
    pub total_uncompressed_size: u64,
    pub invalid_record_count: u64,
}

struct SegmentAccessClock {
    current: Instant,
    mirror_seen: Instant,
}

/// Open data segment handle: the mmap/state lock plus an independently
/// synchronized access clock so already-open reads can refresh activity under
/// a shared segment guard.
pub(crate) struct OpenDataSegmentState {
    segment: RwLock<DataSegment>,
    access: Mutex<SegmentAccessClock>,
}

pub(crate) struct SegmentReadGuard<'a> {
    guard: RwLockReadGuard<'a, DataSegment>,
    pub(crate) last_access_at: Instant,
}

impl Deref for SegmentReadGuard<'_> {
    type Target = DataSegment;

    fn deref(&self) -> &DataSegment {
        &self.guard
    }
}

impl OpenDataSegmentState {
    fn new(segment: DataSegment) -> Self {
        let last_access_at = segment.last_access_at;
        Self {
            segment: RwLock::new(segment),
            access: Mutex::new(SegmentAccessClock {
                current: last_access_at,
                mirror_seen: last_access_at,
            }),
        }
    }

    fn lock_poisoned() -> TmslError {
        TmslError::InvalidData("data segment lock poisoned".into())
    }

    fn access_clock(&self) -> std::sync::MutexGuard<'_, SegmentAccessClock> {
        self.access
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn access_time_for(&self, seg: &DataSegment) -> Instant {
        let mut state = self.access_clock();
        if seg.last_access_at != state.mirror_seen {
            state.current = seg.last_access_at;
            state.mirror_seen = seg.last_access_at;
        }
        state.current
    }

    fn refresh_access_time(&self, seg: &DataSegment, at: Instant) {
        let mut state = self.access_clock();
        state.current = at;
        state.mirror_seen = seg.last_access_at;
    }

    pub(crate) fn read(&self) -> Result<SegmentReadGuard<'_>> {
        let guard = self.segment.read().map_err(|_| Self::lock_poisoned())?;
        let last_access_at = self.access_time_for(&guard);
        Ok(SegmentReadGuard {
            guard,
            last_access_at,
        })
    }

    pub(crate) fn write(&self) -> Result<RwLockWriteGuard<'_, DataSegment>> {
        self.segment.write().map_err(|_| Self::lock_poisoned())
    }

    #[cfg(test)]
    fn segment_mut_for_test(&mut self) -> &mut DataSegment {
        let current = self
            .access
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .current;
        {
            let seg = self
                .segment
                .get_mut()
                .expect("test mutable segment access requires exclusive segment lock");
            seg.last_access_at = current;
        }
        self.access
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .mirror_seen = current;
        self.segment
            .get_mut()
            .expect("test mutable segment access requires exclusive segment lock")
    }

    #[cfg(test)]
    fn force_access_time_for_test(&mut self, at: Instant) {
        {
            let seg = self
                .segment
                .get_mut()
                .expect("test mutable segment access requires exclusive segment lock");
            seg.last_access_at = at;
        }
        let clock = self
            .access
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        clock.current = at;
        clock.mirror_seen = at;
    }
}

pub(crate) type OpenDataSegment = Arc<OpenDataSegmentState>;

pub(crate) enum DataSegmentEntry {
    Open(OpenDataSegment),
    Closed(DataSegmentMeta),
}

fn read_open_segment(handle: &OpenDataSegmentState) -> Result<SegmentReadGuard<'_>> {
    handle.read()
}

fn write_open_segment(handle: &OpenDataSegmentState) -> Result<RwLockWriteGuard<'_, DataSegment>> {
    handle.write()
}

/// An owning reference to a record's data segment. The lookup does not promise
/// that the segment stays mapped until the caller acquires a read guard.
pub(crate) struct PinnedPointRead {
    handle: OpenDataSegment,
    rel_entry: ReadIndexEntry,
    cache_scope_id: u64,
    segment_file_offset: u64,
    runtime: Arc<SegmentRuntimeShared>,
}

impl PinnedPointRead {
    #[cfg(test)]
    pub(crate) fn lock_segment(&self) -> Result<SegmentReadGuard<'_>> {
        read_open_segment(&self.handle)
    }

    /// Lock the pinned segment for an independent read path without touching
    /// the directory or remapping. Revocation is rechecked under the segment
    /// guard; a mapping closed after pin returns `None` so callers can release
    /// the index guard and resolve again.
    #[cfg(test)]
    pub(crate) fn try_lock_segment(&self) -> Result<Option<SegmentReadGuard<'_>>> {
        let guard = read_open_segment(&self.handle)?;
        if self.runtime.is_revoked() {
            return Err(DataSegmentReader::revoked_error());
        }
        if guard.mmap.is_none() {
            return Ok(None);
        }
        Ok(Some(guard))
    }

    #[cfg(test)]
    pub(crate) fn segment_file_offset(&self) -> u64 {
        self.segment_file_offset
    }

    pub(crate) fn read(
        &self,
        segment: &DataSegment,
        cache: Option<&BlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        segment.read_at_index(self.cache_scope_id, &self.rel_entry, cache)
    }

    pub(crate) fn read_length(
        &self,
        segment: &DataSegment,
        cache: Option<&BlockCache>,
    ) -> Result<u32> {
        segment.read_record_data_len(self.cache_scope_id, &self.rel_entry, cache)
    }

    /// Payload projection after the caller has probed the range/target hot
    /// cache and acquired the pinned data guard. Reuses the shared data-segment
    /// hot-cache path; `scratch` is the optional batch-scan fallback cache.
    #[cfg(test)]
    pub(crate) fn read_with_hot_cache_after_probe(
        &self,
        segment: &DataSegment,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        segment.read_at_index_with_hot_cache_after_probe(
            self.cache_scope_id,
            &self.rel_entry,
            cache,
            hot_block,
            scratch,
        )
    }

    /// Length projection matching `read_with_hot_cache_after_probe` without
    /// copying the record payload.
    #[cfg(test)]
    pub(crate) fn read_length_with_hot_cache_after_probe(
        &self,
        segment: &DataSegment,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<u32> {
        segment.read_record_data_len_with_hot_cache_after_probe(
            self.cache_scope_id,
            &self.rel_entry,
            cache,
            hot_block,
            scratch,
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SegmentStats {
    pub file_offset: u64,
    pub record_count: u64,
    pub data_size: u64,
    pub total_uncompressed_size: u64,
    pub invalid_record_count: u64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
}

pub(crate) trait DataSegmentArchiveSink {
    fn archived_until_offset(&self) -> u64;
    fn archive_data_segments(
        &mut self,
        archived_until_offset: u64,
        segments: &[SegmentStats],
    ) -> Result<()>;
}

impl DataSegmentMeta {
    fn from_closed_segment(seg: &DataSegment) -> Self {
        Self {
            path: seg.path.clone(),
            file_offset: seg.file_offset,
            file_size: seg.file_size,
            min_timestamp: seg.min_timestamp,
            max_timestamp: seg.max_timestamp,
            record_count: seg.record_count,
            data_size: seg.data_wrote_position,
            total_uncompressed_size: seg.total_uncompressed_size,
            invalid_record_count: seg.invalid_record_count,
        }
    }

    pub(crate) fn stats(&self) -> SegmentStats {
        SegmentStats {
            file_offset: self.file_offset,
            record_count: self.record_count,
            data_size: self.data_size,
            total_uncompressed_size: self.total_uncompressed_size,
            invalid_record_count: self.invalid_record_count,
            min_timestamp: self.min_timestamp,
            max_timestamp: self.max_timestamp,
        }
    }
}

impl DataSegment {
    pub(crate) fn stats_snapshot(&self) -> SegmentStats {
        SegmentStats {
            file_offset: self.file_offset,
            record_count: self.record_count,
            data_size: self.data_wrote_position,
            total_uncompressed_size: self.total_uncompressed_size,
            invalid_record_count: self.invalid_record_count,
            min_timestamp: self.min_timestamp,
            max_timestamp: self.max_timestamp,
        }
    }
}

// ─── DataSegmentSet ─────────────────────────────────────────────────────────

/// Runtime state shared by the writer set and all detached read handles.
/// The segment directory is the single source of metadata; readers only clone
/// its Arc and never copy the map.
struct SegmentRuntimeShared {
    dirty_sink: RwLock<Option<SegmentDirtySink>>,
    cache_scope_id: AtomicU64,
    segment_size: u64,
    readers_revoked: AtomicBool,
}

impl SegmentRuntimeShared {
    fn new(segment_size: u64) -> Self {
        Self {
            dirty_sink: RwLock::new(None),
            cache_scope_id: AtomicU64::new(0),
            segment_size,
            readers_revoked: AtomicBool::new(false),
        }
    }

    fn dirty_sink_snapshot(&self) -> Option<SegmentDirtySink> {
        self.dirty_sink
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn set_dirty_sink(&self, dirty_sink: Option<SegmentDirtySink>) {
        *self
            .dirty_sink
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = dirty_sink;
    }

    fn cache_scope_id(&self) -> u64 {
        self.cache_scope_id.load(Ordering::SeqCst)
    }

    fn is_revoked(&self) -> bool {
        self.readers_revoked.load(Ordering::SeqCst)
    }
}

/// Owning read handle for the shared data segment directory.
///
/// It shares the writer's directory, sink, cache scope, and revocation state;
/// it does not duplicate metadata or hold the writer's exclusive borrow.
#[derive(Clone)]
pub(crate) struct DataSegmentReader {
    segments: Arc<RwLock<BTreeMap<u64, DataSegmentEntry>>>,
    runtime: Arc<SegmentRuntimeShared>,
}

pub struct DataSegmentSet {
    pub base_dir: std::path::PathBuf,
    pub segment_size: u64,
    pub initial_segment_size: u64,
    pub compress_level: u8,
    pub compress_type: u8,
    pub(crate) segments: Arc<RwLock<BTreeMap<u64, DataSegmentEntry>>>,
    pub next_offset: u64,
    runtime: Arc<SegmentRuntimeShared>,
}

enum SegmentSampled {
    Open(OpenDataSegment),
    Closed(SegmentStats),
}

/// Owning read handle for one opened data segment generation.
///
/// The handle keeps the opened generation alive without holding a segment
/// guard or directory lock. A closed generation stays closed: `lock_read`
/// reports `MmapError` instead of reopening it.
#[derive(Clone)]
pub(crate) struct OpenDataSegmentReader {
    handle: OpenDataSegment,
    file_offset: u64,
    segment_size: u64,
    runtime: Arc<SegmentRuntimeShared>,
}

impl OpenDataSegmentReader {
    /// Whether `absolute_offset` falls inside this fixed logical segment range.
    /// The range uses the immutable segment size, so it also covers later tail
    /// growth within the current file.
    pub(crate) fn contains_offset(&self, absolute_offset: u64) -> bool {
        match absolute_offset.checked_sub(self.file_offset) {
            Some(relative) => relative < self.segment_size,
            None => false,
        }
    }

    /// Take a short segment read guard from this already opened generation.
    pub(crate) fn lock_read(&self) -> Result<RwLockReadGuard<'_, DataSegment>> {
        let guard = self
            .handle
            .segment
            .read()
            .map_err(|_| OpenDataSegmentState::lock_poisoned())?;
        if self.runtime.is_revoked() {
            return Err(DataSegmentReader::revoked_error());
        }
        if guard.mmap.is_none() {
            return Err(TmslError::MmapError(
                "data segment mapping is closed".into(),
            ));
        }
        Ok(guard)
    }

    pub(crate) fn refresh_access(&self, segment: &DataSegment) {
        DataSegmentSet::touch_segment_access(&self.handle, segment, Instant::now());
    }

    fn relative_entry(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
    ) -> Result<crate::segment::data::ReadIndexEntry> {
        let relative_offset = entry
            .block_offset
            .checked_sub(self.file_offset)
            .filter(|relative| *relative < self.segment_size)
            .ok_or_else(|| {
                TmslError::InvalidData(format!(
                    "block offset {} is outside data segment {} (size {})",
                    entry.block_offset, self.file_offset, self.segment_size
                ))
            })?;
        Ok(crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: relative_offset,
            in_block_offset: entry.in_block_offset,
        })
    }

    /// Build the legacy pinned projection without touching the directory.
    #[allow(dead_code)]
    #[cfg(test)]
    pub(crate) fn pin_read(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
    ) -> Result<PinnedPointRead> {
        let rel_entry = self.relative_entry(entry)?;
        Ok(PinnedPointRead {
            handle: Arc::clone(&self.handle),
            rel_entry,
            cache_scope_id: self.runtime.cache_scope_id(),
            segment_file_offset: self.file_offset,
            runtime: Arc::clone(&self.runtime),
        })
    }
}

/// Distinguishes missing/removed segment entries from permanent reader
/// revocation and real I/O, lock, or format failures on the shared read path.
enum SegmentLookupError {
    /// No directory entry exists for this segment offset (stale or reclaimed).
    Stale(u64),
    /// The shared reader has been permanently revoked.
    Revoked,
    /// A real failure that must not be hidden behind `NotFound`.
    Error(TmslError),
}

impl SegmentLookupError {
    fn into_tmsl(self) -> TmslError {
        match self {
            Self::Stale(segment_file_offset) => {
                TmslError::NotFound(format!("no segment at offset {}", segment_file_offset))
            }
            Self::Revoked => DataSegmentReader::revoked_error(),
            Self::Error(err) => err,
        }
    }
}

impl DataSegmentReader {
    fn segment_offset_for(&self, absolute_offset: u64) -> u64 {
        (absolute_offset / self.runtime.segment_size) * self.runtime.segment_size
    }

    fn directory_read(&self) -> Result<RwLockReadGuard<'_, BTreeMap<u64, DataSegmentEntry>>> {
        self.segments
            .read()
            .map_err(|_| TmslError::InvalidData("data segment directory lock poisoned".into()))
    }

    fn ensure_not_revoked(&self) -> Result<()> {
        if self.runtime.is_revoked() {
            return Err(TmslError::InvalidData(
                "data segment reader is revoked".into(),
            ));
        }
        Ok(())
    }

    fn revoked_error() -> TmslError {
        TmslError::InvalidData("data segment reader is revoked".into())
    }

    /// Resolve an entry for a shared read path.
    ///
    /// Already-open entries clone their owning handle under a short directory
    /// read lock. Closed entries are opened while holding the directory write
    /// lock, so open/install is serialized with close and reclaim and only one
    /// mapping can be published for a segment.
    fn open_or_get_handle_by_offset(&self, segment_file_offset: u64) -> Result<OpenDataSegment> {
        self.lookup_handle_by_offset(segment_file_offset)
            .map_err(SegmentLookupError::into_tmsl)
    }

    fn lookup_handle_by_offset(
        &self,
        segment_file_offset: u64,
    ) -> std::result::Result<OpenDataSegment, SegmentLookupError> {
        {
            let segments = self.segments.read().map_err(|_| {
                SegmentLookupError::Error(TmslError::InvalidData(
                    "data segment directory lock poisoned".into(),
                ))
            })?;
            if self.runtime.is_revoked() {
                return Err(SegmentLookupError::Revoked);
            }
            match segments.get(&segment_file_offset) {
                Some(DataSegmentEntry::Open(handle)) => return Ok(Arc::clone(handle)),
                Some(DataSegmentEntry::Closed(_)) => {}
                None => return Err(SegmentLookupError::Stale(segment_file_offset)),
            }
        }

        let mut segments = self.segments.write().map_err(|_| {
            SegmentLookupError::Error(TmslError::InvalidData(
                "data segment directory lock poisoned".into(),
            ))
        })?;
        if self.runtime.is_revoked() {
            return Err(SegmentLookupError::Revoked);
        }
        match segments.get(&segment_file_offset) {
            Some(DataSegmentEntry::Open(handle)) => Ok(Arc::clone(handle)),
            Some(DataSegmentEntry::Closed(meta)) => {
                let path = meta.path.clone();
                let file_offset = meta.file_offset;
                let mut seg = DS::open_at(
                    &path,
                    file_offset,
                    self.runtime.segment_size,
                    Instant::now(),
                )
                .map_err(SegmentLookupError::Error)?;
                if self.runtime.is_revoked() {
                    return Err(SegmentLookupError::Revoked);
                }
                seg.set_dirty_sink(self.runtime.dirty_sink_snapshot());
                let handle = Arc::new(OpenDataSegmentState::new(seg));
                segments.insert(
                    segment_file_offset,
                    DataSegmentEntry::Open(Arc::clone(&handle)),
                );
                Ok(handle)
            }
            None => Err(SegmentLookupError::Stale(segment_file_offset)),
        }
    }

    /// Open or reuse a data segment generation for the read fast path.
    ///
    /// The returned handle owns the opened generation and fixes its logical
    /// range from immutable segment metadata, covering later tail growth.
    pub(crate) fn open_read_segment(&self, absolute_offset: u64) -> Result<OpenDataSegmentReader> {
        #[cfg(test)]
        self::test_hooks::record_find_or_open_segment();
        let segment_file_offset = self.segment_offset_for(absolute_offset);
        let handle = self
            .lookup_handle_by_offset(segment_file_offset)
            .map_err(SegmentLookupError::into_tmsl)?;
        Ok(OpenDataSegmentReader {
            handle,
            file_offset: segment_file_offset,
            segment_size: self.runtime.segment_size,
            runtime: Arc::clone(&self.runtime),
        })
    }

    fn revoke(&self) {
        let _guard = self
            .segments
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.runtime.readers_revoked.store(true, Ordering::SeqCst);
    }

    pub(crate) fn cache_key_for_absolute_offset(&self, absolute_offset: u64) -> CacheKey {
        let segment_file_offset = self.segment_offset_for(absolute_offset);
        CacheKey::new(
            self.runtime.cache_scope_id(),
            segment_file_offset,
            absolute_offset - segment_file_offset,
        )
    }

    #[cfg(test)]
    pub(crate) fn pin_point_read(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
    ) -> Result<PinnedPointRead> {
        self.pin_read_handle(entry, None)
    }

    /// Pin a segment for a lazy range scan.
    ///
    /// When `previous_segment_offset` names the same already-open segment,
    /// activity is not refreshed; crossing to another segment or reopening a
    /// closed/idle-closed segment refreshes activity. The lookup reuses the
    /// existing directory resolution path instead of adding locks or a second
    /// directory pass.
    #[cfg(test)]
    pub(crate) fn pin_scan_read(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        previous_segment_offset: Option<u64>,
    ) -> Result<PinnedPointRead> {
        self.pin_read_handle(entry, previous_segment_offset)
    }

    #[cfg(test)]
    fn pin_read_handle(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        previous_segment_offset: Option<u64>,
    ) -> Result<PinnedPointRead> {
        self.ensure_not_revoked()?;
        let cache_scope_id = self.runtime.cache_scope_id();
        let segment_file_offset = self.segment_offset_for(entry.block_offset);
        let mut last_data_segment_offset = previous_segment_offset;
        loop {
            let handle = match self.resolve_read_segment_if_mapped(
                entry.block_offset,
                segment_file_offset,
                &mut last_data_segment_offset,
            )? {
                Some(handle) => handle,
                // The resolved handle lost its mapping to idle-close before we
                // could acquire a guard. Retry only this case; real lookup,
                // lock, I/O, and format errors above are returned unchanged.
                None => continue,
            };
            let seg = read_open_segment(&handle)?;
            if seg.mmap.is_none() {
                last_data_segment_offset = None;
                continue;
            }
            let seg_file_offset = seg.file_offset;
            drop(seg);
            let rel_entry = crate::segment::data::ReadIndexEntry {
                timestamp: entry.timestamp,
                block_offset: entry.block_offset - seg_file_offset,
                in_block_offset: entry.in_block_offset,
            };
            return Ok(PinnedPointRead {
                handle,
                rel_entry,
                cache_scope_id,
                segment_file_offset: seg_file_offset,
                runtime: Arc::clone(&self.runtime),
            });
        }
    }

    pub(crate) fn read_at_index(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        let reader = self.open_read_segment(entry.block_offset)?;
        let rel_entry = reader.relative_entry(entry)?;
        let seg = reader.lock_read()?;
        reader.refresh_access(&seg);
        seg.read_at_index(self.runtime.cache_scope_id(), &rel_entry, cache)
    }

    pub(crate) fn read_at_index_with_hot_cache_for_lazy_iter(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        segment_file_offset: u64,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<(i64, Vec<u8>)> {
        self.ensure_not_revoked()?;
        let cache_scope_id = self.runtime.cache_scope_id();
        let handle = self.resolve_read_segment(
            entry.block_offset,
            segment_file_offset,
            last_data_segment_offset,
        )?;
        let seg = read_open_segment(&handle)?;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg.file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_at_index_with_hot_cache_after_probe(
            cache_scope_id,
            &rel_entry,
            cache,
            hot_block,
            None,
        )
    }

    pub(crate) fn read_at_index_with_hot_cache_for_scan(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        key: &CacheKey,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<(i64, Vec<u8>)> {
        self.ensure_not_revoked()?;
        if let Some(scratch) = scratch.as_deref() {
            if let Some(block_data) = scratch.hit(key) {
                let (timestamp, data) = crate::segment::data::record_at(
                    block_data,
                    entry.in_block_offset,
                    entry.timestamp,
                )?;
                return Ok((timestamp, data.to_vec()));
            }
        }
        let cache_scope_id = self.runtime.cache_scope_id();
        let handle = self.resolve_read_segment(
            entry.block_offset,
            key.segment_file_offset,
            last_data_segment_offset,
        )?;
        let seg = read_open_segment(&handle)?;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg.file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_at_index_with_hot_cache_after_probe(
            cache_scope_id,
            &rel_entry,
            cache,
            hot_block,
            scratch,
        )
    }

    pub(crate) fn read_at_index_with_hot_cache(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<(i64, Vec<u8>)> {
        let reader = self.open_read_segment(entry.block_offset)?;
        let rel_entry = reader.relative_entry(entry)?;
        let seg = reader.lock_read()?;
        reader.refresh_access(&seg);
        seg.read_at_index_with_hot_cache(
            self.runtime.cache_scope_id(),
            &rel_entry,
            cache,
            hot_block,
        )
    }

    pub(crate) fn read_at_index_with_hot_cache_after_probe(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        let key = self.cache_key_for_absolute_offset(entry.block_offset);
        let mut last_data_segment_offset = None;
        self.read_at_index_with_hot_cache_for_scan(
            entry,
            &key,
            cache,
            hot_block,
            scratch,
            &mut last_data_segment_offset,
        )
    }

    pub(crate) fn read_record_data_len(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<u32> {
        let reader = self.open_read_segment(entry.block_offset)?;
        let rel_entry = reader.relative_entry(entry)?;
        let seg = reader.lock_read()?;
        reader.refresh_access(&seg);
        seg.read_record_data_len(self.runtime.cache_scope_id(), &rel_entry, cache)
    }

    pub(crate) fn read_record_data_len_with_hot_cache_for_lazy_iter(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        segment_file_offset: u64,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<u32> {
        self.ensure_not_revoked()?;
        let cache_scope_id = self.runtime.cache_scope_id();
        let handle = self.resolve_read_segment(
            entry.block_offset,
            segment_file_offset,
            last_data_segment_offset,
        )?;
        let seg = read_open_segment(&handle)?;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg.file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_record_data_len_with_hot_cache_after_probe(
            cache_scope_id,
            &rel_entry,
            cache,
            hot_block,
            None,
        )
    }

    pub(crate) fn read_record_data_len_with_hot_cache_for_scan(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        key: &CacheKey,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<u32> {
        self.ensure_not_revoked()?;
        if let Some(scratch) = scratch.as_deref() {
            if let Some(block_data) = scratch.hit(key) {
                return crate::segment::data::record_data_len_at(
                    block_data,
                    entry.in_block_offset,
                    entry.timestamp,
                );
            }
        }
        let cache_scope_id = self.runtime.cache_scope_id();
        let handle = self.resolve_read_segment(
            entry.block_offset,
            key.segment_file_offset,
            last_data_segment_offset,
        )?;
        let seg = read_open_segment(&handle)?;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg.file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_record_data_len_with_hot_cache_after_probe(
            cache_scope_id,
            &rel_entry,
            cache,
            hot_block,
            scratch,
        )
    }

    pub(crate) fn read_record_data_len_with_hot_cache(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<u32> {
        let reader = self.open_read_segment(entry.block_offset)?;
        let rel_entry = reader.relative_entry(entry)?;
        let seg = reader.lock_read()?;
        reader.refresh_access(&seg);
        seg.read_record_data_len_with_hot_cache(
            self.runtime.cache_scope_id(),
            &rel_entry,
            cache,
            hot_block,
        )
    }

    pub(crate) fn read_record_data_len_with_hot_cache_after_probe(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<u32> {
        let key = self.cache_key_for_absolute_offset(entry.block_offset);
        let mut last_data_segment_offset = None;
        self.read_record_data_len_with_hot_cache_for_scan(
            entry,
            &key,
            cache,
            hot_block,
            scratch,
            &mut last_data_segment_offset,
        )
    }

    fn resolve_read_segment(
        &self,
        absolute_offset: u64,
        segment_file_offset: u64,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<OpenDataSegment> {
        match self.resolve_read_segment_if_mapped(
            absolute_offset,
            segment_file_offset,
            last_data_segment_offset,
        )? {
            Some(handle) => Ok(handle),
            None => Err(TmslError::MmapError(
                "data segment mapping is closed".into(),
            )),
        }
    }

    /// Returns `Ok(None)` only when a resolved open handle lost its mapping
    /// before the guard check (for example, concurrent idle-close). Real
    /// lookup, lock, I/O, and format errors remain `Err`.
    fn resolve_read_segment_if_mapped(
        &self,
        absolute_offset: u64,
        segment_file_offset: u64,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<Option<OpenDataSegment>> {
        #[cfg(test)]
        self::test_hooks::record_find_or_open_segment();

        self.ensure_not_revoked()?;

        if *last_data_segment_offset == Some(segment_file_offset) {
            let hot_handle = {
                let segments = self.directory_read()?;
                match segments.get(&segment_file_offset) {
                    Some(DataSegmentEntry::Open(handle)) => Some(Arc::clone(handle)),
                    _ => None,
                }
            };
            if let Some(handle) = hot_handle {
                let seg = read_open_segment(&handle)?;
                if seg.mmap.is_some() {
                    drop(seg);
                    return Ok(Some(handle));
                }
                *last_data_segment_offset = None;
                return Ok(None);
            }
        }

        let access_time = Instant::now();
        let handle =
            self.lookup_handle_by_offset(segment_file_offset)
                .map_err(|err| match err {
                    SegmentLookupError::Stale(_) => TmslError::NotFound(format!(
                        "no segment contains offset {}",
                        absolute_offset
                    )),
                    SegmentLookupError::Revoked => DataSegmentReader::revoked_error(),
                    SegmentLookupError::Error(err) => err,
                })?;
        #[cfg(test)]
        self::test_hooks::run_resolve_after_lookup_hook();
        {
            let seg = read_open_segment(&handle)?;
            if seg.mmap.is_none() {
                *last_data_segment_offset = None;
                return Ok(None);
            }
            DataSegmentSet::touch_segment_access(&handle, &seg, access_time);
        }
        *last_data_segment_offset = Some(segment_file_offset);
        Ok(Some(handle))
    }
}

impl DataSegmentSet {
    fn segment_offset_for(&self, absolute_offset: u64) -> u64 {
        (absolute_offset / self.segment_size) * self.segment_size
    }

    fn directory_read(&self) -> Result<RwLockReadGuard<'_, BTreeMap<u64, DataSegmentEntry>>> {
        self.segments
            .read()
            .map_err(|_| TmslError::InvalidData("data segment directory lock poisoned".into()))
    }

    pub(crate) fn reader(&self) -> DataSegmentReader {
        DataSegmentReader {
            segments: Arc::clone(&self.segments),
            runtime: Arc::clone(&self.runtime),
        }
    }

    /// Permanently revoke all existing and future shared reader handles.
    /// This is a reserved lifecycle hook; idle-close and retention reclaim do
    /// not call it.
    pub(crate) fn revoke_reader(&self) {
        self.reader().revoke();
    }

    pub(crate) fn open_segments(&self) -> impl Iterator<Item = OpenDataSegment> + '_ {
        let handles: Vec<OpenDataSegment> = {
            let segments = self
                .segments
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            segments
                .values()
                .filter_map(|entry| match entry {
                    DataSegmentEntry::Open(seg) => Some(Arc::clone(seg)),
                    DataSegmentEntry::Closed(_) => None,
                })
                .collect()
        };
        handles.into_iter()
    }

    #[cfg(test)]
    pub(crate) fn open_segments_mut(&mut self) -> impl Iterator<Item = &mut DataSegment> {
        Arc::get_mut(&mut self.segments)
            .expect("test mutable segment access requires no detached reader handles")
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values_mut()
            .filter_map(|entry| match entry {
                DataSegmentEntry::Open(handle) => Some(
                    Arc::get_mut(handle)
                        .expect("test mutable segment access requires unique segment handle")
                        .segment_mut_for_test(),
                ),
                DataSegmentEntry::Closed(_) => None,
            })
    }

    pub(crate) fn closed_segments(&self) -> impl Iterator<Item = DataSegmentMeta> {
        let metas: Vec<DataSegmentMeta> = {
            let segments = self
                .segments
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            segments
                .values()
                .filter_map(|entry| match entry {
                    DataSegmentEntry::Open(_) => None,
                    DataSegmentEntry::Closed(meta) => Some(meta.clone()),
                })
                .collect()
        };
        metas.into_iter()
    }

    pub(crate) fn open_len(&self) -> usize {
        let segments = self
            .segments
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        segments
            .values()
            .filter(|entry| matches!(entry, DataSegmentEntry::Open(_)))
            .count()
    }

    pub(crate) fn closed_len(&self) -> usize {
        let segments = self
            .segments
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        segments
            .values()
            .filter(|entry| matches!(entry, DataSegmentEntry::Closed(_)))
            .count()
    }

    pub(crate) fn total_len(&self) -> usize {
        self.segments
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    pub(crate) fn set_dirty_sink(&mut self, dirty_sink: Option<SegmentDirtySink>) {
        self.runtime.set_dirty_sink(dirty_sink.clone());
        for handle in self.open_segments() {
            handle
                .write()
                .expect("data segment lock poisoned while setting dirty sink")
                .set_dirty_sink(dirty_sink.clone());
        }
    }

    pub(crate) fn set_cache_scope_id(&mut self, cache_scope_id: u64) {
        self.runtime
            .cache_scope_id
            .store(cache_scope_id, Ordering::SeqCst);
    }

    pub(crate) fn active_tail_stats(&self) -> Option<SegmentStats> {
        let sampled = {
            let segments = self
                .segments
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            segments.last_key_value().map(|(_, entry)| match entry {
                DataSegmentEntry::Open(handle) => SegmentSampled::Open(Arc::clone(handle)),
                DataSegmentEntry::Closed(meta) => SegmentSampled::Closed(meta.stats()),
            })
        }?;
        Some(match sampled {
            SegmentSampled::Open(handle) => handle
                .read()
                .expect("data segment lock poisoned while reading stats")
                .stats_snapshot(),
            SegmentSampled::Closed(stats) => stats,
        })
    }

    pub(crate) fn archivable_stats(
        &self,
        archived_until_offset: u64,
        active_tail_offset: u64,
    ) -> Vec<SegmentStats> {
        let sampled: Vec<SegmentSampled> = {
            let segments = self
                .segments
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            segments
                .range(archived_until_offset..active_tail_offset)
                .map(|(_, entry)| match entry {
                    DataSegmentEntry::Open(handle) => SegmentSampled::Open(Arc::clone(handle)),
                    DataSegmentEntry::Closed(meta) => SegmentSampled::Closed(meta.stats()),
                })
                .collect()
        };
        sampled
            .into_iter()
            .map(|entry| match entry {
                SegmentSampled::Open(handle) => handle
                    .read()
                    .expect("data segment lock poisoned while reading stats")
                    .stats_snapshot(),
                SegmentSampled::Closed(stats) => stats,
            })
            .collect()
    }

    pub fn new_with_compression(
        base_dir: &Path,
        segment_size: u64,
        initial_segment_size: u64,
        compress_level: u8,
        compress_type: u8,
    ) -> Result<Self> {
        let data_dir = base_dir.join("data");
        std::fs::create_dir_all(&data_dir)?;
        Ok(Self {
            base_dir: data_dir,
            segment_size,
            initial_segment_size,
            compress_level,
            compress_type,
            segments: Arc::new(RwLock::new(BTreeMap::new())),
            next_offset: 0,
            runtime: Arc::new(SegmentRuntimeShared::new(segment_size)),
        })
    }

    /// Sync all open data segments.
    pub fn sync_all(&mut self) -> Result<()> {
        for handle in self.open_segments() {
            let mut seg = write_open_segment(&handle)?;
            seg.sync()?;
        }
        Ok(())
    }

    pub(crate) fn sync_segment(&mut self, file_offset: u64) -> Result<()> {
        let handle = match self.directory_read()?.get(&file_offset) {
            Some(DataSegmentEntry::Open(handle)) => Arc::clone(handle),
            _ => return Ok(()),
        };
        let mut seg = write_open_segment(&handle)?;
        if !seg.is_flushed {
            seg.sync()?;
        }
        Ok(())
    }

    /// Idle-close all open data segments.
    pub fn idle_close_all(&mut self) -> Result<()> {
        let keys: Vec<u64> = {
            let segments = self.segments.read().map_err(|_| {
                TmslError::InvalidData("data segment directory lock poisoned".into())
            })?;
            segments
                .iter()
                .filter_map(|(key, entry)| match entry {
                    DataSegmentEntry::Open(_) => Some(*key),
                    DataSegmentEntry::Closed(_) => None,
                })
                .collect()
        };
        for key in keys {
            self.close_open_entry_in_place(key)?;
        }
        Ok(())
    }

    /// Idle-close open data segments whose own access clock reached `timeout`.
    pub(crate) fn idle_close_expired(&mut self, now: Instant, timeout: Duration) -> Result<()> {
        let candidates: Vec<(u64, OpenDataSegment)> = {
            let segments = self.directory_read()?;
            segments
                .iter()
                .filter_map(|(key, entry)| match entry {
                    DataSegmentEntry::Open(handle) => Some((*key, Arc::clone(handle))),
                    DataSegmentEntry::Closed(_) => None,
                })
                .collect()
        };
        let mut keys: Vec<u64> = Vec::new();
        for (key, handle) in candidates {
            let seg = read_open_segment(&handle)?;
            if now.saturating_duration_since(handle.access_time_for(&seg)) >= timeout {
                keys.push(key);
            }
        }
        let mut first_error = None;
        for key in keys {
            if let Err(err) = self.close_expired_open_entry_in_place(key, now, timeout) {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn close_expired_open_entry_in_place(
        &mut self,
        key: u64,
        now: Instant,
        timeout: Duration,
    ) -> Result<()> {
        self.close_entry_if(key, |handle, seg| {
            now.saturating_duration_since(handle.access_time_for(seg)) >= timeout
        })?;
        Ok(())
    }

    /// Sync and unmap an open entry without removing it first, so a failed sync
    /// leaves the same open, dirty entry in the registry for retry.
    fn close_open_entry_in_place(&mut self, key: u64) -> Result<()> {
        self.close_entry_if(key, |_, _| true)?;
        Ok(())
    }

    /// Publish a close only if the verified generation is still current.
    ///
    /// Lock order is segment write then directory write. The directory lock
    /// never waits for a published segment lock, and a failed sync keeps both
    /// the old mapping and the open directory entry.
    fn close_entry_if(
        &mut self,
        key: u64,
        should_close: impl FnOnce(&OpenDataSegment, &DataSegment) -> bool,
    ) -> Result<bool> {
        let handle = match self.directory_read()?.get(&key) {
            Some(DataSegmentEntry::Open(handle)) => Arc::clone(handle),
            _ => return Ok(false),
        };
        let mut seg = write_open_segment(&handle)?;
        let mut segments = self
            .segments
            .write()
            .map_err(|_| TmslError::InvalidData("data segment directory lock poisoned".into()))?;
        let is_current = matches!(
            segments.get(&key),
            Some(DataSegmentEntry::Open(current)) if Arc::ptr_eq(current, &handle)
        );
        if !is_current || !should_close(&handle, &seg) {
            return Ok(false);
        }
        seg.idle_close(self.compress_level)?;
        seg.mark_retired();
        let meta = DataSegmentMeta::from_closed_segment(&seg);
        segments.insert(key, DataSegmentEntry::Closed(meta));
        Ok(true)
    }

    /// Lazy open a segment by its file_offset.
    pub fn lazy_open(&mut self, file_offset: u64) -> Result<OpenDataSegment> {
        let access_time = Instant::now();
        let handle = self
            .reader()
            .open_or_get_handle_by_offset(file_offset)
            .map_err(|err| match err {
                TmslError::NotFound(_) => {
                    TmslError::NotFound(format!("no segment at offset {}", file_offset))
                }
                other => other,
            })?;
        {
            let seg = read_open_segment(&handle)?;
            Self::touch_segment_access(&handle, &seg, access_time);
        }
        Ok(handle)
    }

    fn touch_segment_access(
        handle: &OpenDataSegmentState,
        seg: &DataSegment,
        access_time: Instant,
    ) {
        handle.refresh_access_time(seg, access_time);
        #[cfg(test)]
        test_hooks::record_access_refresh();
    }

    pub fn load_existing_with_compression(
        base_dir: &Path,
        segment_size: u64,
        initial_segment_size: u64,
        compress_level: u8,
        compress_type: u8,
    ) -> Result<Self> {
        let mut metas: Vec<DataSegmentMeta> = Vec::new();
        // Data files are in `base_dir/data/`
        let data_dir = base_dir.join("data");
        if data_dir.exists() {
            for entry in std::fs::read_dir(data_dir)? {
                let p = entry?.path();
                if p.is_dir() {
                    continue;
                }
                if let Some(stem) = p.file_stem().and_then(|n| n.to_str()) {
                    if let Ok(offset) = stem.parse::<u64>() {
                        let file_size = std::fs::metadata(&p)?.len();
                        let stats = read_segment_stats(&p);
                        metas.push(DataSegmentMeta {
                            path: p,
                            file_offset: offset,
                            file_size,
                            min_timestamp: stats.min_timestamp,
                            max_timestamp: stats.max_timestamp,
                            record_count: stats.record_count,
                            data_size: stats.data_size,
                            total_uncompressed_size: stats.total_uncompressed_size,
                            invalid_record_count: stats.invalid_record_count,
                        });
                    }
                }
            }
        }
        metas.sort_by_key(|m| m.file_offset);

        let next_offset = metas
            .last()
            .map(|m| m.file_offset + segment_size)
            .unwrap_or(0);

        Ok(Self {
            base_dir: base_dir.to_path_buf().join("data"),
            segment_size,
            initial_segment_size,
            compress_level,
            compress_type,
            segments: Arc::new(RwLock::new(
                metas
                    .into_iter()
                    .map(|meta| (meta.file_offset, DataSegmentEntry::Closed(meta)))
                    .collect(),
            )),
            next_offset,
            runtime: Arc::new(SegmentRuntimeShared::new(segment_size)),
        })
    }

    // ─── Write operations ────────────────────────────────────────────────

    /// Append a record. Returns (segment_offset, block_relative_offset, in_block_offset).
    pub fn append(&mut self, timestamp: i64, data: &[u8]) -> Result<(u64, u64, u16)> {
        self.append_with_archive_sink(timestamp, data, None)
    }

    pub(crate) fn append_with_archive_sink(
        &mut self,
        timestamp: i64,
        data: &[u8],
        mut archive_sink: Option<&mut dyn DataSegmentArchiveSink>,
    ) -> Result<(u64, u64, u16)> {
        // Extract config values
        let compress_level = self.compress_level;
        let access_time = Instant::now();

        // Resolve the write target. The common append reuses the latest
        // occupied segment through a single registry lookup; only a tail that
        // cannot take the write falls through to segment creation.
        let seg_handle = match self.try_reuse_latest_segment(access_time)? {
            Some(seg) => seg,
            None => self.create_append_segment(self.next_offset, access_time, &mut archive_sink)?,
        };
        let mut seg = write_open_segment(&seg_handle)?;
        if seg.mmap.is_none() {
            return Err(TmslError::MmapError(
                "open data segment handle has no mapping".into(),
            ));
        }
        Self::touch_segment_access(&seg_handle, &seg, access_time);

        // Try append, expanding repeatedly until it fits or max_file_size is hit.
        let mut written_segment_offset = seg.file_offset;
        let (block_rel_off, in_block_off) =
            match seg.append_record_expanding(timestamp, data, compress_level) {
                Ok(result) => result,
                Err(crate::error::TmslError::SegmentFull) => {
                    // At max_file_size: seal current, create new segment
                    let seg_offset_to_seal = seg.file_offset;
                    seg.sync()?;
                    drop(seg);

                    let new_offset = self.next_offset;
                    let file_name = format!("{:020}", new_offset);
                    let path = self.base_dir.join(&file_name);
                    self.archive_before_segment_create(new_offset, &mut archive_sink)?;
                    let mut new_seg = DataSegment::create_with_compression_at(
                        &path,
                        new_offset,
                        self.initial_segment_size,
                        self.segment_size,
                        compress_level,
                        self.compress_type,
                        access_time,
                    )?;
                    new_seg.set_dirty_sink(self.runtime.dirty_sink_snapshot());
                    let new_handle = Arc::new(OpenDataSegmentState::new(new_seg));
                    {
                        let mut segments = self.segments.write().map_err(|_| {
                            TmslError::InvalidData("data segment directory lock poisoned".into())
                        })?;
                        segments
                            .insert(new_offset, DataSegmentEntry::Open(Arc::clone(&new_handle)));
                    }
                    self.next_offset = new_offset + self.segment_size;
                    written_segment_offset = new_offset;

                    // Seal the old segment (lazy approach: set lifecycle to Closed)
                    // It will be properly sealed on idle-close.
                    let old_handle = {
                        let segments = self.segments.read().map_err(|_| {
                            TmslError::InvalidData("data segment directory lock poisoned".into())
                        })?;
                        match segments.get(&seg_offset_to_seal) {
                            Some(DataSegmentEntry::Open(old_handle)) => {
                                Some(Arc::clone(old_handle))
                            }
                            _ => None,
                        }
                    };
                    if let Some(old_handle) = old_handle {
                        write_open_segment(&old_handle)?.lifecycle = SL::Closed;
                    }

                    let mut new_seg = write_open_segment(&new_handle)?;
                    new_seg.append_record_expanding(timestamp, data, compress_level)?
                }
                Err(e) => return Err(e),
            };

        Ok((written_segment_offset, block_rel_off, in_block_off))
    }

    /// Try to reuse the latest occupied segment for a normal write.
    ///
    /// The common append path acquires the registry entry exactly once and
    /// returns the still-open tail. `None` means the tail cannot take the write
    /// (empty registry, over capacity, or closing) and creation is required.
    fn try_reuse_latest_segment(
        &mut self,
        _access_time: Instant,
    ) -> Result<Option<OpenDataSegment>> {
        let segment_size = self.segment_size;

        #[cfg(test)]
        test_hooks::record_append_segment_lookup();

        let latest_offset = {
            let segments = self.segments.read().map_err(|_| {
                TmslError::InvalidData("data segment directory lock poisoned".into())
            })?;
            segments.last_key_value().map(|(key, _)| *key)
        };
        if let Some(latest_offset) = latest_offset {
            let handle = self.reader().open_or_get_handle_by_offset(latest_offset)?;
            let can_reuse = {
                let seg = read_open_segment(&handle)?;
                seg.lifecycle != SL::Closed
                    && seg.data_wrote_position
                        + crate::block::BLOCK_HEADER_SIZE
                        + data::RECORD_OVERHEAD
                        <= segment_size
            };
            if can_reuse {
                return Ok(Some(handle));
            }
        }
        Ok(None)
    }

    /// Create and register a new tail segment at `current_offset`, syncing the
    /// previous tail and running the archive sink first.
    fn create_append_segment(
        &mut self,
        current_offset: u64,
        access_time: Instant,
        archive_sink: &mut Option<&mut dyn DataSegmentArchiveSink>,
    ) -> Result<OpenDataSegment> {
        let last = {
            let segments = self.segments.read().map_err(|_| {
                TmslError::InvalidData("data segment directory lock poisoned".into())
            })?;
            match segments.last_key_value() {
                Some((_, DataSegmentEntry::Open(last))) => Some(Arc::clone(last)),
                _ => None,
            }
        };
        if let Some(handle) = last {
            write_open_segment(&handle)?.sync()?;
        }
        self.archive_before_segment_create(current_offset, archive_sink)?;

        let file_name = format!("{:020}", current_offset);
        let path = self.base_dir.join(&file_name);
        let mut new_seg = DataSegment::create_with_compression_at(
            &path,
            current_offset,
            self.initial_segment_size,
            self.segment_size,
            self.compress_level,
            self.compress_type,
            access_time,
        )?;
        new_seg.set_dirty_sink(self.runtime.dirty_sink_snapshot());
        let handle = Arc::new(OpenDataSegmentState::new(new_seg));
        {
            let mut segments = self.segments.write().map_err(|_| {
                TmslError::InvalidData("data segment directory lock poisoned".into())
            })?;
            segments.insert(current_offset, DataSegmentEntry::Open(Arc::clone(&handle)));
        }
        self.next_offset += self.segment_size;
        Ok(handle)
    }

    fn archive_before_segment_create(
        &self,
        active_tail_offset: u64,
        archive_sink: &mut Option<&mut dyn DataSegmentArchiveSink>,
    ) -> Result<()> {
        let Some(sink) = archive_sink.as_mut() else {
            return Ok(());
        };
        let archived_until = sink.archived_until_offset();
        if active_tail_offset <= archived_until {
            return Ok(());
        }
        let stats = self.archivable_stats(archived_until, active_tail_offset);
        sink.archive_data_segments(active_tail_offset, &stats)
    }

    /// Get the segment size configuration.
    pub fn segment_size(&self) -> u64 {
        self.segment_size
    }

    /// Build the global cache key for an index entry block offset.
    pub fn cache_key_for_absolute_offset(&self, absolute_offset: u64) -> CacheKey {
        self.reader().cache_key_for_absolute_offset(absolute_offset)
    }

    /// Correction write: route to the latest data segment and overwrite the
    /// data bytes of the target record in its last pending raw block.
    ///
    /// The record must be the last record in the last block of the latest segment.
    /// Returns `Err` if the block_offset does not lie within the open last segment
    /// or if the segment-level overwrite checks fail.
    pub fn overwrite_in_last_block(
        &mut self,
        block_offset: u64, // logical data-stream offset across segments
        in_block_offset: u16,
        _timestamp: i64,
        new_data: &[u8],
    ) -> Result<()> {
        if self.next_offset == 0 {
            return Err(TmslError::InvalidData(
                "no segment available for correction write".into(),
            ));
        }

        let target_segment_offset = (block_offset / self.segment_size) * self.segment_size;
        let latest_segment_offset = self.next_offset.saturating_sub(self.segment_size);
        if target_segment_offset != latest_segment_offset {
            return Err(TmslError::InvalidData(format!(
                "correction write: block_offset {} is not in the latest segment {}",
                block_offset, latest_segment_offset
            )));
        }

        let seg_handle = self.lazy_open(target_segment_offset)?;
        let mut seg = write_open_segment(&seg_handle)?;

        // The block_offset is relative to each segment's data area start.
        // Each segment starts at seg.file_offset in the logical data stream.
        let seg_start = seg.file_offset;
        let seg_end_data = seg_start + seg.data_wrote_position;
        if block_offset < seg_start || block_offset >= seg_end_data {
            return Err(TmslError::InvalidData(format!(
                "correction write: block_offset {} is not in the latest segment [{}, {})",
                block_offset, seg_start, seg_end_data
            )));
        }

        let block_rel_offset = block_offset - seg_start;
        seg.overwrite_in_last_block(block_rel_offset, in_block_offset, new_data)
    }

    pub fn append_to_last_record(
        &mut self,
        block_offset: u64,
        in_block_offset: u16,
        append_data: &[u8],
    ) -> Result<u32> {
        let target_segment_offset = (block_offset / self.segment_size) * self.segment_size;
        let latest_segment_offset = self.next_offset.saturating_sub(self.segment_size);
        if target_segment_offset != latest_segment_offset {
            return Err(TmslError::InvalidData(
                "append: target block is not in the latest segment".into(),
            ));
        }
        let seg_handle = self.lazy_open(target_segment_offset)?;
        let mut seg = write_open_segment(&seg_handle)?;
        let seg_start = seg.file_offset;
        if block_offset < seg_start || block_offset >= seg_start + seg.data_wrote_position {
            return Err(TmslError::InvalidData(
                "append: block_offset is outside latest segment data".into(),
            ));
        }
        seg.append_to_last_record(block_offset - seg_start, in_block_offset, append_data)
    }

    /// Increment invalid_record_count on the data segment that contains the given offset.
    ///
    /// Routes by `absolute_offset` (same coordinate as index entries' block_offset,
    /// relative to data area starts across the data stream). Opens the segment lazily
    /// if it is currently closed, then closes it again after the increment.
    pub fn increment_invalid_record_count(&mut self, absolute_offset: u64) -> Result<bool> {
        let seg_start = self.segment_offset_for(absolute_offset);
        let open_handle = {
            let segments = self.segments.read().map_err(|_| {
                TmslError::InvalidData("data segment directory lock poisoned".into())
            })?;
            match segments.get(&seg_start) {
                Some(DataSegmentEntry::Open(handle)) => Some(Arc::clone(handle)),
                Some(DataSegmentEntry::Closed(_)) => None,
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no segment contains offset {}",
                        absolute_offset
                    )));
                }
            }
        };
        if let Some(handle) = open_handle {
            let mut seg = write_open_segment(&handle)?;
            Self::touch_segment_access(&handle, &seg, Instant::now());
            seg.increment_invalid_record_count()?;
            return Ok(false);
        }

        let mut segments = self
            .segments
            .write()
            .map_err(|_| TmslError::InvalidData("data segment directory lock poisoned".into()))?;
        let (path, file_offset) = match segments.get(&seg_start) {
            Some(DataSegmentEntry::Open(handle)) => {
                let handle = Arc::clone(handle);
                drop(segments);
                let mut seg = write_open_segment(&handle)?;
                Self::touch_segment_access(&handle, &seg, Instant::now());
                seg.increment_invalid_record_count()?;
                return Ok(false);
            }
            Some(DataSegmentEntry::Closed(meta)) => (meta.path.clone(), meta.file_offset),
            None => {
                return Err(TmslError::NotFound(format!(
                    "no segment contains offset {}",
                    absolute_offset
                )));
            }
        };
        let mut seg = DS::open_at(&path, file_offset, self.segment_size, Instant::now())?;
        seg.increment_invalid_record_count()?;
        let invalid_record_count = seg.invalid_record_count;
        seg.idle_close(self.compress_level)?;
        if let Some(DataSegmentEntry::Closed(meta)) = segments.get_mut(&seg_start) {
            meta.invalid_record_count = invalid_record_count;
        }
        Ok(true)
    }

    // ─── Read operations ─────────────────────────────────────────────────

    /// Find the segment containing the given block_absolute_offset and read the record.
    pub fn read_at_index(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        self.reader().read_at_index(entry, cache)
    }

    /// Pin the data segment and resolve the segment-relative entry without
    /// reading the mmap payload. See `DataSegmentReader::pin_point_read`.
    #[cfg(test)]
    pub(crate) fn pin_point_read(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
    ) -> Result<PinnedPointRead> {
        self.reader().pin_point_read(entry)
    }

    /// Pin a data segment for a lazy range scan. Same-segment open hits do not
    /// refresh activity; segment switches and reopen paths do.
    #[cfg(test)]
    pub(crate) fn pin_scan_read(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        previous_segment_offset: Option<u64>,
    ) -> Result<PinnedPointRead> {
        self.reader().pin_scan_read(entry, previous_segment_offset)
    }

    pub(crate) fn read_at_index_with_hot_cache_for_lazy_iter(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        segment_file_offset: u64,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<(i64, Vec<u8>)> {
        self.reader().read_at_index_with_hot_cache_for_lazy_iter(
            entry,
            segment_file_offset,
            cache,
            hot_block,
            last_data_segment_offset,
        )
    }

    pub(crate) fn read_at_index_with_hot_cache_for_scan(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        key: &CacheKey,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<(i64, Vec<u8>)> {
        self.reader().read_at_index_with_hot_cache_for_scan(
            entry,
            key,
            cache,
            hot_block,
            scratch,
            last_data_segment_offset,
        )
    }

    /// Find the segment and read the record with HotBlockCache support.
    pub fn read_at_index_with_hot_cache(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<(i64, Vec<u8>)> {
        self.reader()
            .read_at_index_with_hot_cache(entry, cache, hot_block)
    }

    pub(crate) fn read_at_index_with_hot_cache_after_probe(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        self.reader()
            .read_at_index_with_hot_cache_after_probe(entry, cache, hot_block, scratch)
    }

    /// Find the segment and read only the record data_len (lightweight).
    pub fn read_record_data_len(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<u32> {
        self.reader().read_record_data_len(entry, cache)
    }

    pub(crate) fn read_record_data_len_with_hot_cache_for_lazy_iter(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        segment_file_offset: u64,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<u32> {
        self.reader()
            .read_record_data_len_with_hot_cache_for_lazy_iter(
                entry,
                segment_file_offset,
                cache,
                hot_block,
                last_data_segment_offset,
            )
    }

    pub(crate) fn read_record_data_len_with_hot_cache_for_scan(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        key: &CacheKey,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<u32> {
        self.reader().read_record_data_len_with_hot_cache_for_scan(
            entry,
            key,
            cache,
            hot_block,
            scratch,
            last_data_segment_offset,
        )
    }

    /// Find the segment and read record data_len with HotBlockCache support.
    pub fn read_record_data_len_with_hot_cache(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<u32> {
        self.reader()
            .read_record_data_len_with_hot_cache(entry, cache, hot_block)
    }

    pub(crate) fn read_record_data_len_with_hot_cache_after_probe(
        &self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<u32> {
        self.reader()
            .read_record_data_len_with_hot_cache_after_probe(entry, cache, hot_block, scratch)
    }

    /// Delete data segments whose `max_timestamp` is strictly less than `threshold`.
    /// Must be called only when all data segments are closed (via idle_close_all).
    /// Returns stats for files removed.
    pub(crate) fn reclaim_expired_segments(&mut self, threshold: i64) -> Result<Vec<SegmentStats>> {
        let candidates: Vec<(u64, DataSegmentMeta)> = {
            let segments = self.segments.read().map_err(|_| {
                TmslError::InvalidData("data segment directory lock poisoned".into())
            })?;
            segments
                .iter()
                .filter_map(|(key, entry)| match entry {
                    DataSegmentEntry::Closed(meta)
                        if meta.max_timestamp < threshold
                            && meta.max_timestamp != TIMESTAMP_MAX_SENTINEL =>
                    {
                        Some((*key, meta.clone()))
                    }
                    _ => None,
                })
                .collect()
        };
        let mut removed = Vec::new();
        for (key, expected) in candidates {
            // Detach the closed entry under the directory write lock before file
            // I/O. Cold open also takes the write lock, so it either installs an
            // open generation first (skipping reclaim) or sees the removed entry.
            let removed_meta = {
                let mut segments = self.segments.write().map_err(|_| {
                    TmslError::InvalidData("data segment directory lock poisoned".into())
                })?;
                let still_same_closed = matches!(
                    segments.get(&key),
                    Some(DataSegmentEntry::Closed(meta))
                        if meta.file_offset == expected.file_offset
                            && meta.path == expected.path
                );
                if !still_same_closed {
                    continue;
                }
                match segments.remove(&key) {
                    Some(DataSegmentEntry::Closed(meta)) => meta,
                    _ => continue,
                }
            };
            match std::fs::remove_file(&removed_meta.path) {
                Ok(()) => {
                    removed.push(removed_meta.stats());
                    log::info!("[retention] deleted data segment: {:?}", removed_meta.path);
                }
                Err(err) => {
                    // A failed unlink must not deduct stats or lose the
                    // directory entry.
                    let restored_path = removed_meta.path.clone();
                    let mut segments = self.segments.write().map_err(|_| {
                        TmslError::InvalidData("data segment directory lock poisoned".into())
                    })?;
                    segments
                        .entry(key)
                        .or_insert(DataSegmentEntry::Closed(removed_meta));
                    log::warn!(
                        "[retention] failed to delete data segment {:?}: {} (kept directory entry)",
                        restored_path,
                        err
                    );
                }
            }
        }
        Ok(removed)
    }
}

// ─── Helper ──────────────────────────────────────────────────────────────────

use crate::header::FIXED_PREFIX_SIZE;

/// Read inspect stats from a data segment file header.
/// Opens the file, maps it briefly, reads the header, and unmaps.
/// Returns sentinel values on any error.
fn read_segment_stats(path: &Path) -> SegmentStats {
    read_segment_stats_inner(path).unwrap_or(SegmentStats {
        file_offset: 0,
        record_count: 0,
        data_size: 0,
        total_uncompressed_size: 0,
        invalid_record_count: 0,
        min_timestamp: TIMESTAMP_MIN_SENTINEL,
        max_timestamp: TIMESTAMP_MAX_SENTINEL,
    })
}

fn read_segment_stats_inner(path: &Path) -> Result<SegmentStats> {
    use std::fs::OpenOptions;
    let file = OpenOptions::new().read(true).open(path)?;
    let file_len = file.metadata()?.len();
    if file_len < FIXED_PREFIX_SIZE as u64 {
        return Ok(SegmentStats {
            file_offset: 0,
            record_count: 0,
            data_size: 0,
            total_uncompressed_size: 0,
            invalid_record_count: 0,
            min_timestamp: TIMESTAMP_MIN_SENTINEL,
            max_timestamp: TIMESTAMP_MAX_SENTINEL,
        });
    }
    // Use read-only mmap to avoid write-lock on Windows
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file)? };
    let meta = DataFileMetadata::read_from(&mmap)?;
    drop(mmap);
    drop(file);
    Ok(SegmentStats {
        file_offset: meta.file_offset as u64,
        record_count: meta.record_count,
        data_size: meta.wrote_position.saturating_sub(meta.header_size),
        total_uncompressed_size: meta.total_uncompressed_size,
        invalid_record_count: meta.invalid_record_count,
        min_timestamp: meta.min_timestamp,
        max_timestamp: meta.max_timestamp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bg::{DataSetFlushTarget, SegmentDirtySink, SegmentFlushTarget};
    use crate::dataset::DataSetKey;
    use std::fs;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    #[derive(Default)]
    struct CaptureArchiveSink {
        archived_until_offset: u64,
        calls: Vec<(u64, Vec<SegmentStats>)>,
    }

    impl DataSegmentArchiveSink for CaptureArchiveSink {
        fn archived_until_offset(&self) -> u64 {
            self.archived_until_offset
        }

        fn archive_data_segments(
            &mut self,
            archived_until_offset: u64,
            segments: &[SegmentStats],
        ) -> Result<()> {
            self.archived_until_offset = archived_until_offset;
            self.calls.push((archived_until_offset, segments.to_vec()));
            Ok(())
        }
    }

    struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);

    impl ReleaseOnDrop {
        fn new(tx: std::sync::mpsc::Sender<()>) -> Self {
            Self(Some(tx))
        }

        fn release(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            self.release();
        }
    }

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("timslite_segment_set_{}", name));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn directory(set: &DataSegmentSet) -> RwLockReadGuard<'_, BTreeMap<u64, DataSegmentEntry>> {
        set.segments
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn directory_mut(set: &mut DataSegmentSet) -> &mut BTreeMap<u64, DataSegmentEntry> {
        Arc::get_mut(&mut set.segments)
            .expect("test mutable directory access requires no detached reader handles")
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn create_closed_segment(set: &mut DataSegmentSet, file_offset: u64) -> std::path::PathBuf {
        let path = set.base_dir.join(format!("{:020}", file_offset));
        let mut seg = DataSegment::create_with_compression(
            &path,
            file_offset,
            set.initial_segment_size,
            set.segment_size,
            set.compress_level,
            set.compress_type,
        )
        .unwrap();
        seg.idle_close(set.compress_level).unwrap();
        let file_size = set.initial_segment_size;
        directory_mut(set).insert(
            file_offset,
            DataSegmentEntry::Closed(DataSegmentMeta {
                path: path.clone(),
                file_offset,
                file_size,
                min_timestamp: TIMESTAMP_MIN_SENTINEL,
                max_timestamp: TIMESTAMP_MAX_SENTINEL,
                record_count: 0,
                data_size: 0,
                total_uncompressed_size: 0,
                invalid_record_count: 0,
            }),
        );
        path
    }

    #[test]
    fn test_data_segment_set_dirty_sink_enqueues_from_segment_write() {
        let dir = temp_dir("dirty_sink_data_append");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            4096,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        let dataset = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let queue: Arc<Mutex<std::collections::VecDeque<DataSetFlushTarget>>> =
            Arc::new(Mutex::new(std::collections::VecDeque::new()));
        set.set_dirty_sink(Some(SegmentDirtySink::new(dataset.clone(), queue.clone())));

        set.append(100, b"first").unwrap();
        set.append(200, b"second").unwrap();

        let queue = queue.lock().unwrap();
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].dataset, dataset);
        assert!(matches!(
            queue[0].segment,
            SegmentFlushTarget::Data { file_offset: 0 }
        ));
    }

    #[test]
    fn test_append_after_idle_close_reattaches_dirty_sink() {
        let dir = temp_dir("dirty_sink_after_reopen");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            8192,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        let dataset = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let queue: Arc<Mutex<std::collections::VecDeque<DataSetFlushTarget>>> =
            Arc::new(Mutex::new(std::collections::VecDeque::new()));
        set.set_dirty_sink(Some(SegmentDirtySink::new(dataset.clone(), queue.clone())));

        set.append(100, b"first").unwrap();
        assert_eq!(queue.lock().unwrap().len(), 1);
        set.idle_close_all().unwrap();

        // Reopen via append; the borrowed sink must be cloned back onto the
        // reopened segment so new writes re-enqueue.
        set.append(200, b"second").unwrap();
        let queue = queue.lock().unwrap();
        assert_eq!(queue.len(), 2);
        assert_eq!(queue[1].dataset, dataset);
        assert!(matches!(
            queue[1].segment,
            SegmentFlushTarget::Data { file_offset: 0 }
        ));
    }

    #[test]
    fn test_data_segment_set_archive_sink_runs_before_new_segment_create() {
        let dir = temp_dir("archive_sink_before_data_create");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            256,
            256,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        let mut sink = CaptureArchiveSink::default();

        set.append_with_archive_sink(100, &[0u8; 100], Some(&mut sink))
            .unwrap();
        assert!(sink.calls.is_empty());

        for ts in 101..120 {
            set.append_with_archive_sink(ts, &[ts as u8; 100], Some(&mut sink))
                .unwrap();
            if !sink.calls.is_empty() {
                break;
            }
        }

        assert_eq!(sink.calls.len(), 1);
        let (archived_until, stats) = &sink.calls[0];
        assert_eq!(*archived_until, 256);
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].file_offset, 0);
        assert!(stats[0].record_count > 0);
        assert!(directory(&set).contains_key(&256));
    }

    #[test]
    fn test_lazy_open_keeps_data_segment_registries_sorted() {
        let dir = temp_dir("ordered_lazy_open");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            256,
            256,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        create_closed_segment(&mut set, 512);
        create_closed_segment(&mut set, 0);
        create_closed_segment(&mut set, 256);
        assert_eq!(
            set.closed_segments()
                .map(|meta| meta.file_offset)
                .collect::<Vec<_>>(),
            vec![0, 256, 512]
        );

        set.lazy_open(512).unwrap();
        set.lazy_open(0).unwrap();

        assert_eq!(
            directory(&set)
                .values()
                .filter_map(|entry| match entry {
                    DataSegmentEntry::Open(seg) => Some(seg.read().unwrap().file_offset),
                    DataSegmentEntry::Closed(_) => None,
                })
                .collect::<Vec<_>>(),
            vec![0, 512]
        );
        assert_eq!(
            set.closed_segments()
                .map(|meta| meta.file_offset)
                .collect::<Vec<_>>(),
            vec![256]
        );
    }

    #[test]
    fn test_increment_invalid_record_count_uses_computed_closed_offset() {
        let dir = temp_dir("invalid_count_closed_lookup");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            256,
            256,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        let path = create_closed_segment(&mut set, 256);

        set.increment_invalid_record_count(300).unwrap();

        let reopened = DataSegment::open(&path, 256, 256).unwrap();
        assert_eq!(reopened.invalid_record_count, 1);
        assert_eq!(set.open_len(), 0);
        assert_eq!(set.closed_len(), 1);
    }

    #[test]
    fn test_segment_size_returns_correct_value() {
        let dir = temp_dir("segment_size");
        let set = DataSegmentSet::new_with_compression(
            &dir,
            8192,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        assert_eq!(set.segment_size(), 8192);
    }

    #[test]
    fn test_segment_offset_for_calculation() {
        let dir = temp_dir("seg_offset_for");
        let set = DataSegmentSet::new_with_compression(
            &dir,
            256,
            256,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        assert_eq!(set.segment_offset_for(0), 0);
        assert_eq!(set.segment_offset_for(100), 0);
        assert_eq!(set.segment_offset_for(255), 0);
        assert_eq!(set.segment_offset_for(256), 256);
        assert_eq!(set.segment_offset_for(300), 256);
        assert_eq!(set.segment_offset_for(511), 256);
        assert_eq!(set.segment_offset_for(512), 512);
    }

    #[test]
    fn test_append_single_record() {
        let dir = temp_dir("append_single");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            4096,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        let (seg_off, blk_rel, in_blk) = set.append(100, b"hello").unwrap();
        assert_eq!(seg_off, 0);
        assert_eq!(blk_rel, 0);
        assert_eq!(in_blk, 0);
        assert_eq!(set.total_len(), 1);
        assert_eq!(set.open_len(), 1);
        assert_eq!(set.closed_len(), 0);
    }

    #[test]
    fn test_append_multiple_records() {
        let dir = temp_dir("append_multi");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            4096,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        let r1 = set.append(100, b"first").unwrap();
        let r2 = set.append(200, b"second").unwrap();
        let r3 = set.append(300, b"third").unwrap();

        assert_eq!(r1.0, 0);
        assert_eq!(r2.0, 0);
        assert_eq!(r3.0, 0);
        assert_eq!(r1.1, 0);
        assert_eq!(r2.1, 0);
        assert_eq!(r3.1, 0);
        assert!(r3.2 > r2.2);
        assert!(r2.2 > r1.2);
        assert_eq!(set.total_len(), 1);
    }

    #[test]
    fn test_append_triggers_segment_creation() {
        let dir = temp_dir("append_new_seg");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            256,
            256,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        let data1 = vec![0u8; 100];
        let data2 = vec![1u8; 100];

        let r1 = set.append(100, &data1).unwrap();
        assert_eq!(r1.0, 0);

        let mut last_seg = r1.0;
        for i in 0..50 {
            let payload = vec![(i % 256) as u8; 30];
            if let Ok(r) = set.append(200 + i as i64, &payload) {
                last_seg = r.0;
            } else {
                break;
            }
        }
        assert!(set.total_len() >= 1);

        let r_new = set.append(500, &data2);
        if r_new.is_ok() {
            assert!(set.total_len() >= 1);
            let last = *directory(&set).last_key_value().unwrap().0;
            assert!(last >= last_seg);
        }
    }

    #[test]
    fn test_append_reuses_latest_with_single_registry_lookup() {
        let dir = temp_dir("append_reuse_single_lookup");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            8192,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        let (seg_off, _, _) = set.append(100, b"first").unwrap();
        assert_eq!(seg_off, 0);
        assert_eq!(set.total_len(), 1);
        let next_offset_after_first = set.next_offset;
        assert_eq!(next_offset_after_first, 8192);

        let mut sink = CaptureArchiveSink::default();
        test_hooks::reset_append_segment_lookups();

        let (seg_off, _, _) = set
            .append_with_archive_sink(200, b"second", Some(&mut sink))
            .unwrap();

        assert_eq!(seg_off, 0);
        assert_eq!(
            test_hooks::append_segment_lookups(),
            1,
            "hot append must acquire the registry entry exactly once"
        );
        assert_eq!(set.total_len(), 1, "hot append must not create a segment");
        assert_eq!(set.next_offset, next_offset_after_first);
        assert!(sink.calls.is_empty(), "reuse must not archive");
    }

    #[test]
    fn test_append_reuses_idle_closed_latest_after_lazy_reopen() {
        let dir = temp_dir("append_reuse_idle_closed");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            8192,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        set.append(100, b"first").unwrap();
        set.idle_close_all().unwrap();
        assert_eq!(set.open_len(), 0);
        assert_eq!(set.closed_len(), 1);
        let next_offset_after_first = set.next_offset;

        let mut sink = CaptureArchiveSink::default();
        test_hooks::reset_append_segment_lookups();

        let (seg_off, _, _) = set
            .append_with_archive_sink(200, b"second", Some(&mut sink))
            .unwrap();

        assert_eq!(
            seg_off, 0,
            "idle-closed tail must be reopened, not replaced"
        );
        assert_eq!(
            test_hooks::append_segment_lookups(),
            1,
            "lazy reopen reuses the tail through a single registry lookup"
        );
        assert_eq!(set.total_len(), 1);
        assert_eq!(set.open_len(), 1);
        assert_eq!(set.closed_len(), 0);
        assert_eq!(set.next_offset, next_offset_after_first);
        assert!(sink.calls.is_empty());
    }

    #[test]
    fn test_append_lazy_reopen_failure_propagates_without_new_segment() {
        let dir = temp_dir("append_lazy_reopen_failure");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            8192,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        set.append(100, b"first").unwrap();
        set.idle_close_all().unwrap();
        let next_offset_after_first = set.next_offset;

        let path = set.base_dir.join(format!("{:020}", 0));
        fs::remove_file(&path).unwrap();

        let result = set.append(200, b"second");

        assert!(
            result.is_err(),
            "lazy reopen failure must propagate to the caller"
        );
        assert_eq!(set.total_len(), 1, "must not silently create a new segment");
        assert_eq!(set.next_offset, next_offset_after_first);
    }

    #[test]
    fn test_overwrite_in_last_block() {
        let dir = temp_dir("overwrite_last");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            4096,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        let (seg_off, blk_rel, in_blk) = set.append(100, b"original").unwrap();
        assert_eq!(seg_off, 0);
        assert_eq!(blk_rel, 0);
        assert_eq!(in_blk, 0);

        set.overwrite_in_last_block(0, 0, 100, b"modified").unwrap();

        let seg = set.lazy_open(0).unwrap();
        assert!(seg.read().unwrap().pending_block_offset.is_some());
    }

    #[test]
    fn test_append_to_last_record() {
        let dir = temp_dir("append_last_rec");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            8192,
            4096,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        let (seg_off, blk_rel, in_blk) = set.append(100, b"hello").unwrap();
        assert_eq!(seg_off, 0);
        assert_eq!(blk_rel, 0);

        let old_data_len = set.append_to_last_record(0, in_blk, b" world").unwrap();
        assert_eq!(old_data_len, 5);

        let seg = set.lazy_open(0).unwrap();
        assert!(seg.read().unwrap().pending_block_offset.is_some());
    }

    fn incompressible_bytes(len: usize) -> Vec<u8> {
        let mut state = 0x1234_5678u32;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect()
    }

    #[test]
    fn test_append_default_geometry_accepts_700kib_incompressible_record() {
        let dir = temp_dir("append_700kib_fresh");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            64 * 1024 * 1024,
            256 * 1024,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        let data = incompressible_bytes(700 * 1024);

        let (seg_off, block_rel, in_block) = set.append(100, &data).unwrap();
        let idx = ReadIndexEntry {
            timestamp: 100,
            block_offset: seg_off + block_rel,
            in_block_offset: in_block,
        };
        let (ts, read) = set.read_at_index(&idx, None).unwrap();
        assert_eq!(ts, 100);
        assert_eq!(read, data);
    }

    #[test]
    fn test_append_rollover_new_segment_accepts_700kib_incompressible_record() {
        let dir = temp_dir("append_700kib_rollover");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            1024 * 1024,
            256 * 1024,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        let first = incompressible_bytes(700 * 1024);
        let mut second = incompressible_bytes(700 * 1024);
        second[0] ^= 0xFF;

        let (seg1, block1, ib1) = set.append(100, &first).unwrap();
        let (seg2, block2, ib2) = set.append(200, &second).unwrap();
        assert!(seg2 > seg1, "expected rollover to a new segment");
        assert_eq!(set.total_len(), 2);

        let idx1 = ReadIndexEntry {
            timestamp: 100,
            block_offset: seg1 + block1,
            in_block_offset: ib1,
        };
        let idx2 = ReadIndexEntry {
            timestamp: 200,
            block_offset: seg2 + block2,
            in_block_offset: ib2,
        };
        assert_eq!(set.read_at_index(&idx1, None).unwrap(), (100, first));
        assert_eq!(set.read_at_index(&idx2, None).unwrap(), (200, second));
    }

    #[test]
    fn test_append_record_larger_than_segment_max_returns_segment_full() {
        let dir = temp_dir("append_over_max");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            512 * 1024,
            256 * 1024,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();
        let data = incompressible_bytes(700 * 1024);

        let err = set.append(100, &data).unwrap_err();
        assert!(matches!(err, TmslError::SegmentFull), "got {err:?}");
    }

    #[test]
    fn test_expand_segment() {
        let dir = temp_dir("expand_seg");
        let mut set = DataSegmentSet::new_with_compression(
            &dir,
            4096,
            256,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap();

        let r1 = set.append(100, b"a").unwrap();
        assert_eq!(r1.0, 0);

        let big_data = vec![0u8; 150];
        let r2 = set.append(200, &big_data);
        if let Ok(val) = r2 {
            assert_eq!(val.0, 0);
        }

        assert_eq!(set.total_len(), 1);
        let stats = set.active_tail_stats().unwrap();
        assert_eq!(stats.file_offset, 0);
    }

    fn new_test_set(name: &str, segment_size: u64, initial_size: u64) -> DataSegmentSet {
        let dir = temp_dir(name);
        DataSegmentSet::new_with_compression(
            &dir,
            segment_size,
            initial_size,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
        )
        .unwrap()
    }

    fn is_open(set: &DataSegmentSet, offset: u64) -> bool {
        matches!(directory(set).get(&offset), Some(DataSegmentEntry::Open(_)))
    }

    fn is_open_dirty(set: &DataSegmentSet, offset: u64) -> bool {
        matches!(
            directory(set).get(&offset),
            Some(DataSegmentEntry::Open(seg)) if !seg.read().unwrap().is_flushed
        )
    }

    fn is_closed(set: &DataSegmentSet, offset: u64) -> bool {
        matches!(
            directory(set).get(&offset),
            Some(DataSegmentEntry::Closed(_))
        )
    }

    fn open_segment_access_time(set: &DataSegmentSet, offset: u64) -> Option<Instant> {
        match directory(set).get(&offset) {
            Some(DataSegmentEntry::Open(seg)) => Some(seg.read().unwrap().last_access_at),
            _ => None,
        }
    }

    fn set_open_segment_access_time(set: &mut DataSegmentSet, offset: u64, at: Instant) {
        match directory_mut(set).get_mut(&offset) {
            Some(DataSegmentEntry::Open(seg)) => {
                Arc::get_mut(seg).unwrap().force_access_time_for_test(at);
            }
            _ => panic!("segment at offset {offset} is not open"),
        }
    }

    fn create_rollover_set(
        name: &str,
    ) -> (
        DataSegmentSet,
        u64,
        u64,
        ReadIndexEntry,
        ReadIndexEntry,
        Vec<u8>,
        Vec<u8>,
    ) {
        let mut set = new_test_set(name, 512, 512);
        let first = incompressible_bytes(200);
        let mut second = incompressible_bytes(200);
        second[0] ^= 0xFF;
        let (seg1, block1, ib1) = set.append(100, &first).unwrap();
        let (seg2, block2, ib2) = set.append(200, &second).unwrap();
        assert_eq!(seg1, 0);
        assert!(seg2 > seg1, "expected rollover to a second data segment");
        assert_eq!(set.total_len(), 2);
        let idx1 = ReadIndexEntry {
            timestamp: 100,
            block_offset: seg1 + block1,
            in_block_offset: ib1,
        };
        let idx2 = ReadIndexEntry {
            timestamp: 200,
            block_offset: seg2 + block2,
            in_block_offset: ib2,
        };
        (set, seg1, seg2, idx1, idx2, first, second)
    }

    #[test]
    fn test_idle_close_expired_closes_only_cold_data_segments_and_reopens() {
        let (mut set, seg1, seg2, idx1, idx2, first, second) =
            create_rollover_set("idle_close_selective");
        set.idle_close_all().unwrap();
        assert_eq!(set.open_len(), 0);
        assert_eq!(set.closed_len(), 2);

        let timeout = Duration::from_secs(120);
        let (ts, data) = set.read_at_index(&idx1, None).unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, first.clone());
        let (ts, data) = set.read_at_index(&idx2, None).unwrap();
        assert_eq!(ts, 200);
        assert_eq!(data, second.clone());
        assert_eq!(set.open_len(), 2);

        let stale = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg1, stale);
        set.idle_close_expired(Instant::now(), timeout).unwrap();

        assert!(is_closed(&set, seg1));
        assert!(is_open(&set, seg2));
        assert_eq!(set.open_len(), 1);
        assert_eq!(set.closed_len(), 1);

        // Historical read reopens the cold segment; reading the already-open
        // hot segment refreshes its own access clock.
        let stale = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg2, stale);
        let before_reads = Instant::now();
        assert_eq!(set.read_at_index(&idx1, None).unwrap().1, first);
        assert_eq!(set.read_at_index(&idx2, None).unwrap().1, second);
        assert!(open_segment_access_time(&set, seg1).unwrap() >= before_reads);
        assert!(open_segment_access_time(&set, seg2).unwrap() >= before_reads);
        let after_reads = Instant::now();
        set.idle_close_expired(after_reads + Duration::from_secs(60), timeout)
            .unwrap();
        assert_eq!(set.open_len(), 2);
        set.idle_close_expired(after_reads + Duration::from_secs(130), timeout)
            .unwrap();
        assert_eq!(set.open_len(), 0);
    }

    #[test]
    fn test_idle_close_expired_preserves_pending_tail_append_after_reopen() {
        let mut set = new_test_set("idle_close_pending_tail", 8192, 4096);
        let dataset = DataSetKey {
            name: "test".into(),
            dataset_type: "data".into(),
        };
        let queue: Arc<Mutex<std::collections::VecDeque<DataSetFlushTarget>>> =
            Arc::new(Mutex::new(std::collections::VecDeque::new()));
        set.set_dirty_sink(Some(SegmentDirtySink::new(dataset.clone(), queue.clone())));

        let (seg_offset, block_rel, in_block) = set.append(100, b"hello").unwrap();
        assert_eq!(seg_offset, 0);
        assert_eq!(queue.lock().unwrap().len(), 1);

        let timeout = Duration::from_secs(120);
        set.idle_close_expired(Instant::now() + Duration::from_secs(200), timeout)
            .unwrap();
        assert_eq!(set.open_len(), 0);
        assert_eq!(set.closed_len(), 1);
        {
            let queue = queue.lock().unwrap();
            assert_eq!(queue.len(), 1);
            assert_eq!(queue[0].dataset, dataset);
            assert!(matches!(
                queue[0].segment,
                SegmentFlushTarget::Data { file_offset } if file_offset == seg_offset
            ));
        }

        let old_len = set
            .append_to_last_record(seg_offset + block_rel, in_block, b" world")
            .unwrap();
        assert_eq!(old_len, 5);
        assert_eq!(set.open_len(), 1);
        assert_eq!(set.closed_len(), 0);
        {
            let queue = queue.lock().unwrap();
            assert_eq!(queue.len(), 2);
            assert!(queue.iter().all(|target| target.dataset == dataset
                && matches!(
                    target.segment,
                    SegmentFlushTarget::Data { file_offset } if file_offset == seg_offset
                )));
        }
        match directory(&set).get(&seg_offset) {
            Some(DataSegmentEntry::Open(seg)) => {
                let seg = seg.read().unwrap();
                assert_eq!(seg.pending_block_offset, Some(block_rel));
                assert_eq!(seg.pending_record_count, 1);
            }
            _ => panic!("reopened pending tail must be open"),
        }

        let stale = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg_offset, stale);
        let old_len = set
            .append_to_last_record(seg_offset + block_rel, in_block, b"!")
            .unwrap();
        assert_eq!(old_len, b"hello world".len() as u32);
        assert!(open_segment_access_time(&set, seg_offset).unwrap() > stale);
        let (ts, data) = set
            .read_at_index(&idx_for(seg_offset, block_rel, in_block), None)
            .unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"hello world!".to_vec());

        let after_ops = Instant::now();
        set.idle_close_expired(after_ops + Duration::from_secs(100), timeout)
            .unwrap();
        assert_eq!(set.open_len(), 1);
        set.idle_close_expired(after_ops + Duration::from_secs(130), timeout)
            .unwrap();
        assert_eq!(set.open_len(), 0);
    }

    fn idx_for(seg_offset: u64, block_rel: u64, in_block: u16) -> ReadIndexEntry {
        ReadIndexEntry {
            timestamp: 100,
            block_offset: seg_offset + block_rel,
            in_block_offset: in_block,
        }
    }

    fn append_sealed_block(set: &mut DataSegmentSet) -> (u64, ReadIndexEntry) {
        let (seg_offset, block_rel, in_block) = set.append(100, b"cached-record").unwrap();
        {
            let seg = set.open_segments_mut().next().unwrap();
            seg.seal_pending_block(6).unwrap();
            seg.clear_pending();
        }
        let idx = ReadIndexEntry {
            timestamp: 100,
            block_offset: seg_offset + block_rel,
            in_block_offset: in_block,
        };
        (seg_offset, idx)
    }

    #[test]
    fn test_local_scan_cache_hit_does_not_refresh_segment_access() {
        let mut set = new_test_set("idle_close_scan_cache_no_refresh", 4096, 4096);
        let (seg_offset, idx) = append_sealed_block(&mut set);
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        let (ts, data) = set
            .read_at_index_with_hot_cache_after_probe(&idx, None, &mut hot, Some(&mut scratch))
            .unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"cached-record".to_vec());

        let old_access = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg_offset, old_access);
        let (ts, data) = set
            .read_at_index_with_hot_cache_after_probe(&idx, None, &mut hot, Some(&mut scratch))
            .unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"cached-record".to_vec());
        assert_eq!(
            open_segment_access_time(&set, seg_offset),
            Some(old_access),
            "local scan cache hit must not refresh segment access"
        );

        let timeout = Duration::from_secs(120);
        set.idle_close_expired(Instant::now(), timeout).unwrap();
        assert!(is_closed(&set, seg_offset));
    }

    #[test]
    fn test_global_cache_header_read_refreshes_segment_access() {
        let mut set = new_test_set("idle_close_global_cache_counts", 4096, 4096);
        let (seg_offset, idx) = append_sealed_block(&mut set);
        let cache = BlockCache::new(1024 * 1024);

        let (ts, data) = set.read_at_index(&idx, Some(&cache)).unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"cached-record".to_vec());
        assert_eq!(cache.stats().entry_count, 1);

        let old_access = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg_offset, old_access);
        let before_second = Instant::now();
        let (ts, data) = set.read_at_index(&idx, Some(&cache)).unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"cached-record".to_vec());
        let refreshed = open_segment_access_time(&set, seg_offset).unwrap();
        assert!(
            refreshed >= before_second && refreshed > old_access,
            "global cache hit still reads the block header and refreshes access"
        );

        let timeout = Duration::from_secs(120);
        let after_second = Instant::now();
        set.idle_close_expired(after_second + Duration::from_secs(100), timeout)
            .unwrap();
        assert!(is_open(&set, seg_offset));
        set.idle_close_expired(after_second + Duration::from_secs(130), timeout)
            .unwrap();
        assert!(is_closed(&set, seg_offset));
    }

    #[test]
    fn test_maintenance_does_not_refresh_segment_access() {
        let mut set = new_test_set("idle_close_maintenance_no_refresh", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"maint").unwrap();
        let idx = ReadIndexEntry {
            timestamp: 100,
            block_offset: seg_offset + block_rel,
            in_block_offset: in_block,
        };
        set.idle_close_all().unwrap();
        set.read_at_index(&idx, None).unwrap();
        let tracked_access = Instant::now() - Duration::from_secs(100);
        set_open_segment_access_time(&mut set, seg_offset, tracked_access);

        set.sync_all().unwrap();
        let _ = set.active_tail_stats();
        let _ = set.open_len();
        let _ = set.closed_len();
        let _ = set.archivable_stats(0, u64::MAX);
        assert_eq!(
            open_segment_access_time(&set, seg_offset),
            Some(tracked_access),
            "maintenance must not refresh the segment access clock"
        );
        let timeout = Duration::from_secs(120);
        set.idle_close_expired(Instant::now(), timeout).unwrap();
        assert!(is_open(&set, seg_offset));
        set.idle_close_expired(Instant::now() + Duration::from_secs(30), timeout)
            .unwrap();
        assert!(is_closed(&set, seg_offset));
    }

    #[test]
    fn test_idle_close_expired_sync_failure_keeps_open_dirty_and_closes_others() {
        let (mut set, seg1, seg2, idx1, _idx2, _first, _second) =
            create_rollover_set("idle_close_sync_failure");
        let timeout = Duration::from_secs(120);
        let stale = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg1, stale);
        set.increment_invalid_record_count(idx1.block_offset)
            .unwrap();
        assert!(open_segment_access_time(&set, seg1).unwrap() > stale);
        assert!(is_open_dirty(&set, seg1));
        assert!(is_open_dirty(&set, seg2));

        let check_now = Instant::now() + Duration::from_secs(200);
        crate::segment::data::test_hooks::arm_idle_close_failure();
        let err = set.idle_close_expired(check_now, timeout).unwrap_err();
        assert!(
            err.to_string().contains("injected idle close"),
            "got {err:?}"
        );

        assert!(is_open_dirty(&set, seg1));
        assert!(matches!(
            directory(&set).get(&seg1),
            Some(DataSegmentEntry::Open(seg)) if seg.read().unwrap().mmap.is_some()
        ));
        assert!(is_closed(&set, seg2));

        set.idle_close_expired(check_now, timeout).unwrap();
        assert!(is_closed(&set, seg1));
        assert_eq!(set.open_len(), 0);
    }

    #[test]
    fn test_idle_close_all_sync_failure_keeps_open_entry() {
        let mut set = new_test_set("idle_close_all_failure", 4096, 4096);
        let (seg_offset, ..) = set.append(100, b"dirty").unwrap();
        crate::segment::data::test_hooks::arm_idle_close_failure();
        let err = set.idle_close_all().unwrap_err();
        assert!(
            err.to_string().contains("injected idle close"),
            "got {err:?}"
        );
        assert!(is_open_dirty(&set, seg_offset));
        assert!(matches!(
            directory(&set).get(&seg_offset),
            Some(DataSegmentEntry::Open(seg)) if seg.read().unwrap().mmap.is_some()
        ));
        set.idle_close_all().unwrap();
        assert!(is_closed(&set, seg_offset));
    }

    #[test]
    fn test_open_segment_access_refresh_does_not_need_write_guard() {
        let mut set = new_test_set("open_access_refresh_shared_guard", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"record").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let handle = match directory(&set).get(&seg_offset) {
            Some(DataSegmentEntry::Open(handle)) => Arc::clone(handle),
            _ => panic!("appended segment must be open"),
        };
        let held_guard = read_open_segment(&handle).unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = set.read_at_index(&idx, None);
            tx.send(result).expect("send resolve result");
        });

        // The refresh path for an already-open mapping must complete while the
        // first reader still owns its shared guard.
        let received = rx.recv_timeout(Duration::from_secs(5));
        drop(held_guard);
        worker.join().expect("resolve worker must not panic");
        let result = received.expect(
            "locating an already-open segment must complete before the earlier read guard is released",
        );
        assert_eq!(result.unwrap(), (100, b"record".to_vec()));
    }

    #[test]
    fn test_pin_point_read_of_open_historical_segment_does_not_need_exclusive_directory() {
        let (set, _seg1, _seg2, idx1, _idx2, first, _second) =
            create_rollover_set("pin_open_history_shared_directory");
        let set_ref = &set;
        let idx_ref = &idx1;
        let received = std::thread::scope(|scope| {
            let directory_guard = directory(&set);
            let (tx, rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let result = set_ref.pin_point_read(idx_ref).and_then(|pin| {
                    let guard = pin.lock_segment()?;
                    pin.read(&guard, None)
                });
                let _ = tx.send(result);
            });
            let received = rx.recv_timeout(Duration::from_secs(2));
            drop(directory_guard);
            received
        });
        let result = received.expect(
            "pin_point_read of an already-open historical segment must not require an exclusive directory guard",
        );
        assert_eq!(result.unwrap(), (100, first));
    }

    #[test]
    fn test_concurrent_cold_open_maps_segment_once() {
        let mut set = new_test_set("cold_open_unique_mapping", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"cold").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        set.idle_close_all().unwrap();
        assert!(is_closed(&set, seg_offset));

        let (open_started_tx, open_started_rx) = std::sync::mpsc::channel();
        let (release_open_tx, release_open_rx) = std::sync::mpsc::channel();
        crate::segment::data::test_hooks::arm_open_at_hook(move || {
            let _ = open_started_tx.send(());
            let _ = release_open_rx.recv();
        });

        let set_ref = &set;
        let idx_ref1 = &idx;
        let idx_ref2 = &idx;
        let (first, second, second_waited) = std::thread::scope(|scope| {
            let mut release = ReleaseOnDrop::new(release_open_tx);
            let (h1_tx, h1_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let result = set_ref
                    .pin_point_read(idx_ref1)
                    .map(|pin| Arc::clone(&pin.handle));
                let _ = h1_tx.send(result);
            });
            let started = open_started_rx.recv_timeout(Duration::from_secs(2));
            assert!(started.is_ok(), "first cold open must enter file I/O");

            let (h2_tx, h2_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let result = set_ref
                    .pin_point_read(idx_ref2)
                    .map(|pin| Arc::clone(&pin.handle));
                let _ = h2_tx.send(result);
            });
            let second_waited = matches!(
                h2_rx.recv_timeout(Duration::from_millis(150)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            );
            release.release();

            let first = h1_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("first cold-open lookup must finish after release");
            let second = h2_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("second cold-open lookup must finish after release");
            (first, second, second_waited)
        });
        crate::segment::data::test_hooks::clear_open_at_hook();

        let first = first.expect("first cold open");
        let second = second.expect("second cold open");
        assert!(
            second_waited,
            "second lookup must wait for the in-flight open instead of mapping twice"
        );
        assert!(
            Arc::ptr_eq(&first, &second),
            "both lookups must share one open segment handle"
        );
        assert!(matches!(
            directory(&set).get(&seg_offset),
            Some(DataSegmentEntry::Open(handle)) if Arc::ptr_eq(handle, &first)
        ));
        assert_eq!(set.open_len(), 1);
    }

    #[test]
    fn test_open_read_segment_keeps_closed_generation_closed_and_sync_failure_preserves_mapping() {
        let mut set = new_test_set("open_read_segment_generation", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"generation").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let reader = set.reader();
        let opened = reader.open_read_segment(idx.block_offset).unwrap();
        assert!(opened.contains_offset(seg_offset));
        assert!(opened.contains_offset(seg_offset + set.segment_size - 1));
        assert!(!opened.contains_offset(seg_offset + set.segment_size));
        if seg_offset > 0 {
            assert!(!opened.contains_offset(seg_offset - 1));
        } else {
            assert!(!opened.contains_offset(u64::MAX));
        }

        // Open handles cover tail growth in the same immutable range.
        let (tail_seg, block_rel, in_block) = set.append(200, b"tail-growth").unwrap();
        assert_eq!(tail_seg, seg_offset);
        let tail_entry = ReadIndexEntry {
            timestamp: 200,
            block_offset: seg_offset + block_rel,
            in_block_offset: in_block,
        };
        assert!(opened.contains_offset(tail_entry.block_offset));
        let tail_pin = opened.pin_read(&tail_entry).unwrap();
        let guard = opened.lock_read().unwrap();
        assert_eq!(
            tail_pin.read(&guard, None).unwrap(),
            (200, b"tail-growth".to_vec())
        );
        drop(guard);
        let pin = opened.pin_read(&idx).unwrap();
        let guard = opened.lock_read().unwrap();
        assert_eq!(
            pin.read(&guard, None).unwrap(),
            (100, b"generation".to_vec())
        );
        drop(guard);

        // A failed close sync keeps the published mapping and handle readable.
        crate::segment::data::test_hooks::arm_idle_close_failure();
        let err = set.idle_close_all().unwrap_err();
        assert!(
            matches!(err, TmslError::Io(_)),
            "expected injected sync failure, got {err:?}"
        );
        assert!(is_open(&set, seg_offset));
        let pin = opened.pin_read(&idx).unwrap();
        let guard = opened.lock_read().unwrap();
        assert_eq!(
            pin.read(&guard, None).unwrap(),
            (100, b"generation".to_vec())
        );
        drop(guard);

        // Retrying close succeeds. The old handle never revives, while a fresh
        // directory open produces a readable new generation.
        set.idle_close_all().unwrap();
        assert!(is_closed(&set, seg_offset));
        let err = match opened.lock_read() {
            Ok(_) => panic!("closed generation must reject reads"),
            Err(err) => err,
        };
        assert!(matches!(err, TmslError::MmapError(_)), "got {err:?}");

        let reopened = reader.open_read_segment(idx.block_offset).unwrap();
        assert!(reopened.contains_offset(tail_entry.block_offset));
        let tail_pin = reopened.pin_read(&tail_entry).unwrap();
        let guard = reopened.lock_read().unwrap();
        assert_eq!(
            tail_pin.read(&guard, None).unwrap(),
            (200, b"tail-growth".to_vec())
        );
        drop(guard);

        let stale_err = match opened.lock_read() {
            Ok(_) => panic!("old handle must stay closed after reopen"),
            Err(err) => err,
        };
        assert!(
            matches!(stale_err, TmslError::MmapError(_)),
            "old handle must stay closed after reopen: {stale_err:?}"
        );
    }

    #[test]
    fn test_idle_closed_pinned_handle_does_not_remap_or_recreate_reclaimed_segment() {
        let mut set = new_test_set("retired_pin_no_remap", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"retired").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let pin = set.pin_point_read(&idx).unwrap();
        let old_handle = Arc::clone(&pin.handle);
        assert!(old_handle.read().unwrap().mmap.is_some());

        set.idle_close_all().unwrap();
        let path = set.base_dir.join(format!("{:020}", seg_offset));
        let removed = set.reclaim_expired_segments(i64::MAX).unwrap();
        assert_eq!(removed.len(), 1);
        assert!(!path.exists());

        let err = pin
            .lock_segment()
            .and_then(|seg| pin.read(&seg, None))
            .unwrap_err();
        assert!(matches!(err, TmslError::MmapError(_)), "got {err:?}");
        assert!(old_handle.read().unwrap().mmap.is_none());
        assert!(!path.exists());
    }

    #[test]
    fn test_try_lock_segment_returns_none_after_idle_close_unmaps_pin() {
        let mut set = new_test_set("try_lock_segment_idle_closed", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"pinned").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let pin = set.pin_point_read(&idx).unwrap();
        assert!(pin.try_lock_segment().unwrap().is_some());

        set.idle_close_all().unwrap();
        assert!(pin.try_lock_segment().unwrap().is_none());
    }

    #[test]
    fn test_try_lock_segment_rejects_revoked_reader_even_while_open() {
        let mut set = new_test_set("try_lock_segment_revoked", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"revoked").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let pin = set.pin_point_read(&idx).unwrap();
        assert!(is_open(&set, seg_offset));

        set.revoke_reader();
        let err = pin
            .try_lock_segment()
            .err()
            .expect("revoked reader must reject pinned segment lock");
        let reader_err = set
            .reader()
            .pin_point_read(&idx)
            .err()
            .expect("revoked reader pin must fail");
        match (&err, &reader_err) {
            (TmslError::InvalidData(err_msg), TmslError::InvalidData(reader_msg)) => {
                assert_eq!(err_msg, reader_msg);
            }
            other => panic!("expected matching revoked reader errors: {other:?}"),
        }
        assert!(is_open(&set, seg_offset));
    }

    #[test]
    fn test_idle_closed_retained_handle_cannot_remap() {
        let mut set = new_test_set("retired_handle_no_remap", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"retained").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let pin = set.pin_point_read(&idx).unwrap();
        let old_handle = Arc::clone(&pin.handle);

        set.idle_close_all().unwrap();
        let mut old_seg = old_handle.write().unwrap();
        assert!(old_seg.mmap.is_none());
        let err = old_seg.ensure_open(6).unwrap_err();
        assert!(matches!(err, TmslError::MmapError(_)), "got {err:?}");
        assert!(old_seg.mmap.is_none());
    }

    #[test]
    fn test_detached_reader_reads_closed_history_while_writer_advances_tail() {
        let (mut set, seg1, seg2, idx1, _idx2, first, _second) =
            create_rollover_set("detached_reader_history_writer_tail");
        let stale = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg1, stale);
        set.idle_close_expired(Instant::now(), Duration::from_secs(120))
            .unwrap();
        assert!(is_closed(&set, seg1));
        assert!(is_open(&set, seg2));

        let reader = set.reader();
        let (open_started_tx, open_started_rx) = std::sync::mpsc::channel();
        let (release_open_tx, release_open_rx) = std::sync::mpsc::channel();
        crate::segment::data::test_hooks::arm_open_at_hook(move || {
            let _ = open_started_tx.send(());
            let _ = release_open_rx.recv();
        });

        let reader_idx = idx1;
        let (reader_tx, reader_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let mut release = ReleaseOnDrop::new(release_open_tx);
            scope.spawn(move || {
                let result = reader.pin_point_read(&reader_idx).and_then(|pin| {
                    let guard = pin.lock_segment()?;
                    pin.read(&guard, None)
                });
                let _ = reader_tx.send(result);
            });

            open_started_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("reader cold open must enter file I/O");

            let set_ref = &mut set;
            let (writer_tx, writer_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let result = set_ref.append(300, b"tail-while-reader-history");
                let _ = writer_tx.send(result);
            });
            let writer_waited = matches!(
                writer_rx.recv_timeout(Duration::from_millis(150)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            );
            release.release();
            assert!(
                writer_waited,
                "cold open must serialize same-directory tail lookup"
            );

            let reader_result = reader_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("reader must finish after releasing open hook");
            let writer_result = writer_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("writer must finish after cold open releases directory");
            match &writer_result {
                Ok((seg, _, _)) if *seg >= seg2 => {}
                other => panic!("tail writer must finish after cold open publishes: {other:?}"),
            }
            let (timestamp, data) = reader_result.expect("reader cold open result");
            assert_eq!(timestamp, 100);
            assert_eq!(data, first);
        });
        crate::segment::data::test_hooks::clear_open_at_hook();
        assert!(is_open(&set, seg1));
        assert!(is_open(&set, seg2));

        // Holding a historical segment guard from a detached reader must not
        // block writer progress on a different tail segment.
        let held_pin = reader_for(&set).pin_point_read(&idx1).unwrap();
        let held_guard = held_pin.lock_segment().unwrap();
        let (tail_seg, _, _) = set.append(400, b"tail-while-history-guard").unwrap();
        assert!(tail_seg >= seg2);
        let (timestamp, data) = held_pin.read(&held_guard, None).unwrap();
        assert_eq!(timestamp, 100);
        assert_eq!(data, first);
    }

    fn reader_for(set: &DataSegmentSet) -> DataSegmentReader {
        set.reader()
    }

    #[test]
    fn test_revoked_reader_blocks_inflight_and_future_cold_open() {
        let mut set = new_test_set("reader_revoke_blocks_cold_open", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"revoked").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        set.idle_close_all().unwrap();
        assert!(is_closed(&set, seg_offset));

        let reader = set.reader();
        let reader_for_open = reader.clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        crate::segment::data::test_hooks::arm_open_at_hook(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });

        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let retained = std::thread::scope(|scope| {
            let mut release = ReleaseOnDrop::new(release_tx);
            scope.spawn(move || {
                let result = reader_for_open.open_read_segment(idx.block_offset);
                let _ = result_tx.send(result);
            });
            started_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("cold open must enter file I/O");

            let (revoked_tx, revoked_rx) = std::sync::mpsc::channel();
            let set_ref = &set;
            scope.spawn(move || {
                set_ref.revoke_reader();
                let _ = revoked_tx.send(());
            });
            let revoke_waited = matches!(
                revoked_rx.recv_timeout(Duration::from_millis(150)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            );
            release.release();

            let opened = result_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("cold-open worker must finish after release")
                .expect("in-flight cold open may install before revoke completes");
            revoked_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("revoke contender must finish after cold open releases directory");
            assert!(
                revoke_waited,
                "revoke must wait for the in-flight cold-open directory write"
            );
            opened
        });
        crate::segment::data::test_hooks::clear_open_at_hook();

        let retained_err = match retained.lock_read() {
            Ok(_) => panic!("retained handle must not read after completed revoke"),
            Err(err) => err,
        };
        assert!(
            matches!(retained_err, TmslError::InvalidData(ref message) if message.contains("revoked")),
            "got {retained_err:?}"
        );
        let rejected = reader
            .open_read_segment(idx.block_offset)
            .err()
            .expect("future cold open must fail after reader revoke");
        assert!(
            matches!(rejected, TmslError::InvalidData(ref message) if message.contains("revoked")),
            "got {rejected:?}"
        );
        let path = set.base_dir.join(format!("{:020}", seg_offset));
        assert!(
            path.exists(),
            "permanent reader revoke must not delete segment files"
        );
    }

    #[test]
    fn test_pinned_point_read_read_length_matches_record() {
        let mut set = new_test_set("pinned_read_length", 4096, 4096);
        let payload = b"length-payload";
        let (seg_offset, block_rel, in_block) = set.append(100, payload).unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let pin = set.pin_point_read(&idx).unwrap();
        let guard = pin
            .try_lock_segment()
            .unwrap()
            .expect("pinned segment must stay mapped");
        assert_eq!(pin.read_length(&guard, None).unwrap(), payload.len() as u32);
    }

    #[test]
    fn test_resolve_read_segment_distinguishes_stale_format_and_revoked_errors() {
        let mut set = new_test_set("resolve_error_classification", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"corrupt-me").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        set.idle_close_all().unwrap();
        let path = set.base_dir.join(format!("{:020}", seg_offset));
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(0)).unwrap();
            file.write_all(&[0, 0, 0, 0]).unwrap();
        }

        let format_err = set
            .reader()
            .pin_point_read(&idx)
            .err()
            .expect("corrupt segment magic must fail");
        assert!(
            matches!(format_err, TmslError::InvalidMagic),
            "format error must not collapse to NotFound: {format_err:?}"
        );

        let missing_idx = ReadIndexEntry {
            timestamp: 100,
            block_offset: 4096,
            in_block_offset: 0,
        };
        let stale_err = set
            .reader()
            .read_at_index(&missing_idx, None)
            .expect_err("missing generation must fail");
        assert!(
            matches!(&stale_err, TmslError::NotFound(message) if message.contains("no segment at offset 4096")),
            "stale lookup: {stale_err:?}"
        );

        set.revoke_reader();
        let revoked_err = set
            .reader()
            .pin_point_read(&idx)
            .err()
            .expect("revoked reader must fail");
        assert!(
            matches!(&revoked_err, TmslError::InvalidData(message) if message.contains("revoked")),
            "revoked lookup: {revoked_err:?}"
        );
    }

    #[test]
    fn test_reclaim_unlink_failure_keeps_closed_entry_and_stats() {
        let mut set = new_test_set("reclaim_unlink_failure_keeps_entry", 4096, 4096);
        let (seg_offset, _, _) = set.append(100, b"expired").unwrap();
        set.idle_close_all().unwrap();
        assert!(is_closed(&set, seg_offset));
        let path = set.base_dir.join(format!("{:020}", seg_offset));
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();

        let removed = set.reclaim_expired_segments(i64::MAX).unwrap();
        assert!(
            removed.is_empty(),
            "failed unlink must not report reclaimed stats"
        );
        assert!(
            is_closed(&set, seg_offset),
            "failed unlink must keep the directory entry"
        );
        assert_eq!(set.closed_len(), 1);
        match directory(&set).get(&seg_offset) {
            Some(DataSegmentEntry::Closed(meta)) => {
                assert_eq!(meta.file_offset, seg_offset);
                assert_eq!(meta.max_timestamp, 100);
                assert!(meta.record_count > 0);
            }
            _ => panic!("closed entry must remain"),
        }
        std::fs::remove_dir(&path).unwrap();
    }

    #[test]
    fn test_reclaim_waits_for_inflight_cold_open_generation() {
        let mut set = new_test_set("reclaim_waits_cold_open", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"cold-open").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        set.idle_close_all().unwrap();
        let path = set.base_dir.join(format!("{:020}", seg_offset));
        let reader = set.reader();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        crate::segment::data::test_hooks::arm_open_at_hook(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });

        let (open_tx, open_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let mut release = ReleaseOnDrop::new(release_tx);
            scope.spawn(move || {
                let result = reader.open_read_segment(idx.block_offset);
                let _ = open_tx.send(result);
            });
            started_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("cold open must enter file I/O");

            let set_ref = &mut set;
            let (reclaim_tx, reclaim_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let result = set_ref.reclaim_expired_segments(i64::MAX);
                let _ = reclaim_tx.send(result);
            });
            let waited = matches!(
                reclaim_rx.recv_timeout(Duration::from_millis(150)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            );
            release.release();
            assert!(
                waited,
                "reclaim must wait for the serialized cold open to publish"
            );

            let opened = open_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("cold-open worker must finish after release")
                .expect("cold open must install its generation");
            let removed = reclaim_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("reclaim must finish after cold open publishes")
                .expect("reclaim");
            assert!(
                removed.is_empty(),
                "installed open generation must not be reclaimed"
            );
            assert!(path.exists());
            let guard = opened.lock_read().unwrap();
            let pin = opened.pin_read(&idx).unwrap();
            assert_eq!(
                pin.read(&guard, None).unwrap(),
                (100, b"cold-open".to_vec())
            );
        });
        crate::segment::data::test_hooks::clear_open_at_hook();
        assert_eq!(set.total_len(), 1);
    }

    #[test]
    fn test_pinned_hot_cache_projections_match_payload_and_length() {
        use crate::segment::data::test_hooks as data_hooks;

        let mut set = new_test_set("pinned_hot_projection", 4096, 4096);
        let (seg_offset, idx) = append_sealed_block(&mut set);
        let pin = set.pin_scan_read(&idx, Some(seg_offset)).unwrap();
        let guard = pin
            .try_lock_segment()
            .unwrap()
            .expect("pinned sealed segment must stay mapped");
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        data_hooks::reset_decompressions();
        let (ts, data) = pin
            .read_with_hot_cache_after_probe(&guard, None, &mut hot, Some(&mut scratch))
            .unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"cached-record".to_vec());
        assert_eq!(
            data_hooks::decompressions(),
            1,
            "first projection decodes the compressed block into scan scratch"
        );

        let len = pin
            .read_length_with_hot_cache_after_probe(&guard, None, &mut hot, Some(&mut scratch))
            .unwrap();
        assert_eq!(len, b"cached-record".len() as u32);
        assert_eq!(
            data_hooks::decompressions(),
            1,
            "length projection must reuse the eager scan scratch cache"
        );
    }

    #[test]
    fn test_pin_point_read_retries_when_resolved_handle_is_idle_closed() {
        let mut set = new_test_set("pin_retry_idle_close", 4096, 4096);
        let payload = b"retry-after-idle-close";
        let (seg_offset, block_rel, in_block) = set.append(100, payload).unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        let reader = set.reader();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        crate::segment::test_hooks::arm_resolve_after_lookup_hook(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });

        let (result_tx, result_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let mut release = ReleaseOnDrop::new(release_tx);
            scope.spawn(move || {
                let result = reader.pin_point_read(&idx).and_then(|pin| {
                    let guard = pin.lock_segment()?;
                    pin.read(&guard, None)
                });
                let _ = result_tx.send(result);
            });
            started_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("segment resolve must reach the lookup pause");
            set.idle_close_all().unwrap();
            release.release();

            let result = result_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("pin worker must finish after idle-close")
                .expect("pin must retry a resolved handle that lost its mapping");
            assert_eq!(result, (100, payload.to_vec()));
        });
        crate::segment::test_hooks::clear_resolve_after_lookup_hook();
    }

    #[test]
    fn test_pin_scan_read_activity_policy_same_switch_reopen() {
        let (mut set, seg1, seg2, idx1, idx2, first, second) =
            create_rollover_set("pin_scan_activity_policy");

        let stale = Instant::now() - Duration::from_secs(200);
        set_open_segment_access_time(&mut set, seg1, stale);
        let reader = set.reader();
        let pin = reader.pin_scan_read(&idx1, Some(seg1)).unwrap();
        assert_eq!(pin.segment_file_offset(), seg1);
        let guard = pin.lock_segment().unwrap();
        assert_eq!(pin.read(&guard, None).unwrap(), (100, first.clone()));
        drop(guard);
        assert_eq!(
            open_segment_access_time(&set, seg1),
            Some(stale),
            "same already-open data segment must not refresh activity"
        );
        drop(pin);
        drop(reader);

        let stale2 = Instant::now() - Duration::from_secs(150);
        set_open_segment_access_time(&mut set, seg2, stale2);
        let before_switch = Instant::now();
        let reader = set.reader();
        let pin = reader.pin_scan_read(&idx2, Some(seg1)).unwrap();
        assert_eq!(pin.segment_file_offset(), seg2);
        let switched = open_segment_access_time(&set, seg2).unwrap();
        assert!(
            switched >= before_switch && switched > stale2,
            "crossing to another segment must refresh its activity"
        );
        assert_eq!(
            open_segment_access_time(&set, seg1),
            Some(stale),
            "crossing must not refresh the previous segment"
        );
        let guard = pin.try_lock_segment().unwrap().unwrap();
        assert_eq!(pin.read(&guard, None).unwrap(), (200, second.clone()));
        drop(guard);
        drop(pin);
        drop(reader);

        set.idle_close_all().unwrap();
        let before_reopen = Instant::now();
        let reader = set.reader();
        let pin = reader.pin_scan_read(&idx2, Some(seg2)).unwrap();
        assert_eq!(pin.segment_file_offset(), seg2);
        assert!(
            open_segment_access_time(&set, seg2).unwrap() >= before_reopen,
            "reopening an idle-closed segment must refresh activity"
        );
        drop(pin);
        drop(reader);
    }

    #[test]
    fn test_pin_point_read_preserves_missing_file_io_error() {
        let mut set = new_test_set("pin_missing_file_io", 4096, 4096);
        let (seg_offset, block_rel, in_block) = set.append(100, b"io-error").unwrap();
        let idx = idx_for(seg_offset, block_rel, in_block);
        set.idle_close_all().unwrap();
        let path = set.base_dir.join(format!("{:020}", seg_offset));
        std::fs::remove_file(&path).unwrap();

        let err = set
            .reader()
            .pin_point_read(&idx)
            .err()
            .expect("missing segment file must fail");
        assert!(
            matches!(err, TmslError::Io(_)),
            "real I/O error must propagate instead of retrying or becoming NotFound: {err:?}"
        );
    }
}
