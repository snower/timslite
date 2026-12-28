//! DataSegmentSet: manages multiple DataSegment files for a single dataset.
//!
//! Handles lazy open, idle close, append, and cross-segment reads.

pub mod data;

use std::collections::{btree_map::Entry, BTreeMap};
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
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

    use super::{AtomicUsize, Ordering};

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
pub(crate) struct DataSegmentMeta {
    pub path: std::path::PathBuf,
    pub file_offset: u64,
    pub file_size: u64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
    pub record_count: u64,
    pub data_size: u64,
    pub total_uncompressed_size: u64,
    pub invalid_record_count: u64,
}

pub(crate) enum DataSegmentEntry {
    Open(DataSegment),
    Closed(DataSegmentMeta),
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

pub struct DataSegmentSet {
    pub base_dir: std::path::PathBuf,
    pub segment_size: u64,
    pub initial_segment_size: u64,
    pub compress_level: u8,
    pub compress_type: u8,
    pub(crate) segments: BTreeMap<u64, DataSegmentEntry>,
    pub next_offset: u64,
    cache_scope_id: u64,
    dirty_sink: Option<SegmentDirtySink>,
}

impl DataSegmentSet {
    fn segment_offset_for(&self, absolute_offset: u64) -> u64 {
        (absolute_offset / self.segment_size) * self.segment_size
    }

    pub(crate) fn open_segments(&self) -> impl Iterator<Item = &DataSegment> {
        self.segments.values().filter_map(|entry| match entry {
            DataSegmentEntry::Open(seg) => Some(seg),
            DataSegmentEntry::Closed(_) => None,
        })
    }

    pub(crate) fn open_segments_mut(&mut self) -> impl Iterator<Item = &mut DataSegment> {
        self.segments.values_mut().filter_map(|entry| match entry {
            DataSegmentEntry::Open(seg) => Some(seg),
            DataSegmentEntry::Closed(_) => None,
        })
    }

    pub(crate) fn closed_segments(&self) -> impl Iterator<Item = &DataSegmentMeta> {
        self.segments.values().filter_map(|entry| match entry {
            DataSegmentEntry::Open(_) => None,
            DataSegmentEntry::Closed(meta) => Some(meta),
        })
    }

    pub(crate) fn open_len(&self) -> usize {
        self.open_segments().count()
    }

    pub(crate) fn closed_len(&self) -> usize {
        self.closed_segments().count()
    }

    pub(crate) fn total_len(&self) -> usize {
        self.segments.len()
    }

    pub(crate) fn set_dirty_sink(&mut self, dirty_sink: Option<SegmentDirtySink>) {
        self.dirty_sink = dirty_sink;
        let sink = self.dirty_sink.clone();
        for seg in self.open_segments_mut() {
            seg.set_dirty_sink(sink.clone());
        }
    }

    pub(crate) fn set_cache_scope_id(&mut self, cache_scope_id: u64) {
        self.cache_scope_id = cache_scope_id;
    }

    pub(crate) fn active_tail_stats(&self) -> Option<SegmentStats> {
        let (_, entry) = self.segments.last_key_value()?;
        Some(match entry {
            DataSegmentEntry::Open(seg) => seg.stats_snapshot(),
            DataSegmentEntry::Closed(meta) => meta.stats(),
        })
    }

    pub(crate) fn archivable_stats(
        &self,
        archived_until_offset: u64,
        active_tail_offset: u64,
    ) -> Vec<SegmentStats> {
        self.segments
            .range(archived_until_offset..active_tail_offset)
            .map(|(_, entry)| match entry {
                DataSegmentEntry::Open(seg) => seg.stats_snapshot(),
                DataSegmentEntry::Closed(meta) => meta.stats(),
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
            segments: BTreeMap::new(),
            next_offset: 0,
            cache_scope_id: 0,
            dirty_sink: None,
        })
    }

    /// Sync all open data segments.
    pub fn sync_all(&mut self) -> Result<()> {
        for seg in self.open_segments_mut() {
            seg.sync()?;
        }
        Ok(())
    }

    pub(crate) fn sync_segment(&mut self, file_offset: u64) -> Result<()> {
        if let Some(DataSegmentEntry::Open(seg)) = self.segments.get_mut(&file_offset) {
            if !seg.is_flushed {
                seg.sync()?;
            }
        }
        Ok(())
    }

    /// Idle-close all open data segments.
    pub fn idle_close_all(&mut self) -> Result<()> {
        let keys: Vec<u64> = self
            .segments
            .iter()
            .filter_map(|(key, entry)| match entry {
                DataSegmentEntry::Open(_) => Some(*key),
                DataSegmentEntry::Closed(_) => None,
            })
            .collect();
        for key in keys {
            self.close_open_entry_in_place(key)?;
        }
        Ok(())
    }

    /// Idle-close open data segments whose own access clock reached `timeout`.
    pub(crate) fn idle_close_expired(&mut self, now: Instant, timeout: Duration) -> Result<()> {
        let keys: Vec<u64> = self
            .segments
            .iter()
            .filter_map(|(key, entry)| match entry {
                DataSegmentEntry::Open(seg)
                    if now.saturating_duration_since(seg.last_access_at) >= timeout =>
                {
                    Some(*key)
                }
                _ => None,
            })
            .collect();
        let mut first_error = None;
        for key in keys {
            if let Err(err) = self.close_open_entry_in_place(key) {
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

    /// Sync and unmap an open entry without removing it first, so a failed sync
    /// leaves the same open, dirty entry in the registry for retry.
    fn close_open_entry_in_place(&mut self, key: u64) -> Result<()> {
        let Some(entry) = self.segments.get_mut(&key) else {
            return Ok(());
        };
        let DataSegmentEntry::Open(seg) = entry else {
            return Ok(());
        };
        seg.idle_close(6)?;
        let meta = DataSegmentMeta {
            path: seg.path.clone(),
            file_offset: seg.file_offset,
            file_size: seg.file_size,
            min_timestamp: seg.min_timestamp,
            max_timestamp: seg.max_timestamp,
            record_count: seg.record_count,
            data_size: seg.data_wrote_position,
            total_uncompressed_size: seg.total_uncompressed_size,
            invalid_record_count: seg.invalid_record_count,
        };
        *entry = DataSegmentEntry::Closed(meta);
        Ok(())
    }

    /// Lazy open a segment by its file_offset.
    pub fn lazy_open(&mut self, file_offset: u64) -> Result<&mut DS> {
        let entry = match self.segments.entry(file_offset) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(_) => {
                return Err(crate::error::TmslError::NotFound(format!(
                    "no segment at offset {}",
                    file_offset
                )));
            }
        };
        let access_time = Instant::now();
        let seg = Self::open_entry(
            entry,
            file_offset,
            self.segment_size,
            &self.dirty_sink,
            access_time,
        )?;
        Self::touch_segment_access(seg, access_time);
        Ok(seg)
    }

    fn touch_segment_access(seg: &mut DS, access_time: Instant) {
        seg.last_access_at = access_time;
        #[cfg(test)]
        test_hooks::record_access_refresh();
    }

    /// Open an occupied entry in place, converting `Closed` to `Open` on demand.
    ///
    /// The dirty sink is borrowed and only cloned on a real reopen, matching the
    /// original lazy-open cost (the sink owns a heap-allocated dataset key).
    fn open_entry<'a>(
        entry: &'a mut DataSegmentEntry,
        file_offset: u64,
        segment_size: u64,
        dirty_sink: &Option<SegmentDirtySink>,
        access_time: Instant,
    ) -> Result<&'a mut DS> {
        if let DataSegmentEntry::Closed(meta) = entry {
            let path = meta.path.clone();
            let meta_offset = meta.file_offset;
            let mut seg = DS::open_at(&path, meta_offset, segment_size, access_time)?;
            seg.set_dirty_sink(dirty_sink.clone());
            *entry = DataSegmentEntry::Open(seg);
        }
        match entry {
            DataSegmentEntry::Open(seg) => Ok(seg),
            DataSegmentEntry::Closed(_) => Err(crate::error::TmslError::NotFound(format!(
                "no segment at offset {}",
                file_offset
            ))),
        }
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
            segments: metas
                .into_iter()
                .map(|meta| (meta.file_offset, DataSegmentEntry::Closed(meta)))
                .collect(),
            next_offset,
            cache_scope_id: 0,
            dirty_sink: None,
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
        let seg = match self.try_reuse_latest_segment(access_time)? {
            Some(seg) => seg,
            None => self.create_append_segment(self.next_offset, access_time, &mut archive_sink)?,
        };
        if seg.lifecycle == SL::Closed {
            seg.ensure_open_at(compress_level, access_time)?;
        }
        Self::touch_segment_access(seg, access_time);

        // Try append, expanding repeatedly until it fits or max_file_size is hit.
        let mut written_segment_offset = seg.file_offset;
        let (block_rel_off, in_block_off) =
            match seg.append_record_expanding(timestamp, data, compress_level) {
                Ok(result) => result,
                Err(crate::error::TmslError::SegmentFull) => {
                    // At max_file_size: seal current, create new segment
                    // Mark this segment as needing seal
                    let seg_offset_to_seal = seg.file_offset;
                    seg.sync()?;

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
                    new_seg.set_dirty_sink(self.dirty_sink.clone());
                    self.segments
                        .insert(new_offset, DataSegmentEntry::Open(new_seg));
                    self.next_offset = new_offset + self.segment_size;
                    written_segment_offset = new_offset;

                    // Seal the old segment (lazy approach: set lifecycle to Closed)
                    // It will be properly sealed on idle-close
                    {
                        if let Some(DataSegmentEntry::Open(seg)) =
                            self.segments.get_mut(&seg_offset_to_seal)
                        {
                            seg.lifecycle = SL::Closed;
                        }
                    }

                    let new_seg = match self.segments.get_mut(&new_offset) {
                        Some(DataSegmentEntry::Open(seg)) => seg,
                        _ => unreachable!(),
                    };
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
    fn try_reuse_latest_segment(&mut self, access_time: Instant) -> Result<Option<&mut DS>> {
        let segment_size = self.segment_size;

        #[cfg(test)]
        test_hooks::record_append_segment_lookup();

        if let Some(entry) = self.segments.last_entry() {
            let latest_offset = *entry.key();
            let seg = Self::open_entry(
                entry.into_mut(),
                latest_offset,
                segment_size,
                &self.dirty_sink,
                access_time,
            )?;
            if seg.lifecycle != SL::Closed
                && seg.data_wrote_position + crate::block::BLOCK_HEADER_SIZE + data::RECORD_OVERHEAD
                    <= segment_size
            {
                return Ok(Some(seg));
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
    ) -> Result<&mut DS> {
        if let Some(DataSegmentEntry::Open(last)) =
            self.segments.last_entry().map(|entry| entry.into_mut())
        {
            last.sync()?;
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
        new_seg.set_dirty_sink(self.dirty_sink.clone());
        self.segments
            .insert(current_offset, DataSegmentEntry::Open(new_seg));
        self.next_offset += self.segment_size;
        match self.segments.get_mut(&current_offset) {
            Some(DataSegmentEntry::Open(seg)) => Ok(seg),
            _ => unreachable!(),
        }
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
        let segment_file_offset = (absolute_offset / self.segment_size) * self.segment_size;
        CacheKey::new(
            self.cache_scope_id,
            segment_file_offset,
            absolute_offset - segment_file_offset,
        )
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

        let seg = self.lazy_open(target_segment_offset)?;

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
        let seg = self.lazy_open(target_segment_offset)?;
        if block_offset < seg.file_offset
            || block_offset >= seg.file_offset + seg.data_wrote_position
        {
            return Err(TmslError::InvalidData(
                "append: block_offset is outside latest segment data".into(),
            ));
        }
        seg.append_to_last_record(block_offset - seg.file_offset, in_block_offset, append_data)
    }

    /// Increment invalid_record_count on the data segment that contains the given offset.
    ///
    /// Routes by `absolute_offset` (same coordinate as index entries' block_offset,
    /// relative to data area starts across the data stream). Opens the segment lazily
    /// if it is currently closed, then closes it again after the increment.
    pub fn increment_invalid_record_count(&mut self, absolute_offset: u64) -> Result<bool> {
        let seg_start = self.segment_offset_for(absolute_offset);
        match self.segments.get_mut(&seg_start) {
            Some(DataSegmentEntry::Open(seg)) => {
                Self::touch_segment_access(seg, Instant::now());
                seg.increment_invalid_record_count()?;
                Ok(false)
            }
            Some(DataSegmentEntry::Closed(meta)) => {
                let mut seg = DS::open(&meta.path, meta.file_offset, self.segment_size)?;
                seg.increment_invalid_record_count()?;
                meta.invalid_record_count = seg.invalid_record_count;
                seg.idle_close(self.compress_level)?;
                Ok(true)
            }
            None => Err(TmslError::NotFound(format!(
                "no segment contains offset {}",
                absolute_offset
            ))),
        }
    }

    // ─── Read operations ─────────────────────────────────────────────────

    /// Find the segment containing the given block_absolute_offset and read the record.
    pub fn read_at_index(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        let cache_scope_id = self.cache_scope_id;
        let seg_offset = entry.block_offset;
        let seg = self.find_or_open_segment(seg_offset)?;
        let seg_file_offset = seg.file_offset;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg_file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_at_index(cache_scope_id, &rel_entry, cache)
    }

    /// Read a record after the caller already probed its hot cache, reusing the
    /// segment key computed for that probe. A lazy iterator reuses the same open
    /// mapped segment without clock or access-bookkeeping work; a new, closed, or
    /// unmapped entry goes through the regular lazy-open refresh and error path.
    pub(crate) fn read_at_index_with_hot_cache_for_lazy_iter(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        segment_file_offset: u64,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<(i64, Vec<u8>)> {
        let cache_scope_id = self.cache_scope_id;
        let seg = self.resolve_read_segment(
            entry.block_offset,
            segment_file_offset,
            last_data_segment_offset,
        )?;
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

    /// Read a record after the caller already probed its hot cache, reusing the
    /// segment key computed for that probe. A batch scan reuses the same open
    /// mapped segment without clock or access-bookkeeping work; a new, closed, or
    /// unmapped entry goes through the regular lazy-open refresh and error path.
    /// A batch scratch hit resolves before any segment lookup.
    pub(crate) fn read_at_index_with_hot_cache_for_scan(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        key: &CacheKey,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<(i64, Vec<u8>)> {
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
        let cache_scope_id = self.cache_scope_id;
        let seg = self.resolve_read_segment(
            entry.block_offset,
            key.segment_file_offset,
            last_data_segment_offset,
        )?;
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

    /// Find the segment and read the record with HotBlockCache support.
    pub fn read_at_index_with_hot_cache(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<(i64, Vec<u8>)> {
        let cache_scope_id = self.cache_scope_id;
        let seg = self.find_or_open_segment(entry.block_offset)?;
        let seg_file_offset = seg.file_offset;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg_file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_at_index_with_hot_cache(cache_scope_id, &rel_entry, cache, hot_block)
    }

    /// Read a record after the caller already probed this entry's hot cache.
    /// The global block cache lookup is retained.
    ///
    /// A lock-scoped batch scratch hit is resolved before segment lookup and
    /// block-header parsing. The absolute-offset key is equivalent to the
    /// per-segment key because both use the same floor-division by segment size.
    pub(crate) fn read_at_index_with_hot_cache_after_probe(
        &mut self,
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

    /// Find the segment and read only the record data_len (lightweight).
    pub fn read_record_data_len(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<u32> {
        let cache_scope_id = self.cache_scope_id;
        let seg = self.find_or_open_segment(entry.block_offset)?;
        let seg_file_offset = seg.file_offset;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg_file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_record_data_len(cache_scope_id, &rel_entry, cache)
    }

    /// Read record data_len after the caller already probed its hot cache,
    /// reusing the segment key computed for that probe and the lazy iterator's
    /// last resolved data segment offset.
    pub(crate) fn read_record_data_len_with_hot_cache_for_lazy_iter(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        segment_file_offset: u64,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<u32> {
        let cache_scope_id = self.cache_scope_id;
        let seg = self.resolve_read_segment(
            entry.block_offset,
            segment_file_offset,
            last_data_segment_offset,
        )?;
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

    /// Read record data_len after the caller already probed its hot cache,
    /// reusing the segment key computed for that probe. Uses the same batch
    /// segment resolution and refresh behavior as the record projection.
    pub(crate) fn read_record_data_len_with_hot_cache_for_scan(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        key: &CacheKey,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<u32> {
        if let Some(scratch) = scratch.as_deref() {
            if let Some(block_data) = scratch.hit(key) {
                return crate::segment::data::record_data_len_at(
                    block_data,
                    entry.in_block_offset,
                    entry.timestamp,
                );
            }
        }
        let cache_scope_id = self.cache_scope_id;
        let seg = self.resolve_read_segment(
            entry.block_offset,
            key.segment_file_offset,
            last_data_segment_offset,
        )?;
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

    /// Find the segment and read record data_len with HotBlockCache support.
    pub fn read_record_data_len_with_hot_cache(
        &mut self,
        entry: &crate::segment::data::ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<u32> {
        let cache_scope_id = self.cache_scope_id;
        let seg = self.find_or_open_segment(entry.block_offset)?;
        let seg_file_offset = seg.file_offset;
        let rel_entry = crate::segment::data::ReadIndexEntry {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset - seg_file_offset,
            in_block_offset: entry.in_block_offset,
        };
        seg.read_record_data_len_with_hot_cache(cache_scope_id, &rel_entry, cache, hot_block)
    }

    /// Read record data_len after the caller already probed this entry's hot
    /// cache. The global block cache lookup is retained.
    pub(crate) fn read_record_data_len_with_hot_cache_after_probe(
        &mut self,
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

    fn find_or_open_segment(&mut self, absolute_offset: u64) -> Result<&mut DS> {
        let seg_start = self.segment_offset_for(absolute_offset);
        let mut last_data_segment_offset = None;
        self.resolve_read_segment(absolute_offset, seg_start, &mut last_data_segment_offset)
    }

    fn resolve_read_segment(
        &mut self,
        absolute_offset: u64,
        segment_file_offset: u64,
        last_data_segment_offset: &mut Option<u64>,
    ) -> Result<&mut DS> {
        #[cfg(test)]
        test_hooks::record_find_or_open_segment();

        let entry = match self.segments.entry(segment_file_offset) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(_) => {
                return Err(crate::error::TmslError::NotFound(format!(
                    "no segment contains offset {}",
                    absolute_offset
                )));
            }
        };
        let reusable = *last_data_segment_offset == Some(segment_file_offset)
            && matches!(&*entry, DataSegmentEntry::Open(seg) if seg.mmap.is_some());
        if reusable {
            return match entry {
                DataSegmentEntry::Open(seg) => Ok(seg),
                _ => unreachable!(),
            };
        }
        let access_time = Instant::now();
        let seg = Self::open_entry(
            entry,
            segment_file_offset,
            self.segment_size,
            &self.dirty_sink,
            access_time,
        )
        .map_err(|_| {
            crate::error::TmslError::NotFound(format!(
                "no segment contains offset {}",
                absolute_offset
            ))
        })?;
        Self::touch_segment_access(seg, access_time);
        if seg.mmap.is_some() {
            *last_data_segment_offset = Some(segment_file_offset);
        }
        Ok(seg)
    }

    /// Delete data segments whose `max_timestamp` is strictly less than `threshold`.
    /// Must be called only when all data segments are closed (via idle_close_all).
    /// Returns stats for files removed.
    pub(crate) fn reclaim_expired_segments(&mut self, threshold: i64) -> Result<Vec<SegmentStats>> {
        let mut removed = Vec::new();
        self.segments.retain(|_, entry| {
            if let DataSegmentEntry::Closed(meta) = entry {
                if meta.max_timestamp < threshold && meta.max_timestamp != TIMESTAMP_MAX_SENTINEL {
                    removed.push(meta.stats());
                    let _ = std::fs::remove_file(&meta.path);
                    log::info!("[retention] deleted data segment: {:?}", meta.path);
                    return false;
                }
            }
            true
        });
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

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("timslite_segment_set_{}", name));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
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
        set.segments.insert(
            file_offset,
            DataSegmentEntry::Closed(DataSegmentMeta {
                path: path.clone(),
                file_offset,
                file_size: set.initial_segment_size,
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
        assert!(set.segments.contains_key(&256));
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
            set.segments
                .values()
                .filter_map(|entry| match entry {
                    DataSegmentEntry::Open(seg) => Some(seg.file_offset),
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
            let last = set.segments.last_key_value().unwrap().0;
            assert!(*last >= last_seg);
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
        assert!(seg.pending_block_offset.is_some());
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
        assert!(seg.pending_block_offset.is_some());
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
        matches!(set.segments.get(&offset), Some(DataSegmentEntry::Open(_)))
    }

    fn is_open_dirty(set: &DataSegmentSet, offset: u64) -> bool {
        matches!(
            set.segments.get(&offset),
            Some(DataSegmentEntry::Open(seg)) if !seg.is_flushed
        )
    }

    fn is_closed(set: &DataSegmentSet, offset: u64) -> bool {
        matches!(set.segments.get(&offset), Some(DataSegmentEntry::Closed(_)))
    }

    fn open_segment_access_time(set: &DataSegmentSet, offset: u64) -> Option<Instant> {
        match set.segments.get(&offset) {
            Some(DataSegmentEntry::Open(seg)) => Some(seg.last_access_at),
            _ => None,
        }
    }

    fn set_open_segment_access_time(set: &mut DataSegmentSet, offset: u64, at: Instant) {
        match set.segments.get_mut(&offset) {
            Some(DataSegmentEntry::Open(seg)) => seg.last_access_at = at,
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
        match set.segments.get(&seg_offset) {
            Some(DataSegmentEntry::Open(seg)) => {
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
            set.segments.get(&seg1),
            Some(DataSegmentEntry::Open(seg)) if seg.mmap.is_some()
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
            set.segments.get(&seg_offset),
            Some(DataSegmentEntry::Open(seg)) if seg.mmap.is_some()
        ));
        set.idle_close_all().unwrap();
        assert!(is_closed(&set, seg_offset));
    }
}
