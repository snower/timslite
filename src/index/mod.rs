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

use std::collections::{
    btree_map::{Entry, OccupiedEntry},
    BTreeMap,
};
use std::path::Path;
use std::time::{Duration, Instant};

pub use self::segment::INDEX_ENTRY_SIZE;
use self::segment::{
    inspect_index_file, IndexEntry, IndexSegment, IndexSegmentMeta, BLOCK_OFFSET_FILLER,
    IN_BLOCK_OFFSET_FILLER,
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
        static INDEX_SEGMENT_ACCESSES: Cell<usize> = const { Cell::new(0) };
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

    pub(super) fn reset_index_bound_searches() {
        INDEX_BOUND_SEARCHES.store(0, Ordering::SeqCst);
    }

    pub(super) fn index_bound_searches() -> usize {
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

    pub(super) fn reset_slot_buffer_encodings() {
        SLOT_BUFFER_ENCODINGS.set(0);
    }

    pub(super) fn slot_buffer_encodings() -> usize {
        SLOT_BUFFER_ENCODINGS.get()
    }

    pub(super) fn record_slot_buffer_encoding() {
        SLOT_BUFFER_ENCODINGS.set(SLOT_BUFFER_ENCODINGS.get() + 1);
    }

    pub(super) fn reset_latest_max_scans() {
        LATEST_MAX_SCANS.set(0);
    }

    pub(super) fn latest_max_scans() -> usize {
        LATEST_MAX_SCANS.get()
    }

    pub(super) fn record_latest_max_scan() {
        LATEST_MAX_SCANS.set(LATEST_MAX_SCANS.get() + 1);
    }
}

pub(crate) enum IndexSegmentEntryState {
    Open(IndexSegment),
    Closed(IndexSegmentMeta),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IndexEntryPosition {
    pub segment_start_timestamp: i64,
    pub entry_index: usize,
    pub timestamp: i64,
}

// 鈹€鈹€鈹€ TimeIndex 鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€

pub struct TimeIndex {
    pub base_dir: std::path::PathBuf,
    pub segment_size: u64,
    pub initial_segment_size: u64,
    pub compress_level: u8,
    pub compress_type: u8,
    pub(crate) index_segments: BTreeMap<i64, IndexSegmentEntryState>,
    pub index_continuous: bool, // true = continuous mode (O(1) lookup enabled)
    pub base_timestamp: Option<i64>,
    pub index_header_size: u64,
    pub index_data_size: u32,
    pub entry_stride: usize,
    index_reserved_size: u64,
    dirty_sink: Option<SegmentDirtySink>,
    #[cfg(test)]
    cursor_lookups: usize,
}

impl TimeIndex {
    pub(crate) fn open_index_segments(&self) -> impl Iterator<Item = &IndexSegment> {
        self.index_segments
            .values()
            .filter_map(|entry| match entry {
                IndexSegmentEntryState::Open(seg) => Some(seg),
                IndexSegmentEntryState::Closed(_) => None,
            })
    }

    pub(crate) fn open_index_segments_mut(&mut self) -> impl Iterator<Item = &mut IndexSegment> {
        self.index_segments
            .values_mut()
            .filter_map(|entry| match entry {
                IndexSegmentEntryState::Open(seg) => Some(seg),
                IndexSegmentEntryState::Closed(_) => None,
            })
    }

    pub(crate) fn closed_index_segment_metas(&self) -> impl Iterator<Item = &IndexSegmentMeta> {
        self.index_segments
            .values()
            .filter_map(|entry| match entry {
                IndexSegmentEntryState::Open(_) => None,
                IndexSegmentEntryState::Closed(meta) => Some(meta),
            })
    }

    pub(crate) fn open_len(&self) -> usize {
        self.open_index_segments().count()
    }

    pub(crate) fn closed_len(&self) -> usize {
        self.closed_index_segment_metas().count()
    }

    pub(crate) fn total_len(&self) -> usize {
        self.index_segments.len()
    }

    pub(crate) fn set_dirty_sink(&mut self, dirty_sink: Option<SegmentDirtySink>) {
        self.dirty_sink = dirty_sink;
        let sink = self.dirty_sink.clone();
        for seg in self.open_index_segments_mut() {
            seg.set_dirty_sink(sink.clone());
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
        test_hooks::record_index_bound_search();
        seg.lower_bound_cs(target_ts, index_continuous)
    }

    fn upper_bound_cs_probed(seg: &IndexSegment, target_ts: i64, index_continuous: bool) -> usize {
        #[cfg(test)]
        test_hooks::record_index_bound_search();
        seg.upper_bound_cs(target_ts, index_continuous)
    }

    fn segment_timestamp_range(entry: &IndexSegmentEntryState) -> Option<(i64, i64)> {
        match entry {
            IndexSegmentEntryState::Open(seg) => {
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

        for entry in self.index_segments.values() {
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

    pub(crate) fn archived_timestamp_range_snapshot(&self) -> Option<(i64, i64)> {
        let active_key = self.index_segments.last_key_value().map(|(key, _)| *key);
        let mut min_ts: Option<i64> = None;
        let mut max_ts: Option<i64> = None;

        for (key, entry) in &self.index_segments {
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
        let mut min_ts: Option<i64> = None;
        let mut max_ts: Option<i64> = None;

        if let Some((_, entry)) = self.index_segments.last_key_value() {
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

    fn latest_materialized_timestamp(&self) -> Option<i64> {
        #[cfg(test)]
        test_hooks::record_latest_max_scan();
        self.index_segments
            .values()
            .filter_map(Self::segment_timestamp_range)
            .map(|(_, max)| max)
            .max()
    }

    fn try_open_index_segment(
        &mut self,
        start_timestamp: i64,
    ) -> Result<Option<&mut IndexSegment>> {
        self.try_open_index_segment_with_refresh(start_timestamp, true)
    }

    fn try_open_index_segment_with_refresh(
        &mut self,
        start_timestamp: i64,
        refresh: bool,
    ) -> Result<Option<&mut IndexSegment>> {
        #[cfg(test)]
        {
            self.cursor_lookups += 1;
        }
        // Borrow the sink from the disjoint field instead of cloning it on
        // every lookup; the clone happens only when a closed segment reopens.
        let Self {
            index_segments,
            segment_size,
            index_data_size,
            dirty_sink,
            index_continuous,
            ..
        } = self;
        let entry = match index_segments.entry(start_timestamp) {
            Entry::Occupied(entry) => entry,
            Entry::Vacant(_) => return Ok(None),
        };
        Ok(Some(Self::open_occupied_index_segment(
            entry,
            *segment_size,
            *index_data_size,
            &*dirty_sink,
            *index_continuous,
            refresh,
        )?))
    }

    fn open_index_segment(&mut self, start_timestamp: i64) -> Result<&mut IndexSegment> {
        self.try_open_index_segment(start_timestamp)?
            .ok_or_else(|| TmslError::NotFound(format!("no index segment at {}", start_timestamp)))
    }

    fn open_occupied_index_segment<'a>(
        entry: OccupiedEntry<'a, i64, IndexSegmentEntryState>,
        segment_size: u64,
        index_data_size: u32,
        dirty_sink: &Option<SegmentDirtySink>,
        index_continuous: bool,
        refresh: bool,
    ) -> Result<&'a mut IndexSegment> {
        let start_timestamp = *entry.key();
        let entry = entry.into_mut();
        let mut mapping_opened = false;
        if let IndexSegmentEntryState::Closed(meta) = entry {
            let path = meta.path.clone();
            let meta_start = meta.start_timestamp;
            let mut seg = IndexSegment::open_with_continuous(
                &path,
                meta_start,
                segment_size,
                index_data_size,
                index_continuous,
            )?;
            seg.set_dirty_sink(dirty_sink.clone());
            *entry = IndexSegmentEntryState::Open(seg);
            mapping_opened = true;
        }
        let seg = match entry {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => {
                return Err(TmslError::NotFound(format!(
                    "no index segment at {}",
                    start_timestamp
                )))
            }
        };
        if seg.mmap.is_none() {
            seg.ensure_open()?;
            mapping_opened = true;
        }
        // Opening or remapping already initialized the access timestamp.
        if refresh && !mapping_opened {
            seg.touch();
        }
        #[cfg(test)]
        {
            if refresh || mapping_opened {
                test_hooks::record_index_segment_access();
            }
        }
        Ok(seg)
    }

    fn segment_start_candidate_for_ts(&self, timestamp: i64) -> Option<i64> {
        self.index_segments
            .range(..=timestamp)
            .next_back()
            .map(|(start, _)| *start)
    }

    fn segment_keys_for_range(&self, start_ts: i64, end_ts: i64) -> Vec<i64> {
        let mut keys = Vec::new();
        if let Some((key, _)) = self.index_segments.range(..start_ts).next_back() {
            keys.push(*key);
        }
        keys.extend(
            self.index_segments
                .range(start_ts..=end_ts)
                .map(|(key, _)| *key),
        );
        keys.sort_unstable();
        keys.dedup();
        keys
    }

    fn first_segment_key_for_range(&self, start_ts: i64, end_ts: i64) -> Option<i64> {
        self.index_segments
            .range(..start_ts)
            .next_back()
            .or_else(|| self.index_segments.range(start_ts..=end_ts).next())
            .map(|(key, _)| *key)
    }

    fn last_segment_key_for_range(&self, _start_ts: i64, end_ts: i64) -> Option<i64> {
        self.index_segments
            .range(..=end_ts)
            .next_back()
            .map(|(key, _)| *key)
    }

    fn next_segment_key_after(&self, segment_start_timestamp: i64) -> Option<i64> {
        self.index_segments
            .range((
                std::ops::Bound::Excluded(segment_start_timestamp),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .map(|(key, _)| *key)
    }

    fn previous_segment_key_before(&self, segment_start_timestamp: i64) -> Option<i64> {
        self.index_segments
            .range(..segment_start_timestamp)
            .next_back()
            .map(|(key, _)| *key)
    }

    /// Create a new TimeIndex.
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
            index_segments: BTreeMap::new(),
            index_continuous,
            base_timestamp: None,
            index_header_size: INDEX_HEADER_SIZE,
            index_data_size,
            entry_stride,
            index_reserved_size: 0,
            dirty_sink: None,
            #[cfg(test)]
            cursor_lookups: 0,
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
    pub fn add_entry(
        &mut self,
        timestamp: i64,
        block_offset: u64,
        in_block_offset: u16,
    ) -> Result<()> {
        self.add_entry_with_archived_range_sink(timestamp, block_offset, in_block_offset, None)
    }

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
        if self.index_continuous && self.base_timestamp.is_none() {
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

        if let Some(previous_latest) = previous_latest {
            let prev_segment_start = self.segment_start_for(previous_latest)?;
            // checked: i64::MIN timestamps have no predecessor, so the
            // filler gap before them is empty rather than an overflow.
            if let (Some(gap_start), Some(gap_end)) =
                (previous_latest.checked_add(1), timestamp.checked_sub(1))
            {
                if prev_segment_start == curr_segment_start {
                    self.push_filler_range(gap_start, gap_end, block_offset)?;
                } else {
                    let segment_capacity = self.segment_capacity()? as i64;
                    // A boundary segment truncated by i64::MAX ends at MAX.
                    let prev_segment_end = prev_segment_start.saturating_add(segment_capacity - 1);
                    self.push_filler_range(gap_start, prev_segment_end, block_offset)?;
                    self.push_filler_range(curr_segment_start, gap_end, block_offset)?;
                }
            }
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
        if let Some(base) = self.base_timestamp {
            if timestamp < base {
                return Err(TmslError::NotFound(format!(
                    "timestamp {} is before continuous index base {}",
                    timestamp, base
                )));
            }
            return Ok(base);
        }

        self.base_timestamp = Some(timestamp);
        Ok(timestamp)
    }

    fn segment_capacity(&self) -> Result<usize> {
        if self.segment_size <= self.index_header_size {
            return Err(TmslError::InvalidData(format!(
                "index segment size {} is too small",
                self.segment_size
            )));
        }
        let capacity =
            ((self.segment_size - self.index_header_size) / self.entry_stride as u64) as usize;
        if capacity == 0 {
            return Err(TmslError::InvalidData(format!(
                "index segment size {} cannot hold an index entry",
                self.segment_size
            )));
        }
        Ok(capacity)
    }

    pub fn segment_start_for(&self, timestamp: i64) -> Result<i64> {
        let base = self
            .base_timestamp
            .ok_or_else(|| TmslError::NotFound("continuous index base timestamp missing".into()))?;
        if timestamp < base {
            return Err(TmslError::NotFound(format!(
                "timestamp {} is before continuous index base {}",
                timestamp, base
            )));
        }
        // base and timestamp are valid i64 values whose span can exceed the
        // i64 range; segment math runs in i128 and the boundary must stay
        // representable as an i64 timestamp.
        let capacity = self.segment_capacity()? as i128;
        let ordinal = (timestamp as i128 - base as i128) / capacity;
        let start = base as i128 + ordinal * capacity;
        i64::try_from(start).map_err(|_| {
            TmslError::InvalidData(format!(
                "continuous segment boundary {} for timestamp {} is not representable",
                start, timestamp
            ))
        })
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
                    return self.push_filler_range_same_segment(
                        segment_start,
                        start,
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

    /// Fill a range that is proven to live inside one continuous grid segment.
    ///
    /// The segment is located once, but every slot still keeps its own
    /// wrote-position check, expansion attempt and published write.
    fn push_filler_range_same_segment(
        &mut self,
        segment_start: i64,
        start: i64,
        end: i64,
        base_block_offset: u64,
    ) -> Result<()> {
        let first_entry_index = (start - segment_start) as usize;
        let seg = self.get_or_create_segment_by_start(segment_start, base_block_offset)?;
        for (ts, expected_entry_index) in (start..=end).zip(first_entry_index..) {
            if seg.wrote_count != expected_entry_index {
                return Err(TmslError::InvalidData(format!(
                    "continuous index append expected entry_index {}, got wrote_count {}",
                    expected_entry_index, seg.wrote_count
                )));
            }
            let entry = IndexEntry::new(ts, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER);
            Self::append_with_expansion(seg, &entry, None).map_err(|e| match e {
                TmslError::SegmentFull => TmslError::InvalidData(format!(
                    "continuous index segment {} is full before timestamp {}",
                    segment_start, ts
                )),
                other => other,
            })?;
        }
        Ok(())
    }

    fn materialized_count_for_segment(&self, segment_start: i64) -> Result<usize> {
        let mut count = 0usize;

        if let Some(entry) = self.index_segments.get(&segment_start) {
            match entry {
                IndexSegmentEntryState::Open(seg) => count = count.max(seg.wrote_count),
                IndexSegmentEntryState::Closed(meta) => count = count.max(meta.wrote_count),
            }
        }

        Ok(count)
    }

    /// Find the IndexEntry at the given timestamp (for correction write).
    ///
    /// Searches the unified segment registry.
    /// Returns `Ok(None)` if not found.
    pub fn find_entry(&mut self, timestamp: i64) -> Result<Option<IndexEntry>> {
        let ic = self.index_continuous;

        let segment_start = if ic {
            match self.segment_start_for(timestamp) {
                Ok(start) => Some(start),
                Err(TmslError::NotFound(_)) => None,
                Err(e) => return Err(e),
            }
        } else {
            self.segment_start_candidate_for_ts(timestamp)
        };
        let Some(segment_start) = segment_start else {
            return Ok(None);
        };
        let seg = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(seg.find_exact_cs(timestamp, ic))
    }

    /// Find an exact visible entry whose custom index data satisfies `filter`.
    ///
    /// Filler slots are rejected before the predicate runs and the caller
    /// validates the filter width against the dataset index width.
    pub(crate) fn find_entry_with_index_filter(
        &mut self,
        timestamp: i64,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<IndexEntry>> {
        let ic = self.index_continuous;

        let segment_start = if ic {
            match self.segment_start_for(timestamp) {
                Ok(start) => Some(start),
                Err(TmslError::NotFound(_)) => None,
                Err(e) => return Err(e),
            }
        } else {
            self.segment_start_candidate_for_ts(timestamp)
        };
        let Some(segment_start) = segment_start else {
            return Ok(None);
        };
        let seg = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let Some(entry) = seg.find_entry_with_index_filter_cs(timestamp, ic, filter) else {
            return Ok(None);
        };
        Ok(Some(entry))
    }

    /// Find an exact entry and copy its custom index region in one lookup.
    pub(crate) fn find_entry_with_index_data(
        &mut self,
        timestamp: i64,
    ) -> Result<Option<(IndexEntry, Vec<u8>)>> {
        let ic = self.index_continuous;

        let segment_start = if ic {
            match self.segment_start_for(timestamp) {
                Ok(start) => Some(start),
                Err(TmslError::NotFound(_)) => None,
                Err(e) => return Err(e),
            }
        } else {
            self.segment_start_candidate_for_ts(timestamp)
        };
        let Some(segment_start) = segment_start else {
            return Ok(None);
        };
        let seg = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(seg.find_entry_with_index_data_cs(timestamp, ic))
    }

    /// Find an exact visible (non-filler) entry and copy its custom index
    /// region. Filler slots are skipped without copying their custom bytes.
    pub(crate) fn find_visible_entry_with_index_data(
        &mut self,
        timestamp: i64,
    ) -> Result<Option<(IndexEntry, Vec<u8>)>> {
        let ic = self.index_continuous;

        let segment_start = if ic {
            match self.segment_start_for(timestamp) {
                Ok(start) => Some(start),
                Err(TmslError::NotFound(_)) => None,
                Err(e) => return Err(e),
            }
        } else {
            self.segment_start_candidate_for_ts(timestamp)
        };
        let Some(segment_start) = segment_start else {
            return Ok(None);
        };
        let seg = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(seg.find_visible_entry_with_index_data_cs(timestamp, ic))
    }

    /// Prepare an in-place custom-region update for an existing real slot.
    ///
    /// `validate_index_data` and the target checks run before the caller
    /// mutates the payload. `Filler` and `Missing` are non-error outcomes.
    pub(crate) fn prepare_index_data_update<'a>(
        &'a mut self,
        timestamp: i64,
        index_data: Option<&'a [u8]>,
    ) -> Result<PreparedIndexDataUpdate<'a>> {
        validate_index_data(index_data, self.index_data_size)?;
        self.prepare_index_data_update_inner(timestamp, IndexDataUpdateInput::Whole(index_data))
    }

    /// Prepare an in-place partial custom-region update for an existing real
    /// slot. `Filler` and `Missing` are non-error outcomes so callers can
    /// distinguish a deleted slot from an absent one.
    pub(crate) fn prepare_index_data_patch<'a>(
        &'a mut self,
        timestamp: i64,
        offset: usize,
        index_data: &'a [u8],
    ) -> Result<PreparedIndexDataUpdate<'a>> {
        validate_index_data_patch(offset, index_data, self.index_data_size)?;
        self.prepare_index_data_update_inner(
            timestamp,
            IndexDataUpdateInput::Patch {
                offset,
                data: index_data,
            },
        )
    }

    fn prepare_index_data_update_inner<'a>(
        &'a mut self,
        timestamp: i64,
        input: IndexDataUpdateInput<'a>,
    ) -> Result<PreparedIndexDataUpdate<'a>> {
        let ic = self.index_continuous;
        let segment_start = if ic {
            match self.segment_start_for(timestamp) {
                Ok(start) => Some(start),
                Err(TmslError::NotFound(_)) => None,
                Err(e) => return Err(e),
            }
        } else {
            self.segment_start_candidate_for_ts(timestamp)
        };
        let Some(segment_start) = segment_start else {
            return Ok(PreparedIndexDataUpdate::Missing);
        };
        let seg = match self.open_index_segment(segment_start) {
            Ok(seg) => seg,
            Err(TmslError::NotFound(_)) => return Ok(PreparedIndexDataUpdate::Missing),
            Err(e) => return Err(e),
        };
        let Some((entry_index, old_entry)) = seg.find_entry_index_and_entry_cs(timestamp, ic, None)
        else {
            return Ok(PreparedIndexDataUpdate::Missing);
        };
        if old_entry.is_filler() {
            return Ok(PreparedIndexDataUpdate::Filler);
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
        Ok(PreparedIndexDataUpdate::Real(guard))
    }

    /// Update the index entry at `timestamp` with a new (block_offset, in_block_offset),
    /// returning the old entry. Used for out-of-order writes.
    ///
    /// The caller is responsible for examining the returned old entry to determine
    /// whether `invalid_record_count` should be incremented on the old data segment
    /// (i.e. when old_entry.block_offset != BLOCK_OFFSET_FILLER).
    ///
    /// Returns Err(NotFound) if no entry exists at `timestamp`.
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
            let seg = match self.open_index_segment(segment_start) {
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
        if let Some(start) = candidate {
            let seg = self.open_index_segment(start)?;
            if let Some(old_entry) = seg.overwrite_sparse_entry_if_present(&entry, index_data)? {
                return Ok(Some(old_entry));
            }
        }

        let forward = self.index_segments.is_empty()
            || self
                .latest_materialized_timestamp()
                .is_none_or(|latest| timestamp > latest);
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

        let seg = self.open_index_segment(segment_start)?;
        let insert_index = seg.lower_bound_cs(entry.timestamp, false);
        let wrote_count_before = seg.wrote_count;

        // Validation and any needed expansion happen before the segment moves a
        // slot. The fixed prefix is written directly with borrowed custom bytes,
        // so implicit zero extension does not allocate a temporary slot buffer.
        if seg.wrote_count < max_capacity {
            seg.insert_entry_slot_at(insert_index, entry, index_data)?;
        } else {
            seg.insert_entry_slot_at_growing(insert_index, entry, index_data, growth_slots)?;
        }

        // The archived range excludes the active (last) segment. Only a boundary
        // insert into a non-active segment can move that range's first or last
        // timestamp; interior inserts and the active segment never change it, so
        // skip the O(segment count) snapshot in those cases.
        let extends_boundary = insert_index == 0 || insert_index == wrote_count_before;
        if archived_range_sink.is_some()
            && extends_boundary
            && self
                .index_segments
                .last_key_value()
                .is_some_and(|(key, _)| *key != segment_start)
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
        let first_start = *self.index_segments.keys().next().ok_or_else(|| {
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
        let dirty_sink = self.dirty_sink.clone();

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

        self.index_segments
            .insert(prelude_start, IndexSegmentEntryState::Open(prelude));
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
            let seg = match self.open_index_segment(segment_start) {
                Ok(seg) => seg,
                Err(TmslError::NotFound(_)) => {
                    return Err(TmslError::NotFound(format!(
                        "no entry at timestamp {} to delete",
                        timestamp
                    )));
                }
                Err(e) => return Err(e),
            };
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

    fn append_with_expansion(
        seg: &mut IndexSegment,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
    ) -> Result<()> {
        loop {
            match seg.append_entry_with_index_data(entry, index_data) {
                Ok(()) => return Ok(()),
                Err(TmslError::SegmentFull) => {
                    if seg.current_file_size >= seg.max_file_size {
                        seg.seal()?;
                        seg.sync()?;
                        return Err(TmslError::SegmentFull);
                    }
                    seg.expand()?;
                }
                Err(e) => return Err(e),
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

    fn segment_base_for_start(&self, segment_start: i64) -> Option<u64> {
        match self.index_segments.get(&segment_start) {
            Some(IndexSegmentEntryState::Open(seg)) => Some(seg.base_block_offset),
            Some(IndexSegmentEntryState::Closed(meta)) => Some(meta.base_block_offset),
            None => None,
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
            .segment_base_for_start(segment_start)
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
        if let Some(latest_key) = self.index_segments.last_key_value().map(|(key, _)| *key) {
            let forward_limit = self.forward_append_limit();
            let latest = self.open_index_segment(latest_key)?;
            let has_room = latest.wrote_count < forward_limit;
            let preflight_base = if has_room {
                latest.base_block_offset
            } else {
                creation_base_block_offset
            };
            Self::preflight_against_base_parts(
                entry,
                preflight_base,
                entry_stride,
                index_data_size,
            )?;
            if has_room {
                match Self::append_with_expansion(latest, entry, index_data) {
                    Ok(()) => return Ok(()),
                    Err(TmslError::SegmentFull) => {}
                    Err(e) => return Err(e),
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
            let seg = self.get_or_create_segment_for_ts_with_sink(
                entry.timestamp,
                creation_base_block_offset,
                &mut archived_range_sink,
            )?;
            match Self::append_with_expansion(seg, entry, index_data) {
                Ok(()) => return Ok(()),
                Err(TmslError::SegmentFull) => continue,
                Err(e) => return Err(e),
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
            .segment_base_for_start(segment_start)
            .unwrap_or(creation_base_block_offset);
        self.preflight_against_base(entry, base)?;

        let mut archived_range_sink = archived_range_sink;
        let seg = self.get_or_create_segment_by_start_with_sink(
            segment_start,
            creation_base_block_offset,
            &mut archived_range_sink,
        )?;
        if seg.wrote_count != entry_index {
            return Err(TmslError::InvalidData(format!(
                "continuous index append expected entry_index {}, got wrote_count {}",
                entry_index, seg.wrote_count
            )));
        }
        Self::append_with_expansion(seg, entry, index_data).map_err(|e| match e {
            TmslError::SegmentFull => TmslError::InvalidData(format!(
                "continuous index segment {} is full before timestamp {}",
                segment_start, entry.timestamp
            )),
            other => other,
        })
    }

    fn get_or_create_segment_for_ts_with_sink(
        &mut self,
        start_ts: i64,
        creation_base_block_offset: u64,
        archived_range_sink: &mut Option<&mut dyn ArchivedIndexTimestampRangeSink>,
    ) -> Result<&mut IndexSegment> {
        if let Some(latest_key) = self.index_segments.last_key_value().map(|(key, _)| *key) {
            let forward_limit = self.forward_append_limit();
            let max_capacity = self.segment_capacity_entries();
            let latest_available = {
                let latest = self.open_index_segment(latest_key)?;
                // Reserve keeps the forward tail in the current segment.
                latest.wrote_count < forward_limit
            };
            if latest_available {
                return self.open_index_segment(latest_key);
            }
            // Make the reserved tail physically present before rotating.
            {
                let latest = self.open_index_segment(latest_key)?;
                if latest.wrote_count > 0 {
                    latest.ensure_min_capacity(max_capacity)?;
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
    ) -> Result<&mut IndexSegment> {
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
    ) -> Result<&mut IndexSegment> {
        if self.index_segments.contains_key(&segment_start) {
            return self.open_index_segment(segment_start);
        }

        if let Some(latest_key) = self.index_segments.last_key_value().map(|(key, _)| *key) {
            if let Some(IndexSegmentEntryState::Open(seg)) =
                self.index_segments.get_mut(&latest_key)
            {
                seg.sync()?;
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
        seg.set_dirty_sink(self.dirty_sink.clone());
        self.index_segments
            .insert(segment_start, IndexSegmentEntryState::Open(seg));
        match self.index_segments.get_mut(&segment_start) {
            Some(IndexSegmentEntryState::Open(seg)) => Ok(seg),
            _ => unreachable!(),
        }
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
    pub(crate) fn for_each_entry_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        mut visit: impl FnMut(IndexEntry),
    ) -> Result<()> {
        let ic = self.index_continuous;
        for key in self.segment_keys_for_range(start_ts, end_ts) {
            let seg = self.open_index_segment(key)?;
            seg.for_each_entry_in_range(start_ts, end_ts, ic, &mut visit);
        }
        Ok(())
    }

    /// Query entries in the time range [start_ts, end_ts].
    /// In continuous mode, uses O(1) direct calculation for segment lookups.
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
    pub(crate) fn count_visible_entries_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: Option<&CompiledIndexFilter>,
    ) -> Result<usize> {
        if start_ts > end_ts {
            return Ok(0);
        }

        let ic = self.index_continuous;
        let mut count = 0usize;
        let mut scan_start = start_ts;
        let mut key = self.first_segment_key_for_range(start_ts, end_ts);

        while let Some(segment_start_timestamp) = key {
            if segment_start_timestamp > end_ts {
                break;
            }

            let seg = match self.try_open_index_segment(segment_start_timestamp)? {
                Some(seg) => seg,
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no index segment at {}",
                        segment_start_timestamp
                    )))
                }
            };
            let start_index = Self::lower_bound_cs_probed(seg, scan_start, ic);

            for entry_index in start_index..seg.wrote_count {
                let entry_timestamp = match index_filter {
                    Some(filter) => {
                        let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
                        if entry.timestamp < scan_start {
                            continue;
                        }
                        if entry.timestamp > end_ts {
                            return Ok(count);
                        }
                        if entry.is_filler() || !filter.matches(entry.timestamp, index_data) {
                            continue;
                        }
                        count += 1;
                        entry.timestamp
                    }
                    None => {
                        let entry = seg.read_entry_at_index(entry_index)?;
                        if entry.timestamp < scan_start {
                            continue;
                        }
                        if entry.timestamp > end_ts {
                            return Ok(count);
                        }
                        if !entry.is_filler() {
                            count += 1;
                        }
                        entry.timestamp
                    }
                };
                scan_start = match entry_timestamp.checked_add(1) {
                    Some(next) => next,
                    None => return Ok(count),
                };
            }

            key = self.next_segment_key_after(segment_start_timestamp);
        }

        Ok(count)
    }

    /// Stream visible entries in `[start_ts, end_ts]` one segment at a time.
    ///
    /// Mirrors [`Self::count_visible_entries_in_range`]: each segment is opened
    /// once, the lower bound moves monotonically across segments, filler entries
    /// are rejected, and slot decoding is failable. The visitor runs before the
    /// next slot is decoded so index errors keep the cursor scan's ordering.
    pub(crate) fn for_each_visible_entry_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        mut visit: impl FnMut(IndexEntry) -> Result<()>,
    ) -> Result<()> {
        if start_ts > end_ts {
            return Ok(());
        }

        let ic = self.index_continuous;
        let mut scan_start = start_ts;
        let mut key = self.first_segment_key_for_range(start_ts, end_ts);

        while let Some(segment_start_timestamp) = key {
            if segment_start_timestamp > end_ts {
                break;
            }

            let next_key = self.next_segment_key_after(segment_start_timestamp);
            let seg = match self.try_open_index_segment(segment_start_timestamp)? {
                Some(seg) => seg,
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no index segment at {}",
                        segment_start_timestamp
                    )))
                }
            };
            let start_index = Self::lower_bound_cs_probed(seg, scan_start, ic);

            for entry_index in start_index..seg.wrote_count {
                let entry = seg.read_entry_at_index(entry_index)?;
                if entry.timestamp < scan_start {
                    continue;
                }
                if entry.timestamp > end_ts {
                    return Ok(());
                }
                let entry_timestamp = entry.timestamp;
                if !entry.is_filler() {
                    visit(entry)?;
                }
                scan_start = match entry_timestamp.checked_add(1) {
                    Some(next) => next,
                    None => return Ok(()),
                };
            }

            key = next_key;
        }

        Ok(())
    }

    /// Stream visible filtered entries in `[start_ts, end_ts]` one segment at
    /// a time, evaluating the filter on the borrowed slot before the visit.
    pub(crate) fn for_each_visible_filtered_entry_in_range(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: &CompiledIndexFilter,
        mut visit: impl FnMut(IndexEntry, &[u8]) -> Result<()>,
    ) -> Result<()> {
        if start_ts > end_ts {
            return Ok(());
        }

        let ic = self.index_continuous;
        let mut scan_start = start_ts;
        let mut key = self.first_segment_key_for_range(start_ts, end_ts);

        while let Some(segment_start_timestamp) = key {
            if segment_start_timestamp > end_ts {
                break;
            }

            let next_key = self.next_segment_key_after(segment_start_timestamp);
            let seg = match self.try_open_index_segment(segment_start_timestamp)? {
                Some(seg) => seg,
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no index segment at {}",
                        segment_start_timestamp
                    )))
                }
            };
            let start_index = Self::lower_bound_cs_probed(seg, scan_start, ic);

            for entry_index in start_index..seg.wrote_count {
                let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
                if entry.timestamp < scan_start {
                    continue;
                }
                if entry.timestamp > end_ts {
                    return Ok(());
                }
                if entry.is_filler() || !index_filter.matches(entry.timestamp, index_data) {
                    continue;
                }
                let entry_timestamp = entry.timestamp;
                visit(entry, index_data)?;
                scan_start = match entry_timestamp.checked_add(1) {
                    Some(next) => next,
                    None => return Ok(()),
                };
            }

            key = next_key;
        }

        Ok(())
    }

    pub(crate) fn next_query_entry_at_or_after(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<IndexEntryPosition>,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        if start_ts > end_ts {
            return Ok(None);
        }

        let ic = self.index_continuous;
        let mut cursor = cursor;
        let mut key = cursor
            .as_ref()
            .map(|cursor| cursor.segment_start_timestamp)
            .or_else(|| self.first_segment_key_for_range(start_ts, end_ts));

        while let Some(segment_start_timestamp) = key {
            if segment_start_timestamp > end_ts {
                return Ok(None);
            }

            let position = cursor.take();
            let seg = match self
                .try_open_index_segment_with_refresh(segment_start_timestamp, position.is_none())?
            {
                Some(seg) => seg,
                None if position.is_some() => {
                    key = if ic {
                        self.next_segment_key_after(segment_start_timestamp)
                    } else {
                        self.first_segment_key_for_range(start_ts, end_ts)
                    };
                    continue;
                }
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no index segment at {}",
                        segment_start_timestamp
                    )));
                }
            };

            if !ic
                && position
                    .as_ref()
                    .is_some_and(|position| !Self::cursor_slot_matches(seg, position))
            {
                key = self.first_segment_key_for_range(start_ts, end_ts);
                continue;
            }

            let start_index = match position
                .as_ref()
                .filter(|position| position.segment_start_timestamp == segment_start_timestamp)
            {
                None => Self::lower_bound_cs_probed(seg, start_ts, ic),
                Some(position) => match position.entry_index.checked_add(1) {
                    None => Self::lower_bound_cs_probed(seg, start_ts, ic),
                    Some(next_index) if next_index >= seg.wrote_count => {
                        // The cursor was this segment's last slot; nothing follows it.
                        key = self.next_segment_key_after(segment_start_timestamp);
                        continue;
                    }
                    Some(next_index)
                        if !ic
                            && seg
                                .read_timestamp_at_index(next_index)
                                .is_some_and(|timestamp| timestamp >= start_ts) =>
                    {
                        // Sparse ordering plus a checked adjacent timestamp proves
                        // the lower bound sits at or before the cursor's successor.
                        next_index
                    }
                    Some(next_index) => {
                        let lower_bound = Self::lower_bound_cs_probed(seg, start_ts, ic);
                        next_index.max(lower_bound)
                    }
                },
            };

            for entry_index in start_index..seg.wrote_count {
                let entry = seg.read_entry_at_index(entry_index)?;
                if entry.timestamp < start_ts {
                    continue;
                }
                if entry.timestamp > end_ts {
                    return Ok(None);
                }
                return Ok(Some((
                    IndexEntryPosition {
                        segment_start_timestamp,
                        entry_index,
                        timestamp: entry.timestamp,
                    },
                    entry,
                )));
            }

            key = self.next_segment_key_after(segment_start_timestamp);
        }

        Ok(None)
    }

    pub(crate) fn next_query_entry_at_or_before(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<IndexEntryPosition>,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        if start_ts > end_ts {
            return Ok(None);
        }

        let ic = self.index_continuous;
        let mut cursor = cursor;
        let mut key = cursor
            .as_ref()
            .map(|cursor| cursor.segment_start_timestamp)
            .or_else(|| self.last_segment_key_for_range(start_ts, end_ts));

        while let Some(segment_start_timestamp) = key {
            let position = cursor.take();
            let seg = match self
                .try_open_index_segment_with_refresh(segment_start_timestamp, position.is_none())?
            {
                Some(seg) => seg,
                None if position.is_some() => {
                    key = if ic {
                        self.previous_segment_key_before(segment_start_timestamp)
                    } else {
                        self.last_segment_key_for_range(start_ts, end_ts)
                    };
                    continue;
                }
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no index segment at {}",
                        segment_start_timestamp
                    )));
                }
            };

            if !ic
                && position
                    .as_ref()
                    .is_some_and(|position| !Self::cursor_slot_matches(seg, position))
            {
                key = self.last_segment_key_for_range(start_ts, end_ts);
                continue;
            }

            let same_segment_position = position
                .as_ref()
                .filter(|position| position.segment_start_timestamp == segment_start_timestamp);
            let before_cursor_index =
                same_segment_position.and_then(|position| position.entry_index.checked_sub(1));
            let lower_bound = Self::lower_bound_cs_probed(seg, start_ts, ic);
            let adjacent_upper_index = if ic {
                None
            } else {
                // The lower-bound cutoff above already fences off stale or
                // corrupt slots below the range, so an in-range successor can
                // replace the redundant upper-bound search.
                before_cursor_index.filter(|index| {
                    seg.read_timestamp_at_index(*index)
                        .is_some_and(|timestamp| timestamp <= end_ts)
                })
            };
            let last_index = match adjacent_upper_index {
                Some(index) => index,
                None => {
                    let upper_bound = Self::upper_bound_cs_probed(seg, end_ts, ic);
                    if lower_bound >= upper_bound {
                        key = self.previous_segment_key_before(segment_start_timestamp);
                        continue;
                    }
                    before_cursor_index.map_or(upper_bound - 1, |index| index.min(upper_bound - 1))
                }
            };
            if last_index < lower_bound {
                key = self.previous_segment_key_before(segment_start_timestamp);
                continue;
            }

            for entry_index in (lower_bound..=last_index).rev() {
                let entry = seg.read_entry_at_index(entry_index)?;
                if entry.timestamp > end_ts {
                    continue;
                }
                if entry.timestamp < start_ts {
                    return Ok(None);
                }
                return Ok(Some((
                    IndexEntryPosition {
                        segment_start_timestamp,
                        entry_index,
                        timestamp: entry.timestamp,
                    },
                    entry,
                )));
            }

            key = self.previous_segment_key_before(segment_start_timestamp);
        }

        Ok(None)
    }

    /// Next visible entry at or after `start_ts` that satisfies `filter`.
    ///
    /// Matching happens on the borrowed index slot before any data-segment
    /// access. When a sparse insert moves the cursor, scanning resumes strictly
    /// after the last returned timestamp instead of rewalking the range.
    pub(crate) fn next_filtered_query_entry_at_or_after(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<IndexEntryPosition>,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        if start_ts > end_ts {
            return Ok(None);
        }

        let ic = self.index_continuous;
        let mut scan_start = start_ts;
        let mut cursor = cursor;
        let mut key = cursor
            .as_ref()
            .map(|cursor| cursor.segment_start_timestamp)
            .or_else(|| self.first_segment_key_for_range(scan_start, end_ts));

        while let Some(segment_start_timestamp) = key {
            if segment_start_timestamp > end_ts {
                return Ok(None);
            }

            let position = cursor.take();
            let seg = match self
                .try_open_index_segment_with_refresh(segment_start_timestamp, position.is_none())?
            {
                Some(seg) => seg,
                None if position.is_some() => {
                    let last = position.as_ref().map_or(0, |p| p.timestamp);
                    let Some(exclusive) = last.checked_add(1) else {
                        return Ok(None);
                    };
                    scan_start = scan_start.max(exclusive);
                    key = self.first_segment_key_for_range(scan_start, end_ts);
                    continue;
                }
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no index segment at {}",
                        segment_start_timestamp
                    )));
                }
            };

            if !ic
                && position
                    .as_ref()
                    .is_some_and(|position| !Self::cursor_slot_matches(seg, position))
            {
                let last = position.as_ref().map_or(0, |p| p.timestamp);
                let Some(exclusive) = last.checked_add(1) else {
                    return Ok(None);
                };
                scan_start = scan_start.max(exclusive);
                key = self.first_segment_key_for_range(scan_start, end_ts);
                continue;
            }

            let start_index = match position
                .as_ref()
                .filter(|position| position.segment_start_timestamp == segment_start_timestamp)
            {
                None => Self::lower_bound_cs_probed(seg, scan_start, ic),
                Some(position) => match position.entry_index.checked_add(1) {
                    None => {
                        // A cursor at the last representable slot cannot advance
                        // inside this segment; continue with the next segment
                        // rather than restarting this one.
                        key = self.next_segment_key_after(segment_start_timestamp);
                        continue;
                    }
                    Some(next_index) if next_index >= seg.wrote_count => {
                        key = self.next_segment_key_after(segment_start_timestamp);
                        continue;
                    }
                    Some(next_index)
                        if !ic
                            && seg
                                .read_timestamp_at_index(next_index)
                                .is_some_and(|timestamp| timestamp >= scan_start) =>
                    {
                        // Sparse ordering plus a checked adjacent timestamp proves
                        // the lower bound sits at or before the cursor's successor.
                        next_index
                    }
                    Some(next_index) => {
                        let lower_bound = Self::lower_bound_cs_probed(seg, scan_start, ic);
                        next_index.max(lower_bound)
                    }
                },
            };

            for entry_index in start_index..seg.wrote_count {
                let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
                if entry.timestamp < scan_start {
                    continue;
                }
                if entry.timestamp > end_ts {
                    return Ok(None);
                }
                if entry.is_filler() {
                    continue;
                }
                if !filter.matches(entry.timestamp, index_data) {
                    continue;
                }
                return Ok(Some((
                    IndexEntryPosition {
                        segment_start_timestamp,
                        entry_index,
                        timestamp: entry.timestamp,
                    },
                    entry,
                )));
            }

            key = self.next_segment_key_after(segment_start_timestamp);
        }

        Ok(None)
    }

    /// Previous visible entry at or before `end_ts` that satisfies `filter`.
    ///
    /// Mirrors the forward filtered cursor: slot matching stays local to the
    /// segment and an insert-invalidated cursor resumes strictly before the last
    /// returned timestamp.
    pub(crate) fn next_filtered_query_entry_at_or_before(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        cursor: Option<IndexEntryPosition>,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<(IndexEntryPosition, IndexEntry)>> {
        if start_ts > end_ts {
            return Ok(None);
        }

        let ic = self.index_continuous;
        let mut scan_end = end_ts;
        let mut cursor = cursor;
        let mut key = cursor
            .as_ref()
            .map(|cursor| cursor.segment_start_timestamp)
            .or_else(|| self.last_segment_key_for_range(start_ts, scan_end));

        while let Some(segment_start_timestamp) = key {
            let position = cursor.take();
            let seg = match self
                .try_open_index_segment_with_refresh(segment_start_timestamp, position.is_none())?
            {
                Some(seg) => seg,
                None if position.is_some() => {
                    let last = position.as_ref().map_or(0, |p| p.timestamp);
                    let Some(exclusive) = last.checked_sub(1) else {
                        return Ok(None);
                    };
                    scan_end = scan_end.min(exclusive);
                    if scan_end < start_ts {
                        return Ok(None);
                    }
                    key = self.last_segment_key_for_range(start_ts, scan_end);
                    continue;
                }
                None => {
                    return Err(TmslError::NotFound(format!(
                        "no index segment at {}",
                        segment_start_timestamp
                    )));
                }
            };

            if !ic
                && position
                    .as_ref()
                    .is_some_and(|position| !Self::cursor_slot_matches(seg, position))
            {
                let last = position.as_ref().map_or(0, |p| p.timestamp);
                let Some(exclusive) = last.checked_sub(1) else {
                    return Ok(None);
                };
                scan_end = scan_end.min(exclusive);
                if scan_end < start_ts {
                    return Ok(None);
                }
                key = self.last_segment_key_for_range(start_ts, scan_end);
                continue;
            }

            let lower_bound = Self::lower_bound_cs_probed(seg, start_ts, ic);
            let same_segment_position = position
                .as_ref()
                .filter(|position| position.segment_start_timestamp == segment_start_timestamp);
            let before_cursor_index =
                same_segment_position.and_then(|position| position.entry_index.checked_sub(1));
            let adjacent_upper_index = if ic {
                None
            } else {
                // The lower-bound cutoff above already fences off stale or
                // corrupt slots below the range, so an in-range successor can
                // replace the redundant upper-bound search.
                before_cursor_index.filter(|index| {
                    seg.read_timestamp_at_index(*index)
                        .is_some_and(|timestamp| timestamp <= scan_end)
                })
            };
            let last_index = match adjacent_upper_index {
                Some(index) => index,
                None => {
                    let upper_bound = Self::upper_bound_cs_probed(seg, scan_end, ic);
                    if lower_bound >= upper_bound {
                        key = self.previous_segment_key_before(segment_start_timestamp);
                        continue;
                    }
                    match same_segment_position {
                        None => upper_bound - 1,
                        Some(position) => match position.entry_index.checked_sub(1) {
                            Some(index) => index.min(upper_bound - 1),
                            None => {
                                // The cursor was the first slot of this segment:
                                // there is nothing left behind it here, so move to
                                // the prior segment instead of restarting this
                                // segment at its tail.
                                key = self.previous_segment_key_before(segment_start_timestamp);
                                continue;
                            }
                        },
                    }
                }
            };
            if last_index < lower_bound {
                key = self.previous_segment_key_before(segment_start_timestamp);
                continue;
            }

            for entry_index in (lower_bound..=last_index).rev() {
                let (entry, index_data) = seg.read_entry_and_index_data_at(entry_index)?;
                if entry.timestamp > scan_end {
                    continue;
                }
                if entry.timestamp < start_ts {
                    return Ok(None);
                }
                if entry.is_filler() {
                    continue;
                }
                if !filter.matches(entry.timestamp, index_data) {
                    continue;
                }
                return Ok(Some((
                    IndexEntryPosition {
                        segment_start_timestamp,
                        entry_index,
                        timestamp: entry.timestamp,
                    },
                    entry,
                )));
            }

            key = self.previous_segment_key_before(segment_start_timestamp);
        }

        Ok(None)
    }

    // 鈹€鈹€鈹€ Lifecycle management 鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€

    pub fn sync_all(&mut self) -> Result<()> {
        for seg in self.open_index_segments_mut() {
            seg.sync()?;
        }
        Ok(())
    }

    pub(crate) fn sync_segment(&mut self, start_timestamp: i64) -> Result<()> {
        if let Some(IndexSegmentEntryState::Open(seg)) =
            self.index_segments.get_mut(&start_timestamp)
        {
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
    pub fn idle_close_expired(
        &mut self,
        now: Instant,
        timeout: Duration,
        data_is_clean: bool,
    ) -> Result<()> {
        let keys: Vec<i64> = self
            .index_segments
            .iter()
            .filter_map(|(key, entry)| match entry {
                IndexSegmentEntryState::Open(seg)
                    if now.saturating_duration_since(seg.last_accessed_at()) >= timeout
                        && (data_is_clean || seg.is_flushed) =>
                {
                    Some(*key)
                }
                IndexSegmentEntryState::Open(_) | IndexSegmentEntryState::Closed(_) => None,
            })
            .collect();
        self.close_index_segments(&keys)
    }

    pub fn idle_close_all(&mut self) -> Result<()> {
        let keys: Vec<i64> = self
            .index_segments
            .iter()
            .filter_map(|(key, entry)| match entry {
                IndexSegmentEntryState::Open(_) => Some(*key),
                IndexSegmentEntryState::Closed(_) => None,
            })
            .collect();
        self.close_index_segments(&keys)
    }

    fn close_index_segments(&mut self, keys: &[i64]) -> Result<()> {
        let mut first_error = None;
        for &key in keys {
            if let Err(error) = self.close_open_index_segment(key) {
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

    fn close_open_index_segment(&mut self, key: i64) -> Result<()> {
        let Some(entry) = self.index_segments.get_mut(&key) else {
            return Ok(());
        };
        let IndexSegmentEntryState::Open(seg) = entry else {
            return Ok(());
        };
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
        *entry = IndexSegmentEntryState::Closed(meta);
        Ok(())
    }

    /// Delete index segments whose last entry timestamp is strictly less than `threshold`.
    /// Must be called only when all segments are closed (via idle_close_all).
    /// Returns the number of files removed.
    pub fn reclaim_expired_segments(
        &mut self,
        threshold: i64,
        _max_file_size: u64,
    ) -> Result<usize> {
        let before = self.index_segments.len();
        let index_continuous = self.index_continuous;
        self.index_segments.retain(|_, entry| {
            let IndexSegmentEntryState::Closed(meta) = entry else {
                return true;
            };
            match segment::last_entry_timestamp_for_mode(&meta.path, index_continuous) {
                Ok(Some(last_ts)) if last_ts < threshold => {
                    let _ = std::fs::remove_file(&meta.path);
                    log::info!("[retention] deleted index segment: {:?}", meta.path);
                    false
                }
                Ok(None) => {
                    let _ = std::fs::remove_file(&meta.path);
                    log::info!("[retention] deleted empty index segment: {:?}", meta.path);
                    false
                }
                Ok(_) => true,
                Err(e) => {
                    log::warn!(
                        "[retention] failed to read {:?}: {} (keeping)",
                        meta.path,
                        e
                    );
                    true
                }
            }
        });
        Ok(before - self.index_segments.len())
    }

    /// Load existing index segments from disk.
    /// Index files are in the `index/` subdirectory.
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
            index_segments: metas
                .into_iter()
                .map(|meta| (meta.start_timestamp, IndexSegmentEntryState::Closed(meta)))
                .collect(),
            index_continuous,
            base_timestamp,
            index_header_size,
            index_data_size,
            entry_stride,
            index_reserved_size: 0,
            dirty_sink: None,
            #[cfg(test)]
            cursor_lookups: 0,
        })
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
                Some(filter) => {
                    self.next_filtered_query_entry_at_or_after(next_ts, end_ts, cursor, filter)?
                }
                None => self.next_query_entry_at_or_after(next_ts, end_ts, cursor)?,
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
                Some(filter) => {
                    self.next_filtered_query_entry_at_or_after(next_ts, end_ts, cursor, filter)?
                }
                None => self.next_query_entry_at_or_after(next_ts, end_ts, cursor)?,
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

    pub(crate) fn reset_cursor_lookups(&mut self) {
        self.cursor_lookups = 0;
    }

    pub(crate) fn cursor_lookups(&self) -> usize {
        self.cursor_lookups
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
                .map(|seg| seg.start_timestamp)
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
                .map(|seg| seg.start_timestamp)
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
            IndexSegmentEntryState::Open(seg) => seg.path.clone(),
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

        let previous = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => unreachable!(),
        };
        assert!(
            previous.is_flushed,
            "previous edge segment should be flushed after filler completion"
        );

        let target_start = idx.segment_start_for(target_ts).unwrap();
        let target = match idx.index_segments.get(&target_start).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => unreachable!(),
        };
        assert!(
            !target.is_flushed,
            "target segment remains dirty for normal enqueue"
        );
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
        idx.cursor_lookups = 0;
        idx.add_entry(101, 1_010, 4).unwrap();
        assert_eq!(
            idx.cursor_lookups, 1,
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
        idx.cursor_lookups = 0;
        idx.add_entry(100, 1_000, 0).unwrap();
        assert_eq!(idx.cursor_lookups, 0);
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

        idx.cursor_lookups = 0;
        idx.add_entry(102, 1_020, 0).unwrap();
        assert_eq!(
            idx.cursor_lookups, 1,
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
        idx.cursor_lookups = 0;
        idx.add_entry(104, 1_040, 0).unwrap();
        assert_eq!(idx.cursor_lookups, 1);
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
        idx.cursor_lookups = 0;
        idx.add_entry(105, 1_050, 0).unwrap();
        assert_eq!(idx.cursor_lookups, 1);
        assert_eq!(idx.total_len(), 1);
        assert_eq!(segment_wrote_count(&idx, 100), 6);

        // The reservation boundary is unchanged: the next append rotates,
        // synchronizes the reserved tail, and creates a new segment.
        idx.cursor_lookups = 0;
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
        idx.index_segments.insert(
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
        );

        // Rejection uses the whole-registry materialized maximum, not the
        // newest segment key, and happens before any tail lookup or append.
        idx.cursor_lookups = 0;
        let err = idx.add_entry(400, 4_000, 0).unwrap_err();
        assert!(
            format!("{err}").contains("must be greater than latest 500"),
            "err: {err}"
        );
        assert_eq!(idx.cursor_lookups, 0);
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
            .insert(meta.start_timestamp, IndexSegmentEntryState::Closed(meta));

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
            .insert(meta.start_timestamp, IndexSegmentEntryState::Closed(meta));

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
        match idx.index_segments.get_mut(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.corrupt_alignment_padding_at(1),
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
        let mut idx = TimeIndex::new(&sub, 208, 208, false, 0).unwrap();

        // Low-level reopen/mutation routes can leave an older-key segment with
        // a larger materialized range than the newest-key segment; registry
        // order is therefore not a protected invariant. Model that state with
        // closed metadata (no simultaneous mmaps) and require the full max.
        idx.index_segments.insert(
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
        );
        idx.index_segments.insert(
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
        );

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

        let filler_segment = match idx.index_segments.get(&110).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(meta) => {
                panic!("expected open filler segment, got closed {:?}", meta.path)
            }
        };
        assert_eq!(filler_segment.base_block_offset, 9_000);
        assert_eq!(filler_segment.wrote_count, 3); // fillers 110,111 + real 112
        assert!(filler_segment.find_exact(110).unwrap().is_filler());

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
        idx.cursor_lookups = 0;
        idx.push_filler_range(101, 100, 5_000).unwrap();
        assert_eq!(idx.cursor_lookups, 0);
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
        old.cursor_lookups = 0;
        for ts in 101..=106 {
            old.add_filler_entry(ts, 5_000).unwrap();
        }
        assert_eq!(
            old.cursor_lookups, 6,
            "legacy per-slot fillers must resolve the open segment once per slot"
        );
        assert_eq!(segment_wrote_count(&old, 100), 7);

        // The single-segment range resolves the segment once for all slots.
        let new_sub = fresh_subdir("continuous_filler_range_new_work");
        let mut new = TimeIndex::new(&new_sub, size, size, true, 0).unwrap();
        new.add_sparse_continuous_entry(None, 100, 4_000, 0)
            .unwrap();
        new.cursor_lookups = 0;
        new.push_filler_range(101, 106, 5_000).unwrap();
        assert_eq!(
            new.cursor_lookups, 1,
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
        create_old.cursor_lookups = 0;
        for ts in 200..=204 {
            create_old.add_filler_entry(ts, 6_000).unwrap();
        }
        assert_eq!(create_old.cursor_lookups, 4);

        let create_new_sub = fresh_subdir("continuous_filler_range_create_new");
        let mut create_new = TimeIndex::new(&create_new_sub, size, size, true, 0).unwrap();
        create_new.ensure_base_timestamp(200).unwrap();
        create_new.cursor_lookups = 0;
        create_new.push_filler_range(200, 204, 6_000).unwrap();
        assert_eq!(create_new.cursor_lookups, 0);
        assert_eq!(
            create_new.query(200, 204).unwrap(),
            create_old.query(200, 204).unwrap()
        );
        match create_new.index_segments.get(&200).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert_eq!(seg.base_block_offset, 6_000),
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

        idx.cursor_lookups = 0;
        idx.push_filler_range(101, 107, 5_000).unwrap();
        assert_eq!(segment_wrote_count(&idx, 100), 5);
        assert_eq!(segment_wrote_count(&idx, 105), 3);
        assert!(
            idx.cursor_lookups > 1,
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
        idx.cursor_lookups = 0;
        idx.push_filler_range(101, 107, 5_000).unwrap();
        assert_eq!(idx.cursor_lookups, 1);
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

        idx.cursor_lookups = 0;
        idx.push_filler_range(base + 1, i64::MAX, 5_000).unwrap();
        assert_eq!(idx.cursor_lookups, 1);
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

        idx.cursor_lookups = 0;
        idx.push_filler_range(i64::MIN + 1, i64::MIN + 4, 5_000)
            .unwrap();
        assert_eq!(idx.cursor_lookups, 1);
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
            let seg = idx.open_index_segment(100).unwrap();
            seg.max_file_size = segment_capacity_size(4);
            idx
        }

        let mut new = seeded("continuous_filler_partial_new");
        new.cursor_lookups = 0;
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
        old.cursor_lookups = 0;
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
            IndexSegmentEntryState::Open(seg) => assert!(seg.is_flushed),
            IndexSegmentEntryState::Closed(_) => panic!("expected open previous edge"),
        }
        match idx.index_segments.get(&110).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert!(!seg.is_flushed),
            IndexSegmentEntryState::Closed(_) => panic!("expected open target segment"),
        }
        assert_eq!(
            idx.index_segments.keys().copied().collect::<Vec<_>>(),
            vec![100, 110]
        );

        // The middle grid segment stays a logical hole (no file, no fillers).
        let entries = idx.query(100, 112).unwrap();
        let timestamps: Vec<i64> = entries.iter().map(|entry| entry.timestamp).collect();
        assert_eq!(timestamps, vec![100, 101, 102, 103, 104, 110, 111, 112]);
        assert!(entries[1..7].iter().all(IndexEntry::is_filler));
        assert_eq!(entries[7], IndexEntry::new(112, 9_000, 4));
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
            IndexSegmentEntryState::Open(seg) => seg.path.clone(),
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
            IndexSegmentEntryState::Open(seg) => seg.path.clone(),
            IndexSegmentEntryState::Closed(meta) => meta.path.clone(),
        }
    }

    fn segment_wrote_count(idx: &TimeIndex, start_timestamp: i64) -> usize {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.wrote_count,
            IndexSegmentEntryState::Closed(meta) => meta.wrote_count,
        }
    }

    fn segment_entries_capacity(idx: &TimeIndex, start_timestamp: i64) -> usize {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.entries_capacity,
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
        idx.cursor_lookups = 0;
        let old = idx
            .upsert_sparse_entry_with_index_data(100, 1_500, 4, Some(&[7, 8, 9]), None)
            .unwrap()
            .unwrap();
        assert_eq!(old, IndexEntry::new(100, 1_000, 0));
        assert_eq!(
            idx.cursor_lookups, 1,
            "existing sparse overwrite must not open the segment twice"
        );
        let (current, custom) = idx.find_entry_with_index_data(100).unwrap().unwrap();
        assert_eq!(current, IndexEntry::new(100, 1_500, 4));
        assert_eq!(custom, vec![7, 8, 9]);

        // A repeated identical timestamp with default custom bytes is a no-op
        // and still uses a single segment borrow.
        idx.cursor_lookups = 0;
        let old = idx
            .upsert_sparse_entry_with_index_data(100, 1_500, 4, None, None)
            .unwrap()
            .unwrap();
        assert_eq!(old, IndexEntry::new(100, 1_500, 4));
        assert_eq!(idx.cursor_lookups, 1);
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
        idx.index_segments.insert(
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
        );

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
        idx.index_segments.insert(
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
        );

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
        // single global maximum must be taken after the candidate reopens and
        // exposes its actual range, so 140 stays an in-segment insert instead of
        // being appended behind 150.
        let meta = match idx.index_segments.remove(&100).unwrap() {
            IndexSegmentEntryState::Closed(meta) => meta,
            _ => panic!("expected closed segment"),
        };
        idx.index_segments.insert(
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
        );

        super::test_hooks::reset_latest_max_scans();
        assert_eq!(idx.upsert_sparse_entry(140, 1_400, 0, None).unwrap(), None);
        assert_eq!(
            super::test_hooks::latest_max_scans(),
            1,
            "reopened candidate actual range must feed the single global maximum scan"
        );
        assert_eq!(visible_timestamps(&mut idx, 100, 150), vec![100, 140, 150]);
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
    fn test_sparse_upsert_prelude_span_actual_range_and_reuse() {
        let sub = fresh_subdir("sparse_upsert_prelude");
        let capacity = 64;
        let size = segment_capacity_size(capacity);
        let mut idx = TimeIndex::new(&sub, size, size, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(101, 1_016, 0).unwrap();

        assert_eq!(idx.upsert_sparse_entry(85, 8_500, 1, None).unwrap(), None);
        assert_eq!(
            idx.index_segments.keys().copied().collect::<Vec<_>>(),
            vec![68, 100]
        );
        let prelude = match idx.index_segments.get(&68).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => panic!("expected open prelude"),
        };
        assert_eq!(prelude.wrote_count, 1);
        assert_eq!(prelude.base_block_offset, 8_500);
        assert_eq!(prelude.first_timestamp_cached(), Some(85));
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
        assert_eq!(
            idx.index_segments.keys().copied().collect::<Vec<_>>(),
            vec![i64::MIN, i64::MIN + 10]
        );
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
        assert_eq!(
            idx.index_segments.keys().copied().collect::<Vec<_>>(),
            vec![100]
        );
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
        assert_eq!(
            idx.index_segments.keys().copied().collect::<Vec<_>>(),
            vec![100, 103]
        );
        assert_eq!(segment_wrote_count(&idx, 100), 3);
        assert_eq!(fs::metadata(&old_path).unwrap().len(), max);
        let latest = match idx.index_segments.get(&103).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => panic!("expected open latest"),
        };
        assert_eq!(latest.wrote_count, 1);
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
        let segment = match idx.index_segments.get_mut(&50).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => panic!("expected open segment"),
        };
        segment
            .overwrite_entry(position.entry_index, &IndexEntry::new(250, 2_500, 0))
            .unwrap();

        let (_, found) = idx
            .next_query_entry_at_or_after(101, 400, Some(position))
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

        let segment = match idx.index_segments.get_mut(&50).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => panic!("expected open segment"),
        };
        segment
            .overwrite_entry(position.entry_index, &IndexEntry::new(150, 1_500, 0))
            .unwrap();

        let (_, found) = idx
            .next_query_entry_at_or_before(0, 299, Some(position))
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
        let (_, found) = idx
            .next_query_entry_at_or_after(101, 300, Some(forward_position))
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
        let (_, found) = idx
            .next_query_entry_at_or_before(0, 200, Some(reverse_position))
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

        idx.cursor_lookups = 0;
        let (_, found) = idx
            .next_query_entry_at_or_after(101, 400, Some(position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(
            idx.cursor_lookups, 1,
            "steady same-segment forward advance must use one segment-map access"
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

        idx.cursor_lookups = 0;
        let (_, found) = idx
            .next_query_entry_at_or_before(0, 299, Some(position))
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(
            idx.cursor_lookups, 1,
            "steady same-segment reverse advance must use one segment-map access"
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
            .next_query_entry_at_or_after(101, 400, Some(position))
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
            .next_query_entry_at_or_before(0, 299, Some(position))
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
            .next_query_entry_at_or_after(250, 400, Some(forward_position))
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
            .next_query_entry_at_or_before(0, 199, Some(reverse_position))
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
            .next_query_entry_at_or_after(102, 300, Some(forward_position))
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
            .next_query_entry_at_or_before(0, 199, Some(reverse_position))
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
            .next_query_entry_at_or_after(next_ts, i64::MAX, cursor)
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
            .next_query_entry_at_or_before(i64::MIN, end_ts, cursor)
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
            .next_filtered_query_entry_at_or_after(start_ts, end_ts, cursor, filter)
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
            .next_filtered_query_entry_at_or_before(start_ts, end_ts, cursor, filter)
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
        match idx.index_segments.get_mut(&100).unwrap() {
            IndexSegmentEntryState::Open(segment) => segment.corrupt_alignment_padding_at(2),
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
        match idx.index_segments.get_mut(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.corrupt_alignment_padding_at(0),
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
        match idx.index_segments.get_mut(&50).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.corrupt_alignment_padding_at(0),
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
            .next_filtered_query_entry_at_or_after(100, 130, Some(cursor), &filter)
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
            .next_filtered_query_entry_at_or_before(100, 130, Some(cursor), &filter)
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

        let forward_cursor = IndexEntryPosition {
            segment_start_timestamp: 250,
            entry_index: 0,
            timestamp: i64::MAX,
        };
        assert!(idx
            .next_filtered_query_entry_at_or_after(100, 300, Some(forward_cursor), &filter)
            .unwrap()
            .is_none());

        let reverse_cursor = IndexEntryPosition {
            segment_start_timestamp: 50,
            entry_index: 0,
            timestamp: i64::MIN,
        };
        assert!(idx
            .next_filtered_query_entry_at_or_before(100, 300, Some(reverse_cursor), &filter)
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
        idx.cursor_lookups = 0;
        let (_, found) = idx
            .next_filtered_query_entry_at_or_after(50, 400, Some(forward_position), &filter)
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 200);
        assert_eq!(idx.cursor_lookups, 1);

        let (reverse_position, entry) = idx
            .next_filtered_query_entry_at_or_before(0, 400, None, &filter)
            .unwrap()
            .unwrap();
        assert_eq!(entry.timestamp, 200);
        idx.cursor_lookups = 0;
        let (_, found) = idx
            .next_filtered_query_entry_at_or_before(0, 400, Some(reverse_position), &filter)
            .unwrap()
            .unwrap();
        assert_eq!(found.timestamp, 100);
        assert_eq!(idx.cursor_lookups, 1);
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
            IndexSegmentEntryState::Open(seg) => assert_eq!(seg.base_block_offset, 1_000),
            IndexSegmentEntryState::Closed(meta) => assert_eq!(meta.base_block_offset, 1_000),
        }

        // Writable reopen keeps custom payloads and physical capacity.
        idx.sync_all().unwrap();
        idx.idle_close_all().unwrap();
        let mut reopened = TimeIndex::load_existing(&sub, size, size, false, 3).unwrap();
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

        assert!(matches!(
            idx.prepare_index_data_update(150, Some(&[9, 9, 9]))
                .unwrap(),
            PreparedIndexDataUpdate::Missing
        ));

        idx.find_and_delete_entry(200).unwrap();
        assert!(matches!(
            idx.prepare_index_data_update(200, Some(&[9, 9, 9]))
                .unwrap(),
            PreparedIndexDataUpdate::Filler
        ));

        let replacement = [7u8, 8, 9];
        let guard = match idx
            .prepare_index_data_update(100, Some(&replacement))
            .unwrap()
        {
            PreparedIndexDataUpdate::Real(guard) => guard,
            PreparedIndexDataUpdate::Filler | PreparedIndexDataUpdate::Missing => {
                panic!("expected a real prepared target")
            }
        };
        assert_eq!(guard.old_entry(), IndexEntry::new(100, 1_000, 0));
        guard.commit();
        let (_, bytes) = idx.find_entry_with_index_data(100).unwrap().unwrap();
        assert_eq!(bytes, vec![7, 8, 9]);

        // Invalid explicit length is rejected before any slot change.
        assert!(idx.prepare_index_data_update(100, Some(&[1])).is_err());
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
            .next_query_entry_at_or_after(201, 400, Some(forward_cursor))
            .unwrap()
            .unwrap();
        assert_eq!(next.timestamp, 250);
        let (_, next) = idx
            .next_query_entry_at_or_before(100, 299, Some(reverse_cursor))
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
        match idx.index_segments.get_mut(&segment_start).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.corrupt_alignment_padding_at(entry_index),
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

        idx.cursor_lookups = 0;
        let expected = idx
            .count_visible_entries_cursor_reference(100, 105, None)
            .unwrap();
        assert_eq!(expected, 6);
        assert_eq!(idx.cursor_lookups, 6, "cursor path locates per entry");

        idx.cursor_lookups = 0;
        let actual = idx.count_visible_entries_in_range(100, 105, None).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            idx.cursor_lookups, 1,
            "multiple entries in one segment share one segment lookup"
        );

        // Multi-segment counts locate each segment exactly once.
        for ts in 106..112 {
            idx.add_entry(ts, ts as u64, 0).unwrap();
        }
        idx.cursor_lookups = 0;
        let actual = idx.count_visible_entries_in_range(100, 111, None).unwrap();
        assert_eq!(actual, 12);
        assert_eq!(
            idx.cursor_lookups,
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
            .insert(100, IndexSegmentEntryState::Open(first));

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
            .insert(103, IndexSegmentEntryState::Open(second));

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
        Instant::now()
            .checked_sub(Duration::from_secs(120))
            .unwrap()
    }

    fn set_all_index_segments_accessed_at(idx: &mut TimeIndex, at: Instant) {
        for seg in idx.open_index_segments_mut() {
            seg.set_last_accessed_at(at);
        }
    }

    fn set_index_segment_accessed_at(idx: &mut TimeIndex, start_timestamp: i64, at: Instant) {
        match idx.index_segments.get_mut(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.set_last_accessed_at(at),
            IndexSegmentEntryState::Closed(_) => panic!("segment {start_timestamp} must be open"),
        }
    }

    fn index_segment_accessed_at(idx: &TimeIndex, start_timestamp: i64) -> Instant {
        match idx.index_segments.get(&start_timestamp).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.last_accessed_at(),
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
    ) -> Option<(IndexEntryPosition, IndexEntry)> {
        let next = if forward {
            if filtered {
                idx.next_filtered_query_entry_at_or_after(*start_ts, *end_ts, *cursor, filter)
            } else {
                idx.next_query_entry_at_or_after(*start_ts, *end_ts, *cursor)
            }
        } else if filtered {
            idx.next_filtered_query_entry_at_or_before(*start_ts, *end_ts, *cursor, filter)
        } else {
            idx.next_query_entry_at_or_before(*start_ts, *end_ts, *cursor)
        };
        let (position, entry) = next.unwrap()?;
        *cursor = Some(position);
        if forward {
            *start_ts = entry.timestamp.checked_add(1).unwrap();
        } else {
            *end_ts = entry.timestamp.checked_sub(1).unwrap();
        }
        Some((position, entry))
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
                .unwrap();
                seen.push(entry.timestamp);
                assert_eq!(position.segment_start_timestamp, other_segment);
                assert_eq!(entry.timestamp, if forward { 200 } else { 102 });
                assert!(index_segment_accessed_at(&idx, other_segment) > stale);
                assert_eq!(index_segment_accessed_at(&idx, selected_segment), stale);

                // Expire the crossed segment; the same cursor must reopen it and
                // continue the sequence without loss or duplication.
                set_index_segment_accessed_at(&mut idx, other_segment, stale);
                idx.idle_close_expired(Instant::now(), Duration::from_secs(30), true)
                    .unwrap();
                assert!(matches!(
                    idx.index_segments.get(&other_segment),
                    Some(IndexSegmentEntryState::Closed(_))
                ));

                let (position, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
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
                ) {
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
    fn test_lazy_cursor_missing_segment_reseek_refreshes_selection() {
        for forward in [true, false] {
            for filtered in [true, false] {
                let name = format!("lazy_cursor_reseek_forward_{forward}_filtered_{filtered}");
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
                .unwrap();
                let missing_segment = position.segment_start_timestamp;
                let reseek_segment = if forward { 200 } else { 100 };
                idx.index_segments.remove(&missing_segment);

                let (position, entry) = lazy_cursor_step(
                    &mut idx,
                    forward,
                    filtered,
                    &filter,
                    &mut start_ts,
                    &mut end_ts,
                    &mut cursor,
                )
                .unwrap();
                assert_eq!(position.segment_start_timestamp, reseek_segment);
                assert_eq!(entry.timestamp, if forward { 200 } else { 101 });
                assert!(
                    index_segment_accessed_at(&idx, reseek_segment) > stale,
                    "forward={forward} filtered={filtered} reseek must refresh the selected segment"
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
        match idx.index_segments.get_mut(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.set_last_accessed_at(stale),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must start open"),
        }

        let now = Instant::now();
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
        let reopened = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg,
            IndexSegmentEntryState::Closed(_) => panic!("historical segment must reopen"),
        };
        assert!(reopened.last_accessed_at() > stale);
        assert!(matches!(
            idx.index_segments.get(&105),
            Some(IndexSegmentEntryState::Open(_))
        ));
    }

    #[test]
    fn test_time_index_idle_close_expired_miss_refreshes_but_flush_does_not() {
        let sub = fresh_subdir("idle_close_expired_miss_and_flush");
        let mut idx = TimeIndex::new(&sub, 4096, 4096, false, 0).unwrap();
        idx.add_entry(100, 1_000, 0).unwrap();
        idx.add_entry(200, 2_000, 0).unwrap();
        assert_eq!(idx.open_len(), 1);

        let stale = stale_segment_instant();
        match idx.index_segments.get_mut(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.set_last_accessed_at(stale),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must start open"),
        }
        assert!(idx.find_entry(150).unwrap().is_none());
        let after_miss = match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.last_accessed_at(),
            IndexSegmentEntryState::Closed(_) => panic!("miss lookup must keep segment open"),
        };
        assert!(after_miss > stale);

        // A maintenance sync must not make the segment look recently used.
        match idx.index_segments.get_mut(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.set_last_accessed_at(stale),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must stay open"),
        }
        idx.sync_all().unwrap();
        idx.idle_close_expired(Instant::now(), Duration::from_secs(30), true)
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
        for seg in idx.open_index_segments_mut() {
            seg.set_last_accessed_at(stale);
        }

        let now = Instant::now();
        idx.idle_close_expired(now, Duration::from_secs(30), false)
            .unwrap();
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => assert!(!seg.is_flushed),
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
        for seg in idx.open_index_segments_mut() {
            seg.set_last_accessed_at(stale);
        }
        match idx.index_segments.get_mut(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => seg.inject_next_sync_failure(),
            IndexSegmentEntryState::Closed(_) => panic!("segment 100 must start open"),
        }

        let err = idx
            .idle_close_expired(Instant::now(), Duration::from_secs(30), true)
            .unwrap_err();
        assert!(matches!(err, TmslError::MmapError(_)), "err: {err}");
        match idx.index_segments.get(&100).unwrap() {
            IndexSegmentEntryState::Open(seg) => {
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
        idx.idle_close_expired(Instant::now(), Duration::from_secs(30), true)
            .unwrap();
        assert_eq!(idx.open_len(), 0);
        assert_eq!(idx.closed_len(), 3);
    }
}
