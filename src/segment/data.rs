//! DataSegment: single data file with Block management, aggregation, and mmap lifecycle.
//!
//! Records are aggregated into blocks (uncompressed payload cap 256 KiB).
//! Each record's stored span is `align_up(12 + data_len, 4)` bytes with zero
//! padding, so in-block record positions are addressable in 4-byte units.
//! Blocks are compressed when sealed; files use mmap with lazy open/close.

use memmap2::MmapMut;
use std::borrow::Cow;
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use crate::bg::{SegmentDirtySink, SegmentFlushTarget};
use crate::block::{
    BlockHeader, BLOCK_FLAG_COMPRESSED, BLOCK_FLAG_SEALED, BLOCK_FLAG_SINGLE_RECORD,
};
use crate::cache::{BlockCache, CacheKey, HotBlockCache, ScanBlockCache};
use crate::compress::{
    compress, decompress_block_bounded, validate_compress_type, zstd_compress_parts,
    COMPRESS_TYPE_ZSTD,
};
use crate::error::{Result, TmslError};
use crate::header::{
    clear_pending_from_mmap, write_data_core_state_to_mmap,
    write_data_invalid_record_count_to_mmap, write_data_pending_and_core_state_to_mmap,
    DataFileMetadata, PENDING_NONE, TIMESTAMP_MAX_SENTINEL, TIMESTAMP_MIN_SENTINEL,
};
use crate::util::{read_i64_le, read_u32_le, ActivityClock};

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex, OnceLock};

    static DECOMPRESSIONS: AtomicUsize = AtomicUsize::new(0);
    static BLOCK_HEADER_READS: AtomicUsize = AtomicUsize::new(0);
    static FAIL_NEXT_IDLE_CLOSE: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);

    type ReadHook = Box<dyn FnOnce() + Send>;

    static READ_AT_INDEX_HOOK: OnceLock<Mutex<Option<ReadHook>>> = OnceLock::new();
    static OPEN_AT_HOOK: OnceLock<Mutex<Option<ReadHook>>> = OnceLock::new();

    fn read_hook_slot() -> &'static Mutex<Option<ReadHook>> {
        READ_AT_INDEX_HOOK.get_or_init(|| Mutex::new(None))
    }

    fn open_hook_slot() -> &'static Mutex<Option<ReadHook>> {
        OPEN_AT_HOOK.get_or_init(|| Mutex::new(None))
    }

    pub(crate) fn arm_read_at_index_hook(hook: impl FnOnce() + Send + 'static) {
        *read_hook_slot().lock().unwrap() = Some(Box::new(hook));
    }

    pub(crate) fn clear_read_at_index_hook() {
        *read_hook_slot().lock().unwrap() = None;
    }

    pub(super) fn run_read_at_index_hook() {
        let hook = read_hook_slot().lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(crate) fn arm_open_at_hook(hook: impl FnOnce() + Send + 'static) {
        *open_hook_slot().lock().unwrap() = Some(Box::new(hook));
    }

    pub(crate) fn clear_open_at_hook() {
        *open_hook_slot().lock().unwrap() = None;
    }

    pub(super) fn run_open_at_hook() {
        let hook = open_hook_slot().lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(crate) fn reset_decompressions() {
        DECOMPRESSIONS.store(0, Ordering::SeqCst);
    }

    pub(crate) fn decompressions() -> usize {
        DECOMPRESSIONS.load(Ordering::SeqCst)
    }

    pub(super) fn record_decompression() {
        DECOMPRESSIONS.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn reset_block_header_reads() {
        BLOCK_HEADER_READS.store(0, Ordering::SeqCst);
    }

    pub(crate) fn block_header_reads() -> usize {
        BLOCK_HEADER_READS.load(Ordering::SeqCst)
    }

    pub(super) fn record_block_header_read() {
        BLOCK_HEADER_READS.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn arm_idle_close_failure() {
        FAIL_NEXT_IDLE_CLOSE.store(true, Ordering::SeqCst);
    }

    pub(super) fn take_idle_close_failure() -> bool {
        FAIL_NEXT_IDLE_CLOSE.swap(false, Ordering::SeqCst)
    }
}

// ─── Types ───────────────────────────────────────────────────────────────────

/// Lifecycle state of a data segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentLifecycle {
    /// File is not memory-mapped.
    Closed,
    /// File is open, mmap is valid, read/write operations are allowed.
    OpenReady,
}

/// A single data segment backed by a memory-mapped file.
///
/// Multiple records are aggregated into blocks. When a pending block reaches
/// the size limit, it is sealed and compressed.
pub struct DataSegment {
    pub path: std::path::PathBuf,
    pub file_offset: u64,
    /// Runtime actual size (grows with expansion). Header file_size always = max_file_size.
    pub file_size: u64,
    /// Expansion upper limit (segment_size, immutable).
    pub max_file_size: u64,
    /// Physical byte offset where block data starts in this file.
    pub header_size: u64,
    /// Bytes used in the data area, excluding the variable file header.
    ///
    /// The on-disk header state field `wrote_position` stores the absolute file
    /// offset: `header_size + data_wrote_position`.
    pub data_wrote_position: u64,
    pub record_count: u64,
    pub total_uncompressed_size: u64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
    pub created_at: i64,
    pub compress_type: u8,
    /// Runtime access clock, owned by the segment so readers and idle-close
    /// observe one relaxed atomic timestamp.
    pub(crate) access_clock: ActivityClock,
    pub mmap: Option<MmapMut>,
    pub lifecycle: SegmentLifecycle,
    pub is_flushed: bool,
    pub queued_for_flush: bool,
    dirty_sink: Option<SegmentDirtySink>,
    /// Manager-retired handles may finish an already-guarded access but never
    /// remap themselves after idle-close or reclamation.
    retired: bool,

    // ─── Pending block state (from header state) ──────────────────────────
    pub pending_block_offset: Option<u64>,
    pub pending_wrote_position: u64,
    pub pending_record_count: u64,
    pub invalid_record_count: u64,

    /// Test-only counter of single-record payload compressions, used to assert
    /// that capacity growth reuses one prepared payload. Not compiled outside
    /// `cfg(test)`.
    #[cfg(test)]
    pub(crate) single_record_compressions: std::sync::atomic::AtomicUsize,
}

/// Owned, already-compressed payload for an exclusive single-record block.
struct PreparedSingleRecord {
    timestamp: i64,
    /// Logical record size: `12 + data.len()` before block alignment.
    rec_size: usize,
    /// Stored record span after 4-byte alignment.
    rec_span: usize,
    /// Compressed payload length, validated to fit `u32`.
    payload_len: u32,
    /// Compressed block payload.
    payload: Vec<u8>,
}

// ─── Construction ────────────────────────────────────────────────────────────

impl DataSegment {
    pub(crate) fn last_access_at(&self) -> Instant {
        self.access_clock.get()
    }

    pub(crate) fn touch_access(&self) {
        self.access_clock.touch();
    }

    #[cfg(test)]
    pub(crate) fn set_last_access_at_for_test(&self, at: Instant) {
        self.access_clock.set(at);
    }

    /// Create a new segment file at `path`, memory-mapped and ready for writing.
    ///
    /// The actual file on disk is truncated to `initial_size` to save disk space.
    /// The header always records `max_file_size` as the standard segment size.
    pub fn create(
        path: &Path,
        file_offset: u64,
        initial_size: u64,
        max_file_size: u64,
    ) -> Result<Self> {
        Self::create_with_compression(
            path,
            file_offset,
            initial_size,
            max_file_size,
            6,
            COMPRESS_TYPE_ZSTD,
        )
    }

    pub fn create_with_compression(
        path: &Path,
        file_offset: u64,
        initial_size: u64,
        max_file_size: u64,
        compress_level: u8,
        compress_type: u8,
    ) -> Result<Self> {
        Self::create_with_compression_at(
            path,
            file_offset,
            initial_size,
            max_file_size,
            compress_level,
            compress_type,
            Instant::now(),
        )
    }

    pub(crate) fn create_with_compression_at(
        path: &Path,
        file_offset: u64,
        initial_size: u64,
        max_file_size: u64,
        compress_level: u8,
        compress_type: u8,
        last_access_at: Instant,
    ) -> Result<Self> {
        validate_compress_type(compress_type)?;
        let file_offset = i64::try_from(file_offset)
            .map_err(|_| TmslError::InvalidData("data segment file_offset exceeds i64".into()))?;
        let metadata = DataFileMetadata::create_default(
            file_offset,
            max_file_size,
            compress_level,
            compress_type,
        );
        let header_size = metadata.header_size;
        if initial_size < header_size {
            return Err(TmslError::InvalidData(format!(
                "initial data segment size {} is smaller than header {}",
                initial_size, header_size
            )));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        file.set_len(initial_size)?;
        let mut mmap = unsafe { MmapMut::map_mut(&file)? };
        metadata.write_to(&mut mmap);
        metadata.sync(&mut mmap)?;

        Ok(Self {
            path: path.to_path_buf(),
            file_offset: file_offset as u64,
            file_size: initial_size,
            max_file_size,
            header_size,
            data_wrote_position: 0,
            record_count: 0,
            total_uncompressed_size: 0,
            min_timestamp: TIMESTAMP_MIN_SENTINEL,
            max_timestamp: TIMESTAMP_MAX_SENTINEL,
            created_at: metadata.created_at,
            compress_type,
            access_clock: ActivityClock::new(last_access_at),
            mmap: Some(mmap),
            lifecycle: SegmentLifecycle::OpenReady,
            is_flushed: true,
            queued_for_flush: false,
            dirty_sink: None,
            retired: false,
            pending_block_offset: None,
            pending_wrote_position: 0,
            pending_record_count: 0,
            invalid_record_count: 0,
            #[cfg(test)]
            single_record_compressions: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// Open an existing segment file, memory-map it, and recover state.
    ///
    /// `max_file_size` is passed in because it is a configuration parameter (segment_size)
    /// not stored in the file. The actual file size is read from disk metadata.
    ///
    /// If the file has a pending block (pending_block_offset != u64::MAX), it is
    /// restored as pending raw state. Reopen does not seal or compress it.
    pub fn open(path: &Path, file_offset: u64, max_file_size: u64) -> Result<Self> {
        Self::open_at(path, file_offset, max_file_size, Instant::now())
    }

    pub(crate) fn open_at(
        path: &Path,
        file_offset: u64,
        max_file_size: u64,
        last_access_at: Instant,
    ) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let actual_file_size = file.metadata()?.len();
        let mmap = unsafe { MmapMut::map_mut(&file)? };
        let metadata = DataFileMetadata::read_from(&mmap)?;
        let header_size = metadata.header_size;

        if metadata.magic != *b"TMSL" {
            return Err(TmslError::InvalidMagic);
        }
        if metadata.version > 1 {
            log::warn!(
                "Opening file with version {}, expected 1. Parsing known fields.",
                metadata.version
            );
        }

        #[cfg(test)]
        test_hooks::run_open_at_hook();

        let mut seg = Self {
            path: path.to_path_buf(),
            file_offset,
            file_size: actual_file_size,
            max_file_size,
            header_size,
            data_wrote_position: metadata.wrote_position.saturating_sub(header_size),
            record_count: metadata.record_count,
            total_uncompressed_size: metadata.total_uncompressed_size,
            min_timestamp: metadata.min_timestamp,
            max_timestamp: metadata.max_timestamp,
            created_at: metadata.created_at,
            compress_type: metadata.compress_type,
            access_clock: ActivityClock::new(last_access_at),
            mmap: Some(mmap),
            lifecycle: SegmentLifecycle::OpenReady,
            is_flushed: true,
            queued_for_flush: false,
            dirty_sink: None,
            retired: false,
            pending_block_offset: None,
            pending_wrote_position: 0,
            pending_record_count: 0,
            invalid_record_count: metadata.invalid_record_count,
            #[cfg(test)]
            single_record_compressions: std::sync::atomic::AtomicUsize::new(0),
        };

        // Pending recovery
        seg.restore_pending_from_metadata(&metadata)?;

        Ok(seg)
    }

    fn restore_pending_from_metadata(&mut self, metadata: &DataFileMetadata) -> Result<()> {
        if metadata.pending_block_offset == PENDING_NONE {
            self.clear_pending();
            return Ok(());
        }

        let pending_end = self
            .header_size
            .checked_add(metadata.pending_block_offset)
            .and_then(|v| v.checked_add(crate::block::BLOCK_HEADER_SIZE))
            .and_then(|v| v.checked_add(metadata.pending_wrote_position))
            .ok_or_else(|| TmslError::InvalidData("pending block position overflow".into()))?;
        if pending_end > self.file_size {
            return Err(TmslError::InvalidData(
                "pending block extends beyond segment file size".into(),
            ));
        }

        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("segment closed during pending restore".into()))?;
        let hdr_pos = (self.header_size + metadata.pending_block_offset) as usize;
        let header = BlockHeader::read_from(mmap, hdr_pos);
        if header.flags != 0 {
            return Err(TmslError::InvalidData(format!(
                "pending block has non-raw flags: {:#x}",
                header.flags
            )));
        }
        if header.payload_size as u64 != metadata.pending_wrote_position {
            return Err(TmslError::InvalidData(
                "pending block payload_size does not match pending_wrote_position".into(),
            ));
        }
        if header.record_count as u64 != metadata.pending_record_count {
            return Err(TmslError::InvalidData(
                "pending block record_count does not match header state".into(),
            ));
        }

        self.pending_block_offset = Some(metadata.pending_block_offset);
        self.pending_wrote_position = metadata.pending_wrote_position;
        self.pending_record_count = metadata.pending_record_count;
        Ok(())
    }
}

// ─── Lifecycle ───────────────────────────────────────────────────────────────

impl DataSegment {
    /// Ensure the segment is memory-mapped. If closed, re-open it.
    ///
    /// This is used for lazy-open after idle-close. Pending blocks are restored
    /// as pending raw state.
    pub fn ensure_open(&mut self, compress_level: u8) -> Result<()> {
        if self.mmap.is_some() {
            return Ok(());
        }
        self.ensure_open_at(compress_level, Instant::now())
    }

    pub(crate) fn mark_retired(&mut self) {
        self.retired = true;
    }

    pub(crate) fn ensure_open_at(
        &mut self,
        _compress_level: u8,
        last_access_at: Instant,
    ) -> Result<()> {
        if self.mmap.is_some() {
            return Ok(());
        }
        if self.retired {
            return Err(TmslError::MmapError(
                "data segment handle is retired and cannot be reopened".into(),
            ));
        }

        let file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        let actual_file_size = file.metadata()?.len();
        let mmap = unsafe { MmapMut::map_mut(&file)? };
        let metadata = DataFileMetadata::read_from(&mmap)?;

        self.file_size = actual_file_size;
        self.header_size = metadata.header_size;
        self.data_wrote_position = metadata.wrote_position.saturating_sub(self.header_size);
        self.record_count = metadata.record_count;
        self.total_uncompressed_size = metadata.total_uncompressed_size;
        self.min_timestamp = metadata.min_timestamp;
        self.max_timestamp = metadata.max_timestamp;
        self.invalid_record_count = metadata.invalid_record_count;
        self.compress_type = metadata.compress_type;

        self.mmap = Some(mmap);
        self.lifecycle = SegmentLifecycle::OpenReady;
        self.is_flushed = true;
        self.queued_for_flush = false;

        self.restore_pending_from_metadata(&metadata)?;
        self.access_clock.set(last_access_at);

        Ok(())
    }

    /// Idle-close: sync to disk and unmap. Pending blocks remain pending.
    pub fn idle_close(&mut self, _compress_level: u8) -> Result<()> {
        #[cfg(test)]
        if test_hooks::take_idle_close_failure() {
            return Err(TmslError::Io(std::io::Error::other(
                "injected idle close flush failure",
            )));
        }
        if let Some(ref mut m) = self.mmap {
            m.flush()?;
        }
        self.mmap = None;
        self.lifecycle = SegmentLifecycle::Closed;
        self.is_flushed = true;
        self.queued_for_flush = false;
        Ok(())
    }

    /// Permanently close this handle after a dataset-level permanent close.
    ///
    /// Unlike `idle_close`, the handle stays retired even if the final flush
    /// fails, and cleanup is safe when no mapping is present (for example,
    /// read-only data or a retried close). Idle-close keeps its own retryable
    /// path and is not changed by this entry.
    #[allow(dead_code)]
    pub(crate) fn permanent_close(&mut self) -> Result<()> {
        self.retired = true;
        let flush_result = match self.mmap.as_mut() {
            Some(mmap) => mmap.flush().map_err(TmslError::from),
            None => Ok(()),
        };
        self.mmap = None;
        self.lifecycle = SegmentLifecycle::Closed;
        self.is_flushed = true;
        self.queued_for_flush = false;
        flush_result
    }

    /// Sync only (flush loop). Does NOT seal or compress pending blocks.
    pub fn sync(&mut self) -> Result<()> {
        if let Some(ref mut m) = self.mmap {
            m.flush()?;
        }
        self.is_flushed = true;
        self.queued_for_flush = false;
        Ok(())
    }

    pub(crate) fn set_dirty_sink(&mut self, dirty_sink: Option<SegmentDirtySink>) {
        self.dirty_sink = dirty_sink;
        self.enqueue_dirty_if_needed();
    }

    fn mark_dirty(&mut self) {
        self.is_flushed = false;
        self.enqueue_dirty_if_needed();
    }

    fn enqueue_dirty_if_needed(&mut self) {
        if self.is_flushed || self.queued_for_flush {
            return;
        }
        let Some(sink) = self.dirty_sink.as_ref() else {
            return;
        };
        sink.enqueue(SegmentFlushTarget::Data {
            file_offset: self.file_offset,
        });
        self.queued_for_flush = true;
    }

    /// Expand the segment file by 2x (up to max_file_size).
    ///
    /// Unmaps the file, resizes, remaps, and updates `self.file_size`.
    /// The header file_size is NOT updated (always records max_file_size).
    ///
    /// Returns `Ok(())` on success, or `Err` when already at max_file_size.
    pub fn expand(&mut self) -> Result<()> {
        let target = (self.file_size.saturating_mul(2)).min(self.max_file_size);
        if target == self.file_size {
            return Err(TmslError::InvalidData(format!(
                "segment already at max_file_size ({})",
                self.max_file_size
            )));
        }

        // Unmap
        let file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        self.mmap = None;

        // Resize
        file.set_len(target)?;

        // Remap
        let new_mmap = unsafe { MmapMut::map_mut(&file)? };
        self.mmap = Some(new_mmap);
        self.file_size = target;
        self.mark_dirty();

        Ok(())
    }

    fn ensure_data_capacity(&mut self, required_wrote_position: u64) -> Result<()> {
        loop {
            if self.file_size.saturating_sub(self.header_size) >= required_wrote_position {
                return Ok(());
            }
            if self.file_size >= self.max_file_size {
                return Err(TmslError::SegmentFull);
            }
            let before = self.file_size;
            self.expand()?;
            if self.file_size <= before {
                return Err(TmslError::SegmentFull);
            }
        }
    }
}

impl Drop for DataSegment {
    fn drop(&mut self) {
        if let Some(ref mut m) = self.mmap {
            if let Err(e) = m.flush() {
                log::error!("[DataSegment drop] mmap flush failed: {}", e);
            }
        }
    }
}

// ─── Write Operations ────────────────────────────────────────────────────────

/// The size overhead of a single record in a block:
/// `data_len` (4 bytes) + `timestamp` (8 bytes) = 12 bytes.
pub(crate) const RECORD_HEADER_SIZE: usize = 12;
pub(crate) const RECORD_OVERHEAD: u64 = RECORD_HEADER_SIZE as u64;
pub(crate) const MAX_RECORD_DATA_SIZE: usize = 4 * 1024 * 1024;
const MAX_SINGLE_RECORD_UNCOMPRESSED: usize =
    (MAX_RECORD_DATA_SIZE + RECORD_HEADER_SIZE + crate::block::RECORD_OFFSET_UNIT_BYTES - 1)
        & !(crate::block::RECORD_OFFSET_UNIT_BYTES - 1);

fn checked_record_size(data_len: usize) -> Result<usize> {
    if data_len > MAX_RECORD_DATA_SIZE {
        return Err(TmslError::InvalidData(
            "record data_len exceeds 4MiB limit".into(),
        ));
    }
    let record_size = RECORD_HEADER_SIZE
        .checked_add(data_len)
        .ok_or_else(|| TmslError::InvalidData("record size overflow".into()))?;
    if record_size > u32::MAX as usize {
        return Err(TmslError::InvalidData(
            "record payload exceeds u32 block payload limit".into(),
        ));
    }
    Ok(record_size)
}

/// On-disk stored span of a record: 4-byte-aligned `12 + data_len` bytes.
/// Trailing padding bytes must be zero.
fn record_stored_span(data_len: usize) -> Result<usize> {
    let logical = checked_record_size(data_len)?;
    let unit = crate::block::RECORD_OFFSET_UNIT_BYTES;
    logical
        .checked_add(unit - 1)
        .map(|v| v & !(unit - 1))
        .ok_or_else(|| TmslError::InvalidData("record span overflow".into()))
}

/// Decode an index-entry `in_block_offset` (4-byte units) to a byte offset
/// relative to the block payload start.
fn in_block_units_to_bytes(in_block_offset: u16) -> usize {
    (in_block_offset as usize)
        .checked_mul(crate::block::RECORD_OFFSET_UNIT_BYTES)
        .expect("u16 * 4 cannot overflow usize")
}

/// Encode a byte offset within a pending block payload into index-entry
/// `in_block_offset` units. Byte offset must be a 4-byte multiple.
fn in_block_bytes_to_units(byte_offset: u64) -> Result<u16> {
    let unit = crate::block::RECORD_OFFSET_UNIT_BYTES as u64;
    if !byte_offset.is_multiple_of(unit) {
        return Err(TmslError::InvalidData(format!(
            "pending record byte offset {} is not {}-byte aligned",
            byte_offset, unit
        )));
    }
    u16::try_from(byte_offset / unit)
        .map_err(|_| TmslError::InvalidData("pending record offset exceeds u16 units".into()))
}

impl DataSegment {
    /// Append a record to this segment.
    ///
    /// Returns `(block_relative_offset, in_block_offset)` where:
    /// - `block_relative_offset` is the block's offset relative to the data area start
    /// - `in_block_offset` is the record's position within the block payload,
    ///   in 4-byte units (matches the index-entry on-disk format)
    ///
    /// If the segment file does not have enough space, returns `Err(TmslError::SegmentFull)`.
    /// The caller (DataSegmentSet) should call `expand()` and retry, or seal+create new segment.
    pub fn append_record(
        &mut self,
        timestamp: i64,
        data: &[u8],
        compress_level: u8,
    ) -> Result<(u64, u16)> {
        let record_size = record_stored_span(data.len())?;
        self.append_record_with_span(timestamp, data, compress_level, record_size)
    }

    /// Append with an already validated stored span so expanding callers can
    /// classify once and avoid a second `record_stored_span` pass.
    fn append_record_with_span(
        &mut self,
        timestamp: i64,
        data: &[u8],
        compress_level: u8,
        record_size: usize,
    ) -> Result<(u64, u16)> {
        let total_needed = crate::block::BLOCK_HEADER_SIZE + record_size as u64;

        // Case 1: single record exceeds the fixed block payload limit.
        if record_size > crate::block::BLOCK_MAX_SIZE as usize {
            // Seal any existing pending first
            if self.pending_block_offset.is_some() {
                self.seal_pending_block(compress_level)?;
                self.clear_pending();
            }
            return self.create_single_record_block(timestamp, data, compress_level);
        }

        // Case 2: There is a pending block
        if let Some(_pending_off) = self.pending_block_offset {
            let new_total = self.pending_wrote_position + record_size as u64;

            if new_total > crate::block::BLOCK_MAX_SIZE as u64 {
                // Pending block is full → seal + compress
                self.seal_pending_block(compress_level)?;
                self.clear_pending();
                if self.file_size.saturating_sub(self.header_size)
                    < self.data_wrote_position + total_needed
                {
                    return Err(TmslError::SegmentFull);
                }
                return self.create_pending_and_append(timestamp, data, record_size);
            }

            if self.file_size.saturating_sub(self.header_size)
                < self.data_wrote_position + record_size as u64
            {
                return Err(TmslError::SegmentFull);
            }

            // Append to pending (raw, no compression). Position is reported in
            // 4-byte units to match the index-entry on-disk semantics.
            let in_block_offset = in_block_bytes_to_units(self.pending_wrote_position)?;
            self.write_raw_record_to_pending(timestamp, data, record_size)?;
            return Ok((self.pending_block_offset.unwrap(), in_block_offset));
        }

        // Case 3: No pending block → create new one
        if self.file_size.saturating_sub(self.header_size) < self.data_wrote_position + total_needed
        {
            return Err(TmslError::SegmentFull);
        }
        self.create_pending_and_append(timestamp, data, record_size)
    }

    /// Append a record, expanding the segment file as needed before retrying.
    ///
    /// Expands repeatedly until the record fits or `max_file_size` is reached.
    /// Non-capacity errors (I/O, remap) are propagated unchanged.
    pub(crate) fn append_record_expanding(
        &mut self,
        timestamp: i64,
        data: &[u8],
        compress_level: u8,
    ) -> Result<(u64, u16)> {
        // Classify once so an oversized record can seal, prepare (compress) and
        // then grow to capacity without re-encoding on every doubling.
        let record_size = record_stored_span(data.len())?;
        if record_size > crate::block::BLOCK_MAX_SIZE as usize {
            // Seal any existing pending block before preparing the record.
            // `seal_pending_block` already grows via `ensure_data_capacity`, so
            // a `SegmentFull` here means growth cannot make progress.
            if self.pending_block_offset.is_some() {
                self.seal_pending_block(compress_level)?;
                self.clear_pending();
            }
            let prepared = self.prepare_single_record(timestamp, data, compress_level)?;
            let required = self.data_wrote_position
                + crate::block::BLOCK_HEADER_SIZE
                + prepared.payload_len as u64;
            self.ensure_data_capacity(required)?;
            return self.write_prepared_single_record_block(prepared);
        }

        loop {
            match self.append_record_with_span(timestamp, data, compress_level, record_size) {
                Ok(result) => return Ok(result),
                Err(TmslError::SegmentFull) => {
                    if self.file_size >= self.max_file_size {
                        return Err(TmslError::SegmentFull);
                    }
                    let before = self.file_size;
                    self.expand()?;
                    if self.file_size <= before {
                        return Err(TmslError::SegmentFull);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Write a raw record into the current pending block.
    fn write_raw_record_to_pending(
        &mut self,
        timestamp: i64,
        data: &[u8],
        record_size: usize,
    ) -> Result<()> {
        let base = (self.header_size
            + self.pending_block_offset.unwrap()
            + crate::block::BLOCK_HEADER_SIZE
            + self.pending_wrote_position) as usize;

        let mmap = self.mmap.as_mut().unwrap();
        let data_len = u32::try_from(data.len())
            .map_err(|_| TmslError::InvalidData("record data_len exceeds u32".into()))?;
        let record_size = record_size as u64;
        let logical_size = RECORD_OVERHEAD + data.len() as u64;
        let new_pending_wrote_position = self.pending_wrote_position + record_size;
        let new_pending_record_count = self.pending_record_count + 1;

        // [data_len: u32][timestamp: i64][data][zero padding to 4-byte alignment]
        mmap[base..base + 4].copy_from_slice(&data_len.to_le_bytes());
        mmap[base + 4..base + 12].copy_from_slice(&timestamp.to_le_bytes());
        mmap[base + 12..base + 12 + data.len()].copy_from_slice(data);
        for b in &mut mmap[base + 12 + data.len()..base + record_size as usize] {
            *b = 0;
        }

        // Pending raw blocks keep uncompressed_size == payload_size (padding
        // included); the append-tail validation path relies on this invariant.
        let hdr = (self.header_size + self.pending_block_offset.unwrap()) as usize;
        let new_size = u32::try_from(new_pending_wrote_position)
            .map_err(|_| TmslError::InvalidData("pending payload exceeds u32".into()))?;
        mmap[hdr..hdr + 4].copy_from_slice(&new_size.to_le_bytes());
        mmap[hdr + 6..hdr + 8].copy_from_slice(&(new_pending_record_count as u16).to_le_bytes());
        mmap[hdr + 8..hdr + 12].copy_from_slice(&new_size.to_le_bytes());

        self.pending_wrote_position = new_pending_wrote_position;
        self.pending_record_count = new_pending_record_count;
        self.data_wrote_position += record_size;
        self.record_count += 1;
        self.total_uncompressed_size += logical_size;

        // Update timestamp range
        if timestamp < self.min_timestamp {
            self.min_timestamp = timestamp;
        }
        if timestamp > self.max_timestamp {
            self.max_timestamp = timestamp;
        }

        // Update file header wrote_position and pending state
        self.update_file_header_for_pending(self.pending_block_offset.unwrap())?;

        Ok(())
    }

    /// Create a new pending block and write the first record.
    fn create_pending_and_append(
        &mut self,
        timestamp: i64,
        data: &[u8],
        record_size: usize,
    ) -> Result<(u64, u16)> {
        let block_pos = self.header_size + self.data_wrote_position;
        let rec_size = record_size as u64;
        let logical_size = RECORD_OVERHEAD + data.len() as u64;

        // Write BlockHeader (flags=0, not sealed)
        let hdr = BlockHeader::new(rec_size as u32, 0, 1, rec_size as u32);
        let hdr_start = block_pos as usize;
        let mmap = self
            .mmap
            .as_mut()
            .ok_or_else(|| TmslError::MmapError("segment closed during write".into()))?;
        hdr.write_to(mmap, hdr_start);

        // Write record payload with zero padding to the 4-byte aligned span
        let data_pos = hdr_start + crate::block::BLOCK_HEADER_SIZE as usize;
        let data_len = u32::try_from(data.len())
            .map_err(|_| TmslError::InvalidData("record data_len exceeds u32".into()))?;
        mmap[data_pos..data_pos + 4].copy_from_slice(&data_len.to_le_bytes());
        mmap[data_pos + 4..data_pos + 12].copy_from_slice(&timestamp.to_le_bytes());
        mmap[data_pos + 12..data_pos + 12 + data.len()].copy_from_slice(data);
        for b in &mut mmap[data_pos + 12 + data.len()..data_pos + rec_size as usize] {
            *b = 0;
        }

        self.pending_block_offset = Some(block_pos - self.header_size);
        self.pending_wrote_position = rec_size;
        self.pending_record_count = 1;
        self.data_wrote_position += crate::block::BLOCK_HEADER_SIZE + rec_size;
        self.record_count += 1;
        self.total_uncompressed_size += logical_size;

        // Update timestamp range
        if timestamp < self.min_timestamp {
            self.min_timestamp = timestamp;
        }
        if timestamp > self.max_timestamp {
            self.max_timestamp = timestamp;
        }

        // Write pending info to file header
        self.update_file_header_for_pending(block_pos - self.header_size)?;

        Ok((block_pos - self.header_size, 0))
    }

    /// Seal the pending block: compress and write back.
    pub(crate) fn seal_pending_block(&mut self, compress_level: u8) -> Result<()> {
        let block_rel_offset = self.pending_block_offset.unwrap();
        let hdr_pos = (self.header_size + block_rel_offset) as usize;
        let payload_start = hdr_pos + crate::block::BLOCK_HEADER_SIZE as usize;
        let payload_len = self.pending_wrote_position as usize;

        // Compress straight from the mmap. The borrow must end before
        // `ensure_data_capacity`, which may unmap and remap the file.
        let compressed = {
            let mmap = self.mmap.as_ref().unwrap();
            compress(
                &mmap[payload_start..payload_start + payload_len],
                compress_level,
                self.compress_type,
            )?
        };
        let compressed_len = u32::try_from(compressed.len())
            .map_err(|_| TmslError::InvalidData("compressed block exceeds u32".into()))?;
        let new_wrote_position =
            block_rel_offset + crate::block::BLOCK_HEADER_SIZE + compressed.len() as u64;
        self.ensure_data_capacity(new_wrote_position)?;

        let header = BlockHeader::new(
            compressed_len,
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED,
            self.pending_record_count as u16,
            self.pending_wrote_position as u32,
        );
        {
            let mmap = self.mmap.as_mut().unwrap();
            header.write_to(mmap, hdr_pos);
            mmap[payload_start..payload_start + compressed.len()].copy_from_slice(&compressed);
            clear_pending_from_mmap(mmap)?;
        }
        self.data_wrote_position = new_wrote_position;
        self.update_file_wrote_position()?;

        Ok(())
    }

    /// Create an exclusive block for a single record.
    ///
    /// Used for records larger than an aggregated block. This path does not
    /// expand the segment; callers that may grow use `append_record_expanding`.
    pub(crate) fn create_single_record_block(
        &mut self,
        timestamp: i64,
        data: &[u8],
        compress_level: u8,
    ) -> Result<(u64, u16)> {
        let prepared = self.prepare_single_record(timestamp, data, compress_level)?;
        self.write_prepared_single_record_block(prepared)
    }

    /// Owned, already-compressed single-record payload that can be written after
    /// the segment has grown to fit it. Keeping the encoding here avoids
    /// re-serializing and re-compressing when capacity has to double repeatedly.
    fn prepare_single_record(
        &self,
        timestamp: i64,
        data: &[u8],
        compress_level: u8,
    ) -> Result<PreparedSingleRecord> {
        let rec_size = checked_record_size(data.len())?;
        let rec_span = record_stored_span(data.len())?;

        let data_len = u32::try_from(data.len())
            .map_err(|_| TmslError::InvalidData("record data_len exceeds u32".into()))?;
        let padding_len = rec_span - rec_size;

        // Record payload: [data_len:4][ts:8][data][zero padding]
        let payload = if self.compress_type == COMPRESS_TYPE_ZSTD {
            let mut header = [0u8; RECORD_HEADER_SIZE];
            header[..4].copy_from_slice(&data_len.to_le_bytes());
            header[4..].copy_from_slice(&timestamp.to_le_bytes());
            const ZERO_PADDING: [u8; 3] = [0; 3];
            zstd_compress_parts(
                &[&header, data, &ZERO_PADDING[..padding_len]],
                compress_level,
            )?
        } else {
            validate_compress_type(self.compress_type)?;
            // Deflate keeps a contiguous input.
            let mut raw = Vec::with_capacity(rec_span);
            raw.extend_from_slice(&data_len.to_le_bytes());
            raw.extend_from_slice(&timestamp.to_le_bytes());
            raw.extend_from_slice(data);
            raw.resize(rec_span, 0);
            compress(&raw, compress_level, self.compress_type)?
        };
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| TmslError::InvalidData("compressed block exceeds u32".into()))?;
        #[cfg(test)]
        self.single_record_compressions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        Ok(PreparedSingleRecord {
            timestamp,
            rec_size,
            rec_span,
            payload_len,
            payload,
        })
    }

    /// Write a prepared single-record block at the current tail. Returns
    /// `SegmentFull` when the segment cannot hold it without expanding.
    fn write_prepared_single_record_block(
        &mut self,
        prepared: PreparedSingleRecord,
    ) -> Result<(u64, u16)> {
        let block_pos = self.header_size + self.data_wrote_position;
        let payload_len = prepared.payload_len;
        let total_needed = crate::block::BLOCK_HEADER_SIZE + payload_len as u64;
        if self.file_size.saturating_sub(self.header_size) < self.data_wrote_position + total_needed
        {
            return Err(TmslError::SegmentFull);
        }

        let hdr_pos = block_pos as usize;
        let mmap = self.mmap.as_mut().unwrap();
        let header = BlockHeader::new(
            payload_len,
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD,
            1,
            prepared.rec_span as u32,
        );
        header.write_to(mmap, hdr_pos);

        let data_pos = hdr_pos + crate::block::BLOCK_HEADER_SIZE as usize;
        mmap[data_pos..data_pos + prepared.payload.len()].copy_from_slice(&prepared.payload);

        self.data_wrote_position += crate::block::BLOCK_HEADER_SIZE + payload_len as u64;
        self.record_count += 1;
        self.total_uncompressed_size += prepared.rec_size as u64;

        // Update timestamp range
        if prepared.timestamp < self.min_timestamp {
            self.min_timestamp = prepared.timestamp;
        }
        if prepared.timestamp > self.max_timestamp {
            self.max_timestamp = prepared.timestamp;
        }

        self.update_file_wrote_position()?;

        Ok((block_pos - self.header_size, 0))
    }

    /// Validate a pending tail record for in-place growth.
    ///
    /// Returns `(block_abs_start, header, record_pos, old_data_len, old_span)`
    /// so callers can reuse the already-validated physical span.
    fn validate_mutable_tail_record(
        &self,
        block_rel_offset: u64,
        in_block_offset: u16,
    ) -> Result<(usize, BlockHeader, usize, usize, usize)> {
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("segment mmap not open".into()))?;
        let block_abs_start = (self.header_size + block_rel_offset) as usize;
        if block_abs_start + crate::block::BLOCK_HEADER_SIZE as usize > mmap.len() {
            return Err(TmslError::InvalidData("block header out of bounds".into()));
        }
        let hdr = BlockHeader::read_from(mmap, block_abs_start);
        let block_abs_end =
            block_abs_start + crate::block::BLOCK_HEADER_SIZE as usize + hdr.payload_size as usize;
        let seg_wrote_end = (self.header_size + self.data_wrote_position) as usize;
        if block_abs_end != seg_wrote_end {
            return Err(TmslError::InvalidData(
                "append: target block is not the last in segment".into(),
            ));
        }
        if self.pending_block_offset != Some(block_rel_offset) {
            return Err(TmslError::InvalidData(
                "append: target block is not pending".into(),
            ));
        }
        if hdr.is_sealed() || hdr.is_compressed() {
            return Err(TmslError::InvalidData(
                "append: target block is sealed or compressed".into(),
            ));
        }
        if hdr.payload_size != hdr.uncompressed_size {
            return Err(TmslError::InvalidData(
                "append: pending raw payload_size != uncompressed_size".into(),
            ));
        }

        let record_pos = block_abs_start
            + crate::block::BLOCK_HEADER_SIZE as usize
            + in_block_units_to_bytes(in_block_offset);
        if record_pos + RECORD_HEADER_SIZE > mmap.len() {
            return Err(TmslError::InvalidData("cannot read record header".into()));
        }
        let old_data_len = u32::from_le_bytes(
            mmap[record_pos..record_pos + 4]
                .try_into()
                .map_err(|_| TmslError::InvalidData("cannot read data_len".into()))?,
        ) as usize;
        let old_span = record_stored_span(old_data_len)?;
        let record_end_in_payload = in_block_units_to_bytes(in_block_offset) + old_span;
        if record_end_in_payload != hdr.payload_size as usize {
            return Err(TmslError::InvalidData(
                "append: target record is not the last in block".into(),
            ));
        }
        Ok((block_abs_start, hdr, record_pos, old_data_len, old_span))
    }

    pub(crate) fn append_to_last_record(
        &mut self,
        block_rel_offset: u64,
        in_block_offset: u16,
        append_data: &[u8],
    ) -> Result<u32> {
        let (block_abs_start, hdr, record_pos, old_data_len, old_span) =
            self.validate_mutable_tail_record(block_rel_offset, in_block_offset)?;
        let final_data_len = old_data_len
            .checked_add(append_data.len())
            .ok_or_else(|| TmslError::InvalidData("append data_len overflow".into()))?;
        let final_span = record_stored_span(final_data_len)?;
        if final_span > crate::block::BLOCK_MAX_SIZE as usize {
            return Err(TmslError::InvalidData(
                "append: final record exceeds pending block capacity".into(),
            ));
        }
        // Physical growth is the span difference: appended bytes may be partly
        // absorbed by the old record's zero padding.
        let delta_bytes = final_span - old_span;
        let required = self
            .header_size
            .checked_add(self.data_wrote_position)
            .and_then(|v| v.checked_add(delta_bytes as u64))
            .ok_or_else(|| TmslError::InvalidData("append wrote_position overflow".into()))?;
        if required > self.file_size {
            return Err(TmslError::SegmentFull);
        }

        let new_payload_size = hdr
            .payload_size
            .checked_add(delta_bytes as u32)
            .ok_or_else(|| TmslError::InvalidData("append block payload overflow".into()))?;
        // Pending targets are always normal aggregated blocks, so the whole
        // block payload must stay within BLOCK_MAX_SIZE, not just the final
        // record span. Checked before any mmap mutation to preserve state.
        if new_payload_size > crate::block::BLOCK_MAX_SIZE {
            return Err(TmslError::InvalidData(
                "append: aggregated block payload exceeds pending block capacity".into(),
            ));
        }
        let new_uncompressed_size = hdr
            .uncompressed_size
            .checked_add(delta_bytes as u32)
            .ok_or_else(|| TmslError::InvalidData("append block uncompressed overflow".into()))?;
        let new_data_len = u32::try_from(final_data_len)
            .map_err(|_| TmslError::InvalidData("record data_len exceeds u32".into()))?;

        {
            let mmap = self
                .mmap
                .as_mut()
                .ok_or_else(|| TmslError::MmapError("segment mmap not open".into()))?;

            mmap[record_pos..record_pos + 4].copy_from_slice(&new_data_len.to_le_bytes());
            let append_pos = record_pos + RECORD_HEADER_SIZE + old_data_len;
            mmap[append_pos..append_pos + append_data.len()].copy_from_slice(append_data);
            let pad_start = record_pos + RECORD_HEADER_SIZE + final_data_len;
            for b in &mut mmap[pad_start..record_pos + final_span] {
                *b = 0;
            }
            let new_hdr = BlockHeader::new(
                new_payload_size,
                hdr.flags,
                hdr.record_count,
                new_uncompressed_size,
            );
            new_hdr.write_to(mmap, block_abs_start);
        }

        self.data_wrote_position += delta_bytes as u64;
        self.total_uncompressed_size += append_data.len() as u64;
        self.pending_wrote_position += delta_bytes as u64;
        self.update_file_header_for_pending(block_rel_offset)?;
        u32::try_from(old_data_len)
            .map_err(|_| TmslError::InvalidData("old data_len exceeds u32".into()))
    }

    /// Overwrite the data bytes of the last record in the last pending raw block.
    ///
    /// Used for correction writes: modifies the existing record in place without
    /// creating a new record or index entry. Supports changing data length.
    ///
    /// Returns `Err` if:
    /// - the target block is not the last block in this segment
    /// - the target block is not pending raw (flags must be 0)
    /// - the target record is not the last record in the block
    pub fn overwrite_in_last_block(
        &mut self,
        block_rel_offset: u64,
        in_block_offset: u16,
        new_data: &[u8],
    ) -> Result<()> {
        let mmap = self
            .mmap
            .as_mut()
            .ok_or_else(|| TmslError::MmapError("segment mmap not open".into()))?;

        let block_abs_start = (self.header_size + block_rel_offset) as usize;

        // Read block header (16 bytes starting at block_abs_start)
        let hdr = BlockHeader::read_from(mmap, block_abs_start);

        // 1. Verify the target block is the last in this segment
        let block_abs_end =
            block_abs_start + crate::block::BLOCK_HEADER_SIZE as usize + hdr.payload_size as usize;
        let seg_wrote_end = (self.header_size + self.data_wrote_position) as usize;
        if block_abs_end != seg_wrote_end {
            return Err(TmslError::InvalidData(
                "correction write: target block is not the last in segment".into(),
            ));
        }

        // 2. Correction writes only target the current pending raw block.
        if self.pending_block_offset != Some(block_rel_offset) {
            return Err(TmslError::InvalidData(
                "correction write: target block is not pending".into(),
            ));
        }
        if hdr.is_sealed() || hdr.is_compressed() {
            return Err(TmslError::InvalidData(
                "correction write: target block is sealed or compressed, not supported".into(),
            ));
        }

        // 3. Read old record and verify it is the last record in the block
        let in_block_bytes = in_block_units_to_bytes(in_block_offset);
        let record_pos =
            block_abs_start + crate::block::BLOCK_HEADER_SIZE as usize + in_block_bytes;
        if record_pos + RECORD_HEADER_SIZE > mmap.len() {
            return Err(TmslError::InvalidData("cannot read record header".into()));
        }
        let old_data_len = u32::from_le_bytes(
            mmap[record_pos..record_pos + 4]
                .try_into()
                .map_err(|_| TmslError::InvalidData("cannot read data_len".into()))?,
        ) as usize;

        let old_record_bytes = record_stored_span(old_data_len)?;
        let record_end_in_payload = in_block_bytes + old_record_bytes;
        if record_end_in_payload != hdr.payload_size as usize {
            return Err(TmslError::InvalidData(
                "correction write: target record is not the last in block".into(),
            ));
        }

        // 4. Compute delta over physical stored spans (padding included)
        let new_record_bytes = record_stored_span(new_data.len())?;
        let delta = new_record_bytes as i64 - old_record_bytes as i64;
        let new_payload_size_i64 = hdr.payload_size as i64 + delta;
        let new_uncomp_size_i64 = hdr.uncompressed_size as i64 + delta;
        if new_payload_size_i64 < 0 || new_uncomp_size_i64 < 0 {
            return Err(TmslError::InvalidData(
                "correction write: negative block size".into(),
            ));
        }
        if new_payload_size_i64 > u32::MAX as i64 || new_uncomp_size_i64 > u32::MAX as i64 {
            return Err(TmslError::InvalidData(
                "correction write: block size exceeds u32".into(),
            ));
        }
        let new_payload_size = new_payload_size_i64 as u32;
        let new_uncomp_size = new_uncomp_size_i64 as u32;
        if new_payload_size > crate::block::BLOCK_MAX_SIZE && !hdr.is_single_record() {
            return Err(TmslError::InvalidData(
                "correction write: oversized record requires exclusive block".into(),
            ));
        }
        if delta > 0 {
            let required = self.header_size + self.data_wrote_position + delta as u64;
            if required > self.file_size {
                return Err(TmslError::SegmentFull);
            }
        }

        // 5. Write new data_len (u32) and data bytes at the record position
        mmap[record_pos..record_pos + 4].copy_from_slice(
            &u32::try_from(new_data.len())
                .map_err(|_| TmslError::InvalidData("record data_len exceeds u32".into()))?
                .to_le_bytes(),
        );
        // timestamp at record_pos+4..record_pos+12 is preserved
        mmap[record_pos + 12..record_pos + 12 + new_data.len()].copy_from_slice(new_data);
        let pad_start = record_pos + RECORD_HEADER_SIZE + new_data.len();
        for b in &mut mmap[pad_start..record_pos + new_record_bytes] {
            *b = 0;
        }

        // 6. Update block header: payload_size + uncompressed_size
        let new_hdr = BlockHeader::new(
            new_payload_size,
            hdr.flags,
            hdr.record_count,
            new_uncomp_size,
        );
        new_hdr.write_to(mmap, block_abs_start);

        // 7. Update segment-level counters: positions track the physical span
        // delta, total_uncompressed_size tracks the logical data delta.
        if delta >= 0 {
            self.data_wrote_position += delta as u64;
        } else {
            self.data_wrote_position = self.data_wrote_position.saturating_sub((-delta) as u64);
        }
        let logical_delta = new_data.len() as i64 - old_data_len as i64;
        if logical_delta >= 0 {
            self.total_uncompressed_size += logical_delta as u64;
        } else {
            self.total_uncompressed_size = self
                .total_uncompressed_size
                .saturating_sub((-logical_delta) as u64);
        }

        // 8. Step 2 already guaranteed this is the pending block.
        if delta >= 0 {
            self.pending_wrote_position += delta as u64;
        } else {
            self.pending_wrote_position =
                self.pending_wrote_position.saturating_sub((-delta) as u64);
        }
        self.update_file_header_for_pending(block_rel_offset)?;

        Ok(())
    }

    /// Clear the pending block state.
    pub(crate) fn clear_pending(&mut self) {
        self.pending_block_offset = None;
        self.pending_wrote_position = 0;
        self.pending_record_count = 0;
    }

    /// Increment the invalid_record_count in memory and persist to file header state.
    /// Used when out-of-order writes or deletes orphan a record in this segment.
    pub fn increment_invalid_record_count(&mut self) -> Result<()> {
        self.invalid_record_count += 1;
        if let Some(ref mut mmap) = self.mmap {
            write_data_invalid_record_count_to_mmap(mmap, self.invalid_record_count)?;
        }
        self.mark_dirty();
        Ok(())
    }

    // ─── File header helpers ──────────────────────────────────────────────

    fn update_file_wrote_position(&mut self) -> Result<()> {
        let mmap = self.mmap.as_mut().unwrap();
        let abs_pos = self.header_size + self.data_wrote_position;
        write_data_core_state_to_mmap(
            mmap,
            self.min_timestamp,
            self.max_timestamp,
            abs_pos,
            self.record_count,
            self.total_uncompressed_size,
        )?;
        self.mark_dirty();
        Ok(())
    }

    fn update_file_header_for_pending(&mut self, block_rel_offset: u64) -> Result<()> {
        let mmap = self.mmap.as_mut().unwrap();
        let abs_pos = self.header_size + self.data_wrote_position;
        // Single layout validation covers both pending and core fields; pending
        // bytes are still written before core bytes, and dirty is marked once
        // after the whole write succeeds.
        write_data_pending_and_core_state_to_mmap(
            mmap,
            block_rel_offset,
            self.pending_wrote_position,
            self.pending_record_count,
            self.min_timestamp,
            self.max_timestamp,
            abs_pos,
            self.record_count,
            self.total_uncompressed_size,
        )?;
        self.mark_dirty();
        Ok(())
    }
}

// ─── Read Operations ─────────────────────────────────────────────────────────

/// Index entry used to locate a record.
/// Carries the in-memory index fields needed for data reads.
#[derive(Clone, Copy)]
pub struct ReadIndexEntry {
    pub timestamp: i64,
    pub block_offset: u64,    // relative to the data area start
    pub in_block_offset: u16, // 4-byte units relative to block payload start
}

fn is_sealed_compressed_or_pending_raw(flags: u16) -> Result<bool> {
    let is_sealed = flags & BLOCK_FLAG_SEALED != 0;
    let is_compressed = flags & BLOCK_FLAG_COMPRESSED != 0;
    let is_single_record = flags & BLOCK_FLAG_SINGLE_RECORD != 0;
    if is_sealed != is_compressed {
        return Err(TmslError::InvalidData(format!(
            "invalid block flags: SEALED and COMPRESSED must be paired ({:#x})",
            flags
        )));
    }
    if is_single_record && (!is_sealed || !is_compressed) {
        return Err(TmslError::InvalidData(format!(
            "invalid block flags: SINGLE_RECORD requires SEALED|COMPRESSED ({:#x})",
            flags
        )));
    }
    Ok(is_sealed && is_compressed)
}

struct BlockPayload<'a> {
    header: BlockHeader,
    payload: &'a [u8],
}

fn read_block_payload<'a>(
    mmap: &'a [u8],
    header_size: u64,
    block_offset: u64,
    data_wrote_position: u64,
) -> Result<BlockPayload<'a>> {
    #[cfg(test)]
    test_hooks::record_block_header_read();
    if block_offset >= data_wrote_position {
        return Err(TmslError::InvalidData(format!(
            "block offset {} outside segment data [0, {})",
            block_offset, data_wrote_position
        )));
    }

    let hdr_pos = usize::try_from(
        header_size
            .checked_add(block_offset)
            .ok_or_else(|| TmslError::InvalidData("block header position overflow".into()))?,
    )
    .map_err(|_| TmslError::InvalidData("block header position exceeds usize".into()))?;
    let hdr_end = hdr_pos
        .checked_add(crate::block::BLOCK_HEADER_SIZE as usize)
        .ok_or_else(|| TmslError::InvalidData("block header end overflow".into()))?;
    if hdr_end > mmap.len() {
        return Err(TmslError::InvalidData("block header out of bounds".into()));
    }

    let header = BlockHeader::read_from(mmap, hdr_pos);
    let payload_size = usize::try_from(header.payload_size)
        .map_err(|_| TmslError::InvalidData("block payload size exceeds usize".into()))?;
    let payload_end = hdr_end
        .checked_add(payload_size)
        .ok_or_else(|| TmslError::InvalidData("block payload end overflow".into()))?;
    if payload_end > mmap.len() {
        return Err(TmslError::InvalidData("block payload out of bounds".into()));
    }

    let block_end = block_offset
        .checked_add(crate::block::BLOCK_HEADER_SIZE)
        .and_then(|v| v.checked_add(header.payload_size as u64))
        .ok_or_else(|| TmslError::InvalidData("block end overflow".into()))?;
    if block_end > data_wrote_position {
        return Err(TmslError::InvalidData(
            "block extends beyond segment wrote_position".into(),
        ));
    }

    let is_compressed = is_sealed_compressed_or_pending_raw(header.flags)?;
    if header.is_single_record() {
        if header.uncompressed_size as usize > MAX_SINGLE_RECORD_UNCOMPRESSED {
            return Err(TmslError::InvalidData(format!(
                "single-record block uncompressed_size {} exceeds limit {}",
                header.uncompressed_size, MAX_SINGLE_RECORD_UNCOMPRESSED
            )));
        }
    } else if header.uncompressed_size > crate::block::BLOCK_MAX_SIZE {
        return Err(TmslError::InvalidData(
            "aggregated block exceeds BLOCK_MAX_SIZE".into(),
        ));
    }
    if !is_compressed && header.payload_size != header.uncompressed_size {
        return Err(TmslError::InvalidData(
            "raw block payload_size does not match uncompressed_size".into(),
        ));
    }

    Ok(BlockPayload {
        header,
        payload: &mmap[hdr_end..payload_end],
    })
}

fn validate_block_data_len(block_data: &[u8], header: &BlockHeader) -> Result<()> {
    if block_data.len() != header.uncompressed_size as usize {
        return Err(TmslError::InvalidData(format!(
            "block payload length {} does not match uncompressed_size {}",
            block_data.len(),
            header.uncompressed_size
        )));
    }
    Ok(())
}

fn decode_block_payload<'a>(block: &BlockPayload<'a>, compress_type: u8) -> Result<Cow<'a, [u8]>> {
    if block.header.is_compressed() {
        #[cfg(test)]
        test_hooks::record_decompression();
        let data = decompress_block_bounded(
            block.payload,
            compress_type,
            block.header.uncompressed_size as usize,
        )?;
        validate_block_data_len(&data, &block.header)?;
        Ok(Cow::Owned(data))
    } else {
        validate_block_data_len(block.payload, &block.header)?;
        Ok(Cow::Borrowed(block.payload))
    }
}

/// Shared cold-path record validation/decoding.
///
/// Local hot hits go through this same routine so a malformed record rejected by
/// the cold path cannot start succeeding after a lock-scoped cache fill.
pub(crate) fn record_at(
    block_data: &[u8],
    in_block_offset: u16,
    expected_timestamp: i64,
) -> Result<(i64, &[u8])> {
    let pos = in_block_units_to_bytes(in_block_offset);
    let header_end = pos
        .checked_add(RECORD_HEADER_SIZE)
        .ok_or_else(|| TmslError::InvalidData("record header end overflow".into()))?;
    if header_end > block_data.len() {
        return Err(TmslError::InvalidData(
            "record header out of block bounds".into(),
        ));
    }

    let data_len = read_u32_le(
        block_data[pos..pos + 4]
            .try_into()
            .map_err(|_| TmslError::InvalidData("cannot read data_len".into()))?,
    ) as usize;
    if data_len > MAX_RECORD_DATA_SIZE {
        return Err(TmslError::InvalidData(
            "record data_len exceeds 4MiB limit".into(),
        ));
    }
    let data_end = header_end
        .checked_add(data_len)
        .ok_or_else(|| TmslError::InvalidData("record data end overflow".into()))?;
    if data_end > block_data.len() {
        return Err(TmslError::InvalidData(
            "record data out of block bounds".into(),
        ));
    }

    let timestamp = read_i64_le(
        block_data[pos + 4..pos + 12]
            .try_into()
            .map_err(|_| TmslError::InvalidData("cannot read timestamp".into()))?,
    );
    if timestamp != expected_timestamp {
        return Err(TmslError::InvalidData(format!(
            "record timestamp {} does not match index entry timestamp {}",
            timestamp, expected_timestamp
        )));
    }

    Ok((timestamp, &block_data[header_end..data_end]))
}

pub(crate) fn record_data_len_at(
    block_data: &[u8],
    in_block_offset: u16,
    expected_timestamp: i64,
) -> Result<u32> {
    let (_, data) = record_at(block_data, in_block_offset, expected_timestamp)?;
    u32::try_from(data.len())
        .map_err(|_| TmslError::InvalidData("record data_len exceeds u32".into()))
}

/// How a hot-cache read should handle the entry-local probes.
enum HotReadProbe<'a> {
    /// Public low-level read: probe only the weak global hot entry.
    WeakOnly,
    /// Projector already probed the weak entry; optionally reuse a lock-scoped
    /// batch scratch block for cache-missing/disabled/oversized fallbacks.
    AfterProbe(Option<&'a mut ScanBlockCache>),
}

impl DataSegment {
    /// Read a record at the given index entry.
    ///
    /// Returns `(timestamp, data)`.
    pub fn read_at_index(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        #[cfg(test)]
        test_hooks::run_read_at_index_hook();
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("segment is closed, cannot read".into()))?;
        let block = read_block_payload(
            mmap,
            self.header_size,
            entry.block_offset,
            self.data_wrote_position,
        )?;
        let cache_key = CacheKey::new(cache_scope_id, self.file_offset, entry.block_offset);

        // Only compressed blocks are globally cached; raw blocks may still be mutable.
        if block.header.is_compressed() {
            if let Some(cached) = cache.and_then(|c| c.get(&cache_key)) {
                validate_block_data_len(cached.as_slice(), &block.header)?;
                let (timestamp, data) =
                    record_at(cached.as_slice(), entry.in_block_offset, entry.timestamp)?;
                return Ok((timestamp, data.to_vec()));
            }
        }

        let block_data = decode_block_payload(&block, self.compress_type)?;
        if block.header.is_compressed() {
            if let Some(c) = cache.filter(|c| c.is_enabled()) {
                let block_data = Arc::new(block_data.into_owned());
                let shared = c
                    .put_shared(cache_key, Arc::clone(&block_data))
                    .unwrap_or(block_data);
                let (timestamp, data) =
                    record_at(shared.as_slice(), entry.in_block_offset, entry.timestamp)?;
                return Ok((timestamp, data.to_vec()));
            }
        }

        let (timestamp, data) =
            record_at(block_data.as_ref(), entry.in_block_offset, entry.timestamp)?;
        Ok((timestamp, data.to_vec()))
    }

    /// Read a record at the given index entry, with HotBlockCache support.
    pub fn read_at_index_with_hot_cache(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<(i64, Vec<u8>)> {
        self.read_at_index_with_hot_cache_impl(
            cache_scope_id,
            entry,
            cache,
            hot_block,
            HotReadProbe::WeakOnly,
        )
    }

    /// Read a record after the caller already probed this entry's weak hot
    /// entry. The global block cache is still consulted. When `scratch` is
    /// provided, one decoded fallback block may be retained for the current
    /// batch scan lock only.
    pub(crate) fn read_at_index_with_hot_cache_after_probe(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<(i64, Vec<u8>)> {
        self.read_at_index_with_hot_cache_impl(
            cache_scope_id,
            entry,
            cache,
            hot_block,
            HotReadProbe::AfterProbe(scratch),
        )
    }

    fn read_at_index_with_hot_cache_impl(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        mut probe: HotReadProbe<'_>,
    ) -> Result<(i64, Vec<u8>)> {
        #[cfg(test)]
        test_hooks::run_read_at_index_hook();
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("segment is closed, cannot read".into()))?;
        let block = read_block_payload(
            mmap,
            self.header_size,
            entry.block_offset,
            self.data_wrote_position,
        )?;
        let cache_key = CacheKey::new(cache_scope_id, self.file_offset, entry.block_offset);

        if block.header.is_compressed() {
            match &mut probe {
                HotReadProbe::WeakOnly => {
                    if let Some(block_data) =
                        hot_block.hit_data(cache_scope_id, self.file_offset, entry.block_offset)
                    {
                        validate_block_data_len(block_data.as_slice(), &block.header)?;
                        let (timestamp, data) = record_at(
                            block_data.as_slice(),
                            entry.in_block_offset,
                            entry.timestamp,
                        )?;
                        return Ok((timestamp, data.to_vec()));
                    }
                }
                HotReadProbe::AfterProbe(scratch) => {
                    if let Some(scratch) = scratch.as_deref() {
                        if let Some(block_data) = scratch.hit(&cache_key) {
                            let (timestamp, data) =
                                record_at(block_data, entry.in_block_offset, entry.timestamp)?;
                            return Ok((timestamp, data.to_vec()));
                        }
                    }
                }
            }
            if let Some(block_data) = cache.and_then(|c| c.get(&cache_key)) {
                validate_block_data_len(block_data.as_slice(), &block.header)?;
                hot_block.fill(cache_key.clone(), &block_data);
                let (timestamp, data) = record_at(
                    block_data.as_slice(),
                    entry.in_block_offset,
                    entry.timestamp,
                )?;
                return Ok((timestamp, data.to_vec()));
            }
        }

        let block_data = decode_block_payload(&block, self.compress_type)?;
        if block.header.is_compressed() {
            if let Some(c) = cache.filter(|c| c.can_cache(block_data.len())) {
                let block_data = Arc::new(block_data.into_owned());
                let shared = c
                    .put_shared(cache_key.clone(), Arc::clone(&block_data))
                    .unwrap_or(block_data);
                hot_block.fill(cache_key, &shared);
                let (timestamp, data) =
                    record_at(shared.as_slice(), entry.in_block_offset, entry.timestamp)?;
                return Ok((timestamp, data.to_vec()));
            }
            // Global cache missing, disabled, or rejecting this block: retain
            // at most one decoded payload for this batch scan lock scope.
            if let HotReadProbe::AfterProbe(Some(scratch)) = &mut probe {
                let owned = block_data.into_owned();
                let (timestamp, data) = record_at(&owned, entry.in_block_offset, entry.timestamp)?;
                let result = (timestamp, data.to_vec());
                scratch.fill(cache_key, owned);
                return Ok(result);
            }
        }

        let (timestamp, data) =
            record_at(block_data.as_ref(), entry.in_block_offset, entry.timestamp)?;
        Ok((timestamp, data.to_vec()))
    }

    /// Read only the record header to get data_len.
    /// Does not read the actual data payload.
    pub fn read_record_data_len(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
    ) -> Result<u32> {
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("segment is closed, cannot read".into()))?;
        let block = read_block_payload(
            mmap,
            self.header_size,
            entry.block_offset,
            self.data_wrote_position,
        )?;
        let cache_key = CacheKey::new(cache_scope_id, self.file_offset, entry.block_offset);

        // Try cache first for compressed blocks
        if block.header.is_compressed() {
            if let Some(cached) = cache.and_then(|c| c.get(&cache_key)) {
                validate_block_data_len(cached.as_slice(), &block.header)?;
                return record_data_len_at(
                    cached.as_slice(),
                    entry.in_block_offset,
                    entry.timestamp,
                );
            }
        }

        let block_data = decode_block_payload(&block, self.compress_type)?;
        if block.header.is_compressed() {
            if let Some(c) = cache.filter(|c| c.is_enabled()) {
                let block_data = Arc::new(block_data.into_owned());
                let shared = c
                    .put_shared(cache_key, Arc::clone(&block_data))
                    .unwrap_or(block_data);
                return record_data_len_at(
                    shared.as_slice(),
                    entry.in_block_offset,
                    entry.timestamp,
                );
            }
        }

        record_data_len_at(block_data.as_ref(), entry.in_block_offset, entry.timestamp)
    }

    /// Read record data_len with HotBlockCache support.
    pub fn read_record_data_len_with_hot_cache(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
    ) -> Result<u32> {
        self.read_record_data_len_with_hot_cache_impl(
            cache_scope_id,
            entry,
            cache,
            hot_block,
            HotReadProbe::WeakOnly,
        )
    }

    /// Read record data_len after the caller already probed this entry's weak
    /// hot entry. The global block cache is still consulted. `scratch` follows
    /// the same batch-scan rules as the record projection.
    pub(crate) fn read_record_data_len_with_hot_cache_after_probe(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        scratch: Option<&mut ScanBlockCache>,
    ) -> Result<u32> {
        self.read_record_data_len_with_hot_cache_impl(
            cache_scope_id,
            entry,
            cache,
            hot_block,
            HotReadProbe::AfterProbe(scratch),
        )
    }

    fn read_record_data_len_with_hot_cache_impl(
        &self,
        cache_scope_id: u64,
        entry: &ReadIndexEntry,
        cache: Option<&BlockCache>,
        hot_block: &mut HotBlockCache,
        mut probe: HotReadProbe<'_>,
    ) -> Result<u32> {
        #[cfg(test)]
        test_hooks::run_read_at_index_hook();
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("segment is closed, cannot read".into()))?;
        let block = read_block_payload(
            mmap,
            self.header_size,
            entry.block_offset,
            self.data_wrote_position,
        )?;
        let cache_key = CacheKey::new(cache_scope_id, self.file_offset, entry.block_offset);

        if block.header.is_compressed() {
            match &mut probe {
                HotReadProbe::WeakOnly => {
                    if let Some(block_data) =
                        hot_block.hit_data(cache_scope_id, self.file_offset, entry.block_offset)
                    {
                        validate_block_data_len(block_data.as_slice(), &block.header)?;
                        return record_data_len_at(
                            block_data.as_slice(),
                            entry.in_block_offset,
                            entry.timestamp,
                        );
                    }
                }
                HotReadProbe::AfterProbe(scratch) => {
                    if let Some(scratch) = scratch.as_deref() {
                        if let Some(block_data) = scratch.hit(&cache_key) {
                            return record_data_len_at(
                                block_data,
                                entry.in_block_offset,
                                entry.timestamp,
                            );
                        }
                    }
                }
            }
            if let Some(block_data) = cache.and_then(|c| c.get(&cache_key)) {
                validate_block_data_len(block_data.as_slice(), &block.header)?;
                hot_block.fill(cache_key.clone(), &block_data);
                return record_data_len_at(
                    block_data.as_slice(),
                    entry.in_block_offset,
                    entry.timestamp,
                );
            }
        }

        let block_data = decode_block_payload(&block, self.compress_type)?;
        if block.header.is_compressed() {
            if let Some(c) = cache.filter(|c| c.can_cache(block_data.len())) {
                let block_data = Arc::new(block_data.into_owned());
                let shared = c
                    .put_shared(cache_key.clone(), Arc::clone(&block_data))
                    .unwrap_or(block_data);
                hot_block.fill(cache_key, &shared);
                return record_data_len_at(
                    shared.as_slice(),
                    entry.in_block_offset,
                    entry.timestamp,
                );
            }
            // Global cache missing, disabled, or rejecting this block: retain
            // at most one decoded payload for this batch scan lock scope.
            if let HotReadProbe::AfterProbe(Some(scratch)) = &mut probe {
                let owned = block_data.into_owned();
                let data_len = record_data_len_at(&owned, entry.in_block_offset, entry.timestamp)?;
                scratch.fill(cache_key, owned);
                return Ok(data_len);
            }
        }

        record_data_len_at(block_data.as_ref(), entry.in_block_offset, entry.timestamp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compress::{deflate_decompress, zstd_decompress, COMPRESS_TYPE_DEFLATE};
    use crate::header::{DataFileMetadata, DATA_HEADER_SIZE};
    use crate::util::{read_u16_from_mmap, read_u32_from_mmap};
    use std::fs;

    fn temp_dir() -> std::path::PathBuf {
        let d = std::env::temp_dir().join("timslite_test_seg");
        fs::create_dir_all(&d).unwrap();
        d
    }

    fn make_segment(name: &str) -> (DataSegment, std::path::PathBuf) {
        let dir = temp_dir();
        let path = dir.join(name);
        let _ = fs::remove_file(&path);
        let seg = DataSegment::create(&path, 0, 1024 * 1024, 1024 * 1024).unwrap();
        (seg, path)
    }

    #[test]
    fn test_append_to_last_record_rejects_aggregate_payload_overflow() {
        let (mut seg, _path) = make_segment("append_agg_payload_cap");
        // r1: span = align4(12 + 250_000) = 250_012 -> fresh pending block.
        let (b0, _i0) = seg.append_record(1_000, &vec![0xA1u8; 250_000], 6).unwrap();
        // r2: span = 10_012; aggregate 260_024 <= 262_144 so same block.
        let (b1, i1) = seg.append_record(2_000, &vec![0xB2u8; 10_000], 6).unwrap();
        assert_eq!(b0, b1, "r2 must aggregate into r1's pending block");

        // Appending 5_000 bytes keeps the final record span (15_012) under the
        // cap, but would grow the normal aggregated block payload to
        // 265_024 > BLOCK_MAX_SIZE. Must be rejected.
        let err = seg
            .append_to_last_record(b1, i1, &vec![0xC3u8; 5_000])
            .unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");

        // State must be preserved: block header and pending counters intact.
        assert_eq!(seg.pending_wrote_position, 260_024);
        let mmap = seg.mmap.as_ref().unwrap();
        let hdr_pos = (seg.header_size + b0) as usize;
        let hdr = BlockHeader::read_from(mmap, hdr_pos);
        assert_eq!(hdr.payload_size, 260_024);
        assert_eq!(hdr.uncompressed_size, 260_024);
        assert_eq!(hdr.record_count, 2);
        // Tail record data_len is still the old 10_000, r1 bytes untouched.
        let tail_pos = hdr_pos + crate::block::BLOCK_HEADER_SIZE as usize + 250_012;
        assert_eq!(
            u32::from_le_bytes(mmap[tail_pos..tail_pos + 4].try_into().unwrap()),
            10_000
        );
        let r1_data = hdr_pos + crate::block::BLOCK_HEADER_SIZE as usize + RECORD_HEADER_SIZE;
        assert!(mmap[r1_data..r1_data + 1] == [0xA1]);
    }

    fn rewrite_segment_with_extended_header(seg: &mut DataSegment) {
        let extra_meta = [0xEE, 4, 0, 1, 2, 3, 4];
        let old_header = DATA_HEADER_SIZE as usize;
        let new_header = old_header + extra_meta.len();
        let used = seg.data_wrote_position as usize;
        let mmap = seg.mmap.as_mut().unwrap();

        let data = mmap[old_header..old_header + used].to_vec();
        let base_meta_len = (DATA_HEADER_SIZE - 9 - 2 - 72) as u16;
        let old_state_start = 9 + base_meta_len as usize + 2;
        let old_state = mmap[old_state_start..old_header].to_vec();
        mmap[new_header..new_header + used].copy_from_slice(&data);

        let meta_length = base_meta_len + extra_meta.len() as u16;
        mmap[7..9].copy_from_slice(&meta_length.to_le_bytes());
        let extra_start = 9 + base_meta_len as usize;
        mmap[extra_start..extra_start + extra_meta.len()].copy_from_slice(&extra_meta);
        let state_length_offset = 9 + meta_length as usize;
        let state_start = state_length_offset + 2;
        mmap[state_length_offset..state_length_offset + 2].copy_from_slice(&72u16.to_le_bytes());
        mmap[state_start..state_start + old_state.len()].copy_from_slice(&old_state);
        mmap[state_start + 16..state_start + 24]
            .copy_from_slice(&((new_header + used) as u64).to_le_bytes());
        mmap.flush().unwrap();

        seg.header_size = new_header as u64;
    }

    fn block_flags(seg: &DataSegment, block_rel_offset: u64) -> u16 {
        let mmap = seg.mmap.as_ref().unwrap();
        let hdr_pos = (seg.header_size + block_rel_offset) as usize;
        read_u16_from_mmap(mmap, hdr_pos + 4)
    }

    // Spec-encodes 4-byte-aligned in-block units and the 256 KiB cap; current build differs.
    #[test]
    fn test_multi_record_block_stores_second_offset_in_four_byte_units() {
        let (mut seg, _path) = make_segment("units_align");
        // record 1: data_len 5 -> stored span align_up(12 + 5, 4) = 20 bytes.
        let (b0, ib0) = seg.append_record(1_000, b"hello", 6).unwrap();
        // record 2 starts at payload byte 20 -> in-block offset units = 20 / 4 = 5.
        let (b1, ib1) = seg.append_record(2_000, b"world", 6).unwrap();

        assert_eq!(b0, 0);
        assert_eq!(b1, 0, "both records aggregate into one block");
        assert_eq!(ib0, 0, "first record sits at payload start");
        assert_eq!(
            ib1, 5,
            "second record in-block offset must be in 4-byte units"
        );

        let payload = (seg.header_size + crate::block::BLOCK_HEADER_SIZE) as usize;
        let mmap = seg.mmap.as_ref().unwrap();
        assert_eq!(
            &mmap[payload + 20..payload + 24],
            &5u32.to_le_bytes(),
            "second record data_len must live at aligned byte 20 (units * 4)"
        );
        assert_eq!(
            &mmap[payload + 32..payload + 37],
            b"world",
            "second record data must round-trip at the 4-byte-unit aligned position"
        );
        assert_eq!(
            crate::block::BLOCK_MAX_SIZE,
            262_144,
            "planned block payload cap is 256 KiB"
        );
    }

    #[test]
    fn test_create_and_append_single_record() {
        let (mut seg, _path) = make_segment("test_single_rec");
        let (block_off, in_block_off) = seg.append_record(1700000000, b"hello", 6).unwrap();
        assert_eq!(block_off, 0);
        assert_eq!(in_block_off, 0);
        assert_eq!(seg.pending_record_count, 1);
    }

    #[test]
    fn test_header_wrote_position_is_absolute_and_runtime_is_data_relative() {
        let (mut seg, path) = make_segment("test_wrote_position_coordinate");
        seg.append_record(1700000000, b"hello", 6).unwrap();

        let runtime_data_pos = seg.data_wrote_position;
        let header_size = seg.header_size;
        let metadata = DataFileMetadata::read_from(seg.mmap.as_ref().unwrap()).unwrap();

        assert_eq!(metadata.wrote_position, header_size + runtime_data_pos);

        drop(seg);
        let reopened = DataSegment::open(&path, 0, 1024 * 1024).unwrap();
        assert_eq!(reopened.header_size, header_size);
        assert_eq!(reopened.data_wrote_position, runtime_data_pos);
    }

    #[test]
    fn test_append_multiple_records_same_block() {
        let (mut seg, _path) = make_segment("test_multi_rec");
        seg.append_record(1000, b"aaa", 6).unwrap();
        let (off1, ib1) = seg.append_record(2000, b"bbb", 6).unwrap();
        assert_eq!(off1, 0); // same block
        assert!(ib1 > 0); // different position within block
        assert_eq!(seg.pending_record_count, 2);
    }

    #[test]
    fn test_overwrite_in_last_block_rejects_non_tail_record() {
        let (mut seg, _path) = make_segment("test_overwrite_non_tail");
        let (off0, ib0) = seg.append_record(1000, b"aaa", 6).unwrap();
        let (off1, ib1) = seg.append_record(2000, b"bbb", 6).unwrap();
        assert_eq!(off0, off1);
        assert!(ib1 > ib0);

        let err = seg
            .overwrite_in_last_block(off0, ib0, b"longer")
            .expect_err("correction resize must not move following record bytes");

        assert!(err.to_string().contains("not the last in block"));
    }

    #[test]
    fn test_append_to_last_record_same_span_keeps_physical_positions() {
        let (mut seg, _path) = make_segment("append_same_span");
        // data_len 5 -> logical 17 bytes, stored span align4(17) = 20 (3 pad).
        let (block_off, in_block_off) = seg.append_record(1_000, b"hello", 6).unwrap();
        let wrote_position_before = seg.data_wrote_position;
        let total_before = seg.total_uncompressed_size;

        // 3 appended bytes fill the existing padding: logical 20 -> span 20.
        let old_data_len = seg
            .append_to_last_record(block_off, in_block_off, b"xyz")
            .unwrap();
        assert_eq!(old_data_len, 5);
        assert_eq!(
            seg.data_wrote_position, wrote_position_before,
            "same-span append must not grow the physical data position"
        );
        assert_eq!(seg.pending_wrote_position, 20);
        assert_eq!(seg.total_uncompressed_size, total_before + 3);
        assert_eq!(seg.record_count, 1);
        assert_eq!(seg.pending_record_count, 1);

        let mmap = seg.mmap.as_ref().unwrap();
        let hdr = BlockHeader::read_from(mmap, (seg.header_size + block_off) as usize);
        assert_eq!(hdr.payload_size, 20);
        assert_eq!(hdr.uncompressed_size, 20);
        assert_eq!(hdr.record_count, 1);
        assert_eq!(hdr.flags, 0);

        let entry = ReadIndexEntry {
            timestamp: 1_000,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };
        let (ts, data) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 1_000);
        assert_eq!(data, b"helloxyz");
    }

    #[test]
    fn test_append_to_last_record_crosses_four_byte_alignment() {
        let (mut seg, _path) = make_segment("append_cross_alignment");
        // data_len 5 -> span 20 (logical 17, 3 pad).
        let (block_off, in_block_off) = seg.append_record(2_000, b"hello", 6).unwrap();
        let wrote_position_before = seg.data_wrote_position;

        // 5 appended bytes -> logical 22 -> span 24. The physical span grows by
        // 4 while 3 of the appended bytes are absorbed by the old padding.
        let old_data_len = seg
            .append_to_last_record(block_off, in_block_off, b"world")
            .unwrap();
        assert_eq!(old_data_len, 5);
        assert_eq!(seg.data_wrote_position, wrote_position_before + 4);
        assert_eq!(seg.pending_wrote_position, 24);
        assert_eq!(seg.total_uncompressed_size, 12 + 10);

        let mmap = seg.mmap.as_ref().unwrap();
        let block_abs_start = (seg.header_size + block_off) as usize;
        let record_pos = block_abs_start + crate::block::BLOCK_HEADER_SIZE as usize;
        assert_eq!(
            u32::from_le_bytes(mmap[record_pos..record_pos + 4].try_into().unwrap()),
            10,
            "record data_len must reflect the combined length"
        );
        assert_eq!(
            &mmap[record_pos + 12 + 10..record_pos + 24],
            &[0, 0],
            "trailing alignment padding must stay zero-filled"
        );

        let hdr = BlockHeader::read_from(mmap, block_abs_start);
        assert_eq!(hdr.payload_size, 24);
        assert_eq!(hdr.uncompressed_size, 24);

        let entry = ReadIndexEntry {
            timestamp: 2_000,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };
        let (ts, data) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 2_000);
        assert_eq!(data, b"helloworld");
    }

    #[test]
    fn test_overwrite_in_last_block_rejects_sealed_block_and_preserves_state() {
        let (mut seg, _path) = make_segment("overwrite_sealed");
        let (block_off, in_block_off) = seg.append_record(3_000, b"hello", 6).unwrap();
        // Seal without clearing pending so the block stays the tail target and
        // the sealed/compressed check (not the pending check) rejects.
        seg.seal_pending_block(6).unwrap();
        assert_eq!(
            block_flags(&seg, block_off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED
        );

        let flags_before = block_flags(&seg, block_off);
        let wrote_before = seg.data_wrote_position;
        let pending_before = seg.pending_wrote_position;
        let total_before = seg.total_uncompressed_size;
        let record_count_before = seg.record_count;

        let err = seg
            .overwrite_in_last_block(block_off, in_block_off, b"replacement")
            .expect_err("sealed blocks must reject in-place correction");
        assert!(
            err.to_string().contains("sealed or compressed"),
            "got {err:?}"
        );

        // Rejection leaves the sealed block and both counter sets untouched so
        // the dataset layer can fall back to an out-of-order append.
        assert_eq!(block_flags(&seg, block_off), flags_before);
        assert_eq!(seg.data_wrote_position, wrote_before);
        assert_eq!(seg.pending_wrote_position, pending_before);
        assert_eq!(seg.total_uncompressed_size, total_before);
        assert_eq!(seg.record_count, record_count_before);

        let entry = ReadIndexEntry {
            timestamp: 3_000,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };
        let (ts, data) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 3_000);
        assert_eq!(
            data, b"hello",
            "old record must remain readable after rejection"
        );
    }

    #[test]
    fn test_append_to_last_record_persists_pending_and_core_state_across_reopen() {
        let (mut seg, path) = make_segment("append_reopen_state");
        // data_len 5 -> span 20; +6 bytes -> logical 23 -> span 24 (4-byte growth).
        let (block_off, in_block_off) = seg.append_record(4_000, b"hello", 6).unwrap();
        seg.append_to_last_record(block_off, in_block_off, b" world")
            .unwrap();

        let expected = DataFileMetadata::read_from(seg.mmap.as_ref().unwrap()).unwrap();
        assert_eq!(expected.pending_block_offset, block_off);
        assert_eq!(expected.pending_wrote_position, 24);
        assert_eq!(expected.pending_record_count, 1);
        assert_eq!(expected.min_timestamp, 4_000);
        assert_eq!(expected.max_timestamp, 4_000);
        assert_eq!(
            expected.wrote_position,
            seg.header_size + seg.data_wrote_position
        );
        assert_eq!(expected.record_count, 1);
        assert_eq!(expected.total_uncompressed_size, 12 + 11);

        seg.idle_close(6).unwrap();
        let reopened = DataSegment::open(&path, 0, 1024 * 1024).unwrap();

        let restored = DataFileMetadata::read_from(reopened.mmap.as_ref().unwrap()).unwrap();
        assert_eq!(restored.pending_block_offset, expected.pending_block_offset);
        assert_eq!(
            restored.pending_wrote_position,
            expected.pending_wrote_position
        );
        assert_eq!(restored.pending_record_count, expected.pending_record_count);
        assert_eq!(restored.min_timestamp, expected.min_timestamp);
        assert_eq!(restored.max_timestamp, expected.max_timestamp);
        assert_eq!(restored.wrote_position, expected.wrote_position);
        assert_eq!(restored.record_count, expected.record_count);
        assert_eq!(
            restored.total_uncompressed_size,
            expected.total_uncompressed_size
        );

        assert_eq!(reopened.pending_block_offset, Some(block_off));
        assert_eq!(reopened.pending_wrote_position, 24);
        assert_eq!(reopened.data_wrote_position, seg.data_wrote_position);

        let mmap = reopened.mmap.as_ref().unwrap();
        let hdr = BlockHeader::read_from(mmap, (reopened.header_size + block_off) as usize);
        assert_eq!(hdr.flags, 0);
        assert_eq!(hdr.payload_size, 24);
        assert_eq!(hdr.uncompressed_size, 24);
        assert_eq!(hdr.record_count, 1);

        let entry = ReadIndexEntry {
            timestamp: 4_000,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };
        let (ts, data) = reopened.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 4_000);
        assert_eq!(data, b"hello world");
    }

    #[test]
    fn test_block_overflow_triggers_seal() {
        let (mut seg, _path) = make_segment("test_overflow");
        let data1 = vec![0xAAu8; 262_132]; // span = align_up(12 + 262132, 4) = 262144
        let data2 = vec![0xBBu8; 4]; // adding this record crosses BLOCK_MAX_SIZE
        let (off0, _) = seg.append_record(1000, &data1, 6).unwrap();
        let (off1, ib1) = seg.append_record(2000, &data2, 6).unwrap();
        // Second record should be in a NEW block
        assert!(off1 > off0);
        assert_eq!(ib1, 0);
        assert_eq!(
            block_flags(&seg, off0),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED
        );
    }

    #[test]
    fn test_large_record_exclusive_block() {
        let (mut seg, _path) = make_segment("test_large");
        let data = vec![0xABu8; 300_000];
        let (off, ib) = seg.append_record(5000, &data, 6).unwrap();
        assert_eq!(ib, 0);
        // Single record, in its own block (compressed because all 0xAB)
        let entry = ReadIndexEntry {
            timestamp: 5000,
            block_offset: off,
            in_block_offset: ib,
        };
        let (ts, recovered) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 5000);
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_large_record_above_u16_roundtrip() {
        let (mut seg, _path) = make_segment("test_large_above_u16");
        let data: Vec<u8> = (0..300_000).map(|i| (i % 251) as u8).collect();

        let (off, ib) = seg.append_record(6000, &data, 6).unwrap();
        assert_eq!(ib, 0);

        let entry = ReadIndexEntry {
            timestamp: 6000,
            block_offset: off,
            in_block_offset: ib,
        };
        let (ts, recovered) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 6000);
        assert_eq!(recovered.len(), data.len());
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_single_record_block_is_always_compressed() {
        let (mut seg, _path) = make_segment("test_single_record_always_compressed");
        let data: Vec<u8> = (0..300_000).map(|i| (i % 251) as u8).collect();
        let (off, ib) = seg.append_record(6001, &data, 6).unwrap();
        assert_eq!(ib, 0);
        assert_eq!(
            block_flags(&seg, off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD
        );

        let entry = ReadIndexEntry {
            timestamp: 6001,
            block_offset: off,
            in_block_offset: ib,
        };
        let (ts, recovered) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 6001);
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_single_record_capacity_uses_compressed_size() {
        let dir = temp_dir();
        let path = dir.join("test_single_record_compressed_capacity");
        let _ = fs::remove_file(&path);
        let file_size = DATA_HEADER_SIZE + 1024;
        let mut seg = DataSegment::create(&path, 0, file_size, file_size).unwrap();
        let data = vec![0u8; 300_000];

        let (off, ib) = seg.append_record(6002, &data, 6).unwrap();

        assert_eq!(ib, 0);
        assert!(seg.data_wrote_position <= file_size - DATA_HEADER_SIZE);
        assert_eq!(
            block_flags(&seg, off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD
        );
        let entry = ReadIndexEntry {
            timestamp: 6002,
            block_offset: off,
            in_block_offset: ib,
        };
        let (ts, recovered) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 6002);
        assert_eq!(recovered, data);
    }

    /// Deterministic pseudo-random bytes that zstd will not shrink.
    fn incompressible_bytes(len: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9u32;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect()
    }

    fn single_record_compressions(seg: &DataSegment) -> usize {
        seg.single_record_compressions
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[test]
    fn test_oversized_append_expanding_reuses_one_compression_across_doublings() {
        let dir = temp_dir();
        let path = dir.join("oversized_expand_multi_doubling");
        let _ = fs::remove_file(&path);

        // Start tiny so the oversized record needs several doublings, but keep
        // the max high enough to fit it.
        let initial_size = DATA_HEADER_SIZE + 256;
        let max_size = 8 * 1024 * 1024;
        let mut seg = DataSegment::create(&path, 0, initial_size, max_size).unwrap();
        let data = incompressible_bytes(700 * 1024);

        let (off, ib) = seg.append_record_expanding(100, &data, 6).unwrap();
        assert_eq!(ib, 0);
        assert!(
            seg.file_size > initial_size,
            "segment must have grown across multiple doublings"
        );
        assert_eq!(
            single_record_compressions(&seg),
            1,
            "prepared payload must be compressed exactly once across all growth steps"
        );
        assert_eq!(
            block_flags(&seg, off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD
        );
        assert!(seg.pending_block_offset.is_none());

        // Geometry must match repeated doubling of the initial size.
        let mut expected_size = initial_size;
        let required_size = seg.header_size + seg.data_wrote_position;
        while expected_size < required_size {
            expected_size = (expected_size * 2).min(max_size);
        }
        assert_eq!(seg.file_size, expected_size);

        let entry = ReadIndexEntry {
            timestamp: 100,
            block_offset: off,
            in_block_offset: ib,
        };
        let (ts, read) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 100);
        assert_eq!(read, data);

        // Persisted read-back after reopen.
        drop(seg);
        let reopened = DataSegment::open(&path, 0, max_size).unwrap();
        assert_eq!(
            reopened.read_at_index(1, &entry, None).unwrap(),
            (100, data)
        );
        assert_eq!(
            block_flags(&reopened, off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD
        );
    }

    #[test]
    fn test_oversized_append_expanding_grows_to_max_then_segment_full() {
        let dir = temp_dir();
        let path = dir.join("oversized_expand_hits_max");
        let _ = fs::remove_file(&path);

        let initial_size = DATA_HEADER_SIZE + 256;
        let max_size = 512 * 1024;
        let mut seg = DataSegment::create(&path, 0, initial_size, max_size).unwrap();
        let data = incompressible_bytes(700 * 1024);

        let err = seg
            .append_record_expanding(100, &data, 6)
            .expect_err("record cannot fit even at max size");
        assert!(matches!(err, TmslError::SegmentFull), "got {err:?}");
        assert_eq!(
            seg.file_size, max_size,
            "growth must reach max instead of being pre-rejected"
        );
        assert_eq!(
            single_record_compressions(&seg),
            1,
            "payload must be compressed once before capacity growth fails"
        );
        assert_eq!(seg.record_count, 0);
        assert_eq!(seg.data_wrote_position, 0);
        assert!(seg.pending_block_offset.is_none());
        assert_eq!(seg.min_timestamp, i64::MAX);
        assert_eq!(seg.max_timestamp, i64::MIN);
    }

    #[test]
    fn test_oversized_append_expanding_seals_pending_before_write() {
        let dir = temp_dir();
        let path = dir.join("oversized_expand_seals_pending");
        let _ = fs::remove_file(&path);

        let mut seg = DataSegment::create(&path, 0, 4 * 1024 * 1024, 4 * 1024 * 1024).unwrap();
        let (pending_off, _) = seg.append_record(50, b"small", 6).unwrap();
        assert!(seg.pending_block_offset.is_some());

        let data = incompressible_bytes(300 * 1024);
        let (off, ib) = seg.append_record_expanding(100, &data, 6).unwrap();
        assert_eq!(ib, 0);
        assert!(seg.pending_block_offset.is_none());
        assert_eq!(
            block_flags(&seg, pending_off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED,
            "pending ordinary block must be sealed before the single-record block"
        );
        assert!(
            off > pending_off,
            "single record block follows sealed block"
        );
        assert_eq!(
            single_record_compressions(&seg),
            1,
            "sealing the pending block must not count as single-record preparation"
        );

        let first = ReadIndexEntry {
            timestamp: 50,
            block_offset: pending_off,
            in_block_offset: 0,
        };
        let second = ReadIndexEntry {
            timestamp: 100,
            block_offset: off,
            in_block_offset: ib,
        };
        assert_eq!(
            seg.read_at_index(1, &first, None).unwrap(),
            (50, b"small".to_vec())
        );
        assert_eq!(seg.read_at_index(1, &second, None).unwrap(), (100, data));
    }

    #[test]
    fn test_seal_expands_when_compressed_output_exceeds_raw_capacity() {
        let dir = temp_dir();
        let path = dir.join("seal_compressed_growth");
        let _ = fs::remove_file(&path);

        // 8 incompressible bytes pad to a 20-byte record span, while the zstd
        // frame is 21 bytes. Sealing thus needs more data capacity than the
        // pending raw block occupied and must resize/remap before writing.
        let data = [0xDEu8, 0xAD, 0xBE, 0xEF, 0x01, 0x23, 0x45, 0x67];
        let record_span = ((RECORD_HEADER_SIZE + data.len())
            .div_ceil(crate::block::RECORD_OFFSET_UNIT_BYTES)
            * crate::block::RECORD_OFFSET_UNIT_BYTES) as u64;
        let initial_size = DATA_HEADER_SIZE + crate::block::BLOCK_HEADER_SIZE + record_span;
        let mut seg = DataSegment::create(&path, 0, initial_size, 1024 * 1024).unwrap();

        let (block_off, in_block_off) = seg.append_record(7777, &data, 6).unwrap();
        assert_eq!(seg.pending_wrote_position, record_span);
        assert_eq!(
            seg.file_size, initial_size,
            "raw pending block must fit exactly before sealing"
        );

        seg.seal_pending_block(6).unwrap();
        seg.clear_pending();

        assert!(
            seg.file_size > initial_size,
            "compressed output larger than the raw span must trigger expansion"
        );
        assert_eq!(
            block_flags(&seg, block_off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED
        );
        let mmap = seg.mmap.as_ref().unwrap();
        let hdr = BlockHeader::read_from(mmap, (seg.header_size + block_off) as usize);
        assert_eq!(hdr.record_count, 1);
        assert_eq!(hdr.uncompressed_size as u64, record_span);
        assert!(
            hdr.payload_size as u64 > record_span,
            "test requires compressed payload larger than the raw span"
        );
        assert_eq!(
            seg.data_wrote_position,
            crate::block::BLOCK_HEADER_SIZE + hdr.payload_size as u64
        );

        let entry = ReadIndexEntry {
            timestamp: 7777,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };
        let (ts, recovered) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 7777);
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_read_write_roundtrip() {
        let (mut seg, _path) = make_segment("test_roundtrip");
        let test_data: Vec<u8> = (0..200).map(|i| (i * 7 + 13) as u8).collect();

        let (block_off, in_block_off) = seg.append_record(9999, &test_data, 6).unwrap();

        // Seal the block to make it readable
        seg.seal_pending_block(6).unwrap();
        seg.clear_pending();

        let entry = ReadIndexEntry {
            timestamp: 9999,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };
        let (ts, data) = seg.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 9999);
        assert_eq!(data, test_data);
    }

    #[test]
    fn test_raw_block_read_does_not_enter_global_cache() {
        let (mut seg, _path) = make_segment("test_raw_no_global_cache");
        let (block_off, in_block_off) = seg.append_record(7000, b"raw", 6).unwrap();
        let cache = BlockCache::new(1024 * 1024);
        let entry = ReadIndexEntry {
            timestamp: 7000,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };

        let (ts, data) = seg.read_at_index(1, &entry, Some(&cache)).unwrap();

        assert_eq!(ts, 7000);
        assert_eq!(data, b"raw");
        assert_eq!(cache.stats().entry_count, 0);
    }

    #[test]
    fn test_raw_block_hot_read_does_not_enter_global_cache() {
        let (mut seg, _path) = make_segment("test_raw_hot_no_global_cache");
        let (block_off, in_block_off) = seg.append_record(7001, b"raw-hot", 6).unwrap();
        let cache = BlockCache::new(1024 * 1024);
        let mut hot = HotBlockCache::new();
        let entry = ReadIndexEntry {
            timestamp: 7001,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };

        let (ts, data) = seg
            .read_at_index_with_hot_cache(1, &entry, Some(&cache), &mut hot)
            .unwrap();

        assert_eq!(ts, 7001);
        assert_eq!(data, b"raw-hot");
        assert!(!hot.is_hit(1, 0, block_off));
        assert_eq!(cache.stats().entry_count, 0);
    }

    #[test]
    fn test_compressed_block_read_enters_global_cache() {
        let (mut seg, _path) = make_segment("test_compressed_global_cache");
        let data = vec![0u8; 300_000];
        let (block_off, in_block_off) = seg.append_record(7002, &data, 6).unwrap();
        let cache = BlockCache::new(1024 * 1024);
        let entry = ReadIndexEntry {
            timestamp: 7002,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };

        let (ts, recovered) = seg.read_at_index(1, &entry, Some(&cache)).unwrap();

        assert_eq!(ts, 7002);
        assert_eq!(recovered, data);
        assert_eq!(cache.stats().entry_count, 1);
    }

    #[test]
    fn test_public_hot_read_does_not_retain_strong_fallback() {
        use crate::cache::test_hooks as cache_hooks;

        let (mut seg, _path) = make_segment("test_public_hot_no_fallback");
        let (block_off, first_off, _second_off) = sealed_two_record_block(&mut seg);
        let mut hot = HotBlockCache::new();

        cache_hooks::reset_hot_cache_probes();
        test_hooks::reset_decompressions();

        seg.read_at_index_with_hot_cache(1, &entry(100, block_off, first_off), None, &mut hot)
            .unwrap();
        seg.read_at_index_with_hot_cache(1, &entry(100, block_off, first_off), None, &mut hot)
            .unwrap();

        assert_eq!(
            test_hooks::decompressions(),
            2,
            "public low-level reads must not retain a strong fallback"
        );
        assert_eq!(cache_hooks::weak_probes(), 2);
        assert_eq!(cache_hooks::scan_fills(), 0);
    }

    #[test]
    fn test_scan_scratch_reuses_block_without_global_cache() {
        use crate::cache::test_hooks as cache_hooks;

        let (mut seg, _path) = make_segment("test_scan_no_global");
        let (block_off, first_off, second_off) = sealed_two_record_block(&mut seg);
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        cache_hooks::reset_hot_cache_probes();
        test_hooks::reset_decompressions();

        let first = seg
            .read_at_index_with_hot_cache_after_probe(
                1,
                &entry(100, block_off, first_off),
                None,
                &mut hot,
                Some(&mut scratch),
            )
            .unwrap();
        let second = seg
            .read_at_index_with_hot_cache_after_probe(
                1,
                &entry(200, block_off, second_off),
                None,
                &mut hot,
                Some(&mut scratch),
            )
            .unwrap();

        assert_eq!(first, (100, b"first".to_vec()));
        assert_eq!(second, (200, b"second".to_vec()));
        assert_eq!(test_hooks::decompressions(), 1);
        assert_eq!(cache_hooks::scan_fills(), 1);
        assert_eq!(cache_hooks::scan_probes(), 2);
        assert_eq!(cache_hooks::weak_probes(), 0);
    }

    #[test]
    fn test_scan_scratch_not_used_when_global_cache_stores_block() {
        use crate::cache::test_hooks as cache_hooks;

        let (mut seg, _path) = make_segment("test_scan_global_stores");
        let (block_off, first_off, second_off) = sealed_two_record_block(&mut seg);
        let cache = BlockCache::new(1024 * 1024);
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        cache_hooks::reset_hot_cache_probes();
        test_hooks::reset_decompressions();

        for (ts, off) in [(100, first_off), (200, second_off)] {
            seg.read_at_index_with_hot_cache_after_probe(
                1,
                &entry(ts, block_off, off),
                Some(&cache),
                &mut hot,
                Some(&mut scratch),
            )
            .unwrap();
        }

        assert_eq!(test_hooks::decompressions(), 1);
        assert_eq!(cache.stats().entry_count, 1);
        assert_eq!(cache_hooks::scan_fills(), 0);
    }

    #[test]
    fn test_scan_scratch_used_when_global_cache_disabled() {
        use crate::cache::test_hooks as cache_hooks;

        let (mut seg, _path) = make_segment("test_scan_cache_disabled");
        let (block_off, first_off, second_off) = sealed_two_record_block(&mut seg);
        let cache = BlockCache::new(0);
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        cache_hooks::reset_hot_cache_probes();
        test_hooks::reset_decompressions();

        for (ts, off) in [(100, first_off), (200, second_off)] {
            seg.read_at_index_with_hot_cache_after_probe(
                1,
                &entry(ts, block_off, off),
                Some(&cache),
                &mut hot,
                Some(&mut scratch),
            )
            .unwrap();
        }

        assert_eq!(test_hooks::decompressions(), 1);
        assert_eq!(cache.stats().entry_count, 0);
        assert_eq!(cache_hooks::scan_fills(), 1);
    }

    #[test]
    fn test_scan_scratch_used_when_global_cache_rejects_oversized_block() {
        use crate::cache::test_hooks as cache_hooks;

        let (mut seg, _path) = make_segment("test_scan_cache_oversized");
        let (block_off, first_off, second_off) = sealed_two_record_block(&mut seg);
        // Far below even the smallest entry footprint, so admission rejects it.
        let cache = BlockCache::new(8);
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        cache_hooks::reset_hot_cache_probes();
        test_hooks::reset_decompressions();

        for (ts, off) in [(100, first_off), (200, second_off)] {
            seg.read_at_index_with_hot_cache_after_probe(
                1,
                &entry(ts, block_off, off),
                Some(&cache),
                &mut hot,
                Some(&mut scratch),
            )
            .unwrap();
        }

        assert_eq!(test_hooks::decompressions(), 1);
        assert_eq!(cache.stats().entry_count, 0);
        assert_eq!(cache_hooks::scan_fills(), 1);
    }

    #[test]
    fn test_scan_scratch_length_projection_matches_cold() {
        use crate::cache::test_hooks as cache_hooks;

        let (mut seg, _path) = make_segment("test_scan_length_no_global");
        let (block_off, first_off, second_off) = sealed_two_record_block(&mut seg);
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        cache_hooks::reset_hot_cache_probes();
        test_hooks::reset_decompressions();

        let mut scratch_lengths = Vec::new();
        for (ts, off) in [(100, first_off), (200, second_off)] {
            scratch_lengths.push(
                seg.read_record_data_len_with_hot_cache_after_probe(
                    1,
                    &entry(ts, block_off, off),
                    None,
                    &mut hot,
                    Some(&mut scratch),
                )
                .unwrap(),
            );
        }

        assert_eq!(scratch_lengths, vec![5, 6]);
        assert_eq!(
            test_hooks::decompressions(),
            1,
            "both entries in one block should decompress once via the scan scratch"
        );
        assert_eq!(cache_hooks::scan_fills(), 1);

        // Cold projection parity: the same block yields the same lengths.
        assert_eq!(
            seg.read_record_data_len(1, &entry(100, block_off, first_off), None)
                .unwrap(),
            5
        );
        assert_eq!(
            seg.read_record_data_len(1, &entry(200, block_off, second_off), None)
                .unwrap(),
            6
        );
    }

    #[test]
    fn test_scan_scratch_raw_block_is_not_cached() {
        use crate::cache::test_hooks as cache_hooks;

        let (mut seg, _path) = make_segment("test_scan_raw_not_cached");
        let (block_off, in_block_off) = seg.append_record(500, b"raw", 6).unwrap();
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();

        cache_hooks::reset_hot_cache_probes();
        test_hooks::reset_decompressions();

        seg.read_at_index_with_hot_cache_after_probe(
            1,
            &entry(500, block_off, in_block_off),
            None,
            &mut hot,
            Some(&mut scratch),
        )
        .unwrap();

        assert_eq!(test_hooks::decompressions(), 0);
        assert_eq!(cache_hooks::scan_fills(), 0);
    }

    #[test]
    fn test_scan_scratch_rejected_record_is_not_retained() {
        let (mut seg, _path) = make_segment("test_scan_malformed_parity");
        let (block_off, in_block_off) = seg.append_record(900, b"broken", 6).unwrap();

        // Corrupt the record data_len in the raw block before sealing so the
        // decoded block is valid but the record runs past its end.
        let payload_start = seg.header_size as usize
            + block_off as usize
            + crate::block::BLOCK_HEADER_SIZE as usize;
        {
            let mmap = seg.mmap.as_mut().unwrap();
            mmap[payload_start..payload_start + 4].copy_from_slice(&0xFFFFu32.to_le_bytes());
        }
        seg.seal_pending_block(6).unwrap();
        seg.clear_pending();

        let bad = entry(900, block_off, in_block_off);
        let cold_err = seg.read_at_index(1, &bad, None).unwrap_err();

        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        test_hooks::reset_decompressions();
        let first_err = seg
            .read_at_index_with_hot_cache_after_probe(1, &bad, None, &mut hot, Some(&mut scratch))
            .unwrap_err();
        let second_err = seg
            .read_at_index_with_hot_cache_after_probe(1, &bad, None, &mut hot, Some(&mut scratch))
            .unwrap_err();

        assert_eq!(format!("{cold_err:?}"), format!("{first_err:?}"));
        assert_eq!(format!("{cold_err:?}"), format!("{second_err:?}"));
        assert_eq!(
            test_hooks::decompressions(),
            2,
            "rejected payloads must not be retained in the scan scratch"
        );
        assert_eq!(crate::cache::test_hooks::scan_fills(), 0);
    }

    #[test]
    fn test_scan_scratch_timestamp_mismatch_matches_cold_both_projections() {
        let (mut seg, _path) = make_segment("test_scan_mismatch_parity");
        let (block_off, first_off, second_off) = sealed_two_record_block(&mut seg);
        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let good_first = entry(100, block_off, first_off);

        // Populate the scratch with the block through a valid record first.
        seg.read_at_index_with_hot_cache_after_probe(
            1,
            &good_first,
            None,
            &mut hot,
            Some(&mut scratch),
        )
        .unwrap();

        let mismatched = entry(201, block_off, second_off);

        let cold_record_err = seg.read_at_index(1, &mismatched, None).unwrap_err();
        let scratch_record_err = seg
            .read_at_index_with_hot_cache_after_probe(
                1,
                &mismatched,
                None,
                &mut hot,
                Some(&mut scratch),
            )
            .unwrap_err();
        assert_eq!(
            format!("{cold_record_err:?}"),
            format!("{scratch_record_err:?}")
        );

        let mut length_scratch = ScanBlockCache::new();
        seg.read_record_data_len_with_hot_cache_after_probe(
            1,
            &good_first,
            None,
            &mut hot,
            Some(&mut length_scratch),
        )
        .unwrap();
        let cold_len_err = seg.read_record_data_len(1, &mismatched, None).unwrap_err();
        let scratch_len_err = seg
            .read_record_data_len_with_hot_cache_after_probe(
                1,
                &mismatched,
                None,
                &mut hot,
                Some(&mut length_scratch),
            )
            .unwrap_err();
        assert_eq!(format!("{cold_len_err:?}"), format!("{scratch_len_err:?}"));
    }

    #[test]
    fn test_scan_scratch_over_cap_matches_cold_both_projections() {
        let (mut seg, _path) = make_segment("test_scan_over_cap_parity");
        let (block_off, first_off) = seg.append_record(100, b"first", 6).unwrap();
        let second_rel = seg.pending_wrote_position;
        let (second_block, second_off) = seg.append_record(200, b"second", 6).unwrap();
        assert_eq!(block_off, second_block);

        // Corrupt only the second record's data_len to exceed the 4 MiB cap.
        let payload_start = seg.header_size as usize
            + block_off as usize
            + crate::block::BLOCK_HEADER_SIZE as usize;
        {
            let mmap = seg.mmap.as_mut().unwrap();
            let field = payload_start + second_rel as usize;
            mmap[field..field + 4]
                .copy_from_slice(&(u32::try_from(MAX_RECORD_DATA_SIZE).unwrap() + 1).to_le_bytes());
        }
        seg.seal_pending_block(6).unwrap();
        seg.clear_pending();

        let mut hot = HotBlockCache::new();
        let mut scratch = ScanBlockCache::new();
        let good_first = entry(100, block_off, first_off);
        seg.read_at_index_with_hot_cache_after_probe(
            1,
            &good_first,
            None,
            &mut hot,
            Some(&mut scratch),
        )
        .unwrap();

        let over_cap = entry(200, block_off, second_off);
        let cold_record_err = seg.read_at_index(1, &over_cap, None).unwrap_err();
        let scratch_record_err = seg
            .read_at_index_with_hot_cache_after_probe(
                1,
                &over_cap,
                None,
                &mut hot,
                Some(&mut scratch),
            )
            .unwrap_err();
        assert_eq!(
            format!("{cold_record_err:?}"),
            format!("{scratch_record_err:?}")
        );
        assert!(format!("{cold_record_err:?}").contains("4MiB"));

        let mut length_scratch = ScanBlockCache::new();
        seg.read_record_data_len_with_hot_cache_after_probe(
            1,
            &good_first,
            None,
            &mut hot,
            Some(&mut length_scratch),
        )
        .unwrap();
        let cold_len_err = seg.read_record_data_len(1, &over_cap, None).unwrap_err();
        let scratch_len_err = seg
            .read_record_data_len_with_hot_cache_after_probe(
                1,
                &over_cap,
                None,
                &mut hot,
                Some(&mut length_scratch),
            )
            .unwrap_err();
        assert_eq!(format!("{cold_len_err:?}"), format!("{scratch_len_err:?}"));
        assert!(format!("{cold_len_err:?}").contains("4MiB"));
    }

    fn sealed_two_record_block(seg: &mut DataSegment) -> (u64, u16, u16) {
        let (block_off, first_off) = seg.append_record(100, b"first", 6).unwrap();
        let (second_block, second_off) = seg.append_record(200, b"second", 6).unwrap();
        assert_eq!(block_off, second_block);
        seg.seal_pending_block(6).unwrap();
        seg.clear_pending();
        (block_off, first_off, second_off)
    }

    #[test]
    fn test_open_reads_data_after_extended_header() {
        let (mut seg, path) = make_segment("test_extended_header_data");
        let data = b"extended_header_record".to_vec();
        let (block_off, in_block_off) = seg.append_record(12345, &data, 6).unwrap();
        assert_eq!(block_off, 0);
        rewrite_segment_with_extended_header(&mut seg);
        drop(seg);

        let reopened = DataSegment::open(&path, 0, 1024 * 1024).unwrap();
        assert!(reopened.header_size > DATA_HEADER_SIZE);
        let entry = ReadIndexEntry {
            timestamp: 12345,
            block_offset: 0,
            in_block_offset: in_block_off,
        };
        let (ts, recovered) = reopened.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 12345);
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_idle_close_reopen_recovery() {
        let (mut seg, path) = make_segment("test_idle");
        let (block_off, in_block_off) = seg.append_record(7777, b"idle_test", 6).unwrap();
        assert!(seg.pending_block_offset.is_some());
        assert_eq!(block_flags(&seg, block_off), 0);

        // Idle-close preserves pending raw state.
        seg.idle_close(6).unwrap();
        assert!(seg.mmap.is_none());
        assert_eq!(seg.lifecycle, SegmentLifecycle::Closed);
        assert_eq!(seg.pending_block_offset, Some(block_off));

        // Reopen
        let seg2 = DataSegment::open(&path, 0, 1024 * 1024).unwrap();
        assert!(seg2.mmap.is_some());
        assert_eq!(seg2.lifecycle, SegmentLifecycle::OpenReady);
        assert_eq!(seg2.pending_block_offset, Some(block_off));
        assert_eq!(block_flags(&seg2, block_off), 0);
        let entry = ReadIndexEntry {
            timestamp: 7777,
            block_offset: block_off,
            in_block_offset: in_block_off,
        };
        let (ts, data) = seg2.read_at_index(1, &entry, None).unwrap();
        assert_eq!(ts, 7777);
        assert_eq!(data, b"idle_test");
    }

    #[test]
    fn test_reopen_preserves_multi_record_pending_state() {
        let (mut seg, path) = make_segment("test_multi_pending_reopen");
        let (block_off, first_in_block) = seg.append_record(8000, b"first", 6).unwrap();
        let (same_block, second_in_block) = seg.append_record(8001, b"second", 6).unwrap();
        assert_eq!(same_block, block_off);
        assert!(second_in_block > first_in_block);

        seg.idle_close(6).unwrap();
        let reopened = DataSegment::open(&path, 0, 1024 * 1024).unwrap();
        assert_eq!(reopened.pending_block_offset, Some(block_off));
        assert_eq!(reopened.pending_record_count, 2);

        let second = ReadIndexEntry {
            timestamp: 8001,
            block_offset: block_off,
            in_block_offset: second_in_block,
        };
        let (ts, data) = reopened.read_at_index(1, &second, None).unwrap();
        assert_eq!(ts, 8001);
        assert_eq!(data, b"second");
    }

    #[test]
    fn test_small_pending_append_writes_pending_and_core_state_with_single_validation() {
        use crate::bg::SegmentDirtySink;
        use crate::dataset::DataSetKey;
        use std::collections::VecDeque;
        use std::sync::{Arc, Mutex};

        let (mut seg, _path) = make_segment("test_pending_header_combined");
        let dataset = DataSetKey {
            name: "pending_header".into(),
            dataset_type: "data".into(),
        };
        let queue = Arc::new(Mutex::new(VecDeque::new()));
        seg.set_dirty_sink(Some(SegmentDirtySink::new(dataset, queue.clone())));

        crate::header::test_metrics::reset_state_layout_validations();
        let (block_off, in_block_off) = seg.append_record(1000, b"hello", 6).unwrap();
        assert_eq!((block_off, in_block_off), (0, 0));
        assert_eq!(
            crate::header::test_metrics::state_layout_validations(),
            1,
            "pending append should resolve the header layout once"
        );

        // Pending fields are written before core fields, and both land in the
        // same validated state region.
        let read = DataFileMetadata::read_from(seg.mmap.as_ref().unwrap()).unwrap();
        assert_eq!(read.pending_block_offset, block_off);
        assert_eq!(read.pending_wrote_position, seg.pending_wrote_position);
        assert_eq!(read.pending_record_count, seg.pending_record_count);
        assert_eq!(read.min_timestamp, 1000);
        assert_eq!(read.max_timestamp, 1000);
        assert_eq!(
            read.wrote_position,
            seg.header_size + seg.data_wrote_position
        );
        assert_eq!(read.record_count, seg.record_count);
        assert_eq!(read.total_uncompressed_size, seg.total_uncompressed_size);

        // Dirty is marked once, after the combined write.
        assert!(!seg.is_flushed);
        assert!(seg.queued_for_flush);
        assert_eq!(queue.lock().unwrap().len(), 1);
    }

    #[test]
    fn test_sync_does_not_seal() {
        let (mut seg, _path) = make_segment("test_sync");
        seg.append_record(3333, b"sync_test", 6).unwrap();
        assert!(seg.pending_block_offset.is_some());

        seg.sync().unwrap();
        // Pending should still be there
        assert!(seg.pending_block_offset.is_some());
    }

    #[test]
    fn test_ensure_open_after_close() {
        let (mut seg, _path) = make_segment("test_ensure");
        let (block_off, _) = seg.append_record(4444, b"ensure", 6).unwrap();
        seg.idle_close(6).unwrap();
        assert!(seg.mmap.is_none());

        seg.ensure_open(6).unwrap();
        assert!(seg.mmap.is_some());
        assert_eq!(seg.lifecycle, SegmentLifecycle::OpenReady);
        assert_eq!(seg.pending_block_offset, Some(block_off));
        assert_eq!(block_flags(&seg, block_off), 0);
    }

    #[test]
    fn test_permanent_close_retires_handle_and_is_safe_without_mapping() {
        let (mut seg, _path) = make_segment("test_permanent_close");
        seg.append_record(100, b"permanent", 6).unwrap();
        seg.permanent_close().unwrap();
        assert!(seg.mmap.is_none());
        assert_eq!(seg.lifecycle, SegmentLifecycle::Closed);
        assert!(
            matches!(seg.ensure_open(6), Err(TmslError::MmapError(_))),
            "permanently closed handle must not reopen"
        );
        // Repeating cleanup on an already-unmapped retired handle is safe.
        seg.permanent_close().unwrap();

        // A handle whose mapping was already released (for example, read-only
        // or idle-closed data) is also safe to permanently close.
        let (mut seg, _path) = make_segment("test_permanent_close_no_mmap");
        seg.idle_close(6).unwrap();
        assert!(seg.mmap.is_none());
        seg.permanent_close().unwrap();
        assert!(seg.mmap.is_none());
        assert_eq!(seg.lifecycle, SegmentLifecycle::Closed);
        assert!(matches!(seg.ensure_open(6), Err(TmslError::MmapError(_))));
    }

    fn entry(ts: i64, block_offset: u64, in_block_offset: u16) -> ReadIndexEntry {
        ReadIndexEntry {
            timestamp: ts,
            block_offset,
            in_block_offset,
        }
    }

    fn single_record_block_buffer(advertised_uncompressed: u32) -> Vec<u8> {
        let payload_size = 4u32;
        let mut buf = vec![0u8; crate::block::BLOCK_HEADER_SIZE as usize + payload_size as usize];
        buf[0..4].copy_from_slice(&payload_size.to_le_bytes());
        buf[4..6].copy_from_slice(
            &(BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD).to_le_bytes(),
        );
        buf[6..8].copy_from_slice(&1u16.to_le_bytes());
        buf[8..12].copy_from_slice(&advertised_uncompressed.to_le_bytes());
        buf
    }

    #[test]
    fn test_read_block_rejects_single_record_uncompressed_size_over_limit() {
        let over = (MAX_RECORD_DATA_SIZE
            + RECORD_HEADER_SIZE
            + crate::block::RECORD_OFFSET_UNIT_BYTES) as u32;
        let buf = single_record_block_buffer(over);

        let err = match read_block_payload(&buf, 0, 0, buf.len() as u64) {
            Ok(_) => panic!("expected over-limit single-record header to be rejected"),
            Err(err) => err,
        };
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
    }

    #[test]
    fn test_read_block_accepts_single_record_uncompressed_size_at_limit() {
        let at = (MAX_RECORD_DATA_SIZE + RECORD_HEADER_SIZE) as u32;
        let buf = single_record_block_buffer(at);

        assert!(read_block_payload(&buf, 0, 0, buf.len() as u64).is_ok());
    }

    #[test]
    fn test_read_rejects_block_outside_wrote_position() {
        let (mut seg, _path) = make_segment("read_reject_wrote_position");
        let (off, ib) = seg.append_record(1_000, b"payload", 6).unwrap();
        let idx = entry(1_000, off, ib);

        let saved = seg.data_wrote_position;
        seg.data_wrote_position = off;
        let err = seg.read_at_index(1, &idx, None).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
        seg.data_wrote_position = saved;
    }

    #[test]
    fn test_read_rejects_block_payload_out_of_bounds() {
        let (mut seg, _path) = make_segment("read_reject_payload_bounds");
        let (off, ib) = seg.append_record(1_001, b"payload", 6).unwrap();
        let idx = entry(1_001, off, ib);
        let hdr_pos = (seg.header_size + off) as usize;
        seg.mmap.as_mut().unwrap()[hdr_pos..hdr_pos + 4].copy_from_slice(&u32::MAX.to_le_bytes());

        let err = seg.read_at_index(1, &idx, None).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
    }

    #[test]
    fn test_read_rejects_record_timestamp_mismatch() {
        let (mut seg, _path) = make_segment("read_reject_ts_mismatch");
        let (off, ib) = seg.append_record(1_002, b"payload", 6).unwrap();
        let idx = entry(9_999, off, ib);

        let err = seg.read_at_index(1, &idx, None).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
    }

    #[test]
    fn test_length_rejects_record_timestamp_mismatch() {
        let (mut seg, _path) = make_segment("length_reject_ts_mismatch");
        let (off, ib) = seg.append_record(1_003, b"payload", 6).unwrap();
        let idx = entry(9_999, off, ib);

        let err = seg.read_record_data_len(1, &idx, None).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
    }

    #[test]
    fn test_read_rejects_compressed_uncompressed_size_mismatch() {
        let (mut seg, _path) = make_segment("read_reject_uncomp_mismatch");
        let data = vec![0u8; 300_000];
        let (off, ib) = seg.append_record(1_004, &data, 6).unwrap();
        let idx = entry(1_004, off, ib);
        let hdr_pos = (seg.header_size + off) as usize;
        let old_uncomp = read_u32_from_mmap(seg.mmap.as_ref().unwrap(), hdr_pos + 8);
        for delta in [-1i64, 1] {
            let advertised = (old_uncomp as i64 + delta) as u32;
            seg.mmap.as_mut().unwrap()[hdr_pos + 8..hdr_pos + 12]
                .copy_from_slice(&advertised.to_le_bytes());

            let err = seg.read_at_index(1, &idx, None).unwrap_err();
            assert!(
                matches!(
                    err,
                    TmslError::InvalidData(_) | TmslError::DecompressionError(_)
                ),
                "got {err:?}"
            );
        }
    }

    #[test]
    fn test_read_rejects_cached_compressed_size_mismatch() {
        let (mut seg, _path) = make_segment("read_reject_cache_size");
        let data = vec![0u8; 300_000];
        let (off, ib) = seg.append_record(1_005, &data, 6).unwrap();
        let idx = entry(1_005, off, ib);
        let hdr_pos = (seg.header_size + off) as usize;
        let uncomp = read_u32_from_mmap(seg.mmap.as_ref().unwrap(), hdr_pos + 8) as usize;
        let cache = BlockCache::new(4 * 1024 * 1024);
        cache.put(
            CacheKey::new(7, seg.file_offset, off),
            vec![0u8; uncomp - 1],
        );

        let err = seg.read_at_index(7, &idx, Some(&cache)).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
    }

    #[test]
    fn test_read_with_hot_cache_rejects_timestamp_mismatch() {
        let (mut seg, _path) = make_segment("hot_reject_ts_mismatch");
        let data = vec![0u8; 300_000];
        let (off, ib) = seg.append_record(1_006, &data, 6).unwrap();
        let cache = BlockCache::new(4 * 1024 * 1024);
        let mut hot = HotBlockCache::new();

        let good = entry(1_006, off, ib);
        seg.read_at_index_with_hot_cache(7, &good, Some(&cache), &mut hot)
            .unwrap();
        let bad = entry(1_007, off, ib);
        let err = seg
            .read_at_index_with_hot_cache(7, &bad, Some(&cache), &mut hot)
            .unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
    }

    #[test]
    fn test_length_rejects_cached_timestamp_mismatch() {
        let (mut seg, _path) = make_segment("length_reject_cache_ts");
        let data = vec![0u8; 300_000];
        let (off, ib) = seg.append_record(1_007, &data, 6).unwrap();
        let cache = BlockCache::new(4 * 1024 * 1024);
        let good = entry(1_007, off, ib);
        assert_eq!(
            seg.read_record_data_len(7, &good, Some(&cache)).unwrap(),
            data.len() as u32
        );
        let bad = entry(1_008, off, ib);
        let err = seg.read_record_data_len(7, &bad, Some(&cache)).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "got {err:?}");
    }

    #[test]
    fn test_ensure_data_capacity_propagates_io_errors() {
        let dir = temp_dir();
        let path = dir.join("capacity_io_error");
        let _ = fs::remove_file(&path);
        let mut seg = DataSegment::create(&path, 0, 1024 * 1024, 2 * 1024 * 1024).unwrap();
        fs::remove_file(&path).unwrap();

        let err = seg.ensure_data_capacity(u64::MAX).unwrap_err();
        assert!(!matches!(err, TmslError::SegmentFull), "got {err:?}");
        assert!(
            matches!(err, TmslError::Io(ref e) if e.kind() == std::io::ErrorKind::NotFound),
            "got {err:?}"
        );
    }

    #[test]
    fn test_single_record_zstd_payload_preserves_padding_and_checksum() {
        let (mut seg, _path) = make_segment("single_record_zstd_padding");
        // 12 + 262_133 = 262_145 -> stored span 262_148 with 3 zero padding bytes.
        let data = vec![0x5Au8; crate::block::BLOCK_MAX_SIZE as usize - 12 + 1];
        let (off, ib) = seg.append_record(4_200, &data, 6).unwrap();
        assert_eq!(ib, 0);
        assert_eq!(
            block_flags(&seg, off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD
        );

        let rec_span = record_stored_span(data.len()).unwrap();
        let hdr_pos = (seg.header_size + off) as usize;
        let mmap = seg.mmap.as_ref().unwrap();
        let hdr = BlockHeader::read_from(mmap, hdr_pos);
        assert_eq!(hdr.uncompressed_size as usize, rec_span);
        let payload_start = hdr_pos + crate::block::BLOCK_HEADER_SIZE as usize;
        let payload = &mmap[payload_start..payload_start + hdr.payload_size as usize];
        assert_ne!(
            payload[4] & 0x04,
            0,
            "written zstd frame must include checksum flag"
        );

        let decoded = zstd_decompress(payload).unwrap();
        let mut expected = Vec::with_capacity(rec_span);
        expected.extend_from_slice(&(data.len() as u32).to_le_bytes());
        expected.extend_from_slice(&4_200i64.to_le_bytes());
        expected.extend_from_slice(&data);
        expected.resize(rec_span, 0);
        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_single_record_deflate_block_roundtrip_and_padding() {
        let dir = temp_dir();
        let path = dir.join("single_record_deflate_padding");
        let _ = fs::remove_file(&path);
        let mut seg = DataSegment::create_with_compression(
            &path,
            0,
            2 * 1024 * 1024,
            2 * 1024 * 1024,
            6,
            COMPRESS_TYPE_DEFLATE,
        )
        .unwrap();
        // 12 + 300_001 = 300_013 -> stored span 300_016 with 3 zero padding bytes.
        let data = vec![0xCDu8; 300_001];
        let (off, ib) = seg.append_record(4_201, &data, 6).unwrap();
        assert_eq!(ib, 0);
        assert_eq!(
            block_flags(&seg, off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD
        );

        let rec_span = record_stored_span(data.len()).unwrap();
        let hdr_pos = (seg.header_size + off) as usize;
        let mmap = seg.mmap.as_ref().unwrap();
        let hdr = BlockHeader::read_from(mmap, hdr_pos);
        assert_eq!(hdr.uncompressed_size as usize, rec_span);
        let payload_start = hdr_pos + crate::block::BLOCK_HEADER_SIZE as usize;
        let payload = &mmap[payload_start..payload_start + hdr.payload_size as usize];
        let decoded = deflate_decompress(payload).unwrap();
        let mut expected = Vec::with_capacity(rec_span);
        expected.extend_from_slice(&(data.len() as u32).to_le_bytes());
        expected.extend_from_slice(&4_201i64.to_le_bytes());
        expected.extend_from_slice(&data);
        expected.resize(rec_span, 0);
        assert_eq!(decoded, expected);

        let idx = entry(4_201, off, ib);
        assert_eq!(seg.read_at_index(1, &idx, None).unwrap(), (4_201, data));
    }

    #[test]
    fn test_oversized_append_expanding_deflate_reuses_one_compression() {
        let dir = temp_dir();
        let path = dir.join("oversized_expand_deflate");
        let _ = fs::remove_file(&path);
        let initial_size = DATA_HEADER_SIZE + 256;
        let max_size = 8 * 1024 * 1024;
        let mut seg = DataSegment::create_with_compression(
            &path,
            0,
            initial_size,
            max_size,
            6,
            COMPRESS_TYPE_DEFLATE,
        )
        .unwrap();
        let data = incompressible_bytes(300 * 1024);

        let (off, ib) = seg.append_record_expanding(4_202, &data, 6).unwrap();
        assert_eq!(ib, 0);
        assert!(
            seg.file_size > initial_size,
            "deflate exclusive block must grow the segment"
        );
        assert_eq!(
            single_record_compressions(&seg),
            1,
            "prepared deflate payload must be compressed once across growth steps"
        );
        assert_eq!(
            block_flags(&seg, off),
            BLOCK_FLAG_SEALED | BLOCK_FLAG_COMPRESSED | BLOCK_FLAG_SINGLE_RECORD
        );

        let idx = entry(4_202, off, ib);
        assert_eq!(
            seg.read_at_index(1, &idx, None).unwrap(),
            (4_202, data.clone())
        );
        drop(seg);
        let reopened = DataSegment::open(&path, 0, max_size).unwrap();
        assert_eq!(
            reopened.read_at_index(1, &idx, None).unwrap(),
            (4_202, data)
        );
    }

    #[test]
    fn test_read_rejects_corrupted_zstd_checksum_at_exact_length() {
        let (mut seg, _path) = make_segment("read_reject_bad_zstd_checksum");
        let data = vec![0x5Au8; 300_000];
        let (off, ib) = seg.append_record(4_203, &data, 6).unwrap();
        let idx = entry(4_203, off, ib);

        let hdr_pos = (seg.header_size + off) as usize;
        let hdr = BlockHeader::read_from(seg.mmap.as_ref().unwrap(), hdr_pos);
        let payload_start = hdr_pos + crate::block::BLOCK_HEADER_SIZE as usize;
        let checksum_byte = payload_start + hdr.payload_size as usize - 1;
        seg.mmap.as_mut().unwrap()[checksum_byte] ^= 0xFF;

        let err = seg.read_at_index(1, &idx, None).unwrap_err();
        assert!(
            matches!(err, TmslError::DecompressionError(_)),
            "got {err:?}"
        );
    }

    #[test]
    fn test_read_rejects_deflate_uncompressed_size_mismatch() {
        let dir = temp_dir();
        let path = dir.join("read_reject_deflate_uncomp_mismatch");
        let _ = fs::remove_file(&path);
        let mut seg = DataSegment::create_with_compression(
            &path,
            0,
            1024 * 1024,
            1024 * 1024,
            6,
            COMPRESS_TYPE_DEFLATE,
        )
        .unwrap();
        let data = vec![0u8; 300_000];
        let (off, ib) = seg.append_record(4_204, &data, 6).unwrap();
        let idx = entry(4_204, off, ib);
        let hdr_pos = (seg.header_size + off) as usize;
        let old_uncomp = read_u32_from_mmap(seg.mmap.as_ref().unwrap(), hdr_pos + 8);
        for delta in [-1i64, 1] {
            let advertised = (old_uncomp as i64 + delta) as u32;
            seg.mmap.as_mut().unwrap()[hdr_pos + 8..hdr_pos + 12]
                .copy_from_slice(&advertised.to_le_bytes());

            let err = seg.read_at_index(1, &idx, None).unwrap_err();
            assert!(
                matches!(
                    err,
                    TmslError::InvalidData(_) | TmslError::DecompressionError(_)
                ),
                "deflate delta {delta}: got {err:?}"
            );
        }
    }

    #[test]
    fn test_multiple_records_read_all() {
        let dir = temp_dir();
        let path = dir.join("test_multi_read");
        let _ = fs::remove_file(&path);
        let mut seg = DataSegment::create(&path, 0, 1024 * 1024, 1024 * 1024).unwrap();

        let mut entries: Vec<ReadIndexEntry> = Vec::new();
        for i in 0..100 {
            let ts = 1_700_000_000 + i;
            let data = format!("record_{i}", i = i).into_bytes();
            let (block_off, in_block_off) = seg.append_record(ts, &data, 6).unwrap();
            entries.push(ReadIndexEntry {
                timestamp: ts,
                block_offset: block_off,
                in_block_offset: in_block_off,
            });
        }

        // Seal the last pending block
        seg.seal_pending_block(6).unwrap();
        seg.clear_pending();

        // Verify all records
        for (i, entry) in entries.iter().enumerate() {
            let (ts, data) = seg.read_at_index(1, entry, None).unwrap();
            assert_eq!(ts, 1_700_000_000 + i as i64);
            assert_eq!(data, format!("record_{i}", i = i).as_bytes());
        }
    }
}
