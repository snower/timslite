//! IndexSegment: single index file with memory-mapped entries and lifecycle management.
//!
//! Each index segment uses a compact 16-byte core entry
//! (timestamp: i64, block_offset_delta: u48, in_block_offset_units: u16),
//! followed by `index_data_size` custom bytes and zero padding to the runtime
//! `align_up(16 + index_data_size, 8)` stride.

use memmap2::MmapMut;
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::bg::{SegmentDirtySink, SegmentFlushTarget};
use crate::config::index_entry_stride;
use crate::error::{Result, TmslError};
use crate::header::{
    index_wrote_position_offset, write_index_wrote_position_at, write_index_wrote_position_to_mmap,
    IndexFileMetadata, FIXED_PREFIX_SIZE,
};
use crate::CompiledIndexFilter;

/// Deterministic decode instrumentation used by sparse-overwrite tests.
#[cfg(test)]
mod test_hooks {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static OLD_SLOT_DECODES: AtomicUsize = AtomicUsize::new(0);

    pub(super) fn reset_old_slot_decodes() {
        OLD_SLOT_DECODES.store(0, Ordering::SeqCst);
    }

    pub(super) fn old_slot_decodes() -> usize {
        OLD_SLOT_DECODES.load(Ordering::SeqCst)
    }

    pub(super) fn record_old_slot_decode() {
        OLD_SLOT_DECODES.fetch_add(1, Ordering::SeqCst);
    }
}

// ─── IndexEntry ──────────────────────────────────────────────────────────────

/// On-disk compact core size before custom bytes and alignment padding.
pub const INDEX_ENTRY_SIZE: usize = 16;

const TIMESTAMP_LEN: usize = 8;
const DELTA_OFFSET: usize = 8;
const DELTA_LEN: usize = 6;
const UNITS_OFFSET: usize = 14;
const UNITS_LEN: usize = 2;
const CUSTOM_OFFSET: usize = INDEX_ENTRY_SIZE;

/// Sentinel value for filler entry block_offset delta (no real data).
pub const BLOCK_OFFSET_FILLER: u64 = 0xFFFF_FFFF_FFFF_FFFF;
/// Sentinel value for filler entry in_block_offset (no real data).
pub const IN_BLOCK_OFFSET_FILLER: u16 = 0xFFFF;

/// All-ones u48 delta paired with `IN_BLOCK_OFFSET_FILLER` denotes a filler.
pub const BLOCK_OFFSET_DELTA_SENTINEL: u64 = 0x0000_FFFF_FFFF_FFFF;
/// Largest delta representable for a real (non-filler) entry.
pub const MAX_REAL_BLOCK_OFFSET_DELTA: u64 = 0x0000_FFFF_FFFF_FFFE;

fn read_u48_le(buf: &[u8]) -> u64 {
    let mut raw = [0u8; 8];
    raw[..DELTA_LEN].copy_from_slice(&buf[..DELTA_LEN]);
    u64::from_le_bytes(raw)
}

fn write_u48_le(buf: &mut [u8], value: u64) {
    let raw = value.to_le_bytes();
    buf[..DELTA_LEN].copy_from_slice(&raw[..DELTA_LEN]);
}

/// Validate the runtime stride against the configured custom width.
fn validate_entry_stride(entry_stride: usize, index_data_size: u32) -> Result<()> {
    let expected_stride = index_entry_stride(index_data_size)?;
    if entry_stride != expected_stride {
        return Err(TmslError::InvalidData(format!(
            "index entry stride {} does not match index_data_size {} (expected {})",
            entry_stride, index_data_size, expected_stride
        )));
    }
    Ok(())
}

/// How the custom region of a slot should be updated by a direct mmap write.
enum CustomWrite<'a> {
    /// Leave existing custom bytes untouched (real -> real without explicit data).
    Preserve,
    /// Zero custom bytes (new entries, filler/delete, resurrection).
    Zero,
    /// Replace custom bytes with an explicit payload.
    Explicit(&'a [u8]),
}

/// Write a prepared prefix plus custom/padding into one slot.
fn write_slot(
    slot: &mut [u8],
    prefix: &[u8; INDEX_ENTRY_SIZE],
    custom: CustomWrite<'_>,
    index_data_size: usize,
) {
    slot[..INDEX_ENTRY_SIZE].copy_from_slice(prefix);
    match custom {
        CustomWrite::Preserve => {
            slot[CUSTOM_OFFSET + index_data_size..].fill(0);
        }
        CustomWrite::Zero => {
            slot[CUSTOM_OFFSET..].fill(0);
        }
        CustomWrite::Explicit(bytes) => {
            debug_assert_eq!(bytes.len(), index_data_size);
            slot[CUSTOM_OFFSET..CUSTOM_OFFSET + index_data_size].copy_from_slice(bytes);
            slot[CUSTOM_OFFSET + index_data_size..].fill(0);
        }
    }
}

/// A single index entry in memory with an absolute logical block offset.
///
/// On disk the block offset is stored relative to the segment's immutable
/// `base_block_offset`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexEntry {
    pub timestamp: i64,
    pub block_offset: u64, // absolute logical offset relative to the data area start
    pub in_block_offset: u16, // 4-byte units relative to block payload start
}

impl IndexEntry {
    /// Validate and encode the fixed 16-byte prefix shared by every disk
    /// representation. The result lives on the stack so write paths can copy
    /// it directly into mmap without a temporary slot allocation.
    fn encode_prefix(&self, base_block_offset: u64) -> Result<[u8; INDEX_ENTRY_SIZE]> {
        let mut prefix = [0u8; INDEX_ENTRY_SIZE];
        prefix[..TIMESTAMP_LEN].copy_from_slice(&self.timestamp.to_le_bytes());

        if self.is_filler() {
            write_u48_le(
                &mut prefix[DELTA_OFFSET..DELTA_OFFSET + DELTA_LEN],
                BLOCK_OFFSET_DELTA_SENTINEL,
            );
            prefix[UNITS_OFFSET..UNITS_OFFSET + UNITS_LEN]
                .copy_from_slice(&IN_BLOCK_OFFSET_FILLER.to_le_bytes());
            return Ok(prefix);
        }

        if self.in_block_offset == IN_BLOCK_OFFSET_FILLER {
            return Err(TmslError::InvalidData(format!(
                "real index entry at timestamp {} cannot use the in-block sentinel",
                self.timestamp
            )));
        }
        if self.block_offset == BLOCK_OFFSET_FILLER {
            return Err(TmslError::InvalidData(format!(
                "real index entry at timestamp {} cannot use the block-offset sentinel",
                self.timestamp
            )));
        }
        let delta = self
            .block_offset
            .checked_sub(base_block_offset)
            .ok_or_else(|| {
                TmslError::InvalidData(format!(
                    "index entry block_offset {} is below segment base {}",
                    self.block_offset, base_block_offset
                ))
            })?;
        if delta > MAX_REAL_BLOCK_OFFSET_DELTA {
            return Err(TmslError::InvalidData(format!(
                "index entry block_offset delta {} exceeds real max {:#X}",
                delta, MAX_REAL_BLOCK_OFFSET_DELTA
            )));
        }

        write_u48_le(&mut prefix[DELTA_OFFSET..DELTA_OFFSET + DELTA_LEN], delta);
        prefix[UNITS_OFFSET..UNITS_OFFSET + UNITS_LEN]
            .copy_from_slice(&self.in_block_offset.to_le_bytes());
        Ok(prefix)
    }

    /// Serialize an entry into its runtime-stride on-disk representation.
    ///
    /// `custom_bytes` must be exactly `index_data_size` long. Filler entries
    /// always write a zero custom region.
    pub fn to_bytes_for_disk(
        &self,
        base_block_offset: u64,
        entry_stride: usize,
        index_data_size: u32,
        custom_bytes: &[u8],
    ) -> Result<Vec<u8>> {
        validate_entry_stride(entry_stride, index_data_size)?;
        if custom_bytes.len() != index_data_size as usize {
            return Err(TmslError::InvalidData(format!(
                "index custom bytes length {} does not match index_data_size {}",
                custom_bytes.len(),
                index_data_size
            )));
        }

        let prefix = self.encode_prefix(base_block_offset)?;
        #[cfg(test)]
        super::test_hooks::record_slot_buffer_encoding();
        let mut buf = vec![0u8; entry_stride];
        buf[..INDEX_ENTRY_SIZE].copy_from_slice(&prefix);
        if self.is_filler() {
            // Custom region and padding stay zero for fillers/deletes.
            return Ok(buf);
        }
        buf[CUSTOM_OFFSET..CUSTOM_OFFSET + index_data_size as usize].copy_from_slice(custom_bytes);
        Ok(buf)
    }

    /// Validate the stride and fixed prefix without materializing the full slot
    /// or its implicit zero custom region.
    ///
    /// Callers keep the filler short-circuit; a real entry is rejected with the
    /// same stride then prefix errors as [`Self::to_bytes_for_disk`].
    pub(crate) fn validate_slot_prefix(
        &self,
        base_block_offset: u64,
        entry_stride: usize,
        index_data_size: u32,
    ) -> Result<()> {
        validate_entry_stride(entry_stride, index_data_size)?;
        self.encode_prefix(base_block_offset).map(|_| ())
    }

    /// Parse an entry from its runtime-stride on-disk representation.
    pub fn from_bytes_for_disk(
        buf: &[u8],
        base_block_offset: u64,
        entry_stride: usize,
        index_data_size: u32,
    ) -> Result<Self> {
        Self::decode_slot(buf, base_block_offset, entry_stride, index_data_size, false)
            .map(|(entry, _)| entry)
    }

    fn decode_slot(
        buf: &[u8],
        base_block_offset: u64,
        entry_stride: usize,
        index_data_size: u32,
        capture_custom: bool,
    ) -> Result<(Self, Option<Vec<u8>>)> {
        #[cfg(test)]
        test_hooks::record_old_slot_decode();
        validate_entry_stride(entry_stride, index_data_size)?;
        if buf.len() != entry_stride {
            return Err(TmslError::InvalidData(format!(
                "index entry buffer length {} does not match stride {}",
                buf.len(),
                entry_stride
            )));
        }

        let custom_len = index_data_size as usize;
        let padding = &buf[CUSTOM_OFFSET + custom_len..];
        if padding.iter().any(|byte| *byte != 0) {
            return Err(TmslError::InvalidData(
                "index entry alignment padding must be zero".into(),
            ));
        }

        let timestamp = i64::from_le_bytes(buf[..TIMESTAMP_LEN].try_into().unwrap());
        let delta = read_u48_le(&buf[DELTA_OFFSET..DELTA_OFFSET + DELTA_LEN]);
        let units = u16::from_le_bytes(
            buf[UNITS_OFFSET..UNITS_OFFSET + UNITS_LEN]
                .try_into()
                .unwrap(),
        );

        if delta == BLOCK_OFFSET_DELTA_SENTINEL {
            if units != IN_BLOCK_OFFSET_FILLER {
                return Err(TmslError::InvalidData(format!(
                    "index entry at timestamp {} has an unpaired filler delta",
                    timestamp
                )));
            }
            let custom =
                capture_custom.then(|| buf[CUSTOM_OFFSET..CUSTOM_OFFSET + custom_len].to_vec());
            return Ok((
                Self::new(timestamp, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER),
                custom,
            ));
        }
        if units == IN_BLOCK_OFFSET_FILLER {
            return Err(TmslError::InvalidData(format!(
                "index entry at timestamp {} has an unpaired filler in-block offset",
                timestamp
            )));
        }
        let block_offset = base_block_offset.checked_add(delta).ok_or_else(|| {
            TmslError::InvalidData(format!(
                "index block offset base {} + delta {} overflows",
                base_block_offset, delta
            ))
        })?;
        if block_offset == BLOCK_OFFSET_FILLER {
            return Err(TmslError::InvalidData(format!(
                "index entry at timestamp {} decodes to the block-offset sentinel",
                timestamp
            )));
        }
        let custom =
            capture_custom.then(|| buf[CUSTOM_OFFSET..CUSTOM_OFFSET + custom_len].to_vec());
        Ok((Self::new(timestamp, block_offset, units), custom))
    }

    /// Create a new entry.
    pub fn new(timestamp: i64, block_offset: u64, in_block_offset: u16) -> Self {
        Self {
            timestamp,
            block_offset,
            in_block_offset,
        }
    }

    /// Check if this entry is a filler (sentinel) entry.
    pub fn is_filler(&self) -> bool {
        self.block_offset == BLOCK_OFFSET_FILLER && self.in_block_offset == IN_BLOCK_OFFSET_FILLER
    }
}

// ─── IndexSegment ────────────────────────────────────────────────────────────

/// A single index file, memory-mapped for fast read/write.
///
/// Index entries are written sequentially and never modified after sealing.
/// Entries are sorted by timestamp within a segment.
pub struct IndexSegment {
    /// Path to this segment file.
    pub path: std::path::PathBuf,
    /// The timestamp of the first entry in this segment.
    pub start_timestamp: i64,
    /// Immutable base block offset used by the relative on-disk codec.
    pub base_block_offset: u64,
    /// Immutable per-entry custom byte count.
    pub index_data_size: u32,
    /// Runtime entry stride: align_up(16 + index_data_size, 8).
    pub entry_stride: usize,
    /// Maximum number of entries this segment can hold.
    pub entries_capacity: usize,
    /// Number of entries written so far.
    pub wrote_count: usize,
    /// Memory-mapped data. None = closed/unmapped.
    pub mmap: Option<MmapMut>,
    /// Whether this segment is sealed.
    pub sealed: bool,
    pub is_flushed: bool,
    pub queued_for_flush: bool,
    /// Current actual file size (grows with expansion).
    pub current_file_size: u64,
    /// Expansion upper limit (= segment_size, immutable).
    pub max_file_size: u64,
    /// Physical byte offset where index entries start in this file.
    pub header_size: u64,
    dirty_sink: Option<SegmentDirtySink>,
    /// Foreground mapping access time while this segment is open.
    last_accessed_at: std::sync::Mutex<Instant>,
    /// Test hook to simulate a mapping failure after `set_len` succeeds.
    #[cfg(test)]
    fail_next_resize_remap: bool,
    /// Test hook to drop the mapping before resize like Windows does.
    #[cfg(test)]
    fail_next_resize_remap_dropping_mapping: bool,
    /// Test hook to simulate a sync failure before the mapping is released.
    #[cfg(test)]
    fail_next_sync: bool,
}

/// Internal resize failure. `closed_meta` is present only when a resize
/// dropped the mapping before failing, carrying the locally captured Closed
/// metadata for the caller to publish through the segment directory.
pub(crate) struct IndexSegmentResizeError {
    pub(crate) error: TmslError,
    pub(crate) closed_meta: Option<Box<IndexSegmentMeta>>,
}

impl From<TmslError> for IndexSegmentResizeError {
    fn from(error: TmslError) -> Self {
        Self {
            error,
            closed_meta: None,
        }
    }
}

impl From<std::io::Error> for IndexSegmentResizeError {
    fn from(error: std::io::Error) -> Self {
        Self::from(TmslError::from(error))
    }
}

impl std::fmt::Debug for IndexSegmentResizeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexSegmentResizeError")
            .field("error", &self.error)
            .field("closed_meta", &self.closed_meta.is_some())
            .finish()
    }
}

impl std::fmt::Display for IndexSegmentResizeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

pub(crate) type IndexResizeResult<T> = std::result::Result<T, IndexSegmentResizeError>;

pub(crate) fn capacity_for_file_size(
    file_size: u64,
    header_size: u64,
    stride: usize,
) -> Result<usize> {
    let stride = stride as u64;
    if file_size < header_size || (file_size - header_size) < stride {
        return Err(TmslError::InvalidData(format!(
            "index file size {} cannot hold header {} plus one {}-byte entry",
            file_size, header_size, stride
        )));
    }
    Ok(((file_size - header_size) / stride) as usize)
}

/// Normalize a configured maximum index file size to the aligned immutable
/// `file_size` persisted in segment headers. Creation applies the same
/// rounding so configured sizes need not be exact multiples of the stride.
pub(crate) fn aligned_max_file_size(
    configured_max_file_size: u64,
    header_size: u64,
    stride: usize,
) -> Result<u64> {
    let max_entries_capacity =
        capacity_for_file_size(configured_max_file_size, header_size, stride)?;
    Ok(header_size + max_entries_capacity as u64 * stride as u64)
}

fn validate_index_file(
    mmap: &[u8],
    expected_start_timestamp: Option<i64>,
    expected_index_data_size: Option<u32>,
    expected_max_file_size: Option<u64>,
    index_continuous: bool,
) -> Result<(IndexFileMetadata, usize, Option<i64>, Option<i64>)> {
    let metadata = IndexFileMetadata::read_from(mmap)?;
    if let Some(expected) = expected_start_timestamp {
        if metadata.file_offset != expected {
            return Err(TmslError::InvalidData(format!(
                "index segment header start {} does not match file name start {}",
                metadata.file_offset, expected
            )));
        }
    }
    if let Some(expected) = expected_index_data_size {
        if metadata.index_data_size != expected {
            return Err(TmslError::InvalidData(format!(
                "index segment index_data_size {} does not match dataset {}",
                metadata.index_data_size, expected
            )));
        }
    }
    let header_size = metadata.header_size;
    let stride = index_entry_stride(metadata.index_data_size)?;
    if let Some(configured_max_file_size) = expected_max_file_size {
        let expected_file_size =
            aligned_max_file_size(configured_max_file_size, header_size, stride)?;
        if metadata.file_size != expected_file_size {
            return Err(TmslError::InvalidData(format!(
                "index file_size {} does not match aligned dataset maximum {} (configured {})",
                metadata.file_size, expected_file_size, configured_max_file_size
            )));
        }
    }
    let actual_file_size = mmap.len() as u64;
    if index_continuous && actual_file_size > metadata.file_size {
        return Err(TmslError::InvalidData(format!(
            "index file length {} exceeds immutable file_size {}",
            actual_file_size, metadata.file_size
        )));
    }
    // Sparse backfill may grow the physical file past the immutable nominal
    // `file_size`; it still has to stay entry-aligned and encompass
    // `wrote_position`.
    let entries_capacity = capacity_for_file_size(actual_file_size, header_size, stride)?;
    if !(actual_file_size - header_size).is_multiple_of(stride as u64) {
        return Err(TmslError::InvalidData(format!(
            "index file length {} is not aligned to {}-byte entries",
            actual_file_size, stride
        )));
    }
    if metadata.wrote_position < header_size {
        return Err(TmslError::InvalidData(format!(
            "index wrote_position {} is below header {}",
            metadata.wrote_position, header_size
        )));
    }
    let entry_area_used = metadata.wrote_position - header_size;
    if !entry_area_used.is_multiple_of(stride as u64) {
        return Err(TmslError::InvalidData(format!(
            "index wrote_position {} is not aligned to {}-byte entries",
            metadata.wrote_position, stride
        )));
    }
    let wrote_count = (entry_area_used / stride as u64) as usize;
    if wrote_count > entries_capacity {
        return Err(TmslError::InvalidData(format!(
            "index wrote_count {} exceeds file capacity {}",
            wrote_count, entries_capacity
        )));
    }

    let mut last_timestamp = None;
    let mut first_timestamp = None;
    for i in 0..wrote_count {
        let pos = header_size as usize + i * stride;
        let end = pos + stride;
        if end > mmap.len() {
            return Err(TmslError::InvalidData(format!(
                "index entry {i} at {pos} is beyond file bounds"
            )));
        }
        let entry = IndexEntry::from_bytes_for_disk(
            &mmap[pos..end],
            metadata.base_block_offset,
            stride,
            metadata.index_data_size,
        )
        .map_err(|e| TmslError::InvalidData(format!("index segment entry {i} malformed: {e}")))?;
        if index_continuous {
            if let Some(start) = expected_start_timestamp {
                // i128 keeps segment boundaries near i64::MAX representable
                // while still rejecting out-of-range slot timestamps.
                let expected = start as i128 + i as i128;
                if entry.timestamp as i128 != expected {
                    return Err(TmslError::InvalidData(format!(
                        "continuous index entry {i} timestamp {} does not match segment start {} slot grid position {}",
                        entry.timestamp, start, expected
                    )));
                }
            }
        } else if let Some(previous) = last_timestamp {
            if entry.timestamp <= previous {
                return Err(TmslError::InvalidData(format!(
                    "non-continuous index entry {i} timestamp {} is not strictly greater than previous timestamp {}",
                    entry.timestamp, previous
                )));
            }
        }
        if i == 0 {
            first_timestamp = Some(entry.timestamp);
        }
        last_timestamp = Some(entry.timestamp);
    }
    if let (Some(expected_start), Some(first)) = (expected_start_timestamp, first_timestamp) {
        if index_continuous {
            if first != expected_start {
                return Err(TmslError::InvalidData(format!(
                    "index segment first entry timestamp {} does not match segment start {}",
                    first, expected_start
                )));
            }
        } else if first < expected_start {
            return Err(TmslError::InvalidData(format!(
                "sparse index segment first entry timestamp {} is below segment start {}",
                first, expected_start
            )));
        }
    }

    Ok((metadata, wrote_count, first_timestamp, last_timestamp))
}

struct ExclusiveFileCleanup {
    path: PathBuf,
    armed: bool,
}

impl Drop for ExclusiveFileCleanup {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl IndexSegment {
    /// Create a new index segment file at `base_dir/{start_timestamp}`.
    pub fn create(
        base_dir: &Path,
        start_timestamp: i64,
        initial_size: u64,
        max_file_size: u64,
        base_block_offset: u64,
        index_data_size: u32,
    ) -> Result<Self> {
        Self::create_with_compression(
            base_dir,
            start_timestamp,
            initial_size,
            max_file_size,
            6,
            crate::compress::COMPRESS_TYPE_ZSTD,
            base_block_offset,
            index_data_size,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_with_compression(
        base_dir: &Path,
        start_timestamp: i64,
        initial_size: u64,
        max_file_size: u64,
        compress_level: u8,
        compress_type: u8,
        base_block_offset: u64,
        index_data_size: u32,
    ) -> Result<Self> {
        Self::create_internal(
            base_dir,
            start_timestamp,
            initial_size,
            max_file_size,
            compress_level,
            compress_type,
            base_block_offset,
            index_data_size,
            false,
        )
    }

    /// Create a segment that must not already exist. Used for sparse preludes and
    /// prelude segments so a failed preparation can never overwrite a file.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_exclusive_with_compression(
        base_dir: &Path,
        start_timestamp: i64,
        initial_size: u64,
        max_file_size: u64,
        compress_level: u8,
        compress_type: u8,
        base_block_offset: u64,
        index_data_size: u32,
    ) -> Result<Self> {
        Self::create_internal(
            base_dir,
            start_timestamp,
            initial_size,
            max_file_size,
            compress_level,
            compress_type,
            base_block_offset,
            index_data_size,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn create_internal(
        base_dir: &Path,
        start_timestamp: i64,
        initial_size: u64,
        max_file_size: u64,
        compress_level: u8,
        compress_type: u8,
        base_block_offset: u64,
        index_data_size: u32,
        exclusive: bool,
    ) -> Result<Self> {
        crate::compress::validate_compress_type(compress_type)?;
        if base_block_offset == BLOCK_OFFSET_FILLER {
            return Err(TmslError::InvalidData(
                "index segment base block offset cannot be the filler sentinel".into(),
            ));
        }
        let stride = index_entry_stride(index_data_size)?;
        let metadata = IndexFileMetadata::create_default(
            start_timestamp,
            max_file_size,
            compress_level,
            compress_type,
            base_block_offset,
            index_data_size,
        );
        let header_size = metadata.header_size;
        if initial_size < header_size + stride as u64 {
            return Err(TmslError::InvalidData(format!(
                "initial index segment size {} cannot hold header {} plus one {}-byte entry",
                initial_size, header_size, stride
            )));
        }
        let entries_capacity = capacity_for_file_size(initial_size, header_size, stride)?;
        let max_file_size = aligned_max_file_size(max_file_size, header_size, stride)?;
        let file_size = header_size + entries_capacity as u64 * stride as u64;

        let file_name = format!("{:020}", start_timestamp);
        let path = base_dir.join(&file_name);
        std::fs::create_dir_all(base_dir)?;

        let mut cleanup = ExclusiveFileCleanup {
            path: path.clone(),
            armed: false,
        };
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        if exclusive {
            options.create_new(true);
        } else {
            options.create(true).truncate(true);
        }
        let file = options.open(&path)?;
        if exclusive {
            cleanup.armed = true;
        }
        file.set_len(file_size)?;
        let mut mmap = unsafe { MmapMut::map_mut(&file)? };

        // Recompute with the aligned immutable maximum.
        let mut metadata = metadata;
        metadata.file_size = max_file_size;
        metadata.write_to(&mut mmap);
        metadata.sync(&mut mmap)?;
        cleanup.armed = false;

        Ok(Self {
            path,
            start_timestamp,
            base_block_offset,
            index_data_size,
            entry_stride: stride,
            entries_capacity,
            wrote_count: 0,
            mmap: Some(mmap),
            sealed: false,
            is_flushed: true,
            queued_for_flush: false,
            current_file_size: file_size,
            max_file_size,
            header_size,
            dirty_sink: None,
            last_accessed_at: std::sync::Mutex::new(Instant::now()),
            #[cfg(test)]
            fail_next_resize_remap: false,
            #[cfg(test)]
            fail_next_resize_remap_dropping_mapping: false,
            #[cfg(test)]
            fail_next_sync: false,
        })
    }

    /// Open an existing index segment by path.
    pub fn open(
        path: &Path,
        start_timestamp: i64,
        max_file_size: u64,
        index_data_size: u32,
    ) -> Result<Self> {
        Self::open_with_continuous(path, start_timestamp, max_file_size, index_data_size, false)
    }

    /// Open an existing index segment and validate its layout for the given mode.
    pub(crate) fn open_with_continuous(
        path: &Path,
        start_timestamp: i64,
        max_file_size: u64,
        index_data_size: u32,
        index_continuous: bool,
    ) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let mmap = unsafe { MmapMut::map_mut(&file)? };
        let (metadata, wrote_count, _, _) = validate_index_file(
            &mmap,
            Some(start_timestamp),
            Some(index_data_size),
            Some(max_file_size),
            index_continuous,
        )?;
        let header_size = metadata.header_size;
        let stride = index_entry_stride(metadata.index_data_size)?;
        let actual_file_size = mmap.len() as u64;
        let entries_capacity = capacity_for_file_size(actual_file_size, header_size, stride)?;
        let max_file_size = aligned_max_file_size(max_file_size, header_size, stride)?;

        Ok(Self {
            path: path.to_path_buf(),
            start_timestamp,
            base_block_offset: metadata.base_block_offset,
            index_data_size,
            entry_stride: stride,
            entries_capacity,
            wrote_count,
            mmap: Some(mmap),
            sealed: false,
            is_flushed: true,
            queued_for_flush: false,
            current_file_size: actual_file_size,
            max_file_size,
            header_size,
            dirty_sink: None,
            last_accessed_at: std::sync::Mutex::new(Instant::now()),
            #[cfg(test)]
            fail_next_resize_remap: false,
            #[cfg(test)]
            fail_next_resize_remap_dropping_mapping: false,
            #[cfg(test)]
            fail_next_sync: false,
        })
    }

    /// Append an index entry to the segment.
    pub fn append_entry(&mut self, entry: &IndexEntry) -> Result<()> {
        self.append_entry_with_index_data(entry, None)
    }

    /// Append an index entry with an optional explicit custom region.
    ///
    /// `index_data` must be exactly `index_data_size` bytes when present.
    /// `None` writes zeros; filler entries always write zeros.
    pub(crate) fn append_entry_with_index_data(
        &mut self,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
    ) -> Result<()> {
        if self.wrote_count >= self.entries_capacity {
            self.sealed = true;
            return Err(TmslError::SegmentFull);
        }
        if let Some(bytes) = index_data {
            if bytes.len() != self.index_data_size as usize {
                return Err(TmslError::InvalidData(format!(
                    "index custom bytes length {} does not match index_data_size {}",
                    bytes.len(),
                    self.index_data_size
                )));
            }
        }
        // Validate and encode before obtaining mmap so invalid entries fail
        // without touching the slot or wrote_count, even when the segment is closed.
        let prefix = entry.encode_prefix(self.base_block_offset)?;
        let custom = if entry.is_filler() {
            CustomWrite::Zero
        } else if let Some(bytes) = index_data {
            CustomWrite::Explicit(bytes)
        } else {
            CustomWrite::Zero
        };
        let mmap = self
            .mmap
            .as_mut()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;

        let pos = self.header_size as usize + self.wrote_count * self.entry_stride;
        let end = pos + self.entry_stride;
        if end > mmap.len() {
            return Err(TmslError::InvalidData(format!(
                "index entry position {}..{} exceeds file length {}",
                pos,
                end,
                mmap.len()
            )));
        }
        // Validate the header state field before publishing the slot. The
        // locator rejects fields outside the reserved header area, so corrupted
        // metadata cannot make the field overlap the slot we are about to write.
        let wrote_position_offset = index_wrote_position_offset(&*mmap)?;
        write_slot(
            &mut mmap[pos..end],
            &prefix,
            custom,
            self.index_data_size as usize,
        );
        self.wrote_count += 1;

        let abs_pos = self.header_size + self.wrote_count as u64 * self.entry_stride as u64;
        write_index_wrote_position_at(mmap, wrote_position_offset, abs_pos);

        self.mark_dirty();
        Ok(())
    }

    /// Validate an entry for sparse insertion without materializing a full slot.
    ///
    /// Validation order mirrors the previous encode-then-insert path: explicit
    /// custom length, runtime stride, fixed prefix, then insert position. The
    /// returned prefix is written directly into the shifted mmap slot.
    fn prepare_entry_slot_insert(
        &self,
        entry_index: usize,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
    ) -> Result<[u8; INDEX_ENTRY_SIZE]> {
        if let Some(bytes) = index_data {
            if bytes.len() != self.index_data_size as usize {
                return Err(TmslError::InvalidData(format!(
                    "index custom bytes length {} does not match index_data_size {}",
                    bytes.len(),
                    self.index_data_size
                )));
            }
        }
        validate_entry_stride(self.entry_stride, self.index_data_size)?;
        let prefix = entry.encode_prefix(self.base_block_offset)?;
        if entry_index > self.wrote_count {
            return Err(TmslError::InvalidData(format!(
                "index insert position {entry_index} exceeds wrote_count {}",
                self.wrote_count
            )));
        }
        Ok(prefix)
    }

    /// Insert a validated entry at `entry_index` via one fixed-prefix slot write.
    ///
    /// All fallible validation and capacity preparation happen before any slot
    /// is moved. Growth is capped at the nominal maximum capacity.
    pub(crate) fn insert_entry_slot_at(
        &mut self,
        entry_index: usize,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
    ) -> IndexResizeResult<()> {
        let prefix = self.prepare_entry_slot_insert(entry_index, entry, index_data)?;
        if self.wrote_count >= self.max_entries_capacity()? {
            return Err(TmslError::SegmentFull.into());
        }
        self.ensure_min_capacity(self.wrote_count + 1)?;
        self.insert_prepared_entry_slot(entry_index, entry, &prefix, index_data)?;
        Ok(())
    }

    /// Insert a validated entry into a sparse segment, growing the physical
    /// file past the nominal maximum by `growth_slots` complete slots when
    /// needed. The growth increment is applied relative to the current physical
    /// capacity.
    pub(crate) fn insert_entry_slot_at_growing(
        &mut self,
        entry_index: usize,
        entry: &IndexEntry,
        index_data: Option<&[u8]>,
        growth_slots: u64,
    ) -> IndexResizeResult<()> {
        let prefix = self.prepare_entry_slot_insert(entry_index, entry, index_data)?;
        if self.wrote_count >= self.entries_capacity {
            let needed = self
                .wrote_count
                .checked_add(1)
                .ok_or_else(|| TmslError::InvalidData("index segment capacity overflow".into()))?;
            let target = self
                .entries_capacity
                .checked_add(usize::try_from(growth_slots.max(1)).map_err(|_| {
                    TmslError::InvalidData(
                        "sparse index growth step exceeds addressable capacity".into(),
                    )
                })?)
                .ok_or_else(|| TmslError::InvalidData("index segment capacity overflow".into()))?
                .max(needed);
            // All fallible preparation happens before any slot is moved.
            self.resize_to_capacity(target)?;
        }
        self.insert_prepared_entry_slot(entry_index, entry, &prefix, index_data)?;
        Ok(())
    }

    /// Shift later slots and write a prepared prefix plus custom region without
    /// allocating a temporary full slot buffer. `prepare_entry_slot_insert` has
    /// already validated the prefix, custom length and insert position.
    fn insert_prepared_entry_slot(
        &mut self,
        entry_index: usize,
        entry: &IndexEntry,
        prefix: &[u8; INDEX_ENTRY_SIZE],
        index_data: Option<&[u8]>,
    ) -> Result<()> {
        let stride = self.entry_stride;
        let index_data_size = self.index_data_size as usize;
        let custom = if entry.is_filler() {
            CustomWrite::Zero
        } else if let Some(bytes) = index_data {
            CustomWrite::Explicit(bytes)
        } else {
            CustomWrite::Zero
        };
        let move_start = self.header_size as usize + entry_index * stride;
        let move_end = self.header_size as usize + self.wrote_count * stride;
        let mmap = self
            .mmap
            .as_mut()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        mmap.copy_within(move_start..move_end, move_start + stride);
        write_slot(
            &mut mmap[move_start..move_start + stride],
            prefix,
            custom,
            index_data_size,
        );
        self.wrote_count += 1;
        let abs_pos = self.header_size + self.wrote_count as u64 * stride as u64;
        write_index_wrote_position_to_mmap(mmap, abs_pos)?;
        self.mark_dirty();
        Ok(())
    }

    /// Insert an already encoded slot at `entry_index`, shifting later full slots
    /// (including custom bytes and padding) to the right. Growth is capped at the
    /// nominal maximum capacity.
    pub(crate) fn insert_raw_slot_at(&mut self, entry_index: usize, bytes: &[u8]) -> Result<()> {
        self.validate_raw_slot_insert(entry_index, bytes)?;
        if self.wrote_count >= self.max_entries_capacity()? {
            return Err(TmslError::SegmentFull);
        }
        // Expansion is the only fallible preparation step; it happens before
        // any slot is moved.
        self.ensure_min_capacity(self.wrote_count + 1)
            .map_err(|failure| failure.error)?;
        self.insert_raw_slot_assuming_capacity(entry_index, bytes)
    }

    /// Insert a raw slot into a sparse segment, growing the physical file past
    /// the nominal maximum by `growth_slots` complete slots when needed. The
    /// growth increment is applied relative to the current physical capacity.
    pub(crate) fn insert_raw_slot_at_growing(
        &mut self,
        entry_index: usize,
        bytes: &[u8],
        growth_slots: u64,
    ) -> Result<()> {
        self.validate_raw_slot_insert(entry_index, bytes)?;
        if self.wrote_count >= self.entries_capacity {
            let needed = self
                .wrote_count
                .checked_add(1)
                .ok_or_else(|| TmslError::InvalidData("index segment capacity overflow".into()))?;
            let target = self
                .entries_capacity
                .checked_add(usize::try_from(growth_slots.max(1)).map_err(|_| {
                    TmslError::InvalidData(
                        "sparse index growth step exceeds addressable capacity".into(),
                    )
                })?)
                .ok_or_else(|| TmslError::InvalidData("index segment capacity overflow".into()))?
                .max(needed);
            // All fallible preparation happens before any slot is moved.
            self.resize_to_capacity(target)
                .map_err(|failure| failure.error)?;
        }
        self.insert_raw_slot_assuming_capacity(entry_index, bytes)
    }

    fn validate_raw_slot_insert(&self, entry_index: usize, bytes: &[u8]) -> Result<()> {
        if bytes.len() != self.entry_stride {
            return Err(TmslError::InvalidData(format!(
                "index slot length {} does not match stride {}",
                bytes.len(),
                self.entry_stride
            )));
        }
        if entry_index > self.wrote_count {
            return Err(TmslError::InvalidData(format!(
                "index insert position {entry_index} exceeds wrote_count {}",
                self.wrote_count
            )));
        }
        Ok(())
    }

    /// Shift and store a slot; the caller must have validated bounds and made
    /// sure `entries_capacity > wrote_count`.
    fn insert_raw_slot_assuming_capacity(
        &mut self,
        entry_index: usize,
        bytes: &[u8],
    ) -> Result<()> {
        let stride = self.entry_stride;
        let move_start = self.header_size as usize + entry_index * stride;
        let move_end = self.header_size as usize + self.wrote_count * stride;
        let mmap = self
            .mmap
            .as_mut()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        mmap.copy_within(move_start..move_end, move_start + stride);
        mmap[move_start..move_start + stride].copy_from_slice(bytes);
        self.wrote_count += 1;
        let abs_pos = self.header_size + self.wrote_count as u64 * stride as u64;
        write_index_wrote_position_to_mmap(mmap, abs_pos)?;
        self.mark_dirty();
        Ok(())
    }

    /// Append a raw slot prepared by another segment with the same layout.
    pub(crate) fn append_raw_slot(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() != self.entry_stride {
            return Err(TmslError::InvalidData(format!(
                "index slot length {} does not match stride {}",
                bytes.len(),
                self.entry_stride
            )));
        }
        if self.wrote_count >= self.max_entries_capacity()? {
            return Err(TmslError::SegmentFull);
        }
        self.ensure_min_capacity(self.wrote_count + 1)
            .map_err(|failure| failure.error)?;
        let pos = self.header_size as usize + self.wrote_count * self.entry_stride;
        let end = pos + self.entry_stride;
        let mmap = self
            .mmap
            .as_mut()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        mmap[pos..end].copy_from_slice(bytes);
        self.wrote_count += 1;
        let abs_pos = self.header_size + self.wrote_count as u64 * self.entry_stride as u64;
        write_index_wrote_position_to_mmap(mmap, abs_pos)?;
        self.mark_dirty();
        Ok(())
    }

    /// Read only the timestamp of a slot when the mmap is already open.
    pub(crate) fn read_timestamp_at_index(&self, entry_index: usize) -> Option<i64> {
        if entry_index >= self.wrote_count {
            return None;
        }
        let mmap = self.mmap.as_ref()?;
        let pos = self.entry_pos(entry_index);
        Self::read_timestamp_at_pos(mmap, pos)
    }

    pub(crate) fn first_timestamp_cached(&self) -> Option<i64> {
        self.read_timestamp_at_index(0)
    }

    /// Expand the segment file by doubling (up to max_file_size).
    /// Unmaps → set_len → remaps → recalculates entries_capacity.
    pub fn expand(&mut self) -> Result<()> {
        self.expand_with_resize().map_err(|failure| failure.error)
    }

    /// Scoped growth entry point that preserves locally captured Closed
    /// metadata when the mapping was dropped before a failed resize.
    pub(crate) fn expand_with_resize(&mut self) -> IndexResizeResult<()> {
        let current_capacity =
            capacity_for_file_size(self.current_file_size, self.header_size, self.entry_stride)?;
        let max_capacity =
            capacity_for_file_size(self.max_file_size, self.header_size, self.entry_stride)?;
        let doubled = self.current_file_size.saturating_mul(2);
        let target_capacity = capacity_for_file_size(
            doubled.max(self.header_size + self.entry_stride as u64),
            self.header_size,
            self.entry_stride,
        )?
        .max(current_capacity + 1)
        .min(max_capacity);
        if target_capacity <= current_capacity {
            return Err(TmslError::InvalidData(format!(
                "index segment already at max_file_size ({})",
                self.max_file_size
            ))
            .into());
        }
        self.expand_to_capacity(target_capacity)
    }

    /// Grow the file to at least `target_capacity` entries. The previous mmap is
    /// only replaced after the new mapping succeeds. Capped at `max_file_size`.
    pub(crate) fn expand_to_capacity(&mut self, target_capacity: usize) -> IndexResizeResult<()> {
        let current_capacity =
            capacity_for_file_size(self.current_file_size, self.header_size, self.entry_stride)?;
        let max_capacity =
            capacity_for_file_size(self.max_file_size, self.header_size, self.entry_stride)?;
        if target_capacity <= current_capacity {
            return Ok(());
        }
        if target_capacity > max_capacity {
            return Err(TmslError::InvalidData(format!(
                "index segment capacity {target_capacity} exceeds max_file_size ({})",
                self.max_file_size
            ))
            .into());
        }
        self.resize_to_capacity(target_capacity)
    }

    /// Resize the mmap-backed file to `target_capacity` entries. This is
    /// intentionally uncapped: callers enforce the nominal maximum when needed.
    ///
    /// The physical length is only ever extended, never shrunk, so a file grown
    /// by an earlier partial attempt is reused. On Windows a live mapping blocks
    /// extending the file, so the previous view is dropped before `set_len` and
    /// recovery is lazy (`ensure_open` remaps later). On Unix the previous view
    /// is kept until the new mapping succeeds, so a failed remap leaves the
    /// segment usable. Entry counts and capacity are only published once the new
    /// mapping exists, so a failed remap leaves the logical state untouched.
    fn resize_to_capacity(&mut self, target_capacity: usize) -> IndexResizeResult<()> {
        let current_capacity =
            capacity_for_file_size(self.current_file_size, self.header_size, self.entry_stride)?;
        if target_capacity <= current_capacity {
            return Ok(());
        }
        let target_capacity_u64 = u64::try_from(target_capacity)
            .map_err(|_| TmslError::InvalidData("index segment capacity overflow".into()))?;
        let entry_stride = u64::try_from(self.entry_stride)
            .map_err(|_| TmslError::InvalidData("index entry stride overflow".into()))?;
        let entry_bytes = target_capacity_u64
            .checked_mul(entry_stride)
            .ok_or_else(|| TmslError::InvalidData("index segment capacity overflow".into()))?;
        let target = self
            .header_size
            .checked_add(entry_bytes)
            .ok_or_else(|| TmslError::InvalidData("index segment file size overflow".into()))?;

        let file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        let actual = file.metadata()?.len();
        // Reuse (and never shrink) a file already enlarged by a failed attempt.
        let target = target.max(actual);

        // Windows rejects extending a file while a mapped view of it is live.
        // Capture Closed metadata locally before dropping the view, matching
        // idle-close publication; it is discarded on a successful resize.
        #[cfg(test)]
        let drop_mapping_before_resize = self.fail_next_resize_remap_dropping_mapping;
        #[cfg(not(test))]
        let drop_mapping_before_resize = false;
        #[cfg(test)]
        {
            self.fail_next_resize_remap_dropping_mapping = false;
        }
        let mut unmapped_meta = None;
        if self.mmap.is_some() && (cfg!(windows) || drop_mapping_before_resize) {
            if let Some(previous) = self.mmap.as_ref() {
                previous.flush()?;
            }
            let first_timestamp = self.first_timestamp_cached();
            let last_timestamp = self.last_timestamp_cached();
            self.mmap = None;
            unmapped_meta = Some(IndexSegmentMeta::new_with_timestamp_range(
                self.path.clone(),
                self.start_timestamp,
                self.entries_capacity,
                self.wrote_count,
                self.header_size,
                self.base_block_offset,
                self.index_data_size,
                first_timestamp,
                last_timestamp,
            ));
        }

        let resize_result: Result<()> = (|| {
            if target != actual {
                file.set_len(target)?;
            }
            #[cfg(test)]
            if self.fail_next_resize_remap {
                self.fail_next_resize_remap = false;
                return Err(TmslError::MmapError("injected index remap failure".into()));
            }
            let new_mmap = unsafe { MmapMut::map_mut(&file)? };
            // Publish the new mapping and bookkeeping only after it exists. On
            // Unix a failed remap left the previous view in place; on Windows it
            // is lazily recovered. The enlarged aligned file is reused next time.
            self.mmap = Some(new_mmap);
            self.current_file_size = target;
            self.entries_capacity =
                capacity_for_file_size(target, self.header_size, self.entry_stride)?;
            self.mark_dirty();
            Ok(())
        })();
        match resize_result {
            Ok(()) => Ok(()),
            Err(error) => {
                let closed_meta = if self.mmap.is_none() {
                    unmapped_meta
                } else {
                    None
                };
                Err(IndexSegmentResizeError {
                    error,
                    closed_meta: closed_meta.map(Box::new),
                })
            }
        }
    }

    pub(crate) fn max_entries_capacity(&self) -> Result<usize> {
        capacity_for_file_size(self.max_file_size, self.header_size, self.entry_stride)
    }

    /// Ensure the physical file can hold at least `required` entries.
    pub(crate) fn ensure_min_capacity(&mut self, required: usize) -> IndexResizeResult<()> {
        let current_capacity =
            capacity_for_file_size(self.current_file_size, self.header_size, self.entry_stride)?;
        if required <= current_capacity {
            return Ok(());
        }
        let max_capacity = self.max_entries_capacity()?;
        if required > max_capacity {
            return Err(TmslError::InvalidData(format!(
                "index segment needs {required} entries but max capacity is {max_capacity}"
            ))
            .into());
        }
        let doubled = current_capacity.saturating_mul(2).max(required);
        self.expand_to_capacity(doubled.min(max_capacity))
    }

    /// Seal the segment.
    pub fn seal(&mut self) -> Result<()> {
        // Mark as full in header (wrote_position and record_count already updated via append_entry)
        self.sealed = true;
        Ok(())
    }

    // ─── Query operations ────────────────────────────────────────────────

    fn entry_pos(&self, entry_index: usize) -> usize {
        self.header_size as usize + entry_index * self.entry_stride
    }

    /// Direct lookup: O(1) for continuous mode.
    /// Checks if target_ts is within [start_timestamp, start_timestamp + wrote_count - 1],
    /// directly calculates the entry position, reads and validates the timestamp.
    pub fn direct_lookup(&self, target_ts: i64) -> Option<IndexEntry> {
        let mmap = self.mmap.as_ref()?;
        // i128: a segment materialized to i64::MAX has end_ts beyond i64.
        let end_ts = self.start_timestamp as i128 + self.wrote_count as i128;
        if (target_ts as i128) < self.start_timestamp as i128 || (target_ts as i128) >= end_ts {
            return None;
        }
        let entry_index = (target_ts - self.start_timestamp) as usize;
        let pos = self.entry_pos(entry_index);
        let ts = Self::read_timestamp_at_pos(mmap, pos)?;
        if ts != target_ts {
            return None; // Defensive: should never happen in continuous mode
        }
        Self::read_entry_at_pos(
            mmap,
            pos,
            self.base_block_offset,
            self.entry_stride,
            self.index_data_size,
        )
    }

    fn read_timestamp_at_pos(mmap: &[u8], pos: usize) -> Option<i64> {
        if pos + TIMESTAMP_LEN > mmap.len() {
            return None;
        }
        Some(i64::from_le_bytes(
            mmap[pos..pos + TIMESTAMP_LEN].try_into().ok()?,
        ))
    }

    fn read_entry_at_pos(
        mmap: &[u8],
        pos: usize,
        base_block_offset: u64,
        entry_stride: usize,
        index_data_size: u32,
    ) -> Option<IndexEntry> {
        if pos + entry_stride > mmap.len() {
            return None;
        }
        IndexEntry::from_bytes_for_disk(
            &mmap[pos..pos + entry_stride],
            base_block_offset,
            entry_stride,
            index_data_size,
        )
        .ok()
    }

    /// Binary search: find the first entry with timestamp >= target_ts.
    pub fn lower_bound(&self, target_ts: i64) -> usize {
        let mmap = self.mmap.as_ref().expect("index segment must be open");
        let (mut lo, mut hi) = (0usize, self.wrote_count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let pos = self.entry_pos(mid);
            let ts = Self::read_timestamp_at_pos(mmap, pos).unwrap_or(i64::MAX);
            if ts < target_ts {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Continuous-safe lower_bound: O(1) direct calculation in continuous mode,
    /// falls back to binary search for non-continuous mode.
    pub fn lower_bound_cs(&self, target_ts: i64, index_continuous: bool) -> usize {
        if !index_continuous {
            return self.lower_bound(target_ts);
        }
        if self.wrote_count == 0 {
            return 0;
        }
        if target_ts < self.start_timestamp {
            return 0;
        }
        let end_ts = self.start_timestamp as i128 + self.wrote_count as i128;
        if (target_ts as i128) >= end_ts {
            return self.wrote_count;
        }
        (target_ts - self.start_timestamp) as usize
    }

    /// Binary search: find the first entry with timestamp > target_ts.
    pub fn upper_bound(&self, target_ts: i64) -> usize {
        let mmap = self.mmap.as_ref().expect("index segment must be open");
        let (mut lo, mut hi) = (0usize, self.wrote_count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let pos = self.entry_pos(mid);
            let ts = Self::read_timestamp_at_pos(mmap, pos).unwrap_or(i64::MAX);
            if ts <= target_ts {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Continuous-safe upper_bound: O(1) direct calculation in continuous mode,
    /// falls back to binary search for non-continuous mode.
    pub fn upper_bound_cs(&self, target_ts: i64, index_continuous: bool) -> usize {
        if !index_continuous {
            return self.upper_bound(target_ts);
        }
        if self.wrote_count == 0 {
            return 0;
        }
        if target_ts < self.start_timestamp {
            return 0;
        }
        let end_ts = self.start_timestamp as i128 + self.wrote_count as i128;
        if (target_ts as i128) >= end_ts {
            return self.wrote_count;
        }
        // i128: target_ts may be i64::MAX.
        let next = (target_ts as i128 + 1 - self.start_timestamp as i128) as usize;
        next.min(self.wrote_count)
    }

    /// Exact match: find entry with timestamp == target_ts.
    pub fn find_exact(&self, target_ts: i64) -> Option<IndexEntry> {
        let mmap = self.mmap.as_ref()?;
        if self.wrote_count == 0 {
            return None;
        }
        let (mut lo, mut hi) = (0usize, self.wrote_count - 1);
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            let pos = self.entry_pos(mid);
            let ts = Self::read_timestamp_at_pos(mmap, pos)?;
            match ts.cmp(&target_ts) {
                std::cmp::Ordering::Equal => {
                    return Self::read_entry_at_pos(
                        mmap,
                        pos,
                        self.base_block_offset,
                        self.entry_stride,
                        self.index_data_size,
                    );
                }
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => {
                    if mid == 0 {
                        break;
                    }
                    hi = mid - 1;
                }
            }
        }
        None
    }

    /// Binary search: find entry index with timestamp == target_ts.
    /// Returns Some(entry_index) if found, None otherwise.
    pub fn find_entry_index(&self, target_ts: i64) -> Option<usize> {
        let mmap = self.mmap.as_ref()?;
        if self.wrote_count == 0 {
            return None;
        }
        let (mut lo, mut hi) = (0usize, self.wrote_count - 1);
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            let pos = self.entry_pos(mid);
            let ts = Self::read_timestamp_at_pos(mmap, pos)?;
            match ts.cmp(&target_ts) {
                std::cmp::Ordering::Equal => return Some(mid),
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => {
                    if mid == 0 {
                        break;
                    }
                    hi = mid - 1;
                }
            }
        }
        None
    }

    /// Continuous-safe exact match: O(1) direct_lookup in continuous mode,
    /// falls back to binary search for non-continuous mode.
    pub fn find_exact_cs(&self, target_ts: i64, index_continuous: bool) -> Option<IndexEntry> {
        if index_continuous {
            self.direct_lookup(target_ts)
        } else {
            self.find_exact(target_ts)
        }
    }

    /// Continuous-safe find entry index: O(1) direct calculation in continuous mode,
    /// falls back to binary search for non-continuous mode.
    pub fn find_entry_index_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
        wrote_count: Option<usize>,
    ) -> Option<usize> {
        if index_continuous {
            let wc = wrote_count.unwrap_or(self.wrote_count);
            if wc == 0 {
                return None;
            }
            let end_ts = self.start_timestamp as i128 + wc as i128;
            if (target_ts as i128) >= self.start_timestamp as i128 && (target_ts as i128) < end_ts {
                let entry_index = (target_ts - self.start_timestamp) as usize;
                // Validate that the entry exists (in case mmap has different data)
                if let Some(mmap) = self.mmap.as_ref() {
                    let pos = self.entry_pos(entry_index);
                    let ts = Self::read_timestamp_at_pos(mmap, pos)?;
                    if ts == target_ts {
                        return Some(entry_index);
                    }
                }
            }
            None
        } else {
            self.find_entry_index(target_ts)
        }
    }

    pub(crate) fn find_entry_index_and_entry_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
        wrote_count: Option<usize>,
    ) -> Option<(usize, IndexEntry)> {
        self.find_entry_index_and_custom_cs(target_ts, index_continuous, wrote_count, false, false)
            .map(|(entry_index, entry, _)| (entry_index, entry))
    }

    /// Locate the exact slot for `target_ts`, returning its entry index and
    /// runtime-stride byte position without decoding the slot.
    ///
    /// This is the shared locator for exact reads: continuous mode is O(1),
    /// sparse mode binary-searches the materialized prefix. Malformed timestamp
    /// reads are a miss; slot decoding and custom-region handling stay with the
    /// caller.
    fn find_slot_position(
        &self,
        mmap: &[u8],
        target_ts: i64,
        index_continuous: bool,
        wrote_count: Option<usize>,
    ) -> Option<(usize, usize)> {
        if index_continuous {
            let wc = wrote_count.unwrap_or(self.wrote_count);
            if wc == 0 {
                return None;
            }
            let end_ts = self.start_timestamp as i128 + wc as i128;
            if (target_ts as i128) < self.start_timestamp as i128 || (target_ts as i128) >= end_ts {
                return None;
            }
            let entry_index = (target_ts - self.start_timestamp) as usize;
            let pos = self.entry_pos(entry_index);
            let ts = Self::read_timestamp_at_pos(mmap, pos)?;
            if ts != target_ts {
                return None;
            }
            Some((entry_index, pos))
        } else {
            if self.wrote_count == 0 {
                return None;
            }
            let (mut lo, mut hi) = (0usize, self.wrote_count - 1);
            while lo <= hi {
                let mid = lo + (hi - lo) / 2;
                let pos = self.entry_pos(mid);
                let ts = Self::read_timestamp_at_pos(mmap, pos)?;
                match ts.cmp(&target_ts) {
                    std::cmp::Ordering::Equal => return Some((mid, pos)),
                    std::cmp::Ordering::Less => lo = mid + 1,
                    std::cmp::Ordering::Greater => {
                        if mid == 0 {
                            break;
                        }
                        hi = mid - 1;
                    }
                }
            }
            None
        }
    }

    /// Find one exact visible slot whose custom region satisfies `filter`.
    ///
    /// The slot is decoded once and only a successfully decoded non-filler
    /// entry evaluates the filter. Malformed or filler slots are a miss, which
    /// matches the existing exact-lookup paths. The custom bytes are borrowed
    /// from the same validated slot, so the point lookup neither re-reads the
    /// core fields nor takes a second mmap borrow for the filter.
    pub(crate) fn find_entry_with_index_filter_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
        filter: &CompiledIndexFilter,
    ) -> Option<IndexEntry> {
        let mmap = self.mmap.as_ref()?;
        let (_, pos) = self.find_slot_position(mmap, target_ts, index_continuous, None)?;
        if pos + self.entry_stride > mmap.len() {
            return None;
        }
        let slot = &mmap[pos..pos + self.entry_stride];
        let (entry, _) = IndexEntry::decode_slot(
            slot,
            self.base_block_offset,
            self.entry_stride,
            self.index_data_size,
            false,
        )
        .ok()?;
        if entry.is_filler() {
            return None;
        }
        let custom_end = CUSTOM_OFFSET + self.index_data_size as usize;
        filter
            .matches(entry.timestamp, &slot[CUSTOM_OFFSET..custom_end])
            .then_some(entry)
    }

    /// Find one exact slot and optionally copy its custom region.
    ///
    /// This is the shared per-slot lookup; the old entry-only path requests no
    /// copy so ordinary reads do not allocate custom bytes.
    fn find_entry_index_and_custom_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
        wrote_count: Option<usize>,
        capture_custom: bool,
        visible_only: bool,
    ) -> Option<(usize, IndexEntry, Option<Vec<u8>>)> {
        let mmap = self.mmap.as_ref()?;
        let (entry_index, pos) =
            self.find_slot_position(mmap, target_ts, index_continuous, wrote_count)?;
        if pos + self.entry_stride > mmap.len() {
            return None;
        }
        // A visible-only lookup decodes the slot once without allocating the
        // custom region, then copies it only for a real entry.
        let (entry, custom) = IndexEntry::decode_slot(
            &mmap[pos..pos + self.entry_stride],
            self.base_block_offset,
            self.entry_stride,
            self.index_data_size,
            capture_custom && !visible_only,
        )
        .ok()?;
        let custom = if capture_custom && visible_only && !entry.is_filler() {
            let start = pos + CUSTOM_OFFSET;
            Some(mmap[start..start + self.index_data_size as usize].to_vec())
        } else {
            custom
        };
        Some((entry_index, entry, custom))
    }

    /// Evaluate `filter` against the borrowed custom region of an exact slot
    /// while an outer segment read lock is already held.
    ///
    /// The filter width contract is validated against this segment before any
    /// slot access; missing, filler or malformed slots are misses, matching the
    /// existing exact filter lookup.
    pub(crate) fn matches_index_filter_at_exact_slot_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
        filter: &CompiledIndexFilter,
    ) -> Result<bool> {
        filter.validate_size(self.index_data_size)?;
        if self.mmap.is_none() {
            return Err(TmslError::MmapError("index segment closed".into()));
        }
        Ok(self
            .find_entry_with_index_filter_cs(target_ts, index_continuous, filter)
            .is_some())
    }

    /// Evaluate `filter` against the borrowed custom region of a known slot
    /// index while an outer segment read lock is already held.
    ///
    /// Returns `Ok(None)` when the slot index is stale (out of range or no
    /// longer holds `target_ts`) so callers can fall back to an exact lookup.
    /// The filter width is validated before any slot access. A matching slot
    /// that is malformed, a filler, or does not satisfy the filter is a miss.
    pub(crate) fn matches_index_filter_at_slot_index_cs(
        &self,
        entry_index: usize,
        target_ts: i64,
        filter: &CompiledIndexFilter,
    ) -> Result<Option<bool>> {
        filter.validate_size(self.index_data_size)?;
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        if entry_index >= self.wrote_count
            || self.read_timestamp_at_index(entry_index) != Some(target_ts)
        {
            return Ok(None);
        }
        let pos = self.entry_pos(entry_index);
        let Some(slot_end) = pos.checked_add(self.entry_stride) else {
            return Ok(Some(false));
        };
        let Some(slot) = mmap.get(pos..slot_end) else {
            return Ok(Some(false));
        };
        let Ok((entry, _)) = IndexEntry::decode_slot(
            slot,
            self.base_block_offset,
            self.entry_stride,
            self.index_data_size,
            false,
        ) else {
            return Ok(Some(false));
        };
        if entry.is_filler() {
            return Ok(Some(false));
        }
        let custom_end = CUSTOM_OFFSET + self.index_data_size as usize;
        Ok(Some(filter.matches(
            entry.timestamp,
            &slot[CUSTOM_OFFSET..custom_end],
        )))
    }

    /// Copy the custom index region for an exact slot while an outer segment
    /// read lock is already held.
    ///
    /// The slot is located and validated from the current mapping; a missing
    /// or malformed slot is an error instead of silently returning zero bytes.
    pub(crate) fn exact_slot_index_data_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
    ) -> Result<Vec<u8>> {
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        let (_, pos) = self
            .find_slot_position(mmap, target_ts, index_continuous, None)
            .ok_or_else(|| {
                TmslError::InvalidData(format!(
                    "index entry at timestamp {} is missing from segment",
                    target_ts
                ))
            })?;
        if pos + self.entry_stride > mmap.len() {
            return Err(TmslError::InvalidData(format!(
                "index entry at timestamp {} is beyond segment bounds",
                target_ts
            )));
        }
        let slot = &mmap[pos..pos + self.entry_stride];
        IndexEntry::decode_slot(
            slot,
            self.base_block_offset,
            self.entry_stride,
            self.index_data_size,
            false,
        )?;
        let custom_start = pos + CUSTOM_OFFSET;
        let custom_end = custom_start + self.index_data_size as usize;
        Ok(mmap[custom_start..custom_end].to_vec())
    }

    /// Copy the custom index region for a known slot index while an outer
    /// segment read lock is already held, but only when the slot still holds
    /// `target_ts`.
    ///
    /// Returns `Ok(None)` when the slot index is stale (out of range or points
    /// at another timestamp), avoiding out-of-bounds access and letting the
    /// caller fall back to exact lookup. A matching but malformed slot remains
    /// an error.
    pub(crate) fn index_data_at_slot_index_cs(
        &self,
        entry_index: usize,
        target_ts: i64,
    ) -> Result<Option<Vec<u8>>> {
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        if entry_index >= self.wrote_count
            || self.read_timestamp_at_index(entry_index) != Some(target_ts)
        {
            return Ok(None);
        }
        let pos = self.entry_pos(entry_index);
        if pos + self.entry_stride > mmap.len() {
            return Err(TmslError::InvalidData(format!(
                "index entry at timestamp {} is beyond segment bounds",
                target_ts
            )));
        }
        let slot = &mmap[pos..pos + self.entry_stride];
        IndexEntry::decode_slot(
            slot,
            self.base_block_offset,
            self.entry_stride,
            self.index_data_size,
            false,
        )?;
        let custom_start = pos + CUSTOM_OFFSET;
        let custom_end = custom_start + self.index_data_size as usize;
        Ok(Some(mmap[custom_start..custom_end].to_vec()))
    }

    /// Find one exact slot together with a copy of its custom region.
    pub(crate) fn find_entry_with_index_data_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
    ) -> Option<(IndexEntry, Vec<u8>)> {
        self.find_entry_index_and_custom_cs(target_ts, index_continuous, None, true, false)
            .map(|(_, entry, custom)| (entry, custom.unwrap_or_default()))
    }

    /// Find one exact visible (non-filler) slot and copy its custom region.
    ///
    /// Filler slots are skipped without allocating their custom bytes.
    pub(crate) fn find_visible_entry_with_index_data_cs(
        &self,
        target_ts: i64,
        index_continuous: bool,
    ) -> Option<(IndexEntry, Vec<u8>)> {
        self.find_entry_index_and_custom_cs(target_ts, index_continuous, None, true, true)
            .and_then(|(_, entry, custom)| {
                (!entry.is_filler()).then(|| (entry, custom.unwrap_or_default()))
            })
    }

    /// Overwrite an entry at the given index. Only valid for open segments.
    ///
    /// A real → real overwrite preserves the existing custom region. Delete
    /// (real/filler → filler) and reinsertion (filler → real) clear/initialize
    /// it. The complete slot is encoded and validated before mmap mutation.
    pub fn overwrite_entry(&mut self, entry_index: usize, new_entry: &IndexEntry) -> Result<()> {
        self.overwrite_entry_with_index_data(entry_index, new_entry, None)
            .map(|_| ())
    }

    /// Overwrite a slot, optionally replacing its custom region.
    ///
    /// `None` preserves a real slot's existing bytes and zeros a delete or
    /// filler -> real reinsertion. `Some` must match `index_data_size` and is
    /// written verbatim for real entries. Filler targets always write zeros.
    /// Returns the previous entry.
    pub(crate) fn overwrite_entry_with_index_data(
        &mut self,
        entry_index: usize,
        new_entry: &IndexEntry,
        index_data: Option<&[u8]>,
    ) -> Result<IndexEntry> {
        if entry_index >= self.wrote_count {
            return Err(TmslError::InvalidData(format!(
                "entry index {} out of range [0, {})",
                entry_index, self.wrote_count
            )));
        }
        self.validate_custom_bytes(index_data)?;
        let pos = self.entry_pos(entry_index);
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        if pos + self.entry_stride > mmap.len() {
            return Err(TmslError::InvalidData(format!(
                "index entry {entry_index} at {pos} is beyond file bounds"
            )));
        }
        let (old_entry, _) = IndexEntry::decode_slot(
            &mmap[pos..pos + self.entry_stride],
            self.base_block_offset,
            self.entry_stride,
            self.index_data_size,
            false,
        )?;
        self.write_entry_using_decoded_old(entry_index, new_entry, index_data, old_entry)?;
        Ok(old_entry)
    }

    /// Replace an existing sparse (non-continuous) slot in one exclusive borrow.
    ///
    /// The target is decoded exactly once during the exact lookup; that decoded
    /// entry decides the no-op case and, on an overwrite, the custom-region
    /// handling without a second decode. A missing timestamp, including a slot
    /// that fails to decode, yields `Ok(None)` and leaves the mmap untouched.
    pub(crate) fn overwrite_sparse_entry_if_present(
        &mut self,
        new_entry: &IndexEntry,
        index_data: Option<&[u8]>,
    ) -> Result<Option<IndexEntry>> {
        self.validate_custom_bytes(index_data)?;
        let Some((entry_index, old_entry)) =
            self.find_entry_index_and_entry_cs(new_entry.timestamp, false, None)
        else {
            return Ok(None);
        };
        if old_entry == *new_entry && index_data.is_none() {
            return Ok(Some(old_entry));
        }
        self.write_entry_using_decoded_old(entry_index, new_entry, index_data, old_entry)?;
        Ok(Some(old_entry))
    }

    /// Validate an explicit custom region against this segment's configured
    /// width without touching the mmap.
    fn validate_custom_bytes(&self, index_data: Option<&[u8]>) -> Result<()> {
        if let Some(bytes) = index_data {
            if bytes.len() != self.index_data_size as usize {
                return Err(TmslError::InvalidData(format!(
                    "index custom bytes length {} does not match index_data_size {}",
                    bytes.len(),
                    self.index_data_size
                )));
            }
        }
        Ok(())
    }

    /// Commit a full slot write, reusing the already-decoded `old_entry` to
    /// decide custom-region handling instead of decoding the slot again.
    /// Callers must validate `entry_index` and `index_data` first; encoding
    /// still happens before the mutable mmap borrow so a failure leaves the
    /// complete slot untouched.
    fn write_entry_using_decoded_old(
        &mut self,
        entry_index: usize,
        new_entry: &IndexEntry,
        index_data: Option<&[u8]>,
        old_entry: IndexEntry,
    ) -> Result<()> {
        let custom = if new_entry.is_filler() {
            CustomWrite::Zero
        } else if let Some(bytes) = index_data {
            CustomWrite::Explicit(bytes)
        } else if old_entry.is_filler() {
            CustomWrite::Zero
        } else {
            // Preserve the existing region in place without copying it out.
            CustomWrite::Preserve
        };
        // Validate and encode before taking the mutable mmap so invalid entries
        // leave the complete slot untouched.
        let prefix = new_entry.encode_prefix(self.base_block_offset)?;
        let pos = self.entry_pos(entry_index);
        let mmap = self
            .mmap
            .as_mut()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        if pos + self.entry_stride > mmap.len() {
            return Err(TmslError::InvalidData(format!(
                "index entry {entry_index} at {pos} is beyond file bounds"
            )));
        }
        write_slot(
            &mut mmap[pos..pos + self.entry_stride],
            &prefix,
            custom,
            self.index_data_size as usize,
        );
        // No header update needed — record_count stays the same
        self.mark_dirty();
        Ok(())
    }

    /// Prepare an in-place whole custom-region update for an existing real slot.
    ///
    /// `old_entry` must be the already-decoded entry for `entry_index`; the
    /// caller's exact lookup has validated the slot, so this does not re-decode
    /// it. The optional input length is validated before touching the mmap.
    /// The returned guard holds the exclusive segment borrow so no remap can
    /// occur before [`IndexDataUpdateGuard::commit`]. It borrows the input
    /// custom bytes instead of copying them; `commit` writes them later.
    pub(crate) fn prepare_index_data_update<'a>(
        &'a mut self,
        entry_index: usize,
        old_entry: IndexEntry,
        index_data: Option<&'a [u8]>,
    ) -> Result<IndexDataUpdateGuard<'a>> {
        self.validate_prepared_target(entry_index, old_entry)?;
        if let Some(bytes) = index_data {
            if bytes.len() != self.index_data_size as usize {
                return Err(TmslError::InvalidData(format!(
                    "index custom bytes length {} does not match index_data_size {}",
                    bytes.len(),
                    self.index_data_size
                )));
            }
        }
        // `None` prepares a no-change guard; an empty explicit region has
        // nothing to write either, so never mark dirty for it.
        let data = index_data.unwrap_or(&[]);
        self.prepare_custom_update(entry_index, old_entry, 0, data)
    }

    /// Prepare an in-place partial custom-region update for an existing real
    /// slot.
    ///
    /// The slot bounds, subrange and physical write range are validated here
    /// so [`IndexDataUpdateGuard::commit`] only copies the stored bytes into
    /// the stored checked range. The guard still holds the exclusive segment
    /// borrow until commit.
    pub(crate) fn prepare_index_data_patch<'a>(
        &'a mut self,
        entry_index: usize,
        old_entry: IndexEntry,
        offset: usize,
        index_data: &'a [u8],
    ) -> Result<IndexDataUpdateGuard<'a>> {
        self.validate_prepared_target(entry_index, old_entry)?;
        self.prepare_custom_update(entry_index, old_entry, offset, index_data)
    }

    fn validate_prepared_target(&self, entry_index: usize, old_entry: IndexEntry) -> Result<()> {
        if entry_index >= self.wrote_count {
            return Err(TmslError::InvalidData(format!(
                "entry index {} out of range [0, {})",
                entry_index, self.wrote_count
            )));
        }
        if old_entry.is_filler() {
            return Err(TmslError::InvalidData(format!(
                "index entry {entry_index} at timestamp {} is a filler",
                old_entry.timestamp
            )));
        }
        Ok(())
    }

    fn prepare_custom_update<'a>(
        &'a mut self,
        entry_index: usize,
        old_entry: IndexEntry,
        offset: usize,
        data: &'a [u8],
    ) -> Result<IndexDataUpdateGuard<'a>> {
        let relative_end = offset
            .checked_add(data.len())
            .ok_or_else(|| TmslError::InvalidData("index custom update range overflow".into()))?;
        if relative_end > self.index_data_size as usize {
            return Err(TmslError::InvalidData(format!(
                "index custom update [{}..{}) exceeds index_data_size {}",
                offset, relative_end, self.index_data_size
            )));
        }
        let pos = usize::try_from(self.header_size)
            .ok()
            .and_then(|header| {
                entry_index
                    .checked_mul(self.entry_stride)?
                    .checked_add(header)
            })
            .ok_or_else(|| TmslError::InvalidData("index entry slot start overflow".into()))?;
        let slot_end = pos
            .checked_add(self.entry_stride)
            .ok_or_else(|| TmslError::InvalidData("index entry slot end overflow".into()))?;
        let custom_start = pos
            .checked_add(CUSTOM_OFFSET)
            .ok_or_else(|| TmslError::InvalidData("index custom region start overflow".into()))?;
        let custom_end = custom_start
            .checked_add(self.index_data_size as usize)
            .ok_or_else(|| TmslError::InvalidData("index custom region end overflow".into()))?;
        if custom_end > slot_end {
            return Err(TmslError::InvalidData(format!(
                "index custom region exceeds slot stride at entry {entry_index}"
            )));
        }
        let mmap_len = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?
            .len();
        if slot_end > mmap_len {
            return Err(TmslError::InvalidData(format!(
                "index entry {entry_index} at {pos} is beyond file bounds"
            )));
        }
        let write_start = custom_start
            .checked_add(offset)
            .ok_or_else(|| TmslError::InvalidData("index custom write start overflow".into()))?;
        let write_end = write_start
            .checked_add(data.len())
            .ok_or_else(|| TmslError::InvalidData("index custom write end overflow".into()))?;
        if write_end > custom_end {
            return Err(TmslError::InvalidData(format!(
                "index custom write [{}..{}) exceeds custom region at entry {entry_index}",
                offset, relative_end
            )));
        }
        Ok(IndexDataUpdateGuard {
            segment: self,
            data,
            range: write_start..write_end,
            old_entry,
        })
    }

    /// Resolve a checked, open slot and mark the segment accessed.
    ///
    /// Returns a checked slot from the current mapping. Only the directory
    /// can reopen a segment for a reader.
    fn checked_slot(&self, entry_index: usize) -> Result<&[u8]> {
        let mmap = self
            .mmap
            .as_ref()
            .ok_or_else(|| TmslError::MmapError("index segment closed".into()))?;
        if entry_index >= self.wrote_count {
            return Err(TmslError::InvalidData(format!(
                "entry index {} out of range [0, {})",
                entry_index, self.wrote_count
            )));
        }
        let pos = self.entry_pos(entry_index);
        let entry_stride = self.entry_stride;
        if pos + entry_stride > mmap.len() {
            return Err(TmslError::InvalidData(format!(
                "index entry {entry_index} at {pos} is beyond file bounds"
            )));
        }
        Ok(&mmap[pos..pos + entry_stride])
    }

    /// Read one entry by zero-based entry index.
    pub fn read_entry_at_index(&self, entry_index: usize) -> Result<IndexEntry> {
        let base_block_offset = self.base_block_offset;
        let entry_stride = self.entry_stride;
        let index_data_size = self.index_data_size;
        let slot = self.checked_slot(entry_index)?;
        IndexEntry::from_bytes_for_disk(slot, base_block_offset, entry_stride, index_data_size)
    }

    /// Read one entry and borrow its custom index region from a single checked
    /// slot access.
    ///
    /// The complete stride is bounds-checked and decoded once, so callers can
    /// evaluate a predicate on the borrowed bytes without a second mmap read or
    /// a copy. The returned slice covers exactly `index_data_size` bytes and
    /// never includes alignment padding. The directory tracks access time.
    pub(crate) fn read_entry_and_index_data_at(
        &self,
        entry_index: usize,
    ) -> Result<(IndexEntry, &[u8])> {
        let base_block_offset = self.base_block_offset;
        let entry_stride = self.entry_stride;
        let index_data_size = self.index_data_size;
        let slot = self.checked_slot(entry_index)?;
        let (entry, _) = IndexEntry::decode_slot(
            slot,
            base_block_offset,
            entry_stride,
            index_data_size,
            false,
        )?;
        let custom_end = CUSTOM_OFFSET + index_data_size as usize;
        Ok((entry, &slot[CUSTOM_OFFSET..custom_end]))
    }

    /// Test hook: set a nonzero byte in an entry's alignment padding.
    #[cfg(test)]
    pub(crate) fn corrupt_alignment_padding_at(&mut self, entry_index: usize) {
        let pos = self.entry_pos(entry_index) + CUSTOM_OFFSET + self.index_data_size as usize;
        self.mmap.as_mut().expect("index segment must be open")[pos] = 0x7F;
    }

    pub(crate) fn last_timestamp(&self) -> Option<i64> {
        if self.wrote_count == 0 {
            return None;
        }
        self.read_entry_at_index(self.wrote_count - 1)
            .ok()
            .map(|entry| entry.timestamp)
    }

    pub(crate) fn last_timestamp_cached(&self) -> Option<i64> {
        if self.wrote_count == 0 {
            return None;
        }
        let mmap = self.mmap.as_ref()?;
        let pos = self.entry_pos(self.wrote_count - 1);
        Self::read_timestamp_at_pos(mmap, pos)
    }

    /// Continuous-safe range scan: O(1) starting index in continuous mode.
    ///
    /// Decode failures are skipped so a malformed slot does not abort the scan;
    /// the timestamp read still gates the end bound. Shared by
    /// [`Self::query_range_cs`] and the streaming bitmap path.
    pub(crate) fn for_each_entry_in_range(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_continuous: bool,
        mut visit: impl FnMut(IndexEntry),
    ) {
        let mmap = self.mmap.as_ref().expect("index segment must be open");
        let start_idx = self.lower_bound_cs(start_ts, index_continuous);
        for i in start_idx..self.wrote_count {
            let pos = self.entry_pos(i);
            let Some(ts) = Self::read_timestamp_at_pos(mmap, pos) else {
                break;
            };
            if ts > end_ts {
                break;
            }
            if let Some(entry) = Self::read_entry_at_pos(
                mmap,
                pos,
                self.base_block_offset,
                self.entry_stride,
                self.index_data_size,
            ) {
                visit(entry);
            }
        }
    }

    /// Continuous-safe range query: O(1) starting index in continuous mode.
    pub fn query_range_cs(
        &self,
        start_ts: i64,
        end_ts: i64,
        index_continuous: bool,
    ) -> Vec<IndexEntry> {
        let mut results = Vec::new();
        self.for_each_entry_in_range(start_ts, end_ts, index_continuous, |entry| {
            #[cfg(test)]
            super::test_hooks::record_intermediate_index_collection();
            results.push(entry);
        });
        results
    }

    // ─── Lifecycle ───────────────────────────────────────────────────────

    pub(crate) fn last_accessed_at(&self) -> Instant {
        *self.access_clock()
    }

    fn access_clock(&self) -> std::sync::MutexGuard<'_, Instant> {
        self.last_accessed_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn touch(&self) {
        *self.access_clock() = Instant::now();
    }

    #[cfg(test)]
    pub(crate) fn set_last_accessed_at(&mut self, accessed_at: Instant) {
        *self.access_clock() = accessed_at;
    }

    #[cfg(test)]
    pub(crate) fn inject_next_sync_failure(&mut self) {
        self.fail_next_sync = true;
    }

    #[cfg(test)]
    pub(crate) fn inject_next_resize_remap_failure(&mut self) {
        self.fail_next_resize_remap = true;
    }

    #[cfg(test)]
    pub(crate) fn inject_next_resize_remap_failure_dropping_mapping(&mut self) {
        self.fail_next_resize_remap = true;
        self.fail_next_resize_remap_dropping_mapping = true;
    }

    pub fn ensure_open(&mut self) -> Result<()> {
        if self.mmap.is_some() {
            return Ok(());
        }
        let file = OpenOptions::new().read(true).write(true).open(&self.path)?;
        let mmap = unsafe { MmapMut::map_mut(&file)? };
        self.mmap = Some(mmap);
        self.is_flushed = true;
        self.queued_for_flush = false;
        self.touch();
        Ok(())
    }

    pub fn idle_close(&mut self) -> Result<()> {
        self.sync()?;
        self.close_after_sync();
        Ok(())
    }

    /// Release the mapping after a successful [`Self::sync`].
    pub(crate) fn close_after_sync(&mut self) {
        debug_assert!(self.is_flushed);
        self.mmap = None;
    }

    /// Unmap during permanent shutdown after a successful sync, or without
    /// syncing a read-only mapping.
    pub(crate) fn close_for_shutdown(&mut self) {
        self.mmap = None;
        self.is_flushed = true;
        self.queued_for_flush = false;
    }

    pub fn sync(&mut self) -> Result<()> {
        #[cfg(test)]
        if self.fail_next_sync {
            self.fail_next_sync = false;
            return Err(TmslError::MmapError("injected index sync failure".into()));
        }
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
        sink.enqueue(SegmentFlushTarget::Index {
            start_timestamp: self.start_timestamp,
        });
        self.queued_for_flush = true;
    }
}

/// Exclusive, prepared in-place custom-region update for one index slot.
///
/// Creation validates everything; [`commit`](Self::commit) cannot fail and
/// takes no input, so the caller cannot supply a mismatched length. Empty
/// bytes are a no-op. While the guard is alive the segment cannot be remapped.
pub(crate) struct IndexDataUpdateGuard<'a> {
    segment: &'a mut IndexSegment,
    data: &'a [u8],
    range: std::ops::Range<usize>,
    old_entry: IndexEntry,
}

impl<'a> IndexDataUpdateGuard<'a> {
    /// The slot entry observed when this update was prepared.
    pub(crate) fn old_entry(&self) -> IndexEntry {
        self.old_entry
    }

    /// Write only the prepared custom bytes into the checked physical range.
    /// Call only after the payload mutation succeeded. Empty updates do
    /// nothing and do not mark the segment dirty.
    pub(crate) fn commit(self) {
        let Self {
            segment,
            data,
            range,
            ..
        } = self;
        if data.is_empty() {
            return;
        }
        let mmap = segment
            .mmap
            .as_mut()
            .expect("prepared index segment must stay mapped");
        mmap[range].copy_from_slice(data);
        segment.mark_dirty();
    }
}

impl Drop for IndexSegment {
    fn drop(&mut self) {
        if let Some(ref mut m) = self.mmap {
            if let Err(e) = m.flush() {
                log::error!("[IndexSegment drop] mmap flush failed: {}", e);
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct IndexSegmentMeta {
    pub path: std::path::PathBuf,
    pub start_timestamp: i64,
    pub entries_capacity: usize,
    pub wrote_count: usize, // record_count from header, enables O(1) range check without opening file
    pub header_size: u64,
    pub base_block_offset: u64,
    pub index_data_size: u32,
    pub first_timestamp: Option<i64>,
    pub last_timestamp: Option<i64>,
}

impl IndexSegmentMeta {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: std::path::PathBuf,
        start_timestamp: i64,
        entries_capacity: usize,
        wrote_count: usize,
        header_size: u64,
        base_block_offset: u64,
        index_data_size: u32,
    ) -> Self {
        Self {
            path,
            start_timestamp,
            entries_capacity,
            wrote_count,
            header_size,
            base_block_offset,
            index_data_size,
            first_timestamp: None,
            last_timestamp: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_timestamp_range(
        path: std::path::PathBuf,
        start_timestamp: i64,
        entries_capacity: usize,
        wrote_count: usize,
        header_size: u64,
        base_block_offset: u64,
        index_data_size: u32,
        first_timestamp: Option<i64>,
        last_timestamp: Option<i64>,
    ) -> Self {
        Self {
            path,
            start_timestamp,
            entries_capacity,
            wrote_count,
            header_size,
            base_block_offset,
            index_data_size,
            first_timestamp,
            last_timestamp,
        }
    }
}

pub(crate) type IndexFileInspection = (usize, u64, Option<i64>, Option<i64>, u64);

/// Strictly inspect an index file without opening a mutable segment.
///
/// Returns an [`IndexFileInspection`]. Any malformed discovered file is
/// reported as an error.
pub(crate) fn inspect_index_file(
    path: &Path,
    expected_start_timestamp: i64,
    expected_index_data_size: u32,
    expected_max_file_size: u64,
    index_continuous: bool,
) -> Result<IndexFileInspection> {
    let file = OpenOptions::new().read(true).open(path)?;
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file)? };
    let (metadata, wrote_count, first_timestamp, last_timestamp) = validate_index_file(
        &mmap,
        Some(expected_start_timestamp),
        Some(expected_index_data_size),
        Some(expected_max_file_size),
        index_continuous,
    )?;
    Ok((
        wrote_count,
        metadata.header_size,
        first_timestamp,
        last_timestamp,
        metadata.base_block_offset,
    ))
}

/// Read the last entry's timestamp from an index segment file, if non-empty.
///
/// This is a compatibility wrapper that assumes sparse segmentation (which may
/// grow past the immutable nominal size). Use [`last_entry_timestamp_for_mode`]
/// when the dataset's index mode is known.
///
/// Opens the file read-only (safe on Windows), then immediately drops the mmap
/// and file handle. Only the header and the tail slot are validated; a full walk
/// is reserved for open/inspect.
pub fn last_entry_timestamp(path: &Path) -> Result<Option<i64>> {
    last_entry_timestamp_for_mode(path, false)
}

/// Mode-aware, bounded tail-only variant of [`last_entry_timestamp`].
///
/// Continuous segments may never exceed their immutable nominal `file_size`,
/// while sparse backfill segments legitimately grow past it. The header is
/// validated and only the final entry slot is decoded; no full segment walk.
pub(crate) fn last_entry_timestamp_for_mode(
    path: &Path,
    index_continuous: bool,
) -> Result<Option<i64>> {
    let file = OpenOptions::new().read(true).open(path)?;
    if file.metadata()?.len() < FIXED_PREFIX_SIZE as u64 {
        return Ok(None);
    }
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file)? };
    validate_index_tail(&mmap, index_continuous)
}

/// Bounded, mode-aware validation of an index file tail.
fn validate_index_tail(mmap: &[u8], index_continuous: bool) -> Result<Option<i64>> {
    let metadata = IndexFileMetadata::read_from(mmap)?;
    let header_size = metadata.header_size;
    let stride = index_entry_stride(metadata.index_data_size)?;
    let actual_file_size = mmap.len() as u64;
    if index_continuous && actual_file_size > metadata.file_size {
        return Err(TmslError::InvalidData(format!(
            "index file length {} exceeds immutable file_size {}",
            actual_file_size, metadata.file_size
        )));
    }
    // Sparse backfill may grow the physical file past the immutable nominal
    // `file_size`; either way it must stay entry-aligned and hold one entry.
    let entries_capacity = capacity_for_file_size(actual_file_size, header_size, stride)?;
    if !(actual_file_size - header_size).is_multiple_of(stride as u64) {
        return Err(TmslError::InvalidData(format!(
            "index file length {} is not aligned to {}-byte entries",
            actual_file_size, stride
        )));
    }
    if metadata.wrote_position < header_size {
        return Err(TmslError::InvalidData(format!(
            "index wrote_position {} is below header {}",
            metadata.wrote_position, header_size
        )));
    }
    let entry_area_used = metadata.wrote_position - header_size;
    if !entry_area_used.is_multiple_of(stride as u64) {
        return Err(TmslError::InvalidData(format!(
            "index wrote_position {} is not aligned to {}-byte entries",
            metadata.wrote_position, stride
        )));
    }
    let wrote_count = (entry_area_used / stride as u64) as usize;
    if wrote_count > entries_capacity {
        return Err(TmslError::InvalidData(format!(
            "index wrote_count {} exceeds file capacity {}",
            wrote_count, entries_capacity
        )));
    }
    if wrote_count == 0 {
        return Ok(None);
    }

    let last_index = wrote_count - 1;
    let pos = header_size as usize + last_index * stride;
    let end = pos + stride;
    if end > mmap.len() {
        return Err(TmslError::InvalidData(format!(
            "index last entry at {pos} is beyond file bounds"
        )));
    }
    let entry = IndexEntry::from_bytes_for_disk(
        &mmap[pos..end],
        metadata.base_block_offset,
        stride,
        metadata.index_data_size,
    )
    .map_err(|e| TmslError::InvalidData(format!("index segment last entry malformed: {e}")))?;
    if index_continuous {
        // The final slot must sit on the segment start + slot index grid.
        let expected = metadata.file_offset as i128 + last_index as i128;
        if entry.timestamp as i128 != expected {
            return Err(TmslError::InvalidData(format!(
                "continuous index last entry timestamp {} does not match segment start {} slot grid position {}",
                entry.timestamp, metadata.file_offset, expected
            )));
        }
    }
    Ok(Some(entry.timestamp))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::header::INDEX_HEADER_SIZE;

    fn temp_dir() -> std::path::PathBuf {
        let d = std::env::temp_dir().join("timslite_test_segment");
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn test_compact_entry_layout_and_strides() {
        for (n, stride) in [(0u32, 16usize), (3, 24), (16, 32)] {
            let base = 0x1234_5678_9ABCu64;
            let entry = IndexEntry::new(-42, base + 0x0102_0304_0506, 0xBEEF);
            let custom = vec![0x5Au8; n as usize];
            let bytes = entry.to_bytes_for_disk(base, stride, n, &custom).unwrap();
            assert_eq!(bytes.len(), stride);
            assert_eq!(&bytes[0..8], &(-42i64).to_le_bytes());
            assert_eq!(read_u48_le(&bytes[8..14]), 0x0102_0304_0506);
            assert_eq!(&bytes[14..16], &0xBEEFu16.to_le_bytes());
            assert_eq!(&bytes[16..16 + n as usize], &custom[..]);
            assert!(bytes[16 + n as usize..].iter().all(|b| *b == 0));

            let decoded = IndexEntry::from_bytes_for_disk(&bytes, base, stride, n).unwrap();
            assert_eq!(decoded, entry);
        }
    }

    #[test]
    fn test_slot_bytes_layout_pins_real_and_filler_with_custom_region() {
        let base = 0x1234_5678_9ABCu64;
        let index_data_size = 3u32;
        let stride = index_entry_stride(index_data_size).unwrap();
        assert_eq!(stride, 24);

        let entry = IndexEntry::new(0x0102_0304_0506_0708, base + 0x0102_0304_0506, 0xBEEF);
        let bytes = entry
            .to_bytes_for_disk(base, stride, index_data_size, &[0xAA, 0xBB, 0xCC])
            .unwrap();
        let mut expected = vec![0u8; stride];
        expected[..8].copy_from_slice(&0x0102_0304_0506_0708i64.to_le_bytes());
        write_u48_le(&mut expected[8..14], 0x0102_0304_0506);
        expected[14..16].copy_from_slice(&0xBEEFu16.to_le_bytes());
        expected[16..19].copy_from_slice(&[0xAA, 0xBB, 0xCC]);
        assert_eq!(bytes, expected);
        assert!(bytes[19..].iter().all(|byte| *byte == 0));

        // Filler entries pin the sentinels and always zero custom/padding, even
        // when the caller supplies bytes.
        let filler = IndexEntry::new(-7, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER);
        let bytes = filler
            .to_bytes_for_disk(base, stride, index_data_size, &[0x11, 0x22, 0x33])
            .unwrap();
        let mut expected = vec![0u8; stride];
        expected[..8].copy_from_slice(&(-7i64).to_le_bytes());
        write_u48_le(&mut expected[8..14], BLOCK_OFFSET_DELTA_SENTINEL);
        expected[14..16].copy_from_slice(&IN_BLOCK_OFFSET_FILLER.to_le_bytes());
        assert_eq!(bytes, expected);
    }

    #[test]
    fn test_entry_delta_bounds_and_sentinels() {
        let base = 1_000u64;
        let max = MAX_REAL_BLOCK_OFFSET_DELTA;
        let max_entry = IndexEntry::new(1, base + max, 9);
        let stride = index_entry_stride(0).unwrap();
        assert!(max_entry.to_bytes_for_disk(base, stride, 0, &[]).is_ok());

        // Delta zero is valid.
        let zero = IndexEntry::new(1, base, 0);
        assert!(zero.to_bytes_for_disk(base, stride, 0, &[]).is_ok());

        // Overflow one past max is rejected.
        let overflow = IndexEntry::new(1, base + max + 1, 0);
        assert!(overflow.to_bytes_for_disk(base, stride, 0, &[]).is_err());

        // Underflow is rejected.
        let underflow = IndexEntry::new(1, base - 1, 0);
        assert!(underflow.to_bytes_for_disk(base, stride, 0, &[]).is_err());

        // Real entries cannot use either sentinel field.
        let units_sentinel = IndexEntry::new(1, base + 1, IN_BLOCK_OFFSET_FILLER);
        assert!(units_sentinel
            .to_bytes_for_disk(base, stride, 0, &[])
            .is_err());

        // Paired sentinel decodes as a filler.
        let filler = IndexEntry::new(5, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER);
        let bytes = filler.to_bytes_for_disk(base, stride, 0, &[]).unwrap();
        assert_eq!(read_u48_le(&bytes[8..14]), BLOCK_OFFSET_DELTA_SENTINEL);
        assert_eq!(
            IndexEntry::from_bytes_for_disk(&bytes, base, stride, 0).unwrap(),
            filler
        );

        // An unpaired sentinel is corrupt.
        let mut unpaired_delta = bytes.clone();
        unpaired_delta[14..16].copy_from_slice(&1u16.to_le_bytes());
        assert!(IndexEntry::from_bytes_for_disk(&unpaired_delta, base, stride, 0).is_err());

        let mut unpaired_units = IndexEntry::new(5, base + 5, 1)
            .to_bytes_for_disk(base, stride, 0, &[])
            .unwrap();
        unpaired_units[14..16].copy_from_slice(&IN_BLOCK_OFFSET_FILLER.to_le_bytes());
        assert!(IndexEntry::from_bytes_for_disk(&unpaired_units, base, stride, 0).is_err());

        // A real entry whose absolute offset equals the u64 sentinel is
        // rejected even when its relative delta is otherwise legal.
        let near_max_base = BLOCK_OFFSET_FILLER - 1;
        assert!(IndexEntry::new(1, BLOCK_OFFSET_FILLER, 0)
            .to_bytes_for_disk(near_max_base, stride, 0, &[])
            .is_err());
        let mut sentinel_absolute = vec![0u8; stride];
        sentinel_absolute[0..8].copy_from_slice(&1i64.to_le_bytes());
        write_u48_le(&mut sentinel_absolute[8..14], 1);
        sentinel_absolute[14..16].copy_from_slice(&0u16.to_le_bytes());
        assert!(
            IndexEntry::from_bytes_for_disk(&sentinel_absolute, near_max_base, stride, 0).is_err()
        );
    }

    #[test]
    fn test_entry_padding_must_be_zero() {
        let base = 0;
        let n = 3u32;
        let stride = index_entry_stride(n).unwrap();
        let entry = IndexEntry::new(10, 10, 1);
        let mut bytes = entry
            .to_bytes_for_disk(base, stride, n, &[1, 2, 3])
            .unwrap();
        let padding_pos = 16 + n as usize;
        bytes[padding_pos] = 1;
        let err = IndexEntry::from_bytes_for_disk(&bytes, base, stride, n).unwrap_err();
        assert!(format!("{err}").contains("padding"));
    }

    #[test]
    fn test_failed_overwrite_leaves_original_slot_unchanged() {
        let dir = temp_dir();
        let sub = dir.join("failed_overwrite");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(10, 1_010, 1), Some(&[0xAA, 0xBB, 0xCC]))
            .unwrap();
        let pos = seg.header_size as usize;
        let before = seg.mmap.as_ref().unwrap()[pos..pos + seg.entry_stride].to_vec();
        assert_eq!(&before[16..19], &[0xAA, 0xBB, 0xCC]);

        // Below base (negative delta) fails before touching mmap.
        assert!(seg
            .overwrite_entry(0, &IndexEntry::new(10, 999, 2))
            .is_err());
        // Excessive delta fails before touching mmap.
        assert!(seg
            .overwrite_entry(
                0,
                &IndexEntry::new(10, 1_000 + MAX_REAL_BLOCK_OFFSET_DELTA + 1, 2,),
            )
            .is_err());
        // Partial sentinel encoding also fails before touching mmap.
        assert!(seg
            .overwrite_entry(0, &IndexEntry::new(10, 1_010, IN_BLOCK_OFFSET_FILLER))
            .is_err());

        let after = &seg.mmap.as_ref().unwrap()[pos..pos + seg.entry_stride];
        assert_eq!(before, after);
        assert_eq!(&after[16..19], &[0xAA, 0xBB, 0xCC]);
        assert_eq!(seg.find_exact(10).unwrap(), IndexEntry::new(10, 1_010, 1));
    }

    #[test]
    fn test_append_closed_segment_keeps_encoding_error_priority() {
        let dir = temp_dir();
        let sub = dir.join("closed_segment_encoding_priority");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(10, 1_010, 1), Some(&[1, 2, 3]))
            .unwrap();
        seg.idle_close().unwrap();

        // Invalid encoding is diagnosed before the closed-map error and leaves
        // the closed state/count untouched.
        assert!(matches!(
            seg.append_entry_with_index_data(
                &IndexEntry::new(11, 1_010, IN_BLOCK_OFFSET_FILLER),
                Some(&[1, 2, 3]),
            ),
            Err(TmslError::InvalidData(_))
        ));
        assert_eq!(seg.wrote_count, 1);
        assert!(seg.mmap.is_none());

        // A valid entry on a closed segment still reports the closed map.
        assert!(matches!(
            seg.append_entry_with_index_data(&IndexEntry::new(11, 1_020, 2), Some(&[1, 2, 3])),
            Err(TmslError::MmapError(_))
        ));
        assert_eq!(seg.wrote_count, 1);
    }

    #[test]
    fn test_append_header_validation_failure_does_not_publish_slot() {
        let dir = temp_dir();
        let sub = dir.join("append_header_validation_atomic");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(10, 1_010, 1), Some(&[0x11, 0x22, 0x33]))
            .unwrap();
        assert_eq!(seg.wrote_count, 1);

        let stride = seg.entry_stride;
        let next_pos = seg.header_size as usize + seg.wrote_count * stride;
        let slot_before = seg.mmap.as_ref().unwrap()[next_pos..next_pos + stride].to_vec();

        // Corrupt the in-memory file_type (fixed prefix offset 6) so wrote_position
        // validation fails after the entry has otherwise been fully prepared.
        seg.mmap.as_mut().unwrap()[6] = 0xFF;
        let header_before = seg.mmap.as_ref().unwrap()[..seg.header_size as usize].to_vec();

        let result = seg.append_entry_with_index_data(
            &IndexEntry::new(11, 1_020, 2),
            Some(&[0x44, 0x55, 0x66]),
        );
        assert!(matches!(result, Err(TmslError::InvalidData(_))));

        // Neither the slot nor wrote_count nor any header byte may be published.
        assert_eq!(seg.wrote_count, 1);
        assert_eq!(
            &seg.mmap.as_ref().unwrap()[next_pos..next_pos + stride],
            &slot_before[..]
        );
        assert_eq!(
            &seg.mmap.as_ref().unwrap()[..seg.header_size as usize],
            &header_before[..]
        );
    }

    #[test]
    fn test_append_rejects_wrote_position_field_overlapping_slot() {
        let dir = temp_dir();
        let sub = dir.join("append_wrote_position_overlap");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(10, 1_010, 1), Some(&[0x11, 0x22, 0x33]))
            .unwrap();

        let stride = seg.entry_stride;
        let next_pos = seg.header_size as usize + seg.wrote_count * stride;
        let slot_before = seg.mmap.as_ref().unwrap()[next_pos..next_pos + stride].to_vec();

        // Repoint meta_length/state_length so the wrote_position field address
        // is exactly the next slot (state_start == next_pos). The locator must
        // reject this instead of letting header publication clobber the slot.
        let meta_length = (next_pos - 11) as u16;
        let state_len_off = 9 + meta_length as usize;
        assert_eq!(state_len_off + 2, next_pos);
        {
            let mmap = seg.mmap.as_mut().unwrap();
            mmap[7..9].copy_from_slice(&meta_length.to_le_bytes());
            mmap[state_len_off..state_len_off + 2].copy_from_slice(&8u16.to_le_bytes());
        }
        let header_before = seg.mmap.as_ref().unwrap()[..seg.header_size as usize].to_vec();

        let result = seg.append_entry_with_index_data(
            &IndexEntry::new(11, 1_020, 2),
            Some(&[0x44, 0x55, 0x66]),
        );
        assert!(matches!(
            result,
            Err(TmslError::InvalidData(msg)) if msg.contains("overlaps entry area")
        ));
        assert_eq!(seg.wrote_count, 1);
        assert_eq!(
            &seg.mmap.as_ref().unwrap()[next_pos..next_pos + stride],
            &slot_before[..]
        );
        assert_eq!(
            &seg.mmap.as_ref().unwrap()[..seg.header_size as usize],
            &header_before[..]
        );
    }

    #[test]
    fn test_strict_load_rejects_padding_and_size_mismatch() {
        let dir = temp_dir();
        let sub = dir.join("strict_load");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 10, 4096, 4096, 100, 3).unwrap();
        seg.append_entry(&IndexEntry::new(10, 110, 1)).unwrap();
        let path = seg.path.clone();
        drop(seg);

        // Correct file inspects.
        assert_eq!(inspect_index_file(&path, 10, 3, 4096, false).unwrap().0, 1);
        // Dataset/header sizing mismatch fails.
        assert!(inspect_index_file(&path, 10, 0, 4096, false).is_err());
        assert!(IndexSegment::open(&path, 10, 4096, 0).is_err());
        assert!(IndexSegment::open(&path, 10, 4096, 3).is_ok());

        // Corrupt alignment padding -> discovered malformed file fails.
        {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            let mut mmap = unsafe { MmapMut::map_mut(&file).unwrap() };
            let padding = 128 + 16 + 3;
            mmap[padding] = 1;
            mmap.flush().unwrap();
        }
        assert!(inspect_index_file(&path, 10, 3, 4096, false).is_err());
        assert!(IndexSegment::open(&path, 0, 4096, 3).is_err());

        // Restore padding, then make file length unaligned.
        {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            let mut mmap = unsafe { MmapMut::map_mut(&file).unwrap() };
            mmap[128 + 16 + 3] = 0;
            mmap.flush().unwrap();
        }
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(128 + 21)
            .unwrap();
        assert!(inspect_index_file(&path, 10, 3, 4096, false).is_err());
    }

    #[test]
    fn test_last_entry_timestamp_uses_file_stride() {
        let dir = temp_dir();
        let sub = dir.join("last_ts");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 500, 16).unwrap();
        let path = seg.path.clone();
        assert_eq!(last_entry_timestamp(&path).unwrap(), None);
        seg.append_entry(&IndexEntry::new(11, 500, 0)).unwrap();
        seg.append_entry(&IndexEntry::new(12, 600, 1)).unwrap();
        assert_eq!(last_entry_timestamp(&path).unwrap(), Some(12));
    }

    #[test]
    fn test_custom_bytes_survive_real_to_real_overwrite() {
        let dir = temp_dir();
        let sub = dir.join("custom_preserve");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1000, 3).unwrap();
        assert_eq!(seg.entry_stride, 24);
        seg.append_entry(&IndexEntry::new(10, 1000, 1)).unwrap();

        let pos = seg.header_size as usize;
        {
            let mmap = seg.mmap.as_mut().unwrap();
            mmap[pos + 16] = 0xAA;
            mmap[pos + 17] = 0xBB;
            mmap[pos + 18] = 0xCC;
        }
        seg.overwrite_entry(0, &IndexEntry::new(10, 1010, 2))
            .unwrap();
        let mmap = seg.mmap.as_ref().unwrap();
        assert_eq!(&mmap[pos + 16..pos + 19], &[0xAA, 0xBB, 0xCC]);
        assert_eq!(mmap[pos + 19..pos + 24], [0; 5]);
        assert_eq!(seg.find_exact(10).unwrap().block_offset, 1010);

        // Delete clears the custom region.
        seg.overwrite_entry(
            0,
            &IndexEntry::new(10, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER),
        )
        .unwrap();
        let mmap = seg.mmap.as_ref().unwrap();
        assert_eq!(&mmap[pos + 16..pos + 19], &[0, 0, 0]);

        // Reinsertion initializes it again.
        seg.overwrite_entry(0, &IndexEntry::new(10, 1020, 3))
            .unwrap();
        let mmap = seg.mmap.as_ref().unwrap();
        assert_eq!(&mmap[pos + 16..pos + 19], &[0, 0, 0]);
    }

    #[test]
    fn test_open_reads_entries_after_extended_header() {
        let dir = temp_dir();
        let sub = dir.join("extended_header");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 10, 4096, 4096, 100, 0).unwrap();
        seg.append_entry(&IndexEntry::new(10, 100, 1)).unwrap();
        seg.append_entry(&IndexEntry::new(20, 200, 2)).unwrap();
        let path = seg.path.clone();
        seg.header_size = INDEX_HEADER_SIZE;
        drop(seg);

        let reopened = IndexSegment::open(&path, 10, 4096, 0).unwrap();
        assert_eq!(reopened.header_size, INDEX_HEADER_SIZE);
        assert_eq!(reopened.wrote_count, 2);
        assert_eq!(reopened.find_exact(10).unwrap().block_offset, 100);
        assert_eq!(reopened.find_exact(20).unwrap().in_block_offset, 2);
    }

    #[test]
    fn test_index_segment_find_entry_index() {
        let dir = temp_dir();
        let sub = dir.join("find_entry_index");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 0, 0).unwrap();
        for i in 0..20 {
            seg.append_entry(&IndexEntry::new(i * 10, i as u64 * 100, (i * 3) as u16))
                .unwrap();
        }
        assert_eq!(seg.find_entry_index(50), Some(5));
        assert_eq!(seg.find_entry_index(0), Some(0));
        assert_eq!(seg.find_entry_index(190), Some(19));
        assert_eq!(seg.find_entry_index(55), None);
        assert_eq!(seg.find_entry_index(-1), None);
        assert_eq!(seg.find_entry_index(200), None);
    }

    #[test]
    fn test_index_segment_overwrite_entry() {
        let dir = temp_dir();
        let sub = dir.join("overwrite_entry");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 50, 0).unwrap();
        seg.append_entry(&IndexEntry::new(
            100,
            BLOCK_OFFSET_FILLER,
            IN_BLOCK_OFFSET_FILLER,
        ))
        .unwrap();
        seg.append_entry(&IndexEntry::new(
            200,
            BLOCK_OFFSET_FILLER,
            IN_BLOCK_OFFSET_FILLER,
        ))
        .unwrap();

        let new_entry = IndexEntry::new(200, 12345, 42);
        seg.overwrite_entry(1, &new_entry).unwrap();
        let found = seg.find_exact(200).unwrap();
        assert_eq!(found.block_offset, 12345);
        assert_eq!(found.in_block_offset, 42);
        assert!(seg.overwrite_entry(5, &IndexEntry::new(999, 0, 0)).is_err());
    }

    #[test]
    fn test_index_segment_finds_index_and_entry_together() {
        let dir = temp_dir();
        let sub = dir.join("find_index_and_entry");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 10, 0).unwrap();
        seg.append_entry(&IndexEntry::new(100, 10, 1)).unwrap();
        seg.append_entry(&IndexEntry::new(110, 20, 2)).unwrap();
        seg.append_entry(&IndexEntry::new(120, 30, 3)).unwrap();

        let (idx, entry) = seg.find_entry_index_and_entry_cs(110, false, None).unwrap();
        assert_eq!(idx, 1);
        assert_eq!(entry, IndexEntry::new(110, 20, 2));
        assert!(seg
            .find_entry_index_and_entry_cs(115, false, None)
            .is_none());
    }

    proptest::proptest! {
        #[test]
        fn proptest_index_entry_roundtrip(
            timestamp in -1_000_000_000i64..1_000_000_000i64,
            base in 0u64..1_000_000u64,
            delta in 0u64..=MAX_REAL_BLOCK_OFFSET_DELTA.min(1_000_000),
            in_block_offset in 0u16..u16::MAX,
            index_data_size in 0u32..=32,
        ) {
            let stride = index_entry_stride(index_data_size).unwrap();
            let custom = vec![0x5Au8; index_data_size as usize];
            let entry = IndexEntry::new(timestamp, base + delta, in_block_offset);
            let bytes = entry.to_bytes_for_disk(base, stride, index_data_size, &custom).unwrap();
            let parsed = IndexEntry::from_bytes_for_disk(&bytes, base, stride, index_data_size).unwrap();
            assert_eq!(parsed, entry);
        }
    }

    fn rewrite_header_file_size(path: &Path, file_size: u64) {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut mmap = unsafe { MmapMut::map_mut(&file).unwrap() };
        let mut metadata = IndexFileMetadata::read_from(&mmap).unwrap();
        metadata.file_size = file_size;
        metadata.write_to(&mut mmap);
        mmap.flush().unwrap();
    }

    fn overwrite_timestamp(path: &Path, slot: usize, timestamp: i64) {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut mmap = unsafe { MmapMut::map_mut(&file).unwrap() };
        let pos = 128 + slot * 16;
        mmap[pos..pos + 8].copy_from_slice(&timestamp.to_le_bytes());
        mmap.flush().unwrap();
    }

    #[test]
    fn test_strict_inspect_rejects_header_max_file_size_mismatch() {
        let dir = temp_dir();
        let sub = dir.join("max_mismatch");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 100, 0).unwrap();
        seg.append_entry(&IndexEntry::new(0, 100, 1)).unwrap();
        let path = seg.path.clone();
        drop(seg);

        assert!(inspect_index_file(&path, 0, 0, 4096, false).is_ok());
        assert!(IndexSegment::open(&path, 0, 4096, 0).is_ok());

        // Another aligned capacity (128 + 504 * 16 = 8192) is still invalid
        // for a dataset configured with 4096.
        rewrite_header_file_size(&path, 8192);
        let err = inspect_index_file(&path, 0, 0, 4096, false).unwrap_err();
        assert!(format!("{err}").contains("file_size"), "err: {err}");
        assert!(IndexSegment::open(&path, 0, 4096, 0).is_err());
    }

    #[test]
    fn test_continuous_slot_grid_is_validated_on_inspect() {
        let dir = temp_dir();
        let sub = dir.join("slot_grid");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 100, 4096, 4096, 1_000, 0).unwrap();
        for ts in 100..104 {
            seg.append_entry(&IndexEntry::new(ts, 1_000 + ts as u64, 0))
                .unwrap();
        }
        let path = seg.path.clone();
        drop(seg);

        // Shift the last slot upward: still decodable and ordered, so only the
        // continuous slot grid can reject it.
        overwrite_timestamp(&path, 3, 200);
        let err = inspect_index_file(&path, 100, 0, 4096, true).unwrap_err();
        assert!(format!("{err}").contains("grid"), "err: {err}");
        assert!(inspect_index_file(&path, 100, 0, 4096, false).is_ok());
    }

    #[test]
    fn test_irregular_configured_max_file_size_normalizes() {
        let dir = temp_dir();
        let sub = dir.join("irregular_max");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        // N=3 => 24-byte stride; 4097 normalizes to 128 + 165 * 24 = 4088.
        let mut seg = IndexSegment::create(&sub, 0, 4097, 4097, 500, 3).unwrap();
        assert_eq!(seg.entry_stride, 24);
        assert_eq!(seg.current_file_size, 4088);
        assert_eq!(seg.max_file_size, 4088);
        seg.append_entry(&IndexEntry::new(0, 500, 0)).unwrap();
        let path = seg.path.clone();
        drop(seg);

        assert!(inspect_index_file(&path, 0, 3, 4097, false).is_ok());
        assert!(IndexSegment::open(&path, 0, 4097, 3).is_ok());

        // A different aligned capacity (128 + 166 * 24 = 4112) is rejected.
        rewrite_header_file_size(&path, 4112);
        assert!(inspect_index_file(&path, 0, 3, 4097, false).is_err());
    }

    // ─── Phase 50 sparse insertion primitives ───────────────────────────

    fn segment_capacity_size(capacity: usize) -> u64 {
        INDEX_HEADER_SIZE + capacity as u64 * 16
    }

    #[test]
    fn test_insert_raw_slot_shifts_and_preserves_custom_bytes() {
        let dir = temp_dir();
        let sub = dir.join("insert_raw_slot_shift");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 100, 4096, 4096, 1_000, 3).unwrap();
        assert_eq!(seg.entry_stride, 24);
        let entries = [
            IndexEntry::new(100, 1_000, 0),
            IndexEntry::new(110, 1_100, 1),
            IndexEntry::new(130, 1_300, 2),
        ];
        for entry in entries {
            seg.append_entry(&entry).unwrap();
        }
        // Mark the second slot's custom region so the shift has to move it.
        let second = seg.header_size as usize + seg.entry_stride;
        seg.mmap.as_mut().unwrap()[second + 16..second + 19].copy_from_slice(&[1, 2, 3]);

        let new_entry = IndexEntry::new(105, 1_050, 7);
        let bytes = new_entry
            .to_bytes_for_disk(1_000, seg.entry_stride, 3, &[0, 0, 0])
            .unwrap();
        seg.insert_raw_slot_at(1, &bytes).unwrap();

        assert_eq!(seg.wrote_count, 4);
        let timestamps: Vec<i64> = (0..4)
            .map(|i| seg.read_entry_at_index(i).unwrap().timestamp)
            .collect();
        assert_eq!(timestamps, vec![100, 105, 110, 130]);
        let moved = seg.header_size as usize + 2 * seg.entry_stride;
        assert_eq!(
            &seg.mmap.as_ref().unwrap()[moved + 16..moved + 19],
            &[1, 2, 3]
        );
        // New entry custom region starts zeroed.
        let inserted = seg.header_size as usize + seg.entry_stride;
        assert!(seg.mmap.as_ref().unwrap()[inserted + 16..inserted + 19]
            .iter()
            .all(|b| *b == 0));
        assert_eq!(seg.find_exact(105).unwrap(), new_entry);
    }

    #[test]
    fn test_read_entry_and_index_data_at_uses_one_checked_slot() {
        let dir = temp_dir();
        let sub = dir.join("read_entry_and_index_data_at");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 100, 4096, 4096, 1_000, 3).unwrap();
        assert_eq!(seg.entry_stride, 24);
        seg.append_entry_with_index_data(&IndexEntry::new(100, 1_000, 0), Some(&[1, 2, 3]))
            .unwrap();
        seg.append_entry(&IndexEntry::new(110, 1_100, 1)).unwrap();
        seg.append_entry(&IndexEntry::new(
            130,
            BLOCK_OFFSET_FILLER,
            IN_BLOCK_OFFSET_FILLER,
        ))
        .unwrap();

        // A real slot returns its decoded entry and exactly the custom bytes,
        // never the alignment padding that follows them.
        let (entry, custom) = seg.read_entry_and_index_data_at(0).unwrap();
        assert_eq!(entry.timestamp, 100);
        assert_eq!(custom, &[1, 2, 3]);
        assert_eq!(custom.len(), seg.index_data_size as usize);

        // Filler slots are still borrowed so the caller can reject them before
        // running predicates; their custom region is zeroed.
        let (filler, custom) = seg.read_entry_and_index_data_at(2).unwrap();
        assert!(filler.is_filler());
        assert_eq!(custom, &[0, 0, 0]);

        // An out-of-range index is rejected instead of indexing the map.
        let err = seg
            .read_entry_and_index_data_at(seg.wrote_count)
            .unwrap_err();
        assert!(format!("{err}").contains("out of range"), "err: {err}");

        // A malformed in-range slot surfaces the padding error from the single
        // decode rather than returning borrowed bytes.
        seg.corrupt_alignment_padding_at(0);
        let err = seg.read_entry_and_index_data_at(0).unwrap_err();
        assert!(format!("{err}").contains("padding"), "err: {err}");
    }

    #[test]
    fn slot_reads_do_not_reopen_a_closed_mapping() {
        let dir = temp_dir();
        let sub = dir.join("slot_reads_closed_mapping");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();
        let mut segment = IndexSegment::create(&sub, 100, 4096, 4096, 1_000, 3).unwrap();
        let entry = IndexEntry::new(100, 1_000, 0);
        segment
            .append_entry_with_index_data(&entry, Some(&[1, 2, 3]))
            .unwrap();
        segment.idle_close().unwrap();

        assert!(matches!(
            segment.read_entry_at_index(0),
            Err(TmslError::MmapError(_))
        ));
        assert!(matches!(
            segment.read_entry_and_index_data_at(0),
            Err(TmslError::MmapError(_))
        ));
        assert!(segment.mmap.is_none());
        segment.ensure_open().unwrap();
        assert_eq!(segment.read_entry_at_index(0).unwrap(), entry);
    }

    #[test]
    fn test_insert_raw_slot_expands_physical_capacity() {
        let dir = temp_dir();
        let sub = dir.join("insert_raw_slot_expand");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let initial = segment_capacity_size(2);
        let max = segment_capacity_size(4);
        let mut seg = IndexSegment::create(&sub, 100, initial, max, 1_000, 0).unwrap();
        seg.append_entry(&IndexEntry::new(100, 1_000, 0)).unwrap();
        seg.append_entry(&IndexEntry::new(110, 1_100, 1)).unwrap();
        let before_capacity = seg.entries_capacity;

        let new_entry = IndexEntry::new(105, 1_050, 7);
        let bytes = new_entry
            .to_bytes_for_disk(1_000, seg.entry_stride, 0, &[])
            .unwrap();
        seg.insert_raw_slot_at(1, &bytes).unwrap();

        assert!(seg.entries_capacity > before_capacity);
        assert_eq!(seg.wrote_count, 3);
        assert_eq!(seg.find_exact(100).unwrap().block_offset, 1_000);
        assert_eq!(seg.find_exact(105).unwrap(), new_entry);
        assert_eq!(seg.find_exact(110).unwrap().block_offset, 1_100);
    }

    #[test]
    fn test_insert_entry_slot_writes_exact_prefix_custom_and_zero_padding() {
        let dir = temp_dir();
        let sub = dir.join("insert_entry_slot_bytes");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 100, 4096, 4096, 1_000, 3).unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(100, 1_000, 0), Some(&[1, 2, 3]))
            .unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(130, 1_300, 2), Some(&[9, 9, 9]))
            .unwrap();

        // Implicit zero extension: exact prefix, zero custom region, zero padding.
        seg.insert_entry_slot_at(1, &IndexEntry::new(105, 1_050, 7), None)
            .unwrap();
        let mut expected = [0u8; 24];
        expected[..8].copy_from_slice(&105i64.to_le_bytes());
        write_u48_le(&mut expected[8..14], 50);
        expected[14..16].copy_from_slice(&7u16.to_le_bytes());
        let slot = seg.header_size as usize + seg.entry_stride;
        assert_eq!(&seg.mmap.as_ref().unwrap()[slot..slot + 24], &expected);
        assert_eq!(seg.wrote_count, 3);

        // Explicit extension: borrow the caller bytes and zero only the padding.
        seg.insert_entry_slot_at(1, &IndexEntry::new(102, 1_020, 3), Some(&[4, 5, 6]))
            .unwrap();
        let mut expected = [0u8; 24];
        expected[..8].copy_from_slice(&102i64.to_le_bytes());
        write_u48_le(&mut expected[8..14], 20);
        expected[14..16].copy_from_slice(&3u16.to_le_bytes());
        expected[16..19].copy_from_slice(&[4, 5, 6]);
        let slot = seg.header_size as usize + seg.entry_stride;
        assert_eq!(&seg.mmap.as_ref().unwrap()[slot..slot + 24], &expected);
        assert_eq!(seg.wrote_count, 4);

        // Shifted neighbours keep their custom bytes, including zero padding.
        let first = seg.header_size as usize;
        assert_eq!(
            &seg.mmap.as_ref().unwrap()[first + 16..first + 24],
            &[1, 2, 3, 0, 0, 0, 0, 0]
        );
        let last = seg.header_size as usize + 3 * seg.entry_stride;
        assert_eq!(
            &seg.mmap.as_ref().unwrap()[last + 16..last + 24],
            &[9, 9, 9, 0, 0, 0, 0, 0]
        );
        assert_eq!(seg.find_exact(105).unwrap(), IndexEntry::new(105, 1_050, 7));
        assert_eq!(seg.find_exact(102).unwrap(), IndexEntry::new(102, 1_020, 3));
    }

    #[test]
    fn test_failed_insert_entry_slot_keeps_file_slot_order_and_count() {
        let dir = temp_dir();
        let sub = dir.join("insert_entry_slot_failure");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let size = INDEX_HEADER_SIZE + 2 * index_entry_stride(3).unwrap() as u64;
        let mut seg = IndexSegment::create(&sub, 100, size, size, 1_000, 3).unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(100, 1_000, 0), Some(&[1, 2, 3]))
            .unwrap();
        seg.append_entry_with_index_data(&IndexEntry::new(110, 1_100, 1), Some(&[4, 5, 6]))
            .unwrap();
        let before = seg.mmap.as_ref().unwrap().to_vec();
        let before_count = seg.wrote_count;
        let before_capacity = seg.entries_capacity;
        let before_file_size = seg.current_file_size;

        let assert_unchanged = |seg: &IndexSegment| {
            assert_eq!(&seg.mmap.as_ref().unwrap()[..], &before[..]);
            assert_eq!(seg.wrote_count, before_count);
            assert_eq!(seg.entries_capacity, before_capacity);
            assert_eq!(seg.current_file_size, before_file_size);
        };

        // Prefix validation fails before any slot moves.
        let err = seg
            .insert_entry_slot_at(1, &IndexEntry::new(105, 999, 0), Some(&[7, 8, 9]))
            .unwrap_err();
        assert!(
            format!("{err}").contains("below segment base"),
            "err: {err}"
        );
        assert_unchanged(&seg);

        // Explicit custom length validation fails before any slot moves.
        let err = seg
            .insert_entry_slot_at(1, &IndexEntry::new(105, 1_050, 0), Some(&[1, 2]))
            .unwrap_err();
        assert!(
            format!("{err}").contains("custom bytes length"),
            "err: {err}"
        );
        assert_unchanged(&seg);

        // Insert position validation fails before any slot moves.
        let err = seg
            .insert_entry_slot_at(3, &IndexEntry::new(105, 1_050, 0), None)
            .unwrap_err();
        assert!(
            format!("{err}").contains("exceeds wrote_count"),
            "err: {err}"
        );
        assert_unchanged(&seg);

        // Growth preparation failure leaves the mapping, slots and counter intact.
        let err = seg
            .insert_entry_slot_at_growing(1, &IndexEntry::new(105, 1_050, 0), None, u64::MAX)
            .unwrap_err();
        assert!(format!("{err}").contains("capacity"), "err: {err}");
        assert_unchanged(&seg);

        let timestamps: Vec<i64> = (0..seg.wrote_count)
            .map(|i| seg.read_entry_at_index(i).unwrap().timestamp)
            .collect();
        assert_eq!(timestamps, vec![100, 110]);
        assert!(seg.find_exact(105).is_none());
    }

    #[test]
    fn test_expand_failure_preserves_existing_mapping_and_entries() {
        let dir = temp_dir();
        let sub = dir.join("expand_failure_mapping");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let max = segment_capacity_size(2);
        let mut seg = IndexSegment::create(&sub, 100, max, max, 1_000, 0).unwrap();
        seg.append_entry(&IndexEntry::new(100, 1_000, 0)).unwrap();
        assert!(seg.mmap.is_some());

        assert!(seg.expand_to_capacity(3).is_err());
        assert!(seg.mmap.is_some());
        assert_eq!(seg.wrote_count, 1);
        assert_eq!(seg.find_exact(100).unwrap().block_offset, 1_000);
    }

    #[test]
    fn test_resize_remap_failure_keeps_state_and_reuses_enlarged_file() {
        let dir = temp_dir();
        let sub = dir.join("resize_remap_failure");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let initial = segment_capacity_size(2);
        let max = segment_capacity_size(8);
        let mut seg = IndexSegment::create(&sub, 100, initial, max, 1_000, 0).unwrap();
        seg.append_entry(&IndexEntry::new(100, 1_000, 0)).unwrap();
        seg.append_entry(&IndexEntry::new(110, 1_100, 1)).unwrap();

        let target = seg.entries_capacity + 2;
        let file_size_before = seg.current_file_size;

        seg.fail_next_resize_remap = true;
        let err = seg.resize_to_capacity(target).unwrap_err();
        assert!(format!("{err}").contains("injected"), "err: {err}");

        // Bookkeeping is committed only after a successful remap.
        assert_eq!(seg.wrote_count, 2);
        assert_eq!(seg.entries_capacity, 2);
        assert_eq!(seg.current_file_size, file_size_before);
        #[cfg(not(windows))]
        {
            // Unix keeps the prior view usable after a failed remap.
            assert!(seg.mmap.is_some());
            assert_eq!(seg.find_exact(110).unwrap().block_offset, 1_100);
        }

        // The partially extended file is preserved and never shrunk.
        let grown = OpenOptions::new()
            .read(true)
            .open(&seg.path)
            .unwrap()
            .metadata()
            .unwrap()
            .len();
        assert!(grown > file_size_before);

        // A retry reuses the enlarged aligned file and publishes the capacity.
        seg.ensure_open().unwrap();
        seg.resize_to_capacity(target).unwrap();
        assert!(seg.current_file_size >= grown);
        assert!(seg.entries_capacity >= target);
        assert_eq!(seg.find_exact(110).unwrap().block_offset, 1_100);
    }

    #[test]
    fn test_create_exclusive_refuses_existing_file() {
        let dir = temp_dir();
        let sub = dir.join("create_exclusive");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let seg =
            IndexSegment::create_exclusive_with_compression(&sub, 100, 4096, 4096, 6, 0, 1_000, 0)
                .unwrap();
        let path = seg.path.clone();
        drop(seg);
        assert!(path.exists());
        assert!(IndexSegment::create_exclusive_with_compression(
            &sub, 100, 4096, 4096, 6, 0, 1_000, 0
        )
        .is_err());
    }

    #[test]
    fn test_index_data_three_byte_roundtrip_and_no_padding() {
        let dir = temp_dir();
        let sub = dir.join("index_data_roundtrip");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        let first = IndexEntry::new(10, 1_000, 1);
        let second = IndexEntry::new(11, 1_010, 2);
        seg.append_entry_with_index_data(&first, Some(&[0x11, 0x22, 0x33]))
            .unwrap();
        seg.append_entry_with_index_data(&second, Some(&[0x44, 0x55, 0x66]))
            .unwrap();

        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![0x11, 0x22, 0x33]
        );
        assert_eq!(
            seg.find_entry_with_index_data_cs(11, false).unwrap().1,
            vec![0x44, 0x55, 0x66]
        );
        let (found, custom) = seg.find_entry_with_index_data_cs(11, false).unwrap();
        assert_eq!(found, second);
        assert_eq!(custom, vec![0x44, 0x55, 0x66]);

        let path = seg.path.clone();
        seg.sync().unwrap();
        drop(seg);

        let reopened = IndexSegment::open(&path, 0, 4096, 3).unwrap();
        assert_eq!(
            reopened.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![0x11, 0x22, 0x33]
        );
        // Alignment padding after the 3 custom bytes stays zero.
        let padding = reopened.header_size as usize + 16 + 3;
        assert!(reopened.mmap.as_ref().unwrap()[padding..padding + 5]
            .iter()
            .all(|byte| *byte == 0));
    }

    #[test]
    fn test_index_data_overwrite_preserves_replaces_and_delete_clears() {
        let dir = temp_dir();
        let sub = dir.join("index_data_overwrite");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        let original = IndexEntry::new(10, 1_000, 1);
        seg.append_entry_with_index_data(&original, Some(&[1, 2, 3]))
            .unwrap();

        // No explicit bytes: a real -> real rewrite preserves the region.
        let old = seg
            .overwrite_entry_with_index_data(0, &IndexEntry::new(10, 1_010, 2), None)
            .unwrap();
        assert_eq!(old, original);
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![1, 2, 3]
        );

        // Explicit bytes replace the whole region.
        seg.overwrite_entry_with_index_data(0, &IndexEntry::new(10, 1_020, 3), Some(&[4, 5, 6]))
            .unwrap();
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![4, 5, 6]
        );

        // Wrong explicit length is rejected without touching the slot.
        assert!(seg
            .overwrite_entry_with_index_data(0, &IndexEntry::new(10, 1_030, 4), Some(&[9, 9]))
            .is_err());
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![4, 5, 6]
        );

        // Delete clears the region even when old bytes were nonzero.
        seg.overwrite_entry_with_index_data(
            0,
            &IndexEntry::new(10, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER),
            None,
        )
        .unwrap();
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![0, 0, 0]
        );

        // Default reinsertion treats a filler as a new real entry.
        seg.overwrite_entry_with_index_data(0, &IndexEntry::new(10, 1_040, 5), None)
            .unwrap();
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![0, 0, 0]
        );
    }

    #[test]
    fn test_sparse_overwrite_if_present_decodes_once_and_stable_noop() {
        let dir = temp_dir();
        let sub = dir.join("sparse_overwrite_single_decode");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        let first = IndexEntry::new(10, 1_010, 1);
        let target = IndexEntry::new(20, 1_020, 2);
        seg.append_entry_with_index_data(&first, Some(&[1, 2, 3]))
            .unwrap();
        seg.append_entry_with_index_data(&target, Some(&[4, 5, 6]))
            .unwrap();

        // The found path decodes the old slot once and reuses it to write.
        test_hooks::reset_old_slot_decodes();
        let old = seg
            .overwrite_sparse_entry_if_present(&IndexEntry::new(20, 1_025, 3), Some(&[7, 8, 9]))
            .unwrap();
        assert_eq!(old, Some(target));
        assert_eq!(
            test_hooks::old_slot_decodes(),
            1,
            "found sparse overwrite must decode the old entry exactly once"
        );
        let (entry, custom) = seg.find_entry_with_index_data_cs(20, false).unwrap();
        assert_eq!(entry, IndexEntry::new(20, 1_025, 3));
        assert_eq!(custom, vec![7, 8, 9]);

        // Repeating the identical write with no explicit bytes is a stable
        // no-op: one lookup decode and no dirtying.
        seg.sync().unwrap();
        assert!(seg.is_flushed);
        test_hooks::reset_old_slot_decodes();
        let old = seg
            .overwrite_sparse_entry_if_present(&IndexEntry::new(20, 1_025, 3), None)
            .unwrap();
        assert_eq!(old, Some(IndexEntry::new(20, 1_025, 3)));
        assert_eq!(test_hooks::old_slot_decodes(), 1);
        assert!(
            seg.is_flushed,
            "no-op sparse overwrite must not dirty the segment"
        );
        assert_eq!(
            seg.find_entry_with_index_data_cs(20, false).unwrap().1,
            vec![7, 8, 9]
        );

        // A missing timestamp is a miss and never decodes a slot.
        test_hooks::reset_old_slot_decodes();
        assert_eq!(
            seg.overwrite_sparse_entry_if_present(&IndexEntry::new(15, 1_015, 0), None)
                .unwrap(),
            None
        );
        assert_eq!(test_hooks::old_slot_decodes(), 0);
        assert_eq!(seg.find_exact(10).unwrap(), first);
    }

    #[test]
    fn test_sparse_overwrite_if_present_custom_and_filler_handling() {
        let dir = temp_dir();
        let sub = dir.join("sparse_overwrite_custom_filler");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        let original = IndexEntry::new(10, 1_010, 1);
        seg.append_entry_with_index_data(&original, Some(&[1, 2, 3]))
            .unwrap();

        // Real -> real with default bytes preserves the existing region.
        let old = seg
            .overwrite_sparse_entry_if_present(&IndexEntry::new(10, 1_020, 2), None)
            .unwrap();
        assert_eq!(old, Some(original));
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![1, 2, 3]
        );

        // Real -> real with explicit bytes replaces the whole region.
        seg.overwrite_sparse_entry_if_present(&IndexEntry::new(10, 1_030, 3), Some(&[4, 5, 6]))
            .unwrap();
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![4, 5, 6]
        );

        // Wrong explicit length is rejected before touching the slot.
        assert!(seg
            .overwrite_sparse_entry_if_present(&IndexEntry::new(10, 1_035, 4), Some(&[9, 9]))
            .is_err());
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![4, 5, 6]
        );

        // Real -> filler clears the region even when the old bytes were nonzero.
        seg.overwrite_sparse_entry_if_present(
            &IndexEntry::new(10, BLOCK_OFFSET_FILLER, IN_BLOCK_OFFSET_FILLER),
            None,
        )
        .unwrap();
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![0, 0, 0]
        );

        // Filler resurrection through the sparse path starts from zero bytes.
        seg.overwrite_sparse_entry_if_present(&IndexEntry::new(10, 1_040, 5), None)
            .unwrap();
        let (entry, custom) = seg.find_entry_with_index_data_cs(10, false).unwrap();
        assert_eq!(entry, IndexEntry::new(10, 1_040, 5));
        assert_eq!(custom, vec![0, 0, 0]);
    }

    #[test]
    fn test_sparse_overwrite_if_present_corrupt_slot_miss_and_failure_atomic() {
        let dir = temp_dir();
        let sub = dir.join("sparse_overwrite_corrupt_atomic");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        let original = IndexEntry::new(10, 1_010, 1);
        seg.append_entry_with_index_data(&original, Some(&[1, 2, 3]))
            .unwrap();
        seg.sync().unwrap();

        // A wrong explicit width fails before any lookup/decode and leaves the
        // complete slot untouched.
        let stride = seg.entry_stride;
        let pos = seg.header_size as usize;
        let before = seg.mmap.as_ref().unwrap()[pos..pos + stride].to_vec();
        test_hooks::reset_old_slot_decodes();
        assert!(seg
            .overwrite_sparse_entry_if_present(&IndexEntry::new(10, 1_020, 2), Some(&[9, 9]))
            .is_err());
        assert_eq!(test_hooks::old_slot_decodes(), 0);
        assert_eq!(&seg.mmap.as_ref().unwrap()[pos..pos + stride], &before[..]);
        assert_eq!(seg.find_exact(10).unwrap(), original);

        // A slot that fails to decode is treated as a miss, not a rewrite.
        seg.corrupt_alignment_padding_at(0);
        let corrupt = seg.mmap.as_ref().unwrap()[pos..pos + stride].to_vec();
        assert_eq!(
            seg.overwrite_sparse_entry_if_present(&IndexEntry::new(10, 1_030, 3), None)
                .unwrap(),
            None
        );
        assert_eq!(&seg.mmap.as_ref().unwrap()[pos..pos + stride], &corrupt[..]);
    }

    #[test]
    fn test_prepared_index_data_update_validates_and_commits() {
        let dir = temp_dir();
        let sub = dir.join("prepared_index_data_update");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 3).unwrap();
        let entry = IndexEntry::new(10, 1_000, 1);
        seg.append_entry_with_index_data(&entry, Some(&[1, 2, 3]))
            .unwrap();
        seg.sync().unwrap();
        assert!(seg.is_flushed);

        // Wrong explicit length, out-of-range slot, and filler entries fail
        // before writing.
        let too_short = [7u8, 7];
        assert!(seg
            .prepare_index_data_update(0, entry, Some(&too_short))
            .is_err());
        assert!(seg.prepare_index_data_update(1, entry, None).is_err());
        assert!(seg
            .prepare_index_data_update(0, IndexEntry::new(10, u64::MAX, u16::MAX), None)
            .is_err());
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![1, 2, 3]
        );

        let replacement = [9u8, 8, 7];
        let guard = seg
            .prepare_index_data_update(0, entry, Some(&replacement))
            .unwrap();
        assert_eq!(guard.old_entry(), entry);
        guard.commit();

        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![9, 8, 7]
        );
        assert!(!seg.is_flushed, "commit must mark the segment dirty");

        // `None` is a no-change guard: preserves bytes, no allocation, no dirtying.
        seg.sync().unwrap();
        assert!(seg.is_flushed);
        let guard = seg.prepare_index_data_update(0, entry, None).unwrap();
        guard.commit();
        assert_eq!(
            seg.find_entry_with_index_data_cs(10, false).unwrap().1,
            vec![9, 8, 7]
        );
        assert!(
            seg.is_flushed,
            "None commit must not mark the segment dirty"
        );
    }

    #[test]
    fn test_prepared_index_data_update_zero_sized_commit_is_noop() {
        let dir = temp_dir();
        let sub = dir.join("prepared_index_data_zero_sized");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 0, 4096, 4096, 1_000, 0).unwrap();
        let entry = IndexEntry::new(10, 1_000, 1);
        seg.append_entry(&entry).unwrap();
        seg.sync().unwrap();
        assert!(seg.is_flushed);

        let empty: [u8; 0] = [];
        for index_data in [Some(empty.as_slice()), None] {
            let guard = seg.prepare_index_data_update(0, entry, index_data).unwrap();
            assert_eq!(guard.old_entry(), entry);
            guard.commit();
            assert!(
                seg.is_flushed,
                "zero-size commit must not mark the segment dirty"
            );
        }
    }

    #[test]
    fn test_open_allows_sparse_segment_first_entry_after_start() {
        let dir = temp_dir();
        let sub = dir.join("open_sparse_first_after_start");
        let _ = std::fs::remove_dir_all(&sub);
        std::fs::create_dir_all(&sub).unwrap();

        let mut seg = IndexSegment::create(&sub, 68, 4096, 4096, 1_000, 0).unwrap();
        seg.append_entry(&IndexEntry::new(85, 1_000, 0)).unwrap();
        let path = seg.path.clone();
        seg.sync().unwrap();
        drop(seg);

        assert!(inspect_index_file(&path, 68, 0, 4096, false).is_ok());
        let reopened = IndexSegment::open(&path, 68, 4096, 0).unwrap();
        assert_eq!(reopened.start_timestamp, 68);
        assert_eq!(reopened.wrote_count, 1);
        assert_eq!(reopened.find_exact(85).unwrap().timestamp, 85);
    }
}
