use std::path::Path;

use crate::dataset::DataSetKey;
use crate::error::{Result, TmslError};
use crate::index::segment::IndexEntry;
use crate::util::PATH_COMPONENT_MAX_LEN;

const LOG_CREATE_DATASET: u8 = 0x01;
const LOG_DROP_DATASET: u8 = 0x02;
const LOG_DATA_WRITE: u8 = 0x11;
const LOG_DATA_DELETE: u8 = 0x12;
const LOG_DATA_APPEND: u8 = 0x13;
const LOG_INDEX_DATA_WRITE: u8 = 0x14;

const TV_ID_U8: u8 = 0x01;
const TV_ID_U16: u8 = 0x02;
const TV_ID_U32: u8 = 0x03;
const TV_ID_U64: u8 = 0x04;

const TV_NAME_OR_INDEX: u8 = 0x10;
const TV_TYPE_OR_APPEND_INFO: u8 = 0x11;
const TV_METADATA: u8 = 0x12;
const TV_INDEX_DATA: u8 = 0x13;
const TV_INDEX_DATA_TIMESTAMP: u8 = 0x14;
const TV_INDEX_DATA_OFFSET: u8 = 0x15;

const INDEX_INFO_LEN: usize = 18;
const APPEND_INFO_LEN: usize = 8;

pub(crate) const JOURNAL_FIELD_VALUE_MAX_LEN: usize = u16::MAX as usize;
pub(crate) const JOURNAL_TEXT_MAX_LEN: usize = PATH_COMPONENT_MAX_LEN;

/// Upper bound of the fixed-layout data record payload (log type, canonical
/// identifier, index_info and append_info).
pub(crate) const JOURNAL_FIXED_RECORD_MAX_LEN: usize = 1 + (1 + 8) + (1 + 18) + (1 + 8);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JournalRecordKind {
    CreateDataset,
    DropDataset,
    DataWrite,
    DataDelete,
    DataAppend,
    IndexDataWrite,
    Unknown(u8),
}

impl JournalRecordKind {
    fn to_log_type(self) -> u8 {
        match self {
            JournalRecordKind::CreateDataset => LOG_CREATE_DATASET,
            JournalRecordKind::DropDataset => LOG_DROP_DATASET,
            JournalRecordKind::DataWrite => LOG_DATA_WRITE,
            JournalRecordKind::DataDelete => LOG_DATA_DELETE,
            JournalRecordKind::DataAppend => LOG_DATA_APPEND,
            JournalRecordKind::IndexDataWrite => LOG_INDEX_DATA_WRITE,
            JournalRecordKind::Unknown(t) => t,
        }
    }

    fn from_log_type(t: u8) -> Self {
        match t {
            LOG_CREATE_DATASET => JournalRecordKind::CreateDataset,
            LOG_DROP_DATASET => JournalRecordKind::DropDataset,
            LOG_DATA_WRITE => JournalRecordKind::DataWrite,
            LOG_DATA_DELETE => JournalRecordKind::DataDelete,
            LOG_DATA_APPEND => JournalRecordKind::DataAppend,
            LOG_INDEX_DATA_WRITE => JournalRecordKind::IndexDataWrite,
            other => JournalRecordKind::Unknown(other),
        }
    }

    /// Exact encoded payload length for records that may carry INDEX_DATA.
    pub(crate) fn index_data_payload_len(
        self,
        identifier: u64,
        index_data_len: usize,
    ) -> Result<usize> {
        if index_data_len == 0 {
            return Err(TmslError::InvalidData(
                "journal INDEX_DATA must not be empty".into(),
            ));
        }
        let index_data_len = u32::try_from(index_data_len)
            .map_err(|_| TmslError::InvalidData("journal INDEX_DATA length exceeds u32".into()))?
            as usize;
        let identifier_len = identifier_tv_len(identifier)?;
        let fixed_overhead = match self {
            JournalRecordKind::DataWrite => 1 + (1 + INDEX_INFO_LEN) + (1 + 4),
            JournalRecordKind::DataAppend => {
                1 + (1 + INDEX_INFO_LEN) + (1 + APPEND_INFO_LEN) + (1 + 4)
            }
            JournalRecordKind::IndexDataWrite => 1 + (1 + 4) + (1 + 8) + (1 + 4),
            JournalRecordKind::CreateDataset
            | JournalRecordKind::DropDataset
            | JournalRecordKind::DataDelete
            | JournalRecordKind::Unknown(_) => {
                return Err(TmslError::InvalidData(
                    "journal record kind does not support INDEX_DATA".into(),
                ));
            }
        };
        let payload_len = fixed_overhead
            .checked_add(identifier_len)
            .and_then(|v| v.checked_add(index_data_len))
            .ok_or_else(|| TmslError::InvalidData("journal payload length overflow".into()))?;
        u32::try_from(payload_len)
            .map_err(|_| TmslError::InvalidData("journal payload length exceeds u32".into()))?;
        Ok(payload_len)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalIndexInfo {
    pub timestamp: i64,
    pub block_offset: u64,
    pub in_block_offset: u16,
}

impl From<IndexEntry> for JournalIndexInfo {
    fn from(entry: IndexEntry) -> Self {
        Self {
            timestamp: entry.timestamp,
            block_offset: entry.block_offset,
            in_block_offset: entry.in_block_offset,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalAppendInfo {
    pub data_offset: u32,
    pub data_len: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalRecord {
    pub kind: JournalRecordKind,
    pub dataset_identifier: u64,
    pub name: Option<String>,
    pub dataset_type: Option<String>,
    pub metadata: Option<Vec<u8>>,
    pub index_info: Option<JournalIndexInfo>,
    pub append_info: Option<JournalAppendInfo>,
    pub index_data: Option<Vec<u8>>,
    pub index_data_timestamp: Option<i64>,
    pub index_data_offset: Option<u32>,
}

impl JournalRecord {
    pub fn create(
        dataset_identifier: u64,
        name: &str,
        dataset_type: &str,
        metadata: Vec<u8>,
    ) -> Self {
        Self {
            kind: JournalRecordKind::CreateDataset,
            dataset_identifier,
            name: Some(name.to_string()),
            dataset_type: Some(dataset_type.to_string()),
            metadata: Some(metadata),
            index_info: None,
            append_info: None,
            index_data: None,
            index_data_timestamp: None,
            index_data_offset: None,
        }
    }

    pub fn drop_dataset(
        dataset_identifier: u64,
        name: &str,
        dataset_type: &str,
        metadata: Vec<u8>,
    ) -> Self {
        Self {
            kind: JournalRecordKind::DropDataset,
            dataset_identifier,
            name: Some(name.to_string()),
            dataset_type: Some(dataset_type.to_string()),
            metadata: Some(metadata),
            index_info: None,
            append_info: None,
            index_data: None,
            index_data_timestamp: None,
            index_data_offset: None,
        }
    }

    pub fn data_write(dataset_identifier: u64, entry: IndexEntry) -> Self {
        Self {
            kind: JournalRecordKind::DataWrite,
            dataset_identifier,
            name: None,
            dataset_type: None,
            metadata: None,
            index_info: Some(entry.into()),
            append_info: None,
            index_data: None,
            index_data_timestamp: None,
            index_data_offset: None,
        }
    }

    pub fn data_delete(dataset_identifier: u64, entry: IndexEntry) -> Self {
        Self {
            kind: JournalRecordKind::DataDelete,
            dataset_identifier,
            name: None,
            dataset_type: None,
            metadata: None,
            index_info: Some(entry.into()),
            append_info: None,
            index_data: None,
            index_data_timestamp: None,
            index_data_offset: None,
        }
    }

    pub fn data_append(
        dataset_identifier: u64,
        entry: IndexEntry,
        data_offset: u32,
        data_len: u32,
    ) -> Self {
        Self {
            kind: JournalRecordKind::DataAppend,
            dataset_identifier,
            name: None,
            dataset_type: None,
            metadata: None,
            index_info: Some(entry.into()),
            append_info: Some(JournalAppendInfo {
                data_offset,
                data_len,
            }),
            index_data: None,
            index_data_timestamp: None,
            index_data_offset: None,
        }
    }

    pub fn index_data_write(
        dataset_identifier: u64,
        timestamp: i64,
        index_data_offset: u32,
        index_data: Vec<u8>,
    ) -> Self {
        Self {
            kind: JournalRecordKind::IndexDataWrite,
            dataset_identifier,
            name: None,
            dataset_type: None,
            metadata: None,
            index_info: None,
            append_info: None,
            index_data: Some(index_data),
            index_data_timestamp: Some(timestamp),
            index_data_offset: Some(index_data_offset),
        }
    }

    pub(crate) fn is_fixed_layout(&self) -> bool {
        matches!(
            self.kind,
            JournalRecordKind::DataWrite
                | JournalRecordKind::DataDelete
                | JournalRecordKind::DataAppend
        ) && self.index_data.is_none()
            && self.index_data_timestamp.is_none()
            && self.index_data_offset.is_none()
    }

    /// Encodes a fixed-layout data record into a caller-provided stack buffer.
    ///
    /// Only `DataWrite`, `DataDelete` and `DataAppend` records are supported;
    /// create/drop records stay on the variable-length `Vec` path. The shared
    /// field encoders keep the produced bytes identical to `encode`.
    /// Writes the shared fixed data prefix (`log_type`, canonical identifier,
    /// `index_info` and optional `append_info`) into the stack buffer.
    fn write_data_prefix<'a>(
        &self,
        buf: &'a mut [u8; JOURNAL_FIXED_RECORD_MAX_LEN],
    ) -> Result<&'a [u8]> {
        let mut pos = 0;
        buf[pos] = self.kind.to_log_type();
        pos += 1;
        pos += write_identifier_tv(buf, pos, self.dataset_identifier)?;

        let index = self
            .index_info
            .ok_or_else(|| TmslError::InvalidData("journal index_info is missing".into()))?;
        buf[pos] = TV_NAME_OR_INDEX;
        pos += 1;
        write_index_info(&mut buf[pos..pos + INDEX_INFO_LEN], &index);
        pos += INDEX_INFO_LEN;

        if self.kind == JournalRecordKind::DataAppend {
            let append = self
                .append_info
                .ok_or_else(|| TmslError::InvalidData("journal append_info is missing".into()))?;
            buf[pos] = TV_TYPE_OR_APPEND_INFO;
            pos += 1;
            write_append_info(&mut buf[pos..pos + APPEND_INFO_LEN], &append);
            pos += APPEND_INFO_LEN;
        }

        Ok(&buf[..pos])
    }

    pub(crate) fn encode_fixed<'a>(
        &self,
        buf: &'a mut [u8; JOURNAL_FIXED_RECORD_MAX_LEN],
    ) -> Result<&'a [u8]> {
        match self.kind {
            JournalRecordKind::DataWrite
            | JournalRecordKind::DataDelete
            | JournalRecordKind::DataAppend => {}
            JournalRecordKind::CreateDataset
            | JournalRecordKind::DropDataset
            | JournalRecordKind::IndexDataWrite
            | JournalRecordKind::Unknown(_) => {
                return Err(TmslError::InvalidData(
                    "journal record is not a fixed-layout data record".into(),
                ));
            }
        }
        if self.index_data.is_some()
            || self.index_data_timestamp.is_some()
            || self.index_data_offset.is_some()
        {
            return Err(TmslError::InvalidData(
                "journal record with index data requires variable-length encoding".into(),
            ));
        }
        self.write_data_prefix(buf)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.is_fixed_layout() {
            let mut buf = [0u8; JOURNAL_FIXED_RECORD_MAX_LEN];
            return Ok(self.encode_fixed(&mut buf)?.to_vec());
        }

        match self.kind {
            JournalRecordKind::CreateDataset | JournalRecordKind::DropDataset => {
                let mut out = Vec::new();
                out.push(self.kind.to_log_type());
                push_identifier_tv(&mut out, self.dataset_identifier)?;
                if self.index_data.is_some()
                    || self.index_data_timestamp.is_some()
                    || self.index_data_offset.is_some()
                {
                    return Err(TmslError::InvalidData(
                        "journal create/drop record must not contain index data fields".into(),
                    ));
                }
                let name = self
                    .name
                    .as_deref()
                    .ok_or_else(|| TmslError::InvalidData("journal name is missing".into()))?;
                let dataset_type = self.dataset_type.as_deref().ok_or_else(|| {
                    TmslError::InvalidData("journal dataset type is missing".into())
                })?;
                validate_journal_text_field("journal name", name)?;
                validate_journal_text_field("journal dataset type", dataset_type)?;
                let metadata = self
                    .metadata
                    .as_ref()
                    .ok_or_else(|| TmslError::InvalidData("journal metadata is missing".into()))?;
                push_len_prefixed_tv(&mut out, TV_NAME_OR_INDEX, name.as_bytes())?;
                push_len_prefixed_tv(&mut out, TV_TYPE_OR_APPEND_INFO, dataset_type.as_bytes())?;
                push_len_prefixed_tv(&mut out, TV_METADATA, metadata)?;
                u32::try_from(out.len()).map_err(|_| {
                    TmslError::InvalidData("journal record payload exceeds u32".into())
                })?;
                Ok(out)
            }
            JournalRecordKind::DataWrite
            | JournalRecordKind::DataDelete
            | JournalRecordKind::DataAppend => {
                validate_identifier(self.dataset_identifier)?;
                if self.index_data_timestamp.is_some() || self.index_data_offset.is_some() {
                    return Err(TmslError::InvalidData(
                        "journal index_data target fields are only valid for 0x14 records".into(),
                    ));
                }
                let mut prefix_buf = [0u8; JOURNAL_FIXED_RECORD_MAX_LEN];
                let prefix = self.write_data_prefix(&mut prefix_buf)?;
                let bytes = self.index_data.as_deref().ok_or_else(|| {
                    TmslError::InvalidData("journal index_data is missing".into())
                })?;
                if self.kind == JournalRecordKind::DataDelete {
                    return Err(TmslError::InvalidData(
                        "journal INDEX_DATA is not supported for journal delete records".into(),
                    ));
                }
                let expected_len = self
                    .kind
                    .index_data_payload_len(self.dataset_identifier, bytes.len())?;
                let mut out = Vec::with_capacity(expected_len);
                out.extend_from_slice(prefix);
                push_index_data_tv(&mut out, bytes)?;
                finish_new_payload(out, expected_len)
            }
            JournalRecordKind::IndexDataWrite => {
                validate_identifier(self.dataset_identifier)?;
                if self.name.is_some()
                    || self.dataset_type.is_some()
                    || self.metadata.is_some()
                    || self.index_info.is_some()
                    || self.append_info.is_some()
                {
                    return Err(TmslError::InvalidData(
                        "journal 0x14 record contains fields outside its schema".into(),
                    ));
                }
                let bytes = self.index_data.as_deref().ok_or_else(|| {
                    TmslError::InvalidData("journal INDEX_DATA is missing".into())
                })?;
                let timestamp = self.index_data_timestamp.ok_or_else(|| {
                    TmslError::InvalidData("journal index_data timestamp is missing".into())
                })?;
                let offset = self.index_data_offset.ok_or_else(|| {
                    TmslError::InvalidData("journal index_data offset is missing".into())
                })?;
                validate_index_data_range(offset, bytes.len())?;
                let expected_len = self
                    .kind
                    .index_data_payload_len(self.dataset_identifier, bytes.len())?;
                let mut out = Vec::with_capacity(expected_len);
                out.push(self.kind.to_log_type());
                push_identifier_tv(&mut out, self.dataset_identifier)?;
                push_index_data_tv(&mut out, bytes)?;
                out.push(TV_INDEX_DATA_TIMESTAMP);
                out.extend_from_slice(&timestamp.to_le_bytes());
                out.push(TV_INDEX_DATA_OFFSET);
                out.extend_from_slice(&offset.to_le_bytes());
                finish_new_payload(out, expected_len)
            }
            JournalRecordKind::Unknown(_) => Err(TmslError::InvalidData(
                "unknown journal log type cannot be encoded".into(),
            )),
        }
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        if buf.is_empty() {
            return Err(TmslError::InvalidData("journal record too short".into()));
        }
        let kind = JournalRecordKind::from_log_type(buf[0]);
        let mut off = 1;
        let dataset_identifier = parse_identifier_tv(buf, &mut off)?;
        let mut name = None;
        let mut dataset_type = None;
        let mut metadata = None;
        let mut index_info = None;
        let mut append_info = None;
        let mut index_data = None;
        let mut index_data_timestamp = None;
        let mut index_data_offset = None;
        match kind {
            JournalRecordKind::CreateDataset | JournalRecordKind::DropDataset => {
                expect_field(buf, &mut off, TV_NAME_OR_INDEX)?;
                name = Some(read_len_prefixed_utf8(buf, &mut off, "journal name")?);
                expect_field(buf, &mut off, TV_TYPE_OR_APPEND_INFO)?;
                dataset_type = Some(read_len_prefixed_utf8(
                    buf,
                    &mut off,
                    "journal dataset type",
                )?);
                expect_field(buf, &mut off, TV_METADATA)?;
                metadata = Some(read_len_prefixed_bytes(buf, &mut off, "journal metadata")?);
            }
            JournalRecordKind::DataWrite
            | JournalRecordKind::DataDelete
            | JournalRecordKind::DataAppend => {
                expect_field(buf, &mut off, TV_NAME_OR_INDEX)?;
                let bytes = read_fixed_bytes(buf, &mut off, INDEX_INFO_LEN, "journal index_info")?;
                index_info = Some(JournalIndexInfo {
                    timestamp: i64::from_le_bytes(bytes[0..8].try_into().unwrap()),
                    block_offset: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
                    in_block_offset: u16::from_le_bytes(bytes[16..18].try_into().unwrap()),
                });
                if kind == JournalRecordKind::DataAppend {
                    expect_field(buf, &mut off, TV_TYPE_OR_APPEND_INFO)?;
                    let append_bytes =
                        read_fixed_bytes(buf, &mut off, APPEND_INFO_LEN, "journal append_info")?;
                    append_info = Some(JournalAppendInfo {
                        data_offset: u32::from_le_bytes(append_bytes[0..4].try_into().unwrap()),
                        data_len: u32::from_le_bytes(append_bytes[4..8].try_into().unwrap()),
                    });
                }
                if matches!(
                    kind,
                    JournalRecordKind::DataWrite | JournalRecordKind::DataAppend
                ) && off < buf.len()
                    && buf[off] == TV_INDEX_DATA
                {
                    expect_field(buf, &mut off, TV_INDEX_DATA)?;
                    index_data = Some(read_index_data_tv(buf, &mut off)?);
                }
            }
            JournalRecordKind::IndexDataWrite => {
                expect_field(buf, &mut off, TV_INDEX_DATA)?;
                let bytes = read_index_data_tv(buf, &mut off)?;
                expect_field(buf, &mut off, TV_INDEX_DATA_TIMESTAMP)?;
                let timestamp_bytes =
                    read_fixed_bytes(buf, &mut off, 8, "journal index_data timestamp")?;
                let timestamp = i64::from_le_bytes(timestamp_bytes.try_into().unwrap());
                expect_field(buf, &mut off, TV_INDEX_DATA_OFFSET)?;
                let offset_bytes = read_fixed_bytes(buf, &mut off, 4, "journal index_data offset")?;
                let offset = u32::from_le_bytes(offset_bytes.try_into().unwrap());
                validate_index_data_range(offset, bytes.len())?;
                index_data = Some(bytes);
                index_data_timestamp = Some(timestamp);
                index_data_offset = Some(offset);
            }
            JournalRecordKind::Unknown(_) => {
                return Err(TmslError::InvalidData("unknown journal log type".into()));
            }
        }
        if off != buf.len() {
            return Err(TmslError::InvalidData(
                "journal record contains schema-unknown fields or trailing bytes".into(),
            ));
        }

        Ok(Self {
            kind,
            dataset_identifier,
            name,
            dataset_type,
            metadata,
            index_info,
            append_info,
            index_data,
            index_data_timestamp,
            index_data_offset,
        })
    }
}

fn finish_new_payload(out: Vec<u8>, expected_len: usize) -> Result<Vec<u8>> {
    if out.len() != expected_len {
        return Err(TmslError::InvalidData(
            "journal record payload length mismatch".into(),
        ));
    }
    Ok(out)
}

fn push_index_data_tv(out: &mut Vec<u8>, value: &[u8]) -> Result<()> {
    let len = u32::try_from(value.len())
        .map_err(|_| TmslError::InvalidData("journal INDEX_DATA length exceeds u32".into()))?;
    if len == 0 {
        return Err(TmslError::InvalidData(
            "journal INDEX_DATA must not be empty".into(),
        ));
    }
    out.push(TV_INDEX_DATA);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value);
    Ok(())
}

fn read_index_data_tv(buf: &[u8], off: &mut usize) -> Result<Vec<u8>> {
    let len = read_u32(buf, off)?;
    if len == 0 {
        return Err(TmslError::InvalidData(
            "journal INDEX_DATA must not be empty".into(),
        ));
    }
    Ok(read_fixed_bytes(buf, off, len as usize, "journal INDEX_DATA")?.to_vec())
}

fn validate_index_data_range(offset: u32, len: usize) -> Result<()> {
    let len = u32::try_from(len)
        .map_err(|_| TmslError::InvalidData("journal INDEX_DATA length exceeds u32".into()))?;
    if offset.checked_add(len).is_none() {
        return Err(TmslError::InvalidData(
            "journal index_data range overflows u32".into(),
        ));
    }
    Ok(())
}

fn identifier_tv_len(identifier: u64) -> Result<usize> {
    validate_identifier(identifier)?;
    Ok(match identifier_type(identifier) {
        TV_ID_U8 => 2,
        TV_ID_U16 => 3,
        TV_ID_U32 => 5,
        TV_ID_U64 => 9,
        _ => unreachable!(),
    })
}

fn push_len_prefixed_tv(out: &mut Vec<u8>, t: u8, value: &[u8]) -> Result<()> {
    validate_field_value_len("journal field value", value.len())?;
    let len = value.len() as u16;
    out.push(t);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value);
    Ok(())
}

fn push_identifier_tv(out: &mut Vec<u8>, identifier: u64) -> Result<()> {
    validate_identifier(identifier)?;
    if let Ok(value) = u8::try_from(identifier) {
        out.push(TV_ID_U8);
        out.push(value);
    } else if let Ok(value) = u16::try_from(identifier) {
        out.push(TV_ID_U16);
        out.extend_from_slice(&value.to_le_bytes());
    } else if let Ok(value) = u32::try_from(identifier) {
        out.push(TV_ID_U32);
        out.extend_from_slice(&value.to_le_bytes());
    } else {
        out.push(TV_ID_U64);
        out.extend_from_slice(&identifier.to_le_bytes());
    }
    Ok(())
}

fn write_identifier_tv(buf: &mut [u8], pos: usize, identifier: u64) -> Result<usize> {
    validate_identifier(identifier)?;
    if let Ok(value) = u8::try_from(identifier) {
        buf[pos] = TV_ID_U8;
        buf[pos + 1] = value;
        Ok(2)
    } else if let Ok(value) = u16::try_from(identifier) {
        buf[pos] = TV_ID_U16;
        buf[pos + 1..pos + 3].copy_from_slice(&value.to_le_bytes());
        Ok(3)
    } else if let Ok(value) = u32::try_from(identifier) {
        buf[pos] = TV_ID_U32;
        buf[pos + 1..pos + 5].copy_from_slice(&value.to_le_bytes());
        Ok(5)
    } else {
        buf[pos] = TV_ID_U64;
        buf[pos + 1..pos + 9].copy_from_slice(&identifier.to_le_bytes());
        Ok(9)
    }
}

fn write_index_info(out: &mut [u8], index: &JournalIndexInfo) {
    out[0..8].copy_from_slice(&index.timestamp.to_le_bytes());
    out[8..16].copy_from_slice(&index.block_offset.to_le_bytes());
    out[16..18].copy_from_slice(&index.in_block_offset.to_le_bytes());
}

fn write_append_info(out: &mut [u8], append: &JournalAppendInfo) {
    out[0..4].copy_from_slice(&append.data_offset.to_le_bytes());
    out[4..8].copy_from_slice(&append.data_len.to_le_bytes());
}

fn parse_identifier_tv(buf: &[u8], off: &mut usize) -> Result<u64> {
    if *off >= buf.len() {
        return Err(TmslError::InvalidData(
            "journal identifier field missing".into(),
        ));
    }
    let t = buf[*off];
    *off += 1;
    let identifier = match t {
        TV_ID_U8 => read_u8(buf, off)? as u64,
        TV_ID_U16 => read_u16(buf, off)? as u64,
        TV_ID_U32 => read_u32(buf, off)? as u64,
        TV_ID_U64 => read_u64(buf, off)?,
        _ => {
            return Err(TmslError::InvalidData(
                "journal identifier field missing".into(),
            ));
        }
    };
    validate_identifier(identifier)?;
    if identifier_type(identifier) != t {
        return Err(TmslError::InvalidData(
            "journal identifier must use minimal encoding".into(),
        ));
    }
    Ok(identifier)
}

fn identifier_type(identifier: u64) -> u8 {
    if identifier <= u8::MAX as u64 {
        TV_ID_U8
    } else if identifier <= u16::MAX as u64 {
        TV_ID_U16
    } else if identifier <= u32::MAX as u64 {
        TV_ID_U32
    } else {
        TV_ID_U64
    }
}

fn validate_identifier(identifier: u64) -> Result<()> {
    if identifier == 0 {
        Err(TmslError::InvalidData(
            "journal dataset identifier must be > 0".into(),
        ))
    } else {
        Ok(())
    }
}

fn expect_field(buf: &[u8], off: &mut usize, expected: u8) -> Result<()> {
    if *off >= buf.len() {
        return Err(TmslError::InvalidData("journal field missing".into()));
    }
    let actual = buf[*off];
    *off += 1;
    if actual != expected {
        return Err(TmslError::InvalidData(format!(
            "journal field type 0x{actual:02x} does not match expected 0x{expected:02x}"
        )));
    }
    Ok(())
}

fn read_len_prefixed_utf8(buf: &[u8], off: &mut usize, label: &str) -> Result<String> {
    let bytes = read_len_prefixed_bytes(buf, off, label)?;
    let value = std::str::from_utf8(&bytes)
        .map_err(|e| TmslError::InvalidData(e.to_string()))?
        .to_string();
    validate_journal_text_field(label, &value)?;
    Ok(value)
}

fn read_len_prefixed_bytes(buf: &[u8], off: &mut usize, label: &str) -> Result<Vec<u8>> {
    let len = read_u16(buf, off)? as usize;
    Ok(read_fixed_bytes(buf, off, len, label)?.to_vec())
}

fn read_fixed_bytes<'a>(
    buf: &'a [u8],
    off: &mut usize,
    len: usize,
    label: &str,
) -> Result<&'a [u8]> {
    let start = *off;
    let end = start
        .checked_add(len)
        .ok_or_else(|| TmslError::InvalidData(format!("{label} length overflow")))?;
    if end > buf.len() {
        return Err(TmslError::InvalidData(format!("{label} truncated")));
    }
    *off = end;
    Ok(&buf[start..end])
}

fn read_u8(buf: &[u8], off: &mut usize) -> Result<u8> {
    Ok(read_fixed_bytes(buf, off, 1, "journal u8")?[0])
}

fn read_u16(buf: &[u8], off: &mut usize) -> Result<u16> {
    let bytes = read_fixed_bytes(buf, off, 2, "journal u16")?;
    Ok(u16::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_u32(buf: &[u8], off: &mut usize) -> Result<u32> {
    let bytes = read_fixed_bytes(buf, off, 4, "journal u32")?;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_u64(buf: &[u8], off: &mut usize) -> Result<u64> {
    let bytes = read_fixed_bytes(buf, off, 8, "journal u64")?;
    Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
}

fn validate_journal_text_field(label: &str, value: &str) -> Result<()> {
    if value.len() <= JOURNAL_TEXT_MAX_LEN {
        Ok(())
    } else {
        Err(TmslError::InvalidData(format!(
            "{label} must be at most {JOURNAL_TEXT_MAX_LEN} bytes"
        )))
    }
}

fn validate_field_value_len(label: &str, len: usize) -> Result<()> {
    if len <= JOURNAL_FIELD_VALUE_MAX_LEN {
        Ok(())
    } else {
        Err(TmslError::InvalidData(format!(
            "{label} must be at most {JOURNAL_FIELD_VALUE_MAX_LEN} bytes"
        )))
    }
}

pub(crate) fn validate_create_drop_record_inputs(
    identifier: u64,
    key: &DataSetKey,
    metadata_len: usize,
) -> Result<()> {
    validate_identifier(identifier)?;
    validate_journal_text_field("journal name", &key.name)?;
    validate_journal_text_field("journal dataset type", &key.dataset_type)?;
    validate_field_value_len("journal metadata", metadata_len)
}

pub(crate) fn meta_values_from_file(meta_path: &Path) -> Result<Vec<u8>> {
    let bytes = std::fs::read(meta_path)?;
    if bytes.len() < 8 {
        return Err(TmslError::InvalidData("meta file too short".into()));
    }
    let meta_len = u16::from_le_bytes([bytes[6], bytes[7]]) as usize;
    if bytes.len() < 8 + meta_len {
        return Err(TmslError::InvalidData("meta file truncated".into()));
    }
    Ok(bytes[8..8 + meta_len].to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_journal_data_write_encodes_identifier_tv_without_name_type() {
        let entry = IndexEntry::new(42, 1234, 7);
        let record = JournalRecord::data_write(255, entry);
        let payload = record.encode().unwrap();

        let mut expected = vec![LOG_DATA_WRITE, 0x01, 255, 0x10];
        expected.extend_from_slice(&42i64.to_le_bytes());
        expected.extend_from_slice(&1234u64.to_le_bytes());
        expected.extend_from_slice(&7u16.to_le_bytes());

        assert_eq!(payload, expected);

        let decoded = JournalRecord::decode(&payload).unwrap();
        assert_eq!(decoded.kind, JournalRecordKind::DataWrite);
        assert_eq!(decoded.dataset_identifier, 255);
        assert_eq!(decoded.name, None);
        assert_eq!(decoded.dataset_type, None);
        assert_eq!(
            decoded.index_info.unwrap(),
            JournalIndexInfo {
                timestamp: 42,
                block_offset: 1234,
                in_block_offset: 7
            }
        );
    }

    #[test]
    fn test_journal_create_encodes_identifier_name_type_and_metadata() {
        let record = JournalRecord::create(256, "sensor", "events", vec![1, 2, 3]);
        let payload = record.encode().unwrap();

        let mut expected = vec![LOG_CREATE_DATASET, 0x02];
        expected.extend_from_slice(&256u16.to_le_bytes());
        expected.push(0x10);
        expected.extend_from_slice(&6u16.to_le_bytes());
        expected.extend_from_slice(b"sensor");
        expected.push(0x11);
        expected.extend_from_slice(&6u16.to_le_bytes());
        expected.extend_from_slice(b"events");
        expected.push(0x12);
        expected.extend_from_slice(&3u16.to_le_bytes());
        expected.extend_from_slice(&[1, 2, 3]);

        assert_eq!(payload, expected);

        let decoded = JournalRecord::decode(&payload).unwrap();
        assert_eq!(decoded.kind, JournalRecordKind::CreateDataset);
        assert_eq!(decoded.dataset_identifier, 256);
        assert_eq!(decoded.name.as_deref(), Some("sensor"));
        assert_eq!(decoded.dataset_type.as_deref(), Some("events"));
        assert_eq!(decoded.metadata.as_deref(), Some(&[1, 2, 3][..]));
    }

    #[test]
    fn test_journal_decode_rejects_non_minimal_identifier_encoding() {
        let mut payload = vec![LOG_DATA_WRITE, 0x02];
        payload.extend_from_slice(&42u16.to_le_bytes());
        payload.push(0x10);
        payload.extend_from_slice(&42i64.to_le_bytes());
        payload.extend_from_slice(&1234u64.to_le_bytes());
        payload.extend_from_slice(&7u16.to_le_bytes());

        assert!(matches!(
            JournalRecord::decode(&payload),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn test_journal_identifier_encoding_boundaries_are_canonical() {
        let cases = [
            (1, vec![TV_ID_U8, 1]),
            (255, vec![TV_ID_U8, 255]),
            (256, {
                let mut bytes = vec![TV_ID_U16];
                bytes.extend_from_slice(&256u16.to_le_bytes());
                bytes
            }),
            (65535, {
                let mut bytes = vec![TV_ID_U16];
                bytes.extend_from_slice(&65535u16.to_le_bytes());
                bytes
            }),
            (65536, {
                let mut bytes = vec![TV_ID_U32];
                bytes.extend_from_slice(&65536u32.to_le_bytes());
                bytes
            }),
            (u32::MAX as u64, {
                let mut bytes = vec![TV_ID_U32];
                bytes.extend_from_slice(&u32::MAX.to_le_bytes());
                bytes
            }),
            (u32::MAX as u64 + 1, {
                let mut bytes = vec![TV_ID_U64];
                bytes.extend_from_slice(&(u32::MAX as u64 + 1).to_le_bytes());
                bytes
            }),
            (u64::MAX, {
                let mut bytes = vec![TV_ID_U64];
                bytes.extend_from_slice(&u64::MAX.to_le_bytes());
                bytes
            }),
        ];
        let entry = IndexEntry::new(42, 1234, 7);

        for (identifier, expected_identifier_bytes) in cases {
            let payload = JournalRecord::data_write(identifier, entry)
                .encode()
                .unwrap();
            assert_eq!(
                &payload[1..1 + expected_identifier_bytes.len()],
                expected_identifier_bytes
            );
            let decoded = JournalRecord::decode(&payload).unwrap();
            assert_eq!(decoded.dataset_identifier, identifier);
        }
    }

    #[test]
    fn test_journal_data_append_roundtrip_uses_identifier_and_append_info() {
        let entry = IndexEntry::new(42, 1234, 7);
        let payload = JournalRecord::data_append(65_536, entry, 3, 9)
            .encode()
            .unwrap();
        let decoded = JournalRecord::decode(&payload).unwrap();

        assert_eq!(decoded.kind, JournalRecordKind::DataAppend);
        assert_eq!(decoded.dataset_identifier, 65_536);
        assert_eq!(decoded.name, None);
        assert_eq!(decoded.dataset_type, None);
        assert_eq!(decoded.index_info, Some(entry.into()));
        assert_eq!(
            decoded.append_info,
            Some(JournalAppendInfo {
                data_offset: 3,
                data_len: 9
            })
        );
    }

    #[test]
    fn test_journal_decode_rejects_zero_duplicate_missing_unknown_and_wrong_order() {
        let entry = IndexEntry::new(42, 1234, 7);
        let valid = JournalRecord::data_write(1, entry).encode().unwrap();

        let mut zero = valid.clone();
        zero[2] = 0;
        assert!(matches!(
            JournalRecord::decode(&zero),
            Err(TmslError::InvalidData(_))
        ));

        let mut duplicate = vec![LOG_DATA_WRITE, TV_ID_U8, 1, TV_ID_U8, 1];
        duplicate.push(TV_NAME_OR_INDEX);
        duplicate.extend_from_slice(&42i64.to_le_bytes());
        duplicate.extend_from_slice(&1234u64.to_le_bytes());
        duplicate.extend_from_slice(&7u16.to_le_bytes());
        assert!(matches!(
            JournalRecord::decode(&duplicate),
            Err(TmslError::InvalidData(_))
        ));

        let missing_identifier = [LOG_DATA_WRITE, TV_NAME_OR_INDEX];
        assert!(matches!(
            JournalRecord::decode(&missing_identifier),
            Err(TmslError::InvalidData(_))
        ));

        let mut unknown = valid.clone();
        unknown.push(0xff);
        assert!(matches!(
            JournalRecord::decode(&unknown),
            Err(TmslError::InvalidData(_))
        ));

        let mut wrong_order = vec![LOG_CREATE_DATASET, TV_ID_U8, 1, TV_TYPE_OR_APPEND_INFO];
        wrong_order.extend_from_slice(&1u16.to_le_bytes());
        wrong_order.extend_from_slice(b"t");
        assert!(matches!(
            JournalRecord::decode(&wrong_order),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn test_journal_encode_decode_data_write() {
        let entry = IndexEntry::new(42, 1234, 7);
        let record = JournalRecord::data_write(1, entry);
        let payload = record.encode().unwrap();
        let decoded = JournalRecord::decode(&payload).unwrap();

        assert_eq!(decoded.kind, JournalRecordKind::DataWrite);
        assert_eq!(decoded.dataset_identifier, 1);
        assert_eq!(decoded.name, None);
        assert_eq!(decoded.dataset_type, None);
        assert_eq!(
            decoded.index_info.unwrap(),
            JournalIndexInfo {
                timestamp: 42,
                block_offset: 1234,
                in_block_offset: 7
            }
        );
    }

    #[test]
    fn test_journal_decode_rejects_truncated_identifier() {
        let payload = [LOG_CREATE_DATASET, TV_ID_U16, 1];
        assert!(matches!(
            JournalRecord::decode(&payload),
            Err(TmslError::InvalidData(_))
        ));
    }

    #[test]
    fn test_journal_encode_rejects_text_field_over_255_bytes() {
        let long_name = "a".repeat(256);
        let record = JournalRecord::create(1, &long_name, "logs", vec![]);

        let err = record
            .encode()
            .expect_err("journal text fields over 255 bytes must be rejected");

        assert!(err.to_string().contains("at most 255 bytes"));
    }

    #[test]
    fn test_journal_encode_rejects_metadata_field_over_u16() {
        let record = JournalRecord::create(1, "a", "b", vec![0; JOURNAL_FIELD_VALUE_MAX_LEN + 1]);

        let err = record
            .encode()
            .expect_err("journal metadata field over u16 must be rejected");

        assert!(err.to_string().contains("at most 65535 bytes"));
    }

    #[test]
    fn test_journal_data_delete_golden_bytes() {
        let entry = IndexEntry::new(42, 1234, 7);
        let payload = JournalRecord::data_delete(255, entry).encode().unwrap();

        let mut expected = vec![LOG_DATA_DELETE, TV_ID_U8, 255, TV_NAME_OR_INDEX];
        expected.extend_from_slice(&42i64.to_le_bytes());
        expected.extend_from_slice(&1234u64.to_le_bytes());
        expected.extend_from_slice(&7u16.to_le_bytes());

        assert_eq!(payload, expected);

        let decoded = JournalRecord::decode(&payload).unwrap();
        assert_eq!(decoded.kind, JournalRecordKind::DataDelete);
        assert_eq!(decoded.dataset_identifier, 255);
        assert_eq!(decoded.index_info, Some(entry.into()));
    }

    #[test]
    fn test_journal_data_append_golden_bytes() {
        let entry = IndexEntry::new(42, 1234, 7);
        let payload = JournalRecord::data_append(65_536, entry, 3, 9)
            .encode()
            .unwrap();

        let mut expected = vec![LOG_DATA_APPEND, TV_ID_U32];
        expected.extend_from_slice(&65_536u32.to_le_bytes());
        expected.push(TV_NAME_OR_INDEX);
        expected.extend_from_slice(&42i64.to_le_bytes());
        expected.extend_from_slice(&1234u64.to_le_bytes());
        expected.extend_from_slice(&7u16.to_le_bytes());
        expected.push(TV_TYPE_OR_APPEND_INFO);
        expected.extend_from_slice(&3u32.to_le_bytes());
        expected.extend_from_slice(&9u32.to_le_bytes());

        assert_eq!(payload, expected);
    }

    #[test]
    fn test_journal_fixed_encode_shares_public_encode_layout() {
        let entry = IndexEntry::new(-5, 9_876_543_210, 65_535);
        let cases = [
            JournalRecord::data_write(1, entry),
            JournalRecord::data_write(65_536, entry),
            JournalRecord::data_delete(255, entry),
            JournalRecord::data_append(4_294_967_296, entry, 17, 4096),
        ];

        for record in cases {
            let encoded = record.encode().unwrap();
            let mut buf = [0u8; JOURNAL_FIXED_RECORD_MAX_LEN];
            let fixed = record.encode_fixed(&mut buf).unwrap();
            assert_eq!(fixed, &encoded[..]);
            assert_eq!(JournalRecord::decode(fixed).unwrap().kind, record.kind);
        }
    }

    #[test]
    fn test_journal_fixed_encode_rejects_create_drop() {
        let mut buf = [0u8; JOURNAL_FIXED_RECORD_MAX_LEN];
        let create = JournalRecord::create(1, "name", "type", vec![]);
        let err = create
            .encode_fixed(&mut buf)
            .expect_err("create must not use the fixed-layout encoder");
        assert!(err.to_string().contains("fixed-layout"));

        let drop = JournalRecord::drop_dataset(1, "name", "type", vec![]);
        let err = drop
            .encode_fixed(&mut buf)
            .expect_err("drop must not use the fixed-layout encoder");
        assert!(err.to_string().contains("fixed-layout"));
    }

    #[test]
    fn test_journal_fixed_encode_preserves_validation_order() {
        let entry = IndexEntry::new(42, 1234, 7);
        let mut buf = [0u8; JOURNAL_FIXED_RECORD_MAX_LEN];

        // Identifier validation runs before the missing index_info check.
        let mut record = JournalRecord::data_write(0, entry);
        record.index_info = None;
        let err = record.encode_fixed(&mut buf).unwrap_err();
        assert!(err.to_string().contains("identifier must be > 0"));
        assert!(record
            .encode()
            .unwrap_err()
            .to_string()
            .contains("identifier"));

        // With a valid identifier, the missing index_info is reported.
        let mut record = JournalRecord::data_write(1, entry);
        record.index_info = None;
        assert_eq!(
            record.encode_fixed(&mut buf).unwrap_err().to_string(),
            "invalid data: journal index_info is missing"
        );
        assert_eq!(
            record.encode().unwrap_err().to_string(),
            "invalid data: journal index_info is missing"
        );

        // index_info is validated before append_info.
        let mut record = JournalRecord::data_append(1, entry, 3, 9);
        record.append_info = None;
        record.index_info = None;
        assert_eq!(
            record.encode_fixed(&mut buf).unwrap_err().to_string(),
            "invalid data: journal index_info is missing"
        );

        let mut record = JournalRecord::data_append(1, entry, 3, 9);
        record.append_info = None;
        assert_eq!(
            record.encode_fixed(&mut buf).unwrap_err().to_string(),
            "invalid data: journal append_info is missing"
        );
        assert_eq!(
            record.encode().unwrap_err().to_string(),
            "invalid data: journal append_info is missing"
        );
    }

    #[test]
    fn journal_index_data_codec() {
        let old_write = [
            0x11, 0x01, 0x01, 0x10, 42, 0, 0, 0, 0, 0, 0, 0, 0xd2, 0x04, 0, 0, 0, 0, 0, 0, 7, 0,
        ];
        let decoded = JournalRecord::decode(&old_write).unwrap();
        assert_eq!(decoded.kind, JournalRecordKind::DataWrite);
        assert_eq!(decoded.index_data, None);
        assert_eq!(decoded.index_data_timestamp, None);
        assert_eq!(decoded.index_data_offset, None);
        assert_eq!(decoded.encode().unwrap(), old_write);

        let old_append = [
            0x13, 0x03, 0x00, 0x00, 0x01, 0x00, 0x10, 42, 0, 0, 0, 0, 0, 0, 0, 0xd2, 0x04, 0, 0, 0,
            0, 0, 0, 7, 0, 0x11, 3, 0, 0, 0, 9, 0, 0, 0,
        ];
        let decoded = JournalRecord::decode(&old_append).unwrap();
        assert_eq!(decoded.kind, JournalRecordKind::DataAppend);
        assert_eq!(decoded.index_data, None);
        assert_eq!(decoded.encode().unwrap(), old_append);

        // A full replacement of all-zero bytes must still carry INDEX_DATA.
        let all_zero_write = [
            0x11, 0x01, 0xff, 0x10, 42, 0, 0, 0, 0, 0, 0, 0, 0xd2, 0x04, 0, 0, 0, 0, 0, 0, 7, 0,
            0x13, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        let mut record = JournalRecord::data_write(255, IndexEntry::new(42, 1234, 7));
        assert_eq!(record.index_data, None);
        assert!(record.is_fixed_layout());
        record.index_data = Some(vec![0, 0]);
        assert!(!record.is_fixed_layout());
        assert_eq!(record.encode().unwrap(), all_zero_write);

        let decoded = JournalRecord::decode(&all_zero_write).unwrap();
        assert_eq!(decoded.index_data.as_deref(), Some(&[0u8, 0][..]));
        assert_ne!(decoded.index_data, None);
        assert_eq!(decoded.index_data_timestamp, None);
        assert_eq!(decoded.index_data_offset, None);
        assert_eq!(decoded.encode().unwrap(), all_zero_write);

        let extended_append = [
            0x13, 0x03, 0x00, 0x00, 0x01, 0x00, 0x10, 42, 0, 0, 0, 0, 0, 0, 0, 0xd2, 0x04, 0, 0, 0,
            0, 0, 0, 7, 0, 0x11, 3, 0, 0, 0, 9, 0, 0, 0, 0x13, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        let mut record = JournalRecord::data_append(65_536, IndexEntry::new(42, 1234, 7), 3, 9);
        record.index_data = Some(vec![0, 0]);
        assert_eq!(record.encode().unwrap(), extended_append);
        let decoded = JournalRecord::decode(&extended_append).unwrap();
        assert_eq!(decoded.kind, JournalRecordKind::DataAppend);
        assert_eq!(decoded.index_data.as_deref(), Some(&[0u8, 0][..]));
        assert_eq!(decoded.encode().unwrap(), extended_append);

        let index_data_write = [
            0x14, 0x01, 0x01, 0x13, 0x02, 0x00, 0x00, 0x00, 0x09, 0x08, 0x14, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 0x15, 0x01, 0x00, 0x00, 0x00,
        ];
        let record = JournalRecord::index_data_write(1, -1, 1, vec![9, 8]);
        assert!(!record.is_fixed_layout());
        assert_eq!(record.encode().unwrap(), index_data_write);

        let decoded = JournalRecord::decode(&index_data_write).unwrap();
        assert_eq!(decoded.kind, JournalRecordKind::IndexDataWrite);
        assert_eq!(decoded.dataset_identifier, 1);
        assert_eq!(decoded.name, None);
        assert_eq!(decoded.dataset_type, None);
        assert_eq!(decoded.metadata, None);
        assert_eq!(decoded.index_info, None);
        assert_eq!(decoded.append_info, None);
        assert_eq!(decoded.index_data.as_deref(), Some(&[9u8, 8][..]));
        assert_eq!(decoded.index_data_timestamp, Some(-1));
        assert_eq!(decoded.index_data_offset, Some(1));
        assert_eq!(decoded.encode().unwrap(), index_data_write);

        for (id, id_len) in [
            (1u64, 2usize),
            (255, 2),
            (256, 3),
            (65_535, 3),
            (65_536, 5),
            (u32::MAX as u64, 5),
            (u32::MAX as u64 + 1, 9),
            (u64::MAX, 9),
        ] {
            assert_eq!(
                JournalRecordKind::DataWrite
                    .index_data_payload_len(id, 2)
                    .unwrap(),
                25 + id_len + 2
            );
            assert_eq!(
                JournalRecordKind::DataAppend
                    .index_data_payload_len(id, 2)
                    .unwrap(),
                34 + id_len + 2
            );
            assert_eq!(
                JournalRecordKind::IndexDataWrite
                    .index_data_payload_len(id, 2)
                    .unwrap(),
                20 + id_len + 2
            );
        }
        assert_eq!(
            JournalRecordKind::DataWrite
                .index_data_payload_len(1, 2)
                .unwrap(),
            all_zero_write.len()
        );
        assert_eq!(
            JournalRecordKind::DataAppend
                .index_data_payload_len(65_536, 2)
                .unwrap(),
            extended_append.len()
        );
        assert_eq!(
            JournalRecordKind::IndexDataWrite
                .index_data_payload_len(1, 2)
                .unwrap(),
            index_data_write.len()
        );
        for kind in [
            JournalRecordKind::CreateDataset,
            JournalRecordKind::DropDataset,
            JournalRecordKind::DataDelete,
            JournalRecordKind::Unknown(0x15),
        ] {
            assert!(matches!(
                kind.index_data_payload_len(1, 2),
                Err(TmslError::InvalidData(_))
            ));
        }
        assert!(JournalRecordKind::DataWrite
            .index_data_payload_len(0, 2)
            .is_err());
        assert!(JournalRecordKind::DataWrite
            .index_data_payload_len(1, 0)
            .is_err());
        assert!(JournalRecordKind::IndexDataWrite
            .index_data_payload_len(1, 0)
            .is_err());
        assert!(JournalRecordKind::DataWrite
            .index_data_payload_len(1, u32::MAX as usize)
            .is_err());
        assert!(JournalRecordKind::DataWrite
            .index_data_payload_len(1, usize::MAX)
            .is_err());
        let max_payload_len = u32::MAX as usize - (25 + 2);
        assert_eq!(
            JournalRecordKind::DataWrite
                .index_data_payload_len(1, max_payload_len)
                .unwrap(),
            u32::MAX as usize
        );

        let entry = IndexEntry::new(42, 1234, 7);
        let mut delete_with_data = JournalRecord::data_delete(255, entry);
        delete_with_data.index_data = Some(vec![0, 0]);
        assert!(!delete_with_data.is_fixed_layout());
        assert!(matches!(
            delete_with_data.encode(),
            Err(TmslError::InvalidData(_))
        ));

        let mut empty_write = JournalRecord::data_write(1, entry);
        empty_write.index_data = Some(Vec::new());
        assert!(matches!(
            empty_write.encode(),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            JournalRecord::index_data_write(1, 0, 0, Vec::new()).encode(),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            JournalRecord::index_data_write(0, 0, 0, vec![1]).encode(),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            JournalRecord::index_data_write(1, 0, u32::MAX, vec![1, 2]).encode(),
            Err(TmslError::InvalidData(_))
        ));
        assert!(JournalRecord::index_data_write(1, 0, u32::MAX - 1, vec![1])
            .encode()
            .is_ok());

        assert!(JournalRecord::decode(&all_zero_write[..23]).is_err());
        assert!(JournalRecord::decode(&all_zero_write[..27]).is_err());
        assert!(JournalRecord::decode(&all_zero_write[..28]).is_err());
        assert!(JournalRecord::decode(&all_zero_write[..22]).is_ok());
        for end in 0..index_data_write.len() {
            assert!(
                matches!(
                    JournalRecord::decode(&index_data_write[..end]),
                    Err(TmslError::InvalidData(_))
                ),
                "0x14 prefix length {end} must be rejected"
            );
        }
        let mut zero_len_append = extended_append.to_vec();
        zero_len_append[35..39].copy_from_slice(&[0; 4]);
        assert!(matches!(
            JournalRecord::decode(&zero_len_append),
            Err(TmslError::InvalidData(_))
        ));

        assert!(matches!(
            JournalRecord::decode(&[
                0x11, 0x01, 0x01, 0x10, 42, 0, 0, 0, 0, 0, 0, 0, 0xd2, 0x04, 0, 0, 0, 0, 0, 0, 7,
                0, 0x13, 0x00, 0x00, 0x00, 0x00,
            ]),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            JournalRecord::decode(&[
                0x14, 0x01, 0x01, 0x13, 0x00, 0x00, 0x00, 0x00, 0x14, 0xff, 0xff, 0xff, 0xff, 0xff,
                0xff, 0xff, 0xff, 0x15, 0x01, 0x00, 0x00, 0x00,
            ]),
            Err(TmslError::InvalidData(_))
        ));

        let mut duplicate_index_data = index_data_write.to_vec();
        duplicate_index_data.splice(10..10, [0x13, 0x01, 0x00, 0x00, 0x00, 0x09]);
        assert!(matches!(
            JournalRecord::decode(&duplicate_index_data),
            Err(TmslError::InvalidData(_))
        ));
        let mut duplicate_write_index_data = all_zero_write.to_vec();
        duplicate_write_index_data.extend_from_slice(&[0x13, 0x01, 0x00, 0x00, 0x00, 0x00]);
        assert!(matches!(
            JournalRecord::decode(&duplicate_write_index_data),
            Err(TmslError::InvalidData(_))
        ));

        assert!(matches!(
            JournalRecord::decode(&[
                0x14, 0x01, 0x01, 0x14, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x13, 0x02,
                0x00, 0x00, 0x00, 0x09, 0x08, 0x15, 0x01, 0x00, 0x00, 0x00,
            ]),
            Err(TmslError::InvalidData(_))
        ));

        let mut trailing_write = all_zero_write.to_vec();
        trailing_write.push(0x16);
        assert!(matches!(
            JournalRecord::decode(&trailing_write),
            Err(TmslError::InvalidData(_))
        ));
        let mut trailing_index_data = index_data_write.to_vec();
        trailing_index_data.extend_from_slice(&[0x16, 0x00]);
        assert!(matches!(
            JournalRecord::decode(&trailing_index_data),
            Err(TmslError::InvalidData(_))
        ));

        let mut extension_on_delete = old_write.to_vec();
        extension_on_delete[0] = 0x12;
        extension_on_delete.extend_from_slice(&[0x13, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00]);
        assert!(matches!(
            JournalRecord::decode(&extension_on_delete),
            Err(TmslError::InvalidData(_))
        ));

        let mut range_overflow = index_data_write.to_vec();
        range_overflow[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            JournalRecord::decode(&range_overflow),
            Err(TmslError::InvalidData(_))
        ));
    }
}
