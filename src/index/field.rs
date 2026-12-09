//! Shared fixed-length index-field primitives.
//!
//! This module holds only what the struct codec and the filter compiler must
//! interpret identically: type codes and widths, byte order, and fixed-width
//! byte reads/writes. Query operand coercion, timestamp fields, predicate
//! semantics, and field-key parsing stay in `index_filter`.

use crate::error::{Result, TmslError};

/// Global byte order for a fixed-length index layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ByteOrder {
    Little,
    Big,
}

impl ByteOrder {
    /// Map an optional format prefix byte to a byte order, if it is one.
    pub(crate) fn from_prefix(byte: u8) -> Option<Self> {
        match byte {
            b'<' => Some(ByteOrder::Little),
            b'>' => Some(ByteOrder::Big),
            _ => None,
        }
    }
}

/// Storage kind of one index field, independent of query semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FieldKind {
    Int { signed: bool, width: u8 },
    Float { width: u8 },
}

impl FieldKind {
    /// Decode a single type code. Timestamp `T`, digits, and anything else are
    /// not field codes and return `None`.
    pub(crate) fn from_code(code: u8) -> Option<Self> {
        match code {
            b'b' => Some(FieldKind::Int {
                signed: true,
                width: 1,
            }),
            b'B' => Some(FieldKind::Int {
                signed: false,
                width: 1,
            }),
            b'h' => Some(FieldKind::Int {
                signed: true,
                width: 2,
            }),
            b'H' => Some(FieldKind::Int {
                signed: false,
                width: 2,
            }),
            b'i' | b'l' => Some(FieldKind::Int {
                signed: true,
                width: 4,
            }),
            b'I' | b'L' => Some(FieldKind::Int {
                signed: false,
                width: 4,
            }),
            b'q' => Some(FieldKind::Int {
                signed: true,
                width: 8,
            }),
            b'Q' => Some(FieldKind::Int {
                signed: false,
                width: 8,
            }),
            b'f' => Some(FieldKind::Float { width: 4 }),
            b'd' => Some(FieldKind::Float { width: 8 }),
            _ => None,
        }
    }

    /// Encoded width in bytes.
    pub(crate) fn width(self) -> u8 {
        match self {
            FieldKind::Int { width, .. } | FieldKind::Float { width } => width,
        }
    }

    /// Short human-readable target description used in errors.
    pub(crate) fn label(self) -> &'static str {
        match self {
            FieldKind::Int {
                signed: true,
                width: 1,
            } => "i8",
            FieldKind::Int {
                signed: false,
                width: 1,
            } => "u8",
            FieldKind::Int {
                signed: true,
                width: 2,
            } => "i16",
            FieldKind::Int {
                signed: false,
                width: 2,
            } => "u16",
            FieldKind::Int {
                signed: true,
                width: 4,
            } => "i32",
            FieldKind::Int {
                signed: false,
                width: 4,
            } => "u32",
            FieldKind::Int {
                signed: true,
                width: 8,
            } => "i64",
            FieldKind::Int {
                signed: false,
                width: 8,
            } => "u64",
            FieldKind::Float { width: 4 } => "f32",
            FieldKind::Float { .. } => "f64",
            _ => "unknown",
        }
    }
}

/// Read `width` bytes at `offset` as an unsigned integer in `order`.
///
/// Returns `None` when the field range is outside `bytes`.
pub(crate) fn read_bits(bytes: &[u8], offset: u32, width: usize, order: ByteOrder) -> Option<u64> {
    let start = offset as usize;
    let end = start.checked_add(width)?;
    let slice = bytes.get(start..end)?;
    let mut raw = 0u64;
    match order {
        ByteOrder::Little => {
            for (index, byte) in slice.iter().enumerate() {
                raw |= (*byte as u64) << (8 * index);
            }
        }
        ByteOrder::Big => {
            for byte in slice {
                raw = (raw << 8) | (*byte as u64);
            }
        }
    }
    Some(raw)
}

/// Write the low `width` bytes of `raw` at `offset` in `order`.
///
/// Returns an error when the field range is outside `bytes`.
pub(crate) fn write_bits(
    bytes: &mut [u8],
    offset: u32,
    width: usize,
    order: ByteOrder,
    raw: u64,
) -> Result<()> {
    let start = offset as usize;
    let end = start
        .checked_add(width)
        .ok_or_else(|| TmslError::InvalidData("index field range overflow".into()))?;
    let slice = bytes
        .get_mut(start..end)
        .ok_or_else(|| TmslError::InvalidData("index field range outside buffer".into()))?;
    match order {
        ByteOrder::Little => {
            for (index, byte) in slice.iter_mut().enumerate() {
                *byte = ((raw >> (8 * index)) & 0xFF) as u8;
            }
        }
        ByteOrder::Big => {
            for (index, byte) in slice.iter_mut().enumerate() {
                let shift = 8 * (width - 1 - index);
                *byte = ((raw >> shift) & 0xFF) as u8;
            }
        }
    }
    Ok(())
}
