//! Compiled codec for fixed-length dataset index data.
//!
//! [`CompiledIndexStruct`] binds a textual layout to a dataset's immutable
//! `index_data_size`. It encodes typed values into a complete `index_data`
//! buffer and decodes such a buffer back into typed values. The layout owns
//! only its validated offsets, field kinds and byte order; it does not borrow
//! the dataset and works after the dataset closes.

use super::field::{read_bits, write_bits, ByteOrder, FieldKind};
use crate::error::{Result, TmslError};

/// Default byte order when a layout has no explicit prefix.
const DEFAULT_BYTE_ORDER: ByteOrder = ByteOrder::Big;

/// One typed value in a fixed-length index layout.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum IndexStructValue {
    I8(i8),
    U8(u8),
    I16(i16),
    U16(u16),
    I32(i32),
    U32(u32),
    I64(i64),
    U64(u64),
    F32(f32),
    F64(f64),
}

/// An immutable, compiled fixed-length index layout.
///
/// Create one with [`crate::DataSet::compile_index_struct`]. The value records
/// only the layout and the dataset width, so `encode`/`decode` never touch
/// storage and keep working after the originating dataset is closed.
#[derive(Clone, Debug)]
pub struct CompiledIndexStruct {
    index_data_size: u32,
    byte_order: ByteOrder,
    fields: Box<[IndexStructField]>,
}

#[derive(Clone, Copy, Debug)]
struct IndexStructField {
    offset: u32,
    kind: FieldKind,
}

impl CompiledIndexStruct {
    /// Compile `format` against a fixed `index_data_size`.
    pub(crate) fn compile(format: &str, index_data_size: u32) -> Result<Self> {
        let bytes = format.as_bytes();
        if !bytes.is_ascii() {
            return Err(invalid("format must be ASCII"));
        }

        let mut byte_order = DEFAULT_BYTE_ORDER;
        let mut body = bytes;
        let mut body_offset = 0usize;
        if let Some((&first, rest)) = bytes.split_first() {
            if let Some(order) = ByteOrder::from_prefix(first) {
                byte_order = order;
                body = rest;
                body_offset = 1;
                if body.is_empty() {
                    return Err(invalid("byte-order prefix requires at least one type code"));
                }
            }
        }

        // Grow only after each field is validated, so an oversized format never
        // sizes field storage before the width check rejects it.
        let mut fields = Vec::new();
        let mut offset: u32 = 0;
        for (position, &code) in body.iter().enumerate() {
            let kind = FieldKind::from_code(code).ok_or_else(|| {
                invalid(format!(
                    "format byte {}: unsupported type code '{}'",
                    body_offset + position,
                    code as char
                ))
            })?;
            let width = kind.width() as u32;
            let end = offset
                .checked_add(width)
                .ok_or_else(|| invalid(format!("field {position} offset overflow")))?;
            if end > index_data_size {
                return Err(invalid(format!(
                    "field {position} range [{offset}, {end}) exceeds index_data_size {index_data_size}"
                )));
            }
            fields.push(IndexStructField { offset, kind });
            offset = end;
        }

        Ok(Self {
            index_data_size,
            byte_order,
            fields: fields.into_boxed_slice(),
        })
    }

    /// Encode one value per declared field into exactly `index_data_size` bytes.
    ///
    /// Undeclared trailing bytes are zero-filled. Any conversion failure
    /// returns an error and no partial buffer.
    pub fn encode(&self, values: &[IndexStructValue]) -> Result<Vec<u8>> {
        if values.len() != self.fields.len() {
            return Err(invalid(format!(
                "layout has {} fields but {} values were provided",
                self.fields.len(),
                values.len()
            )));
        }

        let mut out = vec![0u8; self.index_data_size as usize];
        for (index, (field, value)) in self.fields.iter().zip(values).enumerate() {
            let raw = encode_value(*value, field.kind, index)?;
            write_bits(
                &mut out,
                field.offset,
                field.kind.width() as usize,
                self.byte_order,
                raw,
            )?;
        }
        Ok(out)
    }

    /// Decode index bytes that are exactly `index_data_size` long.
    ///
    /// Undeclared trailing bytes are ignored, even when nonzero. Returned
    /// variants always reflect the stored field type.
    pub fn decode(&self, index_data: &[u8]) -> Result<Vec<IndexStructValue>> {
        if index_data.len() != self.index_data_size as usize {
            return Err(invalid(format!(
                "index data length {} does not match index_data_size {}",
                index_data.len(),
                self.index_data_size
            )));
        }

        let mut values = Vec::with_capacity(self.fields.len());
        for (index, field) in self.fields.iter().enumerate() {
            let raw = read_bits(
                index_data,
                field.offset,
                field.kind.width() as usize,
                self.byte_order,
            )
            .ok_or_else(|| field_error(index, field.kind, "field range outside index data"))?;
            values.push(decode_value(field.kind, raw));
        }
        Ok(values)
    }
}

/// Convert one input value into the raw bits of the target field.
fn encode_value(value: IndexStructValue, kind: FieldKind, index: usize) -> Result<u64> {
    match kind {
        FieldKind::Int { signed, width } => {
            let source: i128 = match value {
                IndexStructValue::I8(value) => value as i128,
                IndexStructValue::U8(value) => value as i128,
                IndexStructValue::I16(value) => value as i128,
                IndexStructValue::U16(value) => value as i128,
                IndexStructValue::I32(value) => value as i128,
                IndexStructValue::U32(value) => value as i128,
                IndexStructValue::I64(value) => value as i128,
                IndexStructValue::U64(value) => value as i128,
                IndexStructValue::F32(_) | IndexStructValue::F64(_) => {
                    return Err(field_error(
                        index,
                        kind,
                        "float value cannot be written to an integer field",
                    ))
                }
            };
            let bits = width as u32 * 8;
            let (min, max) = if signed {
                let half = 1i128 << (bits - 1);
                (-half, half - 1)
            } else {
                (0, (1i128 << bits) - 1)
            };
            if source < min || source > max {
                return Err(field_error(
                    index,
                    kind,
                    format!("integer {source} is not representable"),
                ));
            }
            Ok(source as u64)
        }
        FieldKind::Float { width } => {
            let bits = match (width, value) {
                (_, IndexStructValue::I8(_))
                | (_, IndexStructValue::U8(_))
                | (_, IndexStructValue::I16(_))
                | (_, IndexStructValue::U16(_))
                | (_, IndexStructValue::I32(_))
                | (_, IndexStructValue::U32(_))
                | (_, IndexStructValue::I64(_))
                | (_, IndexStructValue::U64(_)) => {
                    return Err(field_error(
                        index,
                        kind,
                        "integer value cannot be written to a float field",
                    ))
                }
                (4, IndexStructValue::F32(value)) => value.to_bits() as u64,
                (8, IndexStructValue::F64(value)) => value.to_bits(),
                (8, IndexStructValue::F32(value)) => {
                    if value.is_nan() {
                        return Err(field_error(
                            index,
                            kind,
                            "cross-width NaN cannot preserve its bit pattern",
                        ));
                    }
                    // Widening f32 to f64 is exact for every non-NaN value.
                    (value as f64).to_bits()
                }
                (4, IndexStructValue::F64(value)) => {
                    if value.is_nan() {
                        return Err(field_error(
                            index,
                            kind,
                            "cross-width NaN cannot preserve its bit pattern",
                        ));
                    }
                    let narrowed = value as f32;
                    if (narrowed as f64).to_bits() == value.to_bits() {
                        narrowed.to_bits() as u64
                    } else {
                        return Err(field_error(
                            index,
                            kind,
                            format!("float {value} cannot be represented exactly"),
                        ));
                    }
                }
                _ => unreachable!("FieldKind::Float width is 4 or 8"),
            };
            Ok(bits)
        }
    }
}

/// Decode raw field bits into the exact stored variant.
fn decode_value(kind: FieldKind, raw: u64) -> IndexStructValue {
    match kind {
        FieldKind::Int { signed, width } => {
            let value: i128 = if signed {
                let bits = width as u32 * 8;
                let shift = 64 - bits;
                ((raw << shift) as i64 >> shift) as i128
            } else {
                raw as i128
            };
            match (signed, width) {
                (true, 1) => IndexStructValue::I8(value as i8),
                (false, 1) => IndexStructValue::U8(value as u8),
                (true, 2) => IndexStructValue::I16(value as i16),
                (false, 2) => IndexStructValue::U16(value as u16),
                (true, 4) => IndexStructValue::I32(value as i32),
                (false, 4) => IndexStructValue::U32(value as u32),
                (true, 8) => IndexStructValue::I64(value as i64),
                (false, 8) => IndexStructValue::U64(value as u64),
                _ => unreachable!("FieldKind::Int width is 1, 2, 4 or 8"),
            }
        }
        FieldKind::Float { width: 4 } => IndexStructValue::F32(f32::from_bits(raw as u32)),
        FieldKind::Float { .. } => IndexStructValue::F64(f64::from_bits(raw)),
    }
}

fn field_error(index: usize, kind: FieldKind, reason: impl Into<String>) -> TmslError {
    invalid(format!(
        "field {index} ({}): {}",
        kind.label(),
        reason.into()
    ))
}

fn invalid(message: impl Into<String>) -> TmslError {
    TmslError::InvalidData(message.into())
}
