use napi::bindgen_prelude::*;
use napi_derive::napi;

use crate::{errors, types};

/// Largest integral `number` a JavaScript `number` represents exactly.
const JS_MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// An opaque, reusable compiled fixed-length index codec.
///
/// Compile once with `Dataset.compileIndexStruct`; the codec owns the validated
/// layout and keeps working after the originating dataset closes. Integer and
/// float field categories are cached from the already Rust-validated format so
/// encode never re-parses it.
#[napi]
pub struct CompiledIndexStruct {
    inner: timslite::CompiledIndexStruct,
    /// `true` for `f`/`d` float fields, `false` for every integer field.
    float_fields: Vec<bool>,
}

impl CompiledIndexStruct {
    pub(crate) fn new(inner: timslite::CompiledIndexStruct, format: &str) -> Self {
        Self {
            inner,
            float_fields: field_categories(format),
        }
    }
}

#[napi]
impl CompiledIndexStruct {
    /// Encode one value per declared field into exactly `index_data_size` bytes.
    #[napi]
    pub fn encode(&self, values: Unknown) -> napi::Result<Buffer> {
        let converted = self.convert_values(&values)?;
        let bytes = errors::wrap(self.inner.encode(&converted))?;
        Ok(types::vec_to_buffer(bytes))
    }

    /// Decode index bytes into native values; `q`/`Q` decode to `bigint`.
    #[napi]
    pub fn decode(&self, index_data: Buffer) -> napi::Result<Vec<Either<f64, BigInt>>> {
        let decoded = errors::wrap(self.inner.decode(&index_data))?;
        Ok(decoded.into_iter().map(decode_value).collect())
    }
}

impl CompiledIndexStruct {
    fn convert_values(&self, values: &Unknown) -> napi::Result<Vec<timslite::IndexStructValue>> {
        if !values.is_array()? {
            return Err(errors::invalid_data("values must be an array"));
        }
        let array = unsafe { values.cast::<Array>()? };
        let len = array.get_array_length()? as usize;
        if len != self.float_fields.len() {
            return Err(errors::invalid_data(&format!(
                "layout has {} fields but {} values were provided",
                self.float_fields.len(),
                len
            )));
        }

        let mut converted = Vec::with_capacity(len);
        for index in 0..len {
            if !array.has_element(index as u32)? {
                return Err(invalid(index, "array holes are not supported"));
            }
            let element: Unknown = array.get_element(index as u32)?;
            converted.push(convert_value(&element, self.float_fields[index], index)?);
        }
        Ok(converted)
    }
}

fn convert_value(
    value: &Unknown,
    is_float: bool,
    index: usize,
) -> napi::Result<timslite::IndexStructValue> {
    match value.get_type()? {
        ValueType::BigInt => bigint_value(value, index),
        ValueType::Number => {
            let number = unsafe { value.cast::<f64>()? };
            if is_float {
                // A number in a float field is always F64, even when integral,
                // so `-0` keeps its sign bit and the core applies exactness.
                Ok(timslite::IndexStructValue::F64(number))
            } else {
                number_to_integer(number, index)
            }
        }
        ValueType::Undefined => Err(invalid(index, "undefined is not supported")),
        ValueType::Null => Err(invalid(index, "null is not supported")),
        ValueType::Boolean => Err(invalid(index, "boolean is not supported")),
        ValueType::String => Err(invalid(index, "string values are not supported")),
        ValueType::Object => Err(invalid(index, "objects are not supported")),
        ValueType::Symbol => Err(invalid(index, "symbol is not supported")),
        ValueType::Function => Err(invalid(index, "function is not supported")),
        ValueType::External => Err(invalid(index, "external values are not supported")),
        ValueType::Unknown => Err(invalid(index, "unsupported value")),
    }
}

fn number_to_integer(number: f64, index: usize) -> napi::Result<timslite::IndexStructValue> {
    if !number.is_finite() || number.fract() != 0.0 {
        return Err(invalid(
            index,
            "integer fields require an integral number or bigint",
        ));
    }
    if !(-JS_MAX_SAFE_INTEGER..=JS_MAX_SAFE_INTEGER).contains(&number) {
        return Err(invalid(
            index,
            "integral numbers outside the safe integer range must be bigint",
        ));
    }
    if number < 0.0 {
        Ok(timslite::IndexStructValue::I64(number as i64))
    } else {
        Ok(timslite::IndexStructValue::U64(number as u64))
    }
}

fn bigint_value(value: &Unknown, index: usize) -> napi::Result<timslite::IndexStructValue> {
    let bigint = unsafe { value.cast::<BigInt>()? };
    let (signed, magnitude, lossless) = bigint.get_u128();
    if !lossless {
        return Err(invalid(index, "bigint exceeds the supported integer range"));
    }
    if signed {
        // Bound the magnitude before negating so i64::MIN's magnitude cannot
        // overflow the i128 intermediate.
        const I64_MIN_MAGNITUDE: u128 = (i64::MAX as u128) + 1;
        if magnitude > I64_MIN_MAGNITUDE {
            return Err(invalid(index, "bigint is below the i64 range"));
        }
        let negative = -(magnitude as i128);
        Ok(timslite::IndexStructValue::I64(negative as i64))
    } else if magnitude > u64::MAX as u128 {
        Err(invalid(index, "bigint exceeds the u64 range"))
    } else {
        Ok(timslite::IndexStructValue::U64(magnitude as u64))
    }
}

fn decode_value(value: timslite::IndexStructValue) -> Either<f64, BigInt> {
    use timslite::IndexStructValue as V;
    match value {
        V::I8(v) => Either::A(v as f64),
        V::U8(v) => Either::A(v as f64),
        V::I16(v) => Either::A(v as f64),
        V::U16(v) => Either::A(v as f64),
        V::I32(v) => Either::A(v as f64),
        V::U32(v) => Either::A(v as f64),
        V::I64(v) => Either::B(BigInt::from(v)),
        V::U64(v) => Either::B(BigInt::from(v)),
        V::F32(v) => Either::A(v as f64),
        V::F64(v) => Either::A(v),
    }
}

/// Map each type code to `true` (float) or `false` (integer).
///
/// The format already passed Rust validation before this runs, so this only
/// classifies codes; it does not re-implement validation.
fn field_categories(format: &str) -> Vec<bool> {
    let bytes = format.as_bytes();
    let body = match bytes.first() {
        Some(b'>') | Some(b'<') => &bytes[1..],
        _ => bytes,
    };
    body.iter()
        .map(|&code| matches!(code, b'f' | b'd'))
        .collect()
}

fn invalid(index: usize, message: impl std::fmt::Display) -> napi::Error {
    errors::invalid_data(&format!("index {index}: {message}"))
}
