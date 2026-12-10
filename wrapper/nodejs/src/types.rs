use napi::bindgen_prelude::{BigInt, Buffer};

use crate::errors;

pub fn bigint_to_i64(v: &BigInt) -> napi::Result<i64> {
    let (val, lossless) = v.get_i64();
    if !lossless {
        return Err(errors::invalid_data("BigInt value exceeds i64 range"));
    }
    Ok(val)
}

pub fn i64_to_bigint(v: i64) -> BigInt {
    BigInt::from(v)
}

pub fn u64_to_bigint(v: u64) -> BigInt {
    BigInt::from(v)
}

pub fn vec_to_buffer(data: Vec<u8>) -> Buffer {
    Buffer::from(data)
}

pub fn duration_to_ms(d: std::time::Duration) -> u32 {
    d.as_millis().min(u32::MAX as u128) as u32
}

/// Number.MAX_SAFE_INTEGER: the largest integer a JS `number` holds exactly.
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Convert a record count to a JS `number`, rejecting values that would round.
pub fn count_to_number(count: usize) -> Option<f64> {
    ((count as u64) <= MAX_SAFE_INTEGER).then(|| count as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_conversion_is_exact_at_the_safe_integer_boundary() {
        assert_eq!(count_to_number(0), Some(0.0));
        if let Ok(boundary) = usize::try_from(MAX_SAFE_INTEGER) {
            assert_eq!(count_to_number(boundary), Some(MAX_SAFE_INTEGER as f64));
        }
    }

    #[test]
    fn count_conversion_rejects_values_above_the_safe_integer_boundary() {
        if let Ok(above_boundary) = usize::try_from(MAX_SAFE_INTEGER + 1) {
            assert_eq!(count_to_number(above_boundary), None);
        }
    }
}
