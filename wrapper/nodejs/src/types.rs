use napi::bindgen_prelude::{BigInt, Buffer, Either};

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

/// Convert a JS `number | bigint` byte offset to a signed 32-bit integer.
///
/// Numbers must be finite integral values within the `i32` range; values that
/// would wrap a native `i32` conversion are rejected before reaching Rust.
pub fn offset_to_i32(v: &Either<BigInt, f64>, field: &str) -> napi::Result<i32> {
    match v {
        Either::A(big) => {
            let (val, lossless) = big.get_i64();
            if !lossless || val < i32::MIN as i64 || val > i32::MAX as i64 {
                return Err(errors::invalid_data(&format!(
                    "{field} must be a signed 32-bit integer"
                )));
            }
            Ok(val as i32)
        }
        Either::B(num) => {
            if !num.is_finite()
                || num.fract() != 0.0
                || *num < i32::MIN as f64
                || *num > i32::MAX as f64
            {
                return Err(errors::invalid_data(&format!(
                    "{field} must be an integer within the signed 32-bit range"
                )));
            }
            Ok(*num as i32)
        }
    }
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

    #[test]
    fn offset_conversion_preserves_signed_i32_boundaries() {
        assert_eq!(offset_to_i32(&Either::B(0.0), "offset").unwrap(), 0);
        assert_eq!(offset_to_i32(&Either::B(-1.0), "offset").unwrap(), -1);
        assert_eq!(
            offset_to_i32(&Either::B(i32::MIN as f64), "offset").unwrap(),
            i32::MIN
        );
        assert_eq!(
            offset_to_i32(&Either::B(i32::MAX as f64), "offset").unwrap(),
            i32::MAX
        );
        assert_eq!(
            offset_to_i32(&Either::A(BigInt::from(i32::MIN as i64)), "offset").unwrap(),
            i32::MIN
        );
        assert_eq!(
            offset_to_i32(&Either::A(BigInt::from(i32::MAX as i64)), "offset").unwrap(),
            i32::MAX
        );
    }

    #[test]
    fn offset_conversion_rejects_wrapping_and_non_integral_values() {
        let invalid = [
            Either::B(1.5),
            Either::B(f64::NAN),
            Either::B(f64::INFINITY),
            Either::B(i32::MAX as f64 + 1.0),
            Either::B(i32::MIN as f64 - 1.0),
            Either::B(4_294_967_295.0),
            Either::B(4_294_967_296.0),
            Either::B(9_007_199_254_740_992.0),
            Either::A(BigInt::from(i32::MAX as i64 + 1)),
            Either::A(BigInt::from(i32::MIN as i64 - 1)),
            Either::A(BigInt::from(4_294_967_296i64)),
        ];
        for value in invalid {
            assert!(offset_to_i32(&value, "offset").is_err());
        }
    }
}
