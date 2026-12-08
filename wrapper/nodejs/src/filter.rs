use napi::bindgen_prelude::*;
use napi::sys;
use napi_derive::napi;

use crate::errors;

/// Defensive conversion depth guard. The Rust core owns the semantic depth
/// limit; this only bounds recursion while traversing JavaScript values so a
/// cyclic graph cannot exhaust the stack.
const MAX_CONVERT_DEPTH: usize = 128;

/// Maximum converted collection length. Mirrors the core membership budget so
/// a sparse `new Array(huge)` is rejected before any proportional allocation.
const MAX_COLLECTION_LEN: usize = 65_536;

/// An opaque, reusable compiled index filter.
///
/// Compiled once with `Dataset.compileIndexFilter`; every query clones the
/// compiled program into its iterator, so the original object can be released
/// immediately after starting a query.
#[napi]
pub struct CompiledIndexFilter {
    pub(crate) inner: timslite::CompiledIndexFilter,
}

/// Convert a JavaScript plain object/array document into a typed index filter.
pub(crate) fn unknown_to_index_filter(value: &Unknown) -> napi::Result<timslite::IndexFilter> {
    if value.get_type()? != ValueType::Object {
        return Err(invalid("index filter must be a plain object"));
    }
    if value.is_array()? {
        return Err(invalid("index filter must be a plain object, not an array"));
    }
    let mut stack = Vec::new();
    convert_object(value, 1, "$", &mut stack)
}

fn convert_object(
    value: &Unknown,
    depth: usize,
    path: &str,
    stack: &mut Vec<sys::napi_value>,
) -> napi::Result<timslite::IndexFilter> {
    check_depth(depth, path)?;
    let object = unsafe { value.cast::<Object>()? };
    if !is_plain_object(&object)? {
        return Err(invalid(format!(
            "{path}: index filter entries must be plain objects"
        )));
    }

    let environment = value.value().env;
    let handle = value.raw();
    if active_path_contains(environment, stack, handle)? {
        return Err(invalid(format!("{path}: cyclic index filter")));
    }
    stack.push(handle);
    let result = (|| {
        let keys = object.get_property_names()?;
        let key_count = keys.get_array_length()? as usize;
        if key_count > MAX_COLLECTION_LEN {
            return Err(invalid(format!(
                "{path}: object has {key_count} keys, exceeding the {MAX_COLLECTION_LEN} maximum"
            )));
        }
        let mut entries = Vec::with_capacity(key_count);
        for index in 0..key_count as u32 {
            let key: String = keys.get_element(index)?;
            if key.as_bytes().contains(&0) {
                return Err(invalid(format!("{path}: keys must not contain NUL bytes")));
            }
            let child: Unknown = object.get_named_property_unchecked(&key)?;
            let child_path = format!("{path}.{key}");
            let value = convert_value(&child, depth + 1, &child_path, stack)?;
            entries.push((key, value));
        }
        Ok(entries)
    })();
    stack.pop();
    result
}

fn convert_value(
    value: &Unknown,
    depth: usize,
    path: &str,
    stack: &mut Vec<sys::napi_value>,
) -> napi::Result<timslite::IndexFilterValue> {
    match value.get_type()? {
        ValueType::Number => number_to_value(value, path),
        ValueType::BigInt => bigint_to_value(value, path),
        ValueType::Object => {
            if value.is_array()? {
                Ok(timslite::IndexFilterValue::Array(convert_array(
                    value, depth, path, stack,
                )?))
            } else {
                Ok(timslite::IndexFilterValue::Object(convert_object(
                    value, depth, path, stack,
                )?))
            }
        }
        ValueType::Undefined => Err(invalid(format!("{path}: undefined is not supported"))),
        ValueType::Null => Err(invalid(format!("{path}: null is not supported"))),
        ValueType::Boolean => Err(invalid(format!("{path}: boolean is not supported"))),
        ValueType::String => Err(invalid(format!("{path}: string values are not supported"))),
        ValueType::Symbol => Err(invalid(format!("{path}: symbol is not supported"))),
        ValueType::Function => Err(invalid(format!("{path}: function is not supported"))),
        ValueType::External => Err(invalid(format!(
            "{path}: external values are not supported"
        ))),
        ValueType::Unknown => Err(invalid(format!("{path}: unsupported value"))),
    }
}

fn convert_array(
    value: &Unknown,
    depth: usize,
    path: &str,
    stack: &mut Vec<sys::napi_value>,
) -> napi::Result<Vec<timslite::IndexFilterValue>> {
    check_depth(depth, path)?;
    let array = unsafe { value.cast::<Array>()? };

    let environment = value.value().env;
    let handle = value.raw();
    if active_path_contains(environment, stack, handle)? {
        return Err(invalid(format!("{path}: cyclic index filter")));
    }
    stack.push(handle);
    let result = (|| {
        let len = array.get_array_length()? as usize;
        if len > MAX_COLLECTION_LEN {
            return Err(invalid(format!(
                "{path}: array length {len} exceeds the {MAX_COLLECTION_LEN} maximum"
            )));
        }
        let mut items = Vec::with_capacity(len);
        for index in 0..len as u32 {
            let item_path = format!("{path}[{index}]");
            if !array.has_element(index)? {
                return Err(invalid(format!(
                    "{item_path}: array holes are not supported"
                )));
            }
            let child: Unknown = array.get_element(index)?;
            items.push(convert_value(&child, depth + 1, &item_path, stack)?);
        }
        Ok(items)
    })();
    stack.pop();
    result
}

/// Compare an active-path handle with a candidate using N-API strict equality.
///
/// Raw `napi_value` pointers are not guaranteed to be identical for repeated
/// accesses to the same JavaScript object, so pointer equality would miss real
/// cycles.
fn active_path_contains(
    environment: sys::napi_env,
    stack: &[sys::napi_value],
    candidate: sys::napi_value,
) -> napi::Result<bool> {
    for &ancestor in stack {
        let mut equal = false;
        check_status!(unsafe {
            sys::napi_strict_equals(environment, ancestor, candidate, &mut equal)
        })?;
        if equal {
            return Ok(true);
        }
    }
    Ok(false)
}

fn number_to_value(value: &Unknown, path: &str) -> napi::Result<timslite::IndexFilterValue> {
    let number = unsafe { value.cast::<f64>()? };
    if !number.is_finite() {
        return Err(invalid(format!("{path}: numbers must be finite")));
    }
    if number.fract() == 0.0 {
        const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
        if !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&number) {
            return Err(invalid(format!(
                "{path}: integral numbers outside the safe integer range must be bigint"
            )));
        }
        if number < 0.0 {
            Ok(timslite::IndexFilterValue::I64(number as i64))
        } else {
            Ok(timslite::IndexFilterValue::U64(number as u64))
        }
    } else {
        Ok(timslite::IndexFilterValue::F64(number))
    }
}

fn bigint_to_value(value: &Unknown, path: &str) -> napi::Result<timslite::IndexFilterValue> {
    let bigint = unsafe { value.cast::<BigInt>()? };
    let (signed, magnitude, lossless) = bigint.get_u128();
    if !lossless {
        return Err(invalid(format!(
            "{path}: bigint exceeds the supported integer range"
        )));
    }
    if signed {
        // `magnitude` is unsigned; bound it before converting so magnitudes
        // above i64::MIN's magnitude cannot wrap or overflow i128.
        const I64_MIN_MAGNITUDE: u128 = (i64::MAX as u128) + 1;
        if magnitude > I64_MIN_MAGNITUDE {
            return Err(invalid(format!("{path}: bigint is below the i64 range")));
        }
        let negative = -(magnitude as i128);
        Ok(timslite::IndexFilterValue::I64(negative as i64))
    } else if magnitude > u64::MAX as u128 {
        Err(invalid(format!("{path}: bigint exceeds the u64 range")))
    } else {
        Ok(timslite::IndexFilterValue::U64(magnitude as u64))
    }
}

fn is_plain_object(object: &Object) -> napi::Result<bool> {
    let prototype = object.get_prototype()?;
    match prototype.get_type()? {
        // `Object.create(null)` remains a plain data object.
        ValueType::Null => Ok(true),
        ValueType::Object => {
            let prototype: Object = unsafe { prototype.cast()? };
            // Require the direct prototype to be the realm's Object.prototype:
            // it must be a root object that exposes no enumerable keys.
            if prototype.get_prototype()?.get_type()? != ValueType::Null {
                return Ok(false);
            }
            if prototype.get_property_names()?.get_array_length()? != 0 {
                return Ok(false);
            }
            let constructor: Unknown = prototype.get_named_property_unchecked("constructor")?;
            if constructor.get_type()? != ValueType::Function {
                return Ok(false);
            }
            let constructor: Function = unsafe { constructor.cast()? };
            Ok(constructor.name()? == "Object")
        }
        _ => Ok(false),
    }
}

fn check_depth(depth: usize, path: &str) -> napi::Result<()> {
    if depth > MAX_CONVERT_DEPTH {
        return Err(invalid(format!(
            "{path}: index filter exceeds maximum nesting depth"
        )));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> napi::Error {
    errors::invalid_data(&message.into())
}
