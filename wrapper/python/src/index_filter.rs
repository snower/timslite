//! Python index-filter conversion and opaque compiled filter.
//!
//! Converts native ``dict``/``list`` documents into the core's typed
//! [`timslite::IndexFilter`] representation, rejecting booleans, cycles,
//! excessive nesting, and invalid scalar types with a document path.

use std::collections::HashSet;

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString};
use timslite::IndexFilterValue;

use crate::exceptions::TmslInvalidDataError;

/// Keep in sync with the core compiler's maximum document depth.
const MAX_DEPTH: usize = 32;
/// Independent nesting limit for every dict/list container, matching the JSON
/// transport used by other wrappers and bounding conversion recursion.
const MAX_CONTAINER_DEPTH: usize = 128;

/// Opaque compiled index filter reusable across query calls.
#[pyclass(name = "CompiledIndexFilter", module = "timslite", skip_from_py_object)]
#[derive(Clone)]
pub struct PyCompiledIndexFilter {
    pub(crate) inner: timslite::CompiledIndexFilter,
}

impl PyCompiledIndexFilter {
    pub(crate) fn new(inner: timslite::CompiledIndexFilter) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyCompiledIndexFilter {
    fn __repr__(&self) -> &'static str {
        "CompiledIndexFilter(<opaque>)"
    }
}

/// Convert a Python ``dict`` into a core index-filter document.
pub fn convert_index_filter(value: &Bound<'_, PyAny>) -> PyResult<timslite::IndexFilter> {
    let Some(object) = value.cast::<PyDict>().ok() else {
        return Err(invalid("", "index filter must be a dict"));
    };
    let mut active = HashSet::new();
    convert_object(object, 1, 1, "", &mut active)
}

fn convert_object(
    object: &Bound<'_, PyDict>,
    depth: usize,
    container_depth: usize,
    path: &str,
    active: &mut HashSet<usize>,
) -> PyResult<timslite::IndexFilter> {
    if container_depth > MAX_CONTAINER_DEPTH {
        return Err(invalid(
            path,
            format!("max container depth {MAX_CONTAINER_DEPTH} exceeded"),
        ));
    }
    if depth > MAX_DEPTH {
        return Err(invalid(path, format!("max depth {MAX_DEPTH} exceeded")));
    }
    let identity = object.as_ptr() as usize;
    if !active.insert(identity) {
        return Err(invalid(path, "cycle detected"));
    }

    let mut entries = Vec::with_capacity(object.len());
    for (key, value) in object.iter() {
        let Some(key) = key.cast::<PyString>().ok() else {
            return Err(invalid(path, "object keys must be strings"));
        };
        let key = key
            .to_str()
            .map_err(|_| invalid(path, "object keys must be valid UTF-8"))?
            .to_string();
        let value_path = join_path(path, &key);
        entries.push((
            key,
            convert_value(&value, depth, container_depth, &value_path, active)?,
        ));
    }

    active.remove(&identity);
    Ok(entries)
}

fn convert_array(
    list: &Bound<'_, PyList>,
    depth: usize,
    container_depth: usize,
    path: &str,
    active: &mut HashSet<usize>,
) -> PyResult<Vec<IndexFilterValue>> {
    if container_depth > MAX_CONTAINER_DEPTH {
        return Err(invalid(
            path,
            format!("max container depth {MAX_CONTAINER_DEPTH} exceeded"),
        ));
    }
    let identity = list.as_ptr() as usize;
    if !active.insert(identity) {
        return Err(invalid(path, "cycle detected"));
    }

    let mut values = Vec::with_capacity(list.len());
    for (index, item) in list.iter().enumerate() {
        let item_path = format!("{path}[{index}]");
        values.push(convert_value(
            &item,
            depth,
            container_depth,
            &item_path,
            active,
        )?);
    }

    active.remove(&identity);
    Ok(values)
}

fn convert_value(
    value: &Bound<'_, PyAny>,
    depth: usize,
    container_depth: usize,
    path: &str,
    active: &mut HashSet<usize>,
) -> PyResult<IndexFilterValue> {
    // bool is a subclass of int in Python, so check it first.
    if value.is_instance_of::<PyBool>() {
        return Err(invalid(path, "boolean is not a valid index filter value"));
    }
    if value.is_instance_of::<PyInt>() {
        let raw = value
            .extract::<i128>()
            .map_err(|_| invalid(path, "integer is out of the supported i64/u64 range"))?;
        return exact_integer(raw, path);
    }
    if value.is_instance_of::<PyFloat>() {
        let raw = value
            .extract::<f64>()
            .map_err(|_| invalid(path, "invalid float value"))?;
        if !raw.is_finite() {
            return Err(invalid(path, "float value must be finite"));
        }
        return Ok(IndexFilterValue::F64(raw));
    }
    if let Ok(object) = value.cast::<PyDict>() {
        return convert_object(object, depth + 1, container_depth + 1, path, active)
            .map(IndexFilterValue::Object);
    }
    if let Ok(list) = value.cast::<PyList>() {
        return convert_array(list, depth, container_depth + 1, path, active)
            .map(IndexFilterValue::Array);
    }
    Err(invalid(path, "expected int, float, dict, or list"))
}

fn exact_integer(raw: i128, path: &str) -> PyResult<IndexFilterValue> {
    if (i64::MIN as i128..=i64::MAX as i128).contains(&raw) {
        Ok(IndexFilterValue::I64(raw as i64))
    } else if (0..=u64::MAX as i128).contains(&raw) {
        Ok(IndexFilterValue::U64(raw as u64))
    } else {
        Err(invalid(
            path,
            format!("integer {raw} is outside the supported i64/u64 range"),
        ))
    }
}

fn join_path(parent: &str, key: &str) -> String {
    if parent.is_empty() {
        key.to_string()
    } else {
        format!("{parent}.{key}")
    }
}

fn invalid(path: &str, message: impl std::fmt::Display) -> PyErr {
    let message = message.to_string();
    if path.is_empty() {
        TmslInvalidDataError::new_err(format!("<root>: {message}"))
    } else {
        TmslInvalidDataError::new_err(format!("{path}: {message}"))
    }
}
