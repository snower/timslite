//! Python conversion and opaque compiled fixed-length index codec.
//!
//! Converts native ``list``/``tuple`` values into the core's typed
//! [`timslite::IndexStructValue`] representation. Integers bind to ``I64`` or
//! ``U64`` without passing through ``float``; native ``float`` binds to ``F64``
//! so the core can enforce exact narrowing to ``f``. Booleans, ``None``, strings
//! and non-sequence inputs are rejected.

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyFloat, PyInt, PyList, PyTuple};
use pyo3::IntoPyObjectExt;
use timslite::{CompiledIndexStruct, IndexStructValue};

use crate::exceptions::{wrap, TmslInvalidDataError};

/// Opaque compiled index layout reusable across encode/decode calls.
#[pyclass(name = "CompiledIndexStruct", module = "timslite", skip_from_py_object)]
#[derive(Clone)]
pub struct PyCompiledIndexStruct {
    inner: CompiledIndexStruct,
}

impl PyCompiledIndexStruct {
    pub(crate) fn new(inner: CompiledIndexStruct) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyCompiledIndexStruct {
    fn __repr__(&self) -> &'static str {
        "CompiledIndexStruct(<opaque>)"
    }

    /// Encode one value per declared field into exactly ``index_data_size`` bytes.
    fn encode(&self, values: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
        let converted = convert_values(values)?;
        wrap(self.inner.encode(&converted))
    }

    /// Decode ``index_data`` into a list of native ``int``/``float`` values.
    fn decode(&self, py: Python<'_>, index_data: Vec<u8>) -> PyResult<Vec<Py<PyAny>>> {
        let decoded = wrap(self.inner.decode(&index_data))?;
        decoded
            .into_iter()
            .map(|value| value_to_python(py, value))
            .collect()
    }
}

fn convert_values(values: &Bound<'_, PyAny>) -> PyResult<Vec<IndexStructValue>> {
    if let Ok(list) = values.cast::<PyList>() {
        let mut converted = Vec::with_capacity(list.len());
        for (index, item) in list.iter().enumerate() {
            converted.push(convert_value(&item, index)?);
        }
        Ok(converted)
    } else if let Ok(tuple) = values.cast::<PyTuple>() {
        let mut converted = Vec::with_capacity(tuple.len());
        for (index, item) in tuple.iter().enumerate() {
            converted.push(convert_value(&item, index)?);
        }
        Ok(converted)
    } else {
        Err(invalid_root("values must be a list or tuple"))
    }
}

fn convert_value(value: &Bound<'_, PyAny>, index: usize) -> PyResult<IndexStructValue> {
    // bool is a subclass of int in Python, so check it first.
    if value.is_instance_of::<PyBool>() {
        return Err(invalid(index, "boolean is not a valid index struct value"));
    }
    if value.is_instance_of::<PyInt>() {
        let raw = value
            .extract::<i128>()
            .map_err(|_| invalid(index, "integer is outside the supported i64/u64 range"))?;
        return exact_integer(raw, index);
    }
    if value.is_instance_of::<PyFloat>() {
        let raw = value
            .extract::<f64>()
            .map_err(|_| invalid(index, "invalid float value"))?;
        return Ok(IndexStructValue::F64(raw));
    }
    Err(invalid(index, "expected int or float"))
}

fn exact_integer(raw: i128, index: usize) -> PyResult<IndexStructValue> {
    if (i64::MIN as i128..=i64::MAX as i128).contains(&raw) {
        Ok(IndexStructValue::I64(raw as i64))
    } else if (0..=u64::MAX as i128).contains(&raw) {
        Ok(IndexStructValue::U64(raw as u64))
    } else {
        Err(invalid(
            index,
            format!("integer {raw} is outside the supported i64/u64 range"),
        ))
    }
}

fn value_to_python(py: Python<'_>, value: IndexStructValue) -> PyResult<Py<PyAny>> {
    match value {
        IndexStructValue::I8(value) => (value as i64).into_py_any(py),
        IndexStructValue::U8(value) => (value as u64).into_py_any(py),
        IndexStructValue::I16(value) => (value as i64).into_py_any(py),
        IndexStructValue::U16(value) => (value as u64).into_py_any(py),
        IndexStructValue::I32(value) => (value as i64).into_py_any(py),
        IndexStructValue::U32(value) => (value as u64).into_py_any(py),
        IndexStructValue::I64(value) => value.into_py_any(py),
        IndexStructValue::U64(value) => value.into_py_any(py),
        IndexStructValue::F32(value) => (value as f64).into_py_any(py),
        IndexStructValue::F64(value) => value.into_py_any(py),
    }
}

fn invalid(index: usize, message: impl std::fmt::Display) -> PyErr {
    TmslInvalidDataError::new_err(format!("index {index}: {message}"))
}

fn invalid_root(message: impl std::fmt::Display) -> PyErr {
    TmslInvalidDataError::new_err(message.to_string())
}
