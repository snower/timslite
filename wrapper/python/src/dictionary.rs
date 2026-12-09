//! PyDatasetDictionary — wrapped dataset dictionary handle.
//!
//! Holds a `timslite::DatasetDictionary` clone, which owns its shared state
//! directly. Methods never acquire the dataset lock or re-open the dictionary.

use pyo3::prelude::*;

use crate::exceptions::wrap;

#[pyclass(name = "DatasetDictionary")]
pub struct PyDatasetDictionary {
    inner: timslite::DatasetDictionary,
}

impl PyDatasetDictionary {
    pub fn new(inner: timslite::DatasetDictionary) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyDatasetDictionary {
    fn __repr__(&self) -> String {
        "DatasetDictionary()".to_string()
    }

    /// Return the stable ID for `key`, allocating and persisting a new one when
    /// this is a writable dictionary and the key is unknown.
    ///
    /// The GIL is released around the lookup because an unknown key appends and
    /// syncs the dictionary file.
    fn key_identifier(&self, py: Python<'_>, key: &str) -> PyResult<u32> {
        py.detach(|| wrap(self.inner.key_identifier(key)))
    }

    /// List every loaded key ordered by its numeric ID.
    ///
    /// The GIL is released while the snapshot is copied and sorted.
    fn list_keys(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        py.detach(|| wrap(self.inner.list_keys()))
    }
}
