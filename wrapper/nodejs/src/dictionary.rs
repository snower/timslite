use napi_derive::napi;

use crate::errors;

/// A handle to a named dataset dictionary with stable `u32` key IDs.
///
/// The handle wraps the native `timslite::DatasetDictionary` directly; it does
/// not add another cache or lock. Closing the owning dataset invalidates it.
#[napi]
pub struct DatasetDictionary {
    inner: timslite::DatasetDictionary,
}

impl DatasetDictionary {
    pub(crate) fn new(inner: timslite::DatasetDictionary) -> Self {
        Self { inner }
    }
}

#[napi]
impl DatasetDictionary {
    /// Return the stable numeric ID for `key`.
    ///
    /// Writable dictionaries allocate and persist a new ID for unknown keys.
    /// Read-only dictionaries return `TMSL_NOT_FOUND` for unknown keys.
    #[napi]
    pub fn key_identifier(&self, key: String) -> napi::Result<u32> {
        errors::wrap(self.inner.key_identifier(&key))
    }

    /// List every key ordered by numeric ID.
    #[napi]
    pub fn list_keys(&self) -> napi::Result<Vec<String>> {
        errors::wrap(self.inner.list_keys())
    }
}
