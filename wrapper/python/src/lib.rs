//! timslite 鈥?High-performance time-series data storage for Python.
//!
//! Rust bindings via PyO3. Thin wrapper, Pythonic API.

mod config;
mod dataset;
mod dictionary;
mod exceptions;
mod index_filter;
mod index_struct;
mod query;
mod queue;
mod store;

use pyo3::prelude::*;

#[pymodule]
fn timslite(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Register exception hierarchy
    exceptions::register(m)?;

    // Register Python classes
    m.add_class::<store::PyStore>()?;
    m.add_class::<store::PyDataSetInfo>()?;
    m.add_class::<store::PyDataSetState>()?;
    m.add_class::<store::PyDataSetInspectResult>()?;
    m.add_class::<config::PyStoreConfig>()?;
    m.add_class::<dataset::PyDataset>()?;
    m.add_class::<dictionary::PyDatasetDictionary>()?;
    m.add_class::<index_filter::PyCompiledIndexFilter>()?;
    m.add_class::<index_struct::PyCompiledIndexStruct>()?;
    m.add_class::<query::PyQueryIterator>()?;
    m.add_class::<queue::PyDatasetQueue>()?;
    m.add_class::<queue::PyDatasetQueueConsumer>()?;
    m.add_class::<queue::PyDatasetQueueConsumerInfo>()?;
    m.add_class::<queue::PyDatasetQueueConsumerPendingEntry>()?;
    m.add_class::<queue::PyDatasetQueueConsumerState>()?;
    m.add_class::<queue::PyDatasetQueueConsumerInspectResult>()?;
    m.add_class::<queue::PyJournalQueue>()?;
    m.add_class::<queue::PyJournalQueueConsumer>()?;

    Ok(())
}
