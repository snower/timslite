//! PyDataset 鈥?wrapped dataset with hidden lock.
//!
//! PyDataset holds an Arc<DataSet> so it can outlive the Store.
//! All operations automatically acquire the lock.

use pyo3::prelude::*;
use std::sync::Arc;

use crate::dictionary::PyDatasetDictionary;
use crate::exceptions::wrap;
use crate::index_filter::{convert_index_filter, PyCompiledIndexFilter};
use crate::index_struct::PyCompiledIndexStruct;
use crate::query::{PyQueryIterator, PyQueryLengthIterator};
use crate::store::PyDataSetInspectResult;

#[pyclass(name = "Dataset")]
pub struct PyDataset {
    inner: Arc<timslite::DataSet>,
    id: u64,
    base_dir: String,
    read_only: bool,
}

impl PyDataset {
    /// Create a new PyDataset from an Arc<DataSet>.
    pub fn new(
        inner: Arc<timslite::DataSet>,
        id: u64,
        base_dir: String,
        read_only: bool,
    ) -> Self {
        Self {
            inner,
            id,
            base_dir,
            read_only,
        }
    }

    /// Clone the Arc reference for sharing.
    pub fn inner_arc(&self) -> Arc<timslite::DataSet> {
        Arc::clone(&self.inner)
    }
}

#[pymethods]
impl PyDataset {
    fn __repr__(&self) -> String {
        format!("Dataset(id={}, dir={:?})", self.id, self.base_dir)
    }

    /// Write a record (timestamp, data).
    ///
    /// Args:
    ///     timestamp: Signed i64 business timestamp. Negative values and 0 are valid.
    ///     data: Payload bytes.
    ///
    /// Raises:
    ///     TmslInvalidDataError: out-of-order missing timestamp or oversized record.
    fn write(&mut self, timestamp: i64, data: Vec<u8>) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(self.inner.write(timestamp, &data))
    }

    /// Append bytes to a record.
    fn append(&mut self, timestamp: i64, data: Vec<u8>) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(self.inner.append(timestamp, &data))
    }

    /// Write a record using the current Unix timestamp (seconds).
    ///
    /// Args:
    ///     data: Payload bytes.
    ///
    /// Raises:
    ///     TmslInvalidDataError: oversized record.
    fn write_now(&mut self, data: Vec<u8>) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(self.inner.write_now(&data))
    }

    /// Append data to a record using the current Unix timestamp (seconds).
    ///
    /// Args:
    ///     data: Payload bytes to append.
    ///
    /// Raises:
    ///     TmslInvalidDataError: if append would exceed max record size.
    fn append_now(&mut self, data: Vec<u8>) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(self.inner.append_now(&data))
    }

    /// Write a record with explicit fixed-length index data.
    ///
    /// Args:
    ///     timestamp: Signed i64 business timestamp. Negative values and 0 are valid.
    ///     data: Payload bytes.
    ///     index_data: Exactly `index_data_size` bytes configured at dataset creation.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index_data length mismatch or oversized record.
    fn write_with_index_data(
        &mut self,
        timestamp: i64,
        data: Vec<u8>,
        index_data: Vec<u8>,
    ) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(
            self.inner
                .write_with_index_data(timestamp, &data, &index_data),
        )
    }

    /// Write with explicit index data using the dataset's wall-clock timestamp units.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index_data length mismatch or oversized record.
    fn write_now_with_index_data(&mut self, data: Vec<u8>, index_data: Vec<u8>) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(self.inner.write_now_with_index_data(&data, &index_data))
    }

    /// Append bytes to a record with explicit fixed-length index data.
    ///
    /// Appending to the latest tail replaces the record's index data.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index_data length mismatch or oversized record.
    fn append_with_index_data(
        &mut self,
        timestamp: i64,
        data: Vec<u8>,
        index_data: Vec<u8>,
    ) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(
            self.inner
                .append_with_index_data(timestamp, &data, &index_data),
        )
    }

    /// Append with explicit index data using the dataset's wall-clock timestamp units.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index_data length mismatch or oversized record.
    fn append_now_with_index_data(&mut self, data: Vec<u8>, index_data: Vec<u8>) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(self.inner.append_now_with_index_data(&data, &index_data))
    }

    /// Read a single record by timestamp.
    ///
    /// Args:
    ///     timestamp: Exact signed business timestamp.
    ///
    /// Returns:
    ///     Optional[tuple[int, bytes]]: (timestamp, data) if found, or None
    ///         when the timestamp does not exist, or the entry is deleted/filler.
    fn read(&mut self, timestamp: i64) -> PyResult<Option<(i64, Vec<u8>)>> {
        wrap(self.inner.read(timestamp))
    }

    /// Read the latest written timestamp's record without falling back.
    fn read_latest(&mut self) -> PyResult<Option<(i64, Vec<u8>)>> {
        wrap(self.inner.read_latest())
    }

    /// Read a record at an exact timestamp only when its index data matches.
    ///
    /// Args:
    ///     timestamp: Exact signed business timestamp. Negative values are valid.
    ///     index_filter: Filter compiled against this dataset's index width.
    ///
    /// Returns:
    ///     Optional[tuple[int, bytes]]: (timestamp, data) if found and matched,
    ///         or None for a miss, absence, deletion, expiry, or non-match.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index filter width does not match the dataset.
    fn read_with_index_filter(
        &mut self,
        timestamp: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<Option<(i64, Vec<u8>)>> {
        wrap(
            self.inner
                .read_with_index_filter(timestamp, &index_filter.inner),
        )
    }

    /// Read the latest written timestamp's record only when its index data
    /// matches; never falls back to an older matching record.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index filter width does not match the dataset.
    fn read_latest_with_index_filter(
        &mut self,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<Option<(i64, Vec<u8>)>> {
        wrap(
            self.inner
                .read_latest_with_index_filter(&index_filter.inner),
        )
    }

    /// Check whether an exact timestamp has visible data matching the filter.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index filter width does not match the dataset.
    fn read_exist_with_index_filter(
        &mut self,
        timestamp: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<bool> {
        wrap(
            self.inner
                .read_exist_with_index_filter(timestamp, &index_filter.inner),
        )
    }

    /// Read the logical data length for an exact timestamp when its index data
    /// matches.
    ///
    /// Returns:
    ///     Optional[int]: Data length (0 is a valid stored length) if found and
    ///         matched, or None for a miss, absence, deletion, expiry, or
    ///         non-match.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index filter width does not match the dataset.
    fn read_length_with_index_filter(
        &mut self,
        timestamp: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<Option<u32>> {
        wrap(
            self.inner
                .read_length_with_index_filter(timestamp, &index_filter.inner),
        )
    }

    /// Count visible records in [start_ts, end_ts] without reading data segments.
    ///
    /// Returns:
    ///     int: Inclusive count; zero for an empty or reversed range.
    fn count(&mut self, start_ts: i64, end_ts: i64) -> PyResult<usize> {
        wrap(self.inner.count(start_ts, end_ts))
    }

    /// Count visible records matching the filter in [start_ts, end_ts] without
    /// reading data segments.
    ///
    /// Returns:
    ///     int: Inclusive count; zero for an empty or reversed range.
    ///
    /// Raises:
    ///     TmslInvalidDataError: index filter width does not match the dataset.
    fn count_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<usize> {
        wrap(
            self.inner
                .count_with_index_filter(start_ts, end_ts, &index_filter.inner),
        )
    }

    /// Count visible records per period in [start_ts, end_ts] without reading
    /// data segments.
    ///
    /// Args:
    ///     start_ts: Inclusive start timestamp.
    ///     end_ts: Inclusive end timestamp.
    ///     period: Positive period width in timestamp units.
    ///
    /// Returns:
    ///     list[tuple[int, int]]: Ascending nonempty (period_start, count) rows.
    ///         Periods are aligned to zero for negative timestamps.
    ///
    /// Raises:
    ///     TmslInvalidDataError: period is not positive or a counted period start
    ///         cannot be represented as an i64.
    fn count_by_period(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        period: i64,
    ) -> PyResult<Vec<(i64, usize)>> {
        wrap(self.inner.count_by_period(start_ts, end_ts, period))
    }

    /// Count visible filtered records per period in [start_ts, end_ts] without
    /// reading data segments.
    ///
    /// Returns:
    ///     list[tuple[int, int]]: Ascending nonempty (period_start, count) rows.
    ///
    /// Raises:
    ///     TmslInvalidDataError: period is not positive, a counted period start
    ///         cannot be represented as an i64, or index filter width does not
    ///         match the dataset.
    fn count_by_period_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        period: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<Vec<(i64, usize)>> {
        wrap(self.inner.count_by_period_with_index_filter(
            start_ts,
            end_ts,
            period,
            &index_filter.inner,
        ))
    }

    /// Read a record and its fixed-length index data by timestamp.
    ///
    /// Returns:
    ///     Optional[tuple[int, bytes, bytes]]: (timestamp, data, index_data) if
    ///         found, or None when the timestamp does not exist, is deleted, or
    ///         is expired. `index_data` is exactly `index_data_size` bytes.
    #[allow(clippy::type_complexity)]
    fn read_with_index_data(
        &mut self,
        timestamp: i64,
    ) -> PyResult<Option<(i64, Vec<u8>, Vec<u8>)>> {
        wrap(self.inner.read_with_index_data(timestamp))
    }

    /// Read the latest written timestamp's record and index data without falling back.
    #[allow(clippy::type_complexity)]
    fn read_latest_with_index_data(&mut self) -> PyResult<Option<(i64, Vec<u8>, Vec<u8>)>> {
        wrap(self.inner.read_latest_with_index_data())
    }

    /// Read only the custom index data for an exact timestamp.
    ///
    /// Args:
    ///     timestamp: Exact signed business timestamp. Negative values are valid.
    ///
    /// Returns:
    ///     Optional[tuple[int, bytes]]: (timestamp, index_data) if found, or
    ///         None when absent, deleted, expired, or a sparse/filler gap.
    ///         For a zero-width dataset a hit returns `(timestamp, b"")`.
    fn read_index_data(&mut self, timestamp: i64) -> PyResult<Option<(i64, Vec<u8>)>> {
        wrap(self.inner.read_index_data(timestamp))
    }

    /// Read only the custom index data for the latest written timestamp.
    ///
    /// Returns:
    ///     Optional[tuple[int, bytes]]: (timestamp, index_data) if the latest
    ///         written timestamp still exists, or None; never falls back.
    fn read_latest_index_data(&mut self) -> PyResult<Option<(i64, Vec<u8>)>> {
        wrap(self.inner.read_latest_index_data())
    }

    /// Overwrite a subrange of the custom index data for an existing record.
    ///
    /// Does not modify the business payload, index header, padding or adjacent
    /// entries. An empty patch is validated and then acts as a no-op.
    ///
    /// Args:
    ///     timestamp: Exact signed business timestamp of an existing record.
    ///     index_data_offset: Signed 32-bit byte offset into the custom region.
    ///     index_data: Replacement bytes; offset + len must fit `index_data_size`.
    ///
    /// Raises:
    ///     TmslInvalidDataError: offset is negative/out of range or bytes exceed
    ///         the custom index region.
    ///     TmslNotFoundError: no real record exists at that timestamp.
    ///     TmslExpiredError: the target timestamp is outside the retention window.
    fn write_index_data(
        &mut self,
        timestamp: i64,
        index_data_offset: i32,
        index_data: Vec<u8>,
    ) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(
            self.inner
                .write_index_data(timestamp, index_data_offset, &index_data),
        )
    }

    /// Inspect dataset configuration and runtime state.
    ///
    /// Returns:
    ///     DataSetInspectResult: Contains `info` (DataSetInfo with config)
    ///         and `state` (DataSetState with runtime stats).
    fn inspect(&self) -> PyResult<PyDataSetInspectResult> {
        let result = wrap(self.inner.inspect())?;
        Ok(PyDataSetInspectResult::from(result))
    }

    /// Delete the record at the given timestamp.
    ///
    /// Marks the index entry as sentinel (block_offset = 0xFFFF..., in_block = 0xFFFF)
    /// and increments the data segment's invalid_record_count. The physical data
    /// remains on disk until retention-based reclamation or future compaction.
    ///
    /// Args:
    ///     timestamp: Exact signed business timestamp of the record to delete.
    ///
    /// Raises:
    ///     TmslNotFoundError: no real data exists at that timestamp.
    ///     TmslInvalidDataError: dataset is empty or timestamp is expired.
    fn delete(&mut self, timestamp: i64) -> PyResult<()> {
        if self.read_only {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Dataset is read-only",
            ));
        }
        wrap(self.inner.delete(timestamp))
    }

    /// Query records in [start_ts, end_ts], returns a lazy iterator.
    ///
    /// Yields (timestamp: int, data: bytes) tuples.
    /// Implements Python iterator protocol (__iter__ / __next__).
    fn query(&mut self, start_ts: i64, end_ts: i64) -> PyResult<PyQueryIterator> {
        let iter = wrap(self.inner.query_iter(start_ts, end_ts))?;
        Ok(PyQueryIterator::new(iter))
    }

    /// Query and collect all results into a list.
    /// Convenience wrapper: equivalent to list(dataset.query(...)).
    fn query_all(&mut self, start_ts: i64, end_ts: i64) -> PyResult<Vec<(i64, Vec<u8>)>> {
        wrap(self.inner.query(start_ts, end_ts))
    }

    /// Compile a reusable index filter against this dataset's index width.
    ///
    /// Args:
    ///     index_filter: Nested ``dict``/``list`` document. Values may be
    ///         ``int``, ``float``, ``dict`` or ``list``; booleans, cycles,
    ///         non-finite floats, and over-deep documents are rejected.
    ///
    /// Returns:
    ///     CompiledIndexFilter: Opaque filter reusable across query calls.
    fn compile_index_filter(
        &self,
        index_filter: &Bound<'_, PyAny>,
    ) -> PyResult<PyCompiledIndexFilter> {
        let filter = convert_index_filter(index_filter)?;
        let compiled = wrap(self.inner.compile_index_filter(&filter))?;
        Ok(PyCompiledIndexFilter::new(compiled))
    }

    /// Compile a fixed-length index layout bound to this dataset width.
    ///
    /// Args:
    ///     format: Optional ``>``/``<`` byte-order prefix followed by type
    ///         codes such as ``HBI``. ``T`` fields and unknown codes are rejected.
    ///
    /// Returns:
    ///     CompiledIndexStruct: Opaque codec reusable across encode/decode calls.
    fn compile_index_struct(&self, format: &str) -> PyResult<PyCompiledIndexStruct> {
        let compiled = wrap(self.inner.compile_index_struct(format))?;
        Ok(PyCompiledIndexStruct::new(compiled))
    }

    /// Filtered body query, returns a lazy iterator.
    ///
    /// Yields (timestamp: int, data: bytes) tuples matching ``index_filter``.
    fn query_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<PyQueryIterator> {
        let iter = wrap(self.inner.query_iter_with_index_filter(
            start_ts,
            end_ts,
            &index_filter.inner,
        ))?;
        Ok(PyQueryIterator::new(iter))
    }

    /// Filtered body query, collects all matching results into a list.
    fn query_all_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<Vec<(i64, Vec<u8>)>> {
        wrap(
            self.inner
                .query_with_index_filter(start_ts, end_ts, &index_filter.inner),
        )
    }

    /// Filtered existence bitmap query; bit i corresponds to start_ts + i.
    fn query_exist_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<Vec<u8>> {
        wrap(
            self.inner
                .query_exist_with_index_filter(start_ts, end_ts, &index_filter.inner),
        )
    }

    /// Filtered length query, returns a lazy iterator.
    ///
    /// Yields (timestamp: int, data_len: int) tuples matching ``index_filter``.
    fn query_length_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<PyQueryLengthIterator> {
        let iter = wrap(self.inner.query_length_iter_with_index_filter(
            start_ts,
            end_ts,
            &index_filter.inner,
        ))?;
        Ok(PyQueryLengthIterator::new(iter))
    }

    /// Filtered length query, collects all matching results into a list.
    fn query_length_all_with_index_filter(
        &mut self,
        start_ts: i64,
        end_ts: i64,
        index_filter: PyRef<'_, PyCompiledIndexFilter>,
    ) -> PyResult<Vec<(i64, u32)>> {
        wrap(
            self.inner
                .query_length_with_index_filter(start_ts, end_ts, &index_filter.inner),
        )
    }

    /// Flush pending data to disk.
    fn flush(&mut self) -> PyResult<()> {
        wrap(self.inner.flush())
    }

    /// Open (or reuse) a named dictionary owned by this dataset.
    ///
    /// On a writable dataset a missing dictionary file and its `dictionary/`
    /// directory are created. On a read-only dataset a missing dictionary
    /// raises `TmslNotFoundError` and nothing is created.
    fn open_dictionary(
        &self,
        py: Python<'_>,
        dictionary_name: &str,
    ) -> PyResult<PyDatasetDictionary> {
        // Opening may create and sync dictionary files, so release the GIL.
        py.detach(|| {
            wrap(self.inner.open_dictionary(dictionary_name)).map(PyDatasetDictionary::new)
        })
    }

    /// Base directory of this dataset.
    #[getter]
    fn data_dir(&self) -> &str {
        &self.base_dir
    }

    /// Internal dataset ID (used for queue operations).
    #[getter]
    fn id(&self) -> u64 {
        self.id
    }

    /// Store-assigned numeric dataset identifier.
    #[getter]
    fn identifier(&self) -> u64 {
        self.inner.identifier()
    }

    /// Latest successfully written timestamp, or the minimum i64 when empty.
    #[getter]
    fn latest_timestamp(&self) -> Option<i64> {
        self.inner.latest_written_timestamp()
    }

    /// Check if index entry exists for a timestamp.
    ///
    /// Args:
    ///     timestamp: Exact signed business timestamp.
    ///
    /// Returns:
    ///     bool: True if index entry exists (including filler entries), False otherwise.
    fn read_exist(&mut self, timestamp: i64) -> PyResult<bool> {
        wrap(self.inner.read_exist(timestamp))
    }

    /// Check existence of index entries in [start_ts, end_ts].
    ///
    /// Args:
    ///     start_ts: Start timestamp (inclusive).
    ///     end_ts: End timestamp (inclusive).
    ///
    /// Returns:
    ///     bytes: Bitmap as bytes; bit i corresponds to start_ts + i.
    fn query_exist(&mut self, start_ts: i64, end_ts: i64) -> PyResult<Vec<u8>> {
        wrap(self.inner.query_exist(start_ts, end_ts))
    }

    /// Read the logical data length for a timestamp.
    ///
    /// Args:
    ///     timestamp: Exact signed business timestamp.
    ///
    /// Returns:
    ///     Optional[int]: Data length if record exists, None if not found, filler, or expired.
    fn read_length(&mut self, timestamp: i64) -> PyResult<Option<u32>> {
        wrap(self.inner.read_length(timestamp))
    }

    /// Query data lengths in [start_ts, end_ts], returns a lazy iterator.
    ///
    /// Yields (timestamp: int, data_len: int) tuples.
    /// Implements Python iterator protocol (__iter__ / __next__).
    fn query_length(&mut self, start_ts: i64, end_ts: i64) -> PyResult<PyQueryLengthIterator> {
        let iter = wrap(self.inner.query_length_iter(start_ts, end_ts))?;
        Ok(PyQueryLengthIterator::new(iter))
    }

    /// Query data lengths and collect all results into a list.
    /// Convenience wrapper: equivalent to list(dataset.query_length(...)).
    fn query_length_all(&mut self, start_ts: i64, end_ts: i64) -> PyResult<Vec<(i64, u32)>> {
        wrap(self.inner.query_length(start_ts, end_ts))
    }
}
