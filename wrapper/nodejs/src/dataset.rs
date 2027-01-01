use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::sync::Arc;

use crate::errors;
use crate::filter;
use crate::index_struct;
use crate::store::InspectResult;
use crate::types;

#[napi]
pub struct Dataset {
    pub(crate) inner: Arc<timslite::DataSet>,
    identifier: u64,
    read_only: bool,
}

#[napi]
impl Dataset {
    pub(crate) fn new(inner: Arc<timslite::DataSet>, identifier: u64, read_only: bool) -> Self {
        Self {
            inner,
            identifier,
            read_only,
        }
    }

    #[napi]
    pub fn write(&self, timestamp: BigInt, data: Buffer) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(self.inner.write(ts, &data))
    }

    #[napi]
    pub fn append(&self, timestamp: BigInt, data: Buffer) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(self.inner.append(ts, &data))
    }

    #[napi]
    pub fn write_now(&self, data: Buffer) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        errors::wrap(self.inner.write_now(&data))
    }

    #[napi]
    pub fn append_now(&self, data: Buffer) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        errors::wrap(self.inner.append_now(&data))
    }

    #[napi]
    pub fn write_with_index_data(
        &self,
        timestamp: BigInt,
        data: Buffer,
        index_data: Buffer,
    ) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(self.inner.write_with_index_data(ts, &data, &index_data))
    }

    #[napi]
    pub fn write_now_with_index_data(&self, data: Buffer, index_data: Buffer) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        errors::wrap(self.inner.write_now_with_index_data(&data, &index_data))
    }

    #[napi]
    pub fn append_with_index_data(
        &self,
        timestamp: BigInt,
        data: Buffer,
        index_data: Buffer,
    ) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(self.inner.append_with_index_data(ts, &data, &index_data))
    }

    #[napi]
    pub fn append_now_with_index_data(&self, data: Buffer, index_data: Buffer) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        errors::wrap(self.inner.append_now_with_index_data(&data, &index_data))
    }

    #[napi]
    pub fn write_index_data(
        &self,
        timestamp: BigInt,
        index_data_offset: Either<BigInt, f64>,
        index_data: Buffer,
    ) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        let ts = types::bigint_to_i64(&timestamp)?;
        let offset = types::offset_to_i32(&index_data_offset, "indexDataOffset")?;
        errors::wrap(self.inner.write_index_data(ts, offset, &index_data))
    }

    #[napi]
    pub fn delete(&self, timestamp: BigInt) -> napi::Result<()> {
        if self.read_only {
            return Err(errors::invalid_data("dataset is read-only"));
        }
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(self.inner.delete(ts))
    }

    #[napi]
    pub fn read(&self, timestamp: BigInt) -> napi::Result<Option<(BigInt, Buffer)>> {
        let ts = types::bigint_to_i64(&timestamp)?;
        let result = errors::wrap(self.inner.read(ts))?;
        Ok(result.map(|(ts, data)| (types::i64_to_bigint(ts), types::vec_to_buffer(data))))
    }

    #[napi]
    pub fn read_latest(&self) -> napi::Result<Option<(BigInt, Buffer)>> {
        let result = errors::wrap(self.inner.read_latest())?;
        Ok(result.map(|(ts, data)| (types::i64_to_bigint(ts), types::vec_to_buffer(data))))
    }

    #[napi]
    pub fn read_with_index_data(
        &self,
        timestamp: BigInt,
    ) -> napi::Result<Option<(BigInt, Buffer, Buffer)>> {
        let ts = types::bigint_to_i64(&timestamp)?;
        let result = errors::wrap(self.inner.read_with_index_data(ts))?;
        Ok(result.map(|(ts, data, index_data)| {
            (
                types::i64_to_bigint(ts),
                types::vec_to_buffer(data),
                types::vec_to_buffer(index_data),
            )
        }))
    }

    #[napi]
    pub fn read_latest_with_index_data(&self) -> napi::Result<Option<(BigInt, Buffer, Buffer)>> {
        let result = errors::wrap(self.inner.read_latest_with_index_data())?;
        Ok(result.map(|(ts, data, index_data)| {
            (
                types::i64_to_bigint(ts),
                types::vec_to_buffer(data),
                types::vec_to_buffer(index_data),
            )
        }))
    }

    #[napi]
    pub fn read_index_data(&self, timestamp: BigInt) -> napi::Result<Option<(BigInt, Buffer)>> {
        let ts = types::bigint_to_i64(&timestamp)?;
        let result = errors::wrap(self.inner.read_index_data(ts))?;
        Ok(result.map(|(ts, index_data)| {
            (types::i64_to_bigint(ts), types::vec_to_buffer(index_data))
        }))
    }

    #[napi]
    pub fn read_latest_index_data(&self) -> napi::Result<Option<(BigInt, Buffer)>> {
        let result = errors::wrap(self.inner.read_latest_index_data())?;
        Ok(result.map(|(ts, index_data)| {
            (types::i64_to_bigint(ts), types::vec_to_buffer(index_data))
        }))
    }

    #[napi]
    pub fn read_exist(&self, timestamp: BigInt) -> napi::Result<bool> {
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(self.inner.read_exist(ts))
    }

    #[napi]
    pub fn read_length(&self, timestamp: BigInt) -> napi::Result<Option<u32>> {
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(self.inner.read_length(ts))
    }

    #[napi]
    pub fn read_with_index_filter(
        &self,
        timestamp: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<Option<(BigInt, Buffer)>> {
        let ts = types::bigint_to_i64(&timestamp)?;
        let result = errors::wrap(self.inner.read_with_index_filter(ts, &index_filter.inner))?;
        Ok(result.map(|(ts, data)| (types::i64_to_bigint(ts), types::vec_to_buffer(data))))
    }

    #[napi]
    pub fn read_latest_with_index_filter(
        &self,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<Option<(BigInt, Buffer)>> {
        let result = errors::wrap(
            self.inner
                .read_latest_with_index_filter(&index_filter.inner),
        )?;
        Ok(result.map(|(ts, data)| (types::i64_to_bigint(ts), types::vec_to_buffer(data))))
    }

    #[napi]
    pub fn read_exist_with_index_filter(
        &self,
        timestamp: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<bool> {
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(
            self.inner
                .read_exist_with_index_filter(ts, &index_filter.inner),
        )
    }

    #[napi]
    pub fn read_length_with_index_filter(
        &self,
        timestamp: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<Option<u32>> {
        let ts = types::bigint_to_i64(&timestamp)?;
        errors::wrap(
            self.inner
                .read_length_with_index_filter(ts, &index_filter.inner),
        )
    }

    #[napi]
    pub fn query(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
    ) -> napi::Result<crate::query::QueryIterator> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let iter = errors::wrap(self.inner.query_iter(s, e))?;
        Ok(crate::query::QueryIterator::new(iter))
    }

    #[napi]
    pub fn query_all(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
    ) -> napi::Result<Vec<(BigInt, Buffer)>> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let rows = errors::wrap(self.inner.query(s, e))?;
        Ok(rows
            .into_iter()
            .map(|(ts, data)| (types::i64_to_bigint(ts), types::vec_to_buffer(data)))
            .collect())
    }

    #[napi]
    pub fn query_exist(&self, start_ts: BigInt, end_ts: BigInt) -> napi::Result<Buffer> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let bitmap = errors::wrap(self.inner.query_exist(s, e))?;
        Ok(types::vec_to_buffer(bitmap))
    }

    #[napi]
    pub fn query_length(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
    ) -> napi::Result<crate::query::QueryLengthIterator> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let iter = errors::wrap(self.inner.query_length_iter(s, e))?;
        Ok(crate::query::QueryLengthIterator::new(iter))
    }

    #[napi]
    pub fn query_length_all(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
    ) -> napi::Result<Vec<(BigInt, u32)>> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let rows = errors::wrap(self.inner.query_length(s, e))?;
        Ok(rows
            .into_iter()
            .map(|(ts, len)| (types::i64_to_bigint(ts), len))
            .collect())
    }

    #[napi]
    pub fn compile_index_filter(
        &self,
        index_filter: Unknown,
    ) -> napi::Result<filter::CompiledIndexFilter> {
        let document = filter::unknown_to_index_filter(&index_filter)?;
        let compiled = errors::wrap(self.inner.compile_index_filter(&document))?;
        Ok(filter::CompiledIndexFilter { inner: compiled })
    }

    /// Compile a fixed-length index layout bound to this dataset width.
    #[napi]
    pub fn compile_index_struct(
        &self,
        format: String,
    ) -> napi::Result<index_struct::CompiledIndexStruct> {
        let compiled = errors::wrap(self.inner.compile_index_struct(&format))?;
        Ok(index_struct::CompiledIndexStruct::new(compiled, &format))
    }

    #[napi]
    pub fn query_with_index_filter(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<crate::query::QueryIterator> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let iter = errors::wrap(self.inner.query_iter_with_index_filter(
            s,
            e,
            &index_filter.inner,
        ))?;
        Ok(crate::query::QueryIterator::new(iter))
    }

    #[napi]
    pub fn query_all_with_index_filter(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<Vec<(BigInt, Buffer)>> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let rows = errors::wrap(
            self.inner
                .query_with_index_filter(s, e, &index_filter.inner),
        )?;
        Ok(rows
            .into_iter()
            .map(|(ts, data)| (types::i64_to_bigint(ts), types::vec_to_buffer(data)))
            .collect())
    }

    #[napi]
    pub fn query_exist_with_index_filter(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<Buffer> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let bitmap = errors::wrap(self.inner.query_exist_with_index_filter(
            s,
            e,
            &index_filter.inner,
        ))?;
        Ok(types::vec_to_buffer(bitmap))
    }

    #[napi]
    pub fn query_length_with_index_filter(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<crate::query::QueryLengthIterator> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let iter = errors::wrap(self.inner.query_length_iter_with_index_filter(
            s,
            e,
            &index_filter.inner,
        ))?;
        Ok(crate::query::QueryLengthIterator::new(iter))
    }

    #[napi]
    pub fn query_length_all_with_index_filter(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<Vec<(BigInt, u32)>> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let rows = errors::wrap(self.inner.query_length_with_index_filter(
            s,
            e,
            &index_filter.inner,
        ))?;
        Ok(rows
            .into_iter()
            .map(|(ts, len)| (types::i64_to_bigint(ts), len))
            .collect())
    }

    #[napi]
    pub fn count(&self, start_ts: BigInt, end_ts: BigInt) -> napi::Result<f64> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        count_to_number(errors::wrap(self.inner.count(s, e))?)
    }

    #[napi]
    pub fn count_with_index_filter(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<f64> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        count_to_number(errors::wrap(self.inner.count_with_index_filter(
            s,
            e,
            &index_filter.inner,
        ))?)
    }

    #[napi]
    pub fn count_by_period(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        period: BigInt,
    ) -> napi::Result<Vec<(BigInt, f64)>> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let p = types::bigint_to_i64(&period)?;
        period_counts_to_rows(errors::wrap(self.inner.count_by_period(s, e, p))?)
    }

    #[napi]
    pub fn count_by_period_with_index_filter(
        &self,
        start_ts: BigInt,
        end_ts: BigInt,
        period: BigInt,
        index_filter: &filter::CompiledIndexFilter,
    ) -> napi::Result<Vec<(BigInt, f64)>> {
        let s = types::bigint_to_i64(&start_ts)?;
        let e = types::bigint_to_i64(&end_ts)?;
        let p = types::bigint_to_i64(&period)?;
        period_counts_to_rows(errors::wrap(self.inner.count_by_period_with_index_filter(
            s,
            e,
            p,
            &index_filter.inner,
        ))?)
    }

    /// Open (or reuse) a named dictionary owned by this dataset.
    #[napi]
    pub fn open_dictionary(
        &self,
        name: String,
    ) -> napi::Result<crate::dictionary::DatasetDictionary> {
        let dictionary = errors::wrap(self.inner.open_dictionary(&name))?;
        Ok(crate::dictionary::DatasetDictionary::new(dictionary))
    }

    #[napi]
    pub fn flush(&self) -> napi::Result<()> {
        errors::wrap(self.inner.flush())
    }

    #[napi]
    pub fn close(&self) -> napi::Result<()> {
        errors::wrap(self.inner.close())
    }

    #[napi]
    pub fn inspect(&self) -> napi::Result<InspectResult> {
        let result = errors::wrap(self.inner.inspect())?;
        Ok(InspectResult {
            info: crate::store::info_to_result(&result.info),
            state: crate::store::state_to_result(&result.state),
        })
    }

    #[napi(getter)]
    pub fn id(&self) -> BigInt {
        types::u64_to_bigint(self.identifier)
    }

    #[napi(getter)]
    pub fn identifier(&self) -> BigInt {
        types::u64_to_bigint(self.identifier)
    }

    #[napi(getter)]
    pub fn data_dir(&self) -> String {
        self.inner.base_dir().to_string_lossy().into_owned()
    }

    #[napi(getter)]
    pub fn latest_timestamp(&self) -> Option<BigInt> {
        self.inner
            .latest_written_timestamp()
            .map(types::i64_to_bigint)
    }

    #[napi(getter)]
    pub fn closed(&self) -> bool {
        false
    }
}

fn count_to_number(count: usize) -> napi::Result<f64> {
    types::count_to_number(count).ok_or_else(|| {
        errors::invalid_data("count exceeds Number.MAX_SAFE_INTEGER (9007199254740991)")
    })
}

fn period_counts_to_rows(rows: Vec<(i64, usize)>) -> napi::Result<Vec<(BigInt, f64)>> {
    rows.into_iter()
        .map(|(period_start, count)| {
            Ok((types::i64_to_bigint(period_start), count_to_number(count)?))
        })
        .collect()
}
