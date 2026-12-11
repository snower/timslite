//! QueryLengthIterator: lazy iteration for data lengths with HotBlockCache.

use crate::dataset::DataSetInner;
use crate::error::Result;
use crate::CompiledIndexFilter;
use std::sync::{Arc, Mutex};

use super::hot_block::HotBlockCache;
use super::index_iter::IndexQueryIterator;

/// Public lazy iterator for data lengths returned by `DataSet::query_length_iter`.
pub struct QueryLengthIterator {
    index_iter: IndexQueryIterator,
    hot_block: HotBlockCache,
}

impl QueryLengthIterator {
    pub(crate) fn new(dataset: Arc<Mutex<DataSetInner>>, start_ts: i64, end_ts: i64) -> Self {
        Self::new_with_index_filter(dataset, start_ts, end_ts, None)
    }

    pub(crate) fn new_with_index_filter(
        dataset: Arc<Mutex<DataSetInner>>,
        start_ts: i64,
        end_ts: i64,
        index_filter: Option<CompiledIndexFilter>,
    ) -> Self {
        Self {
            index_iter: IndexQueryIterator::new_with_index_filter(
                dataset,
                start_ts,
                end_ts,
                index_filter,
            ),
            hot_block: HotBlockCache::new(),
        }
    }

    pub fn reverse(mut self) -> Self {
        self.index_iter = self.index_iter.reverse();
        self.hot_block = HotBlockCache::new();
        self
    }

    pub fn skip(mut self, count: usize) -> Self {
        self.index_iter = self.index_iter.skip(count);
        self.hot_block = HotBlockCache::new();
        self
    }

    pub fn next_entry(&mut self) -> Result<Option<(i64, u32)>> {
        // Seek and length read run under the single lock held by `next_with`.
        let Self {
            index_iter,
            hot_block,
            ..
        } = self;
        index_iter.next_with(|inner, entry| {
            #[cfg(test)]
            crate::query::test_hooks::record_projection_attempt();
            if let Some(data_len) =
                inner.try_read_entry_data_len_from_hot_cache(entry, hot_block)?
            {
                return Ok(Some((entry.timestamp, data_len)));
            }
            Ok(inner
                .read_entry_data_len_with_hot_cache(entry, hot_block, None)?
                .map(|data_len| (entry.timestamp, data_len)))
        })
    }

    pub fn collect_all(mut self) -> Result<Vec<(i64, u32)>> {
        let mut result = Vec::new();
        while let Some(pair) = self.next_entry()? {
            result.push(pair);
        }
        Ok(result)
    }

    pub fn collect_take(mut self, count: usize) -> Result<Vec<(i64, u32)>> {
        let mut result = Vec::new();
        for _ in 0..count {
            let Some(pair) = self.next_entry()? else {
                break;
            };
            result.push(pair);
        }
        Ok(result)
    }
}

impl Iterator for QueryLengthIterator {
    type Item = Result<(i64, u32)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_entry().transpose()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::segment::test_hooks;
    use crate::{Store, StoreConfig};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir() -> PathBuf {
        let root = std::env::temp_dir().join("timslite_query_length_iter_unit");
        fs::create_dir_all(&root).unwrap();
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        root.join(format!(
            "test_{:?}_{id}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn next_entry_uses_hot_cache_before_data_segment_lookup() {
        let dir = temp_dir();
        let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
        store
            .create_dataset(
                "hot_length_iter",
                "data",
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                0,
            )
            .unwrap();
        let ds = store.open_dataset("hot_length_iter", "data").unwrap();
        // 20 records × 20012 bytes overflow the 256 KiB cap so entries 1..2
        // land in a sealed+compressed block (only compressed blocks fill hot cache).
        let data = vec![0xCDu8; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &data).unwrap();
        }

        let mut iter = ds.query_length_iter(1, 2).unwrap();
        assert_eq!(iter.next_entry().unwrap(), Some((1, 20_000)));

        test_hooks::reset_find_or_open_segment_calls();

        assert_eq!(iter.next_entry().unwrap(), Some((2, 20_000)));
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
    }

    #[test]
    fn lazy_length_iterator_does_not_retain_strong_fallback() {
        use crate::segment::data::test_hooks as data_hooks;

        let dir = temp_dir();
        let config = StoreConfig::builder().cache_max_memory(0).build();
        let mut store = Store::open(&dir, config).unwrap();
        store
            .create_dataset(
                "lazy_length_local",
                "data",
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                0,
            )
            .unwrap();
        let ds = store.open_dataset("lazy_length_local", "data").unwrap();
        let payload = vec![0xEFu8; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &payload).unwrap();
        }

        data_hooks::reset_decompressions();
        let lengths = ds
            .query_length_iter(1, 20)
            .unwrap()
            .collect_take(20)
            .unwrap();
        assert_eq!(lengths.len(), 20);
        assert_eq!(lengths[0], (1, 20_000));
        assert_eq!(lengths[19], (20, 20_000));
        // The first 13 records share one sealed block; lazy iterators get no
        // lock-scoped scratch, so each next call must decompress again.
        assert_eq!(data_hooks::decompressions(), 13);
    }
}
