//! QueryLengthIterator: lazy iteration for data lengths with HotBlockCache.

use crate::dataset::DataSet;
use crate::error::Result;
use crate::segment::OpenDataSegmentReader;
use crate::CompiledIndexFilter;

use super::hot_block::HotBlockCache;
use super::index_iter::IndexQueryIterator;

/// Public lazy iterator for data lengths returned by `DataSet::query_length_iter`.
///
/// A held segment closed between calls is not reopened by this iterator.
pub struct QueryLengthIterator {
    index_iter: IndexQueryIterator,
    hot_block: HotBlockCache,
    data_segment: Option<OpenDataSegmentReader>,
}

impl QueryLengthIterator {
    pub(crate) fn new(dataset: DataSet, start_ts: i64, end_ts: i64) -> Self {
        Self::new_with_index_filter(dataset, start_ts, end_ts, None)
    }

    pub(crate) fn new_with_index_filter(
        dataset: DataSet,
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
            data_segment: None,
        }
    }

    pub fn reverse(mut self) -> Self {
        self.index_iter = self.index_iter.reverse();
        self
    }

    pub fn skip(mut self, count: usize) -> Self {
        self.index_iter = self.index_iter.skip(count);
        self
    }

    pub fn next_entry(&mut self) -> Result<Option<(i64, u32)>> {
        // Seek and projection use the dataset iterator entry points.
        let Self {
            index_iter,
            hot_block,
            data_segment,
        } = self;
        index_iter.next_with(|dataset, entry| {
            #[cfg(test)]
            crate::query::test_hooks::record_projection_attempt();
            dataset.read_iter_length(entry, hot_block, data_segment)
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
    use crate::segment::test_hooks;
    use crate::util::ACTIVITY_START;
    use crate::{DataSet, Store, StoreConfig};
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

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

    fn open_iter_dataset(
        name: &str,
        data_segment_size: u64,
        index_segment_size: u64,
    ) -> (Store, DataSet) {
        let config = StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        let mut store = Store::open(temp_dir(), config).unwrap();
        let ds = store
            .create_dataset(name, "data", data_segment_size, index_segment_size, 6, 0, 0)
            .unwrap();
        (store, ds)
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
    fn hot_block_serves_local_length_hit_after_idle_closed_data_segment() {
        let (_store, ds) = open_iter_dataset("closed_hot_length", 64 * 1024 * 1024, 4096);
        let payload = vec![0xAB; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &payload).unwrap();
        }

        let mut iter = ds.query_length_iter(1, 2).unwrap();
        assert_eq!(iter.next_entry().unwrap(), Some((1, 20_000)));
        ds.idle_close_data_segments_for_test().unwrap();
        assert!(ds.data_segment_access_times_for_test().is_empty());
        test_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap(), Some((2, 20_000)));
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
        assert!(
            ds.data_segment_access_times_for_test().is_empty(),
            "local hot hit must not reopen or refresh the data segment"
        );
        assert_eq!(ds.read(2).unwrap(), Some((2, payload)));
    }

    #[test]
    fn lazy_length_iterator_same_raw_segment_skips_access_refresh() {
        let (_store, ds) = open_iter_dataset("raw_length_iter", 64 * 1024 * 1024, 4 * 1024 * 1024);
        for ts in 1..=3 {
            ds.write(ts, b"raw").unwrap();
        }
        let mut iter = ds.query_length_iter(1, 3).unwrap();

        let initial_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(initial_stale);
        assert_eq!(iter.next_entry().unwrap().unwrap(), (1, 3));
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(times.len(), 1);
        assert!(
            times[0].1 > initial_stale,
            "initial access refreshes timing"
        );

        let same_segment_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(same_segment_stale);
        test_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap().unwrap(), (2, 3));
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(
            times,
            vec![(times[0].0, same_segment_stale)],
            "same open raw data segment must not refresh access timing"
        );
    }

    #[test]
    fn lazy_length_iterator_refreshes_on_segment_switch_and_fresh_iterator_reopen() {
        let (_store, ds) = open_iter_dataset("switch_length_iter", 4096, 4096);
        let payload = vec![0x5Au8; 512];
        let mut boundary = None;
        for ts in 1..=20 {
            ds.write(ts, &payload).unwrap();
            if ds.inspect().unwrap().state.data_segments >= 2 {
                boundary = Some(ts);
                break;
            }
        }
        let boundary = boundary.expect("writes should roll to a second data segment");
        ds.write(boundary + 1, &payload).unwrap();
        ds.write(boundary + 2, &payload).unwrap();
        ds.write(boundary + 3, &payload).unwrap();
        assert_eq!(ds.inspect().unwrap().state.data_segments, 2);

        let mut iter = ds.query_length_iter(1, boundary + 3).unwrap();
        let initial_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(initial_stale);
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 1);
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(times.len(), 2);
        assert!(
            times[0].1 > initial_stale,
            "initial segment refreshes timing"
        );
        assert_eq!(times[1].1, initial_stale, "untouched segment stays stale");

        for ts in 2..boundary {
            let same_segment_stale = *ACTIVITY_START;
            ds.set_data_segment_last_access_for_test(same_segment_stale);
            assert_eq!(iter.next_entry().unwrap().unwrap().0, ts);
            let times = ds.data_segment_access_times_for_test();
            assert_eq!(
                times,
                vec![
                    (times[0].0, same_segment_stale),
                    (times[1].0, same_segment_stale),
                ],
                "same open segment must not refresh access timing"
            );
        }

        let switch_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(switch_stale);
        assert_eq!(iter.next_entry().unwrap().unwrap().0, boundary);
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(
            times[0].1, switch_stale,
            "old segment stays stale on switch"
        );
        assert!(
            times[1].1 > switch_stale,
            "switched segment refreshes timing"
        );

        let after_switch_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(after_switch_stale);
        assert_eq!(iter.next_entry().unwrap().unwrap().0, boundary + 1);
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(
            times,
            vec![
                (times[0].0, after_switch_stale),
                (times[1].0, after_switch_stale),
            ],
            "same open switched segment must not refresh access timing"
        );

        let offset = times[1].0;
        ds.idle_close_segments().unwrap();
        assert!(ds.data_segment_access_times_for_test().is_empty());
        assert!(matches!(
            iter.next_entry(),
            Err(crate::TmslError::MmapError(_))
        ));
        let mut iter = ds.query_length_iter(boundary + 2, boundary + 3).unwrap();
        let reopen_stale = *ACTIVITY_START;
        assert_eq!(iter.next_entry().unwrap().unwrap().0, boundary + 2);
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(times.len(), 1);
        assert_eq!(times[0].0, offset, "reopen uses the same segment offset");
        assert!(times[0].1 > reopen_stale, "reopen refreshes timing");

        let reopened_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(reopened_stale);
        test_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, boundary + 3);
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(
            times,
            vec![(times[0].0, reopened_stale)],
            "reopened same segment must not refresh timing"
        );
        assert!(iter.next_entry().unwrap().is_none(), "no gap after reopen");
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

    #[test]
    fn length_iterator_after_close_returns_none_for_empty_or_miss() {
        let (_store, ds) =
            open_iter_dataset("closed_length_iter", 64 * 1024 * 1024, 4 * 1024 * 1024);
        ds.write(10, b"a").unwrap();

        let mut done = ds.query_length_iter(10, 10).unwrap();
        assert_eq!(done.next_entry().unwrap(), Some((10, 1)));
        assert!(done.next_entry().unwrap().is_none());
        let mut empty = ds.query_length_iter(20, 10).unwrap();
        assert!(empty.next_entry().unwrap().is_none());
        let mut miss = ds.query_length_iter(-10, 5).unwrap();
        assert!(miss.next_entry().unwrap().is_none());

        ds.close().unwrap();
        assert!(done.next_entry().unwrap().is_none());
        assert!(empty.next_entry().unwrap().is_none());
        assert!(miss.next_entry().unwrap().is_none());
    }

    #[test]
    fn length_iterator_held_cursor_after_close_returns_retired_error() {
        let (_store, ds) =
            open_iter_dataset("closed_held_length_iter", 64 * 1024 * 1024, 4 * 1024 * 1024);
        ds.write(10, b"a").unwrap();
        ds.write(20, b"b").unwrap();

        let mut iter = ds.query_length_iter(10, 20).unwrap();
        assert_eq!(iter.next_entry().unwrap(), Some((10, 1)));

        ds.close().unwrap();
        let err = iter.next_entry().unwrap_err();
        assert!(err.to_string().contains("retired"), "err: {err}");
    }
}
