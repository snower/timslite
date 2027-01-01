//! QueryIterator: lazy query iteration with HotBlockCache.

use crate::dataset::DataSet;
use crate::error::Result;
use crate::segment::OpenDataSegmentReader;
use crate::CompiledIndexFilter;

use super::hot_block::HotBlockCache;
use super::index_iter::IndexQueryIterator;

/// Public lazy query iterator backed by a Store-managed dataset.
///
/// A held segment closed between calls is not reopened by this iterator.
/// Start a new query to continue after a closed-mapping error.
pub struct QueryIterator {
    index_iter: IndexQueryIterator,
    hot_block: HotBlockCache,
    data_segment: Option<OpenDataSegmentReader>,
}

impl QueryIterator {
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

    pub fn next_entry(&mut self) -> Result<Option<(i64, Vec<u8>)>> {
        // Seek and projection use the dataset iterator entry points.
        let Self {
            index_iter,
            hot_block,
            data_segment,
        } = self;
        index_iter.next_with(|dataset, entry| {
            #[cfg(test)]
            crate::query::test_hooks::record_projection_attempt();
            dataset.read_iter_record(entry, hot_block, data_segment)
        })
    }

    pub fn collect_all(mut self) -> Result<Vec<(i64, Vec<u8>)>> {
        if self.index_iter.is_reverse() {
            let Self {
                index_iter,
                mut hot_block,
                mut data_segment,
            } = self;
            return index_iter.collect_reverse_with(|dataset, entry| {
                #[cfg(test)]
                crate::query::test_hooks::record_projection_attempt();
                dataset.read_iter_record(entry, &mut hot_block, &mut data_segment)
            });
        }
        let mut records = Vec::new();
        while let Some(record) = self.next_entry()? {
            records.push(record);
        }
        Ok(records)
    }

    pub fn collect_take(mut self, count: usize) -> Result<Vec<(i64, Vec<u8>)>> {
        let mut records = Vec::new();
        for _ in 0..count {
            let Some(record) = self.next_entry()? else {
                break;
            };
            records.push(record);
        }
        Ok(records)
    }
}

impl Iterator for QueryIterator {
    type Item = Result<(i64, Vec<u8>)>;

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
    use crate::util::ACTIVITY_START;
    use crate::{DataSet, Store, StoreConfig};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir() -> PathBuf {
        let root = std::env::temp_dir().join("timslite_query_iter_unit");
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
                "hot_iter",
                "data",
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                0,
            )
            .unwrap();
        let ds = store.open_dataset("hot_iter", "data").unwrap();
        // Records must overflow the 256 KiB block cap so entries 1..2 sit in a
        // sealed+compressed block (only compressed blocks use the hot cache).
        let data = vec![0xABu8; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &data).unwrap();
        }

        let mut iter = ds.query_iter(1, 2).unwrap();
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.0, 1);
        assert_eq!(first.1, data);

        test_hooks::reset_find_or_open_segment_calls();

        let second = iter.next_entry().unwrap().unwrap();
        assert_eq!(second.0, 2);
        assert_eq!(second.1, vec![0xABu8; 20_000]);
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
    }

    #[test]
    fn hot_block_serves_local_hit_after_idle_closed_data_segment() {
        let (_store, ds) = open_iter_dataset("closed_hot", 64 * 1024 * 1024, 4096);
        let payload = vec![0xAB; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &payload).unwrap();
        }

        let mut iter = ds.query_iter(1, 2).unwrap();
        assert_eq!(iter.next_entry().unwrap(), Some((1, payload.clone())));
        ds.idle_close_data_segments_for_test().unwrap();
        assert!(ds.data_segment_access_times_for_test().is_empty());
        test_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap(), Some((2, payload.clone())));
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
        assert!(
            ds.data_segment_access_times_for_test().is_empty(),
            "local hot hit must not reopen or refresh the data segment"
        );
        assert_eq!(ds.read(2).unwrap(), Some((2, payload)));
    }

    #[test]
    fn lazy_iterator_miss_on_idle_closed_data_segment_reports_mmap_error() {
        let (_store, ds) = open_iter_dataset("closed_miss", 64 * 1024 * 1024, 4096);
        for ts in 1..=3 {
            ds.write(ts, b"raw").unwrap();
        }
        let mut iter = ds.query_iter(1, 3).unwrap();
        assert_eq!(iter.next_entry().unwrap(), Some((1, b"raw".to_vec())));
        ds.idle_close_data_segments_for_test().unwrap();
        assert!(ds.data_segment_access_times_for_test().is_empty());
        test_hooks::reset_find_or_open_segment_calls();
        assert!(matches!(
            iter.next_entry(),
            Err(crate::TmslError::MmapError(_))
        ));
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
        assert!(ds.data_segment_access_times_for_test().is_empty());
    }

    #[test]
    fn lazy_iterator_same_raw_segment_skips_access_refresh() {
        let (_store, ds) = open_iter_dataset("raw_iter", 64 * 1024 * 1024, 4 * 1024 * 1024);
        for ts in 1..=3 {
            ds.write(ts, b"raw").unwrap();
        }
        let mut iter = ds.query_iter(1, 3).unwrap();

        let initial_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(initial_stale);
        assert_eq!(iter.next_entry().unwrap().unwrap(), (1, b"raw".to_vec()));
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(times.len(), 1);
        assert!(
            times[0].1 > initial_stale,
            "initial access refreshes timing"
        );

        let same_segment_stale = *ACTIVITY_START;
        ds.set_data_segment_last_access_for_test(same_segment_stale);
        test_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap().unwrap(), (2, b"raw".to_vec()));
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
        let times = ds.data_segment_access_times_for_test();
        assert_eq!(
            times,
            vec![(times[0].0, same_segment_stale)],
            "same open raw data segment must not refresh access timing"
        );
    }

    #[test]
    fn lazy_iterator_refreshes_on_segment_switch_and_fresh_iterator_reopen() {
        let (_store, ds) = open_iter_dataset("switch_iter", 4096, 4096);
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

        let mut iter = ds.query_iter(1, boundary + 3).unwrap();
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
        let mut iter = ds.query_iter(boundary + 2, boundary + 3).unwrap();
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
    fn lazy_iterator_keeps_weak_global_block_across_next() {
        use crate::segment::data::test_hooks as data_hooks;

        let dir = temp_dir();
        let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
        store
            .create_dataset(
                "lazy_global",
                "data",
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                0,
            )
            .unwrap();
        let ds = store.open_dataset("lazy_global", "data").unwrap();
        let payload = vec![0xCDu8; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &payload).unwrap();
        }

        data_hooks::reset_decompressions();
        let records = ds.query_iter(1, 20).unwrap().collect_all().unwrap();
        assert_eq!(records.len(), 20);
        assert_eq!(
            data_hooks::decompressions(),
            1,
            "weak global blocks stay reusable across lazy next calls"
        );
    }

    #[test]
    fn lazy_iterator_does_not_retain_strong_fallback() {
        use crate::segment::data::test_hooks as data_hooks;

        let dir = temp_dir();
        let config = StoreConfig::builder().cache_max_memory(0).build();
        let mut store = Store::open(&dir, config).unwrap();
        store
            .create_dataset(
                "lazy_local",
                "data",
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                0,
            )
            .unwrap();
        let ds = store.open_dataset("lazy_local", "data").unwrap();
        let payload = vec![0xEFu8; 20_000];
        for ts in 1..=20 {
            ds.write(ts, &payload).unwrap();
        }

        data_hooks::reset_decompressions();
        let records = ds.query_iter(1, 20).unwrap().collect_all().unwrap();
        assert_eq!(records.len(), 20);
        // The first 13 records share one sealed block; lazy iterators get no
        // lock-scoped scratch, so each next call must decompress again.
        assert_eq!(data_hooks::decompressions(), 13);
    }

    #[test]
    fn filtered_iterator_skips_and_rejects_before_projection() {
        use crate::query::test_hooks as query_hooks;
        use crate::{DataSetConfigBuilder, IndexFilterValue};

        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_iter_")
            .tempdir()
            .unwrap();
        let config = StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        let mut store = Store::open(dir.path(), config).unwrap();
        let ds = store
            .create_dataset_with_config(
                "filtered_iter",
                "data",
                Some(
                    DataSetConfigBuilder::from_store(store.config())
                        .index_data_size(4)
                        .index_continuous(1),
                ),
            )
            .unwrap();
        let bytes = |value: u32| value.to_le_bytes();
        ds.write_with_index_data(100, b"a", &bytes(10)).unwrap();
        ds.write_with_index_data(101, b"bb", &bytes(20)).unwrap();
        ds.write_with_index_data(102, b"ccc", &bytes(10)).unwrap();
        ds.write_with_index_data(103, b"dddd", &bytes(20)).unwrap();
        let filter = ds
            .compile_index_filter(&vec![("<I0".to_string(), IndexFilterValue::U64(10))])
            .unwrap();

        query_hooks::reset_projection_attempts();
        let skipped = ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(skipped, vec![(102, b"ccc".to_vec())]);
        // Only the returned match is projected; the skipped match is not.
        assert_eq!(query_hooks::projection_attempts(), 1);

        query_hooks::reset_projection_attempts();
        let reverse_skipped = ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .reverse()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(reverse_skipped, vec![(100, b"a".to_vec())]);
        assert_eq!(query_hooks::projection_attempts(), 1);

        query_hooks::reset_projection_attempts();
        let skipped_lengths = ds
            .query_length_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(skipped_lengths, vec![(102, 3u32)]);
        assert_eq!(query_hooks::projection_attempts(), 1);

        let rejected = ds
            .compile_index_filter(&vec![("<I0".to_string(), IndexFilterValue::U64(999))])
            .unwrap();
        query_hooks::reset_projection_attempts();
        assert!(ds
            .query_iter_with_index_filter(100, 103, &rejected)
            .unwrap()
            .collect_all()
            .unwrap()
            .is_empty());
        assert_eq!(query_hooks::projection_attempts(), 0);
    }

    #[test]
    fn filtered_iterator_projects_once_per_match_through_hot_cache() {
        use crate::query::test_hooks as query_hooks;
        use crate::{DataSetConfigBuilder, IndexFilterValue};

        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_hot_iter_")
            .tempdir()
            .unwrap();
        let config = StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        let mut store = Store::open(dir.path(), config).unwrap();
        let ds = store
            .create_dataset_with_config(
                "filtered_hot_iter",
                "data",
                Some(
                    DataSetConfigBuilder::from_store(store.config())
                        .index_data_size(1)
                        .index_continuous(1),
                ),
            )
            .unwrap();
        let data = vec![0xABu8; 20_000];
        for ts in 1..=20u8 {
            ds.write_with_index_data(ts as i64, &data, &[ts]).unwrap();
        }
        let filter = ds
            .compile_index_filter(&vec![(
                "<B0".to_string(),
                IndexFilterValue::Object(vec![(
                    "$in".to_string(),
                    IndexFilterValue::Array(vec![
                        IndexFilterValue::U64(1),
                        IndexFilterValue::U64(2),
                    ]),
                )]),
            )])
            .unwrap();

        query_hooks::reset_projection_attempts();
        let mut iter = ds.query_iter_with_index_filter(1, 20, &filter).unwrap();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 1);
        assert_eq!(query_hooks::projection_attempts(), 1);

        test_hooks::reset_find_or_open_segment_calls();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 2);
        assert_eq!(query_hooks::projection_attempts(), 2);
        // The second match is projected from the hot block cache.
        assert_eq!(test_hooks::find_or_open_segment_calls(), 0);
        assert!(iter.next_entry().unwrap().is_none());
    }

    // ── Lane D regression (unique tempdir; safe to run standalone) ──

    #[test]
    fn iterator_skips_fillers_deletes_and_honors_reverse_and_skip() {
        let dir = tempfile::Builder::new()
            .prefix("timslite_lane_d_iter_")
            .tempdir()
            .unwrap();
        let config = StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        let mut store = Store::open(dir.path(), config).unwrap();
        let ds = store
            .create_dataset("iter_stream", "data", 64 * 1024 * 1024, 256, 6, 1, 0)
            .unwrap();
        ds.write(10, b"a").unwrap();
        ds.write(20, b"bb").unwrap();
        ds.write(30, b"ccc").unwrap();
        ds.delete(20).unwrap();

        let forward = ds.query_iter(10, 30).unwrap().collect_all().unwrap();
        assert_eq!(
            forward.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![10, 30]
        );

        let reversed = ds
            .query_iter(10, 30)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap();
        assert_eq!(
            reversed.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![30, 10]
        );

        let skipped = ds
            .query_iter(10, 30)
            .unwrap()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(
            skipped.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![30]
        );

        // Length iterator shares the merged seek+read lock path.
        let lengths = ds.query_length_iter(10, 30).unwrap().collect_all().unwrap();
        assert_eq!(lengths, vec![(10, 1u32), (30, 3u32)]);

        // Retention clamps the iterator range at creation time.
        let retained = store
            .create_dataset("iter_stream", "retained", 64 * 1024 * 1024, 256, 6, 1, 50)
            .unwrap();
        retained.write(100, b"a").unwrap();
        retained.write(200, b"b").unwrap();
        let visible = retained.query_iter(0, 200).unwrap().collect_all().unwrap();
        assert_eq!(
            visible.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![200]
        );
        assert!(retained
            .query_iter(0, 199)
            .unwrap()
            .collect_all()
            .unwrap()
            .is_empty());

        // Negative and i64-boundary timestamps survive the cursor advance.
        let bounds = store
            .create_dataset("iter_stream", "bounds", 64 * 1024 * 1024, 256, 6, 0, 0)
            .unwrap();
        bounds.write(-5, b"neg").unwrap();
        bounds.write(0, b"zero").unwrap();
        bounds.write(i64::MAX - 1, b"max").unwrap();
        let negatives = bounds.query_iter(-5, 0).unwrap().collect_all().unwrap();
        assert_eq!(
            negatives.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![-5, 0]
        );
        let over_max = bounds
            .query_iter(i64::MAX - 2, i64::MAX)
            .unwrap()
            .collect_all()
            .unwrap();
        assert_eq!(
            over_max.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![i64::MAX - 1]
        );
    }

    #[test]
    fn iterator_after_close_returns_none_for_empty_or_miss() {
        let (_store, ds) = open_iter_dataset("closed_iter", 64 * 1024 * 1024, 4 * 1024 * 1024);
        ds.write(10, b"a").unwrap();

        let mut done = ds.query_iter(10, 10).unwrap();
        assert_eq!(done.next_entry().unwrap().unwrap().0, 10);
        assert!(done.next_entry().unwrap().is_none());
        let mut empty = ds.query_iter(20, 10).unwrap();
        assert!(empty.next_entry().unwrap().is_none());
        let mut miss = ds.query_iter(-10, 5).unwrap();
        assert!(miss.next_entry().unwrap().is_none());

        ds.close().unwrap();
        assert!(done.next_entry().unwrap().is_none());
        assert!(empty.next_entry().unwrap().is_none());
        assert!(miss.next_entry().unwrap().is_none());
    }

    #[test]
    fn iterator_held_cursor_after_close_returns_retired_error() {
        let (_store, ds) = open_iter_dataset("closed_held_iter", 64 * 1024 * 1024, 4 * 1024 * 1024);
        ds.write(10, b"a").unwrap();
        ds.write(20, b"b").unwrap();

        let mut iter = ds.query_iter(10, 20).unwrap();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 10);

        ds.close().unwrap();
        let err = iter.next_entry().unwrap_err();
        assert!(err.to_string().contains("retired"), "err: {err}");
    }

    #[test]
    fn reverse_collect_all_uses_bounded_sparse_index_probes() {
        use crate::index::test_hooks as index_hooks;

        let (_store, ds) =
            open_iter_dataset("reverse_batch_probes", 64 * 1024 * 1024, 4 * 1024 * 1024);
        for ts in 100..140 {
            ds.write(ts, b"row").unwrap();
        }
        assert_eq!(ds.inspect().unwrap().state.index_segments, 1);

        index_hooks::reset_index_bound_searches();
        let records = ds
            .query_iter(100, 139)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap();
        let timestamps: Vec<i64> = records.iter().map(|(ts, _)| *ts).collect();
        assert_eq!(timestamps, (100..140).rev().collect::<Vec<_>>());
        assert_eq!(index_hooks::index_bound_searches(), 2);
    }

    #[test]
    fn reverse_collect_all_rejects_an_idle_closed_held_index_segment() {
        let (_store, ds) = open_iter_dataset("reverse_closed_batch", 4 * 1024 * 1024, 4096);
        for ts in 1..=4 {
            ds.write(ts, b"row").unwrap();
        }
        let mut iter = ds.query_iter(1, 4).unwrap().reverse();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 4);
        ds.idle_close_segments().unwrap();
        assert!(matches!(
            iter.collect_all(),
            Err(crate::TmslError::MmapError(message)) if message == "index segment closed"
        ));
    }

    #[test]
    fn iterator_uses_retention_bound_from_creation_across_watermark_advance() {
        let dir = tempfile::Builder::new()
            .prefix("timslite_iter_retention_bound_")
            .tempdir()
            .unwrap();
        let config = StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        let mut store = Store::open(dir.path(), config).unwrap();
        let ds = store
            .create_dataset(
                "iter_retention",
                "data",
                64 * 1024 * 1024,
                4 * 1024 * 1024,
                6,
                0,
                50,
            )
            .unwrap();
        ds.write(100, b"a").unwrap();
        ds.write(160, b"b").unwrap();
        ds.write(200, b"c").unwrap();

        // Threshold at creation is 200 - 50 = 150, so 160 and 200 are visible.
        let forward = ds.query_iter(0, 200).unwrap();
        let reverse = ds.query_iter(0, 200).unwrap().reverse();
        let skipped = ds.query_iter(0, 200).unwrap().skip(1);
        let reverse_skipped = ds.query_iter(0, 200).unwrap().reverse().skip(1);
        let lengths = ds.query_length_iter(0, 200).unwrap();

        // Advancing the watermark must not re-clamp existing iterators.
        ds.write(1000, b"d").unwrap();

        assert_eq!(
            forward.collect_all().unwrap(),
            vec![(160, b"b".to_vec()), (200, b"c".to_vec())]
        );
        assert_eq!(
            reverse.collect_all().unwrap(),
            vec![(200, b"c".to_vec()), (160, b"b".to_vec())]
        );
        assert_eq!(skipped.collect_all().unwrap(), vec![(200, b"c".to_vec())]);
        assert_eq!(
            reverse_skipped.collect_all().unwrap(),
            vec![(160, b"b".to_vec())]
        );
        assert_eq!(
            lengths.collect_all().unwrap(),
            vec![(160, 1u32), (200, 1u32)]
        );
    }
}
