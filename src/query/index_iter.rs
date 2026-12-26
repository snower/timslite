use crate::dataset::DataSetInner;
use crate::error::{Result, TmslError};
use crate::index::segment::IndexEntry;
use crate::index::IndexEntryPosition;
use crate::CompiledIndexFilter;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

const INDEX_PREFETCH_WINDOW: usize = 64;

pub(crate) struct IndexQueryIterator {
    dataset: Arc<Mutex<DataSetInner>>,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<IndexEntryPosition>,
    direction: QueryDirection,
    pending_skip_low: usize,
    pending_skip_high: usize,
    index_filter: Option<CompiledIndexFilter>,
    window: VecDeque<(IndexEntryPosition, IndexEntry)>,
    done: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueryDirection {
    Forward,
    Reverse,
}

impl IndexQueryIterator {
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
            dataset,
            start_ts,
            end_ts,
            cursor: None,
            direction: QueryDirection::Forward,
            pending_skip_low: 0,
            pending_skip_high: 0,
            index_filter,
            window: VecDeque::new(),
            done: start_ts > end_ts,
        }
    }

    pub(crate) fn reverse(mut self) -> Self {
        self.direction = match self.direction {
            QueryDirection::Forward => QueryDirection::Reverse,
            QueryDirection::Reverse => QueryDirection::Forward,
        };
        self.cursor = None;
        self.window.clear();
        self
    }

    pub(crate) fn skip(mut self, count: usize) -> Self {
        match self.direction {
            QueryDirection::Forward => {
                self.pending_skip_low = self.pending_skip_low.saturating_add(count);
            }
            QueryDirection::Reverse => {
                self.pending_skip_high = self.pending_skip_high.saturating_add(count);
            }
        }
        self.cursor = None;
        self.window.clear();
        self
    }

    pub(crate) fn next_entry(&mut self) -> Result<Option<IndexEntry>> {
        self.next_with(|_inner, entry| Ok(Some(*entry)))
    }

    /// Advance the scan and read one result while holding the dataset lock once.
    ///
    /// Index seek and record read share the same lock acquisition, and filler
    /// entries are skipped inside the loop instead of re-locking per filler.
    pub(crate) fn next_with<T>(
        &mut self,
        mut read: impl FnMut(&mut DataSetInner, &IndexEntry) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let dataset = Arc::clone(&self.dataset);
        let mut inner = dataset
            .lock()
            .map_err(|_| TmslError::InvalidData("dataset mutex poisoned".into()))?;

        if !self.done {
            inner.ensure_open()?;
        }
        self.apply_pending_skips_locked(&mut inner)?;

        loop {
            if self.done {
                return Ok(None);
            }

            if self.window.is_empty() {
                self.refill_window_locked(&mut inner)?;
                if self.done {
                    return Ok(None);
                }
            }

            let Some((cursor, entry)) = self.window.pop_front() else {
                continue;
            };

            self.cursor = Some(cursor);
            match self.direction {
                QueryDirection::Forward => {
                    if let Some(next) = entry.timestamp.checked_add(1) {
                        self.start_ts = next;
                    } else {
                        self.done = true;
                    }
                }
                QueryDirection::Reverse => {
                    if let Some(previous) = entry.timestamp.checked_sub(1) {
                        self.end_ts = previous;
                    } else {
                        self.done = true;
                    }
                }
            }

            if let Some(value) = read(&mut inner, &entry)? {
                return Ok(Some(value));
            }
        }
    }

    fn refill_window_locked(&mut self, inner: &mut DataSetInner) -> Result<()> {
        self.window.clear();
        let next = match (self.direction, self.index_filter.as_ref()) {
            (QueryDirection::Forward, Some(filter)) => inner
                .next_filtered_query_index_entry_from_position(
                    self.start_ts,
                    self.end_ts,
                    self.cursor,
                    filter,
                )?,
            (QueryDirection::Reverse, Some(filter)) => inner
                .previous_filtered_query_index_entry_from_position(
                    self.start_ts,
                    self.end_ts,
                    self.cursor,
                    filter,
                )?,
            (QueryDirection::Forward, None) => inner.next_query_index_entry_from_position(
                self.start_ts,
                self.end_ts,
                self.cursor,
            )?,
            (QueryDirection::Reverse, None) => inner.previous_query_index_entry_from_position(
                self.start_ts,
                self.end_ts,
                self.cursor,
            )?,
        };

        let Some((cursor, entry)) = next else {
            self.done = true;
            return Ok(());
        };

        let at_range_bound = match self.direction {
            QueryDirection::Forward => entry.timestamp == self.end_ts,
            QueryDirection::Reverse => entry.timestamp == self.start_ts,
        };
        let forward = self.direction == QueryDirection::Forward;
        let start_ts = self.start_ts;
        let end_ts = self.end_ts;
        self.window.push_back((cursor, entry));
        if at_range_bound {
            return Ok(());
        }

        let index_filter = self.index_filter.as_ref();
        inner.prefetch_query_index_entries_from_position(
            &cursor,
            start_ts..=end_ts,
            forward,
            index_filter,
            INDEX_PREFETCH_WINDOW - 1,
            &mut self.window,
        );
        Ok(())
    }

    fn apply_pending_skips_locked(&mut self, inner: &mut DataSetInner) -> Result<()> {
        if self.done {
            self.pending_skip_low = 0;
            self.pending_skip_high = 0;
            return Ok(());
        }

        if self.pending_skip_low > 0 || self.pending_skip_high > 0 {
            self.window.clear();
        }

        if self.pending_skip_low > 0 {
            let count = std::mem::take(&mut self.pending_skip_low);
            let skipped = match self.index_filter.as_ref() {
                Some(filter) => inner.skip_query_index_entries_forward_filtered(
                    self.start_ts,
                    self.end_ts,
                    count,
                    filter,
                )?,
                None => {
                    inner.skip_query_index_entries_forward(self.start_ts, self.end_ts, count)?
                }
            };
            match skipped {
                Some(next_start) => {
                    self.start_ts = next_start;
                    self.cursor = None;
                }
                None => {
                    self.done = true;
                    self.pending_skip_high = 0;
                    return Ok(());
                }
            }
        }

        if self.pending_skip_high > 0 {
            let count = std::mem::take(&mut self.pending_skip_high);
            let skipped = match self.index_filter.as_ref() {
                Some(filter) => inner.skip_query_index_entries_reverse_filtered(
                    self.start_ts,
                    self.end_ts,
                    count,
                    filter,
                )?,
                None => {
                    inner.skip_query_index_entries_reverse(self.start_ts, self.end_ts, count)?
                }
            };
            match skipped {
                Some(next_end) => {
                    self.end_ts = next_end;
                    self.cursor = None;
                }
                None => {
                    self.done = true;
                }
            }
        }

        if self.start_ts > self.end_ts {
            self.done = true;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::IndexQueryIterator;
    use crate::{DataSet, DataSetConfigBuilder, IndexFilterValue, Store, StoreConfig};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("timslite_index_query_iter_{nanos}"))
    }

    fn reset_lookups(ds: &DataSet) {
        let inner = ds.inner_arc();
        let mut inner = inner.lock().unwrap();
        inner.reset_query_index_cursor_lookups();
    }

    fn cursor_lookups(ds: &DataSet) -> usize {
        let inner = ds.inner_arc();
        let inner = inner.lock().unwrap();
        inner.query_index_cursor_lookups()
    }

    fn open_config() -> StoreConfig {
        StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build()
    }

    fn create_large_index_dataset(
        store: &mut Store,
        config: &StoreConfig,
        name: &str,
        continuous: u8,
    ) -> DataSet {
        let builder = DataSetConfigBuilder::from_store(config)
            .index_continuous(continuous)
            .index_segment_size(4 * 1024 * 1024)
            .initial_index_segment_size(4 * 1024 * 1024);
        store
            .create_dataset_with_config(name, "type", Some(builder))
            .unwrap()
    }

    #[test]
    fn index_query_iterator_prefetches_window_and_amortizes_lookups() {
        let config = open_config();
        for continuous in [0u8, 1] {
            let dir = tempfile::Builder::new()
                .prefix("timslite_index_query_iter_window_")
                .tempdir()
                .unwrap();
            let mut store = Store::open(dir.path(), config.clone()).unwrap();
            let ds = create_large_index_dataset(&mut store, &config, "ds", continuous);
            for ts in 1..=200 {
                ds.write(ts, b"value").unwrap();
            }

            reset_lookups(&ds);
            let records = ds.query_iter(1, 200).unwrap().collect_all().unwrap();
            assert_eq!(records.len(), 200, "continuous={continuous}");
            for (index, (timestamp, data)) in records.iter().enumerate() {
                assert_eq!(*timestamp, index as i64 + 1, "continuous={continuous}");
                assert_eq!(data.as_slice(), b"value", "continuous={continuous}");
            }
            assert_eq!(
                cursor_lookups(&ds),
                8,
                "200 records over 64-entry windows must amortize segment lookups, continuous={continuous}"
            );

            reset_lookups(&ds);
            let lengths = ds.query_length_iter(1, 200).unwrap().collect_all().unwrap();
            assert_eq!(lengths.len(), 200, "continuous={continuous}");
            for (index, (timestamp, length)) in lengths.iter().enumerate() {
                assert_eq!(*timestamp, index as i64 + 1, "continuous={continuous}");
                assert_eq!(*length, 5, "continuous={continuous}");
            }
            assert_eq!(
                cursor_lookups(&ds),
                8,
                "length iterator must share the prefetch window, continuous={continuous}"
            );

            reset_lookups(&ds);
            let reverse = ds
                .query_iter(1, 200)
                .unwrap()
                .reverse()
                .collect_all()
                .unwrap();
            let reverse_timestamps: Vec<i64> = reverse
                .into_iter()
                .map(|(timestamp, _)| timestamp)
                .collect();
            assert_eq!(
                reverse_timestamps,
                (1..=200i64).rev().collect::<Vec<_>>(),
                "continuous={continuous}"
            );
            assert_eq!(
                cursor_lookups(&ds),
                8,
                "reverse scan must amortize segment lookups, continuous={continuous}"
            );
        }
    }

    #[test]
    fn index_query_iterator_multi_window_handles_segment_boundaries() {
        let config = open_config();
        let stride = crate::config::index_entry_stride(0).unwrap() as u64;
        let index_segment_size = crate::INDEX_HEADER_SIZE + stride * 7;
        let dir = tempfile::Builder::new()
            .prefix("timslite_index_query_iter_segments_")
            .tempdir()
            .unwrap();
        let mut store = Store::open(dir.path(), config.clone()).unwrap();
        let builder = DataSetConfigBuilder::from_store(&config)
            .index_continuous(0)
            .index_reserved_size(0)
            .index_segment_size(index_segment_size)
            .initial_index_segment_size(index_segment_size);
        let ds = store
            .create_dataset_with_config("ds", "type", Some(builder))
            .unwrap();
        for ts in 1..=200 {
            ds.write(ts, b"x").unwrap();
        }

        reset_lookups(&ds);
        let forward = ds.query_iter(1, 200).unwrap().collect_all().unwrap();
        assert_eq!(
            forward
                .iter()
                .map(|(timestamp, _)| *timestamp)
                .collect::<Vec<_>>(),
            (1..=200i64).collect::<Vec<_>>()
        );
        let forward_lookups = cursor_lookups(&ds);
        assert!(
            forward_lookups < 100,
            "prefetch must reduce cross-segment lookups, got {forward_lookups}"
        );

        reset_lookups(&ds);
        let reverse = ds
            .query_iter(1, 200)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap();
        assert_eq!(
            reverse
                .iter()
                .map(|(timestamp, _)| *timestamp)
                .collect::<Vec<_>>(),
            (1..=200i64).rev().collect::<Vec<_>>()
        );
        let reverse_lookups = cursor_lookups(&ds);
        assert!(
            reverse_lookups < 100,
            "reverse prefetch must reduce cross-segment lookups, got {reverse_lookups}"
        );

        reset_lookups(&ds);
        let lengths = ds.query_length_iter(1, 200).unwrap().collect_all().unwrap();
        assert_eq!(lengths.len(), 200);
        let length_lookups = cursor_lookups(&ds);
        assert!(
            length_lookups < 100,
            "length iterator prefetch must reduce cross-segment lookups, got {length_lookups}"
        );
    }

    #[test]
    fn index_query_iterator_filtered_prefetch_matches_and_lookups() {
        let config = open_config();
        for continuous in [0u8, 1] {
            let dir = tempfile::Builder::new()
                .prefix("timslite_index_query_iter_filtered_")
                .tempdir()
                .unwrap();
            let mut store = Store::open(dir.path(), config.clone()).unwrap();
            let builder = DataSetConfigBuilder::from_store(&config)
                .index_data_size(4)
                .index_continuous(continuous)
                .index_segment_size(4 * 1024 * 1024)
                .initial_index_segment_size(4 * 1024 * 1024);
            let ds = store
                .create_dataset_with_config("ds", "type", Some(builder))
                .unwrap();
            for ts in 1..=200 {
                let value = (ts % 3) as u32;
                ds.write_with_index_data(ts, b"x", &value.to_le_bytes())
                    .unwrap();
            }
            let filter = ds
                .compile_index_filter(&vec![("<I0".to_string(), IndexFilterValue::U64(0))])
                .unwrap();
            let expected: Vec<(i64, Vec<u8>)> = (1..=200i64)
                .filter(|ts| ts % 3 == 0)
                .map(|ts| (ts, b"x".to_vec()))
                .collect();

            reset_lookups(&ds);
            let records = ds
                .query_iter_with_index_filter(1, 200, &filter)
                .unwrap()
                .collect_all()
                .unwrap();
            assert_eq!(records, expected, "continuous={continuous}");
            let forward_lookups = cursor_lookups(&ds);
            assert!(
                forward_lookups <= 8,
                "filtered prefetch scans bounded physical slots, continuous={continuous}, lookups={forward_lookups}"
            );

            reset_lookups(&ds);
            let reverse = ds
                .query_iter_with_index_filter(1, 200, &filter)
                .unwrap()
                .reverse()
                .collect_all()
                .unwrap();
            assert_eq!(
                reverse,
                expected.iter().rev().cloned().collect::<Vec<_>>(),
                "continuous={continuous}"
            );
            let reverse_lookups = cursor_lookups(&ds);
            assert!(
                reverse_lookups <= 8,
                "reverse filtered prefetch, continuous={continuous}, lookups={reverse_lookups}"
            );

            reset_lookups(&ds);
            let lengths = ds
                .query_length_iter_with_index_filter(1, 200, &filter)
                .unwrap()
                .collect_all()
                .unwrap();
            assert_eq!(
                lengths,
                expected
                    .iter()
                    .map(|(timestamp, _)| (*timestamp, 1u32))
                    .collect::<Vec<_>>(),
                "continuous={continuous}"
            );
            let length_lookups = cursor_lookups(&ds);
            assert!(
                length_lookups <= 8,
                "filtered length prefetch, continuous={continuous}, lookups={length_lookups}"
            );
        }
    }

    #[test]
    fn index_query_iterator_direction_and_skip_discard_window() {
        let config = open_config();
        let dir = tempfile::Builder::new()
            .prefix("timslite_index_query_iter_direction_")
            .tempdir()
            .unwrap();
        let mut store = Store::open(dir.path(), config.clone()).unwrap();
        let ds = create_large_index_dataset(&mut store, &config, "ds", 0);
        for ts in 1..=200 {
            ds.write(ts, b"x").unwrap();
        }

        let mut iter = ds.query_iter(1, 200).unwrap();
        for expected in 1..=3 {
            assert_eq!(iter.next_entry().unwrap().unwrap().0, expected);
        }
        let reversed = iter.reverse().collect_all().unwrap();
        assert_eq!(
            reversed
                .iter()
                .map(|(timestamp, _)| *timestamp)
                .collect::<Vec<_>>(),
            (4..=200i64).rev().collect::<Vec<_>>()
        );

        let mut iter = ds.query_iter(1, 200).unwrap();
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 1);
        assert_eq!(iter.next_entry().unwrap().unwrap().0, 2);
        let mut skipped = iter.skip(10);
        assert_eq!(skipped.next_entry().unwrap().unwrap().0, 13);
        let rest = skipped.collect_all().unwrap();
        assert_eq!(
            rest.iter()
                .map(|(timestamp, _)| *timestamp)
                .collect::<Vec<_>>(),
            (14..=200i64).collect::<Vec<_>>()
        );
    }

    #[test]
    fn index_query_iterator_checks_closed_with_prefetched_window() {
        let config = open_config();
        let dir = tempfile::Builder::new()
            .prefix("timslite_index_query_iter_closed_")
            .tempdir()
            .unwrap();
        let mut store = Store::open(dir.path(), config.clone()).unwrap();
        let ds = create_large_index_dataset(&mut store, &config, "ds", 0);
        for ts in 1..=100 {
            ds.write(ts, b"x").unwrap();
        }
        let mut records = ds.query_iter(1, 100).unwrap();
        let mut lengths = ds.query_length_iter(1, 100).unwrap();
        assert_eq!(records.next_entry().unwrap().unwrap().0, 1);
        assert_eq!(lengths.next_entry().unwrap().unwrap().0, 1);
        ds.close().unwrap();
        let records_err = records.next_entry().unwrap_err();
        assert!(
            format!("{records_err}").contains("closed"),
            "unexpected error: {records_err}"
        );
        let lengths_err = lengths.next_entry().unwrap_err();
        assert!(
            format!("{lengths_err}").contains("closed"),
            "unexpected error: {lengths_err}"
        );
    }

    #[test]
    fn index_query_iterator_advances_across_segments_and_fillers() {
        let dir = temp_dir();
        let config = StoreConfig::builder().enable_journal(false).build();
        let mut store = Store::open(&dir, config).unwrap();
        store
            .create_dataset("ds", "type", 64 * 1024 * 1024, 256, 6, 1, 0)
            .unwrap();
        let ds = store.open_dataset("ds", "type").unwrap();

        ds.write(10, b"ten").unwrap();
        ds.write(30, b"thirty").unwrap();

        let mut iter = IndexQueryIterator::new(ds.inner_arc(), 10, 30);
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 10);
        assert!(!first.is_filler());

        let filler = iter.next_entry().unwrap().unwrap();
        assert_eq!(filler.timestamp, 11);
        assert!(filler.is_filler());

        let mut last = filler;
        while last.timestamp < 30 {
            last = iter.next_entry().unwrap().unwrap();
        }
        assert_eq!(last.timestamp, 30);
        assert!(!last.is_filler());
        assert!(iter.next_entry().unwrap().is_none());
    }
}
