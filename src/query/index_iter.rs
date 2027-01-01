use crate::dataset::DataSet;
use crate::error::Result;
use crate::index::segment::IndexEntry;
use crate::index::IndexEntryPosition;
use crate::CompiledIndexFilter;

pub(crate) struct IndexQueryIterator {
    dataset: DataSet,
    start_ts: i64,
    end_ts: i64,
    cursor: Option<IndexEntryPosition>,
    direction: QueryDirection,
    pending_skip_low: usize,
    pending_skip_high: usize,
    index_filter: Option<CompiledIndexFilter>,
    done: bool,
    #[cfg(test)]
    raw_entries: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueryDirection {
    Forward,
    Reverse,
}

fn seek_query_entry_in_place(
    dataset: &DataSet,
    raw_entries: bool,
    start_ts: i64,
    end_ts: i64,
    cursor: &mut Option<IndexEntryPosition>,
    reverse: bool,
    index_filter: Option<&CompiledIndexFilter>,
) -> Result<Option<IndexEntry>> {
    #[cfg(test)]
    if raw_entries {
        return dataset.seek_query_index_entry_all_in_place(start_ts, end_ts, cursor, reverse);
    }
    #[cfg(not(test))]
    let _ = raw_entries;
    dataset.seek_query_index_entry_in_place(start_ts, end_ts, cursor, reverse, index_filter)
}

impl IndexQueryIterator {
    #[cfg(test)]
    pub(crate) fn new(dataset: DataSet, start_ts: i64, end_ts: i64) -> Self {
        let mut iter = Self::new_with_index_filter(dataset, start_ts, end_ts, None);
        iter.raw_entries = true;
        iter
    }

    pub(crate) fn new_with_index_filter(
        dataset: DataSet,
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
            done: start_ts > end_ts,
            #[cfg(test)]
            raw_entries: false,
        }
    }

    fn uses_raw_entries(&self) -> bool {
        #[cfg(test)]
        {
            self.raw_entries
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    pub(crate) fn is_reverse(&self) -> bool {
        matches!(self.direction, QueryDirection::Reverse)
    }

    pub(crate) fn reverse(mut self) -> Self {
        self.direction = match self.direction {
            QueryDirection::Forward => QueryDirection::Reverse,
            QueryDirection::Reverse => QueryDirection::Forward,
        };
        if let Some(position) = self.cursor.as_mut() {
            // Select from the other bound, but do not reopen the held segment.
            position.held_only = true;
        }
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
        self
    }

    #[cfg(test)]
    pub(crate) fn next_entry(&mut self) -> Result<Option<IndexEntry>> {
        self.next_with(|_dataset, entry| Ok(Some(*entry)))
    }

    /// Advance the scan and project one result through the dataset facade.
    ///
    /// Selection evaluates the filter. Projection uses the selected entry
    /// without consulting the index again.
    pub(crate) fn next_with<T>(
        &mut self,
        mut read: impl FnMut(&DataSet, &IndexEntry) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        if self.pending_skip_low > 0 || self.pending_skip_high > 0 {
            self.apply_pending_skips()?;
        }

        loop {
            if self.done {
                return Ok(None);
            }

            let reverse = matches!(self.direction, QueryDirection::Reverse);
            let raw_entries = self.uses_raw_entries();
            let next = seek_query_entry_in_place(
                &self.dataset,
                raw_entries,
                self.start_ts,
                self.end_ts,
                &mut self.cursor,
                reverse,
                self.index_filter.as_ref(),
            )?;

            let Some(entry) = next else {
                self.done = true;
                return Ok(None);
            };

            let entry_timestamp = entry.timestamp;
            match self.direction {
                QueryDirection::Forward => {
                    if let Some(next) = entry_timestamp.checked_add(1) {
                        self.start_ts = next;
                    } else {
                        self.done = true;
                    }
                }
                QueryDirection::Reverse => {
                    if let Some(previous) = entry_timestamp.checked_sub(1) {
                        self.end_ts = previous;
                    } else {
                        self.done = true;
                    }
                }
            }

            if let Some(value) = read(&self.dataset, &entry)? {
                return Ok(Some(value));
            }
        }
    }

    /// Consume a reverse iterator, projecting each batch after unlocking the index.
    pub(crate) fn collect_reverse_with<T>(
        mut self,
        mut read: impl FnMut(&DataSet, &IndexEntry) -> Result<Option<T>>,
    ) -> Result<Vec<T>> {
        const BATCH_SIZE: usize = 256;
        self.apply_pending_skips()?;
        let mut output = Vec::new();
        let mut entries = Vec::new();
        while !self.done && self.start_ts <= self.end_ts {
            let scan = self.dataset.fill_reverse_query_batch(
                self.start_ts,
                self.end_ts,
                &mut self.cursor,
                self.index_filter.as_ref(),
                &mut entries,
                BATCH_SIZE,
            );
            let last = entries.last().map(|entry| entry.timestamp);
            for entry in entries.drain(..) {
                if let Some(value) = read(&self.dataset, &entry)? {
                    output.push(value);
                }
            }
            // Preserve the order of payload and index errors seen by single-step readers.
            scan?;
            let Some(previous) = last.and_then(|ts| ts.checked_sub(1)) else {
                break;
            };
            self.end_ts = previous;
        }
        Ok(output)
    }

    /// Skip visible entries while reusing the established cursor segment.
    ///
    /// Same-direction advancement stays on the held segment handle, so an
    /// idle-closed mapping reports `MmapError` instead of reopening. Returns
    /// `false` when the range is exhausted.
    fn skip_visible_with_cursor(&mut self, count: usize, reverse: bool) -> Result<bool> {
        if count == 0 {
            return Ok(true);
        }
        let same_direction = matches!(
            (self.direction, reverse),
            (QueryDirection::Forward, false) | (QueryDirection::Reverse, true)
        );
        // An opposite-side skip must trim the far bound, not continue from the
        // near-side cursor. Keep the original cursor unchanged and pass a
        // held-only hint so the far segment reuses that open handle only when
        // the directory selects the same key.
        let mut opposite_cursor = if same_direction {
            None
        } else {
            self.cursor.clone().map(|mut position| {
                position.held_only = true;
                position
            })
        };
        let mut skipped = 0usize;
        loop {
            if self.start_ts > self.end_ts {
                self.done = true;
                break Ok(false);
            }
            let raw_entries = self.uses_raw_entries();
            let next = if same_direction {
                seek_query_entry_in_place(
                    &self.dataset,
                    raw_entries,
                    self.start_ts,
                    self.end_ts,
                    &mut self.cursor,
                    reverse,
                    self.index_filter.as_ref(),
                )?
            } else {
                seek_query_entry_in_place(
                    &self.dataset,
                    raw_entries,
                    self.start_ts,
                    self.end_ts,
                    &mut opposite_cursor,
                    reverse,
                    self.index_filter.as_ref(),
                )?
            };
            let Some(entry) = next else {
                self.done = true;
                break Ok(false);
            };
            let timestamp = entry.timestamp;
            let visible = !entry.is_filler();
            let next_bound = if reverse {
                match timestamp.checked_sub(1) {
                    Some(previous) => {
                        self.end_ts = previous;
                        true
                    }
                    None => false,
                }
            } else {
                match timestamp.checked_add(1) {
                    Some(next) => {
                        self.start_ts = next;
                        true
                    }
                    None => false,
                }
            };
            if !next_bound {
                self.done = true;
                break Ok(false);
            }
            if visible {
                skipped += 1;
                if skipped == count {
                    break Ok(true);
                }
            }
            if self.start_ts > self.end_ts {
                self.done = true;
                break Ok(false);
            }
        }
    }

    fn apply_pending_skips(&mut self) -> Result<()> {
        if self.done {
            self.pending_skip_low = 0;
            self.pending_skip_high = 0;
            return Ok(());
        }

        if self.pending_skip_low > 0 {
            let count = std::mem::take(&mut self.pending_skip_low);
            if self.cursor.is_some() {
                if !self.skip_visible_with_cursor(count, false)? {
                    self.pending_skip_high = 0;
                    return Ok(());
                }
            } else {
                let skipped = self.dataset.skip_query_index_entries(
                    self.start_ts,
                    self.end_ts,
                    count,
                    false,
                    self.index_filter.as_ref(),
                )?;
                match skipped {
                    Some(next_start) => {
                        self.start_ts = next_start;
                    }
                    None => {
                        self.done = true;
                        self.pending_skip_high = 0;
                        return Ok(());
                    }
                }
            }
        }

        if self.pending_skip_high > 0 {
            let count = std::mem::take(&mut self.pending_skip_high);
            if self.cursor.is_some() {
                let _ = self.skip_visible_with_cursor(count, true)?;
            } else {
                let skipped = self.dataset.skip_query_index_entries(
                    self.start_ts,
                    self.end_ts,
                    count,
                    true,
                    self.index_filter.as_ref(),
                )?;
                match skipped {
                    Some(next_end) => {
                        self.end_ts = next_end;
                    }
                    None => {
                        self.done = true;
                    }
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
    use crate::{Store, StoreConfig};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("timslite_index_query_iter_{nanos}"))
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

        let mut iter = IndexQueryIterator::new(ds.clone(), 10, 30);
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

    #[test]
    fn visible_iterator_skips_fillers_in_both_directions_and_on_skip() {
        let dir = temp_dir();
        let config = StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        let mut store = Store::open(&dir, config).unwrap();
        store
            .create_dataset("visible", "type", 64 * 1024 * 1024, 256, 6, 1, 0)
            .unwrap();
        let ds = store.open_dataset("visible", "type").unwrap();
        ds.write(10, b"ten").unwrap();
        ds.write(30, b"thirty").unwrap();
        ds.write(50, b"fifty").unwrap();

        let mut forward = IndexQueryIterator::new_with_index_filter(ds.clone(), 10, 50, None);
        let mut timestamps = Vec::new();
        while let Some(entry) = forward.next_entry().unwrap() {
            assert!(!entry.is_filler());
            timestamps.push(entry.timestamp);
        }
        assert_eq!(timestamps, vec![10, 30, 50]);

        let mut reverse =
            IndexQueryIterator::new_with_index_filter(ds.clone(), 10, 50, None).reverse();
        let mut reverse_timestamps = Vec::new();
        while let Some(entry) = reverse.next_entry().unwrap() {
            assert!(!entry.is_filler());
            reverse_timestamps.push(entry.timestamp);
        }
        assert_eq!(reverse_timestamps, vec![50, 30, 10]);

        let mut skipped =
            IndexQueryIterator::new_with_index_filter(ds.clone(), 10, 50, None).skip(1);
        assert_eq!(skipped.next_entry().unwrap().unwrap().timestamp, 30);
        assert_eq!(skipped.next_entry().unwrap().unwrap().timestamp, 50);
        assert!(skipped.next_entry().unwrap().is_none());

        let mut cursor = IndexQueryIterator::new_with_index_filter(ds.clone(), 10, 50, None);
        assert_eq!(cursor.next_entry().unwrap().unwrap().timestamp, 10);
        let mut skipped_cursor = cursor.skip(1);
        assert_eq!(skipped_cursor.next_entry().unwrap().unwrap().timestamp, 50);
        assert!(skipped_cursor.next_entry().unwrap().is_none());

        let mut reverse_cursor =
            IndexQueryIterator::new_with_index_filter(ds.clone(), 10, 50, None).reverse();
        assert_eq!(reverse_cursor.next_entry().unwrap().unwrap().timestamp, 50);
        let mut reverse_skipped_cursor = reverse_cursor.skip(1);
        assert_eq!(
            reverse_skipped_cursor
                .next_entry()
                .unwrap()
                .unwrap()
                .timestamp,
            10
        );
        assert!(reverse_skipped_cursor.next_entry().unwrap().is_none());

        for (start, end) in [(11, 29), (31, 49)] {
            assert!(
                IndexQueryIterator::new_with_index_filter(ds.clone(), start, end, None)
                    .next_entry()
                    .unwrap()
                    .is_none()
            );
            let mut filler_reverse =
                IndexQueryIterator::new_with_index_filter(ds.clone(), start, end, None).reverse();
            assert!(filler_reverse.next_entry().unwrap().is_none());
        }
    }

    fn multi_segment_dataset(name: &str) -> (Store, crate::DataSet) {
        let dir = temp_dir().join(name);
        let config = StoreConfig::builder()
            .enable_journal(false)
            .enable_background_thread(false)
            .build();
        let mut store = Store::open(&dir, config).unwrap();
        let index_segment_size =
            crate::header::INDEX_HEADER_SIZE + 2 * crate::INDEX_ENTRY_SIZE as u64;
        let ds = store
            .create_dataset_with_config(
                "multi",
                "data",
                Some(
                    crate::DataSetConfigBuilder::from_store(store.config())
                        .index_segment_size(index_segment_size)
                        .initial_index_segment_size(index_segment_size)
                        .index_reserved_size(0)
                        .index_continuous(1)
                        .data_segment_size(64 * 1024 * 1024),
                ),
            )
            .unwrap();
        for timestamp in 100..=105 {
            ds.write(timestamp, b"row").unwrap();
        }
        let inspect = ds.inspect().unwrap();
        assert!(
            inspect.state.index_segments > 1,
            "test requires multiple index segments, got {}",
            inspect.state.index_segments
        );
        (store, ds)
    }

    #[test]
    fn opposite_direction_skip_uses_far_bound_and_restores_forward_cursor() {
        let (_store, ds) = multi_segment_dataset("opposite_skip_forward");

        let mut iter = IndexQueryIterator::new(ds, 100, 105);
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 100);

        // Simulate a high-side skip while the cursor still points into the
        // first segment from forward iteration.
        iter.pending_skip_high = 1;
        let second = iter.next_entry().unwrap().unwrap();
        assert_eq!(second.timestamp, 101);

        let mut rest = Vec::new();
        while let Some(entry) = iter.next_entry().unwrap() {
            rest.push(entry.timestamp);
        }
        assert_eq!(rest, vec![102, 103, 104]);
    }

    #[test]
    fn opposite_direction_skip_uses_far_bound_and_restores_reverse_cursor() {
        let (_store, ds) = multi_segment_dataset("opposite_skip_reverse");

        let mut iter = IndexQueryIterator::new(ds, 100, 105).reverse();
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 105);

        // Simulate a low-side skip while the cursor points into the last
        // segment from reverse iteration.
        iter.pending_skip_low = 1;
        let second = iter.next_entry().unwrap().unwrap();
        assert_eq!(second.timestamp, 104);

        let mut rest = Vec::new();
        while let Some(entry) = iter.next_entry().unwrap() {
            rest.push(entry.timestamp);
        }
        assert_eq!(rest, vec![103, 102, 101]);
    }

    #[test]
    fn reversing_an_active_cursor_does_not_reopen_its_closed_segment() {
        let (_store, ds) = multi_segment_dataset("reverse_closed_cursor");
        let mut iter = IndexQueryIterator::new(ds.clone(), 100, 101);
        assert_eq!(iter.next_entry().unwrap().unwrap().timestamp, 100);
        ds.idle_close_segments().unwrap();

        assert!(matches!(
            iter.reverse().next_entry(),
            Err(crate::TmslError::MmapError(_))
        ));
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);
    }

    #[test]
    fn opposite_direction_skip_reuses_held_closed_segment_without_reopen() {
        let (_store, ds) = multi_segment_dataset("opposite_skip_closed_held");

        // Restrict the range to the first segment so the opposite-direction
        // target is the held segment itself.
        let mut iter = IndexQueryIterator::new(ds.clone(), 100, 101);
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 100);
        ds.idle_close_segments().unwrap();
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);

        iter.pending_skip_high = 1;
        let err = match iter.next_entry() {
            Err(err) => err,
            Ok(_) => panic!("closed held segment must return MmapError, not reopen"),
        };
        assert!(
            matches!(err, crate::TmslError::MmapError(ref msg) if msg == "index segment closed"),
            "err: {err}"
        );
    }

    #[test]
    fn same_direction_skip_after_cursor_reuses_held_segment() {
        let (_store, ds) = multi_segment_dataset("same_direction_skip_cursor");

        let mut iter = IndexQueryIterator::new(ds, 100, 105);
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 100);

        let mut skipped = iter.skip(1);
        let second = skipped.next_entry().unwrap().unwrap();
        assert_eq!(second.timestamp, 102);
        let mut rest = Vec::new();
        while let Some(entry) = skipped.next_entry().unwrap() {
            rest.push(entry.timestamp);
        }
        assert_eq!(rest, vec![103, 104, 105]);
    }

    #[test]
    fn same_direction_skip_after_reverse_cursor_reuses_held_segment() {
        let (_store, ds) = multi_segment_dataset("same_direction_skip_reverse_cursor");

        let mut iter = IndexQueryIterator::new(ds, 100, 105).reverse();
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 105);

        let mut skipped = iter.skip(1);
        let second = skipped.next_entry().unwrap().unwrap();
        assert_eq!(second.timestamp, 103);
        let mut rest = Vec::new();
        while let Some(entry) = skipped.next_entry().unwrap() {
            rest.push(entry.timestamp);
        }
        assert_eq!(rest, vec![102, 101, 100]);
    }

    #[test]
    fn same_direction_skip_after_reverse_cursor_does_not_reopen_closed_held_segment() {
        let (_store, ds) = multi_segment_dataset("same_direction_skip_reverse_closed");

        let mut iter = IndexQueryIterator::new(ds.clone(), 100, 105).reverse();
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 105);
        ds.idle_close_segments().unwrap();
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);

        let mut skipped = iter.skip(1);
        let err = match skipped.next_entry() {
            Err(err) => err,
            Ok(_) => panic!("closed held segment must return MmapError, not reopen"),
        };
        assert!(
            matches!(err, crate::TmslError::MmapError(ref msg) if msg == "index segment closed"),
            "err: {err}"
        );
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);
    }

    #[test]
    fn same_direction_skip_after_cursor_does_not_reopen_closed_held_segment() {
        let (_store, ds) = multi_segment_dataset("same_direction_skip_closed");

        let mut iter = IndexQueryIterator::new(ds.clone(), 100, 105);
        let first = iter.next_entry().unwrap().unwrap();
        assert_eq!(first.timestamp, 100);
        ds.idle_close_segments().unwrap();
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);

        let mut skipped = iter.skip(1);
        let err = match skipped.next_entry() {
            Err(err) => err,
            Ok(_) => panic!("closed held segment must return MmapError, not reopen"),
        };
        assert!(
            matches!(err, crate::TmslError::MmapError(ref msg) if msg == "index segment closed"),
            "err: {err}"
        );
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);
    }

    #[test]
    fn index_query_iterator_after_close_returns_none_for_empty_or_miss() {
        let dir = temp_dir();
        let config = StoreConfig::builder().enable_journal(false).build();
        let mut store = Store::open(&dir, config).unwrap();
        store
            .create_dataset("ds", "type", 64 * 1024 * 1024, 256, 6, 0, 0)
            .unwrap();
        let ds = store.open_dataset("ds", "type").unwrap();
        ds.write(10, b"ten").unwrap();

        let mut empty = IndexQueryIterator::new(ds.clone(), 20, 10);
        let mut done = IndexQueryIterator::new(ds.clone(), 10, 10);
        let mut miss = IndexQueryIterator::new(ds.clone(), -10, 5);
        assert_eq!(done.next_entry().unwrap().unwrap().timestamp, 10);
        assert!(done.next_entry().unwrap().is_none());
        assert!(empty.next_entry().unwrap().is_none());
        assert!(miss.next_entry().unwrap().is_none());

        ds.close().unwrap();
        assert!(empty.next_entry().unwrap().is_none());
        assert!(done.next_entry().unwrap().is_none());
        assert!(miss.next_entry().unwrap().is_none());
    }

    #[test]
    fn same_segment_iteration_reuses_reader_without_cursor_clones() {
        let (_store, ds) = multi_segment_dataset("same_segment_no_clone");
        let mut forward = IndexQueryIterator::new_with_index_filter(ds.clone(), 100, 101, None);
        crate::index::test_hooks::reset_cursor_clones();
        assert_eq!(forward.next_entry().unwrap().unwrap().timestamp, 100);
        assert_eq!(crate::index::test_hooks::cursor_directory_clones(), 0);
        assert_eq!(crate::index::test_hooks::cursor_reader_clones(), 0);
        assert_eq!(forward.next_entry().unwrap().unwrap().timestamp, 101);
        assert_eq!(crate::index::test_hooks::cursor_directory_clones(), 0);
        assert_eq!(crate::index::test_hooks::cursor_reader_clones(), 0);
        assert!(forward.next_entry().unwrap().is_none());
        assert_eq!(crate::index::test_hooks::cursor_reader_clones(), 0);

        let mut reverse =
            IndexQueryIterator::new_with_index_filter(ds.clone(), 100, 101, None).reverse();
        crate::index::test_hooks::reset_cursor_clones();
        assert_eq!(reverse.next_entry().unwrap().unwrap().timestamp, 101);
        assert_eq!(reverse.next_entry().unwrap().unwrap().timestamp, 100);
        assert_eq!(crate::index::test_hooks::cursor_directory_clones(), 0);
        assert_eq!(crate::index::test_hooks::cursor_reader_clones(), 0);
    }

    #[test]
    fn cross_segment_iteration_transfers_reader_without_cursor_clones() {
        let (_store, ds) = multi_segment_dataset("cross_segment_no_clone");
        let mut iter = IndexQueryIterator::new_with_index_filter(ds.clone(), 100, 105, None);
        crate::index::test_hooks::reset_cursor_clones();
        let mut timestamps = Vec::new();
        while let Some(entry) = iter.next_entry().unwrap() {
            timestamps.push(entry.timestamp);
        }
        assert_eq!(timestamps, vec![100, 101, 102, 103, 104, 105]);
        assert_eq!(crate::index::test_hooks::cursor_directory_clones(), 0);
        assert_eq!(crate::index::test_hooks::cursor_reader_clones(), 0);
    }

    #[test]
    fn same_segment_forward_advance_does_not_hold_guard_between_items() {
        let (_store, ds) = multi_segment_dataset("same_segment_no_guard");
        let mut iter = IndexQueryIterator::new_with_index_filter(ds.clone(), 100, 101, None);
        assert_eq!(iter.next_entry().unwrap().unwrap().timestamp, 100);
        ds.idle_close_segments().unwrap();
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);
        let err = match iter.next_entry() {
            Err(err) => err,
            Ok(_) => panic!("closed held segment must return MmapError, not reopen"),
        };
        assert!(
            matches!(err, crate::TmslError::MmapError(ref msg) if msg == "index segment closed"),
            "err: {err}"
        );
        assert_eq!(ds.inspect().unwrap().state.open_index_segments, 0);
    }

    #[test]
    fn index_query_iterator_held_cursor_after_close_returns_retired_error() {
        let (_store, ds) = multi_segment_dataset("held_retired");
        let mut iter = IndexQueryIterator::new(ds.clone(), 100, 105);
        assert_eq!(iter.next_entry().unwrap().unwrap().timestamp, 100);

        ds.close().unwrap();
        let err = iter.next_entry().unwrap_err();
        assert!(
            matches!(err, crate::TmslError::InvalidData(ref msg) if msg.contains("retired")),
            "err: {err}"
        );
    }
}
