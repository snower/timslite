//! Public dataset index-filter query integration tests.

use timslite::{
    DataSet, DataSetConfigBuilder, IndexFilter, IndexFilterValue, Store, StoreConfig, TmslError,
};

fn open_store(dir: &tempfile::TempDir) -> Store {
    let config = StoreConfig::builder()
        .enable_journal(false)
        .enable_background_thread(false)
        .build();
    Store::open(dir.path(), config).unwrap()
}

fn create_dataset(
    store: &mut Store,
    name: &str,
    index_continuous: u8,
    index_data_size: u32,
    retention_window: u64,
) -> DataSet {
    let config = DataSetConfigBuilder::from_store(store.config())
        .index_continuous(index_continuous)
        .index_data_size(index_data_size)
        .retention_window(retention_window);
    store
        .create_dataset_with_config(name, "data", Some(config))
        .unwrap()
}

fn filter_eq_u32(value: u32) -> IndexFilter {
    vec![("<I0".to_string(), IndexFilterValue::U64(value as u64))]
}

fn bitmap(bits: &[usize], len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len.div_ceil(8)];
    for &bit in bits {
        out[bit / 8] |= 1 << (bit % 8);
    }
    out
}

fn write_sample(ds: &DataSet) {
    ds.write_with_index_data(100, b"a", &10u32.to_le_bytes())
        .unwrap();
    ds.write_with_index_data(101, b"bb", &20u32.to_le_bytes())
        .unwrap();
    ds.write_with_index_data(102, b"ccc", &10u32.to_le_bytes())
        .unwrap();
    ds.write_with_index_data(103, b"dddd", &20u32.to_le_bytes())
        .unwrap();
}

#[test]
fn reverse_collect_all_filters_across_segments_after_skipping() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = open_store(&dir);
    let config = DataSetConfigBuilder::from_store(store.config())
        .index_continuous(1)
        .index_data_size(4)
        .index_segment_size(16 * 1024)
        .initial_index_segment_size(16 * 1024);
    let ds = store
        .create_dataset_with_config("reverse_batches", "data", Some(config))
        .unwrap();
    for ts in (100i64..4000).filter(|ts| ts % 7 != 0) {
        ds.write_with_index_data(ts, &ts.to_le_bytes(), &((ts % 3) as u32).to_le_bytes())
            .unwrap();
    }
    assert!(ds.inspect().unwrap().state.index_segments > 1);
    let filter = ds.compile_index_filter(&filter_eq_u32(1)).unwrap();
    let expected: Vec<_> = (100i64..4000)
        .rev()
        .filter(|ts| ts % 7 != 0 && ts % 3 == 1)
        .skip(5)
        .map(|ts| (ts, ts.to_le_bytes().to_vec()))
        .collect();
    let actual = ds
        .query_iter_with_index_filter(100, 3999, &filter)
        .unwrap()
        .reverse()
        .skip(5)
        .collect_all()
        .unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn every_projection_matches_alternating_records() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_index_filter_projection_")
            .tempdir()
            .unwrap();
        let mut store = open_store(&dir);
        let ds = create_dataset(
            &mut store,
            &format!("idx_filter_c{continuous}"),
            continuous,
            4,
            0,
        );
        write_sample(&ds);

        let filter = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();

        assert_eq!(
            ds.query_with_index_filter(100, 103, &filter).unwrap(),
            vec![(100, b"a".to_vec()), (102, b"ccc".to_vec())]
        );
        // Bit i corresponds to original start_ts + i; 100 and 102 match.
        assert_eq!(
            ds.query_exist_with_index_filter(100, 103, &filter).unwrap(),
            vec![0b0000_0101]
        );
        assert_eq!(
            ds.query_length_with_index_filter(100, 103, &filter)
                .unwrap(),
            vec![(100, 1u32), (102, 3u32)]
        );

        let records = ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .collect_all()
            .unwrap();
        assert_eq!(records, vec![(100, b"a".to_vec()), (102, b"ccc".to_vec())]);

        let reversed = ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap();
        assert_eq!(reversed, vec![(102, b"ccc".to_vec()), (100, b"a".to_vec())]);

        // skip counts matches, not raw index slots or filler.
        let skipped = ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(skipped, vec![(102, b"ccc".to_vec())]);
        let reverse_skipped = ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .reverse()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(reverse_skipped, vec![(100, b"a".to_vec())]);
        let skip_then_reverse = ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .skip(1)
            .reverse()
            .collect_all()
            .unwrap();
        assert_eq!(skip_then_reverse, vec![(102, b"ccc".to_vec())]);

        let lengths = ds
            .query_length_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .collect_all()
            .unwrap();
        assert_eq!(lengths, vec![(100, 1u32), (102, 3u32)]);
        let reverse_lengths = ds
            .query_length_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .reverse()
            .skip(1)
            .collect_all()
            .unwrap();
        assert_eq!(reverse_lengths, vec![(100, 1u32)]);

        // The unfiltered hot path remains unchanged.
        assert_eq!(
            ds.query(100, 103)
                .unwrap()
                .iter()
                .map(|(ts, _)| *ts)
                .collect::<Vec<_>>(),
            vec![100, 101, 102, 103]
        );
    }
}

#[test]
fn all_rejected_candidates_produce_empty_projections() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_index_filter_rejected_")
            .tempdir()
            .unwrap();
        let mut store = open_store(&dir);
        let ds = create_dataset(
            &mut store,
            &format!("idx_reject_c{continuous}"),
            continuous,
            4,
            0,
        );
        write_sample(&ds);

        let filter = ds.compile_index_filter(&filter_eq_u32(999)).unwrap();
        assert!(ds
            .query_with_index_filter(100, 103, &filter)
            .unwrap()
            .is_empty());
        assert_eq!(
            ds.query_exist_with_index_filter(100, 103, &filter).unwrap(),
            vec![0]
        );
        assert!(ds
            .query_length_with_index_filter(100, 103, &filter)
            .unwrap()
            .is_empty());
        assert!(ds
            .query_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .collect_all()
            .unwrap()
            .is_empty());
        assert!(ds
            .query_length_iter_with_index_filter(100, 103, &filter)
            .unwrap()
            .collect_all()
            .unwrap()
            .is_empty());
    }
}

#[test]
fn width_mismatch_is_rejected_even_for_empty_ranges() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_filter_width_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let source = create_dataset(&mut store, "idx_width_src", 1, 4, 0);
    let filter = source.compile_index_filter(&filter_eq_u32(10)).unwrap();
    let other = create_dataset(&mut store, "idx_width_other", 1, 2, 0);

    assert!(matches!(
        other.query_with_index_filter(200, 199, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.query_exist_with_index_filter(200, 199, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.query_length_with_index_filter(200, 199, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.query_iter_with_index_filter(200, 199, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.query_length_iter_with_index_filter(200, 199, &filter),
        Err(TmslError::InvalidData(_))
    ));
}

#[test]
fn retained_bitmap_keeps_original_origin() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_filter_retention_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let ds = create_dataset(&mut store, "idx_retained", 0, 4, 2);
    write_sample(&ds);

    let filter = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
    // latest=103, retention window 2 -> threshold 101. Only 102 matches, but
    // its bit is still relative to the requested original start.
    assert_eq!(
        ds.query_exist_with_index_filter(100, 103, &filter).unwrap(),
        vec![0b0000_0100]
    );
    assert_eq!(
        ds.query_exist_with_index_filter(99, 103, &filter).unwrap(),
        vec![0b0000_1000]
    );
    assert_eq!(
        ds.query_with_index_filter(99, 103, &filter).unwrap(),
        vec![(102, b"ccc".to_vec())]
    );
}

#[test]
fn zero_width_filter_matches_every_visible_record() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_filter_zero_width_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let ds = create_dataset(&mut store, "idx_zero_width", 1, 0, 0);
    ds.write(100, b"a").unwrap();
    ds.write(102, b"ccc").unwrap();

    let filter = ds.compile_index_filter(&vec![]).unwrap();
    assert_eq!(
        ds.query_with_index_filter(100, 102, &filter).unwrap(),
        vec![(100, b"a".to_vec()), (102, b"ccc".to_vec())]
    );
    assert_eq!(
        ds.query_exist_with_index_filter(100, 102, &filter).unwrap(),
        vec![0b0000_0101]
    );
}

#[test]
fn timestamp_remainder_selects_negative_and_positive_matches() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_index_filter_timestamp_mod_")
            .tempdir()
            .unwrap();
        let mut store = open_store(&dir);
        let ds = create_dataset(&mut store, "idx_ts_mod", continuous, 0, 0);
        ds.write(-1, b"neg").unwrap();
        ds.write(0, b"zero").unwrap();
        ds.write(99, b"hit").unwrap();

        let filter = ds
            .compile_index_filter(&vec![("T100".to_string(), IndexFilterValue::I64(99))])
            .unwrap();
        assert_eq!(
            ds.query_with_index_filter(-1, 99, &filter).unwrap(),
            vec![(-1, b"neg".to_vec()), (99, b"hit".to_vec())]
        );
        assert_eq!(
            ds.query_iter_with_index_filter(-1, 99, &filter)
                .unwrap()
                .reverse()
                .collect_all()
                .unwrap(),
            vec![(99, b"hit".to_vec()), (-1, b"neg".to_vec())]
        );
        assert_eq!(
            ds.query_length_with_index_filter(-1, 99, &filter).unwrap(),
            vec![(-1, 3), (99, 3)]
        );
        assert_eq!(
            ds.query_length_iter_with_index_filter(-1, 99, &filter)
                .unwrap()
                .reverse()
                .collect_all()
                .unwrap(),
            vec![(99, 3), (-1, 3)]
        );
        // Bit 0 is timestamp -1; bit 100 is timestamp 99.
        assert_eq!(
            ds.query_exist_with_index_filter(-1, 99, &filter).unwrap(),
            bitmap(&[0, 100], 101)
        );
    }
}

#[test]
fn timestamp_remainder_handles_i64_min() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_filter_timestamp_min_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let ds = create_dataset(&mut store, "idx_ts_min", 0, 0, 0);
    ds.write(i64::MIN, b"min").unwrap();

    let filter = ds
        .compile_index_filter(&vec![("T100".to_string(), IndexFilterValue::I64(92))])
        .unwrap();
    assert_eq!(
        ds.query_with_index_filter(i64::MIN, i64::MIN, &filter)
            .unwrap(),
        vec![(i64::MIN, b"min".to_vec())]
    );
    assert_eq!(
        ds.query_exist_with_index_filter(i64::MIN, i64::MIN, &filter)
            .unwrap(),
        vec![1]
    );
}

#[test]
fn timestamp_and_custom_field_predicates_combine() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_filter_timestamp_custom_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let ds = create_dataset(&mut store, "idx_ts_custom", 0, 2, 0);
    ds.write_with_index_data(99, b"both", &2u16.to_be_bytes())
        .unwrap();
    ds.write_with_index_data(100, b"bytes_only", &2u16.to_be_bytes())
        .unwrap();
    ds.write_with_index_data(199, b"ts_only", &3u16.to_be_bytes())
        .unwrap();

    let filter = ds
        .compile_index_filter(&vec![
            ("T100".to_string(), IndexFilterValue::I64(99)),
            ("H0".to_string(), IndexFilterValue::U64(2)),
        ])
        .unwrap();
    assert_eq!(
        ds.query_with_index_filter(99, 199, &filter).unwrap(),
        vec![(99, b"both".to_vec())]
    );
    // Start timestamp is 99, so the single match is bit 0.
    assert_eq!(
        ds.query_exist_with_index_filter(99, 199, &filter).unwrap(),
        bitmap(&[0], 101)
    );
    assert_eq!(
        ds.query_iter_with_index_filter(99, 199, &filter)
            .unwrap()
            .reverse()
            .collect_all()
            .unwrap(),
        vec![(99, b"both".to_vec())]
    );
}

#[test]
fn timestamp_filter_still_rejects_cross_width_use() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_filter_timestamp_width_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let source = create_dataset(&mut store, "idx_ts_width_source", 0, 0, 0);
    let other = create_dataset(&mut store, "idx_ts_width_other", 0, 2, 0);
    let filter = source
        .compile_index_filter(&vec![("T100".to_string(), IndexFilterValue::I64(0))])
        .unwrap();

    assert!(matches!(
        other.query_with_index_filter(0, 1, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.query_exist_with_index_filter(0, 1, &filter),
        Err(TmslError::InvalidData(_))
    ));
}
