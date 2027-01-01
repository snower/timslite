//! Public contract tests for index-filtered point reads and range counts.

use std::fs;
use std::path::Path;

use timslite::{
    DataSet, DataSetConfigBuilder, IndexFilter, IndexFilterValue, Store, StoreConfig, TmslError,
};

fn open_store(dir: &Path) -> Store {
    let config = StoreConfig::builder()
        .enable_journal(false)
        .enable_background_thread(false)
        .build();
    Store::open(dir, config).unwrap()
}

fn dataset_config(
    store: &Store,
    continuous: u8,
    index_data_size: u32,
    retention_window: u64,
) -> DataSetConfigBuilder {
    DataSetConfigBuilder::from_store(store.config())
        .index_continuous(continuous)
        .index_data_size(index_data_size)
        .retention_window(retention_window)
}

fn create_dataset(
    store: &mut Store,
    name: &str,
    continuous: u8,
    index_data_size: u32,
    retention_window: u64,
) -> DataSet {
    let config = dataset_config(store, continuous, index_data_size, retention_window);
    store
        .create_dataset_with_config(name, "data", Some(config))
        .unwrap()
}

fn create_segmented_dataset(
    store: &mut Store,
    name: &str,
    continuous: u8,
    index_data_size: u32,
) -> DataSet {
    // 188-byte data segments hold exactly one 32-byte record each; 200-byte
    // index segments hold three entries. Both cross several segment files.
    let config = dataset_config(store, continuous, index_data_size, 0)
        .data_segment_size(188)
        .initial_data_segment_size(188)
        .index_segment_size(200)
        .initial_index_segment_size(200)
        .index_reserved_size(0);
    store
        .create_dataset_with_config(name, "data", Some(config))
        .unwrap()
}

fn filter_eq_u32(value: u32) -> IndexFilter {
    vec![("<I0".to_string(), IndexFilterValue::U64(value as u64))]
}

fn filter_matches_all() -> IndexFilter {
    Vec::new()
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
fn filtered_point_reads_match_index_data() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_reads_")
            .tempdir()
            .unwrap();
        let mut store = open_store(dir.path());
        let ds = create_dataset(
            &mut store,
            &format!("filtered_reads_c{continuous}"),
            continuous,
            4,
            0,
        );
        write_sample(&ds);

        let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
        let twenty = ds.compile_index_filter(&filter_eq_u32(20)).unwrap();

        assert_eq!(
            ds.read_with_index_filter(100, &ten).unwrap(),
            Some((100, b"a".to_vec()))
        );
        assert_eq!(
            ds.read_with_index_filter(102, &ten).unwrap(),
            Some((102, b"ccc".to_vec()))
        );
        assert_eq!(ds.read_with_index_filter(101, &ten).unwrap(), None);
        assert_eq!(ds.read_with_index_filter(999, &ten).unwrap(), None);

        assert!(ds.read_exist_with_index_filter(100, &ten).unwrap());
        assert!(!ds.read_exist_with_index_filter(101, &ten).unwrap());
        assert!(!ds.read_exist_with_index_filter(999, &ten).unwrap());

        assert_eq!(
            ds.read_length_with_index_filter(100, &ten).unwrap(),
            Some(1)
        );
        assert_eq!(ds.read_length_with_index_filter(101, &ten).unwrap(), None);
        assert_eq!(ds.read_length_with_index_filter(999, &ten).unwrap(), None);

        // Latest is exactly 103: matching filters return it, others never fall back.
        assert_eq!(
            ds.read_latest_with_index_filter(&twenty).unwrap(),
            Some((103, b"dddd".to_vec()))
        );
        assert_eq!(ds.read_latest_with_index_filter(&ten).unwrap(), None);

        // A matching empty record is visible with a zero data length.
        ds.write_with_index_data(104, b"", &10u32.to_le_bytes())
            .unwrap();
        assert_eq!(
            ds.read_with_index_filter(104, &ten).unwrap(),
            Some((104, Vec::new()))
        );
        assert!(ds.read_exist_with_index_filter(104, &ten).unwrap());
        assert_eq!(
            ds.read_length_with_index_filter(104, &ten).unwrap(),
            Some(0)
        );
        assert_eq!(
            ds.read_latest_with_index_filter(&ten).unwrap(),
            Some((104, Vec::new()))
        );
    }
}

#[test]
fn empty_dataset_filtered_reads_return_empty() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_filtered_reads_empty_")
        .tempdir()
        .unwrap();
    let mut store = open_store(dir.path());
    let ds = create_dataset(&mut store, "filtered_empty", 0, 4, 0);
    let filter = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();

    assert_eq!(ds.read_with_index_filter(5, &filter).unwrap(), None);
    assert!(!ds.read_exist_with_index_filter(5, &filter).unwrap());
    assert_eq!(ds.read_length_with_index_filter(5, &filter).unwrap(), None);
    assert_eq!(ds.read_latest_with_index_filter(&filter).unwrap(), None);
    assert_eq!(ds.count(5, 5).unwrap(), 0);
    assert_eq!(ds.count_with_index_filter(5, 5, &filter).unwrap(), 0);
}

#[test]
fn deleted_latest_never_falls_back() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_latest_deleted_")
            .tempdir()
            .unwrap();
        let mut store = open_store(dir.path());
        let ds = create_dataset(
            &mut store,
            &format!("filtered_latest_c{continuous}"),
            continuous,
            4,
            0,
        );
        ds.write_with_index_data(100, b"a", &10u32.to_le_bytes())
            .unwrap();
        ds.write_with_index_data(200, b"b", &10u32.to_le_bytes())
            .unwrap();
        let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
        assert_eq!(
            ds.read_latest_with_index_filter(&ten).unwrap(),
            Some((200, b"b".to_vec()))
        );

        ds.delete(200).unwrap();
        assert_eq!(ds.read_latest_with_index_filter(&ten).unwrap(), None);
        assert_eq!(ds.read_latest().unwrap(), None);
        assert_eq!(ds.read_with_index_filter(200, &ten).unwrap(), None);
        assert!(!ds.read_exist_with_index_filter(200, &ten).unwrap());
        assert_eq!(ds.read_length_with_index_filter(200, &ten).unwrap(), None);
    }
}

#[test]
fn width_mismatch_is_rejected_before_empty_results() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_filtered_width_")
        .tempdir()
        .unwrap();
    let mut store = open_store(dir.path());
    let source = create_dataset(&mut store, "filtered_width_source", 0, 4, 0);
    let filter = source.compile_index_filter(&filter_eq_u32(10)).unwrap();
    let other = create_dataset(&mut store, "filtered_width_other", 0, 2, 0);

    assert!(matches!(
        other.read_with_index_filter(200, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.read_exist_with_index_filter(200, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.read_length_with_index_filter(200, &filter),
        Err(TmslError::InvalidData(_))
    ));
    // The empty dataset still rejects the filter width.
    assert!(matches!(
        other.read_latest_with_index_filter(&filter),
        Err(TmslError::InvalidData(_))
    ));
    // A reversed count range still validates the filter before returning zero.
    assert!(matches!(
        other.count_with_index_filter(200, 199, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        other.count_by_period_with_index_filter(200, 199, 10, &filter),
        Err(TmslError::InvalidData(_))
    ));
}

#[test]
fn closed_dataset_rejects_filtered_operations() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_filtered_closed_")
        .tempdir()
        .unwrap();
    let mut store = open_store(dir.path());
    let ds = create_dataset(&mut store, "filtered_closed", 0, 4, 0);
    ds.write_with_index_data(100, b"a", &10u32.to_le_bytes())
        .unwrap();
    let filter = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
    ds.close().unwrap();

    assert!(matches!(
        ds.read_with_index_filter(100, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        ds.read_exist_with_index_filter(100, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        ds.read_length_with_index_filter(100, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        ds.read_latest_with_index_filter(&filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(ds.count(100, 100), Err(TmslError::InvalidData(_))));
    assert!(matches!(
        ds.count_with_index_filter(100, 100, &filter),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        ds.count_by_period(101, 100, 10),
        Err(TmslError::InvalidData(_))
    ));
}

#[test]
fn count_matches_query_and_skips_filler() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_count_")
            .tempdir()
            .unwrap();
        let mut store = open_store(dir.path());
        let ds = create_dataset(
            &mut store,
            &format!("filtered_count_c{continuous}"),
            continuous,
            4,
            0,
        );
        write_sample(&ds);
        ds.delete(101).unwrap();

        let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
        let twenty = ds.compile_index_filter(&filter_eq_u32(20)).unwrap();

        assert_eq!(
            ds.count(100, 103).unwrap(),
            ds.query(100, 103).unwrap().len()
        );
        assert_eq!(ds.count(100, 103).unwrap(), 3);
        assert_eq!(
            ds.count_with_index_filter(100, 103, &ten).unwrap(),
            ds.query_with_index_filter(100, 103, &ten).unwrap().len()
        );
        assert_eq!(ds.count_with_index_filter(100, 103, &ten).unwrap(), 2);
        assert_eq!(ds.count_with_index_filter(100, 103, &twenty).unwrap(), 1);

        // Closed interval endpoints.
        assert_eq!(ds.count(100, 100).unwrap(), 1);
        assert_eq!(ds.count(101, 101).unwrap(), 0);
        assert_eq!(ds.count_with_index_filter(100, 100, &ten).unwrap(), 1);
        assert_eq!(ds.count_with_index_filter(101, 101, &twenty).unwrap(), 0);

        // Empty, reversed, and disjoint ranges stay zero.
        assert_eq!(ds.count(200, 199).unwrap(), 0);
        assert_eq!(ds.count_with_index_filter(200, 199, &ten).unwrap(), 0);
        assert_eq!(ds.count(0, 99).unwrap(), 0);
    }
}

#[test]
fn count_scans_across_data_and_index_segments() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_count_segments_")
            .tempdir()
            .unwrap();
        let mut store = open_store(dir.path());
        let name = format!("filtered_segments_c{continuous}");
        let ds = create_segmented_dataset(&mut store, &name, continuous, 4);

        // Even timestamps carry 1, odd timestamps carry 2.
        for ts in 0..40i64 {
            let value = (ts % 2) as u32 + 1;
            ds.write_with_index_data(ts, &[0xAB; 32], &value.to_le_bytes())
                .unwrap();
        }
        ds.delete(5).unwrap();
        ds.delete(17).unwrap();

        let info = store.inspect_dataset(&name, "data").unwrap();
        assert!(
            info.state.data_segments > 1,
            "expected cross data segments, got {}",
            info.state.data_segments
        );
        assert!(
            info.state.index_segments > 1,
            "expected cross index segments, got {}",
            info.state.index_segments
        );

        let one = ds.compile_index_filter(&filter_eq_u32(1)).unwrap();
        let two = ds.compile_index_filter(&filter_eq_u32(2)).unwrap();

        assert_eq!(ds.count(0, 39).unwrap(), ds.query(0, 39).unwrap().len());
        assert_eq!(ds.count(0, 39).unwrap(), 38);
        assert_eq!(
            ds.count_with_index_filter(0, 39, &one).unwrap(),
            ds.query_with_index_filter(0, 39, &one).unwrap().len()
        );
        // 20 even slots minus no deleted even slot.
        assert_eq!(ds.count_with_index_filter(0, 39, &one).unwrap(), 20);
        // 20 odd slots minus deleted 5 and 17.
        assert_eq!(ds.count_with_index_filter(0, 39, &two).unwrap(), 18);
        assert_eq!(ds.count_by_period(0, 39, 20).unwrap(), [(0, 18), (20, 20)]);
        assert_eq!(
            ds.count_by_period_with_index_filter(0, 39, 20, &two)
                .unwrap(),
            [(0, 8), (20, 10)]
        );
    }
}

#[test]
fn retention_hides_point_reads_and_clamps_counts_inclusively() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_retention_")
            .tempdir()
            .unwrap();
        let mut store = open_store(dir.path());
        let ds = create_dataset(
            &mut store,
            &format!("filtered_retention_c{continuous}"),
            continuous,
            4,
            2,
        );
        write_sample(&ds);

        let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
        let twenty = ds.compile_index_filter(&filter_eq_u32(20)).unwrap();

        // latest = 103, window = 2 -> threshold 101.
        assert_eq!(ds.read_with_index_filter(100, &ten).unwrap(), None);
        assert!(!ds.read_exist_with_index_filter(100, &ten).unwrap());
        assert_eq!(ds.read_length_with_index_filter(100, &ten).unwrap(), None);
        // Threshold is inclusive: exactly 101 remains visible.
        assert_eq!(
            ds.read_with_index_filter(101, &twenty).unwrap(),
            Some((101, b"bb".to_vec()))
        );
        assert!(ds.read_exist_with_index_filter(101, &twenty).unwrap());
        assert_eq!(
            ds.read_length_with_index_filter(101, &twenty).unwrap(),
            Some(2)
        );

        assert_eq!(
            ds.count(100, 103).unwrap(),
            ds.query(100, 103).unwrap().len()
        );
        assert_eq!(ds.count(100, 103).unwrap(), 3);
        assert_eq!(ds.count_with_index_filter(100, 103, &ten).unwrap(), 1);
        assert_eq!(ds.count_with_index_filter(100, 103, &twenty).unwrap(), 2);
        assert_eq!(ds.count_by_period(100, 103, 10).unwrap(), [(100, 3)]);
        assert_eq!(
            ds.count_by_period_with_index_filter(100, 103, 10, &ten)
                .unwrap(),
            [(100, 1)]
        );
    }
}

#[test]
fn exact_negative_one_is_not_latest() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_negative_")
            .tempdir()
            .unwrap();
        let mut store = open_store(dir.path());
        let ds = create_dataset(
            &mut store,
            &format!("filtered_negative_c{continuous}"),
            continuous,
            4,
            0,
        );
        ds.write_with_index_data(-1, b"neg", &10u32.to_le_bytes())
            .unwrap();
        ds.write_with_index_data(0, b"zero", &20u32.to_le_bytes())
            .unwrap();
        ds.write_with_index_data(99, b"hit", &10u32.to_le_bytes())
            .unwrap();

        let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
        let twenty = ds.compile_index_filter(&filter_eq_u32(20)).unwrap();

        assert_eq!(
            ds.read_with_index_filter(-1, &ten).unwrap(),
            Some((-1, b"neg".to_vec()))
        );
        assert_eq!(ds.read_with_index_filter(-1, &twenty).unwrap(), None);
        assert!(ds.read_exist_with_index_filter(-1, &ten).unwrap());
        assert_eq!(ds.read_length_with_index_filter(-1, &ten).unwrap(), Some(3));
        assert_eq!(ds.count(-1, 99).unwrap(), 3);
        assert_eq!(ds.count(-1, -1).unwrap(), 1);
        assert_eq!(ds.count_with_index_filter(-1, 99, &ten).unwrap(), 2);
        // Latest is 99, not the exact -1 slot.
        assert_eq!(
            ds.read_latest_with_index_filter(&ten).unwrap(),
            Some((99, b"hit".to_vec()))
        );
        assert_eq!(ds.read_latest_with_index_filter(&twenty).unwrap(), None);
    }
}

#[test]
fn count_handles_highest_timestamp_without_overflow() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_filtered_max_ts_")
            .tempdir()
            .unwrap();
        let mut store = open_store(dir.path());
        let ds = create_dataset(
            &mut store,
            &format!("filtered_max_ts_c{continuous}"),
            continuous,
            0,
            0,
        );
        ds.write(i64::MAX - 1, b"penultimate").unwrap();
        ds.write(i64::MAX, b"max").unwrap();
        let all = ds.compile_index_filter(&filter_matches_all()).unwrap();

        assert_eq!(ds.count(i64::MAX - 1, i64::MAX).unwrap(), 2);
        assert_eq!(ds.count(i64::MAX, i64::MAX).unwrap(), 1);
        // Wide interval stays index-only and does not allocate a bitmap.
        assert_eq!(ds.count(i64::MIN, i64::MAX).unwrap(), 2);
        assert_eq!(
            ds.count_with_index_filter(i64::MIN, i64::MAX, &all)
                .unwrap(),
            2
        );
        assert_eq!(
            ds.count_with_index_filter(i64::MAX, i64::MAX, &all)
                .unwrap(),
            1
        );
        assert_eq!(
            ds.count_by_period(i64::MIN, i64::MAX, 1).unwrap(),
            [(i64::MAX - 1, 1), (i64::MAX, 1)]
        );
    }
}

#[test]
fn count_stays_available_when_data_segments_are_gone() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_filtered_count_no_data_")
        .tempdir()
        .unwrap();
    let name = "filtered_no_data";
    let (total, filtered) = {
        let mut store = open_store(dir.path());
        let ds = create_dataset(&mut store, name, 0, 4, 0);
        for ts in 100..105i64 {
            let value = if ts % 2 == 0 { 10u32 } else { 20u32 };
            ds.write_with_index_data(ts, b"payload", &value.to_le_bytes())
                .unwrap();
        }
        let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
        let totals = (
            ds.count(100, 104).unwrap(),
            ds.count_with_index_filter(100, 104, &ten).unwrap(),
        );
        ds.flush().unwrap();
        store.close().unwrap();
        totals
    };
    assert_eq!((total, filtered), (5, 3));

    // Remove the entire data directory; only the index survives.
    let data_dir = dir.path().join(name).join("data").join("data");
    assert!(data_dir.is_dir(), "expected data segment directory");
    fs::remove_dir_all(&data_dir).unwrap();

    let mut store = open_store(dir.path());
    let ds = store.open_dataset(name, "data").unwrap();
    let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();

    // Index-only APIs still answer without touching missing data.
    assert_eq!(ds.count(100, 104).unwrap(), total);
    assert_eq!(
        ds.count_by_period(100, 104, 2).unwrap(),
        [(100, 2), (102, 2), (104, 1)]
    );
    assert_eq!(
        ds.count_by_period_with_index_filter(100, 104, 2, &ten)
            .unwrap(),
        [(100, 1), (102, 1), (104, 1)]
    );
    assert_eq!(
        ds.count_with_index_filter(100, 104, &ten).unwrap(),
        filtered
    );
    assert!(ds.read_exist(100).unwrap());
    assert!(ds.read_exist_with_index_filter(100, &ten).unwrap());
    assert!(!ds.read_exist_with_index_filter(101, &ten).unwrap());

    // Matching payload reads report the data-segment error instead of a miss.
    assert!(ds.read(100).is_err());
    assert!(ds.read_with_index_filter(100, &ten).is_err());
    assert!(ds.read_length(100).is_err());
    assert!(ds.read_length_with_index_filter(100, &ten).is_err());
}

#[test]
fn period_counts_align_negative_timestamps_and_omit_empty_periods() {
    for continuous in [0, 1] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = open_store(dir.path());
        let ds = create_dataset(&mut store, "period_counts", continuous, 4, 0);
        for (ts, value) in [(-1, 10u32), (0, 20), (99, 10)] {
            ds.write_with_index_data(ts, b"payload", &value.to_le_bytes())
                .unwrap();
        }
        let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
        assert_eq!(
            ds.count_by_period(-1, 99, 10).unwrap(),
            [(-10, 1), (0, 1), (90, 1)]
        );
        assert_eq!(
            ds.count_by_period_with_index_filter(-1, 99, 10, &ten)
                .unwrap(),
            [(-10, 1), (90, 1)]
        );
        assert!(ds.count_by_period(99, -1, 10).unwrap().is_empty());
        assert!(ds.count_by_period(1, 98, 10).unwrap().is_empty());
    }
}

#[test]
fn period_counts_validate_period_and_reject_unrepresentable_matching_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = open_store(dir.path());
    let ds = create_dataset(&mut store, "period_boundaries", 0, 4, 0);
    let ten = ds.compile_index_filter(&filter_eq_u32(10)).unwrap();
    for period in [0, -1, i64::MIN] {
        assert!(matches!(
            ds.count_by_period(1, 0, period),
            Err(TmslError::InvalidData(_))
        ));
        assert!(matches!(
            ds.count_by_period_with_index_filter(0, 0, period, &ten),
            Err(TmslError::InvalidData(_))
        ));
    }

    let ts = i64::MIN + 1;
    ds.write_with_index_data(ts, b"payload", &20u32.to_le_bytes())
        .unwrap();
    assert_eq!(ds.count_by_period(ts, ts, 1).unwrap(), [(ts, 1)]);
    assert!(matches!(
        ds.count_by_period(ts, ts, 10),
        Err(TmslError::InvalidData(_))
    ));
    assert!(ds
        .count_by_period_with_index_filter(ts, ts, 10, &ten)
        .unwrap()
        .is_empty());
}

#[test]
fn bitwise_index_filter_is_shared_by_point_reads_and_counts() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = open_store(dir.path());
    let ds = create_dataset(&mut store, "bitwise_counts", 0, 1, 0);
    for (ts, flags) in (10..=14).zip([0, 1, 9, 8, 0]) {
        ds.write_with_index_data(ts, b"payload", &[flags]).unwrap();
    }
    let filter = ds
        .compile_index_filter(&vec![(
            "B0".into(),
            IndexFilterValue::Object(vec![(
                "$bitsAnySet".into(),
                IndexFilterValue::Array(vec![IndexFilterValue::U64(0)]),
            )]),
        )])
        .unwrap();

    assert!(ds.read_exist_with_index_filter(11, &filter).unwrap());
    assert!(!ds.read_exist_with_index_filter(13, &filter).unwrap());
    assert_eq!(ds.count_with_index_filter(10, 14, &filter).unwrap(), 2);
    assert_eq!(
        ds.count_by_period_with_index_filter(10, 14, 2, &filter)
            .unwrap(),
        [(10, 1), (12, 1)]
    );
}
