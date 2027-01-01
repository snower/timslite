use timslite::{DataSetConfigBuilder, Store, StoreConfig};

#[test]
fn sparse_write_backfills_before_first_and_resumes_live_scan() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .build();
    let mut store = Store::open(dir.path(), cfg.clone()).unwrap();
    let ds = store
        .create_dataset_with_config(
            "ds",
            "data",
            Some(DataSetConfigBuilder::from_store(&cfg).index_continuous(0)),
        )
        .unwrap();
    ds.write(100, b"first").unwrap();
    ds.write(120, b"latest").unwrap();
    let mut forward = ds.query_iter(0, 200).unwrap();
    assert_eq!(forward.next().unwrap().unwrap().0, 100);
    ds.write(85, b"before").unwrap();
    ds.write(70, b"earlier").unwrap();
    ds.write(110, b"between").unwrap();
    assert_eq!(forward.next().unwrap().unwrap().0, 110);
    assert_eq!(forward.next().unwrap().unwrap().0, 120);
    assert!(forward.next().is_none());
    assert!(ds.append(110, b"not-tail").is_err());
    assert_eq!(ds.read_latest().unwrap().unwrap().0, 120);
    ds.flush().unwrap();
    drop(forward);
    drop(ds);
    drop(store);
    let mut store = Store::open(dir.path(), cfg).unwrap();
    let ds = store.open_dataset("ds", "data").unwrap();
    let actual: Vec<i64> = ds
        .query_iter(0, 200)
        .unwrap()
        .collect_all()
        .unwrap()
        .into_iter()
        .map(|record| record.0)
        .collect();
    assert_eq!(actual, [70, 85, 100, 110, 120]);
}

#[test]
fn sparse_reverse_scan_reseeks_when_insertion_moves_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path(), StoreConfig::default()).unwrap();
    let ds = store
        .create_dataset("ds", "data", 4096, 4096, 6, 0, 0)
        .unwrap();
    for ts in [100, 120, 140] {
        ds.write(ts, b"seed").unwrap();
    }
    let mut reverse = ds.query_iter(100, 140).unwrap().reverse();
    assert_eq!(reverse.next().unwrap().unwrap().0, 140);
    assert_eq!(reverse.next().unwrap().unwrap().0, 120);
    ds.write(110, b"backfill").unwrap();
    assert_eq!(reverse.next().unwrap().unwrap().0, 110);
    assert_eq!(reverse.next().unwrap().unwrap().0, 100);
    assert!(reverse.next().is_none());
}

#[test]
fn sparse_reverse_collect_all_reseeks_after_consumed_slot_moves() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path(), StoreConfig::default()).unwrap();
    let ds = store
        .create_dataset("ds", "data", 4096, 4096, 6, 0, 0)
        .unwrap();
    for ts in [100, 120, 140] {
        ds.write(ts, b"seed").unwrap();
    }
    let mut reverse = ds.query_iter(100, 140).unwrap().reverse();
    assert_eq!(reverse.next_entry().unwrap().unwrap().0, 140);
    assert_eq!(reverse.next_entry().unwrap().unwrap().0, 120);
    ds.write(110, b"backfill").unwrap();
    assert_eq!(
        reverse.collect_all().unwrap(),
        [(110, b"backfill".to_vec()), (100, b"seed".to_vec())],
    );
}

#[test]
fn sparse_reverse_scans_reseek_globally_after_cursor_moves_to_grown_tail() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig::builder()
        .enable_background_thread(false)
        .build();
    let mut store = Store::open(dir.path(), cfg.clone()).unwrap();
    let ds = store
        .create_dataset_with_config(
            "ds",
            "data",
            Some(
                DataSetConfigBuilder::from_store(&cfg)
                    .index_continuous(0)
                    .index_segment_size(208)
                    .initial_index_segment_size(208)
                    .index_reserved_size(0),
            ),
        )
        .unwrap();
    for ts in [100, 110, 130, 140, 150] {
        ds.write(ts, b"seed").unwrap();
    }
    let mut records = ds.query_iter(100, 150).unwrap().reverse();
    let mut lengths = ds.query_length_iter(100, 150).unwrap().reverse();
    assert_eq!(records.next().unwrap().unwrap().0, 150);
    assert_eq!(lengths.next().unwrap().unwrap().0, 150);
    ds.write(120, b"backfill").unwrap();
    for ts in [140, 130, 120, 110, 100] {
        assert_eq!(records.next().unwrap().unwrap().0, ts);
        assert_eq!(lengths.next().unwrap().unwrap().0, ts);
    }
    assert!(records.next().is_none());
    assert!(lengths.next().is_none());
}

#[test]
fn sparse_growth_reopen_read_only_accepts_physical_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .build();
    let mut store = Store::open(dir.path(), cfg.clone()).unwrap();
    let ds = store
        .create_dataset_with_config(
            "ds",
            "data",
            Some(
                DataSetConfigBuilder::from_store(&cfg)
                    .index_continuous(0)
                    .index_segment_size(208)
                    .initial_index_segment_size(208)
                    .index_reserved_size(0),
            ),
        )
        .unwrap();
    for ts in [100, 110, 130, 140, 150] {
        ds.write(ts, b"seed").unwrap();
    }
    // Nominal capacity is 5; zero reserve grows by 16 slots each time.
    ds.write(120, b"backfill").unwrap();
    for ts in (101..=117).filter(|ts| *ts != 110) {
        ds.write(ts, b"fill").unwrap();
    }
    ds.flush().unwrap();
    store.close().unwrap();

    // Writable reopen accepts the aligned physical overflow.
    {
        let mut store = Store::open(dir.path(), cfg.clone()).unwrap();
        let ds = store.open_dataset("ds", "data").unwrap();
        assert_eq!(ds.read(120).unwrap().unwrap().1, b"backfill");
        let timestamps: Vec<i64> = ds
            .query(100, 150)
            .unwrap()
            .into_iter()
            .map(|record| record.0)
            .collect();
        assert_eq!(timestamps.len(), 22);
        assert!(timestamps.windows(2).all(|pair| pair[0] < pair[1]));
        store.close().unwrap();
    }

    // Read-only reopen must accept the same geometry.
    let read_only = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .read_only(Some(true))
        .build();
    let mut store = Store::open(dir.path(), read_only).unwrap();
    let ds = store.open_dataset("ds", "data").unwrap();
    assert_eq!(ds.read(101).unwrap().unwrap().1, b"fill");
    assert_eq!(ds.read(120).unwrap().unwrap().1, b"backfill");
    assert_eq!(ds.query(100, 150).unwrap().len(), 22);
}
