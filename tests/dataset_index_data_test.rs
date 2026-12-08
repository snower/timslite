use timslite::{DataSetConfigBuilder, Store, StoreConfig, TmslError};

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
) -> timslite::DataSet {
    let config = DataSetConfigBuilder::from_store(store.config())
        .index_continuous(index_continuous)
        .index_data_size(index_data_size);
    store
        .create_dataset_with_config(name, "data", Some(config))
        .unwrap()
}

#[test]
fn public_api_write_append_and_read_index_data() {
    for continuous in [0u8, 1] {
        let dir = tempfile::Builder::new()
            .prefix("timslite_index_data_api_")
            .tempdir()
            .unwrap();
        let mut store = open_store(&dir);
        let name = format!("idx_api_c{continuous}");
        let ds = create_dataset(&mut store, &name, continuous, 3);

        ds.write_with_index_data(100, b"alpha", &[1, 2, 3]).unwrap();
        let (ts, data, custom) = ds.read_with_index_data(100).unwrap().unwrap();
        assert_eq!(ts, 100);
        assert_eq!(data, b"alpha");
        assert_eq!(custom, vec![1, 2, 3]);

        // Ordinary read still returns just the body.
        assert_eq!(ds.read(100).unwrap().unwrap(), (100, b"alpha".to_vec()));

        ds.append_with_index_data(100, b"+beta", &[4, 5, 6])
            .unwrap();
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap(),
            (100, b"alpha+beta".to_vec(), vec![4, 5, 6])
        );

        // Empty append validates length and otherwise stays a no-op.
        let err = ds.append_with_index_data(100, b"", &[1, 2]).unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        ds.append_with_index_data(100, b"", &[0, 0, 0]).unwrap();
        assert_eq!(
            ds.read_with_index_data(100).unwrap().unwrap().2,
            vec![4, 5, 6]
        );

        ds.append_with_index_data(200, b"forward", &[7, 8, 9])
            .unwrap();
        let (ts, data, custom) = ds.read_latest_with_index_data().unwrap().unwrap();
        assert_eq!(ts, 200);
        assert_eq!(data, b"forward");
        assert_eq!(custom, vec![7, 8, 9]);

        // Wrong length is rejected before mutation.
        let err = ds
            .write_with_index_data(300, b"rejected", &[1, 2])
            .unwrap_err();
        assert!(matches!(err, TmslError::InvalidData(_)), "err: {err}");
        assert!(ds.read_with_index_data(300).unwrap().is_none());
    }
}

#[test]
fn public_api_now_variants_and_reopen() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_data_now_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let name = "idx_api_now";
    {
        let ds = create_dataset(&mut store, name, 0, 5);

        ds.write_now_with_index_data(b"first", &[1, 2, 3, 4, 5])
            .unwrap();
        let (_, data, custom) = ds.read_latest_with_index_data().unwrap().unwrap();
        assert_eq!(data, b"first");
        assert_eq!(custom, vec![1, 2, 3, 4, 5]);

        ds.append_now_with_index_data(b"-second", &[5, 4, 3, 2, 1])
            .unwrap();
        let (_, data, custom) = ds.read_latest_with_index_data().unwrap().unwrap();
        // Depending on whether the wall clock advanced, append_now either
        // extends the latest record or creates the next timestamp; both paths
        // must publish the explicit index bytes.
        assert!(
            data == b"first-second" || data == b"-second",
            "data: {data:?}"
        );
        assert_eq!(custom, vec![5, 4, 3, 2, 1]);
        assert_eq!(custom.len(), 5);
    }

    // Reopen the same dataset and confirm exact nonaligned bytes survive.
    let reopened = store.open_dataset(name, "data").unwrap();
    let (_, data, custom) = reopened.read_latest_with_index_data().unwrap().unwrap();
    assert!(
        data == b"first-second" || data == b"-second",
        "data: {data:?}"
    );
    assert_eq!(custom, vec![5, 4, 3, 2, 1]);
}
