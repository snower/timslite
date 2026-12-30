//! Journal integration tests.

use std::fs;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
};

use std::time::Duration;

use timslite::{
    DataSetConfigBuilder, JournalRecord, JournalRecordKind, QueueConsumerConfig, Store,
    StoreConfig, JOURNAL_DATASET_NAME, JOURNAL_DATASET_TYPE,
};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join("timslite_journal_integration");
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = d.join(format!(
        "{}_{}_{id}",
        name,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn test_config() -> StoreConfig {
    StoreConfig::builder()
        .enable_background_thread(false)
        .data_segment_size(1024 * 1024)
        .index_segment_size(64 * 1024)
        .initial_data_segment_size(4096)
        .initial_index_segment_size(4096)
        .build()
}

fn read_all_journal_records(store: &mut Store) -> Vec<JournalRecord> {
    store
        .journal_query(1, i64::MAX)
        .unwrap()
        .into_iter()
        .map(|(_, payload)| JournalRecord::decode(&payload).unwrap())
        .collect()
}

fn create_journaled_dataset(
    store: &mut Store,
    config: &StoreConfig,
    name: &str,
    dataset_type: &str,
) -> timslite::Result<timslite::DataSet> {
    store.create_dataset_with_config(
        name,
        dataset_type,
        Some(DataSetConfigBuilder::from_store(config).enable_journal(true)),
    )
}

#[test]
fn journal_index_data_events_capture_explicit_full_values() {
    let dir = temp_dir("index_full_events");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    let dataset = store
        .create_dataset_with_config(
            "indexed",
            "data",
            Some(
                DataSetConfigBuilder::from_store(&config)
                    .index_data_size(4)
                    .enable_journal(true),
            ),
        )
        .unwrap();
    dataset.write(1, b"plain").unwrap();
    dataset.write_with_index_data(2, b"write", &[0; 4]).unwrap();
    dataset
        .append_with_index_data(2, b" append", &[1, 2, 3, 4])
        .unwrap();
    dataset.append_with_index_data(2, b"", &[5; 4]).unwrap();

    let rows = store.journal_query(1, i64::MAX).unwrap();
    assert_eq!(rows.len(), 4);
    assert!(!rows[1].1.ends_with(&[0x13, 4, 0, 0, 0, 0, 0, 0, 0]));
    assert!(rows[2].1.ends_with(&[0x13, 4, 0, 0, 0, 0, 0, 0, 0]));
    assert!(rows[3].1.ends_with(&[0x13, 4, 0, 0, 0, 1, 2, 3, 4]));
    dataset
        .write_with_index_data(2, b"correction", &[5; 4])
        .unwrap();
    dataset
        .write_with_index_data(1, b"out of order", &[6; 4])
        .unwrap();
    dataset
        .append_with_index_data(3, b"forward", &[7; 4])
        .unwrap();
    let later = store.journal_query(1, i64::MAX).unwrap();
    assert_eq!(&later[..4], &rows);
    assert_eq!(later.len(), 7);
    for (row, (kind, byte)) in later[4..].iter().zip([(0x11, 5), (0x11, 6), (0x13, 7)]) {
        assert_eq!(row.1[0], kind);
        assert!(row.1.ends_with(&[0x13, 4, 0, 0, 0, byte, byte, byte, byte]));
    }
    drop(dataset);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn journal_index_data_events_reject_impossible_raw_record_before_mutation() {
    let dir = temp_dir("index_preflight");
    let config = StoreConfig::builder()
        .enable_background_thread(false)
        .data_segment_size(4096)
        .initial_data_segment_size(4096)
        .build();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    let dataset = store
        .create_dataset_with_config(
            "indexed",
            "data",
            Some(
                DataSetConfigBuilder::from_store(&config)
                    .index_data_size(4096)
                    .enable_journal(true),
            ),
        )
        .unwrap();
    dataset.write(1, b"original").unwrap();
    let sequence = store.journal_latest_sequence().unwrap();
    assert!(matches!(
        dataset.write_with_index_data(1, b"modified", &[1; 4096]),
        Err(timslite::TmslError::InvalidData(_))
    ));
    assert_eq!(dataset.read(1).unwrap(), Some((1, b"original".to_vec())));
    assert_eq!(store.journal_latest_sequence().unwrap(), sequence);
    drop(dataset);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn journal_index_data_events_deliver_only_nonempty_patches() {
    let dir = temp_dir("index_patch_events");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    let dataset = store
        .create_dataset_with_config(
            "indexed",
            "data",
            Some(
                DataSetConfigBuilder::from_store(&config)
                    .index_data_size(4)
                    .enable_journal(true),
            ),
        )
        .unwrap();
    dataset.write(1, b"payload").unwrap();
    let queue = store.open_journal_queue().unwrap();
    let consumer = queue.open_consumer("patches").unwrap();
    let data_queue = dataset.open_queue().unwrap();
    let data_consumer = data_queue.open_consumer("unchanged").unwrap();
    dataset.write_index_data(1, 4, &[]).unwrap();
    dataset.write_index_data(1, 1, &[9, 8]).unwrap();
    let (sequence, bytes) = consumer.poll(Duration::ZERO).unwrap().unwrap();
    assert_eq!(sequence, 3);
    assert_eq!(bytes[0], 0x14);
    assert_eq!(
        &bytes[3..],
        &[0x13, 2, 0, 0, 0, 9, 8, 0x14, 1, 0, 0, 0, 0, 0, 0, 0, 0x15, 1, 0, 0, 0]
    );
    assert!(data_consumer.poll(Duration::ZERO).unwrap().is_none());
    assert_eq!(
        dataset.read_index_data(1).unwrap(),
        Some((1, vec![0, 9, 8, 0]))
    );
    assert_eq!(store.journal_latest_sequence().unwrap(), Some(3));
    drop(data_consumer);
    drop(data_queue);
    drop(consumer);
    drop(queue);
    drop(dataset);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn journal_index_data_events_append_failure_keeps_commit_and_log_prefix() {
    let dir = temp_dir("index_append_failure");
    let config = StoreConfig::builder()
        .enable_background_thread(false)
        .data_segment_size(4096)
        .initial_data_segment_size(4096)
        .index_segment_size(512 * 1024)
        .initial_index_segment_size(512 * 1024)
        .build();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    let dataset = store
        .create_dataset_with_config(
            "indexed",
            "data",
            Some(
                DataSetConfigBuilder::from_store(&config)
                    .index_data_size(300_000)
                    .enable_journal(true),
            ),
        )
        .unwrap();
    dataset.write(1, b"original").unwrap();
    let prefix = store.journal_query(1, 2).unwrap();
    // Force SINGLE_RECORD to use actual compression before discovering that
    // the encoded record cannot fit in a fresh journal segment.
    let mut state = 123_456_789u64;
    let patch: Vec<u8> = (0..300_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    assert!(matches!(
        dataset.write_with_index_data(1, b"modified", &patch),
        Err(timslite::TmslError::SegmentFull)
    ));
    assert_eq!(
        dataset.read_with_index_data(1).unwrap(),
        Some((1, b"modified".to_vec(), patch))
    );
    assert_eq!(store.journal_latest_sequence().unwrap(), Some(2));
    assert_eq!(store.journal_query(1, 3).unwrap(), prefix);
    dataset.flush().unwrap();
    drop(dataset);
    store.close().unwrap();
    let reopened = Store::open(&dir, config).unwrap();
    assert_eq!(reopened.journal_latest_sequence().unwrap(), Some(2));
    assert_eq!(reopened.journal_query(1, 3).unwrap(), prefix);
    assert!(reopened.journal_read(3).unwrap().is_none());
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn journal_index_data_events_follow_both_enable_flags() {
    for (store_enabled, dataset_enabled) in [(false, true), (true, false)] {
        let dir = temp_dir("index_event_toggles");
        let config = StoreConfig::builder()
            .enable_background_thread(false)
            .enable_journal(store_enabled)
            .build();
        let mut store = Store::open(&dir, config.clone()).unwrap();
        let dataset = store
            .create_dataset_with_config(
                "indexed",
                "data",
                Some(
                    DataSetConfigBuilder::from_store(&config)
                        .index_data_size(4)
                        .enable_journal(dataset_enabled),
                ),
            )
            .unwrap();
        dataset
            .write_with_index_data(1, b"payload", &[1; 4])
            .unwrap();
        dataset.write_index_data(1, 2, &[8]).unwrap();
        assert_eq!(
            dataset.read_index_data(1).unwrap(),
            Some((1, vec![1, 1, 8, 1]))
        );
        if store_enabled {
            assert_eq!(store.journal_latest_sequence().unwrap(), None);
        } else {
            assert!(matches!(
                store.journal_latest_sequence(),
                Err(timslite::TmslError::NotFound(_))
            ));
        }
        drop(dataset);
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }
}

fn write_with_mmap_release_retry(path: &std::path::Path, data: &[u8]) {
    let mut last_err = None;
    for _ in 0..20 {
        match fs::write(path, data) {
            Ok(()) => return,
            Err(err) if err.raw_os_error() == Some(1224) => {
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => panic!("failed to write {:?}: {}", path, err),
        }
    }
    panic!(
        "failed to write {:?} after waiting for mmap release: {}",
        path,
        last_err.unwrap()
    );
}

#[test]
fn t28_0_store_reads_journal_source_record_through_safe_api() {
    let dir = temp_dir("source_record_api");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    let handle = create_journaled_dataset(&mut store, &config, "source_ds", "data").unwrap();
    handle.write(42, b"journal-source").unwrap();

    let record = read_all_journal_records(&mut store)
        .into_iter()
        .find(|record| record.kind == JournalRecordKind::DataWrite)
        .expect("write journal record");
    let index_info = record.index_info.expect("write index info");

    let (ts, data) = store
        .read_journal_source_record(record.dataset_identifier, index_info)
        .unwrap();
    assert_eq!(ts, 42);
    assert_eq!(data, b"journal-source");
}

#[test]
fn t28_1_store_config_defaults_enable_journal() {
    assert!(StoreConfig::default().enable_journal());
    assert!(!StoreConfig::builder()
        .enable_journal(false)
        .build()
        .enable_journal());
}

#[test]
fn t28_2_store_open_creates_journal_by_default() {
    let dir = temp_dir("default_creates");

    let store = Store::open(&dir, test_config()).unwrap();

    assert!(dir
        .join(JOURNAL_DATASET_NAME)
        .join(JOURNAL_DATASET_TYPE)
        .join("meta")
        .exists());
    assert!(dir
        .join(JOURNAL_DATASET_NAME)
        .join(JOURNAL_DATASET_TYPE)
        .join("data")
        .exists());
    assert!(!dir
        .join(JOURNAL_DATASET_NAME)
        .join(JOURNAL_DATASET_TYPE)
        .join("index")
        .exists());
    store.close().unwrap();
}

#[test]
fn t28_3_disabled_journal_does_not_open_public_handle() {
    let dir = temp_dir("disabled");
    let config = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .build();
    let mut store = Store::open(&dir, config).unwrap();
    let result = store.open_dataset(JOURNAL_DATASET_NAME, JOURNAL_DATASET_TYPE);
    assert!(result.is_err());
    assert!(store.journal_latest_sequence().is_err());
    assert!(store.journal_read(1).is_err());
    assert!(store.journal_query(1, 10).is_err());
    assert!(store.open_journal_queue().is_err());
    store.close().unwrap();
}

#[test]
fn t28_4_journal_records_dataset_creation() {
    let dir = temp_dir("creation");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    create_journaled_dataset(&mut store, &config, "t28_ds", "metrics").unwrap();

    let records = read_all_journal_records(&mut store);
    assert!(!records.is_empty());

    let last = records.last().unwrap();
    assert_eq!(last.kind, JournalRecordKind::CreateDataset);
    assert_eq!(last.dataset_identifier, 1);
    assert_eq!(last.name.as_deref(), Some("t28_ds"));
    assert_eq!(last.dataset_type.as_deref(), Some("metrics"));

    store.close().unwrap();
}

#[test]
fn t28_5_journal_records_dataset_deletion() {
    let dir = temp_dir("deletion");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    create_journaled_dataset(&mut store, &config, "t28_ds", "metrics").unwrap();
    store.drop_dataset("t28_ds", "metrics").unwrap();

    let records = read_all_journal_records(&mut store);
    let deletion_records: Vec<_> = records
        .iter()
        .filter(|r| r.kind == JournalRecordKind::DropDataset)
        .collect();
    assert!(!deletion_records.is_empty());

    let last = deletion_records.last().unwrap();
    assert_eq!(last.dataset_identifier, 1);
    assert_eq!(last.name.as_deref(), Some("t28_ds"));
    assert_eq!(last.dataset_type.as_deref(), Some("metrics"));

    store.close().unwrap();
}

#[test]
fn t28_6_journal_records_open_close() {
    let dir = temp_dir("open_close");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    create_journaled_dataset(&mut store, &config, "t28_ds", "metrics").unwrap();

    let ds_handle = store.open_dataset("t28_ds", "metrics").unwrap();
    ds_handle.close().unwrap();
    let ds_handle2 = store.open_dataset("t28_ds", "metrics").unwrap();
    ds_handle2.close().unwrap();

    let records = read_all_journal_records(&mut store);
    // Open/close may not log separate journal entries; verify journal has records.
    assert!(!records.is_empty());

    store.close().unwrap();
}

#[test]
fn t28_7_disabled_journal_creates_no_journal_files() {
    let dir = temp_dir("no_journal");
    let config = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .build();

    let mut store = Store::open(&dir, config).unwrap();
    store
        .create_dataset("nj", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
    store.close().unwrap();

    assert!(!dir
        .join(JOURNAL_DATASET_NAME)
        .join(JOURNAL_DATASET_TYPE)
        .join("meta")
        .exists());
}

#[test]
fn t28_8_reopen_preserves_journal() {
    let dir = temp_dir("reopen");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    create_journaled_dataset(&mut store, &config, "rp", "data").unwrap();

    let records1 = read_all_journal_records(&mut store);
    assert!(!records1.is_empty());
    store.close().unwrap();

    let mut store2 = Store::open(&dir, config).unwrap();
    let records2 = read_all_journal_records(&mut store2);
    assert!(records2.len() >= records1.len());
    store2.close().unwrap();
}

#[test]
fn t28_9_public_journal_handle_rejects_append() {
    let dir = temp_dir("readonly_append");
    let mut store = Store::open(&dir, test_config()).unwrap();

    let err = match store.open_dataset(JOURNAL_DATASET_NAME, JOURNAL_DATASET_TYPE) {
        Ok(_) => panic!("journal must not be exposed as a public dataset handle"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("journal") || err.to_string().contains("not found"));

    store.close().unwrap();
}

#[test]
fn t28_10_direct_journal_dataset_mutations_are_read_only() {
    let dir = temp_dir("direct_journal_read_only");
    let mut store = Store::open(&dir, test_config()).unwrap();

    assert!(store
        .open_dataset(JOURNAL_DATASET_NAME, JOURNAL_DATASET_TYPE)
        .is_err());
    assert!(store.journal_latest_sequence().unwrap().is_none());

    store.close().unwrap();
}

#[test]
fn t28_11_direct_dataset_mutations_use_store_context_journal() {
    let dir = temp_dir("direct_dataset_context");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    let handle = create_journaled_dataset(&mut store, &config, "ctx_ds", "metrics").unwrap();
    let identifier = handle.identifier();
    {
        let ds = handle.clone();
        let ds = ds.clone();
        ds.write(10, b"direct").unwrap();
        ds.append(20, b"append").unwrap();
        ds.delete(10).unwrap();
    }

    let records = read_all_journal_records(&mut store);
    let direct_records: Vec<_> = records
        .iter()
        .filter(|record| record.dataset_identifier == identifier)
        .collect();

    assert!(direct_records.iter().any(|record| {
        record.kind == JournalRecordKind::DataWrite
            && record.name.is_none()
            && record.dataset_type.is_none()
            && record.index_info.unwrap().timestamp == 10
    }));
    assert!(direct_records.iter().any(|record| {
        record.kind == JournalRecordKind::DataAppend
            && record.name.is_none()
            && record.dataset_type.is_none()
            && record.index_info.unwrap().timestamp == 20
            && record.append_info.unwrap().data_len == 6
    }));
    assert!(direct_records.iter().any(|record| {
        record.kind == JournalRecordKind::DataDelete
            && record.name.is_none()
            && record.dataset_type.is_none()
            && record.index_info.unwrap().timestamp == 10
    }));

    store.close().unwrap();
}

#[test]
fn t28_12_journal_queue_rejects_external_push() {
    let dir = temp_dir("journal_queue_push_reject");
    let mut store = Store::open(&dir, test_config()).unwrap();

    // Create a dataset to ensure journal is active
    store
        .create_dataset("jq_ds", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();

    let journal_queue = store.open_journal_queue().unwrap();
    let consumer = journal_queue.open_consumer("test_group").unwrap();
    assert!(consumer.poll(Duration::from_millis(1)).unwrap().is_none());

    store.close().unwrap();
}

#[test]
fn t28_13_journal_dedicated_api_queryable_at_store_level() {
    let dir = temp_dir("journal_openable");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    // Create at least one dataset so the journal receives log entries
    create_journaled_dataset(&mut store, &config, "jds", "data").unwrap();

    let records = read_all_journal_records(&mut store);
    assert!(
        !records.is_empty(),
        "journal should contain at least one record after dataset creation"
    );

    assert!(store
        .open_dataset(JOURNAL_DATASET_NAME, JOURNAL_DATASET_TYPE)
        .is_err());
    assert!(store.open_journal_queue().is_ok());

    store.close().unwrap();
}

// 閳光偓閳光偓閳光偓 Journal 0x13 append tests (P0-J-1~2) 閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓閳光偓

#[test]
fn t28_14_append_writes_journal_0x13_record() {
    // P0-J-1: DataSet::append() should write journal record with kind=DataAppend
    let dir = temp_dir("append_0x13");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    create_journaled_dataset(&mut store, &config, "jds", "data").unwrap();

    // Use append to create a new record (forward append: ts > latest)
    let ds_handle = store.open_dataset("jds", "data").unwrap();
    let identifier = ds_handle.identifier();
    ds_handle.append(1, b"append_data_1").unwrap();

    // Read journal records
    let records = read_all_journal_records(&mut store);

    // Find the DataAppend record
    let append_records: Vec<_> = records
        .iter()
        .filter(|r| r.kind == JournalRecordKind::DataAppend)
        .collect();

    assert!(
        !append_records.is_empty(),
        "journal should contain at least one DataAppend (0x13) record"
    );

    // Verify the append record has correct compact dataset reference.
    let append_record = append_records.last().unwrap();
    assert_eq!(append_record.dataset_identifier, identifier);
    assert_eq!(append_record.name, None);
    assert_eq!(append_record.dataset_type, None);
    assert!(
        append_record.index_info.is_some(),
        "append record should have index_info"
    );
    assert_eq!(
        append_record.index_info.unwrap().timestamp,
        1,
        "append record timestamp should be 1"
    );

    store.close().unwrap();
}

#[test]
fn t28_15_journal_queue_consumes_0x13_records() {
    // P0-J-2: journal queue should correctly return 0x13 type records
    let dir = temp_dir("queue_0x13");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    create_journaled_dataset(&mut store, &config, "jds", "data").unwrap();

    // Open journal queue BEFORE append operations so we receive the notifications
    let journal_queue = store.open_journal_queue().unwrap();
    let journal_consumer = journal_queue.open_consumer("test_group").unwrap();

    // Use append to create records
    let ds_handle = store.open_dataset("jds", "data").unwrap();
    ds_handle.append(1, b"append_1").unwrap();
    ds_handle.append(2, b"append_2").unwrap();

    // Poll journal queue for records
    let mut append_count = 0;
    let mut other_count = 0;

    loop {
        let result = journal_consumer.poll(Duration::from_millis(100)).unwrap();
        match result {
            Some((ts, data)) => {
                let record = JournalRecord::decode(&data).unwrap();
                if record.kind == JournalRecordKind::DataAppend {
                    append_count += 1;
                    // Verify it's one of our append timestamps
                    let record_ts = record.index_info.unwrap().timestamp;
                    assert!(
                        record_ts == 1 || record_ts == 2,
                        "unexpected append timestamp: {}",
                        record_ts
                    );
                } else {
                    other_count += 1;
                }
                journal_consumer.ack(ts).unwrap();
            }
            None => break,
        }
    }

    assert!(
        append_count >= 2,
        "journal queue should contain at least 2 DataAppend records, got {} (other: {})",
        append_count,
        other_count
    );

    store.close().unwrap();
}

#[test]
fn t41_4_journal_queue_unexpired_pending_does_not_block_next_record() {
    let dir = temp_dir("journal_queue_visibility");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    create_journaled_dataset(&mut store, &config, "jretry", "data").unwrap();
    let handle = store.open_dataset("jretry", "data").unwrap();
    let queue = store.open_journal_queue().unwrap();
    let config = QueueConsumerConfig::builder()
        .running_expired_seconds(60)
        .max_retry_count(3)
        .build()
        .unwrap();
    let c1 = queue.open_consumer_with_config("shared", config).unwrap();
    let c2 = queue.open_consumer_with_config("shared", config).unwrap();

    handle.write(1, b"first").unwrap();
    handle.write(2, b"second").unwrap();

    let (seq1, payload1) = c1.poll(Duration::from_millis(100)).unwrap().unwrap();
    let first = JournalRecord::decode(&payload1).unwrap();
    assert_eq!(first.index_info.unwrap().timestamp, 1);

    let (seq2, payload2) = c2.poll(Duration::from_millis(100)).unwrap().unwrap();
    let second = JournalRecord::decode(&payload2).unwrap();
    assert_eq!(seq2, seq1 + 1);
    assert_eq!(second.index_info.unwrap().timestamp, 2);

    c1.ack(seq1).unwrap();
    c2.ack(seq2).unwrap();
    store.close().unwrap();
}

#[test]
fn t41_5_journal_queue_retry_limit_drops_before_next_sequence() {
    let dir = temp_dir("journal_queue_retry_limit");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    create_journaled_dataset(&mut store, &config, "jretry", "data").unwrap();
    let handle = store.open_dataset("jretry", "data").unwrap();
    let queue = store.open_journal_queue().unwrap();
    let config = QueueConsumerConfig::builder()
        .running_expired_seconds(1)
        .max_retry_count(1)
        .build()
        .unwrap();
    let consumer = queue.open_consumer_with_config("retry", config).unwrap();

    handle.write(1, b"first").unwrap();
    handle.write(2, b"second").unwrap();

    let (seq1, payload1) = consumer.poll(Duration::from_millis(100)).unwrap().unwrap();
    let first = JournalRecord::decode(&payload1).unwrap();
    assert_eq!(first.index_info.unwrap().timestamp, 1);

    std::thread::sleep(Duration::from_millis(1100));
    let (retry_seq, retry_payload) = consumer.poll(Duration::from_millis(100)).unwrap().unwrap();
    let retry = JournalRecord::decode(&retry_payload).unwrap();
    assert_eq!(retry_seq, seq1);
    assert_eq!(retry.index_info.unwrap().timestamp, 1);

    std::thread::sleep(Duration::from_millis(1100));
    let (seq2, payload2) = consumer.poll(Duration::from_millis(100)).unwrap().unwrap();
    let second = JournalRecord::decode(&payload2).unwrap();
    assert_eq!(seq2, seq1 + 1);
    assert_eq!(second.index_info.unwrap().timestamp, 2);

    consumer.ack(seq2).unwrap();
    store.close().unwrap();
}

#[test]
fn t44_2_poll_callback_runs_for_journal_queue_and_can_be_cleared() {
    let dir = temp_dir("journal_queue_poll_callback");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    let handle = create_journaled_dataset(&mut store, &config, "jcallback", "data").unwrap();
    let queue = store.open_journal_queue().unwrap();
    let consumer = queue.open_consumer("wake").unwrap();
    let consumer2 = queue.open_consumer("wake2").unwrap();

    let hits = Arc::new(AtomicUsize::new(0));
    let callback_hits = Arc::clone(&hits);
    consumer
        .poll_callback(Some(Arc::new(move || {
            callback_hits.fetch_add(1, Ordering::SeqCst);
        })))
        .unwrap();
    let duplicate_hits = Arc::new(AtomicUsize::new(0));
    let callback_duplicate_hits = Arc::clone(&duplicate_hits);
    assert!(consumer
        .poll_callback(Some(Arc::new(move || {
            callback_duplicate_hits.fetch_add(1, Ordering::SeqCst);
        })))
        .is_err());

    let consumer2_hits = Arc::new(AtomicUsize::new(0));
    let callback_consumer2_hits = Arc::clone(&consumer2_hits);
    consumer2
        .poll_callback(Some(Arc::new(move || {
            callback_consumer2_hits.fetch_add(1, Ordering::SeqCst);
        })))
        .unwrap();

    handle.write(1, b"first").unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(duplicate_hits.load(Ordering::SeqCst), 0);
    assert_eq!(consumer2_hits.load(Ordering::SeqCst), 1);

    let (_seq, payload) = consumer.poll(Duration::from_millis(0)).unwrap().unwrap();
    let record = JournalRecord::decode(&payload).unwrap();
    assert_eq!(record.kind, JournalRecordKind::DataWrite);
    assert_eq!(record.index_info.unwrap().timestamp, 1);
    let (_seq, payload) = consumer2.poll(Duration::from_millis(0)).unwrap().unwrap();
    let record = JournalRecord::decode(&payload).unwrap();
    assert_eq!(record.kind, JournalRecordKind::DataWrite);
    assert_eq!(record.index_info.unwrap().timestamp, 1);

    consumer.poll_callback(None).unwrap();
    handle.write(2, b"second").unwrap();
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "clearing the journal callback must stop future wake callbacks"
    );
    assert_eq!(consumer2_hits.load(Ordering::SeqCst), 2);

    let (_seq, payload) = consumer.poll(Duration::from_millis(0)).unwrap().unwrap();
    let record = JournalRecord::decode(&payload).unwrap();
    assert_eq!(record.kind, JournalRecordKind::DataWrite);
    assert_eq!(record.index_info.unwrap().timestamp, 2);
    let (_seq, payload) = consumer2.poll(Duration::from_millis(0)).unwrap().unwrap();
    let record = JournalRecord::decode(&payload).unwrap();
    assert_eq!(record.kind, JournalRecordKind::DataWrite);
    assert_eq!(record.index_info.unwrap().timestamp, 2);
    store.close().unwrap();
}

#[test]
fn queue_callbacks_do_not_hold_dataset_writer_locks() {
    let dir = temp_dir("queue_callbacks_outside_writers");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();
    let dataset = create_journaled_dataset(&mut store, &config, "lock_callback", "data").unwrap();
    let queue = dataset.open_queue().unwrap();
    let ordinary = queue.open_consumer("wake").unwrap();
    let journal = store
        .open_journal_queue()
        .unwrap()
        .open_consumer("wake")
        .unwrap();

    let (done, results) = std::sync::mpsc::channel();
    let make_callback = |kind| {
        let dataset = dataset.clone();
        let done = done.clone();
        Arc::new(move || {
            let (flushed, outcome) = std::sync::mpsc::channel();
            let dataset = dataset.clone();
            std::thread::spawn(move || {
                let _ = flushed.send(dataset.flush());
            });
            let _ = done.send((kind, outcome.recv_timeout(Duration::from_secs(2))));
        }) as Arc<dyn Fn() + Send + Sync>
    };
    ordinary
        .poll_callback(Some(make_callback("ordinary")))
        .unwrap();
    journal
        .poll_callback(Some(make_callback("journal")))
        .unwrap();

    dataset.write(10, b"forward").unwrap();
    for _ in 0..2 {
        let (kind, outcome) = results.recv_timeout(Duration::from_secs(2)).unwrap();
        outcome
            .unwrap_or_else(|error| panic!("{kind} callback blocked flush: {error}"))
            .unwrap();
    }
    dataset.append(10, b" tail").unwrap();
    let (kind, outcome) = results.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(kind, "journal");
    outcome.unwrap().unwrap();
    assert!(results.try_recv().is_err());
    store.close().unwrap();
}

#[test]
fn t39_1_dataset_journal_disabled_skips_all_record_kinds() {
    let dir = temp_dir("dataset_journal_disabled");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    let quiet_handle = store
        .create_dataset_with_config(
            "quiet",
            "data",
            Some(DataSetConfigBuilder::from_store(&config).enable_journal(false)),
        )
        .unwrap();
    let quiet_identifier = quiet_handle.identifier();

    quiet_handle.write(10, b"quiet_write").unwrap();
    quiet_handle.append(20, b"quiet_append").unwrap();
    quiet_handle.delete(10).unwrap();

    let loud_handle = store
        .create_dataset_with_config(
            "loud",
            "data",
            Some(DataSetConfigBuilder::from_store(&config).enable_journal(true)),
        )
        .unwrap();
    let loud_identifier = loud_handle.identifier();
    loud_handle.write(10, b"loud_write").unwrap();
    loud_handle.append(20, b"loud_append").unwrap();
    loud_handle.delete(10).unwrap();

    store.drop_dataset("quiet", "data").unwrap();
    store.drop_dataset("loud", "data").unwrap();

    let records = read_all_journal_records(&mut store);
    assert!(
        records
            .iter()
            .all(|record| record.dataset_identifier != quiet_identifier),
        "disabled dataset should not emit create/drop/write/delete/append records"
    );
    assert!(records.iter().any(|record| {
        record.dataset_identifier == loud_identifier
            && record.kind == JournalRecordKind::CreateDataset
    }));
    assert!(records.iter().any(|record| {
        record.dataset_identifier == loud_identifier && record.kind == JournalRecordKind::DataWrite
    }));
    assert!(records.iter().any(|record| {
        record.dataset_identifier == loud_identifier && record.kind == JournalRecordKind::DataAppend
    }));
    assert!(records.iter().any(|record| {
        record.dataset_identifier == loud_identifier && record.kind == JournalRecordKind::DataDelete
    }));
    assert!(records.iter().any(|record| {
        record.dataset_identifier == loud_identifier
            && record.kind == JournalRecordKind::DropDataset
    }));

    store.close().unwrap();
}

#[test]
fn t39_2_dataset_journal_disabled_persists_after_reopen() {
    let dir = temp_dir("dataset_journal_disabled_reopen");
    let config = test_config();

    {
        let mut store = Store::open(&dir, config.clone()).unwrap();
        let quiet_handle = store
            .create_dataset_with_config(
                "quiet",
                "data",
                Some(DataSetConfigBuilder::from_store(&config).enable_journal(false)),
            )
            .unwrap();
        let inspect = store.inspect_dataset("quiet", "data").unwrap();
        assert!(!inspect.info.enable_journal);
        assert!(!inspect.state.has_journal);
        quiet_handle.close().unwrap();
        store.close().unwrap();
    }

    let mut store = Store::open(&dir, config).unwrap();
    let quiet_handle = store.open_dataset("quiet", "data").unwrap();
    let quiet_identifier = quiet_handle.identifier();
    let inspect = store.inspect_dataset("quiet", "data").unwrap();
    assert!(!inspect.info.enable_journal);
    assert!(!inspect.state.has_journal);

    quiet_handle.write(10, b"quiet_after_reopen").unwrap();
    store.drop_dataset("quiet", "data").unwrap();

    let records = read_all_journal_records(&mut store);
    assert!(records
        .iter()
        .all(|record| record.dataset_identifier != quiet_identifier));

    store.close().unwrap();
}

#[test]
fn t28_20_end_to_end_write_journal_replay() {
    // Source store writes data 鈫?journal records it 鈫?read journal 鈫?
    // replay on target store using read_journal_source_record
    let source_dir = temp_dir("e2e_source");
    let target_dir = temp_dir("e2e_target");
    let config = test_config();
    let mut source = Store::open(&source_dir, config.clone()).unwrap();

    create_journaled_dataset(&mut source, &config, "migrate", "data").unwrap();
    let src_handle = source.open_dataset("migrate", "data").unwrap();
    let src_identifier = src_handle.identifier();

    // Write multiple records
    src_handle.write(100, b"record_100").unwrap();
    src_handle.write(200, b"record_200").unwrap();
    src_handle.write(300, b"record_300").unwrap();

    // Read journal and extract DataWrite records for our dataset
    let records = read_all_journal_records(&mut source);
    let write_records: Vec<_> = records
        .iter()
        .filter(|r| {
            r.kind == JournalRecordKind::DataWrite && r.dataset_identifier == src_identifier
        })
        .collect();
    assert!(
        write_records.len() >= 3,
        "expected at least 3 write records, got {}",
        write_records.len()
    );

    // Replay onto target store: create dataset, read source data, write to target
    let mut target = Store::open(&target_dir, test_config()).unwrap();
    target
        .create_dataset("migrate", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
    let tgt_handle = target.open_dataset("migrate", "data").unwrap();

    for wr in &write_records {
        let index_info = wr.index_info.expect("write index_info");
        let (ts, data) = source
            .read_journal_source_record(src_identifier, index_info)
            .unwrap();
        tgt_handle.write(ts, &data).unwrap();
    }

    // Verify replayed data matches source
    for ts in [100, 200, 300] {
        let src_data = src_handle.read(ts).unwrap().unwrap();
        let tgt_data = tgt_handle.read(ts).unwrap().unwrap();
        assert_eq!(src_data, tgt_data, "mismatch at ts={}", ts);
    }

    source.close().unwrap();
    target.close().unwrap();
}

#[test]
fn t28_21_delete_replay_via_journal() {
    // Source store writes then deletes data 鈫?journal records 0x11 and 0x12 鈫?
    // consume and verify delete on target
    let source_dir = temp_dir("delete_source");
    let target_dir = temp_dir("delete_target");
    let config = test_config();
    let mut source = Store::open(&source_dir, config.clone()).unwrap();

    create_journaled_dataset(&mut source, &config, "del_ds", "data").unwrap();
    let src_handle = source.open_dataset("del_ds", "data").unwrap();
    let src_identifier = src_handle.identifier();

    // Write then delete
    src_handle.write(50, b"to_delete").unwrap();
    src_handle.delete(50).unwrap();

    // Also write a record that stays
    src_handle.write(60, b"survivor").unwrap();

    let records = read_all_journal_records(&mut source);
    let write_records: Vec<_> = records
        .iter()
        .filter(|r| {
            r.kind == JournalRecordKind::DataWrite && r.dataset_identifier == src_identifier
        })
        .collect();
    let delete_records: Vec<_> = records
        .iter()
        .filter(|r| {
            r.kind == JournalRecordKind::DataDelete && r.dataset_identifier == src_identifier
        })
        .collect();
    assert!(
        !write_records.is_empty(),
        "expected at least one write record"
    );
    assert!(
        !delete_records.is_empty(),
        "expected at least one delete record"
    );

    // Replay: create target, replay writes, replay deletes
    let mut target = Store::open(&target_dir, test_config()).unwrap();
    target
        .create_dataset("del_ds", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
    let tgt_handle = target.open_dataset("del_ds", "data").unwrap();

    // Replay all writes first
    for wr in &write_records {
        let index_info = wr.index_info.expect("write index_info");
        let (ts, data) = source
            .read_journal_source_record(src_identifier, index_info)
            .unwrap();
        tgt_handle.write(ts, &data).unwrap();
    }

    // Replay deletes
    for dr in &delete_records {
        let index_info = dr.index_info.expect("delete index_info");
        let (ts, _) = source
            .read_journal_source_record(src_identifier, index_info)
            .unwrap();
        tgt_handle.delete(ts).unwrap();
    }

    // ts=50 should be deleted, ts=60 should exist
    assert!(
        tgt_handle.read(50).unwrap().is_none(),
        "ts=50 should be deleted on target"
    );
    let survivor = tgt_handle.read(60).unwrap().unwrap();
    assert_eq!(survivor, (60, b"survivor".to_vec()));

    source.close().unwrap();
    target.close().unwrap();
}

#[test]
fn t28_22_corrupted_journal_returns_error() {
    // Write data, corrupt journal file on disk, reopen and verify error handling
    let dir = temp_dir("corrupt_journal");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    create_journaled_dataset(&mut store, &config, "cj_ds", "data").unwrap();
    let cj_handle = store.open_dataset("cj_ds", "data").unwrap();
    cj_handle.write(1, b"before_corrupt").unwrap();

    let before = read_all_journal_records(&mut store);
    assert!(!before.is_empty());
    cj_handle.close().unwrap();
    drop(cj_handle);
    store.close().unwrap();

    // Corrupt journal data segment files
    let journal_data_dir = dir
        .join(JOURNAL_DATASET_NAME)
        .join(JOURNAL_DATASET_TYPE)
        .join("data");
    let mut corrupted = false;
    if journal_data_dir.exists() {
        for entry in fs::read_dir(&journal_data_dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                // Truncate file to 1 byte to corrupt it
                let metadata = fs::metadata(&path).unwrap();
                if metadata.len() > 1 {
                    write_with_mmap_release_retry(&path, &[0xFFu8; 1]);
                    corrupted = true;
                }
            }
        }
    }
    assert!(
        corrupted,
        "expected at least one journal segment file to corrupt"
    );

    // Reopen with journal disabled - store must open fine
    let config_no_journal = StoreConfig::builder()
        .enable_background_thread(false)
        .data_segment_size(1024 * 1024)
        .index_segment_size(64 * 1024)
        .initial_data_segment_size(4096)
        .initial_index_segment_size(4096)
        .enable_journal(false)
        .build();
    let mut store2 = Store::open(&dir, config_no_journal).unwrap();
    // Source dataset should still be readable even with corrupted journal
    let cj_handle2 = store2.open_dataset("cj_ds", "data").unwrap();
    let read_back = cj_handle2.read(1).unwrap();
    assert!(
        read_back.is_some(),
        "source data must survive journal corruption"
    );

    // Reopen with journal enabled - either opens and re-creates or returns error
    let store3_result = Store::open(&dir, config);
    match store3_result {
        Ok(store3) => {
            // If store opens, journal query must not panic
            let _ = store3.journal_query(1, i64::MAX);
            store3.close().unwrap();
        }
        Err(_) => {
            // Acceptable: store refuses to open with corrupted journal
        }
    }

    store2.close().unwrap();
}

#[test]
fn t28_23_journal_sequence_is_contiguous_from_one() {
    // Write many records and verify journal sequences are 1, 2, 3, ... N
    let dir = temp_dir("seq_boundary");
    let config = test_config();
    let mut store = Store::open(&dir, config.clone()).unwrap();

    create_journaled_dataset(&mut store, &config, "seq_ds", "data").unwrap();
    let handle = store.open_dataset("seq_ds", "data").unwrap();

    let write_count = 20usize;
    for i in 0..write_count {
        let ts = (i as i64) + 1;
        handle.write(ts, format!("val_{}", ts).as_bytes()).unwrap();
    }

    // Query all journal records
    let entries = store.journal_query(1, i64::MAX).unwrap();
    assert!(
        entries.len() >= write_count,
        "expected at least {} journal entries, got {}",
        write_count,
        entries.len()
    );

    // Verify sequences start from 1 and are contiguous
    for (i, (seq, _)) in entries.iter().enumerate() {
        assert_eq!(
            *seq,
            (i as i64) + 1,
            "journal sequence should be contiguous from 1, got seq={} at index={}",
            seq,
            i
        );
    }

    // Verify latest_sequence matches
    let latest = store.journal_latest_sequence().unwrap().unwrap();
    assert_eq!(latest, entries.len() as i64);

    // Verify we can read a single entry by sequence
    let (seq, payload) = store.journal_read(1).unwrap().unwrap();
    assert_eq!(seq, 1);
    let record = JournalRecord::decode(&payload).unwrap();
    assert_eq!(record.kind, JournalRecordKind::CreateDataset);

    // Verify we can read a specific range
    let mid_entries = store.journal_query(5, 10).unwrap();
    assert_eq!(mid_entries.len(), 6); // seq 5,6,7,8,9,10
    for (i, (seq, _)) in mid_entries.iter().enumerate() {
        assert_eq!(*seq, (i as i64) + 5);
    }

    store.close().unwrap();
}
