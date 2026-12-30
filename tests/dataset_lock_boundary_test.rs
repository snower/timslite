use std::sync::Barrier;
use std::thread;

use timslite::{Store, StoreConfig};

fn temp_dir() -> std::path::PathBuf {
    let mut dir = std::env::temp_dir();
    dir.push(format!(
        "timslite_dataset_lock_boundary_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn store_dataset_handle_keeps_latest_record_consistent_during_writes() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    store
        .create_dataset("shared", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
    let handle = store.open_dataset("shared", "data").unwrap();
    let dataset = handle.clone();

    let writer = {
        let dataset = dataset.clone();
        thread::spawn(move || {
            for ts in 1_i64..=128 {
                dataset.write(ts, &ts.to_le_bytes()).unwrap();
            }
        })
    };

    let reader = {
        let dataset = dataset.clone();
        thread::spawn(move || {
            for _ in 0..128 {
                if let Some((timestamp, data)) = dataset.read_latest().unwrap() {
                    assert_eq!(data, timestamp.to_le_bytes());
                }
            }
        })
    };

    writer.join().unwrap();
    reader.join().unwrap();

    let latest = dataset.read_latest().unwrap().unwrap();
    assert_eq!(latest.0, 128);
    assert_eq!(latest.1, 128_i64.to_le_bytes());
}

#[test]
fn point_reads_return_whole_records_or_conflict_during_correction_and_delete() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    store
        .create_dataset("shared", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
    let dataset = store.open_dataset("shared", "data").unwrap();
    let before = vec![0x3a; 129];
    let after = vec![0xb7; 997];
    dataset.write(7, &before).unwrap();
    let start = Barrier::new(2);
    thread::scope(|scope| {
        let writer = dataset.clone();
        let start = &start;
        let before = &before;
        let after = &after;
        scope.spawn(move || {
            start.wait();
            for _ in 0..128 {
                writer.write(7, after).unwrap();
                writer.delete(7).unwrap();
                writer.write(7, before).unwrap();
            }
        });
        start.wait();
        for _ in 0..256 {
            match dataset.read(7) {
                Ok(Some((timestamp, data))) => {
                    assert_eq!(timestamp, 7);
                    assert!(data == *before || data == *after);
                }
                Ok(None) => {}
                Err(timslite::TmslError::Io(error))
                    if error.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("unexpected point read error: {error}"),
            }
        }
    });
    assert_eq!(dataset.read(7).unwrap(), Some((7, before)));
}

#[test]
fn queue_push_rejects_timestamp_overflow_without_overwriting_latest() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    let dataset = store
        .create_dataset("shared", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
    dataset.write(i64::MAX, b"last").unwrap();
    let queue = dataset.open_queue().unwrap();

    let push = queue.push(b"oops");
    assert!(push.is_err(), "push reused the maximum timestamp: {push:?}");
    assert_eq!(
        dataset.read_latest().unwrap(),
        Some((i64::MAX, b"last".to_vec()))
    );
}

#[test]
fn queue_push_allocates_distinct_timestamps_under_contention() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    let dataset = store
        .create_dataset("shared", "data", 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
    let queue = dataset.open_queue().unwrap();
    let start = Barrier::new(4);
    let writes = thread::scope(|scope| {
        let producers: Vec<_> = (0_u8..4)
            .map(|producer| {
                let queue = &queue;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    (0_u8..16)
                        .map(|sequence| {
                            let payload = [producer, sequence];
                            (queue.push(&payload).unwrap(), payload)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        producers
            .into_iter()
            .flat_map(|producer| producer.join().unwrap())
            .collect::<Vec<_>>()
    });

    let mut timestamps: Vec<_> = writes.iter().map(|(timestamp, _)| *timestamp).collect();
    timestamps.sort_unstable();
    assert_eq!(timestamps, (1..=64).collect::<Vec<_>>());
    for (timestamp, payload) in writes {
        assert_eq!(
            dataset.read(timestamp).unwrap(),
            Some((timestamp, payload.to_vec()))
        );
    }
}
