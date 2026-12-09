//! Dataset dictionary tests: stable IDs, sorting, isolation, corruption,
//! read-only snapshots and lifecycle invalidation.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use timslite::{Store, StoreConfig, TmslError};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir() -> PathBuf {
    let base = std::env::temp_dir().join("timslite_dictionary_test");
    fs::create_dir_all(&base).unwrap();
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = base.join(format!(
        "{:?}_{id}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn create_dataset(store: &mut Store, name: &str, dataset_type: &str) {
    store
        .create_dataset(name, dataset_type, 1024 * 1024, 64 * 1024, 6, 0, 0)
        .unwrap();
}

fn dictionary_file(dir: &Path, name: &str, dataset_type: &str, dictionary: &str) -> PathBuf {
    dir.join(name)
        .join(dataset_type)
        .join("dictionary")
        .join(dictionary)
}

#[test]
fn assigns_from_one_and_keeps_ids_across_reopen() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");

    let handle = store.open_dataset("metrics", "raw").unwrap();
    {
        let dict = handle.open_dictionary("station").unwrap();
        assert_eq!(dict.key_identifier("北京北站").unwrap(), 1);
        assert_eq!(dict.key_identifier("Shanghai West").unwrap(), 2);
        assert_eq!(dict.key_identifier("广州南站").unwrap(), 3);
        // Existing keys never allocate a new ID.
        assert_eq!(dict.key_identifier("北京北站").unwrap(), 1);
        assert_eq!(
            dict.list_keys().unwrap(),
            vec!["北京北站", "Shanghai West", "广州南站"]
        );
    }
    store.close().unwrap();

    // Reopen from disk: IDs are stable.
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    let handle = store.open_dataset("metrics", "raw").unwrap();
    let dict = handle.open_dictionary("station").unwrap();
    assert_eq!(dict.key_identifier("Shanghai West").unwrap(), 2);
    assert_eq!(dict.key_identifier("广州南站").unwrap(), 3);
    assert_eq!(
        dict.list_keys().unwrap(),
        vec!["北京北站", "Shanghai West", "广州南站"]
    );
    store.close().unwrap();
}

#[test]
fn list_keys_is_sorted_by_id_not_lexicographically() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();
    let dict = handle.open_dictionary("station").unwrap();

    assert_eq!(dict.key_identifier("zeta").unwrap(), 1);
    assert_eq!(dict.key_identifier("alpha").unwrap(), 2);
    assert_eq!(dict.key_identifier("mike").unwrap(), 3);
    assert_eq!(dict.list_keys().unwrap(), vec!["zeta", "alpha", "mike"]);

    store.close().unwrap();
}

#[test]
fn empty_dictionary_lists_empty_and_creates_file() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();

    let dict = handle.open_dictionary("station").unwrap();
    assert!(dict.list_keys().unwrap().is_empty());

    let path = dictionary_file(&dir, "metrics", "raw", "station");
    assert!(
        path.exists(),
        "writable open must create the dictionary file"
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);

    store.close().unwrap();
}

#[test]
fn dictionaries_and_dataset_types_allocate_independently() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    create_dataset(&mut store, "metrics", "hourly");
    create_dataset(&mut store, "sensors", "raw");

    let raw = store.open_dataset("metrics", "raw").unwrap();
    let station = raw.open_dictionary("station").unwrap();
    let metric = raw.open_dictionary("metric").unwrap();
    assert_eq!(station.key_identifier("north").unwrap(), 1);
    assert_eq!(metric.key_identifier("north").unwrap(), 1);
    assert_eq!(station.key_identifier("south").unwrap(), 2);

    let hourly = store.open_dataset("metrics", "hourly").unwrap();
    assert_eq!(
        hourly
            .open_dictionary("station")
            .unwrap()
            .key_identifier("north")
            .unwrap(),
        1
    );

    let sensors = store.open_dataset("sensors", "raw").unwrap();
    assert_eq!(
        sensors
            .open_dictionary("station")
            .unwrap()
            .key_identifier("north")
            .unwrap(),
        1
    );

    store.close().unwrap();
}

#[test]
fn concurrent_handles_never_duplicate_ids() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let dataset = store.open_dataset("metrics", "raw").unwrap();

    let mut threads = Vec::new();
    for i in 0..16 {
        let dataset = dataset.clone();
        threads.push(std::thread::spawn(move || {
            let dict = dataset.open_dictionary("concurrent").unwrap();
            let key = format!("key_{i}");
            dict.key_identifier(&key).unwrap()
        }));
    }

    let mut ids: Vec<u32> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(ids, (1..=16).collect::<Vec<u32>>());

    let dict = dataset.open_dictionary("concurrent").unwrap();
    assert_eq!(dict.list_keys().unwrap().len(), 16);

    store.close().unwrap();
}

#[test]
fn rejects_invalid_dictionary_names_and_case_aliases() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();

    assert!(matches!(
        handle.open_dictionary("bad/name"),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        handle.open_dictionary("bad name"),
        Err(TmslError::InvalidData(_))
    ));
    assert!(matches!(
        handle.open_dictionary(""),
        Err(TmslError::InvalidData(_))
    ));

    handle.open_dictionary("station").unwrap();
    assert!(
        matches!(
            handle.open_dictionary("Station"),
            Err(TmslError::AlreadyExists(_))
        ),
        "case alias must be rejected"
    );
    assert!(
        matches!(
            handle.open_dictionary("STATION"),
            Err(TmslError::AlreadyExists(_))
        ),
        "case alias must be rejected"
    );
    // Only the canonical file exists.
    let entries: Vec<String> = fs::read_dir(dir.join("metrics").join("raw").join("dictionary"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec!["station".to_string()]);

    store.close().unwrap();
}

#[test]
fn rejects_invalid_keys_without_allocating() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();
    let dict = handle.open_dictionary("station").unwrap();

    for bad in ["", "a,b", "line\nbreak", "carriage\rreturn"] {
        let result = dict.key_identifier(bad);
        assert!(
            result.is_err(),
            "key {bad:?} should be rejected, got {result:?}"
        );
    }
    assert!(dict.list_keys().unwrap().is_empty());

    store.close().unwrap();
}

#[test]
fn rejects_corrupted_files_without_partial_publication() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();

    let cases: &[(&str, &[u8])] = &[
        ("half_line", b"a,1"),
        ("empty_line", b"a,1\n\nb,2\n"),
        ("skipped_id", b"a,1\nb,3\n"),
        ("duplicate_key", b"a,1\na,2\n"),
        ("duplicate_id", b"a,1\nb,1\n"),
        ("zero_id", b"a,0\n"),
        ("leading_zero", b"a,01\n"),
        ("overflow_id", b"a,1\nb,4294967296\n"),
        ("bad_utf8", b"a\xFF,1\n"),
        ("missing_comma", b"a1\n"),
        ("missing_id", b"a,\n"),
        ("trailing_comma", b"a,1,\n"),
    ];

    let dict_dir = dir.join("metrics").join("raw").join("dictionary");
    fs::create_dir_all(&dict_dir).unwrap();
    for (name, content) in cases {
        fs::write(dict_dir.join(name), content).unwrap();
        let result = handle.open_dictionary(name);
        assert!(
            result.is_err(),
            "corrupted dictionary {name} must be rejected, got {:?}",
            result.err()
        );
    }

    store.close().unwrap();
}

#[test]
fn read_only_snapshot_does_not_refresh_or_allocate() {
    let dir = temp_dir();
    {
        let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
        create_dataset(&mut store, "metrics", "raw");
        let handle = store.open_dataset("metrics", "raw").unwrap();
        let dict = handle.open_dictionary("station").unwrap();
        dict.key_identifier("north").unwrap();
        store.close().unwrap();
    }

    let mut writer = Store::open(&dir, StoreConfig::default()).unwrap();
    let reader_config = StoreConfig::builder().read_only(Some(true)).build();
    let mut reader = Store::open(&dir, reader_config).unwrap();

    let reader_handle = reader.open_dataset("metrics", "raw").unwrap();
    let reader_dict = reader_handle.open_dictionary("station").unwrap();
    assert_eq!(reader_dict.key_identifier("north").unwrap(), 1);
    assert!(matches!(
        reader_dict.key_identifier("south"),
        Err(TmslError::NotFound(_))
    ));

    // Writer adds a key after the reader snapshot.
    {
        let writer_handle = writer.open_dataset("metrics", "raw").unwrap();
        let writer_dict = writer_handle.open_dictionary("station").unwrap();
        assert_eq!(writer_dict.key_identifier("south").unwrap(), 2);
    }

    // Snapshot does not observe the concurrent append until dataset reopen.
    assert!(matches!(
        reader_dict.key_identifier("south"),
        Err(TmslError::NotFound(_))
    ));
    assert_eq!(reader_dict.list_keys().unwrap(), vec!["north"]);

    reader_handle.close().unwrap();
    let reopened = reader.open_dataset("metrics", "raw").unwrap();
    let refreshed = reopened.open_dictionary("station").unwrap();
    assert_eq!(refreshed.key_identifier("south").unwrap(), 2);
    assert_eq!(refreshed.list_keys().unwrap(), vec!["north", "south"]);

    writer.close().unwrap();
}

#[test]
fn read_only_missing_dictionary_is_not_created() {
    let dir = temp_dir();
    {
        let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
        create_dataset(&mut store, "metrics", "raw");
        store.close().unwrap();
    }

    let reader_config = StoreConfig::builder().read_only(Some(true)).build();
    let mut reader = Store::open(&dir, reader_config).unwrap();
    let handle = reader.open_dataset("metrics", "raw").unwrap();

    assert!(matches!(
        handle.open_dictionary("absent"),
        Err(TmslError::NotFound(_))
    ));
    assert!(!dir.join("metrics").join("raw").join("dictionary").exists());
}

#[test]
fn missing_file_after_load_is_not_recreated() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();
    let dict = handle.open_dictionary("station").unwrap();
    assert_eq!(dict.key_identifier("north").unwrap(), 1);

    let path = dictionary_file(&dir, "metrics", "raw", "station");
    fs::remove_file(&path).unwrap();

    // Already loaded keys still resolve from the cache without file I/O.
    assert_eq!(dict.key_identifier("north").unwrap(), 1);
    // A new ID must not recreate the vanished file.
    assert!(dict.key_identifier("south").is_err());
    assert!(
        !path.exists(),
        "allocation must not recreate a missing file"
    );

    store.close().unwrap();
}

#[test]
fn closed_dataset_invalidates_dictionary_handles() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();
    let dict = handle.open_dictionary("station").unwrap();
    assert_eq!(dict.key_identifier("north").unwrap(), 1);

    handle.close().unwrap();

    assert!(dict.key_identifier("north").is_err());
    assert!(dict.list_keys().is_err());

    let reopened = store.open_dataset("metrics", "raw").unwrap();
    let dict = reopened.open_dictionary("station").unwrap();
    assert_eq!(dict.key_identifier("north").unwrap(), 1);
    store.close().unwrap();
}

#[test]
fn stale_repeated_close_does_not_evict_replaced_instance() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");

    // First instance, then close it so the registry drops it.
    let stale = store.open_dataset("metrics", "raw").unwrap();
    stale
        .open_dictionary("station")
        .unwrap()
        .key_identifier("north")
        .unwrap();
    stale.close().unwrap();

    // Replacement instance with a live in-memory dictionary cache.
    let replacement = store.open_dataset("metrics", "raw").unwrap();
    let dict = replacement.open_dictionary("station").unwrap();
    assert_eq!(dict.key_identifier("north").unwrap(), 1);
    assert_eq!(dict.key_identifier("south").unwrap(), 2);

    // Remove the file so the live cache diverges from a fresh instance.
    let path = dictionary_file(&dir, "metrics", "raw", "station");
    fs::remove_file(&path).unwrap();

    // Repeated close on the stale instance must not evict the replacement.
    stale.close().unwrap();

    let still_live = store.open_dataset("metrics", "raw").unwrap();
    let shared = still_live.open_dictionary("station").unwrap();
    assert_eq!(
        shared.key_identifier("north").unwrap(),
        1,
        "replacement instance must stay registered and share its cache"
    );
    assert_eq!(shared.key_identifier("south").unwrap(), 2);
    assert!(
        shared.key_identifier("east").is_err(),
        "missing file must not be recreated by the replacement cache"
    );
    assert!(!path.exists());

    store.close().unwrap();
}

#[test]
fn concurrent_same_key_yields_one_id_and_one_row() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let dataset = store.open_dataset("metrics", "raw").unwrap();

    let mut threads = Vec::new();
    for _ in 0..16 {
        let dataset = dataset.clone();
        threads.push(std::thread::spawn(move || {
            let dict = dataset.open_dictionary("same").unwrap();
            dict.key_identifier("shared").unwrap()
        }));
    }

    let ids: Vec<u32> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(
        ids.iter().all(|id| *id == 1),
        "all concurrent lookups must observe ID 1: {ids:?}"
    );

    let content = fs::read_to_string(dictionary_file(&dir, "metrics", "raw", "same")).unwrap();
    assert_eq!(content, "shared,1\n");

    store.close().unwrap();
}

#[test]
fn rename_and_drop_invalidate_old_dictionary_handles() {
    let dir = temp_dir();
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    create_dataset(&mut store, "metrics", "raw");
    let handle = store.open_dataset("metrics", "raw").unwrap();
    let dict = handle.open_dictionary("station").unwrap();
    assert_eq!(dict.key_identifier("north").unwrap(), 1);

    store
        .rename_dataset("metrics", "raw", "renamed", "hourly")
        .unwrap();

    assert!(dict.key_identifier("north").is_err());
    assert!(dict.key_identifier("south").is_err());

    let moved = store.open_dataset("renamed", "hourly").unwrap();
    let moved_dict = moved.open_dictionary("station").unwrap();
    assert_eq!(moved_dict.key_identifier("north").unwrap(), 1);
    assert_eq!(moved_dict.key_identifier("south").unwrap(), 2);

    store.drop_dataset("renamed", "hourly").unwrap();
    assert!(moved_dict.key_identifier("north").is_err());
    assert!(!dir.join("renamed").join("hourly").exists());

    store.close().unwrap();
}

#[test]
fn dropping_store_fences_retained_dictionary_handles() {
    let dir = temp_dir();
    let (dataset, dict) = {
        let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
        create_dataset(&mut store, "metrics", "raw");
        let dataset = store.open_dataset("metrics", "raw").unwrap();
        let dict = dataset.open_dictionary("station").unwrap();
        assert_eq!(dict.key_identifier("north").unwrap(), 1);
        (dataset, dict)
    };

    // The Store is gone, so its writer lock has been released. A retained
    // dictionary handle must not be able to read or allocate against the file.
    assert!(dict.key_identifier("north").is_err());
    assert!(dict.key_identifier("south").is_err());
    assert!(dict.list_keys().is_err());

    // The retained dataset instance must be permanently fenced and unable to
    // reopen a fresh dictionary behind the released writer lock.
    assert!(dataset.open_dictionary("station").is_err());

    // A writable reopen must work independently, with no duplicate/stale IDs.
    let mut store = Store::open(&dir, StoreConfig::default()).unwrap();
    let reopened = store.open_dataset("metrics", "raw").unwrap();
    let reopened_dict = reopened.open_dictionary("station").unwrap();
    assert_eq!(reopened_dict.key_identifier("north").unwrap(), 1);
    assert_eq!(reopened_dict.key_identifier("south").unwrap(), 2);
    assert_eq!(reopened_dict.list_keys().unwrap(), vec!["north", "south"]);

    // Stale handles stay fenced even while a live Store owns the directory.
    assert!(dict.key_identifier("east").is_err());
    assert!(dataset.open_dictionary("station").is_err());

    store.close().unwrap();
}
