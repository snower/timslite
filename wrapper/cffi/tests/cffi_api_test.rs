use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_uchar, c_void};
use std::ptr;

use timslite::{INDEX_ENTRY_SIZE, INDEX_HEADER_SIZE};
use timslitecffi::*;

fn err_buf() -> Vec<c_char> {
    vec![0; 512]
}

unsafe fn c_string_array_to_vec(names: *mut *mut c_char, count: u32) -> Vec<String> {
    (0..count as usize)
        .map(|idx| CStr::from_ptr(*names.add(idx)).to_string_lossy().into_owned())
        .collect()
}

#[test]
fn cffi_dataset_read_and_queue_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let dir = CString::new(dir.path().to_string_lossy().as_bytes()).unwrap();
    let name = CString::new("sensor").unwrap();
    let kind = CString::new("temperature").unwrap();
    let group = CString::new("g1").unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null());

    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null());

    let mut latest_ts = 0;
    assert_eq!(
        tmsl_dataset_latest_timestamp(dataset, &mut latest_ts, err.as_mut_ptr(), err.len()),
        0
    );
    assert_eq!(latest_ts, i64::MIN);

    let payload_minus_two = b"minus-two";
    assert_eq!(
        tmsl_dataset_write(
            dataset,
            -2,
            payload_minus_two.as_ptr(),
            payload_minus_two.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    let payload_minus_one = b"minus-one";
    assert_eq!(
        tmsl_dataset_write(
            dataset,
            -1,
            payload_minus_one.as_ptr(),
            payload_minus_one.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );

    let payload = b"21.5";
    assert_eq!(
        tmsl_dataset_write(
            dataset,
            100,
            payload.as_ptr(),
            payload.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    let latest_payload = b"22.0";
    assert_eq!(
        tmsl_dataset_write(
            dataset,
            101,
            latest_payload.as_ptr(),
            latest_payload.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );

    let mut ts = 0i64;
    let mut data: *mut c_uchar = ptr::null_mut();
    let mut data_len = 0usize;
    assert_eq!(
        tmsl_dataset_read(
            dataset,
            100,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(ts, 100);
    let read = unsafe { std::slice::from_raw_parts(data, data_len) };
    assert_eq!(read, payload);
    tmsl_data_free(data.cast::<c_void>());

    data = ptr::null_mut();
    data_len = 0;
    assert_eq!(
        tmsl_dataset_read(
            dataset,
            -1,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(ts, -1);
    let read = unsafe { std::slice::from_raw_parts(data, data_len) };
    assert_eq!(read, payload_minus_one);
    tmsl_data_free(data.cast::<c_void>());

    data = ptr::null_mut();
    data_len = 0;
    assert_eq!(
        tmsl_dataset_read(
            dataset,
            -2,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(ts, -2);
    let read = unsafe { std::slice::from_raw_parts(data, data_len) };
    assert_eq!(read, payload_minus_two);
    tmsl_data_free(data.cast::<c_void>());

    let queue = tmsl_queue_open(dataset, err.as_mut_ptr(), err.len());
    assert_ne!(queue, 0);
    let consumer = tmsl_queue_consumer_open(queue, group.as_ptr(), err.as_mut_ptr(), err.len());
    assert_ne!(consumer, 0);
    let queued = b"queued";
    let queued_ts = tmsl_queue_push(
        queue,
        queued.as_ptr(),
        queued.len(),
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(queued_ts > 0);

    let mut poll_ts = 0i64;
    let mut poll_data: *mut c_uchar = ptr::null_mut();
    let mut poll_len = 0usize;
    assert_eq!(
        tmsl_queue_poll(
            consumer,
            100,
            &mut poll_ts,
            &mut poll_data,
            &mut poll_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(poll_ts, queued_ts);
    let polled = unsafe { std::slice::from_raw_parts(poll_data, poll_len) };
    assert_eq!(polled, queued);
    tmsl_data_free(poll_data.cast::<c_void>());
    assert_eq!(tmsl_queue_ack(consumer, poll_ts, err.as_mut_ptr(), err.len()), 0);

    assert_eq!(tmsl_queue_close(queue, err.as_mut_ptr(), err.len()), 0);
    assert_eq!(tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()), 0);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dataset_create_with_config_and_inspect_timestamp_units_per_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let dir = CString::new(dir.path().to_string_lossy().as_bytes()).unwrap();
    let name = CString::new("scale").unwrap();
    let kind = CString::new("micro").unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null());

    let config = TmslDatasetConfigFFI {
        version: 5,
        data_segment_size: 1024 * 1024,
        index_segment_size: 256 * 1024,
        initial_data_segment_size: 1024 * 1024,
        initial_index_segment_size: 256 * 1024,
        retention_window: 3_600_000_000,
        timestamp_units_per_seconds: 1_000_000,
        compress_level: 6,
        compress_type: 0,
        index_continuous: 0,
        enable_journal: 0,
        index_data_size: 0,
    };

    let dataset = tmsl_dataset_create_with_config(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        &config,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null(), "create error: {:?}", unsafe {
        CStr::from_ptr(err.as_ptr())
    });
    assert_eq!(tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()), 0);

    let mut result: TmslInspectResult = unsafe { std::mem::zeroed() };
    assert_eq!(
        tmsl_store_inspect_dataset(
            store,
            name.as_ptr(),
            kind.as_ptr(),
            &mut result,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(result.info.timestamp_units_per_seconds, 1_000_000);
    assert_eq!(result.info.retention_window, 3_600_000_000);
    tmsl_free_inspect_result(&mut result);

    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dataset_create_with_config_index_data_size_defaults_to_zero() {
    let dir = tempfile::tempdir().unwrap();
    let dir = CString::new(dir.path().to_string_lossy().as_bytes()).unwrap();
    let name = CString::new("compact-default").unwrap();
    let kind = CString::new("micro").unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null());

    let config = TmslDatasetConfigFFI {
        version: 5,
        data_segment_size: 1024 * 1024,
        index_segment_size: 256 * 1024,
        initial_data_segment_size: 1024 * 1024,
        initial_index_segment_size: 256 * 1024,
        retention_window: 0,
        timestamp_units_per_seconds: 0,
        compress_level: 6,
        compress_type: 0,
        index_continuous: 0,
        enable_journal: 0,
        index_data_size: 0,
    };

    let dataset = tmsl_dataset_create_with_config(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        &config,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null(), "create error: {:?}", unsafe {
        CStr::from_ptr(err.as_ptr())
    });
    assert_eq!(tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()), 0);

    let mut result: TmslInspectResult = unsafe { std::mem::zeroed() };
    assert_eq!(
        tmsl_store_inspect_dataset(
            store,
            name.as_ptr(),
            kind.as_ptr(),
            &mut result,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(result.info.index_data_size, 0);
    tmsl_free_inspect_result(&mut result);

    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dataset_create_with_config_index_data_size_roundtrips_three_and_sixteen() {
    let dir = tempfile::tempdir().unwrap();
    let dir = CString::new(dir.path().to_string_lossy().as_bytes()).unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null());

    for (name_text, index_data_size) in [("compact-three", 3), ("compact-sixteen", 16)] {
        let name = CString::new(name_text).unwrap();
        let kind = CString::new("micro").unwrap();
        let config = TmslDatasetConfigFFI {
            version: 5,
            data_segment_size: 1024 * 1024,
            index_segment_size: 256 * 1024,
            initial_data_segment_size: 1024 * 1024,
            initial_index_segment_size: 256 * 1024,
            retention_window: 0,
            timestamp_units_per_seconds: 0,
            compress_level: 6,
            compress_type: 0,
            index_continuous: 0,
            enable_journal: 0,
            index_data_size,
        };

        let dataset = tmsl_dataset_create_with_config(
            store,
            name.as_ptr(),
            kind.as_ptr(),
            &config,
            err.as_mut_ptr(),
            err.len(),
        );
        assert!(!dataset.is_null(), "create error: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr())
        });
        assert_eq!(tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()), 0);

        let mut result: TmslInspectResult = unsafe { std::mem::zeroed() };
        assert_eq!(
            tmsl_store_inspect_dataset(
                store,
                name.as_ptr(),
                kind.as_ptr(),
                &mut result,
                err.as_mut_ptr(),
                err.len(),
            ),
            0
        );
        assert_eq!(result.info.index_data_size, index_data_size);
        tmsl_free_inspect_result(&mut result);
    }

    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_queue_consumer_group_names_inspect_flush_and_close() {
    let dir = tempfile::tempdir().unwrap();
    let dir = CString::new(dir.path().to_string_lossy().as_bytes()).unwrap();
    let name = CString::new("queueapi").unwrap();
    let kind = CString::new("events").unwrap();
    let group = CString::new("g1").unwrap();
    let group_b = CString::new("g2").unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null());
    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null());
    let queue = tmsl_queue_open(dataset, err.as_mut_ptr(), err.len());
    assert_ne!(queue, 0);

    let c1 = tmsl_queue_consumer_open(queue, group.as_ptr(), err.as_mut_ptr(), err.len());
    assert_ne!(c1, 0);
    let c1_alias = tmsl_queue_consumer_open(queue, group.as_ptr(), err.as_mut_ptr(), err.len());
    assert_ne!(c1_alias, 0);
    let c2 = tmsl_queue_consumer_open(queue, group_b.as_ptr(), err.as_mut_ptr(), err.len());
    assert_ne!(c2, 0);

    let mut names: *mut *mut c_char = ptr::null_mut();
    let mut names_count = 0u32;
    assert_eq!(
        tmsl_queue_get_consumer_group_names(
            queue,
            &mut names,
            &mut names_count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    let listed = unsafe { c_string_array_to_vec(names, names_count) };
    assert_eq!(listed, vec!["g1".to_string(), "g2".to_string()]);
    tmsl_free_string_array(names, names_count);

    let payload = b"pending";
    let queued_ts = tmsl_queue_push(
        queue,
        payload.as_ptr(),
        payload.len(),
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(queued_ts > 0);

    let mut poll_ts = 0i64;
    let mut poll_data: *mut c_uchar = ptr::null_mut();
    let mut poll_len = 0usize;
    assert_eq!(
        tmsl_queue_poll(
            c1,
            100,
            &mut poll_ts,
            &mut poll_data,
            &mut poll_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    tmsl_data_free(poll_data.cast::<c_void>());
    assert_eq!(poll_ts, queued_ts);

    let mut inspect: TmslQueueConsumerInspectResultFFI = unsafe { std::mem::zeroed() };
    assert_eq!(
        tmsl_queue_consumer_inspect(c1, &mut inspect, err.as_mut_ptr(), err.len()),
        0
    );
    let inspected_group = unsafe { CStr::from_ptr(inspect.info.group_name) }
        .to_string_lossy()
        .into_owned();
    assert_eq!(inspected_group, "g1");
    assert_eq!(inspect.state.pending_entries_count, 1);
    assert_eq!(unsafe { (*inspect.state.pending_entries).timestamp }, queued_ts);
    tmsl_queue_consumer_inspect_result_free(&mut inspect);
    assert_eq!(tmsl_queue_consumer_flush(c1, err.as_mut_ptr(), err.len()), 0);

    assert_eq!(
        tmsl_queue_consumer_close(queue, c1, err.as_mut_ptr(), err.len()),
        0
    );
    assert_eq!(
        tmsl_queue_poll(
            c1_alias,
            0,
            &mut poll_ts,
            &mut poll_data,
            &mut poll_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );

    let reopened = tmsl_queue_consumer_open(queue, group.as_ptr(), err.as_mut_ptr(), err.len());
    assert_ne!(reopened, 0);
    assert_eq!(
        tmsl_queue_poll(
            reopened,
            100,
            &mut poll_ts,
            &mut poll_data,
            &mut poll_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(poll_ts, queued_ts);
    tmsl_data_free(poll_data.cast::<c_void>());
    assert_eq!(
        tmsl_queue_ack(reopened, poll_ts, err.as_mut_ptr(), err.len()),
        0
    );

    assert_eq!(tmsl_queue_close(queue, err.as_mut_ptr(), err.len()), 0);
    assert_eq!(tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()), 0);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dataset_write_now_and_append_now() {
    use std::time::{SystemTime, UNIX_EPOCH};

    let dir = tempfile::tempdir().unwrap();
    let dir = CString::new(dir.path().to_string_lossy().as_bytes()).unwrap();
    let name = CString::new("nowapi").unwrap();
    let kind = CString::new("test").unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null());

    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null());

    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    let payload = b"hello_now";
    assert_eq!(
        tmsl_dataset_write_now(
            dataset,
            payload.as_ptr(),
            payload.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );

    let after = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    // Read latest to verify timestamp is in expected range
    let mut ts = 0i64;
    let mut data: *mut c_uchar = ptr::null_mut();
    let mut data_len = 0usize;
    assert_eq!(
        tmsl_dataset_read_latest(
            dataset,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert!(
        ts >= before && ts <= after,
        "write_now timestamp {ts} should be in [{before}, {after}]"
    );
    let read = unsafe { std::slice::from_raw_parts(data, data_len) };
    assert_eq!(read, payload);
    tmsl_data_free(data.cast::<c_void>());

    // Test append_now
    let append_payload = b"-appended";
    assert_eq!(
        tmsl_dataset_append_now(
            dataset,
            append_payload.as_ptr(),
            append_payload.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );

    tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len());
    tmsl_store_close(store, err.as_mut_ptr(), err.len());
}

unsafe fn setup_iter_dataset(dir: &std::path::Path) -> (*mut c_void, *mut c_void) {
    let dir = CString::new(dir.to_string_lossy().as_bytes()).unwrap();
    let name = CString::new("iterds").unwrap();
    let kind = CString::new("sensor").unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null(), "store open failed");

    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null(), "dataset create failed");

    for ts in [100i64, 200, 300, 400, 500] {
        let payload = format!("val_{ts}");
        assert_eq!(
            tmsl_dataset_write(
                dataset,
                ts,
                payload.as_ptr(),
                payload.len(),
                err.as_mut_ptr(),
                err.len(),
            ),
            0,
            "write at {ts} failed"
        );
    }
    (store, dataset)
}

#[test]
fn cffi_query_iter_reverse() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());
    assert_eq!(unsafe { tmsl_iter_reverse(iter, err.as_mut_ptr(), err.len()) }, 0);

    let mut collected = Vec::new();
    loop {
        let mut ts: i64 = 0;
        let mut data: *mut c_uchar = ptr::null_mut();
        let mut data_len: usize = 0;
        let rc = unsafe {
            tmsl_iter_next(iter, &mut ts, &mut data, &mut data_len, err.as_mut_ptr(), err.len())
        };
        if rc == 1 {
            break;
        }
        assert_eq!(rc, 0);
        let slice = unsafe { std::slice::from_raw_parts(data, data_len) };
        collected.push((ts, String::from_utf8_lossy(slice).into_owned()));
        unsafe { tmsl_data_free(data.cast::<c_void>()) };
    }
    unsafe { tmsl_iter_close(iter) };

    assert_eq!(collected.len(), 5);
    assert_eq!(collected[0].0, 500);
    assert_eq!(collected[4].0, 100);
    assert_eq!(collected[0].1, "val_500");
    assert_eq!(collected[4].1, "val_100");

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_query_iter_skip() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());
    assert_eq!(unsafe { tmsl_iter_skip(iter, 2, err.as_mut_ptr(), err.len()) }, 0);

    let mut collected = Vec::new();
    loop {
        let mut ts: i64 = 0;
        let mut data: *mut c_uchar = ptr::null_mut();
        let mut data_len: usize = 0;
        let rc = unsafe {
            tmsl_iter_next(iter, &mut ts, &mut data, &mut data_len, err.as_mut_ptr(), err.len())
        };
        if rc == 1 {
            break;
        }
        assert_eq!(rc, 0);
        let slice = unsafe { std::slice::from_raw_parts(data, data_len) };
        collected.push((ts, String::from_utf8_lossy(slice).into_owned()));
        unsafe { tmsl_data_free(data.cast::<c_void>()) };
    }
    unsafe { tmsl_iter_close(iter) };

    assert_eq!(collected.len(), 3);
    assert_eq!(collected[0].0, 300);
    assert_eq!(collected[1].0, 400);
    assert_eq!(collected[2].0, 500);
    assert_eq!(collected[0].1, "val_300");

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_query_iter_collect_all() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());

    let mut entries: *mut TmslDataEntry = ptr::null_mut();
    let mut count: usize = 0;
    assert_eq!(
        unsafe { tmsl_iter_collect_all(iter, &mut entries, &mut count, err.as_mut_ptr(), err.len()) },
        0
    );
    assert_eq!(count, 5);
    assert!(!entries.is_null());

    for i in 0..count {
        let entry = unsafe { &*entries.add(i) };
        let expected_ts = 100 + (i as i64) * 100;
        assert_eq!(entry.timestamp, expected_ts);
        let slice = unsafe { std::slice::from_raw_parts(entry.data, entry.data_len) };
        let expected = format!("val_{expected_ts}");
        assert_eq!(slice, expected.as_bytes());
    }

    unsafe { tmsl_data_entry_array_free(entries, count) };

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_query_iter_collect_take() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());

    let mut entries: *mut TmslDataEntry = ptr::null_mut();
    let mut count: usize = 0;
    assert_eq!(
        unsafe { tmsl_iter_collect_take(iter, 3, &mut entries, &mut count, err.as_mut_ptr(), err.len()) },
        0
    );
    assert_eq!(count, 3);
    assert!(!entries.is_null());

    for i in 0..count {
        let entry = unsafe { &*entries.add(i) };
        let expected_ts = 100 + (i as i64) * 100;
        assert_eq!(entry.timestamp, expected_ts);
    }

    unsafe { tmsl_data_entry_array_free(entries, count) };

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_query_iter_skip_and_reverse() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());
    assert_eq!(unsafe { tmsl_iter_skip(iter, 2, err.as_mut_ptr(), err.len()) }, 0);
    assert_eq!(unsafe { tmsl_iter_reverse(iter, err.as_mut_ptr(), err.len()) }, 0);

    let mut collected_ts = Vec::new();
    loop {
        let mut ts: i64 = 0;
        let mut data: *mut c_uchar = ptr::null_mut();
        let mut data_len: usize = 0;
        let rc = unsafe {
            tmsl_iter_next(iter, &mut ts, &mut data, &mut data_len, err.as_mut_ptr(), err.len())
        };
        if rc == 1 {
            break;
        }
        assert_eq!(rc, 0);
        collected_ts.push(ts);
        unsafe { tmsl_data_free(data.cast::<c_void>()) };
    }
    unsafe { tmsl_iter_close(iter) };

    assert_eq!(collected_ts, vec![500, 400, 300]);

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_length_iter_reverse() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query_length_iter(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());
    assert_eq!(unsafe { tmsl_length_iter_reverse(iter, err.as_mut_ptr(), err.len()) }, 0);

    let mut collected = Vec::new();
    loop {
        let mut ts: i64 = 0;
        let mut data_len: u32 = 0;
        let rc = unsafe {
            tmsl_length_iter_next(iter, &mut ts, &mut data_len, err.as_mut_ptr(), err.len())
        };
        if rc == 1 {
            break;
        }
        assert_eq!(rc, 0);
        collected.push((ts, data_len));
    }
    unsafe { tmsl_length_iter_close(iter) };

    assert_eq!(collected.len(), 5);
    assert_eq!(collected[0].0, 500);
    assert_eq!(collected[4].0, 100);
    for (_, len) in &collected {
        assert!(*len > 0);
    }

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_length_iter_skip() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query_length_iter(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());
    assert_eq!(unsafe { tmsl_length_iter_skip(iter, 2, err.as_mut_ptr(), err.len()) }, 0);

    let mut collected_ts = Vec::new();
    loop {
        let mut ts: i64 = 0;
        let mut data_len: u32 = 0;
        let rc = unsafe {
            tmsl_length_iter_next(iter, &mut ts, &mut data_len, err.as_mut_ptr(), err.len())
        };
        if rc == 1 {
            break;
        }
        assert_eq!(rc, 0);
        collected_ts.push(ts);
    }
    unsafe { tmsl_length_iter_close(iter) };

    assert_eq!(collected_ts, vec![300, 400, 500]);

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_length_iter_collect_all() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query_length_iter(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());

    let mut entries: *mut TmslLengthEntry = ptr::null_mut();
    let mut count: usize = 0;
    assert_eq!(
        unsafe {
            tmsl_length_iter_collect_all(iter, &mut entries, &mut count, err.as_mut_ptr(), err.len())
        },
        0
    );
    assert_eq!(count, 5);
    assert!(!entries.is_null());

    for i in 0..count {
        let entry = unsafe { &*entries.add(i) };
        let expected_ts = 100 + (i as i64) * 100;
        assert_eq!(entry.timestamp, expected_ts);
        assert!(entry.data_len > 0);
    }

    // TmslLengthEntry has no inner heap allocs — free with tmsl_data_free
    unsafe { tmsl_data_free(entries.cast::<c_void>()) };

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_length_iter_collect_take() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dataset) = unsafe { setup_iter_dataset(dir.path()) };
    let mut err = err_buf();

    let iter = tmsl_dataset_query_length_iter(dataset, 100, 500, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null());

    let mut entries: *mut TmslLengthEntry = ptr::null_mut();
    let mut count: usize = 0;
    assert_eq!(
        unsafe {
            tmsl_length_iter_collect_take(iter, 3, &mut entries, &mut count, err.as_mut_ptr(), err.len())
        },
        0
    );
    assert_eq!(count, 3);
    assert!(!entries.is_null());

    for i in 0..count {
        let entry = unsafe { &*entries.add(i) };
        let expected_ts = 100 + (i as i64) * 100;
        assert_eq!(entry.timestamp, expected_ts);
    }

    unsafe { tmsl_data_free(entries.cast::<c_void>()) };

    unsafe { tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()) };
    unsafe { tmsl_store_close(store, err.as_mut_ptr(), err.len()) };
}

#[test]
fn cffi_dataset_negative_timestamp_operations() {
    let dir = tempfile::tempdir().unwrap();
    let dir = CString::new(dir.path().to_string_lossy().as_bytes()).unwrap();
    let name = CString::new("neg_ts").unwrap();
    let kind = CString::new("sensor").unwrap();
    let mut err = err_buf();

    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null());

    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null());

    let payload_a = b"alpha";
    assert_eq!(
        tmsl_dataset_write(
            dataset,
            -2,
            payload_a.as_ptr(),
            payload_a.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    let payload_b = b"bravo";
    assert_eq!(
        tmsl_dataset_write(
            dataset,
            -1,
            payload_b.as_ptr(),
            payload_b.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );

    // readExist: -1 is an exact timestamp.
    assert_eq!(
        tmsl_dataset_read_exist(dataset, -1, err.as_mut_ptr(), err.len()),
        1
    );
    // readExist: -2 is an exact timestamp.
    assert_eq!(
        tmsl_dataset_read_exist(dataset, -2, err.as_mut_ptr(), err.len()),
        1
    );
    // readExist: -3 was not written.
    assert_eq!(
        tmsl_dataset_read_exist(dataset, -3, err.as_mut_ptr(), err.len()),
        0
    );

    // readLength: -1 is an exact timestamp.
    let mut out_len = 0u32;
    assert_eq!(
        tmsl_dataset_read_length(
            dataset,
            -1,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(out_len as usize, payload_b.len());

    // readLength: -2 is an exact timestamp.
    out_len = 0;
    assert_eq!(
        tmsl_dataset_read_length(
            dataset,
            -2,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(out_len as usize, payload_a.len());

    // readLength: -3 was not written.
    out_len = 0;
    assert_eq!(
        tmsl_dataset_read_length(
            dataset,
            -3,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        1
    );

    assert_eq!(tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()), 0);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}
// ─── Opt-in sparse index reserved size ──────────────────────────────────────

fn sparse_dataset_config(index_continuous: u8, index_segment_size: u64) -> TmslDatasetConfigFFI {
    TmslDatasetConfigFFI {
        version: 5,
        data_segment_size: 1024 * 1024,
        index_segment_size,
        initial_data_segment_size: 1024 * 1024,
        initial_index_segment_size: index_segment_size,
        retention_window: 0,
        timestamp_units_per_seconds: 0,
        compress_level: 6,
        compress_type: 0,
        index_continuous,
        enable_journal: 0,
        index_data_size: 0,
    }
}

#[derive(Clone, Copy)]
enum CreatePath {
    Legacy,
    Config,
    Reserved(u64),
}

fn error_text(err: &[c_char]) -> String {
    unsafe { CStr::from_ptr(err.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

fn open_cffi_store() -> (tempfile::TempDir, CString, *mut c_void, Vec<c_char>) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = CString::new(tmp.path().to_string_lossy().as_bytes()).unwrap();
    let kind = CString::new("temperature").unwrap();
    let mut err = err_buf();
    let store = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(!store.is_null(), "store open failed: {}", error_text(&err));
    (tmp, kind, store, err)
}

fn create_dataset(
    store: *mut c_void,
    kind: &CString,
    name: &str,
    config: &TmslDatasetConfigFFI,
    path: CreatePath,
    err: &mut [c_char],
) -> *mut c_void {
    let name = CString::new(name).unwrap();
    match path {
        CreatePath::Legacy => tmsl_dataset_create(
            store, name.as_ptr(), kind.as_ptr(), config.data_segment_size,
            config.index_segment_size, config.compress_level, config.index_continuous,
            config.retention_window, err.as_mut_ptr(), err.len(),
        ),
        CreatePath::Config => tmsl_dataset_create_with_config(
            store, name.as_ptr(), kind.as_ptr(), config, err.as_mut_ptr(), err.len(),
        ),
        CreatePath::Reserved(size) => tmsl_dataset_create_with_config_and_index_reserved_size(
            store, name.as_ptr(), kind.as_ptr(), config, size, err.as_mut_ptr(), err.len(),
        ),
    }
}

fn write(dataset: *mut c_void, ts: i64, payload: &[u8], err: &mut [c_char]) {
    assert_eq!(
        tmsl_dataset_write(dataset, ts, payload.as_ptr(), payload.len(), err.as_mut_ptr(), err.len()),
        0,
        "write ts {ts} failed: {}",
        error_text(err)
    );
}

fn close_dataset(dataset: *mut c_void, err: &mut [c_char]) {
    assert_eq!(tmsl_dataset_close(dataset, err.as_mut_ptr(), err.len()), 0);
}

fn assert_sparse_backfill_queries(dataset: *mut c_void, err: &mut [c_char]) {
    write(dataset, 100, b"first", err);
    write(dataset, 150, b"last", err);
    write(dataset, 125, b"middle", err);

    let iter = tmsl_dataset_query(dataset, 0, 200, err.as_mut_ptr(), err.len());
    assert!(!iter.is_null(), "query failed: {}", error_text(err));
    let mut entries: *mut TmslDataEntry = ptr::null_mut();
    let mut count = 0usize;
    assert_eq!(
        tmsl_iter_collect_all(iter, &mut entries, &mut count, err.as_mut_ptr(), err.len()),
        0,
        "collect failed: {}",
        error_text(err)
    );
    let mut data_rows = Vec::new();
    for idx in 0..count {
        let entry = unsafe { &*entries.add(idx) };
        data_rows.push((
            entry.timestamp,
            unsafe { std::slice::from_raw_parts(entry.data, entry.data_len) }.to_vec(),
        ));
    }
    tmsl_data_entry_array_free(entries, count);
    assert_eq!(data_rows, vec![
        (100, b"first".to_vec()),
        (125, b"middle".to_vec()),
        (150, b"last".to_vec()),
    ]);

    let mut lengths: *mut TmslLengthEntry = ptr::null_mut();
    let mut length_count = 0usize;
    assert_eq!(
        tmsl_dataset_query_length(dataset, 0, 200, &mut lengths, &mut length_count, err.as_mut_ptr(), err.len()),
        0,
        "query_length failed: {}",
        error_text(err)
    );
    let mut length_rows = Vec::new();
    for idx in 0..length_count {
        let entry = unsafe { &*lengths.add(idx) };
        length_rows.push((entry.timestamp, entry.data_len));
    }
    tmsl_data_free(lengths.cast::<c_void>());
    assert_eq!(length_rows, vec![(100, 5u32), (125, 6u32), (150, 4u32)]);
}

fn forward_writes(dataset: *mut c_void, err: &mut [c_char], start: i64, count: i64) {
    for ts in start..start + count {
        write(dataset, ts, b"x", err);
    }
}

fn index_segment_count(store: *mut c_void, kind: &CString, name: &str, err: &mut [c_char]) -> u32 {
    let name = CString::new(name).unwrap();
    let mut result: TmslInspectResult = unsafe { std::mem::zeroed() };
    assert_eq!(
        tmsl_store_inspect_dataset(store, name.as_ptr(), kind.as_ptr(), &mut result, err.as_mut_ptr(), err.len()),
        0,
        "inspect failed: {}",
        error_text(err)
    );
    let count = result.state.index_segments;
    tmsl_free_inspect_result(&mut result);
    count
}

fn assert_reserved_create_error(
    store: *mut c_void,
    kind: &CString,
    name: &str,
    config: *const TmslDatasetConfigFFI,
    reserved_size: u64,
    needle: &str,
    err: &mut [c_char],
) {
    err.fill(0);
    let name = CString::new(name).unwrap();
    let dataset = tmsl_dataset_create_with_config_and_index_reserved_size(
        store, name.as_ptr(), kind.as_ptr(), config, reserved_size, err.as_mut_ptr(), err.len(),
    );
    assert!(dataset.is_null(), "create should fail");
    assert!(error_text(err).contains(needle), "unexpected error: {}", error_text(err));
}

#[test]
fn cffi_dataset_create_index_reserved_size_sparse_backfill_queries() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    for (name, path) in [
        ("legacy-default", CreatePath::Legacy),
        ("config-default", CreatePath::Config),
        ("explicit-zero", CreatePath::Reserved(0)),
        ("explicit-nonzero", CreatePath::Reserved(2048)),
    ] {
        let config = sparse_dataset_config(0, 4096);
        let dataset = create_dataset(store, &kind, name, &config, path, &mut err);
        assert!(!dataset.is_null(), "create {name} failed: {}", error_text(&err));
        assert_sparse_backfill_queries(dataset, &mut err);
        close_dataset(dataset, &mut err);
    }
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dataset_create_index_reserved_size_controls_sparse_tail_rotation() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let segment_size = INDEX_HEADER_SIZE + 4 * INDEX_ENTRY_SIZE as u64;
    for (name, path, expected_segments) in [
        ("default-tail", CreatePath::Config, 5u32),
        ("zero-tail", CreatePath::Reserved(0), 2),
        ("partial-tail", CreatePath::Reserved(32), 3),
    ] {
        let config = sparse_dataset_config(0, segment_size);
        let dataset = create_dataset(store, &kind, name, &config, path, &mut err);
        assert!(!dataset.is_null(), "create {name} failed: {}", error_text(&err));
        forward_writes(dataset, &mut err, 100, 5);
        assert_eq!(index_segment_count(store, &kind, name, &mut err), expected_segments, "{name}");
        close_dataset(dataset, &mut err);
    }
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dataset_create_index_reserved_size_validation_and_continuous_mode() {
    let (_tmp, kind, store, mut err) = open_cffi_store();

    let continuous = sparse_dataset_config(1, 4096);
    assert_reserved_create_error(
        store, &kind, "continuous-nonzero", &continuous, 1024, "index_reserved_size", &mut err,
    );

    for (name, path) in [
        ("continuous-zero", CreatePath::Reserved(0)),
        ("continuous-default", CreatePath::Config),
    ] {
        let config = sparse_dataset_config(1, 4096);
        let dataset = create_dataset(store, &kind, name, &config, path, &mut err);
        assert!(!dataset.is_null(), "create {name} failed: {}", error_text(&err));
        close_dataset(dataset, &mut err);
    }

    assert_reserved_create_error(
        store, &kind, "null-config", ptr::null(), 0, "dataset config is null", &mut err,
    );

    let mut bad_version = sparse_dataset_config(0, 4096);
    bad_version.version = 4;
    assert_reserved_create_error(
        store, &kind, "bad-version", &bad_version, 0,
        "unsupported dataset config version", &mut err,
    );

    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

fn create_index_data_dataset(store: *mut c_void, name: &str, err: &mut [c_char]) -> *mut c_void {
    let name = CString::new(name).unwrap();
    let kind = CString::new("micro").unwrap();
    let config = TmslDatasetConfigFFI {
        version: 5,
        data_segment_size: 1024 * 1024,
        index_segment_size: 256 * 1024,
        initial_data_segment_size: 1024 * 1024,
        initial_index_segment_size: 256 * 1024,
        retention_window: 0,
        timestamp_units_per_seconds: 0,
        compress_level: 6,
        compress_type: 0,
        index_continuous: 0,
        enable_journal: 0,
        index_data_size: 3,
    };
    tmsl_dataset_create_with_config(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        &config,
        err.as_mut_ptr(),
        err.len(),
    )
}

#[test]
fn cffi_dataset_with_index_data_roundtrip_and_ownership() {
    let (_tmp, _kind, store, mut err) = open_cffi_store();
    let dataset = create_index_data_dataset(store, "index-data", &mut err);
    assert!(!dataset.is_null(), "create error: {}", error_text(&err));

    // write_with_index_data then append_with_index_data to the same tail.
    let first = b"a";
    let first_index = [1u8, 2, 3];
    assert_eq!(
        tmsl_dataset_write_with_index_data(
            dataset,
            100,
            first.as_ptr(),
            first.len(),
            first_index.as_ptr(),
            first_index.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "write_with_index_data failed: {}",
        error_text(&err)
    );
    let second = b"b";
    let second_index = [4u8, 5, 6];
    assert_eq!(
        tmsl_dataset_append_with_index_data(
            dataset,
            100,
            second.as_ptr(),
            second.len(),
            second_index.as_ptr(),
            second_index.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "append_with_index_data failed: {}",
        error_text(&err)
    );

    let mut ts = -1i64;
    let mut data: *mut c_uchar = ptr::null_mut();
    let mut data_len = 0usize;
    let mut index_data: *mut c_uchar = ptr::null_mut();
    let mut index_data_len = 0usize;
    assert_eq!(
        tmsl_dataset_read_with_index_data(
            dataset,
            100,
            &mut ts,
            &mut data,
            &mut data_len,
            &mut index_data,
            &mut index_data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "read_with_index_data failed: {}",
        error_text(&err)
    );
    assert_eq!(ts, 100);
    assert_eq!(unsafe { std::slice::from_raw_parts(data, data_len) }, b"ab");
    assert_eq!(
        unsafe { std::slice::from_raw_parts(index_data, index_data_len) },
        &second_index
    );

    // Missing timestamp: no partial publication.
    let mut missing_ts = -1i64;
    let mut missing_data: *mut c_uchar = ptr::null_mut();
    let mut missing_data_len = 1usize;
    let mut missing_index: *mut c_uchar = ptr::null_mut();
    let mut missing_index_len = 1usize;
    assert_eq!(
        tmsl_dataset_read_with_index_data(
            dataset,
            101,
            &mut missing_ts,
            &mut missing_data,
            &mut missing_data_len,
            &mut missing_index,
            &mut missing_index_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        1
    );
    assert_eq!(missing_ts, -1);
    assert!(missing_data.is_null());
    assert_eq!(missing_data_len, 1);
    assert!(missing_index.is_null());
    assert_eq!(missing_index_len, 1);

    // Invalid index length writes nothing.
    let wrong_index = [1u8, 2];
    assert_eq!(
        tmsl_dataset_write_with_index_data(
            dataset,
            200,
            b"x".as_ptr(),
            1,
            wrong_index.as_ptr(),
            wrong_index.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert!(
        error_text(&err).contains("index data length"),
        "unexpected error: {}",
        error_text(&err)
    );
    assert_eq!(
        tmsl_dataset_read_exist(dataset, 200, err.as_mut_ptr(), err.len()),
        0,
        "invalid write must not create a record"
    );
    // Empty append still validates index length.
    assert_eq!(
        tmsl_dataset_append_with_index_data(
            dataset,
            100,
            b"".as_ptr(),
            0,
            wrong_index.as_ptr(),
            wrong_index.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );

    // Prevalidate every output address before touching caller memory.
    let mut sentinel_ts = -7i64;
    let mut sentinel_data: *mut c_uchar = ptr::null_mut();
    let mut sentinel_data_len = 9usize;
    let mut sentinel_index_len = 9usize;
    assert_eq!(
        tmsl_dataset_read_with_index_data(
            dataset,
            100,
            &mut sentinel_ts,
            &mut sentinel_data,
            &mut sentinel_data_len,
            ptr::null_mut(),
            &mut sentinel_index_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(sentinel_ts, -7);
    assert!(sentinel_data.is_null());
    assert_eq!(sentinel_data_len, 9);
    assert_eq!(sentinel_index_len, 9);

    // _now variants: latest points at the most recently written record.
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let append_now_index = [10u8, 11, 12];
    assert_eq!(
        tmsl_dataset_append_now_with_index_data(
            dataset,
            b"m".as_ptr(),
            1,
            append_now_index.as_ptr(),
            append_now_index.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "append_now_with_index_data failed: {}",
        error_text(&err)
    );
    let write_now_index = [7u8, 8, 9];
    assert_eq!(
        tmsl_dataset_write_now_with_index_data(
            dataset,
            b"n".as_ptr(),
            1,
            write_now_index.as_ptr(),
            write_now_index.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "write_now_with_index_data failed: {}",
        error_text(&err)
    );
    let after = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    let mut latest_ts = 0i64;
    let mut latest_data: *mut c_uchar = ptr::null_mut();
    let mut latest_data_len = 0usize;
    let mut latest_index: *mut c_uchar = ptr::null_mut();
    let mut latest_index_len = 0usize;
    assert_eq!(
        tmsl_dataset_read_latest_with_index_data(
            dataset,
            &mut latest_ts,
            &mut latest_data,
            &mut latest_data_len,
            &mut latest_index,
            &mut latest_index_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "read_latest_with_index_data failed: {}",
        error_text(&err)
    );
    assert!(
        (before..=after).contains(&latest_ts),
        "write_now timestamp {latest_ts} should be in [{before}, {after}]"
    );
    assert_eq!(
        unsafe { std::slice::from_raw_parts(latest_data, latest_data_len) },
        b"n"
    );
    assert_eq!(
        unsafe { std::slice::from_raw_parts(latest_index, latest_index_len) },
        &write_now_index
    );

    // Buffers are independently owned and freed.
    tmsl_data_free(data.cast::<c_void>());
    tmsl_data_free(index_data.cast::<c_void>());
    tmsl_data_free(latest_data.cast::<c_void>());
    tmsl_data_free(latest_index.cast::<c_void>());

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

fn raw_read_index_data(
    dataset: *mut c_void,
    timestamp: i64,
    out_ts: *mut i64,
    out_data: *mut *mut c_uchar,
    out_len: *mut usize,
    err: &mut [c_char],
) -> i32 {
    tmsl_dataset_read_index_data(
        dataset,
        timestamp,
        out_ts,
        out_data,
        out_len,
        err.as_mut_ptr(),
        err.len(),
    )
}

fn raw_read_latest_index_data(
    dataset: *mut c_void,
    out_ts: *mut i64,
    out_data: *mut *mut c_uchar,
    out_len: *mut usize,
    err: &mut [c_char],
) -> i32 {
    tmsl_dataset_read_latest_index_data(
        dataset,
        out_ts,
        out_data,
        out_len,
        err.as_mut_ptr(),
        err.len(),
    )
}

fn raw_write_index_data(
    dataset: *mut c_void,
    timestamp: i64,
    offset: i32,
    bytes: &[u8],
    err: &mut [c_char],
) -> i32 {
    tmsl_dataset_write_index_data(
        dataset,
        timestamp,
        offset,
        bytes.as_ptr(),
        bytes.len(),
        err.as_mut_ptr(),
        err.len(),
    )
}

fn expect_index_read(
    dataset: *mut c_void,
    target_ts: i64,
    expected: &[u8],
    latest: bool,
    err: &mut [c_char],
) {
    let mut out_ts = -1i64;
    let mut out = ptr::null_mut();
    let mut out_len = 0usize;
    let rc = if latest {
        raw_read_latest_index_data(dataset, &mut out_ts, &mut out, &mut out_len, err)
    } else {
        raw_read_index_data(
            dataset,
            target_ts,
            &mut out_ts,
            &mut out,
            &mut out_len,
            err,
        )
    };
    assert_eq!(rc, 0, "index read failed: {}", error_text(err));
    assert_eq!(out_ts, target_ts);
    let bytes = if out.is_null() {
        assert_eq!(out_len, 0, "NULL index data must have zero length");
        Vec::new()
    } else {
        assert!(!expected.is_empty(), "non-empty index data published for empty slot");
        unsafe { std::slice::from_raw_parts(out, out_len) }.to_vec()
    };
    assert_eq!(bytes, expected);
    tmsl_data_free(out.cast::<c_void>());
}

fn expect_index_miss(dataset: *mut c_void, target_ts: Option<i64>, err: &mut [c_char]) {
    let sentinel = 0xdead_beef as *mut c_uchar;
    let mut out_ts = -7i64;
    let mut out = sentinel;
    let mut out_len = 9usize;
    let rc = match target_ts {
        Some(timestamp) => raw_read_index_data(
            dataset,
            timestamp,
            &mut out_ts,
            &mut out,
            &mut out_len,
            err,
        ),
        None => raw_read_latest_index_data(dataset, &mut out_ts, &mut out, &mut out_len, err),
    };
    assert_eq!(rc, 1);
    assert_eq!((out_ts, out, out_len), (-7, sentinel, 9));
}

fn expect_index_patch_error(
    dataset: *mut c_void,
    timestamp: i64,
    offset: i32,
    bytes: &[u8],
    needle: &str,
    err: &mut [c_char],
) {
    err.fill(0);
    assert_eq!(
        raw_write_index_data(dataset, timestamp, offset, bytes, err),
        -1,
        "offset={offset} len={} should fail",
        bytes.len()
    );
    assert!(
        error_text(err).to_lowercase().contains(needle),
        "unexpected error: {}",
        error_text(err)
    );
}

#[test]
fn cffi_dataset_index_data_read_write_and_patch() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(4);
    let dataset = create_dataset(
        store,
        &kind,
        "index-data-patch",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let body_100 = b"body-100";
    let body_101 = b"body-101";
    let index_100 = [1u8, 2, 3, 4];
    let index_101 = [5u8, 6, 7, 8];
    write_indexed(dataset, 100, body_100, &index_100, &mut err);
    write_indexed(dataset, 101, body_101, &index_101, &mut err);

    expect_index_read(dataset, 100, &index_100, false, &mut err);
    expect_index_read(dataset, 101, &index_101, true, &mut err);

    // Patch [1,2,3,4] at offset 1 with [9,8]; body and latest stay intact.
    assert_eq!(
        raw_write_index_data(dataset, 100, 1, &[9, 8], &mut err),
        0,
        "{}",
        error_text(&err)
    );
    expect_index_read(dataset, 100, &[1, 9, 8, 4], false, &mut err);
    expect_index_read(dataset, 101, &index_101, true, &mut err);

    let mut body_ts = -1i64;
    let mut body = ptr::null_mut();
    let mut body_len = 0usize;
    assert_eq!(
        tmsl_dataset_read(
            dataset,
            100,
            &mut body_ts,
            &mut body,
            &mut body_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(body_ts, 100);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(body, body_len) },
        body_100
    );
    tmsl_data_free(body.cast::<c_void>());

    for (offset, bytes) in [
        (-1i32, &[9u8][..]),
        (-1, &[][..]),
        (5, &[][..]),
        (3, &[1, 2][..]),
        (0, &[1, 2, 3, 4, 5][..]),
    ] {
        expect_index_patch_error(dataset, 100, offset, bytes, "index data", &mut err);
    }
    expect_index_read(dataset, 100, &[1, 9, 8, 4], false, &mut err);

    // Empty patch is a validated no-op at N and 0.
    assert_eq!(
        tmsl_dataset_write_index_data(
            dataset,
            100,
            4,
            ptr::null(),
            0,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(
        raw_write_index_data(dataset, 100, 0, &[], &mut err),
        0
    );

    // Missing target: reads keep sentinels; empty patch also fails.
    expect_index_miss(dataset, Some(999), &mut err);
    for bytes in [&[9u8][..], &[][..]] {
        expect_index_patch_error(dataset, 999, 0, bytes, "not found", &mut err);
    }

    // Null and aliased output slots are rejected before publishing anything.
    let mut sentinel_ts = -7i64;
    let mut sentinel_len = 9usize;
    assert_eq!(
        raw_read_index_data(
            dataset,
            100,
            &mut sentinel_ts,
            ptr::null_mut(),
            &mut sentinel_len,
            &mut err,
        ),
        -1
    );
    assert_eq!((sentinel_ts, sentinel_len), (-7, 9));

    let mut alias = [0u64; 3];
    let before_alias = alias;
    let base = alias.as_mut_ptr().cast::<u8>();
    assert_eq!(
        raw_read_index_data(
            dataset,
            100,
            base.cast::<i64>(),
            base.cast::<*mut c_uchar>(),
            &mut sentinel_len,
            &mut err,
        ),
        -1
    );
    assert!(
        error_text(&err).contains("overlap"),
        "err: {}",
        error_text(&err)
    );
    assert_eq!(alias, before_alias);
    assert_eq!(sentinel_len, 9);

    // Deleting the latest timestamp keeps latest exact with no fallback.
    assert_eq!(
        tmsl_dataset_delete(dataset, 101, err.as_mut_ptr(), err.len()),
        0,
        "delete 101 failed: {}",
        error_text(&err)
    );
    expect_index_miss(dataset, None, &mut err);

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dataset_zero_width_index_data_reads_and_patches() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(0);
    let dataset = create_dataset(
        store,
        &kind,
        "index-data-zero-width",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    expect_index_miss(dataset, None, &mut err);
    write(dataset, 200, b"zero", &mut err);
    expect_index_read(dataset, 200, &[], false, &mut err);
    expect_index_read(dataset, 200, &[], true, &mut err);
    expect_index_miss(dataset, Some(201), &mut err);

    // Empty patch at offset 0 is accepted; other offsets or content fail.
    assert_eq!(
        tmsl_dataset_write_index_data(
            dataset,
            200,
            0,
            ptr::null(),
            0,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    for (offset, bytes) in [
        (-1i32, &[][..]),
        (1, &[][..]),
        (0, &[1][..]),
        (i32::MAX, &[][..]),
    ] {
        expect_index_patch_error(dataset, 200, offset, bytes, "index data", &mut err);
    }
    expect_index_read(dataset, 200, &[], false, &mut err);

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

// ─── Compiled index filters ────────────────────────────────────────────────

fn index_filter_config(index_data_size: u32) -> TmslDatasetConfigFFI {
    TmslDatasetConfigFFI {
        version: 5,
        data_segment_size: 1024 * 1024,
        index_segment_size: 256 * 1024,
        initial_data_segment_size: 1024 * 1024,
        initial_index_segment_size: 256 * 1024,
        retention_window: 0,
        timestamp_units_per_seconds: 0,
        compress_level: 6,
        compress_type: 0,
        index_continuous: 0,
        enable_journal: 0,
        index_data_size,
    }
}

fn write_indexed(
    dataset: *mut c_void,
    ts: i64,
    payload: &[u8],
    index_data: &[u8],
    err: &mut [c_char],
) {
    assert_eq!(
        tmsl_dataset_write_with_index_data(
            dataset,
            ts,
            payload.as_ptr(),
            payload.len(),
            index_data.as_ptr(),
            index_data.len(),
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "write ts {ts} failed: {}",
        error_text(err)
    );
}

unsafe fn compile_json(dataset: *mut c_void, json: &[u8], err: &mut [c_char]) -> *mut c_void {
    tmsl_dataset_compile_index_filter(
        dataset,
        json.as_ptr().cast::<c_char>(),
        json.len(),
        err.as_mut_ptr(),
        err.len(),
    )
}

#[test]
fn cffi_compiled_index_filter_queries_and_lifetime() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(8);
    let dataset = create_dataset(
        store,
        &kind,
        "index-filter",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    // 8-byte index field equal to u64::MAX at ts 100 and 102, non-matching at 101.
    write_indexed(dataset, 100, b"a", &u64::MAX.to_le_bytes(), &mut err);
    write_indexed(dataset, 101, b"bb", &1u64.to_le_bytes(), &mut err);
    write_indexed(dataset, 102, b"ccc", &u64::MAX.to_le_bytes(), &mut err);

    let json = br#"{"<Q0":18446744073709551615}"#;
    let filter = unsafe { compile_json(dataset, json, &mut err) };
    assert!(!filter.is_null(), "compile failed: {}", error_text(&err));

    let mut bitmap: *mut c_uchar = ptr::null_mut();
    let mut bitmap_len = 0usize;
    assert_eq!(
        tmsl_dataset_query_exist_with_index_filter(
            dataset,
            100,
            103,
            filter,
            &mut bitmap,
            &mut bitmap_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "query_exist filter failed: {}",
        error_text(&err)
    );
    assert_eq!(
        unsafe { std::slice::from_raw_parts(bitmap, bitmap_len) },
        &[0b0000_0101]
    );
    tmsl_data_free(bitmap.cast::<c_void>());

    let mut lengths: *mut TmslLengthEntry = ptr::null_mut();
    let mut length_count = 0usize;
    assert_eq!(
        tmsl_dataset_query_length_with_index_filter(
            dataset,
            100,
            103,
            filter,
            &mut lengths,
            &mut length_count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "query_length filter failed: {}",
        error_text(&err)
    );
    let mut length_rows = Vec::new();
    for idx in 0..length_count {
        let entry = unsafe { &*lengths.add(idx) };
        length_rows.push((entry.timestamp, entry.data_len));
    }
    tmsl_data_free(lengths.cast::<c_void>());
    assert_eq!(length_rows, vec![(100, 1u32), (102, 3u32)]);

    let forward = tmsl_dataset_query_with_index_filter(
        dataset,
        100,
        103,
        filter,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(
        !forward.is_null(),
        "query filter failed: {}",
        error_text(&err)
    );
    let reversed = tmsl_dataset_query_with_index_filter(
        dataset,
        100,
        103,
        filter,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(
        !reversed.is_null(),
        "query filter failed: {}",
        error_text(&err)
    );
    let length_iter = tmsl_dataset_query_length_iter_with_index_filter(
        dataset,
        100,
        103,
        filter,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(
        !length_iter.is_null(),
        "length iter failed: {}",
        error_text(&err)
    );

    // Iterators keep their own filter reference after the caller frees it.
    tmsl_compiled_index_filter_free(filter);

    let mut entries: *mut TmslDataEntry = ptr::null_mut();
    let mut count = 0usize;
    assert_eq!(
        tmsl_iter_collect_all(
            forward,
            &mut entries,
            &mut count,
            err.as_mut_ptr(),
            err.len()
        ),
        0,
        "collect failed: {}",
        error_text(&err)
    );
    let mut rows = Vec::new();
    for idx in 0..count {
        let entry = unsafe { &*entries.add(idx) };
        rows.push((
            entry.timestamp,
            unsafe { std::slice::from_raw_parts(entry.data, entry.data_len) }.to_vec(),
        ));
    }
    tmsl_data_entry_array_free(entries, count);
    assert_eq!(rows, vec![(100, b"a".to_vec()), (102, b"ccc".to_vec())]);

    // Reverse + skip operate on the match sequence: [102, 100].skip(1) => [100].
    assert_eq!(
        tmsl_iter_reverse(reversed, err.as_mut_ptr(), err.len()),
        0,
        "reverse failed: {}",
        error_text(&err)
    );
    assert_eq!(
        tmsl_iter_skip(reversed, 1, err.as_mut_ptr(), err.len()),
        0,
        "skip failed: {}",
        error_text(&err)
    );
    entries = ptr::null_mut();
    count = 0usize;
    assert_eq!(
        tmsl_iter_collect_all(
            reversed,
            &mut entries,
            &mut count,
            err.as_mut_ptr(),
            err.len()
        ),
        0,
        "collect reversed failed: {}",
        error_text(&err)
    );
    rows.clear();
    for idx in 0..count {
        let entry = unsafe { &*entries.add(idx) };
        rows.push((
            entry.timestamp,
            unsafe { std::slice::from_raw_parts(entry.data, entry.data_len) }.to_vec(),
        ));
    }
    tmsl_data_entry_array_free(entries, count);
    assert_eq!(rows, vec![(100, b"a".to_vec())]);

    let mut length_rows = Vec::new();
    loop {
        let mut ts = 0i64;
        let mut data_len = 0u32;
        match tmsl_length_iter_next(
            length_iter,
            &mut ts,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ) {
            0 => length_rows.push((ts, data_len)),
            1 => break,
            other => panic!("length_iter_next unexpected {other}: {}", error_text(&err)),
        }
    }
    assert_eq!(length_rows, vec![(100, 1u32), (102, 3u32)]);
    tmsl_length_iter_close(length_iter);

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_filter_rejects_invalid_input_and_width_mismatch() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(8);
    let dataset = create_dataset(
        store,
        &kind,
        "index-filter-invalid",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    // Reject lengths that cannot be represented by a Rust slice.
    let byte = b'{' as std::ffi::c_char;
    let oversized = tmsl_dataset_compile_index_filter(
        dataset,
        &byte,
        usize::MAX,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(oversized.is_null());

    // NULL JSON with a nonzero length.
    let mut filter =
        tmsl_dataset_compile_index_filter(dataset, ptr::null(), 5, err.as_mut_ptr(), err.len());
    assert!(filter.is_null(), "null JSON should fail");
    assert!(
        error_text(&err).contains("null"),
        "err: {}",
        error_text(&err)
    );

    // Malformed JSON.
    filter = unsafe { compile_json(dataset, b"{not json", &mut err) };
    assert!(filter.is_null(), "malformed JSON should fail");

    // Invalid UTF-8.
    filter = unsafe { compile_json(dataset, &[b'{', 0xff, b'}'], &mut err) };
    assert!(filter.is_null(), "invalid UTF-8 should fail");
    assert!(
        error_text(&err).contains("UTF-8"),
        "err: {}",
        error_text(&err)
    );

    // Duplicate keys are rejected by the shared parser.
    filter = unsafe { compile_json(dataset, br#"{"<Q0":1,"<Q0":2}"#, &mut err) };
    assert!(filter.is_null(), "duplicate keys should fail");

    // Unknown operator.
    filter = unsafe { compile_json(dataset, br#"{"<Q0":{"$bogus":1}}"#, &mut err) };
    assert!(filter.is_null(), "unknown operator should fail");

    // Compile a valid 8-byte filter, then reuse it on a 4-byte dataset.
    filter = unsafe { compile_json(dataset, br#"{"<Q0":1}"#, &mut err) };
    assert!(!filter.is_null(), "compile failed: {}", error_text(&err));
    let narrow = index_filter_config(4);
    let narrow_dataset = create_dataset(
        store,
        &kind,
        "index-filter-narrow",
        &narrow,
        CreatePath::Config,
        &mut err,
    );
    assert!(
        !narrow_dataset.is_null(),
        "create failed: {}",
        error_text(&err)
    );

    let sentinel = 0xdead_beef as *mut c_uchar;
    let mut bitmap = sentinel;
    let mut bitmap_len = 99usize;
    assert_eq!(
        tmsl_dataset_query_exist_with_index_filter(
            narrow_dataset,
            0,
            -1,
            filter,
            &mut bitmap,
            &mut bitmap_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(
        bitmap, sentinel,
        "failed query must not publish partial output"
    );
    assert_eq!(
        bitmap_len, 99,
        "failed query must not publish partial output"
    );
    assert!(
        error_text(&err).contains("does not match"),
        "err: {}",
        error_text(&err)
    );

    // NULL compiled filter is rejected without touching outputs.
    bitmap = sentinel;
    bitmap_len = 99;
    assert_eq!(
        tmsl_dataset_query_exist_with_index_filter(
            dataset,
            100,
            103,
            ptr::null_mut(),
            &mut bitmap,
            &mut bitmap_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(bitmap, sentinel);
    assert_eq!(bitmap_len, 99);
    assert!(
        error_text(&err).contains("compiled index filter is null"),
        "err: {}",
        error_text(&err)
    );

    let mut array: *mut TmslLengthEntry = ptr::null_mut();
    let mut array_len = 77usize;
    assert_eq!(
        tmsl_dataset_query_length_with_index_filter(
            dataset,
            100,
            103,
            ptr::null_mut(),
            &mut array,
            &mut array_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert!(array.is_null());
    assert_eq!(array_len, 77);

    tmsl_compiled_index_filter_free(ptr::null_mut());
    tmsl_compiled_index_filter_free(filter);
    close_dataset(narrow_dataset, &mut err);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_index_filter_point_reads_and_counts() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(8);
    let dataset = create_dataset(
        store,
        &kind,
        "index-filter-points",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    write_indexed(dataset, -1, b"neg", &u64::MAX.to_le_bytes(), &mut err);
    write_indexed(dataset, 100, b"a", &u64::MAX.to_le_bytes(), &mut err);
    write_indexed(dataset, 101, b"bb", &1u64.to_le_bytes(), &mut err);
    write_indexed(dataset, 102, b"", &u64::MAX.to_le_bytes(), &mut err);
    write_indexed(dataset, 103, b"dddd", &1u64.to_le_bytes(), &mut err);

    let filter = unsafe { compile_json(dataset, br#"{"<Q0":18446744073709551615}"#, &mut err) };
    assert!(!filter.is_null(), "compile failed: {}", error_text(&err));

    let mut ts = 0i64;
    let mut data: *mut c_uchar = ptr::null_mut();
    let mut data_len = 0usize;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            100,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "filtered read failed: {}",
        error_text(&err)
    );
    assert_eq!(ts, 100);
    assert_eq!(unsafe { std::slice::from_raw_parts(data, data_len) }, b"a");
    tmsl_data_free(data.cast::<c_void>());

    // A same-timestamp record with non-matching index data is a miss.
    ts = -7;
    data = ptr::null_mut();
    data_len = 99;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            101,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        1
    );
    assert_eq!(ts, -7);
    assert!(data.is_null());
    assert_eq!(data_len, 99);

    // A stored empty record is a hit with zero length.
    ts = -7;
    data = ptr::null_mut();
    data_len = 99;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            102,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "empty filtered read failed: {}",
        error_text(&err)
    );
    assert_eq!(ts, 102);
    assert!(data.is_null());
    assert_eq!(data_len, 0);

    // Negative timestamps remain exact.
    ts = 0;
    data = ptr::null_mut();
    data_len = 0;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            -1,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "negative filtered read failed: {}",
        error_text(&err)
    );
    assert_eq!(ts, -1);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(data, data_len) },
        b"neg"
    );
    tmsl_data_free(data.cast::<c_void>());

    // Latest only checks the latest written timestamp; it must not fall back
    // to older matching records (102 or 100).
    ts = -7;
    data = ptr::null_mut();
    data_len = 99;
    assert_eq!(
        tmsl_dataset_read_latest_with_index_filter(
            dataset,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        1
    );
    assert_eq!(ts, -7);
    assert!(data.is_null());
    assert_eq!(data_len, 99);

    // After a matching latest write the same call succeeds.
    write_indexed(dataset, 104, b"eeeee", &u64::MAX.to_le_bytes(), &mut err);
    ts = -7;
    data = ptr::null_mut();
    data_len = 0;
    assert_eq!(
        tmsl_dataset_read_latest_with_index_filter(
            dataset,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "latest filtered read failed: {}",
        error_text(&err)
    );
    assert_eq!(ts, 104);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(data, data_len) },
        b"eeeee"
    );
    tmsl_data_free(data.cast::<c_void>());

    // Existence follows the same matched-index semantics, including empty data.
    assert_eq!(
        tmsl_dataset_read_exist_with_index_filter(dataset, -1, filter, err.as_mut_ptr(), err.len()),
        1
    );
    assert_eq!(
        tmsl_dataset_read_exist_with_index_filter(
            dataset,
            100,
            filter,
            err.as_mut_ptr(),
            err.len()
        ),
        1
    );
    assert_eq!(
        tmsl_dataset_read_exist_with_index_filter(
            dataset,
            101,
            filter,
            err.as_mut_ptr(),
            err.len()
        ),
        0
    );
    assert_eq!(
        tmsl_dataset_read_exist_with_index_filter(
            dataset,
            102,
            filter,
            err.as_mut_ptr(),
            err.len()
        ),
        1
    );
    assert_eq!(
        tmsl_dataset_read_exist_with_index_filter(
            dataset,
            105,
            filter,
            err.as_mut_ptr(),
            err.len()
        ),
        0
    );

    let mut out_len = 123u32;
    assert_eq!(
        tmsl_dataset_read_length_with_index_filter(
            dataset,
            -1,
            filter,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(out_len, 3);
    out_len = 123;
    assert_eq!(
        tmsl_dataset_read_length_with_index_filter(
            dataset,
            100,
            filter,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(out_len, 1);
    out_len = 123;
    assert_eq!(
        tmsl_dataset_read_length_with_index_filter(
            dataset,
            101,
            filter,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        1
    );
    assert_eq!(out_len, 123);
    out_len = 123;
    assert_eq!(
        tmsl_dataset_read_length_with_index_filter(
            dataset,
            102,
            filter,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(out_len, 0);
    out_len = 123;
    assert_eq!(
        tmsl_dataset_read_length_with_index_filter(
            dataset,
            103,
            filter,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        1
    );
    assert_eq!(out_len, 123);

    // Unfiltered and filtered counts cover the inclusive range.
    let mut count = usize::MAX;
    assert_eq!(
        tmsl_dataset_count(dataset, -1, 104, &mut count, err.as_mut_ptr(), err.len()),
        0,
        "count failed: {}",
        error_text(&err)
    );
    assert_eq!(count, 6);
    count = usize::MAX;
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            dataset,
            -1,
            104,
            filter,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "filtered count failed: {}",
        error_text(&err)
    );
    assert_eq!(count, 4);
    count = usize::MAX;
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            dataset,
            102,
            102,
            filter,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(count, 1);

    // Reversed ranges and empty ranges are zero, not errors.
    count = usize::MAX;
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            dataset,
            104,
            -1,
            filter,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(count, 0);
    count = usize::MAX;
    assert_eq!(
        tmsl_dataset_count(dataset, 104, -1, &mut count, err.as_mut_ptr(), err.len()),
        0
    );
    assert_eq!(count, 0);
    count = usize::MAX;
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            dataset,
            200,
            300,
            filter,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(count, 0);

    // Zero matches are distinguishable from an error.
    let zero_filter = unsafe { compile_json(dataset, br#"{"<Q0":2}"#, &mut err) };
    assert!(
        !zero_filter.is_null(),
        "zero filter compile failed: {}",
        error_text(&err)
    );
    count = usize::MAX;
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            dataset,
            -1,
            104,
            zero_filter,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_eq!(count, 0);
    ts = -7;
    data = ptr::null_mut();
    data_len = 99;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            100,
            zero_filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        1
    );
    assert_eq!(ts, -7);
    assert!(data.is_null());
    assert_eq!(data_len, 99);

    tmsl_compiled_index_filter_free(zero_filter);
    tmsl_compiled_index_filter_free(filter);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_index_filter_point_reads_and_counts_failures() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let wide = index_filter_config(8);
    let wide_dataset = create_dataset(
        store,
        &kind,
        "index-filter-failures-wide",
        &wide,
        CreatePath::Config,
        &mut err,
    );
    assert!(
        !wide_dataset.is_null(),
        "create failed: {}",
        error_text(&err)
    );
    write_indexed(wide_dataset, 10, b"x", &u64::MAX.to_le_bytes(), &mut err);
    let filter = unsafe { compile_json(wide_dataset, br#"{"<Q0":1}"#, &mut err) };
    assert!(!filter.is_null(), "compile failed: {}", error_text(&err));

    let narrow = index_filter_config(4);
    let narrow_dataset = create_dataset(
        store,
        &kind,
        "index-filter-failures-narrow",
        &narrow,
        CreatePath::Config,
        &mut err,
    );
    assert!(
        !narrow_dataset.is_null(),
        "create failed: {}",
        error_text(&err)
    );

    let sentinel_ts = -1234i64;
    let sentinel_data = 0xdead_beef as *mut c_uchar;
    let sentinel_len = 77usize;

    // Wrong-width filters fail point reads without publishing outputs.
    let mut ts = sentinel_ts;
    let mut data = sentinel_data;
    let mut data_len = sentinel_len;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            narrow_dataset,
            10,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(ts, sentinel_ts);
    assert_eq!(data, sentinel_data);
    assert_eq!(data_len, sentinel_len);
    assert!(error_text(&err).contains("does not match"));

    ts = sentinel_ts;
    data = sentinel_data;
    data_len = sentinel_len;
    assert_eq!(
        tmsl_dataset_read_latest_with_index_filter(
            narrow_dataset,
            filter,
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(ts, sentinel_ts);
    assert_eq!(data, sentinel_data);
    assert_eq!(data_len, sentinel_len);

    let mut out_len = 0xabcdu32;
    assert_eq!(
        tmsl_dataset_read_length_with_index_filter(
            narrow_dataset,
            10,
            filter,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(out_len, 0xabcdu32);

    assert_eq!(
        tmsl_dataset_read_exist_with_index_filter(
            narrow_dataset,
            10,
            filter,
            err.as_mut_ptr(),
            err.len()
        ),
        -1
    );

    // Wrong-width counts fail without touching the required count output.
    let mut count = 55usize;
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            narrow_dataset,
            0,
            100,
            filter,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(count, 55);
    assert!(error_text(&err).contains("does not match"));

    // A missing required count output is rejected.
    assert_eq!(
        tmsl_dataset_count(
            wide_dataset,
            0,
            100,
            ptr::null_mut(),
            err.as_mut_ptr(),
            err.len()
        ),
        -1
    );
    assert!(error_text(&err).contains("out_count is null"));
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            wide_dataset,
            0,
            100,
            filter,
            ptr::null_mut(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );

    // A misaligned count output slot is rejected before writing.
    let mut storage = [0usize; 2];
    let misaligned = unsafe { storage.as_mut_ptr().cast::<u8>().add(1) }.cast::<usize>();
    assert_eq!(
        tmsl_dataset_count(
            wide_dataset,
            0,
            100,
            misaligned,
            err.as_mut_ptr(),
            err.len()
        ),
        -1
    );
    assert!(error_text(&err).contains("misaligned"));

    // Null filters fail and leave outputs untouched.
    ts = sentinel_ts;
    data = sentinel_data;
    data_len = sentinel_len;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            wide_dataset,
            10,
            ptr::null_mut(),
            &mut ts,
            &mut data,
            &mut data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(ts, sentinel_ts);
    assert_eq!(data, sentinel_data);
    assert_eq!(data_len, sentinel_len);
    assert!(error_text(&err).contains("compiled index filter is null"));

    count = 55;
    assert_eq!(
        tmsl_dataset_count_with_index_filter(
            wide_dataset,
            0,
            100,
            ptr::null_mut(),
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(count, 55);

    tmsl_compiled_index_filter_free(filter);
    close_dataset(narrow_dataset, &mut err);
    close_dataset(wide_dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_index_filter_point_reads_preserve_outputs_on_hit_errors() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(8);
    let dataset = create_dataset(
        store,
        &kind,
        "index-filter-hit-errors",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));
    write_indexed(dataset, 10, b"payload", &u64::MAX.to_le_bytes(), &mut err);

    let filter = unsafe { compile_json(dataset, br#"{"<Q0":18446744073709551615}"#, &mut err) };
    assert!(!filter.is_null(), "compile failed: {}", error_text(&err));

    let sentinel_ts = -4321i64;
    let sentinel_data = 0xdead_beef as *mut c_uchar;
    let sentinel_len = 123usize;

    // A matching read with a null data output must not publish the timestamp.
    let mut ts = sentinel_ts;
    let mut out_data = sentinel_data;
    let mut out_len = sentinel_len;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            10,
            filter,
            &mut ts,
            ptr::null_mut(),
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(ts, sentinel_ts);
    assert_eq!(out_len, sentinel_len);

    // A matching read with a null length output must not publish data or
    // timestamp either.
    ts = sentinel_ts;
    out_data = sentinel_data;
    out_len = sentinel_len;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            10,
            filter,
            &mut ts,
            &mut out_data,
            ptr::null_mut(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(ts, sentinel_ts);
    assert_eq!(out_data, sentinel_data);

    // The latest variant follows the same publish-after-validate contract.
    ts = sentinel_ts;
    out_data = sentinel_data;
    out_len = sentinel_len;
    assert_eq!(
        tmsl_dataset_read_latest_with_index_filter(
            dataset,
            filter,
            &mut ts,
            ptr::null_mut(),
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(ts, sentinel_ts);
    assert_eq!(out_len, sentinel_len);

    ts = sentinel_ts;
    out_data = sentinel_data;
    out_len = sentinel_len;
    assert_eq!(
        tmsl_dataset_read_latest_with_index_filter(
            dataset,
            filter,
            &mut ts,
            &mut out_data,
            ptr::null_mut(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(ts, sentinel_ts);
    assert_eq!(out_data, sentinel_data);
    assert_eq!(out_len, sentinel_len);

    // A valid call still publishes all outputs after those failures.
    ts = 0;
    out_data = ptr::null_mut();
    out_len = 0;
    assert_eq!(
        tmsl_dataset_read_with_index_filter(
            dataset,
            10,
            filter,
            &mut ts,
            &mut out_data,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "valid filtered read failed: {}",
        error_text(&err)
    );
    assert_eq!(ts, 10);
    assert_eq!(out_len, b"payload".len());
    assert_eq!(
        unsafe { std::slice::from_raw_parts(out_data, out_len) },
        b"payload"
    );
    tmsl_data_free(out_data.cast::<c_void>());

    tmsl_compiled_index_filter_free(filter);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_index_filter_read_length_rejects_misaligned_output() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(8);
    let dataset = create_dataset(
        store,
        &kind,
        "index-filter-length-align",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));
    write_indexed(dataset, 10, b"payload", &u64::MAX.to_le_bytes(), &mut err);
    let filter = unsafe { compile_json(dataset, br#"{"<Q0":18446744073709551615}"#, &mut err) };
    assert!(!filter.is_null(), "compile failed: {}", error_text(&err));

    let mut storage = [0u32; 2];
    let misaligned = unsafe { storage.as_mut_ptr().cast::<u8>().add(1) }.cast::<u32>();
    assert_eq!(
        tmsl_dataset_read_length_with_index_filter(
            dataset,
            10,
            filter,
            misaligned,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(storage, [0u32, 0u32]);
    assert!(error_text(&err).contains("misaligned"));

    tmsl_compiled_index_filter_free(filter);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

fn dictionary_key_identifier(
    dictionary: *mut c_void,
    key: &[u8],
    err: &mut [c_char],
) -> (i32, u32) {
    let mut identifier = 0u32;
    let rc = tmsl_dataset_dictionary_key_identifier(
        dictionary,
        key.as_ptr(),
        key.len(),
        &mut identifier,
        err.as_mut_ptr(),
        err.len(),
    );
    (rc, identifier)
}

fn dictionary_keys(dictionary: *mut c_void, err: &mut [c_char]) -> Vec<(u32, Vec<u8>)> {
    let mut entries: *mut TmslDictionaryKey = ptr::null_mut();
    let mut count = 0usize;
    assert_eq!(
        tmsl_dataset_dictionary_list_keys(
            dictionary,
            &mut entries,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "list keys failed: {}",
        error_text(err)
    );
    let mut out = Vec::new();
    for idx in 0..count {
        let entry = unsafe { &*entries.add(idx) };
        out.push((
            entry.identifier,
            unsafe { std::slice::from_raw_parts(entry.key, entry.key_len) }.to_vec(),
        ));
    }
    tmsl_dataset_dictionary_keys_free(entries, count);
    out
}

#[test]
fn cffi_dictionary_assign_list_and_persist_in_id_order() {
    let (tmp, kind, store, mut err) = open_cffi_store();
    let name = CString::new("sensor").unwrap();
    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let dict_name = CString::new("station").unwrap();
    let dict =
        tmsl_dataset_dictionary_open(dataset, dict_name.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !dict.is_null(),
        "open dictionary failed: {}",
        error_text(&err)
    );

    // Keys may contain non-ASCII bytes, spaces, and embedded NUL bytes.
    let keys: Vec<Vec<u8>> = vec![
        b"Beijing North".to_vec(),
        "北京南站".as_bytes().to_vec(),
        b"byte\0zero".to_vec(),
    ];
    let mut ids = Vec::new();
    for key in &keys {
        let (rc, id) = dictionary_key_identifier(dict, key, &mut err);
        assert_eq!(rc, 0, "assign failed: {}", error_text(&err));
        ids.push(id);
    }
    assert_eq!(ids, vec![1, 2, 3]);

    // Repeated lookup returns the stable ID and never appends a duplicate.
    let (rc, id) = dictionary_key_identifier(dict, &keys[2], &mut err);
    assert_eq!(rc, 0, "lookup failed: {}", error_text(&err));
    assert_eq!(id, 3);

    let listed = dictionary_keys(dict, &mut err);
    assert_eq!(
        listed,
        vec![
            (1, keys[0].clone()),
            (2, keys[1].clone()),
            (3, keys[2].clone())
        ]
    );

    // Releasing the dictionary handle leaves the dataset usable.
    assert_eq!(
        tmsl_dataset_dictionary_close(dict, err.as_mut_ptr(), err.len()),
        0
    );
    write(dataset, 1, b"payload", &mut err);

    let reopened =
        tmsl_dataset_dictionary_open(dataset, dict_name.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !reopened.is_null(),
        "reopen dictionary failed: {}",
        error_text(&err)
    );
    assert_eq!(dictionary_keys(reopened, &mut err).len(), 3);
    assert_eq!(dictionary_key_identifier(reopened, &keys[0], &mut err).1, 1);
    assert_eq!(
        tmsl_dataset_dictionary_close(reopened, err.as_mut_ptr(), err.len()),
        0
    );

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);

    // A fresh store/dataset reloads the same persisted mapping.
    let dir = CString::new(tmp.path().to_string_lossy().as_bytes()).unwrap();
    let store2 = tmsl_store_open(dir.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !store2.is_null(),
        "store reopen failed: {}",
        error_text(&err)
    );
    let dataset2 = tmsl_dataset_open(
        store2,
        name.as_ptr(),
        kind.as_ptr(),
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(
        !dataset2.is_null(),
        "dataset reopen failed: {}",
        error_text(&err)
    );
    let dict3 =
        tmsl_dataset_dictionary_open(dataset2, dict_name.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !dict3.is_null(),
        "dictionary reopen failed: {}",
        error_text(&err)
    );
    assert_eq!(
        dictionary_keys(dict3, &mut err),
        vec![
            (1, keys[0].clone()),
            (2, keys[1].clone()),
            (3, keys[2].clone())
        ]
    );
    assert_eq!(
        tmsl_dataset_dictionary_close(dict3, err.as_mut_ptr(), err.len()),
        0
    );
    close_dataset(dataset2, &mut err);
    assert_eq!(tmsl_store_close(store2, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dictionary_handle_lifetime_is_independent_of_dataset_close() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let name = CString::new("lifetime").unwrap();
    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let dict_name = CString::new("station").unwrap();
    let dict =
        tmsl_dataset_dictionary_open(dataset, dict_name.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !dict.is_null(),
        "open dictionary failed: {}",
        error_text(&err)
    );
    assert_eq!(
        dictionary_key_identifier(dict, b"north", &mut err).0,
        0,
        "assign failed: {}",
        error_text(&err)
    );

    close_dataset(dataset, &mut err);

    // The handle stays allocated, but the closed dataset invalidates its state.
    let (rc, _) = dictionary_key_identifier(dict, b"north", &mut err);
    assert_eq!(rc, -1);
    assert!(
        error_text(&err).contains("closed"),
        "err: {}",
        error_text(&err)
    );

    let mut entries: *mut TmslDictionaryKey = ptr::null_mut();
    let mut count = 99usize;
    assert_eq!(
        tmsl_dataset_dictionary_list_keys(
            dict,
            &mut entries,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert!(entries.is_null());
    assert_eq!(count, 99, "failed list must not publish the count");
    assert!(
        error_text(&err).contains("closed"),
        "err: {}",
        error_text(&err)
    );

    // The dictionary handle is released independently of the dataset.
    assert_eq!(
        tmsl_dataset_dictionary_close(dict, err.as_mut_ptr(), err.len()),
        0
    );
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dictionary_rejects_invalid_inputs_without_publishing_output() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let name = CString::new("errors").unwrap();
    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let dict_name = CString::new("station").unwrap();
    let dict =
        tmsl_dataset_dictionary_open(dataset, dict_name.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !dict.is_null(),
        "open dictionary failed: {}",
        error_text(&err)
    );

    // Null data with a nonzero length is rejected before any output is written.
    let mut identifier = 0xAAAA_AAAAu32;
    assert_eq!(
        tmsl_dataset_dictionary_key_identifier(
            dict,
            ptr::null(),
            3,
            &mut identifier,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(identifier, 0xAAAA_AAAA);
    assert!(
        error_text(&err).contains("null"),
        "err: {}",
        error_text(&err)
    );

    // Invalid UTF-8 input.
    let (rc, _) = dictionary_key_identifier(dict, &[0xffu8, 0xfe], &mut err);
    assert_eq!(rc, -1);
    assert!(
        error_text(&err).contains("UTF-8"),
        "err: {}",
        error_text(&err)
    );

    // Empty, comma, CR/LF keys are rejected by the shared Rust validation.
    let (rc, _) = dictionary_key_identifier(dict, b"", &mut err);
    assert_eq!(rc, -1);
    assert!(
        error_text(&err).contains("empty"),
        "err: {}",
        error_text(&err)
    );
    assert_eq!(dictionary_key_identifier(dict, b"a,b", &mut err).0, -1);
    assert!(error_text(&err).contains(','), "err: {}", error_text(&err));
    assert_eq!(dictionary_key_identifier(dict, b"a\nb", &mut err).0, -1);

    // Null output pointer.
    assert_eq!(
        tmsl_dataset_dictionary_key_identifier(
            dict,
            b"ok".as_ptr(),
            2,
            ptr::null_mut(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );

    // Null handle.
    assert_eq!(
        dictionary_key_identifier(ptr::null_mut(), b"ok", &mut err).0,
        -1
    );

    // List with a null output pointer must not publish the count.
    let mut count = 7usize;
    assert_eq!(
        tmsl_dataset_dictionary_list_keys(
            dict,
            ptr::null_mut(),
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(count, 7);

    // Invalid and null dictionary names.
    let bad_name = CString::new("bad name").unwrap();
    assert!(
        tmsl_dataset_dictionary_open(dataset, bad_name.as_ptr(), err.as_mut_ptr(), err.len())
            .is_null()
    );
    assert!(
        tmsl_dataset_dictionary_open(dataset, ptr::null(), err.as_mut_ptr(), err.len()).is_null()
    );

    // Null dictionary handle cannot be closed.
    assert_eq!(
        tmsl_dataset_dictionary_close(ptr::null_mut(), err.as_mut_ptr(), err.len()),
        -1
    );

    assert_eq!(
        tmsl_dataset_dictionary_close(dict, err.as_mut_ptr(), err.len()),
        0
    );
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_dictionary_read_only_snapshot_and_missing_dictionary() {
    let (tmp, kind, store, mut err) = open_cffi_store();
    let name = CString::new("readonly").unwrap();
    let dataset = tmsl_dataset_create(
        store,
        name.as_ptr(),
        kind.as_ptr(),
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        6,
        0,
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let dict_name = CString::new("station").unwrap();
    let dict =
        tmsl_dataset_dictionary_open(dataset, dict_name.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !dict.is_null(),
        "open dictionary failed: {}",
        error_text(&err)
    );
    assert_eq!(dictionary_key_identifier(dict, b"north", &mut err).1, 1);
    assert_eq!(
        dictionary_key_identifier(dict, "广州南站".as_bytes(), &mut err).1,
        2
    );
    assert_eq!(
        tmsl_dataset_dictionary_close(dict, err.as_mut_ptr(), err.len()),
        0
    );
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);

    // Reopen the same directory read-only.
    let dir = CString::new(tmp.path().to_string_lossy().as_bytes()).unwrap();
    let mut config: TmslStoreConfigFFI = unsafe { std::mem::zeroed() };
    assert_eq!(
        tmsl_store_config_default(&mut config, err.as_mut_ptr(), err.len()),
        0
    );
    config.read_only_mode = 2; // TMSL_STORE_READ_ONLY_TRUE
    let ro_store = tmsl_store_open_with_config(dir.as_ptr(), &config, err.as_mut_ptr(), err.len());
    assert!(
        !ro_store.is_null(),
        "read-only store failed: {}",
        error_text(&err)
    );
    let ro_dataset = tmsl_dataset_open(
        ro_store,
        name.as_ptr(),
        kind.as_ptr(),
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(
        !ro_dataset.is_null(),
        "read-only dataset failed: {}",
        error_text(&err)
    );
    let ro_dict =
        tmsl_dataset_dictionary_open(ro_dataset, dict_name.as_ptr(), err.as_mut_ptr(), err.len());
    assert!(
        !ro_dict.is_null(),
        "read-only dictionary failed: {}",
        error_text(&err)
    );

    // The persisted snapshot, including non-ASCII keys, stays ordered by ID.
    assert_eq!(
        dictionary_keys(ro_dict, &mut err),
        vec![(1, b"north".to_vec()), (2, "广州南站".as_bytes().to_vec())]
    );
    assert_eq!(dictionary_key_identifier(ro_dict, b"north", &mut err).1, 1);

    // Unknown keys are rejected and never allocated in a read-only snapshot.
    let (rc, _) = dictionary_key_identifier(ro_dict, b"east", &mut err);
    assert_eq!(rc, -1);
    assert!(
        error_text(&err).to_lowercase().contains("not found"),
        "err: {}",
        error_text(&err)
    );
    assert_eq!(dictionary_keys(ro_dict, &mut err).len(), 2);

    // A missing dictionary is reported and not created.
    let missing_name = CString::new("missing").unwrap();
    assert!(tmsl_dataset_dictionary_open(
        ro_dataset,
        missing_name.as_ptr(),
        err.as_mut_ptr(),
        err.len()
    )
    .is_null());
    assert!(
        error_text(&err).to_lowercase().contains("not found"),
        "err: {}",
        error_text(&err)
    );
    assert!(!tmp
        .path()
        .join("readonly")
        .join("temperature")
        .join("dictionary")
        .join("missing")
        .exists());

    assert_eq!(
        tmsl_dataset_dictionary_close(ro_dict, err.as_mut_ptr(), err.len()),
        0
    );
    close_dataset(ro_dataset, &mut err);
    assert_eq!(tmsl_store_close(ro_store, err.as_mut_ptr(), err.len()), 0);
}

// ─── Compiled index structs ────────────────────────────────────────────────

fn sv(tag: u32, value: TmslIndexStructValueUnion) -> TmslIndexStructValue {
    TmslIndexStructValue { tag, value }
}

fn sv_i32(value: i32) -> TmslIndexStructValue {
    sv(
        TMSL_INDEX_STRUCT_TAG_I32,
        TmslIndexStructValueUnion { i32: value },
    )
}

fn sv_i64(value: i64) -> TmslIndexStructValue {
    sv(
        TMSL_INDEX_STRUCT_TAG_I64,
        TmslIndexStructValueUnion { i64: value },
    )
}

fn sv_u64(value: u64) -> TmslIndexStructValue {
    sv(
        TMSL_INDEX_STRUCT_TAG_U64,
        TmslIndexStructValueUnion { u64: value },
    )
}

fn sv_f32(value: f32) -> TmslIndexStructValue {
    sv(
        TMSL_INDEX_STRUCT_TAG_F32,
        TmslIndexStructValueUnion { f32: value },
    )
}

fn sv_f64(value: f64) -> TmslIndexStructValue {
    sv(
        TMSL_INDEX_STRUCT_TAG_F64,
        TmslIndexStructValueUnion { f64: value },
    )
}

unsafe fn compile_struct(
    dataset: *mut c_void,
    format: &[u8],
    err: &mut [c_char],
) -> *mut c_void {
    tmsl_dataset_compile_index_struct(
        dataset,
        format.as_ptr().cast::<c_char>(),
        format.len(),
        err.as_mut_ptr(),
        err.len(),
    )
}

unsafe fn encode_struct(
    compiled: *mut c_void,
    values: &[TmslIndexStructValue],
    err: &mut [c_char],
) -> Vec<u8> {
    let mut out: *mut c_uchar = ptr::null_mut();
    let mut out_len = 0usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            values.as_ptr(),
            values.len(),
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "encode failed: {}",
        error_text(err)
    );
    let bytes = if out_len == 0 {
        Vec::new()
    } else {
        std::slice::from_raw_parts(out, out_len).to_vec()
    };
    tmsl_data_free(out.cast::<c_void>());
    bytes
}

unsafe fn decode_struct(
    compiled: *mut c_void,
    index_data: &[u8],
    err: &mut [c_char],
) -> Vec<TmslIndexStructValue> {
    let mut out: *mut TmslIndexStructValue = ptr::null_mut();
    let mut count = 0usize;
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            compiled,
            index_data.as_ptr(),
            index_data.len(),
            &mut out,
            &mut count,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "decode failed: {}",
        error_text(err)
    );
    let values = if count == 0 {
        Vec::new()
    } else {
        std::slice::from_raw_parts(out, count).to_vec()
    };
    tmsl_index_struct_values_free(out, count);
    values
}

#[test]
fn cffi_compiled_index_struct_big_endian_roundtrip_detached() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(10);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-be",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let compiled = unsafe { compile_struct(dataset, b">HBI", &mut err) };
    assert!(!compiled.is_null(), "compile failed: {}", error_text(&err));

    let values = [sv_i32(42), sv_i32(7), sv_u64(1000)];
    let bytes = unsafe { encode_struct(compiled, &values, &mut err) };
    assert_eq!(
        bytes,
        vec![0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00]
    );

    // The compiled handle is independent of the dataset handle.
    close_dataset(dataset, &mut err);

    let decoded = unsafe { decode_struct(compiled, &bytes, &mut err) };
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[0].tag, TMSL_INDEX_STRUCT_TAG_U16);
    assert_eq!(unsafe { decoded[0].value.u16 }, 42);
    assert_eq!(decoded[1].tag, TMSL_INDEX_STRUCT_TAG_U8);
    assert_eq!(unsafe { decoded[1].value.u8 }, 7);
    assert_eq!(decoded[2].tag, TMSL_INDEX_STRUCT_TAG_U32);
    assert_eq!(unsafe { decoded[2].value.u32 }, 1000);

    // Still usable after the dataset closed, and re-encoding is stable.
    let again = unsafe { encode_struct(compiled, &values, &mut err) };
    assert_eq!(again, bytes);

    tmsl_compiled_index_struct_free(compiled);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_struct_little_endian_and_nonzero_tail() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(10);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-le",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let compiled = unsafe { compile_struct(dataset, b"<HBI", &mut err) };
    assert!(!compiled.is_null(), "compile failed: {}", error_text(&err));

    let values = [sv_i32(42), sv_i32(7), sv_u64(1000)];
    let bytes = unsafe { encode_struct(compiled, &values, &mut err) };
    assert_eq!(
        bytes,
        vec![0x2a, 0x00, 0x07, 0xe8, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00]
    );

    // Undeclared tail bytes are ignored by decode even when nonzero.
    let mut tailed = bytes.clone();
    tailed[7] = 0xaa;
    tailed[8] = 0xbb;
    tailed[9] = 0xcc;
    let decoded = unsafe { decode_struct(compiled, &tailed, &mut err) };
    assert_eq!(decoded.len(), 3);
    assert_eq!(unsafe { decoded[0].value.u16 }, 42);
    assert_eq!(unsafe { decoded[1].value.u8 }, 7);
    assert_eq!(unsafe { decoded[2].value.u32 }, 1000);

    // Re-encoding zero-fills the undeclared tail.
    let reencoded = unsafe { encode_struct(compiled, &values, &mut err) };
    assert_eq!(reencoded, bytes);

    tmsl_compiled_index_struct_free(compiled);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_struct_integer_and_float_boundaries() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(16);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-range",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let compiled = unsafe { compile_struct(dataset, b"qQ", &mut err) };
    assert!(!compiled.is_null(), "compile failed: {}", error_text(&err));
    let values = [sv_i64(i64::MIN), sv_u64(u64::MAX)];
    let bytes = unsafe { encode_struct(compiled, &values, &mut err) };
    let decoded = unsafe { decode_struct(compiled, &bytes, &mut err) };
    assert_eq!(decoded[0].tag, TMSL_INDEX_STRUCT_TAG_I64);
    assert_eq!(unsafe { decoded[0].value.i64 }, i64::MIN);
    assert_eq!(decoded[1].tag, TMSL_INDEX_STRUCT_TAG_U64);
    assert_eq!(unsafe { decoded[1].value.u64 }, u64::MAX);
    tmsl_compiled_index_struct_free(compiled);

    // f: F64 1.5 is exact, F64 0.1 is not; negative zero keeps its bits.
    let narrow = unsafe { compile_struct(dataset, b"f", &mut err) };
    assert!(!narrow.is_null(), "compile failed: {}", error_text(&err));
    let one_and_half = unsafe { encode_struct(narrow, &[sv_f64(1.5)], &mut err) };
    let mut expected_half = 1.5f32.to_bits().to_be_bytes().to_vec();
    expected_half.resize(16, 0);
    assert_eq!(one_and_half, expected_half);

    let neg_zero = unsafe { encode_struct(narrow, &[sv_f32(-0.0)], &mut err) };
    let mut expected_neg_zero = (-0.0f32).to_bits().to_be_bytes().to_vec();
    expected_neg_zero.resize(16, 0);
    assert_eq!(neg_zero, expected_neg_zero);
    let decoded_neg_zero = unsafe { decode_struct(narrow, &neg_zero, &mut err) };
    assert_eq!(
        unsafe { decoded_neg_zero[0].value.f32 }.to_bits(),
        (-0.0f32).to_bits()
    );

    let mut out: *mut c_uchar = 0xdead_beef as *mut c_uchar;
    let mut out_len = 99usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            narrow,
            [sv_f64(0.1)].as_ptr(),
            1,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "inexact f64->f must fail"
    );
    assert_eq!(out, 0xdead_beef as *mut c_uchar, "no partial output");
    assert_eq!(out_len, 99, "no partial length");
    tmsl_compiled_index_struct_free(narrow);

    // Out-of-range integer conversion fails without publishing output.
    let byte_layout = unsafe { compile_struct(dataset, b"B", &mut err) };
    assert!(!byte_layout.is_null(), "compile failed: {}", error_text(&err));
    out = 0xdead_beef as *mut c_uchar;
    out_len = 11;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            byte_layout,
            [sv_i64(300)].as_ptr(),
            1,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "integer 300 must not fit in u8"
    );
    assert_eq!(out, 0xdead_beef as *mut c_uchar, "no partial output");
    assert_eq!(out_len, 11, "no partial length");
    tmsl_compiled_index_struct_free(byte_layout);

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_struct_encode_write_filter_read_decode() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(10);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-integration",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let compiled = unsafe { compile_struct(dataset, b">HBI", &mut err) };
    assert!(!compiled.is_null(), "compile failed: {}", error_text(&err));
    let encoded =
        unsafe { encode_struct(compiled, &[sv_i32(42), sv_i32(7), sv_u64(1000)], &mut err) };
    assert_eq!(
        encoded,
        vec![0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00]
    );
    write_indexed(dataset, 100, b"a", &encoded, &mut err);
    write_indexed(
        dataset,
        101,
        b"b",
        &[0x00, 0x01, 0x02, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00],
        &mut err,
    );

    let json = br#"{"H0":42,"B2":7,"I3":1000}"#;
    let filter = unsafe { compile_json(dataset, json, &mut err) };
    assert!(
        !filter.is_null(),
        "filter compile failed: {}",
        error_text(&err)
    );

    let mut bitmap: *mut c_uchar = ptr::null_mut();
    let mut bitmap_len = 0usize;
    assert_eq!(
        tmsl_dataset_query_exist_with_index_filter(
            dataset,
            100,
            102,
            filter,
            &mut bitmap,
            &mut bitmap_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "filter query failed: {}",
        error_text(&err)
    );
    assert_eq!(
        unsafe { std::slice::from_raw_parts(bitmap, bitmap_len) },
        &[0b1]
    );
    tmsl_data_free(bitmap.cast::<c_void>());
    tmsl_compiled_index_filter_free(filter);

    let mut ts = 0i64;
    let mut data: *mut c_uchar = ptr::null_mut();
    let mut data_len = 0usize;
    let mut index_data: *mut c_uchar = ptr::null_mut();
    let mut index_len = 0usize;
    assert_eq!(
        tmsl_dataset_read_with_index_data(
            dataset,
            100,
            &mut ts,
            &mut data,
            &mut data_len,
            &mut index_data,
            &mut index_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "read failed: {}",
        error_text(&err)
    );
    let read_bytes = unsafe { std::slice::from_raw_parts(index_data, index_len) }.to_vec();
    tmsl_data_free(data.cast::<c_void>());
    tmsl_data_free(index_data.cast::<c_void>());

    let decoded = unsafe { decode_struct(compiled, &read_bytes, &mut err) };
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[0].tag, TMSL_INDEX_STRUCT_TAG_U16);
    assert_eq!(unsafe { decoded[0].value.u16 }, 42);
    assert_eq!(decoded[1].tag, TMSL_INDEX_STRUCT_TAG_U8);
    assert_eq!(unsafe { decoded[1].value.u8 }, 7);
    assert_eq!(decoded[2].tag, TMSL_INDEX_STRUCT_TAG_U32);
    assert_eq!(unsafe { decoded[2].value.u32 }, 1000);

    tmsl_compiled_index_struct_free(compiled);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_struct_rejects_bad_input_without_partial_output() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(2);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-bad",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    let compiled = unsafe { compile_struct(dataset, b"H", &mut err) };
    assert!(!compiled.is_null(), "compile failed: {}", error_text(&err));

    // Unknown tag is rejected before the union is read.
    let bad_tag = TmslIndexStructValue {
        tag: 99,
        value: TmslIndexStructValueUnion { u64: 0 },
    };
    let mut out: *mut c_uchar = 0xdead_beef as *mut c_uchar;
    let mut out_len = 77usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            &bad_tag,
            1,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(out, 0xdead_beef as *mut c_uchar, "no partial output");
    assert_eq!(out_len, 77, "no partial length");

    // NULL values with a nonzero count is rejected.
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            ptr::null(),
            1,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(out, 0xdead_beef as *mut c_uchar);

    // Wrong value count is rejected.
    let two = [sv_i32(1), sv_i32(2)];
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            two.as_ptr(),
            2,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(out, 0xdead_beef as *mut c_uchar);

    // Wrong encoded length is rejected and no values are published.
    let mut values_out: *mut TmslIndexStructValue = 0xdead_beef as *mut TmslIndexStructValue;
    let mut count_out = 55usize;
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            compiled,
            [0u8; 1].as_ptr(),
            1,
            &mut values_out,
            &mut count_out,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(
        values_out, 0xdead_beef as *mut TmslIndexStructValue,
        "no partial values"
    );
    assert_eq!(count_out, 55, "no partial count");

    // NULL output slots are rejected even for valid input.
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            [sv_i32(7)].as_ptr(),
            1,
            ptr::null_mut(),
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            compiled,
            [0u8, 7].as_ptr(),
            2,
            ptr::null_mut(),
            &mut count_out,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );

    // Wrong output length pointer.
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            [sv_i32(7)].as_ptr(),
            1,
            &mut out,
            ptr::null_mut(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );

    tmsl_compiled_index_struct_free(compiled);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_struct_null_and_zero_width_combinations() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(10);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-empty",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    // Empty format is a valid zero-field layout; NULL format + 0 is accepted.
    let empty = tmsl_dataset_compile_index_struct(
        dataset,
        ptr::null(),
        0,
        err.as_mut_ptr(),
        err.len(),
    );
    assert!(!empty.is_null(), "empty compile failed: {}", error_text(&err));

    // Zero values encodes to index_data_size zero bytes.
    let mut out: *mut c_uchar = ptr::null_mut();
    let mut out_len = 0usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            empty,
            ptr::null(),
            0,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "empty encode failed: {}",
        error_text(&err)
    );
    assert_eq!(out_len, 10);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(out, out_len) },
        &[0u8; 10]
    );
    tmsl_data_free(out.cast::<c_void>());

    // Decode returns no values for a zero-field layout.
    let mut values_out: *mut TmslIndexStructValue = 0xdead_beef as *mut TmslIndexStructValue;
    let mut count_out = 9usize;
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            empty,
            [0u8; 10].as_ptr(),
            10,
            &mut values_out,
            &mut count_out,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert!(values_out.is_null(), "zero-field decode publishes NULL");
    assert_eq!(count_out, 0);
    tmsl_compiled_index_struct_free(empty);

    // NULL format with a nonzero length is rejected.
    assert!(tmsl_dataset_compile_index_struct(
        dataset,
        ptr::null(),
        1,
        err.as_mut_ptr(),
        err.len()
    )
    .is_null());

    // Zero-width dataset: empty layout encodes/decodes empty buffers.
    let zero_config = index_filter_config(0);
    let zero_dataset = create_dataset(
        store,
        &kind,
        "index-struct-zero-width",
        &zero_config,
        CreatePath::Config,
        &mut err,
    );
    assert!(
        !zero_dataset.is_null(),
        "create zero width failed: {}",
        error_text(&err)
    );
    let zero_compiled = unsafe { compile_struct(zero_dataset, b"", &mut err) };
    assert!(
        !zero_compiled.is_null(),
        "zero width compile failed: {}",
        error_text(&err)
    );
    out = 0xdead_beef as *mut c_uchar;
    out_len = 3;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            zero_compiled,
            ptr::null(),
            0,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert!(out.is_null(), "zero-width encode publishes NULL");
    assert_eq!(out_len, 0);

    values_out = 0xdead_beef as *mut TmslIndexStructValue;
    count_out = 3;
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            zero_compiled,
            ptr::null(),
            0,
            &mut values_out,
            &mut count_out,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert!(values_out.is_null());
    assert_eq!(count_out, 0);

    tmsl_compiled_index_struct_free(zero_compiled);

    // Free helpers accept NULL safely.
    tmsl_compiled_index_struct_free(ptr::null_mut());
    tmsl_index_struct_values_free(ptr::null_mut(), 0);

    close_dataset(zero_dataset, &mut err);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_struct_rejects_invalid_format() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(4);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-format",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    for format in [
        b"T".as_slice(),
        b"HBI".as_slice(),
        b">".as_slice(),
        b"Z".as_slice(),
    ] {
        let compiled = unsafe { compile_struct(dataset, format, &mut err) };
        assert!(
            compiled.is_null(),
            "format {:?} should be rejected",
            String::from_utf8_lossy(format)
        );
    }

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[repr(align(8))]
struct AlignedStructBytes([u8; 128]);

#[test]
fn cffi_compiled_index_struct_rejects_misaligned_and_oversized_inputs() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(2);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-guards",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));
    let compiled = unsafe { compile_struct(dataset, b"H", &mut err) };
    assert!(!compiled.is_null(), "compile failed: {}", error_text(&err));

    // Misaligned values pointer is rejected before any slice is formed.
    let storage = AlignedStructBytes([0u8; 128]);
    let misaligned_values = unsafe { storage.0.as_ptr().add(1) } as *const TmslIndexStructValue;
    let mut out: *mut c_uchar = 0xdead_beef as *mut c_uchar;
    let mut out_len = 31usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            misaligned_values,
            1,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "misaligned values must be rejected"
    );
    assert_eq!(out, 0xdead_beef as *mut c_uchar, "no partial output");
    assert_eq!(out_len, 31, "no partial length");

    // Oversized value count is rejected without touching the pointer range.
    let aligned = [sv_u64(0)];
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            aligned.as_ptr(),
            usize::MAX,
            &mut out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "oversized value count must be rejected"
    );
    assert_eq!(out, 0xdead_beef as *mut c_uchar, "no partial output");
    assert_eq!(out_len, 31, "no partial length");

    // Oversized existing byte length is rejected before slice creation.
    let mut values_out: *mut TmslIndexStructValue = 0xdead_beef as *mut TmslIndexStructValue;
    let mut count_out = 44usize;
    let bytes = [0u8; 2];
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            compiled,
            bytes.as_ptr(),
            usize::MAX,
            &mut values_out,
            &mut count_out,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "oversized byte length must be rejected"
    );
    assert_eq!(
        values_out, 0xdead_beef as *mut TmslIndexStructValue,
        "no partial values"
    );
    assert_eq!(count_out, 44, "no partial count");

    // Misaligned output slots are rejected before any write through them.
    let one = [sv_i32(7)];
    let mut slot_storage = AlignedStructBytes([0u8; 128]);
    let misaligned_out = unsafe { slot_storage.0.as_mut_ptr().add(1) } as *mut *mut c_uchar;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            one.as_ptr(),
            1,
            misaligned_out,
            &mut out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "misaligned out_data slot must be rejected"
    );
    let misaligned_out_len = unsafe { slot_storage.0.as_mut_ptr().add(1) } as *mut usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            one.as_ptr(),
            1,
            &mut out,
            misaligned_out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "misaligned out_data_len slot must be rejected"
    );

    let mut aligned_values_out: *mut TmslIndexStructValue = ptr::null_mut();
    let mut count2 = 5usize;
    let misaligned_values_out =
        unsafe { slot_storage.0.as_mut_ptr().add(1) } as *mut *mut TmslIndexStructValue;
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            compiled,
            bytes.as_ptr(),
            2,
            misaligned_values_out,
            &mut count2,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "misaligned out_values slot must be rejected"
    );
    let misaligned_count = unsafe { slot_storage.0.as_mut_ptr().add(1) } as *mut usize;
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            compiled,
            bytes.as_ptr(),
            2,
            &mut aligned_values_out,
            misaligned_count,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "misaligned out_count slot must be rejected"
    );
    assert_eq!(count2, 5, "no partial count");

    tmsl_compiled_index_struct_free(compiled);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_compiled_index_struct_rejects_overlapping_output_slots() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(2);
    let dataset = create_dataset(
        store,
        &kind,
        "index-struct-overlap",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));
    let compiled = unsafe { compile_struct(dataset, b"H", &mut err) };
    assert!(!compiled.is_null(), "compile failed: {}", error_text(&err));

    let one = [sv_i32(7)];

    // Same address for out_data and out_data_len is rejected before allocation.
    let mut out_storage = AlignedStructBytes([0x5a; 128]);
    let before_out = out_storage.0;
    let same_out = out_storage.0.as_mut_ptr();
    let out_data = same_out as *mut *mut c_uchar;
    let out_data_len = same_out as *mut usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            one.as_ptr(),
            1,
            out_data,
            out_data_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "overlapping encode output slots must be rejected"
    );
    assert_eq!(
        out_storage.0, before_out,
        "overlapping encode leaves storage untouched"
    );

    // Same address for out_values and out_count is rejected before publishing.
    let mut values_storage = AlignedStructBytes([0x5a; 128]);
    let before_values = values_storage.0;
    let same_values = values_storage.0.as_mut_ptr();
    let out_values = same_values as *mut *mut TmslIndexStructValue;
    let out_count = same_values as *mut usize;
    let bytes = [0u8; 2];
    assert_eq!(
        tmsl_compiled_index_struct_decode(
            compiled,
            bytes.as_ptr(),
            2,
            out_values,
            out_count,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1,
        "overlapping decode output slots must be rejected"
    );
    assert_eq!(
        values_storage.0, before_values,
        "overlapping decode leaves storage untouched"
    );

    // Adjacent slots are allowed: encode the one value and observe both slots.
    let mut adjacent_storage = AlignedStructBytes([0u8; 128]);
    let base = adjacent_storage.0.as_mut_ptr();
    let adjacent_out_data = base as *mut *mut c_uchar;
    let adjacent_out_len = unsafe { base.add(8) } as *mut usize;
    assert_eq!(
        tmsl_compiled_index_struct_encode(
            compiled,
            one.as_ptr(),
            1,
            adjacent_out_data,
            adjacent_out_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "adjacent output slots must succeed: {}",
        error_text(&err)
    );
    let encoded_ptr = unsafe { *adjacent_out_data };
    let encoded_len = unsafe { *adjacent_out_len };
    assert_eq!(encoded_len, 2);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(encoded_ptr, encoded_len) },
        &[0x00, 0x07]
    );
    tmsl_data_free(encoded_ptr.cast::<c_void>());

    tmsl_compiled_index_struct_free(compiled);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

fn assert_period_rows(rows: *mut TmslPeriodCount, len: usize, expected: &[(i64, usize)]) {
    if expected.is_empty() {
        assert!(rows.is_null(), "empty period result must be NULL");
        assert_eq!(len, 0, "empty period result length must be zero");
        return;
    }
    assert!(!rows.is_null(), "non-empty period result must be non-NULL");
    assert_eq!(
        (rows as usize) % std::mem::align_of::<TmslPeriodCount>(),
        0,
        "period array must be aligned"
    );
    let actual = unsafe { std::slice::from_raw_parts(rows, len) };
    assert_eq!(
        actual
            .iter()
            .map(|row| (row.period_start, row.count))
            .collect::<Vec<_>>(),
        expected
    );
    tmsl_data_free(rows.cast::<c_void>());
}

#[test]
fn cffi_period_count_delegates_and_validates_outputs() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(8);
    let dataset = create_dataset(
        store,
        &kind,
        "period-count",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    write_indexed(dataset, -1, b"a", &(1u64 << 63).to_le_bytes(), &mut err);
    write_indexed(dataset, 0, b"b", &0u64.to_le_bytes(), &mut err);
    write_indexed(
        dataset,
        20,
        b"c",
        &((1u64 << 63) | 1).to_le_bytes(),
        &mut err,
    );

    // Inclusive end, zero-aligned negative timestamps and omitted empty buckets.
    let mut rows = 0xdead_beef as *mut TmslPeriodCount;
    let mut rows_len = 77usize;
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            -1,
            20,
            10,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "count_by_period failed: {}",
        error_text(&err)
    );
    assert_period_rows(rows, rows_len, &[(-10, 1), (0, 1), (20, 1)]);

    // Reversed and empty ranges are success and clear both outputs.
    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            10,
            -1,
            10,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_period_rows(rows, rows_len, &[]);

    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            100,
            200,
            10,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_period_rows(rows, rows_len, &[]);

    // Invalid period fails and preserves both outputs, including reversed range.
    for (start, end, period) in [(-1i64, 20i64, 0i64), (20, -1, -10)] {
        rows = 0xdead_beef as *mut TmslPeriodCount;
        rows_len = 77;
        assert_eq!(
            tmsl_dataset_count_by_period(
                dataset,
                start,
                end,
                period,
                &mut rows,
                &mut rows_len,
                err.as_mut_ptr(),
                err.len(),
            ),
            -1
        );
        assert_eq!(rows, 0xdead_beef as *mut TmslPeriodCount);
        assert_eq!(rows_len, 77);
        assert!(error_text(&err).contains("period must be positive"));
    }

    // Required slots are validated before writing.
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            -1,
            20,
            10,
            ptr::null_mut(),
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert!(error_text(&err).contains("out_array is null"));
    rows = 0xdead_beef as *mut TmslPeriodCount;
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            -1,
            20,
            10,
            &mut rows,
            ptr::null_mut(),
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(rows, 0xdead_beef as *mut TmslPeriodCount);
    assert!(error_text(&err).contains("out_array_len is null"));

    let mut slots = AlignedStructBytes([0x5a; 128]);
    let misaligned_array = unsafe { slots.0.as_mut_ptr().add(1) } as *mut *mut TmslPeriodCount;
    let mut aligned_len = 77usize;
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            -1,
            20,
            10,
            misaligned_array,
            &mut aligned_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert!(error_text(&err).contains("out_array is misaligned"));
    let mut aligned_array = 0xdead_beef as *mut TmslPeriodCount;
    let misaligned_len = unsafe { slots.0.as_mut_ptr().add(1) } as *mut usize;
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            -1,
            20,
            10,
            &mut aligned_array,
            misaligned_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(aligned_array, 0xdead_beef as *mut TmslPeriodCount);
    assert!(error_text(&err).contains("out_array_len is misaligned"));

    // Overlapping slots are rejected before any write; adjacent slots work.
    let mut overlap_storage = AlignedStructBytes([0x5a; 128]);
    let before = overlap_storage.0;
    let same = overlap_storage.0.as_mut_ptr();
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            -1,
            20,
            10,
            same as *mut *mut TmslPeriodCount,
            same as *mut usize,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(overlap_storage.0, before);
    assert!(error_text(&err).contains("overlap"));

    let mut adjacent_storage = AlignedStructBytes([0x5a; 128]);
    let base = adjacent_storage.0.as_mut_ptr();
    let adjacent_array = base as *mut *mut TmslPeriodCount;
    let adjacent_len = unsafe { base.add(8) } as *mut usize;
    assert_eq!(
        tmsl_dataset_count_by_period(
            dataset,
            -1,
            20,
            10,
            adjacent_array,
            adjacent_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "adjacent slots failed: {}",
        error_text(&err)
    );
    let adjacent_rows = unsafe { *adjacent_array };
    assert_eq!(unsafe { *adjacent_len }, 3);
    tmsl_data_free(adjacent_rows.cast::<c_void>());

    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}

#[test]
fn cffi_period_count_bitwise_filters() {
    let (_tmp, kind, store, mut err) = open_cffi_store();
    let config = index_filter_config(8);
    let dataset = create_dataset(
        store,
        &kind,
        "period-count-bitwise",
        &config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!dataset.is_null(), "create failed: {}", error_text(&err));

    write_indexed(dataset, -1, b"a", &(1u64 << 63).to_le_bytes(), &mut err);
    write_indexed(dataset, 0, b"b", &0u64.to_le_bytes(), &mut err);
    write_indexed(
        dataset,
        20,
        b"c",
        &((1u64 << 63) | 1).to_le_bytes(),
        &mut err,
    );

    // Exact high-bit u64 mask matches -1 and 20 and omits bucket 0.
    let all_set = unsafe {
        compile_json(
            dataset,
            br#"{"<Q0":{"$bitsAllSet":9223372036854775808}}"#,
            &mut err,
        )
    };
    assert!(!all_set.is_null(), "compile failed: {}", error_text(&err));
    let mut rows = 0xdead_beef as *mut TmslPeriodCount;
    let mut rows_len = 77usize;
    assert_eq!(
        tmsl_dataset_count_by_period_with_index_filter(
            dataset,
            -1,
            20,
            10,
            all_set,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0,
        "filtered count_by_period failed: {}",
        error_text(&err)
    );
    assert_period_rows(rows, rows_len, &[(-10, 1), (20, 1)]);

    // High bit expressed as a bit-position array with $bitsAnySet.
    let any_set = unsafe { compile_json(dataset, br#"{"<Q0":{"$bitsAnySet":[63]}}"#, &mut err) };
    assert!(!any_set.is_null(), "compile failed: {}", error_text(&err));
    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period_with_index_filter(
            dataset,
            -1,
            20,
            10,
            any_set,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_period_rows(rows, rows_len, &[(-10, 1), (20, 1)]);

    // $bitsAllClear on the high bit matches only the zero value.
    let all_clear = unsafe {
        compile_json(
            dataset,
            br#"{"<Q0":{"$bitsAllClear":9223372036854775808}}"#,
            &mut err,
        )
    };
    assert!(!all_clear.is_null(), "compile failed: {}", error_text(&err));
    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period_with_index_filter(
            dataset,
            -1,
            20,
            10,
            all_clear,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_period_rows(rows, rows_len, &[(0, 1)]);

    // $bitsAnyClear on high bit + bit 0 matches -1 and 0, omitting 20.
    let any_clear = unsafe {
        compile_json(
            dataset,
            br#"{"<Q0":{"$bitsAnyClear":9223372036854775809}}"#,
            &mut err,
        )
    };
    assert!(!any_clear.is_null(), "compile failed: {}", error_text(&err));
    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period_with_index_filter(
            dataset,
            -1,
            20,
            10,
            any_clear,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_period_rows(rows, rows_len, &[(-10, 1), (0, 1)]);

    // Non-matching filter yields empty success with NULL and zero outputs.
    let none = unsafe { compile_json(dataset, br#"{"<Q0":{"$bitsAllSet":2}}"#, &mut err) };
    assert!(!none.is_null(), "compile failed: {}", error_text(&err));
    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period_with_index_filter(
            dataset,
            100,
            200,
            10,
            none,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        0
    );
    assert_period_rows(rows, rows_len, &[]);

    // Invalid period preserves outputs even with a compiled filter and reversed range.
    for (start, end, period) in [(-1i64, 20i64, 0i64), (20, -1, -10)] {
        rows = 0xdead_beef as *mut TmslPeriodCount;
        rows_len = 77;
        assert_eq!(
            tmsl_dataset_count_by_period_with_index_filter(
                dataset,
                start,
                end,
                period,
                all_set,
                &mut rows,
                &mut rows_len,
                err.as_mut_ptr(),
                err.len(),
            ),
            -1
        );
        assert_eq!(rows, 0xdead_beef as *mut TmslPeriodCount);
        assert_eq!(rows_len, 77);
    }

    // Null filter fails and preserves outputs.
    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period_with_index_filter(
            dataset,
            -1,
            20,
            10,
            ptr::null_mut(),
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(rows, 0xdead_beef as *mut TmslPeriodCount);
    assert_eq!(rows_len, 77);
    assert!(error_text(&err).contains("compiled index filter is null"));

    // Wrong-width filters fail even for reversed ranges and preserve outputs.
    let narrow_config = index_filter_config(4);
    let narrow = create_dataset(
        store,
        &kind,
        "period-count-bitwise-narrow",
        &narrow_config,
        CreatePath::Config,
        &mut err,
    );
    assert!(!narrow.is_null(), "create failed: {}", error_text(&err));
    rows = 0xdead_beef as *mut TmslPeriodCount;
    rows_len = 77;
    assert_eq!(
        tmsl_dataset_count_by_period_with_index_filter(
            narrow,
            20,
            -1,
            10,
            all_set,
            &mut rows,
            &mut rows_len,
            err.as_mut_ptr(),
            err.len(),
        ),
        -1
    );
    assert_eq!(rows, 0xdead_beef as *mut TmslPeriodCount);
    assert_eq!(rows_len, 77);
    assert!(error_text(&err).contains("does not match"));

    // The shared JSON parser forwards bitwise errors to the core compiler.
    let invalid_position =
        unsafe { compile_json(dataset, br#"{"B0":{"$bitsAnySet":[8]}}"#, &mut err) };
    assert!(invalid_position.is_null(), "invalid bit position must fail");
    assert!(error_text(&err).contains("bitsAnySet"));
    let invalid_signed = unsafe { compile_json(dataset, br#"{"b0":{"$bitsAllSet":1}}"#, &mut err) };
    assert!(invalid_signed.is_null(), "signed bitwise field must fail");
    assert!(error_text(&err).contains("unsigned integer field"));

    tmsl_compiled_index_filter_free(all_set);
    tmsl_compiled_index_filter_free(any_set);
    tmsl_compiled_index_filter_free(all_clear);
    tmsl_compiled_index_filter_free(any_clear);
    tmsl_compiled_index_filter_free(none);
    close_dataset(narrow, &mut err);
    close_dataset(dataset, &mut err);
    assert_eq!(tmsl_store_close(store, err.as_mut_ptr(), err.len()), 0);
}
