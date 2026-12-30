//! Dataset fine-grained locking benchmark harness.
//!
//! Measures the baseline metrics required by
//! `docs/design/dataset-fine-grained-locking.md` §8:
//!
//! 1. single-thread point write and point read baseline;
//! 2. parallel point reads on the same dataset;
//! 3. historical range scan concurrent with tail writes (scan throughput and
//!    write P99);
//! 4. same-tail multi-producer queue push (write throughput and P99), plus a
//!    single-producer queue push run to quantify queue overhead.
//!
//! Run with `cargo bench --bench bench_dataset_locking`.
//! Scale all fixed op counts deterministically (no timing-based adaptation) with
//! `TIMSLITE_BENCH_SCALE=0.25 cargo bench --bench bench_dataset_locking`.
//!
//! Timing definitions:
//! - Per-op latency is wall-clock time around one public API call (`write`,
//!   `read`, `push`, or `query`). P50/P99 are nearest-rank over all fixed
//!   samples for that case.
//! - Single-thread throughput uses elapsed time of the fixed operation loop.
//! - Concurrent cases synchronize start with `std::sync::Barrier`. Each worker's
//!   throughput uses its own elapsed time from barrier release to its last
//!   operation; parallel point-read and multi-producer throughput use wall time
//!   from barrier release until all workers join.
//! - Every case uses fixed op counts, deterministic payload bytes, and no
//!   random workload selection. The fixture segment size is fixed and large
//!   enough that the historical scan range never shares a data segment with the
//!   tail. Data segment counts before/after writes are reported so rollover is
//!   visible rather than assumed.

use std::path::Path;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use timslite::{DataSet, DataSetConfig, Store, StoreConfig};

const DATASET_TYPE: &str = "locking_bench";
const PAYLOAD_LEN: usize = 128;
const DATA_SEGMENT_SIZE: u64 = 1024 * 1024;
const INDEX_SEGMENT_SIZE: u64 = 1024 * 1024;

const PRODUCER_THREADS: usize = 4;
const PRODUCER_OPS_PER_THREAD: usize = 1_536;
const READ_THREADS: usize = 4;
const READ_OPS_PER_THREAD: usize = 250_000;
const READ_STRIDE: usize = 7_919;

const SCAN_RECORDS: usize = 16_000;
const SCAN_ITERS: usize = 64;
const TAIL_WRITE_OPS: usize = 4_096;

fn bench_scale() -> f64 {
    match std::env::var("TIMSLITE_BENCH_SCALE") {
        Ok(raw) => {
            let scale: f64 = raw
                .parse()
                .unwrap_or_else(|_| panic!("TIMSLITE_BENCH_SCALE must be a number, got {raw:?}"));
            assert!(
                scale.is_finite() && scale > 0.0,
                "TIMSLITE_BENCH_SCALE must be finite and > 0, got {scale}"
            );
            scale
        }
        Err(_) => 1.0,
    }
}

fn scaled(base: usize, scale: f64, min: usize) -> usize {
    (((base as f64) * scale) as usize).max(min)
}

fn make_payload(index: usize) -> Vec<u8> {
    let mut state = 0x9E37_79B9_7F4A_7C15u64
        ^ (index as u64)
            .wrapping_add(1)
            .wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let mut payload = vec![0u8; PAYLOAD_LEN];
    for chunk in payload.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let bytes = state.to_le_bytes();
        for (dst, src) in chunk.iter_mut().zip(bytes.iter()) {
            *dst = *src;
        }
    }
    payload
}

fn make_payloads(count: usize) -> Vec<Vec<u8>> {
    (0..count).map(make_payload).collect()
}

fn open_store(dir: &Path) -> Store {
    let config = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .build();
    Store::open(dir, config).expect("open store")
}

fn create_dataset(store: &mut Store, name: &str) -> DataSet {
    let builder = DataSetConfig::builder()
        .data_segment_size(DATA_SEGMENT_SIZE)
        .index_segment_size(INDEX_SEGMENT_SIZE)
        .initial_data_segment_size(DATA_SEGMENT_SIZE)
        .initial_index_segment_size(INDEX_SEGMENT_SIZE)
        .compress_level(6)
        .compress_type(0)
        .index_continuous(0)
        .retention_window(0)
        .enable_journal(false);
    store
        .create_dataset_with_config(name, DATASET_TYPE, Some(builder))
        .expect("create dataset")
}

struct LatencySummary {
    p50_ns: u64,
    p99_ns: u64,
    max_ns: u64,
}

fn nearest_rank(sorted: &[u64], numerator: usize, denominator: usize) -> u64 {
    assert!(!sorted.is_empty());
    let rank = (sorted.len() * numerator).div_ceil(denominator);
    let index = rank.max(1).min(sorted.len()) - 1;
    sorted[index]
}

fn summarize(samples: &mut [u64]) -> LatencySummary {
    samples.sort_unstable();
    LatencySummary {
        p50_ns: nearest_rank(samples, 1, 2),
        p99_ns: nearest_rank(samples, 99, 100),
        max_ns: *samples.last().expect("non-empty latency samples"),
    }
}

fn us(ns: u64) -> f64 {
    ns as f64 / 1000.0
}

fn point_read_ts(op_id: usize, record_count: usize) -> i64 {
    ((op_id.wrapping_mul(READ_STRIDE) % record_count) + 1) as i64
}

/// Cases 1 and 2: single-thread write/point-read baseline and parallel point
/// reads on the same warmed dataset.
fn bench_point_io_and_parallel_reads(scale: f64) {
    let producer_ops_per_thread = scaled(PRODUCER_OPS_PER_THREAD, scale, 64);
    let write_ops = PRODUCER_THREADS * producer_ops_per_thread;
    let read_ops_per_thread = scaled(READ_OPS_PER_THREAD, scale, 256);
    let read_ops = READ_THREADS * read_ops_per_thread;

    let temp_dir = TempDir::new().expect("create temp dir");
    let mut store = open_store(&temp_dir.path().join("point_io"));
    let dataset = create_dataset(&mut store, "point_io");
    let payloads = make_payloads(write_ops + 1);
    // One untimed write creates the segment/mmaps before the measured loop.
    dataset
        .write(1, &payloads[0])
        .expect("baseline warmup write");
    let record_count = write_ops + 1;

    let mut write_latencies = Vec::with_capacity(write_ops);
    let start = Instant::now();
    for index in 0..write_ops {
        let op_start = Instant::now();
        dataset
            .write((index + 2) as i64, &payloads[index + 1])
            .expect("baseline write");
        write_latencies.push(op_start.elapsed().as_nanos() as u64);
    }
    let write_elapsed = start.elapsed();
    let write_stats = summarize(&mut write_latencies);
    let write_ops_per_sec = write_ops as f64 / write_elapsed.as_secs_f64();
    println!(
        "[bench] case=single_thread_write params=dataset=point_io threads=1 ops={write_ops} records={record_count} warmup_writes=1 payload_bytes={PAYLOAD_LEN} data_segment_size={DATA_SEGMENT_SIZE} index_segment_size={INDEX_SEGMENT_SIZE} index_continuous=0 elapsed={:.6}s ops_per_sec={:.2} p50_us={:.1} p99_us={:.1} max_us={:.1}",
        write_elapsed.as_secs_f64(),
        write_ops_per_sec,
        us(write_stats.p50_ns),
        us(write_stats.p99_ns),
        us(write_stats.max_ns),
    );

    // Warm every block once so timed point reads measure lock/cache-hit cost
    // rather than one-time decompression.
    for ts in 1..=record_count as i64 {
        let (read_ts, data) = dataset
            .read(ts)
            .expect("warm point read")
            .expect("warmed record exists");
        assert_eq!(read_ts, ts);
        assert_eq!(data.len(), PAYLOAD_LEN);
    }

    let mut read_latencies = Vec::with_capacity(read_ops);
    let start = Instant::now();
    for op_id in 0..read_ops {
        let ts = point_read_ts(op_id, record_count);
        let op_start = Instant::now();
        let (read_ts, data) = dataset
            .read(ts)
            .expect("baseline point read")
            .expect("baseline record exists");
        read_latencies.push(op_start.elapsed().as_nanos() as u64);
        assert_eq!(read_ts, ts);
        assert_eq!(data.len(), PAYLOAD_LEN);
    }
    let read_elapsed = start.elapsed();
    let read_stats = summarize(&mut read_latencies);
    let read_ops_per_sec = read_ops as f64 / read_elapsed.as_secs_f64();
    println!(
        "[bench] case=single_thread_point_read params=dataset=point_io threads=1 ops={read_ops} records={record_count} pattern=stride:{READ_STRIDE} cache_warm=true elapsed={:.6}s ops_per_sec={:.2} p50_us={:.1} p99_us={:.1} max_us={:.1}",
        read_elapsed.as_secs_f64(),
        read_ops_per_sec,
        us(read_stats.p50_ns),
        us(read_stats.p99_ns),
        us(read_stats.max_ns),
    );

    let barrier = Barrier::new(READ_THREADS + 1);
    let dataset_ref = &dataset;
    let (wall_elapsed, thread_elapsed) = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(READ_THREADS);
        for thread_index in 0..READ_THREADS {
            let barrier_ref = &barrier;
            let base_op = thread_index * read_ops_per_thread;
            handles.push(scope.spawn(move || {
                barrier_ref.wait();
                let start = Instant::now();
                for offset in 0..read_ops_per_thread {
                    let ts = point_read_ts(base_op + offset, record_count);
                    let (read_ts, data) = dataset_ref
                        .read(ts)
                        .expect("parallel point read")
                        .expect("parallel record exists");
                    assert_eq!(read_ts, ts);
                    assert_eq!(data.len(), PAYLOAD_LEN);
                }
                start.elapsed()
            }));
        }
        let start = Instant::now();
        barrier.wait();
        let elapsed: Vec<Duration> = handles
            .into_iter()
            .map(|handle| handle.join().expect("parallel reader panicked"))
            .collect();
        let wall_elapsed = start.elapsed();
        (wall_elapsed, elapsed)
    });
    let parallel_ops_per_sec = read_ops as f64 / wall_elapsed.as_secs_f64();
    let min_thread = thread_elapsed.iter().min().copied().unwrap_or_default();
    let max_thread = thread_elapsed.iter().max().copied().unwrap_or_default();
    println!(
        "[bench] case=parallel_point_read params=dataset=point_io threads={READ_THREADS} ops_per_thread={read_ops_per_thread} ops={read_ops} records={record_count} pattern=stride:{READ_STRIDE} cache_warm=true start=barrier wall_elapsed={:.6}s ops_per_sec={:.2} thread_elapsed_min={:.6}s thread_elapsed_max={:.6}s",
        wall_elapsed.as_secs_f64(),
        parallel_ops_per_sec,
        min_thread.as_secs_f64(),
        max_thread.as_secs_f64(),
    );
}

/// Case 3: historical range scan concurrent with tail writes.
fn bench_historical_scan_with_tail_writes(scale: f64) {
    let scan_records = scaled(SCAN_RECORDS, scale, 4_000);
    let history_records = scan_records * 2;
    let scan_iters = scaled(SCAN_ITERS, scale, 1);
    let tail_write_ops = scaled(TAIL_WRITE_OPS, scale, 64);

    let temp_dir = TempDir::new().expect("create temp dir");
    let mut store = open_store(&temp_dir.path().join("scan_tail"));
    let dataset = create_dataset(&mut store, "scan_tail");

    for index in 0..history_records {
        let payload = make_payload(index);
        dataset
            .write((index + 1) as i64, &payload)
            .expect("history fixture write");
    }
    // Advance until a fresh tail segment exists so the fixed tail write count
    // cannot immediately roll over regardless of where the history fixture
    // stopped inside its last segment.
    let mut history_written = history_records;
    let mut segments_before = dataset
        .inspect()
        .expect("inspect history fixture")
        .state
        .data_segments;
    let segments_at_history_base = segments_before;
    while segments_before == segments_at_history_base {
        let payload = make_payload(history_written);
        dataset
            .write((history_written + 1) as i64, &payload)
            .expect("advance to fresh tail segment");
        history_written += 1;
        segments_before = dataset
            .inspect()
            .expect("inspect fresh tail segment")
            .state
            .data_segments;
    }
    assert!(
        segments_before >= 3,
        "history fixture must span at least 3 data segments so scan and tail differ, got {segments_before}"
    );
    let tail_payloads = make_payloads(tail_write_ops);
    let tail_start_ts = history_written as i64 + 1;
    let scan_start_ts = 1i64;
    let scan_end_ts = scan_records as i64;

    let barrier = Barrier::new(3);
    let dataset_ref = &dataset;
    let tail_payloads_ref = &tail_payloads;
    let (scan_elapsed, scanned_records, write_elapsed, mut write_latencies) =
        thread::scope(|scope| {
            let scanner_dataset = dataset_ref;
            let scanner_barrier = &barrier;
            let scan_handle = scope.spawn(move || {
                scanner_barrier.wait();
                let start = Instant::now();
                let mut scanned = 0usize;
                for _ in 0..scan_iters {
                    let rows = scanner_dataset
                        .query(scan_start_ts, scan_end_ts)
                        .expect("historical scan query");
                    assert_eq!(rows.len(), scan_records);
                    assert_eq!(rows[0].0, scan_start_ts);
                    assert_eq!(rows[rows.len() - 1].0, scan_end_ts);
                    assert_eq!(rows[0].1.len(), PAYLOAD_LEN);
                    scanned += rows.len();
                }
                (start.elapsed(), scanned)
            });
            let writer_dataset = dataset_ref;
            let writer_barrier = &barrier;
            let write_handle = scope.spawn(move || {
                writer_barrier.wait();
                let start = Instant::now();
                let mut latencies = Vec::with_capacity(tail_write_ops);
                for (index, payload) in tail_payloads_ref.iter().enumerate() {
                    let op_start = Instant::now();
                    writer_dataset
                        .write(tail_start_ts + index as i64, payload)
                        .expect("tail write");
                    latencies.push(op_start.elapsed().as_nanos() as u64);
                }
                (start.elapsed(), latencies)
            });
            barrier.wait();
            let (scan_elapsed, scanned) = scan_handle.join().expect("scanner panicked");
            let (write_elapsed, latencies) = write_handle.join().expect("writer panicked");
            (scan_elapsed, scanned, write_elapsed, latencies)
        });

    let expected_scanned = scan_iters * scan_records;
    assert_eq!(scanned_records, expected_scanned);
    let segments_after = dataset
        .inspect()
        .expect("inspect after tail writes")
        .state
        .data_segments;
    let rollover = segments_after > segments_before;
    assert_eq!(
        dataset.latest_written_timestamp(),
        Some(tail_start_ts + tail_write_ops as i64 - 1)
    );

    let write_stats = summarize(&mut write_latencies);
    let scan_secs = scan_elapsed.as_secs_f64();
    let scan_records_per_sec = scanned_records as f64 / scan_secs;
    let scan_mib_per_sec = (scanned_records * PAYLOAD_LEN) as f64 / (1024.0 * 1024.0) / scan_secs;
    let write_ops_per_sec = tail_write_ops as f64 / write_elapsed.as_secs_f64();
    println!(
        "[bench] case=historical_scan_with_tail_write params=dataset=scan_tail history_base_records={history_records} history_records={history_written} scan_range={scan_start_ts}..={scan_end_ts} scan_records_per_iter={scan_records} scan_iters={scan_iters} tail_writes={tail_write_ops} payload_bytes={PAYLOAD_LEN} data_segment_size={DATA_SEGMENT_SIZE} index_segment_size={INDEX_SEGMENT_SIZE} index_continuous=0 history_data_segments={segments_before} tail_data_segments_after={segments_after} rollover={rollover} start=barrier scan_elapsed={:.6}s scan_records_per_sec={:.2} scan_mib_per_sec={:.2} write_elapsed={:.6}s write_ops_per_sec={:.2} write_p50_us={:.1} write_p99_us={:.1} write_max_us={:.1}",
        scan_elapsed.as_secs_f64(),
        scan_records_per_sec,
        scan_mib_per_sec,
        write_elapsed.as_secs_f64(),
        write_ops_per_sec,
        us(write_stats.p50_ns),
        us(write_stats.p99_ns),
        us(write_stats.max_ns),
    );
}

/// Case 4: same-tail multi-producer queue push, plus single-producer queue push
/// to quantify queue overhead against the direct single-thread write baseline.
fn bench_same_tail_queue_producers(scale: f64) {
    let ops_per_thread = scaled(PRODUCER_OPS_PER_THREAD, scale, 64);
    let total_ops = PRODUCER_THREADS * ops_per_thread;
    let payloads = make_payloads(total_ops + 1);

    // Local direct-write reference run immediately before the queue single
    // producer run, with identical ops and a fresh dataset, so queue overhead
    // is not distorted by drift from the point-IO cases.
    let reference_temp_dir = TempDir::new().expect("create temp dir");
    let mut reference_store = open_store(&reference_temp_dir.path().join("queue_overhead_write"));
    let reference_dataset = create_dataset(&mut reference_store, "queue_overhead_write");
    reference_dataset
        .write(1, &payloads[0])
        .expect("overhead reference warmup write");
    let reference_start = Instant::now();
    for index in 0..total_ops {
        reference_dataset
            .write((index + 2) as i64, &payloads[index + 1])
            .expect("overhead reference write");
    }
    let reference_elapsed = reference_start.elapsed();
    let reference_ops_per_sec = total_ops as f64 / reference_elapsed.as_secs_f64();
    let reference_ns_per_op = reference_elapsed.as_nanos() as f64 / total_ops as f64;

    // Single-producer queue push baseline on a fresh dataset.
    let single_temp_dir = TempDir::new().expect("create temp dir");
    let mut single_store = open_store(&single_temp_dir.path().join("queue_single"));
    let single_dataset = create_dataset(&mut single_store, "queue_single");
    let single_queue = single_dataset.open_queue().expect("open single queue");
    let single_payloads = &payloads;
    // One untimed push creates the segment/mmaps before the measured loop.
    single_queue
        .push(&single_payloads[0])
        .expect("single queue warmup push");
    let mut single_latencies = Vec::with_capacity(total_ops);
    let single_start = Instant::now();
    for index in 0..total_ops {
        let op_start = Instant::now();
        let timestamp = single_queue
            .push(&single_payloads[index + 1])
            .expect("single queue push");
        single_latencies.push(op_start.elapsed().as_nanos() as u64);
        assert_eq!(timestamp, (index + 2) as i64);
    }
    let single_elapsed = single_start.elapsed();
    let single_segments = single_dataset
        .inspect()
        .expect("inspect single queue dataset")
        .state
        .data_segments;
    let single_rollover = single_segments > 1;
    assert!(
        !single_rollover,
        "single queue baseline must stay in one data segment, got {single_segments}"
    );
    let single_stats = summarize(&mut single_latencies);
    let single_ops_per_sec = total_ops as f64 / single_elapsed.as_secs_f64();
    let single_ns_per_op = single_elapsed.as_nanos() as f64 / total_ops as f64;
    println!(
        "[bench] case=queue_push_single params=dataset=queue_single threads=1 ops={total_ops} warmup_pushes=1 payload_bytes={PAYLOAD_LEN} data_segment_size={DATA_SEGMENT_SIZE} index_segment_size={INDEX_SEGMENT_SIZE} index_continuous=0 data_segments_after={single_segments} rollover={single_rollover} elapsed={:.6}s ops_per_sec={:.2} p50_us={:.1} p99_us={:.1} max_us={:.1}",
        single_elapsed.as_secs_f64(),
        single_ops_per_sec,
        us(single_stats.p50_ns),
        us(single_stats.p99_ns),
        us(single_stats.max_ns),
    );
    let queue_overhead = single_ns_per_op / reference_ns_per_op;
    println!(
        "[bench] derived=queue_push_overhead params=vs=fresh_single_thread_write ops={total_ops} queue_ops_per_sec={:.2} reference_write_ops_per_sec={:.2} queue_ns_per_op={:.1} reference_write_ns_per_op={:.1} factor={:.2}x",
        single_ops_per_sec,
        reference_ops_per_sec,
        single_ns_per_op,
        reference_ns_per_op,
        queue_overhead,
    );

    // Multi-producer queue push on one fresh dataset/tail.
    let multi_temp_dir = TempDir::new().expect("create temp dir");
    let mut multi_store = open_store(&multi_temp_dir.path().join("queue_multi"));
    let multi_dataset = create_dataset(&mut multi_store, "queue_multi");
    let multi_queue = multi_dataset.open_queue().expect("open multi queue");
    let multi_payloads = &payloads;
    // One untimed push creates the segment/mmaps before concurrent producers.
    multi_queue
        .push(&multi_payloads[0])
        .expect("multi queue warmup push");
    let barrier = Barrier::new(PRODUCER_THREADS + 1);
    let queue_ref = &multi_queue;
    let payloads_ref = &multi_payloads;
    let (wall_elapsed, results) = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(PRODUCER_THREADS);
        for thread_index in 0..PRODUCER_THREADS {
            let barrier_ref = &barrier;
            let first_op = thread_index * ops_per_thread;
            handles.push(scope.spawn(move || {
                barrier_ref.wait();
                let mut latencies = Vec::with_capacity(ops_per_thread);
                let mut timestamps = Vec::with_capacity(ops_per_thread);
                for offset in 0..ops_per_thread {
                    let payload = &payloads_ref[first_op + offset + 1];
                    let op_start = Instant::now();
                    let timestamp = queue_ref.push(payload).expect("multi queue push");
                    latencies.push(op_start.elapsed().as_nanos() as u64);
                    timestamps.push(timestamp);
                }
                (latencies, timestamps)
            }));
        }
        let start = Instant::now();
        barrier.wait();
        let results: Vec<(Vec<u64>, Vec<i64>)> = handles
            .into_iter()
            .map(|handle| handle.join().expect("queue producer panicked"))
            .collect();
        let wall_elapsed = start.elapsed();
        (wall_elapsed, results)
    });
    let mut multi_latencies = Vec::with_capacity(total_ops);
    let mut timestamps = Vec::with_capacity(total_ops);
    for (latencies, thread_timestamps) in results {
        multi_latencies.extend(latencies);
        timestamps.extend(thread_timestamps);
    }
    timestamps.sort_unstable();
    let expected_timestamps: Vec<i64> = (2..=total_ops as i64 + 1).collect();
    assert_eq!(
        timestamps, expected_timestamps,
        "multi-producer queue push timestamps must be contiguous and unique"
    );
    let multi_segments = multi_dataset
        .inspect()
        .expect("inspect multi queue dataset")
        .state
        .data_segments;
    let multi_rollover = multi_segments > 1;
    assert!(
        !multi_rollover,
        "multi-producer queue benchmark must stay in one data segment, got {multi_segments}"
    );
    let multi_stats = summarize(&mut multi_latencies);
    let multi_ops_per_sec = total_ops as f64 / wall_elapsed.as_secs_f64();
    println!(
        "[bench] case=queue_push_multi_producer params=dataset=queue_multi threads={PRODUCER_THREADS} ops_per_thread={ops_per_thread} ops={total_ops} warmup_pushes=1 payload_bytes={PAYLOAD_LEN} data_segment_size={DATA_SEGMENT_SIZE} index_segment_size={INDEX_SEGMENT_SIZE} index_continuous=0 data_segments_after={multi_segments} rollover={multi_rollover} start=barrier wall_elapsed={:.6}s ops_per_sec={:.2} p50_us={:.1} p99_us={:.1} max_us={:.1}",
        wall_elapsed.as_secs_f64(),
        multi_ops_per_sec,
        us(multi_stats.p50_ns),
        us(multi_stats.p99_ns),
        us(multi_stats.max_ns),
    );
    println!(
        "[bench] derived=queue_multi_scaling params=single_queue_ops_per_sec={:.2} multi_queue_ops_per_sec={:.2} throughput_factor={:.2}x",
        single_ops_per_sec,
        multi_ops_per_sec,
        multi_ops_per_sec / single_ops_per_sec,
    );
}

const WARMUP_RECORDS: usize = 4_096;
const WARMUP_READ_OPS: usize = 500_000;

fn warmup() {
    let temp_dir = TempDir::new().expect("create warmup temp dir");
    let mut store = open_store(&temp_dir.path().join("warmup"));
    let dataset = create_dataset(&mut store, "warmup");
    let payloads = make_payloads(WARMUP_RECORDS + 1);
    for (index, payload) in payloads.iter().take(WARMUP_RECORDS).enumerate() {
        dataset
            .write((index + 1) as i64, payload)
            .expect("warmup write");
    }
    for timestamp in 1..=WARMUP_RECORDS as i64 {
        dataset
            .read(timestamp)
            .expect("warmup read")
            .expect("warmup record exists");
    }
    for op_id in 0..WARMUP_READ_OPS {
        let ts = point_read_ts(op_id, WARMUP_RECORDS);
        let (read_ts, data) = dataset
            .read(ts)
            .expect("warmup point read")
            .expect("warmup record exists");
        assert_eq!(read_ts, ts);
        assert_eq!(data.len(), PAYLOAD_LEN);
    }
    for _ in 0..8 {
        let rows = dataset
            .query(1, WARMUP_RECORDS as i64)
            .expect("warmup query");
        assert_eq!(rows.len(), WARMUP_RECORDS);
    }
    let queue = dataset.open_queue().expect("warmup queue open");
    let timestamp = queue
        .push(&payloads[WARMUP_RECORDS])
        .expect("warmup queue push");
    assert_eq!(timestamp, WARMUP_RECORDS as i64 + 1);
}

fn main() {
    let scale = bench_scale();
    warmup();
    println!(
        "[bench] warmup=completed records={WARMUP_RECORDS} point_reads={WARMUP_READ_OPS} query_records={WARMUP_RECORDS} queries=8 queue_pushes=1"
    );
    println!(
        "[bench] suite=bench_dataset_locking scale={scale} payload_bytes={PAYLOAD_LEN} data_segment_size={DATA_SEGMENT_SIZE} index_segment_size={INDEX_SEGMENT_SIZE} index_continuous=0 compress_level=6 journal=false background_thread=false retention_window=0 start_sync=barrier latency=per_op_wall_ns p99=nearest_rank throughput=single:fixed_loop_elapsed,concurrent_wall:barrier_release_to_join,scan_and_write:own_worker_elapsed repeat=1 payload=deterministic_xorshift stride={READ_STRIDE}"
    );

    bench_point_io_and_parallel_reads(scale);
    bench_historical_scan_with_tail_writes(scale);
    bench_same_tail_queue_producers(scale);

    println!("[bench] suite=bench_dataset_locking completed");
}
