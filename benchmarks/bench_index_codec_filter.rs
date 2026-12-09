//! Standalone benchmark separating 16-byte custom index data, codec work, and
//! index-filter predicate complexity.
//!
//! Run the default workload with `cargo bench --bench bench_index_codec_filter`.
//! Scale it down with `TIMSLITE_BENCH_SCALE=0.01 cargo bench --bench
//! bench_index_codec_filter`.
//!
//! Two datasets share the same deterministic timestamps and payloads at index
//! widths 0 and 16. The 16-byte dataset uses the `>bBhfQ` layout; the `>HiHd`
//! layout is exercised only through the pure codec benchmarks. Both datasets are
//! written with plain (width 0) or encoded (width 16) records, and every filtered
//! query is validated against the independently computed `ts % 16 == 0` hit set
//! before it is timed. Setup, validation and warmup are excluded from the timed
//! batches. This is a warm in-process microbenchmark; it says nothing about cold
//! disk or concurrent throughput.

use std::hint::black_box;
use std::path::Path;
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tempfile::TempDir;
use timslite::{
    CompiledIndexFilter, CompiledIndexStruct, DataSet, DataSetConfigBuilder, IndexFilter,
    IndexFilterValue, IndexStructValue, Store, StoreConfig,
};

const DATASET_TYPE: &str = "bench_index_codec_filter";
const LAYOUT_B_BHFQ: &str = ">bBhfQ";
const LAYOUT_HIHD: &str = ">HiHd";
const INDEX_WIDTH: u32 = 16;
const PAYLOAD_LEN: usize = 24;
const HIT_MODULUS: i64 = 16;

/// `Q8` membership constants, deliberately above `i64::MAX` so the filter must
/// keep unsigned 64-bit precision instead of rounding through a signed value.
const Q1: u64 = (i64::MAX as u64) + 1;
const Q2: u64 = Q1 + 1;
/// A `u64` value that is *not* a member of `{Q1, Q2}`.
const Q3: u64 = Q2 + 1;

const QUERY_RECORDS_BASE: usize = 16_384;
const MIN_QUERY_RECORDS: usize = 64;
const WRITE_RECORDS_BASE: usize = 32_768;
const MIN_WRITE_RECORDS: usize = 128;
const CODEC_OPS_BASE: usize = 100_000;
const MIN_CODEC_OPS: usize = 2_000;
const POINT_READ_OPS_BASE: usize = 20_000;
const MIN_POINT_READ_OPS: usize = 512;
const REPS_BASE: usize = 5;
const MIN_REPS: usize = 3;

// ── Scale / environment ─────────────────────────────────────────────────────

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

fn reps(scale: f64) -> usize {
    scaled(REPS_BASE, scale, MIN_REPS)
}

// ── Store / dataset helpers ─────────────────────────────────────────────────

fn open_store(dir: &Path) -> Store {
    let config = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .build();
    Store::open(dir, config).expect("open store")
}

fn create_dataset(store: &mut Store, name: &str, index_data_size: u32) -> DataSet {
    let config = DataSetConfigBuilder::from_store(store.config())
        .index_continuous(0)
        .index_data_size(index_data_size)
        .data_segment_size(64 * 1024 * 1024)
        .index_segment_size(16 * 1024 * 1024)
        .initial_data_segment_size(1024 * 1024)
        .initial_index_segment_size(256 * 1024)
        .compress_level(6)
        .compress_type(0)
        .enable_journal(false);
    store
        .create_dataset_with_config(name, DATASET_TYPE, Some(config))
        .expect("create dataset")
}

fn payload_for(ts: i64) -> Vec<u8> {
    let mut payload = vec![0u8; PAYLOAD_LEN];
    payload[..8].copy_from_slice(&ts.to_le_bytes());
    let mut state = (ts as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for byte in &mut payload[8..] {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state as u8;
    }
    payload
}

// ── Deterministic fixture ───────────────────────────────────────────────────

#[derive(Clone, Copy)]
struct Fields {
    b0: i8,
    b1: u8,
    h2: i16,
    f4: f32,
    q8: u64,
}

/// Map a non-negative timestamp to its deterministic index bytes.
///
/// * `B1 = ts % 16`, `h2 = (ts / 4) % 4`. A hit is `B1 == 0`; `h2 == 0` alone
///   also admits the three non-hits with `B1 in 1..=3`, which the fixture makes
///   fail the matching `$or` branch.
/// * `b0`'s sign comes from the parity of `ts / 16`, so successive hits
///   alternate the two complex `$or` branches. The `h2 == 0` non-hits inherit
///   that sign, so they fail on the branch that would otherwise accept them:
///   left-sign candidates fail `f4`, right-sign candidates fail `Q8`.
/// * Non-hits with `B1 in 4..=15` have `h2 != 0`, but some still satisfy the
///   `$or` branch, so the `h2` guard is an observable rejection rather than a
///   redundant condition. `f4` and `Q8` also vary there so non-hits fail at
///   different nodes.
fn fields_for(ts: i64) -> Fields {
    let t = ts as u64;
    let b1 = (t % 16) as u8;
    let h2 = ((t / 4) % 4) as i16;
    let positive_branch = (t / 16) % 2 == 1;
    let b0 = if positive_branch { 1 } else { -1 };
    let hit = b1 == 0;
    let h2_zero_non_hit = b1 <= 3;

    let f4 = if positive_branch {
        // Right-sign candidates do not read f4; keep it deterministic and low.
        1.0
    } else if hit || b1 > 3 {
        // Left-sign hit needs f4 >= 1.5. Other left-sign non-hits vary so some
        // pass the left branch and are then rejected by the h2 guard.
        if t.is_multiple_of(2) {
            2.0
        } else {
            1.0
        }
    } else {
        // Left-sign h2==0 non-hit: fail the left branch at the f4 check.
        1.0
    };

    let q8 = if hit {
        // Even blocks are accepted by branch 1 (which does not read Q8); odd
        // blocks are accepted by branch 2 and must carry Q1 or Q2.
        if positive_branch {
            if (t / 16) % 4 == 1 {
                Q1
            } else {
                Q2
            }
        } else {
            Q3
        }
    } else if h2_zero_non_hit {
        // Right-sign h2==0 non-hit: fail the right branch at membership.
        // Left-sign candidates already fail at f4 and never read Q8.
        Q3
    } else {
        // Other non-hits vary membership; some pass the right branch and are
        // rejected by the h2 guard.
        match t % 3 {
            0 => Q1,
            1 => Q2,
            _ => Q3,
        }
    };

    Fields { b0, b1, h2, f4, q8 }
}

fn values_b_bhfq(ts: i64) -> [IndexStructValue; 5] {
    let fields = fields_for(ts);
    [
        IndexStructValue::I8(fields.b0),
        IndexStructValue::U8(fields.b1),
        IndexStructValue::I16(fields.h2),
        IndexStructValue::F32(fields.f4),
        IndexStructValue::U64(fields.q8),
    ]
}

fn values_hi_hd(ts: i64) -> [IndexStructValue; 4] {
    let t = ts as u64;
    [
        IndexStructValue::U16((t % 65_536) as u16),
        IndexStructValue::I32(((t * 3) % 1_000_000) as i32),
        IndexStructValue::U16(((t / 16) % 65_536) as u16),
        IndexStructValue::F64((t as f64) * 0.5),
    ]
}

fn encode_b_bhfq(compiled: &CompiledIndexStruct, ts: i64) -> Vec<u8> {
    compiled
        .encode(&values_b_bhfq(ts))
        .expect("encode bBhfQ index")
}

fn build_dataset(dataset: &DataSet, records: usize, compiled: Option<&CompiledIndexStruct>) {
    for i in 0..records {
        let ts = i as i64;
        let payload = payload_for(ts);
        match compiled {
            Some(compiled) => {
                let index = encode_b_bhfq(compiled, ts);
                dataset
                    .write_with_index_data(ts, &payload, &index)
                    .expect("indexed fixture write");
            }
            None => dataset.write(ts, &payload).expect("plain fixture write"),
        }
    }
}

fn validate_fixture(dataset: &DataSet, records: usize, compiled: Option<&CompiledIndexStruct>) {
    for &ts in &[0i64, 1, 15, 16, 17] {
        assert!(ts < records as i64, "fixture validation ts out of range");
        let (read_ts, data) = dataset.read(ts).unwrap().expect("fixture record exists");
        assert_eq!(read_ts, ts);
        assert_eq!(data, payload_for(ts));
        if let Some(compiled) = compiled {
            let (read_ts, data, index) = dataset
                .read_with_index_data(ts)
                .unwrap()
                .expect("indexed fixture record exists");
            assert_eq!(read_ts, ts);
            assert_eq!(data, payload_for(ts));
            assert_eq!(index.len(), INDEX_WIDTH as usize);
            assert_eq!(compiled.decode(&index).unwrap(), values_b_bhfq(ts).to_vec());
        }
    }
    assert_eq!(
        dataset.latest_written_timestamp(),
        Some(records as i64 - 1),
        "fixture latest timestamp mismatch"
    );
}

/// Reproduce the fixture arithmetic independently of the encoded bytes so a
/// fixture/expectation mismatch cannot validate itself.
fn expected_hits(records: usize) -> (Vec<i64>, Vec<i64>, Vec<i64>) {
    let mut all = Vec::new();
    let mut hits = Vec::new();
    let mut branch1 = Vec::new();
    let mut branch2 = Vec::new();
    for i in 0..records {
        let ts = i as i64;
        all.push(ts);
        if ts % HIT_MODULUS == 0 {
            hits.push(ts);
            if (ts / HIT_MODULUS) % 2 == 0 {
                branch1.push(ts);
            } else {
                branch2.push(ts);
            }
        }
    }
    (all, branch1, branch2)
}

// ── Filter documents ────────────────────────────────────────────────────────

fn obj(entries: Vec<(&str, IndexFilterValue)>) -> IndexFilterValue {
    IndexFilterValue::Object(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

fn arr(values: Vec<IndexFilterValue>) -> IndexFilterValue {
    IndexFilterValue::Array(values)
}

fn i(value: i64) -> IndexFilterValue {
    IndexFilterValue::I64(value)
}

fn u(value: u64) -> IndexFilterValue {
    IndexFilterValue::U64(value)
}

fn f(value: f64) -> IndexFilterValue {
    IndexFilterValue::F64(value)
}

/// A single field-operator object such as `{"$lte": 0}`.
fn cmp(operator: &str, value: IndexFilterValue) -> IndexFilterValue {
    IndexFilterValue::Object(vec![(operator.to_string(), value)])
}

fn timestamp_hit_filter() -> IndexFilter {
    vec![("T16".to_string(), i(0))]
}

fn simple_filter() -> IndexFilter {
    // Bare value is `$eq`, so this is a simple `B1 == 0` test.
    vec![("B1".to_string(), i(0))]
}

fn branch1_obj() -> IndexFilterValue {
    obj(vec![("b0", cmp("$lt", i(0))), ("f4", cmp("$gte", f(1.5)))])
}

fn branch2_obj() -> IndexFilterValue {
    obj(vec![
        ("b0", cmp("$gte", i(0))),
        ("Q8", cmp("$in", arr(vec![u(Q1), u(Q2)]))),
    ])
}

/// A branch predicate under the same `h2 == 0` guard the complex filter uses,
/// so each `$or` branch can be validated independently.
fn with_h2_guard(branch: IndexFilterValue) -> IndexFilter {
    vec![(
        "$and".to_string(),
        arr(vec![branch, obj(vec![("h2", cmp("$eq", i(0)))])]),
    )]
}

fn complex_filter() -> IndexFilter {
    // No B1 equality guard here: the fixture makes every `h2 == 0` non-hit
    // (B1 in 1..=3) fail the matching `$or` branch, so `h2` is the only
    // structural index guard beyond the branch predicates themselves.
    vec![(
        "$and".to_string(),
        arr(vec![
            obj(vec![("$or", arr(vec![branch1_obj(), branch2_obj()]))]),
            obj(vec![("h2", cmp("$eq", i(0)))]),
        ]),
    )]
}

fn mixed_simple_filter() -> IndexFilter {
    // Ordered `$and` with the timestamp predicate first.
    vec![(
        "$and".to_string(),
        arr(vec![
            obj(vec![("T4", i(0))]),
            obj(vec![("h2", cmp("$eq", i(0)))]),
        ]),
    )]
}

fn mixed_complex_filter() -> IndexFilter {
    // Explicit ordered `$and`: the timestamp predicate is first so the index
    // branches only see timestamp candidates.
    vec![(
        "$and".to_string(),
        arr(vec![
            obj(vec![("T4", i(0))]),
            obj(vec![("$or", arr(vec![branch1_obj(), branch2_obj()]))]),
            obj(vec![("h2", cmp("$eq", i(0)))]),
        ]),
    )]
}

// ── Query validation / measurement ──────────────────────────────────────────

struct Expected {
    hit_ts: Vec<i64>,
    bitmap: Vec<u8>,
}

impl Expected {
    fn new(hit_ts: Vec<i64>, records: usize) -> Self {
        let mut bitmap = vec![0u8; records.div_ceil(8)];
        for &ts in &hit_ts {
            let index = ts as usize;
            bitmap[index / 8] |= 1 << (index % 8);
        }
        Self { hit_ts, bitmap }
    }
}

fn query_bitmap(
    dataset: &DataSet,
    filter: Option<&CompiledIndexFilter>,
    start_ts: i64,
    end_ts: i64,
) -> Vec<u8> {
    match filter {
        Some(filter) => dataset
            .query_exist_with_index_filter(start_ts, end_ts, filter)
            .expect("filtered query_exist"),
        None => dataset.query_exist(start_ts, end_ts).expect("query_exist"),
    }
}

fn query_body(
    dataset: &DataSet,
    filter: Option<&CompiledIndexFilter>,
    start_ts: i64,
    end_ts: i64,
) -> Vec<(i64, Vec<u8>)> {
    match filter {
        Some(filter) => dataset
            .query_with_index_filter(start_ts, end_ts, filter)
            .expect("filtered query"),
        None => dataset.query(start_ts, end_ts).expect("query"),
    }
}

fn validate_query_result(label: &str, rows: &[(i64, Vec<u8>)], expected: &Expected) {
    assert_eq!(
        rows.len(),
        expected.hit_ts.len(),
        "{label}: hit count mismatch"
    );
    for (index, (ts, data)) in rows.iter().enumerate() {
        assert_eq!(*ts, expected.hit_ts[index], "{label}: timestamp mismatch");
        assert_eq!(
            data.as_slice(),
            payload_for(*ts).as_slice(),
            "{label}: payload mismatch"
        );
    }
}

fn validate_filter(
    dataset: &DataSet,
    filter: &IndexFilter,
    expected_ts: &[i64],
    records: usize,
    label: &str,
) {
    let compiled = dataset
        .compile_index_filter(filter)
        .expect("compile filter");
    let end_ts = records as i64 - 1;
    let rows = query_body(dataset, Some(&compiled), 0, end_ts);
    let expected = Expected::new(expected_ts.to_vec(), records);
    validate_query_result(label, &rows, &expected);
    assert_eq!(
        query_bitmap(dataset, Some(&compiled), 0, end_ts),
        expected.bitmap,
        "{label}: bitmap mismatch"
    );
}

fn emit_query_report(
    label: &str,
    projection: &str,
    reps: usize,
    median_query_ns: f64,
    candidates: usize,
    hits: usize,
) {
    let median_candidate_ns = median_query_ns / candidates as f64;
    println!(
        "[bench] suite=bench_index_codec_filter case={label} projection={projection} reps={reps} median_ns_per_query={median_query_ns:.1} median_ns_per_candidate={median_candidate_ns:.4} range_candidates={candidates} hits={hits}"
    );
}

fn measure_query(
    label: &str,
    dataset: &DataSet,
    filter: Option<&CompiledIndexFilter>,
    expected: &Expected,
    records: usize,
    reps: usize,
) {
    let start_ts = 0i64;
    let end_ts = records as i64 - 1;

    // Validate outside the timed region.
    let bitmap = query_bitmap(dataset, filter, start_ts, end_ts);
    assert_eq!(bitmap, expected.bitmap, "{label}: bitmap mismatch");
    let rows = query_body(dataset, filter, start_ts, end_ts);
    validate_query_result(label, &rows, expected);
    drop(rows);

    // Warm the index path and block cache.
    black_box(query_bitmap(dataset, filter, start_ts, end_ts));
    black_box(query_body(dataset, filter, start_ts, end_ts));

    // Interleave repeated bitmap/body batches and report the median per batch.
    let mut bitmap_durations = Vec::with_capacity(reps);
    let mut body_durations = Vec::with_capacity(reps);
    for _ in 0..reps {
        let started = Instant::now();
        let bitmap = query_bitmap(dataset, filter, start_ts, end_ts);
        bitmap_durations.push(started.elapsed());
        black_box(&bitmap);

        let started = Instant::now();
        let rows = query_body(dataset, filter, start_ts, end_ts);
        body_durations.push(started.elapsed());
        black_box(&rows);
    }

    let candidates = records;
    let hits = expected.hit_ts.len();
    emit_query_report(
        label,
        "bitmap",
        reps,
        median_ns(&bitmap_durations),
        candidates,
        hits,
    );
    emit_query_report(
        label,
        "body",
        reps,
        median_ns(&body_durations),
        candidates,
        hits,
    );
}

// ── Pure codec ──────────────────────────────────────────────────────────────

fn measure_op(label: &str, ops: usize, reps: usize, mut op: impl FnMut(usize)) {
    let warm = ops.min(1_024);
    for index in 0..warm {
        op(index);
    }

    let mut durations = Vec::with_capacity(reps);
    for _ in 0..reps {
        let started = Instant::now();
        for index in 0..ops {
            op(index);
        }
        durations.push(started.elapsed());
    }
    let per_op = median_ns(&durations) / ops as f64;
    println!(
        "[bench] suite=bench_index_codec_filter case={label} ops={ops} reps={reps} median_ns_per_op={per_op:.2}"
    );
}

fn bench_codec(dataset: &DataSet, scale: f64) {
    let ops = scaled(CODEC_OPS_BASE, scale, MIN_CODEC_OPS);
    let reps = reps(scale);

    let b_bhfq = dataset
        .compile_index_struct(LAYOUT_B_BHFQ)
        .expect("compile bBhfQ");
    let hi_hd = dataset
        .compile_index_struct(LAYOUT_HIHD)
        .expect("compile HiHd");

    let sets_b: Vec<[IndexStructValue; 5]> =
        (0..256).map(|index| values_b_bhfq(index as i64)).collect();
    let sets_h: Vec<[IndexStructValue; 4]> =
        (0..256).map(|index| values_hi_hd(index as i64)).collect();
    let encoded_b: Vec<Vec<u8>> = sets_b
        .iter()
        .map(|values| b_bhfq.encode(values).unwrap())
        .collect();
    let encoded_h: Vec<Vec<u8>> = sets_h
        .iter()
        .map(|values| hi_hd.encode(values).unwrap())
        .collect();

    measure_op("codec_encode_bBhfQ", ops, reps, |index| {
        let bytes = b_bhfq
            .encode(&sets_b[index % sets_b.len()])
            .expect("encode bBhfQ");
        black_box(bytes);
    });
    measure_op("codec_decode_bBhfQ", ops, reps, |index| {
        let values = b_bhfq
            .decode(&encoded_b[index % encoded_b.len()])
            .expect("decode bBhfQ");
        black_box(values);
    });
    measure_op("codec_encode_HiHd", ops, reps, |index| {
        let bytes = hi_hd
            .encode(&sets_h[index % sets_h.len()])
            .expect("encode HiHd");
        black_box(bytes);
    });
    measure_op("codec_decode_HiHd", ops, reps, |index| {
        let values = hi_hd
            .decode(&encoded_h[index % encoded_h.len()])
            .expect("decode HiHd");
        black_box(values);
    });
}

// ── Writes ──────────────────────────────────────────────────────────────────

fn report_write(label: &str, ops: usize, elapsed: Duration) {
    let secs = elapsed.as_secs_f64();
    let rate = if secs > 0.0 { ops as f64 / secs } else { 0.0 };
    println!(
        "[bench] suite=bench_index_codec_filter case={label} ops={ops} elapsed={secs:.6}s writes_per_s={rate:.0}"
    );
}

fn bench_writes(scale: f64) {
    let records = scaled(WRITE_RECORDS_BASE, scale, MIN_WRITE_RECORDS);
    let root = TempDir::new().expect("create write temp dir");
    let mut store = open_store(&root.path().join("writes"));

    let payloads: Vec<Vec<u8>> = (0..records)
        .map(|index| payload_for(index as i64))
        .collect();

    // 1. Plain write on a width-0 dataset.
    let plain_dataset = create_dataset(&mut store, "write_plain", 0);
    let started = Instant::now();
    for (index, payload) in payloads.iter().enumerate() {
        plain_dataset
            .write(index as i64, payload)
            .expect("plain write");
    }
    let plain_elapsed = started.elapsed();
    assert_eq!(
        plain_dataset.latest_written_timestamp(),
        Some(records as i64 - 1)
    );
    report_write("write_plain_width0", records, plain_elapsed);

    // 2. Write pre-encoded index bytes on a fresh width-16 dataset.
    let pre_dataset = create_dataset(&mut store, "write_pre_encoded", INDEX_WIDTH);
    let pre_compiled = pre_dataset
        .compile_index_struct(LAYOUT_B_BHFQ)
        .expect("compile pre-encoded layout");
    let index_bytes: Vec<Vec<u8>> = (0..records)
        .map(|index| encode_b_bhfq(&pre_compiled, index as i64))
        .collect();
    let started = Instant::now();
    for (index, (payload, index_data)) in payloads.iter().zip(index_bytes.iter()).enumerate() {
        pre_dataset
            .write_with_index_data(index as i64, payload, index_data)
            .expect("pre-encoded write");
    }
    let pre_elapsed = started.elapsed();
    assert_eq!(
        pre_dataset.latest_written_timestamp(),
        Some(records as i64 - 1)
    );
    report_write("write_pre_encoded_width16", records, pre_elapsed);

    // 3. Encode then write on a fresh width-16 dataset.
    let encode_dataset = create_dataset(&mut store, "write_encode", INDEX_WIDTH);
    let encode_compiled = encode_dataset
        .compile_index_struct(LAYOUT_B_BHFQ)
        .expect("compile encode layout");
    let value_sets: Vec<[IndexStructValue; 5]> = (0..records)
        .map(|index| values_b_bhfq(index as i64))
        .collect();
    let started = Instant::now();
    for (index, (payload, values)) in payloads.iter().zip(value_sets.iter()).enumerate() {
        let index_data = encode_compiled.encode(values).expect("encode+write encode");
        encode_dataset
            .write_with_index_data(index as i64, payload, &index_data)
            .expect("encode+write write");
    }
    let encode_elapsed = started.elapsed();
    assert_eq!(
        encode_dataset.latest_written_timestamp(),
        Some(records as i64 - 1)
    );
    report_write("write_encode_plus_write_width16", records, encode_elapsed);
}

// ── Point reads ─────────────────────────────────────────────────────────────

fn measure_reads(label: &str, reps: usize, keys: &[i64], mut op: impl FnMut(i64)) {
    for &ts in keys {
        op(ts);
    }

    let mut durations = Vec::with_capacity(reps);
    for _ in 0..reps {
        let started = Instant::now();
        for &ts in keys {
            op(ts);
        }
        durations.push(started.elapsed());
    }
    let median_batch = median_ns(&durations);
    let per_op = median_batch / keys.len() as f64;
    println!(
        "[bench] suite=bench_index_codec_filter case={label} ops={} reps={reps} median_ns_per_op={per_op:.1} median_batch_ms={:.3}",
        keys.len(),
        median_batch / 1e6
    );
}

fn bench_point_reads(
    width0: &DataSet,
    width16: &DataSet,
    compiled: &CompiledIndexStruct,
    records: usize,
    scale: f64,
) {
    let ops = scaled(POINT_READ_OPS_BASE, scale, MIN_POINT_READ_OPS);
    let reps = reps(scale);
    let mut rng = StdRng::seed_from_u64(0x5EED_1DCE);
    let keys: Vec<i64> = (0..ops).map(|_| rng.gen_range(0..records as i64)).collect();

    measure_reads("point_read_width0", reps, &keys, |ts| {
        let value = width0.read(ts).expect("width0 read").expect("record");
        black_box(value);
    });
    measure_reads("point_read_width16", reps, &keys, |ts| {
        let value = width16
            .read_with_index_data(ts)
            .expect("width16 read_with_index_data")
            .expect("record");
        black_box(value);
    });
    measure_reads("point_read_width16_decode", reps, &keys, |ts| {
        let (_, _, index) = width16
            .read_with_index_data(ts)
            .expect("width16 read_with_index_data")
            .expect("record");
        let values = compiled.decode(&index).expect("decode point read index");
        black_box(values);
    });
}

// ── Reporting helpers ───────────────────────────────────────────────────────

fn median_ns(durations: &[Duration]) -> f64 {
    assert!(!durations.is_empty(), "need at least one sample");
    let mut samples: Vec<f64> = durations.iter().map(|d| d.as_nanos() as f64).collect();
    samples.sort_by(|a, b| a.partial_cmp(b).expect("finite durations"));
    let middle = samples.len() / 2;
    if samples.len().is_multiple_of(2) {
        (samples[middle - 1] + samples[middle]) / 2.0
    } else {
        samples[middle]
    }
}

// ── Entry point ─────────────────────────────────────────────────────────────

fn main() {
    let scale = bench_scale();
    let records = scaled(QUERY_RECORDS_BASE, scale, MIN_QUERY_RECORDS);
    println!(
        "[bench] suite=bench_index_codec_filter scale={scale} records={records} payload={PAYLOAD_LEN}B layout16={LAYOUT_B_BHFQ} layout_alt={LAYOUT_HIHD}"
    );

    let root = TempDir::new().expect("create query temp dir");
    let mut store = open_store(&root.path().join("query"));
    let width0 = create_dataset(&mut store, "fixture_width0", 0);
    let width16 = create_dataset(&mut store, "fixture_width16", INDEX_WIDTH);
    let compiled = width16
        .compile_index_struct(LAYOUT_B_BHFQ)
        .expect("compile fixture layout");

    build_dataset(&width0, records, None);
    build_dataset(&width16, records, Some(&compiled));
    validate_fixture(&width0, records, None);
    validate_fixture(&width16, records, Some(&compiled));

    let (all_ts, branch1_ts, branch2_ts) = expected_hits(records);
    let hits_ts: Vec<i64> = all_ts
        .iter()
        .copied()
        .filter(|ts| ts % HIT_MODULUS == 0)
        .collect();
    assert!(hits_ts.len() >= 2, "scale must yield at least two hits");
    assert!(
        !branch1_ts.is_empty() && !branch2_ts.is_empty(),
        "scale {scale} with {records} records must exercise both complex `$or` branches"
    );
    let mut union = branch1_ts.clone();
    union.extend(branch2_ts.iter().copied());
    union.sort_unstable();
    assert_eq!(union, hits_ts, "complex branch sets must cover the hit set");
    assert!(
        branch1_ts.iter().all(|ts| !branch2_ts.contains(ts)),
        "complex branch sets must be disjoint"
    );

    // Validate each `$or` branch on its own, under the same `h2` guard the
    // complex filter uses, before exercising the combined complex predicate.
    validate_filter(
        &width16,
        &with_h2_guard(branch1_obj()),
        &branch1_ts,
        records,
        "branch1",
    );
    validate_filter(
        &width16,
        &with_h2_guard(branch2_obj()),
        &branch2_ts,
        records,
        "branch2",
    );

    let expected_all = Expected::new(all_ts, records);
    let expected_hits = Expected::new(hits_ts, records);

    bench_codec(&width16, scale);
    bench_writes(scale);
    bench_point_reads(&width0, &width16, &compiled, records, scale);

    let query_reps = reps(scale);

    let timestamp0 = width0
        .compile_index_filter(&timestamp_hit_filter())
        .expect("compile width0 T16 filter");
    let timestamp16 = width16
        .compile_index_filter(&timestamp_hit_filter())
        .expect("compile width16 T16 filter");
    let simple16 = width16
        .compile_index_filter(&simple_filter())
        .expect("compile simple filter");
    let complex16 = width16
        .compile_index_filter(&complex_filter())
        .expect("compile complex filter");
    let mixed_simple16 = width16
        .compile_index_filter(&mixed_simple_filter())
        .expect("compile mixed simple filter");
    let mixed_complex16 = width16
        .compile_index_filter(&mixed_complex_filter())
        .expect("compile mixed complex filter");

    measure_query(
        "query_width0_unfiltered",
        &width0,
        None,
        &expected_all,
        records,
        query_reps,
    );
    measure_query(
        "query_width16_unfiltered",
        &width16,
        None,
        &expected_all,
        records,
        query_reps,
    );
    measure_query(
        "query_width0_T16",
        &width0,
        Some(&timestamp0),
        &expected_hits,
        records,
        query_reps,
    );
    measure_query(
        "query_width16_T16",
        &width16,
        Some(&timestamp16),
        &expected_hits,
        records,
        query_reps,
    );
    measure_query(
        "query_width16_index_simple",
        &width16,
        Some(&simple16),
        &expected_hits,
        records,
        query_reps,
    );
    measure_query(
        "query_width16_index_complex",
        &width16,
        Some(&complex16),
        &expected_hits,
        records,
        query_reps,
    );
    measure_query(
        "query_width16_mixed_simple",
        &width16,
        Some(&mixed_simple16),
        &expected_hits,
        records,
        query_reps,
    );
    measure_query(
        "query_width16_mixed_complex",
        &width16,
        Some(&mixed_complex16),
        &expected_hits,
        records,
        query_reps,
    );

    println!(
        "[bench] suite=bench_index_codec_filter completed records={records} hits={} branch1={} branch2={}",
        expected_hits.hit_ts.len(),
        branch1_ts.len(),
        branch2_ts.len()
    );
}
