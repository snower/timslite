//! Disorder writing benchmark: sequential sparse inserts versus twelve bounded
//! arrival-window workloads.
//!
//! Run the default workload (1,000,000 events spaced 4 seconds apart with
//! 64-byte deterministic payloads and 100% delay eligibility) with:
//!
//! ```text
//! cargo bench --bench bench_disorder_writing
//! ```
//!
//! Scale the event count with `TIMSLITE_BENCH_SCALE`; the timestamp step grows
//! as needed so the fixture span still exceeds 30 days:
//!
//! ```text
//! TIMSLITE_BENCH_SCALE=0.01 cargo bench --bench bench_disorder_writing
//! ```
//!
//! Scaling down raises the timestamp step to keep the span, so at small scales
//! a narrow window such as 5 s can remain fully ordered (zero actual late
//! writes) even at 100% eligibility. The reported actual late fraction shows
//! this instead of assuming every eligible event arrives out of order.
//!
//! Control the eligible fraction (0..=100) with
//! `TIMSLITE_BENCH_DISORDER_PERCENT`; the default is 100:
//!
//! ```text
//! TIMSLITE_BENCH_DISORDER_PERCENT=0 cargo bench --bench bench_disorder_writing
//! ```
//!
//! `TIMSLITE_BENCH_SELF_CHECK=1` runs only the deterministic trace checks.
//!
//! Every case writes the same unique event timestamps and deterministic
//! payloads. The sequential baseline writes them in event order. The window
//! cases add a fixed-seed uniform arrival delay of 0..=window seconds to the
//! eligible fraction, then write in simulated arrival order with equal arrivals
//! broken by event ordinal. Only the `write()` loop is timed; data preparation,
//! verification and the final flush (there is none) are excluded. Each case is
//! measured on a fresh sparse dataset with retention, journal and background
//! tasks disabled, then every timestamp and payload is verified by ordered
//! readback. Reported metrics are the actual late fraction (writes whose
//! timestamp trailed the largest timestamp already written), the maximum
//! timestamp backstep behind that previous maximum, elapsed time, writes/s, and
//! throughput as a percent of the sequential baseline. This is a randomized
//! stress workload, not an adversarial worst-case bound.

use std::path::Path;
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tempfile::TempDir;
use timslite::{DataSet, DataSetConfigBuilder, Store, StoreConfig};

const PAYLOAD_LEN: usize = 64;
const EVENTS_BASE: usize = 1_000_000;
const STEP_SECONDS_BASE: i64 = 4;
/// Fixture span must stay above 30 days even when the event count is scaled.
const MIN_SPAN_SECONDS: i64 = 30 * 24 * 60 * 60;
const BASE_TIMESTAMP: i64 = 1_000_000_000;
const RNG_SEED: u64 = 0x0D15_0A7E_5EED_1234;
const WINDOW_SECONDS: [(&str, i64); 12] = [
    ("5s", 5),
    ("15s", 15),
    ("30s", 30),
    ("60s", 60),
    ("180s", 180),
    ("600s", 600),
    ("1800s", 1800),
    ("1h", 60 * 60),
    ("4h", 4 * 60 * 60),
    ("1d", 24 * 60 * 60),
    ("7d", 7 * 24 * 60 * 60),
    ("30d", 30 * 24 * 60 * 60),
];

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

fn disorder_percent() -> u8 {
    match std::env::var("TIMSLITE_BENCH_DISORDER_PERCENT") {
        Ok(raw) => {
            let percent: u32 = raw.parse().unwrap_or_else(|_| {
                panic!("TIMSLITE_BENCH_DISORDER_PERCENT must be an integer, got {raw:?}")
            });
            assert!(
                percent <= 100,
                "TIMSLITE_BENCH_DISORDER_PERCENT must be in 0..=100, got {percent}"
            );
            percent as u8
        }
        Err(_) => 100,
    }
}

fn scaled_events(scale: f64) -> usize {
    let raw = (EVENTS_BASE as f64) * scale;
    assert!(raw.is_finite(), "scaled event count must be finite");
    // `as usize` saturates out-of-range values; keep at least two events.
    (raw.round() as usize).max(2)
}

fn step_seconds(events: usize) -> i64 {
    let intervals = i64::try_from(events - 1).expect("event count fits i64");
    // floor(MIN_SPAN / intervals) + 1 keeps (events - 1) * step > MIN_SPAN.
    let needed = MIN_SPAN_SECONDS / intervals + 1;
    STEP_SECONDS_BASE.max(needed)
}

fn event_timestamp(base_ts: i64, step: i64, ordinal: usize) -> i64 {
    let offset = i64::try_from(ordinal).expect("ordinal fits i64") * step;
    base_ts
        .checked_add(offset)
        .expect("event timestamp overflow")
}

fn payload_for(ordinal: u64) -> [u8; PAYLOAD_LEN] {
    let mut payload = [0u8; PAYLOAD_LEN];
    payload[..8].copy_from_slice(&ordinal.to_le_bytes());
    let mut state = ordinal.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for byte in &mut payload[8..] {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state as u8;
    }
    payload
}

struct Trace {
    order: Vec<(i64, u64)>,
    late: u64,
    max_backstep: i64,
    max_delay: i64,
    arrival_ties: u64,
}

fn build_trace(
    events: usize,
    base_ts: i64,
    step: i64,
    window: i64,
    percent: u8,
    seed: u64,
) -> Trace {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut order = Vec::with_capacity(events);
    let mut max_delay = 0i64;
    for ordinal in 0..events {
        let event_ts = event_timestamp(base_ts, step, ordinal);
        // Draw the same two uniforms per event regardless of `percent` and
        // `window`, so the seed reproduces the same eligibility/delay stream.
        let eligible_draw = rng.gen::<f64>();
        let delay_draw = rng.gen::<f64>();
        let eligible = eligible_draw * 100.0 < f64::from(percent);
        let delay = if eligible && window > 0 {
            ((delay_draw * (window as f64 + 1.0)) as i64).min(window)
        } else {
            0
        };
        max_delay = max_delay.max(delay);
        order.push((event_ts + delay, ordinal as u64));
    }
    // Unique ordinals make (arrival, ordinal) a total order.
    order.sort_unstable_by_key(|&(arrival, ordinal)| (arrival, ordinal));

    let mut late = 0u64;
    let mut max_backstep = 0i64;
    let mut max_seen: Option<i64> = None;
    for &(_, ordinal) in &order {
        let ts = event_timestamp(base_ts, step, ordinal as usize);
        if let Some(previous_max) = max_seen {
            if ts < previous_max {
                late += 1;
                max_backstep = max_backstep.max(previous_max - ts);
            }
        }
        max_seen = Some(max_seen.map_or(ts, |previous| previous.max(ts)));
    }

    let arrival_ties = order
        .windows(2)
        .filter(|pair| pair[0].0 == pair[1].0)
        .count() as u64;

    Trace {
        order,
        late,
        max_backstep,
        max_delay,
        arrival_ties,
    }
}

fn run_self_check() {
    let events = 2_048usize;
    let step = 1i64;
    let window = 4_096i64;
    let percent = 100u8;
    let base = 0i64;

    let first = build_trace(events, base, step, window, percent, RNG_SEED);
    let second = build_trace(events, base, step, window, percent, RNG_SEED);
    assert_eq!(
        first.order, second.order,
        "same seed must reproduce the trace order"
    );

    let mut seen = vec![false; events];
    for &(_, ordinal) in &first.order {
        let index = ordinal as usize;
        assert!(!seen[index], "ordinal {index} occurs more than once");
        seen[index] = true;
    }
    assert!(
        seen.iter().all(|&hit| hit),
        "every event ordinal must occur exactly once"
    );

    let mut timestamps: Vec<i64> = first
        .order
        .iter()
        .map(|&(_, ordinal)| event_timestamp(base, step, ordinal as usize))
        .collect();
    timestamps.sort_unstable();
    assert!(
        timestamps.windows(2).all(|pair| pair[0] < pair[1]),
        "every input timestamp must occur exactly once"
    );

    for count in [2usize, 3, 10, 1_000, 10_000, EVENTS_BASE] {
        let scaled_step = step_seconds(count);
        let span = (count as i64 - 1) * scaled_step;
        assert!(
            span > MIN_SPAN_SECONDS,
            "scaled span for {count} events is {span}s, must exceed {MIN_SPAN_SECONDS}s"
        );
        assert!(
            scaled_step >= STEP_SECONDS_BASE,
            "scaled step {scaled_step}s must not shrink below the default"
        );
    }

    let sequential = build_trace(events, base, step, window, 0, RNG_SEED);
    let expected: Vec<(i64, u64)> = (0..events)
        .map(|ordinal| (event_timestamp(base, step, ordinal), ordinal as u64))
        .collect();
    assert_eq!(
        sequential.order, expected,
        "0% eligibility must write events in timestamp order"
    );
    assert_eq!(sequential.late, 0, "0% must never write late");
    assert_eq!(
        sequential.max_backstep, 0,
        "0% must never step back behind the previous maximum"
    );

    for &(arrival, ordinal) in &first.order {
        let event_ts = event_timestamp(base, step, ordinal as usize);
        let delay = arrival - event_ts;
        assert!(
            (0..=window).contains(&delay),
            "delay {delay} outside 0..={window}"
        );
    }
    assert!(
        first.max_delay <= window,
        "observed delay {} exceeds the configured window {window}",
        first.max_delay
    );
    assert!(
        first.max_backstep <= window,
        "max backstep {} exceeds the configured window {window}",
        first.max_backstep
    );
    assert!(
        first.arrival_ties > 0,
        "self-check trace must exercise arrival ties"
    );
    assert!(
        first.order.windows(2).all(|pair| pair[0] < pair[1]),
        "write order must be strictly increasing by (arrival, ordinal)"
    );
    for pair in first.order.windows(2) {
        if pair[0].0 == pair[1].0 {
            assert!(
                pair[0].1 < pair[1].1,
                "equal arrivals must be ordered by event ordinal"
            );
        }
    }
    assert!(
        first.late > 0,
        "100%-eligible trace should report a non-zero actual late fraction"
    );

    println!(
        "[bench] self-check ok events={events} step_s={step} window_s={window} seed={RNG_SEED:#x} arrival_ties={} late={}",
        first.arrival_ties, first.late
    );
}

fn open_store(dir: &Path) -> Store {
    let config = StoreConfig::builder()
        .enable_background_thread(false)
        .enable_journal(false)
        .build();
    Store::open(dir, config).expect("open store")
}

fn create_dataset(store: &mut Store) -> DataSet {
    let builder = DataSetConfigBuilder::default()
        .index_continuous(0)
        .retention_window(0)
        .enable_journal(false);
    store
        .create_dataset_with_config("disorder", "bench", Some(builder))
        .expect("create sparse dataset")
}

struct CaseResult {
    label: &'static str,
    events: usize,
    late: u64,
    max_backstep: i64,
    arrival_ties: u64,
    elapsed: Duration,
    writes_per_s: f64,
}

fn write_rate(ops: u64, elapsed: Duration) -> f64 {
    if elapsed.as_secs_f64() == 0.0 {
        0.0
    } else {
        ops as f64 / elapsed.as_secs_f64()
    }
}

fn run_case(label: &'static str, window: i64, percent: u8, events: usize, step: i64) -> CaseResult {
    let temp = TempDir::new().expect("create temp dir");
    let mut store = open_store(temp.path());
    let dataset = create_dataset(&mut store);

    let Trace {
        order,
        late,
        max_backstep,
        arrival_ties,
        ..
    } = build_trace(events, BASE_TIMESTAMP, step, window, percent, RNG_SEED);

    // Preassemble the arrival-ordered records so the timed loop walks one
    // contiguous buffer and pays no permutation-dependent source-side misses.
    let write_plan: Vec<(i64, [u8; PAYLOAD_LEN])> = order
        .iter()
        .map(|&(_, ordinal)| {
            let ordinal = ordinal as usize;
            (
                event_timestamp(BASE_TIMESTAMP, step, ordinal),
                payload_for(ordinal as u64),
            )
        })
        .collect();
    drop(order);

    let start = Instant::now();
    for (timestamp, payload) in &write_plan {
        dataset.write(*timestamp, payload).expect("disorder write");
    }
    let elapsed = start.elapsed();

    let min_ts = event_timestamp(BASE_TIMESTAMP, step, 0);
    let max_ts = event_timestamp(BASE_TIMESTAMP, step, events - 1);
    let rows = dataset.query(min_ts, max_ts).expect("verify query");
    assert_eq!(
        rows.len(),
        events,
        "case {label}: readback record count mismatch"
    );
    for (index, (timestamp, data)) in rows.iter().enumerate() {
        let expected_ts = event_timestamp(BASE_TIMESTAMP, step, index);
        let expected_payload = payload_for(index as u64);
        assert_eq!(
            *timestamp, expected_ts,
            "case {label}: timestamp mismatch at record {index}"
        );
        assert_eq!(
            data.as_slice(),
            expected_payload.as_slice(),
            "case {label}: payload mismatch at record {index}"
        );
    }
    assert_eq!(
        dataset.latest_written_timestamp(),
        Some(max_ts),
        "case {label}: latest written timestamp mismatch"
    );

    CaseResult {
        label,
        events,
        late,
        max_backstep,
        arrival_ties,
        elapsed,
        writes_per_s: write_rate(events as u64, elapsed),
    }
}

fn report_case(result: &CaseResult, baseline_writes_per_s: f64) {
    let late_fraction = result.late as f64 * 100.0 / result.events as f64;
    let percent_baseline = if baseline_writes_per_s > 0.0 {
        result.writes_per_s * 100.0 / baseline_writes_per_s
    } else {
        0.0
    };
    println!(
        "[bench] case={} records={} late={} late_fraction={late_fraction:.4}% max_backstep_s={} ties={} elapsed={:.6}s writes_per_s={:.0} pct_baseline={percent_baseline:.2} readback=ok",
        result.label,
        result.events,
        result.late,
        result.max_backstep,
        result.arrival_ties,
        result.elapsed.as_secs_f64(),
        result.writes_per_s
    );
}

fn main() {
    let scale = bench_scale();
    let percent = disorder_percent();

    run_self_check();
    if std::env::var("TIMSLITE_BENCH_SELF_CHECK").as_deref() == Ok("1") {
        println!("[bench] suite=bench_disorder_writing self-check only");
        return;
    }

    let events = scaled_events(scale);
    let step = step_seconds(events);
    let span_seconds = i64::try_from(events - 1).expect("event count fits i64") * step;
    assert!(
        span_seconds > MIN_SPAN_SECONDS,
        "fixture span {span_seconds}s must exceed {MIN_SPAN_SECONDS}s"
    );
    println!(
        "[bench] suite=bench_disorder_writing events={events} step_s={step} span_days={:.2} payload={PAYLOAD_LEN}B seed={RNG_SEED:#x} disorder_percent={percent}",
        span_seconds as f64 / 86_400.0
    );

    let baseline = run_case("sequential", 0, 0, events, step);
    let baseline_writes_per_s = baseline.writes_per_s;
    report_case(&baseline, baseline_writes_per_s);

    let mut results = vec![baseline];
    for &(label, window) in &WINDOW_SECONDS {
        let result = run_case(label, window, percent, events, step);
        report_case(&result, baseline_writes_per_s);
        results.push(result);
    }

    let slowest = results
        .iter()
        .min_by(|a, b| a.writes_per_s.total_cmp(&b.writes_per_s))
        .expect("results are non-empty");
    println!(
        "[bench] suite=bench_disorder_writing completed scale={scale} slowest_case={} writes_per_s={:.0}",
        slowest.label, slowest.writes_per_s
    );
}
