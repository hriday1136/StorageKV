//! Benchmark harness (std only).
//!
//! Run with: cargo run --release --bin bench
//!
//! Method: every measured run uses a fresh temporary directory. Each scenario
//! does one warm-up run (discarded), then 3 measured runs, and reports the
//! median of each metric across those 3 runs.
//!
//! Directories are created under std::env::temp_dir() (honours $TMPDIR).
//! Point $TMPDIR at a local filesystem: fsync cost on a network filesystem
//! (such as NFS) is very different from local ext4.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use storagekv::db::Db;

const NUM_WRITES: usize = 10_000;
const KEY_LEN: usize = 16;
const VALUE_LEN: usize = 100;
const MEASURED_RUNS: usize = 3;

/// Large enough that NUM_WRITES never trigger a flush, so the measurement
/// isolates the WAL append + fsync path.
const NO_FLUSH_THRESHOLD: usize = 64 * 1024 * 1024;

/// Result of one run.
struct RunStats {
    ops_per_sec: f64,
    p50: Duration,
    p99: Duration,
}

fn key(i: usize) -> Vec<u8> {
    let k = format!("key{:013}", i);
    assert_eq!(k.len(), KEY_LEN);
    k.into_bytes()
}

fn value(i: usize) -> Vec<u8> {
    let mut v = vec![b'v'; VALUE_LEN];
    let tag = i.to_le_bytes();
    v[..tag.len()].copy_from_slice(&tag);
    v
}

fn fresh_dir(label: &str, run: usize) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut p = std::env::temp_dir();
    p.push(format!("storagekv_bench_{label}_{}_{run}_{nanos}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn percentile(sorted: &[Duration], pct: f64) -> Duration {
    let idx = ((sorted.len() as f64 - 1.0) * pct).round() as usize;
    sorted[idx]
}

fn stats_from(mut latencies: Vec<Duration>, total: Duration) -> RunStats {
    latencies.sort();
    RunStats {
        ops_per_sec: latencies.len() as f64 / total.as_secs_f64(),
        p50: percentile(&latencies, 0.50),
        p99: percentile(&latencies, 0.99),
    }
}

/// Durable writes through the engine: one put = one WAL append + fsync.
/// `flush_threshold` of None keeps the engine's default.
fn run_durable_puts(label: &str, run: usize, flush_threshold: Option<usize>) -> RunStats {
    let dir = fresh_dir(label, run);
    let mut db = Db::open(&dir).expect("open db");
    if let Some(t) = flush_threshold {
        db.set_flush_threshold_for_test(t);
    }

    let mut latencies = Vec::with_capacity(NUM_WRITES);
    let start = Instant::now();
    for i in 0..NUM_WRITES {
        let (k, v) = (key(i), value(i));
        let t = Instant::now();
        db.put(&k, &v).expect("put");
        latencies.push(t.elapsed());
    }
    let total = start.elapsed();

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    stats_from(latencies, total)
}

/// Same-machine reference: the same inserts into an in-memory BTreeMap,
/// with no durability. Isolates what the WAL + fsync costs.
fn run_in_memory(_label: &str, _run: usize) -> RunStats {
    let mut map: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut latencies = Vec::with_capacity(NUM_WRITES);
    let start = Instant::now();
    for i in 0..NUM_WRITES {
        let (k, v) = (key(i), value(i));
        let t = Instant::now();
        map.insert(k, v);
        latencies.push(t.elapsed());
    }
    let total = start.elapsed();
    std::hint::black_box(&map);
    stats_from(latencies, total)
}

/// One warm-up run, then MEASURED_RUNS runs; returns the median of each metric.
fn measure(label: &str, f: impl Fn(&str, usize) -> RunStats) -> RunStats {
    let _ = f(label, 0); // warm-up, discarded
    let runs: Vec<RunStats> = (1..=MEASURED_RUNS).map(|r| f(label, r)).collect();

    let mut ops: Vec<f64> = runs.iter().map(|r| r.ops_per_sec).collect();
    let mut p50: Vec<Duration> = runs.iter().map(|r| r.p50).collect();
    let mut p99: Vec<Duration> = runs.iter().map(|r| r.p99).collect();
    ops.sort_by(|a, b| a.partial_cmp(b).unwrap());
    p50.sort();
    p99.sort();

    for (i, r) in runs.iter().enumerate() {
        println!(
            "  {label} run {}: {:>12.0} ops/s  p50 {:>10.2?}  p99 {:>10.2?}",
            i + 1,
            r.ops_per_sec,
            r.p50,
            r.p99
        );
    }
    let mid = MEASURED_RUNS / 2;
    RunStats { ops_per_sec: ops[mid], p50: p50[mid], p99: p99[mid] }
}

fn print_row(name: &str, s: &RunStats) {
    println!(
        "| {name:<42} | {:>12.0} | {:>10.2?} | {:>10.2?} |",
        s.ops_per_sec, s.p50, s.p99
    );
}

fn main() {
    println!("storagekv bench");
    println!("temp dir base: {}", std::env::temp_dir().display());
    println!(
        "{NUM_WRITES} writes, {KEY_LEN} byte keys, {VALUE_LEN} byte values; \
         1 warm-up + {MEASURED_RUNS} measured runs, median reported\n"
    );

    let durable = measure("durable_put_no_flush", |l, r| {
        run_durable_puts(l, r, Some(NO_FLUSH_THRESHOLD))
    });
    let durable_default =
        measure("durable_put_default_threshold", |l, r| run_durable_puts(l, r, None));
    let mem = measure("in_memory_btreemap", run_in_memory);

    println!();
    println!("| {:<42} | {:>12} | {:>10} | {:>10} |", "scenario", "writes/s", "p50", "p99");
    println!("|{:-<44}|{:->14}|{:->12}|{:->12}|", "", "", "", "");
    print_row("durable put (64 MiB threshold, no flush)", &durable);
    print_row("durable put (default 1 KiB threshold)", &durable_default);
    print_row("in-memory BTreeMap insert (reference)", &mem);

    println!();
    println!(
        "durable (no flush) p50 / in-memory p50: {:.0}x",
        durable.p50.as_secs_f64() / mem.p50.as_secs_f64()
    );
    println!(
        "in-memory throughput / durable (no flush) throughput: {:.0}x",
        mem.ops_per_sec / durable.ops_per_sec
    );
}
