//! Benchmark harness (std only).
//!
//! Run with: cargo run --release --bin bench [all|write|batch|group]
//! (default: all). `write` = single-threaded durable puts + in-memory
//! reference, `batch` = WriteBatch sizes, `group` = multi-threaded group commit
//! vs. a shared Mutex<Db> where every write does its own fsync.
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
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use storagekv::batch::WriteBatch;
use storagekv::db::Db;
use storagekv::shared::SharedDb;

const NUM_WRITES: usize = 10_000;
const KEY_LEN: usize = 16;
const VALUE_LEN: usize = 100;
const MEASURED_RUNS: usize = 3;

/// Large enough that NUM_WRITES never trigger a flush, so the measurement
/// isolates the WAL append + fsync path.
const NO_FLUSH_THRESHOLD: usize = 64 * 1024 * 1024;

/// Batch sizes for the WriteBatch benchmark (same NUM_WRITES total each).
const BATCH_SIZES: [usize; 4] = [1, 8, 64, 256];

/// Writer thread counts for the group commit benchmark (same NUM_WRITES total).
const THREAD_COUNTS: [usize; 4] = [1, 4, 16, 32];

/// Result of one run.
struct RunStats {
    ops_per_sec: f64,
    p50: Duration,
    p99: Duration,
    mean: Duration,
    max: Duration,
    /// WAL fsyncs issued during the run (0 where not tracked).
    fsyncs: u64,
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

/// `writes` is the number of logical writes done in `total`; `latencies` has one
/// sample per timed call (one per write, or one per batch commit).
fn stats_from(mut latencies: Vec<Duration>, writes: usize, total: Duration) -> RunStats {
    latencies.sort();
    RunStats {
        ops_per_sec: writes as f64 / total.as_secs_f64(),
        p50: percentile(&latencies, 0.50),
        p99: percentile(&latencies, 0.99),
        mean: latencies.iter().sum::<Duration>() / latencies.len() as u32,
        max: *latencies.last().unwrap(),
        fsyncs: 0,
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
    stats_from(latencies, NUM_WRITES, total)
}

/// Durable writes in batches of `batch_size` through `Db::write_batch`: one WAL
/// frame + one fsync per batch. Latency is per batch commit. NUM_WRITES total;
/// if it is not a multiple of batch_size, the last batch is smaller.
fn run_durable_batches(label: &str, run: usize, batch_size: usize) -> RunStats {
    let dir = fresh_dir(label, run);
    let mut db = Db::open(&dir).expect("open db");
    db.set_flush_threshold_for_test(NO_FLUSH_THRESHOLD);

    let mut latencies = Vec::with_capacity(NUM_WRITES.div_ceil(batch_size));
    let start = Instant::now();
    let mut i = 0;
    while i < NUM_WRITES {
        let end = (i + batch_size).min(NUM_WRITES);
        let mut batch = WriteBatch::new();
        for j in i..end {
            batch.put(&key(j), &value(j));
        }
        let t = Instant::now();
        db.write_batch(batch).expect("write_batch");
        latencies.push(t.elapsed());
        i = end;
    }
    let total = start.elapsed();

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    stats_from(latencies, NUM_WRITES, total)
}

/// Split NUM_WRITES across `threads`; thread t writes keys [start, end).
fn thread_ranges(threads: usize) -> Vec<(usize, usize)> {
    let base = NUM_WRITES / threads;
    let extra = NUM_WRITES % threads;
    let mut start = 0;
    (0..threads)
        .map(|t| {
            let n = base + usize::from(t < extra);
            let r = (start, start + n);
            start += n;
            r
        })
        .collect()
}

/// Start `threads` writers together (barrier), each calling `write(i)` for its
/// key range and timing every call. Returns all latencies and the wall time
/// from barrier release until the last writer finished.
fn run_threads(threads: usize, write: impl Fn(usize) + Send + Sync + 'static) -> (Vec<Duration>, Duration) {
    let write = Arc::new(write);
    let barrier = Arc::new(Barrier::new(threads + 1));
    let handles: Vec<_> = thread_ranges(threads)
        .into_iter()
        .map(|(start, end)| {
            let (write, barrier) = (Arc::clone(&write), Arc::clone(&barrier));
            thread::spawn(move || {
                let mut lat = Vec::with_capacity(end - start);
                barrier.wait();
                for i in start..end {
                    let t = Instant::now();
                    write(i);
                    lat.push(t.elapsed());
                }
                lat
            })
        })
        .collect();
    barrier.wait();
    let start = Instant::now();
    let mut latencies = Vec::with_capacity(NUM_WRITES);
    for h in handles {
        latencies.extend(h.join().expect("writer thread"));
    }
    (latencies, start.elapsed())
}

/// Group commit: `threads` writers share one SharedDb; concurrent puts share fsyncs.
fn run_group_commit(label: &str, run: usize, threads: usize) -> RunStats {
    let dir = fresh_dir(label, run);
    let db = SharedDb::open(&dir).expect("open db");
    db.set_flush_threshold_for_test(NO_FLUSH_THRESHOLD);
    let fsyncs_before = db.group_commits_for_test();

    let writer = db.clone();
    let (latencies, total) = run_threads(threads, move |i| writer.put(&key(i), &value(i)).expect("put"));

    let fsyncs = db.group_commits_for_test() - fsyncs_before;
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    RunStats { fsyncs, ..stats_from(latencies, NUM_WRITES, total) }
}

/// Baseline: `threads` writers share one Db behind a Mutex; every put holds the
/// lock through its own WAL write + fsync, so fsyncs are serialized, one per write.
fn run_mutex_db(label: &str, run: usize, threads: usize) -> RunStats {
    let dir = fresh_dir(label, run);
    let mut db = Db::open(&dir).expect("open db");
    db.set_flush_threshold_for_test(NO_FLUSH_THRESHOLD);
    let db = Arc::new(Mutex::new(db));

    let writer = Arc::clone(&db);
    let (latencies, total) = run_threads(threads, move |i| {
        writer.lock().unwrap().put(&key(i), &value(i)).expect("put")
    });

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
    RunStats { fsyncs: NUM_WRITES as u64, ..stats_from(latencies, NUM_WRITES, total) }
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
    stats_from(latencies, NUM_WRITES, total)
}

/// One warm-up run, then MEASURED_RUNS runs; returns the median of each metric.
fn measure(label: &str, f: impl Fn(&str, usize) -> RunStats) -> RunStats {
    let _ = f(label, 0); // warm-up, discarded
    let runs: Vec<RunStats> = (1..=MEASURED_RUNS).map(|r| f(label, r)).collect();

    let mut ops: Vec<f64> = runs.iter().map(|r| r.ops_per_sec).collect();
    let mut p50: Vec<Duration> = runs.iter().map(|r| r.p50).collect();
    let mut p99: Vec<Duration> = runs.iter().map(|r| r.p99).collect();
    let mut fsyncs: Vec<u64> = runs.iter().map(|r| r.fsyncs).collect();
    let mut mean: Vec<Duration> = runs.iter().map(|r| r.mean).collect();
    let mut max: Vec<Duration> = runs.iter().map(|r| r.max).collect();
    ops.sort_by(|a, b| a.partial_cmp(b).unwrap());
    p50.sort();
    p99.sort();
    fsyncs.sort();
    mean.sort();
    max.sort();

    for (i, r) in runs.iter().enumerate() {
        let fsyncs = if r.fsyncs > 0 { format!("  fsyncs {}", r.fsyncs) } else { String::new() };
        println!(
            "  {label} run {}: {:>12.0} ops/s  p50 {:>10.2?}  p99 {:>10.2?}  mean {:>10.2?}  max {:>10.2?}{fsyncs}",
            i + 1,
            r.ops_per_sec,
            r.p50,
            r.p99,
            r.mean,
            r.max
        );
    }
    let mid = MEASURED_RUNS / 2;
    RunStats {
        ops_per_sec: ops[mid],
        p50: p50[mid],
        p99: p99[mid],
        mean: mean[mid],
        max: max[mid],
        fsyncs: fsyncs[mid],
    }
}

fn print_row(name: &str, s: &RunStats) {
    println!(
        "| {name:<42} | {:>12.0} | {:>10.2?} | {:>10.2?} |",
        s.ops_per_sec, s.p50, s.p99
    );
}

fn main() {
    let section = std::env::args().nth(1).unwrap_or_else(|| "all".to_string());
    let run = |name: &str| section == "all" || section == name;
    if !["all", "write", "batch", "group"].contains(&section.as_str()) {
        eprintln!("usage: bench [all|write|batch|group]");
        std::process::exit(2);
    }

    println!("storagekv bench (section: {section})");
    println!("temp dir base: {}", std::env::temp_dir().display());
    println!(
        "{NUM_WRITES} writes, {KEY_LEN} byte keys, {VALUE_LEN} byte values; \
         1 warm-up + {MEASURED_RUNS} measured runs, median reported\n"
    );

    // The single-threaded durable put is the baseline for the batch section.
    let durable = if run("write") || run("batch") {
        Some(measure("durable_put_no_flush", |l, r| run_durable_puts(l, r, Some(NO_FLUSH_THRESHOLD))))
    } else {
        None
    };

    if run("write") {
        let durable = durable.as_ref().unwrap();
        let durable_default =
            measure("durable_put_default_threshold", |l, r| run_durable_puts(l, r, None));
        let mem = measure("in_memory_btreemap", run_in_memory);

        println!();
        println!("| {:<42} | {:>12} | {:>10} | {:>10} |", "scenario", "writes/s", "p50", "p99");
        println!("|{:-<44}|{:->14}|{:->12}|{:->12}|", "", "", "", "");
        print_row("durable put (64 MiB threshold, no flush)", durable);
        print_row("durable put (default 1 KiB threshold)", &durable_default);
        print_row("in-memory BTreeMap insert (reference)", &mem);
        println!();
        println!(
            "durable (no flush) p50 / in-memory p50: {:.0}x",
            durable.p50.as_secs_f64() / mem.p50.as_secs_f64()
        );
        println!(
            "in-memory throughput / durable (no flush) throughput: {:.0}x\n",
            mem.ops_per_sec / durable.ops_per_sec
        );
    }

    if run("batch") {
        let durable = durable.as_ref().unwrap();
        let batches: Vec<(usize, RunStats)> = BATCH_SIZES
            .iter()
            .map(|&bs| {
                let label = format!("write_batch_{bs}");
                (bs, measure(&label, |l, r| run_durable_batches(l, r, bs)))
            })
            .collect();

        println!();
        println!("WriteBatch (64 MiB threshold, no flush); latency is per batch commit;");
        println!("speedup is writes/s relative to durable put (no flush) in THIS session.");
        println!(
            "| {:>10} | {:>8} | {:>12} | {:>10} | {:>10} | {:>8} |",
            "batch size", "commits", "writes/s", "p50/commit", "p99/commit", "speedup"
        );
        println!("|{:->12}|{:->10}|{:->14}|{:->12}|{:->12}|{:->10}|", "", "", "", "", "", "");
        for (bs, s) in &batches {
            println!(
                "| {:>10} | {:>8} | {:>12.0} | {:>10.2?} | {:>10.2?} | {:>7.1}x |",
                bs,
                NUM_WRITES.div_ceil(*bs),
                s.ops_per_sec,
                s.p50,
                s.p99,
                s.ops_per_sec / durable.ops_per_sec
            );
        }
        println!();
    }

    if run("group") {
        let mut rows = Vec::new();
        for &threads in &THREAD_COUNTS {
            let mutex = measure(&format!("mutex_db_{threads}t"), |l, r| run_mutex_db(l, r, threads));
            let group = measure(&format!("group_commit_{threads}t"), |l, r| run_group_commit(l, r, threads));
            rows.push((threads, mutex, group));
        }
        let base = rows[0].1.ops_per_sec; // 1 thread, fsync per write

        println!();
        println!("Group commit vs. Mutex<Db> (fsync per write); 64 MiB threshold; latency per write;");
        println!("speedup is writes/s relative to Mutex<Db> at 1 thread in THIS session.");
        println!(
            "| {:>7} | {:<12} | {:>10} | {:>10} | {:>10} | {:>10} | {:>10} | {:>7} | {:>12} | {:>8} |",
            "threads", "mode", "writes/s", "p50", "p99", "mean", "max", "fsyncs", "writes/fsync", "speedup"
        );
        println!(
            "|{:->9}|{:-<14}|{:->12}|{:->12}|{:->12}|{:->12}|{:->12}|{:->9}|{:->14}|{:->10}|",
            "", "", "", "", "", "", "", "", "", ""
        );
        for (threads, mutex, group) in &rows {
            for (mode, s) in [("mutex_db", mutex), ("group_commit", group)] {
                println!(
                    "| {:>7} | {:<12} | {:>10.0} | {:>10.2?} | {:>10.2?} | {:>10.2?} | {:>10.2?} | {:>7} | {:>12.1} | {:>7.1}x |",
                    threads,
                    mode,
                    s.ops_per_sec,
                    s.p50,
                    s.p99,
                    s.mean,
                    s.max,
                    s.fsyncs,
                    NUM_WRITES as f64 / s.fsyncs as f64,
                    s.ops_per_sec / base
                );
            }
        }
    }
}
