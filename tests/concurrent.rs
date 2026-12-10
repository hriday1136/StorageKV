//! Concurrency tests for SharedDb (group commit).
//!
//! Every test body runs on a worker thread under a timeout, so a deadlock
//! fails the test instead of hanging the suite.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use storagekv::batch::WriteBatch;
use storagekv::db::Db;
use storagekv::shared::SharedDb;

const TIMEOUT: Duration = Duration::from_secs(120);

/// Run `f` on its own thread; fail if it panics or does not finish in time.
fn with_timeout<F: FnOnce() + Send + 'static>(name: &str, f: F) {
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        f();
        let _ = tx.send(());
    });
    match rx.recv_timeout(TIMEOUT) {
        Ok(()) => handle.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("{name}: did not finish within {TIMEOUT:?} (deadlock?)")
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => match handle.join() {
            Err(payload) => std::panic::resume_unwind(payload), // the body panicked
            Ok(()) => unreachable!(),
        },
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let p = std::env::temp_dir().join(format!(
        "storagekv_conc_{name}_{}_{nanos}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&p);
    p
}

/// Wait (up to TIMEOUT) until `cond` holds.
fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < TIMEOUT, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Small deterministic PRNG so failures are reproducible per thread.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

#[test]
fn shared_db_basic_api_and_empty_batch() {
    with_timeout("basic", || {
        let dir = temp_dir("basic");
        {
            let db = SharedDb::open(&dir).unwrap();
            db.put(b"a", b"1").unwrap();
            db.put(b"b", b"2").unwrap();
            db.delete(b"a").unwrap();
            let commits = db.group_commits_for_test();
            db.write_batch(WriteBatch::new()).unwrap();
            assert_eq!(
                db.group_commits_for_test(),
                commits,
                "empty batch must not fsync"
            );
            assert_eq!(db.get(b"a").unwrap(), None);
            assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
        }
        // Readable by the single-threaded Db and by a new SharedDb.
        let mut db = Db::open(&dir).unwrap();
        assert_eq!(db.get(b"a").unwrap(), None);
        assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
        drop(db);
        let db = SharedDb::open(&dir).unwrap();
        assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// N threads each write M distinct keys (some as single puts, some inside
/// multi-key batches). Every acknowledged write must be readable while running
/// and after reopen.
fn concurrent_durability(name: &str, flush_threshold: Option<usize>) {
    const THREADS: usize = 8;
    const KEYS: usize = 250;
    let dir = temp_dir(name);
    let db = SharedDb::open(&dir).unwrap();
    if let Some(t) = flush_threshold {
        db.set_flush_threshold_for_test(t);
    }

    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let db = db.clone();
            thread::spawn(move || {
                let mut i = 0;
                while i < KEYS {
                    if i % 10 == 0 && i + 3 <= KEYS {
                        let mut batch = WriteBatch::new();
                        for j in i..i + 3 {
                            batch.put(
                                format!("t{t}-k{j}").as_bytes(),
                                format!("v{t}-{j}").as_bytes(),
                            );
                        }
                        db.write_batch(batch).unwrap();
                        i += 3;
                    } else {
                        db.put(
                            format!("t{t}-k{i}").as_bytes(),
                            format!("v{t}-{i}").as_bytes(),
                        )
                        .unwrap();
                        i += 1;
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }

    let commits = db.group_commits_for_test();
    for t in 0..THREADS {
        for i in 0..KEYS {
            let got = db.get(format!("t{t}-k{i}").as_bytes()).unwrap();
            assert_eq!(
                got,
                Some(format!("v{t}-{i}").into_bytes()),
                "live t{t} k{i}"
            );
        }
    }
    drop(db);

    let mut db = Db::open(&dir).unwrap();
    for t in 0..THREADS {
        for i in 0..KEYS {
            let got = db.get(format!("t{t}-k{i}").as_bytes()).unwrap();
            assert_eq!(
                got,
                Some(format!("v{t}-{i}").into_bytes()),
                "after reopen t{t} k{i}"
            );
        }
    }
    eprintln!(
        "{name}: {} writer calls committed with {commits} WAL fsyncs",
        THREADS * (KEYS - 2 * (KEYS / 10))
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_writes_are_all_durable() {
    // Large threshold: isolates the WAL path.
    with_timeout("durable_no_flush", || {
        concurrent_durability("durable_no_flush", Some(64 << 20))
    });
}

#[test]
fn concurrent_writes_are_all_durable_with_flushes_and_compaction() {
    // 4 KiB threshold: flushes and compactions happen inside groups.
    with_timeout("durable_flush", || {
        concurrent_durability("durable_flush", Some(4096))
    });
}

/// One write to a shared key, with when it started and when it was acknowledged.
struct SharedOp {
    value: Option<Vec<u8>>, // None = delete
    start: Instant,
    ack: Instant,
}

/// The final state of a shared key must be the result of some write W such
/// that no other write to that key STARTED after W was acknowledged (such a
/// write is ordered after W, so it must win). Writes that overlap in time may
/// land in either order.
fn check_shared_key(key: &str, final_value: &Option<Vec<u8>>, ops: &[SharedOp]) {
    if ops.is_empty() {
        assert_eq!(final_value, &None, "{key} was never written");
        return;
    }
    let ok = ops
        .iter()
        .filter(|c| &c.value == final_value)
        .any(|c| !ops.iter().any(|o| o.start > c.ack));
    assert!(
        ok,
        "{key}: final value {final_value:?} violates acknowledgment order"
    );
}

#[test]
fn concurrent_mixed_ops_respect_acknowledgment_order() {
    with_timeout("mixed", || {
        const THREADS: usize = 8;
        const OPS: usize = 150;
        const OWN_KEYS: u64 = 5;
        const SHARED_KEYS: u64 = 4;
        let dir = temp_dir("mixed");
        let db = SharedDb::open(&dir).unwrap();
        db.set_flush_threshold_for_test(2048); // flushes during the run

        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let db = db.clone();
                thread::spawn(move || {
                    let mut rng = Lcg(t as u64 + 1);
                    // Own keys: only this thread writes them, so order is total.
                    let mut own: BTreeMap<String, Option<Vec<u8>>> = BTreeMap::new();
                    let mut shared: HashMap<String, Vec<SharedOp>> = HashMap::new();

                    for i in 0..OPS {
                        let mut batch = WriteBatch::new();
                        let mut own_effects = Vec::new();
                        let mut shared_effects: Vec<(String, Option<Vec<u8>>)> = Vec::new();
                        let n_ops = if rng.next(4) == 0 { 2 + rng.next(3) } else { 1 };
                        for j in 0..n_ops {
                            let is_shared = rng.next(2) == 0;
                            let key = if is_shared {
                                format!("shared{}", rng.next(SHARED_KEYS))
                            } else {
                                format!("own{t}-{}", rng.next(OWN_KEYS))
                            };
                            let value = if rng.next(3) == 0 {
                                batch.delete(key.as_bytes());
                                None
                            } else {
                                let v = format!("t{t}-i{i}-j{j}").into_bytes();
                                batch.put(key.as_bytes(), &v);
                                Some(v)
                            };
                            if is_shared {
                                shared_effects.push((key, value));
                            } else {
                                own_effects.push((key, value));
                            }
                        }

                        let start = Instant::now();
                        if batch.len() == 1 {
                            // Exercise put/delete too, not only write_batch.
                            match (own_effects.first().or(shared_effects.first())).unwrap() {
                                (k, Some(v)) => db.put(k.as_bytes(), v).unwrap(),
                                (k, None) => db.delete(k.as_bytes()).unwrap(),
                            }
                        } else {
                            db.write_batch(batch).unwrap();
                        }
                        let ack = Instant::now();

                        for (k, v) in own_effects {
                            own.insert(k, v); // later op in the batch wins
                        }
                        // Within a batch only the LAST op on a key can be its
                        // final state, so record only that one.
                        let mut last: HashMap<String, Option<Vec<u8>>> = HashMap::new();
                        for (k, v) in shared_effects {
                            last.insert(k, v);
                        }
                        for (k, value) in last {
                            shared
                                .entry(k)
                                .or_default()
                                .push(SharedOp { value, start, ack });
                        }
                    }
                    (own, shared)
                })
            })
            .collect();

        let mut own_model: BTreeMap<String, Option<Vec<u8>>> = BTreeMap::new();
        let mut shared_ops: HashMap<String, Vec<SharedOp>> = HashMap::new();
        for h in handles {
            let (own, shared) = h.join().unwrap();
            own_model.extend(own);
            for (k, ops) in shared {
                shared_ops.entry(k).or_default().extend(ops);
            }
        }

        let check = |get: &mut dyn FnMut(&[u8]) -> Option<Vec<u8>>, phase: &str| {
            for (k, v) in &own_model {
                assert_eq!(&get(k.as_bytes()), v, "{phase}: own key {k}");
            }
            for s in 0..SHARED_KEYS {
                let key = format!("shared{s}");
                let ops = shared_ops.get(&key).map(|v| v.as_slice()).unwrap_or(&[]);
                check_shared_key(&key, &get(key.as_bytes()), ops);
            }
        };

        check(&mut |k| db.get(k).unwrap(), "live");
        drop(db);
        let mut reopened = Db::open(&dir).unwrap();
        check(&mut |k| reopened.get(k).unwrap(), "after reopen");
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[test]
fn injected_fsync_failure_reaches_every_writer_in_the_group() {
    with_timeout("fsync_failure", || {
        const FOLLOWERS: usize = 6;
        let dir = temp_dir("fsync_failure");
        let db = SharedDb::open(&dir).unwrap();
        db.put(b"before", b"1").unwrap();

        // Writer A becomes leader, commits successfully, then parks while
        // still holding leadership, so the next writers all queue behind it.
        db.hold_after_next_wal_sync_for_test();
        let a = {
            let db = db.clone();
            thread::spawn(move || db.put(b"a", b"1"))
        };
        assert!(
            db.wait_for_wal_hold_for_test(TIMEOUT),
            "leader A never parked"
        );

        let followers: Vec<_> = (0..FOLLOWERS)
            .map(|i| {
                let db = db.clone();
                thread::spawn(move || db.put(format!("b{i}").as_bytes(), b"1"))
            })
            .collect();
        wait_until("followers to queue", || {
            db.queued_writers_for_test() == 1 + FOLLOWERS
        });

        // The next group (all six followers) will have its fsync fail.
        db.fail_next_wal_sync_for_test();
        db.release_wal_hold_for_test();

        a.join().unwrap().expect("A committed before the failure");
        for (i, h) in followers.into_iter().enumerate() {
            let err = h
                .join()
                .unwrap()
                .expect_err("every group member must get the error");
            assert!(
                err.to_string().contains("injected fsync failure"),
                "follower {i} got the wrong error: {err}"
            );
        }

        // The database is poisoned for writes; reads still work.
        let err = db
            .put(b"after", b"1")
            .expect_err("writes after a WAL failure must fail");
        assert!(
            err.to_string().contains("poisoned"),
            "unexpected error: {err}"
        );
        assert_eq!(db.get(b"before").unwrap(), Some(b"1".to_vec()));
        assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
        for i in 0..FOLLOWERS {
            // Not acknowledged, so never applied in memory.
            assert_eq!(db.get(format!("b{i}").as_bytes()).unwrap(), None);
        }
        drop(db);

        // Reopening recovers: acknowledged writes are present, writes work again.
        // (The failed group's writes may or may not appear: outcome unknown.)
        let db = SharedDb::open(&dir).unwrap();
        assert_eq!(db.get(b"before").unwrap(), Some(b"1".to_vec()));
        assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
        db.put(b"after", b"2").unwrap();
        assert_eq!(db.get(b"after").unwrap(), Some(b"2".to_vec()));
        let _ = std::fs::remove_dir_all(&dir);
    });
}
