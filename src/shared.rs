//! SharedDb: a thread-safe handle with group commit.
//!
//! Many threads may write at once. Writers queue up; the writer at the front
//! becomes the leader, commits the batches queued behind it (up to a size cap)
//! with ONE WAL write and ONE fsync, applies them, wakes the other writers in
//! the group (the followers), and hands leadership to the next queued writer.
//! Design and invariants: docs/GROUP_COMMIT.md.
//!
//! Locking: one mutex guards all state. The leader releases it during the WAL
//! write + fsync, so reads and newly arriving writers are not blocked by IO.
//! The WAL itself has no lock: only the current leader may touch it.

use crate::batch::WriteBatch;
use crate::db::Db;
use crate::error::{Error, Result};
use crate::wal::WalWriter;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// Group size cap (bytes of encoded batch payload).
const MAX_GROUP_BYTES: usize = 1024 * 1024;
/// A leader whose own batch is at most this size takes at most this much more,
/// so a small write is not delayed by a large group.
const SMALL_BATCH_BYTES: usize = 128 * 1024;

/// Thread-safe database handle. Cheap to clone; clones share one database.
#[derive(Clone)]
pub struct SharedDb {
    inner: Arc<Inner>,
}

struct Inner {
    state: Mutex<State>,
    wal_writer: WalWriter,
}

struct State {
    db: Db,
    queue: VecDeque<Pending>,
    /// Results handed from a leader to its followers, by writer id.
    done: HashMap<u64, Result<()>>,
    /// Set after a WAL write/fsync failure or a leader panic: every later
    /// write fails until the database is reopened. Reads keep working.
    poisoned: Option<(io::ErrorKind, String)>,
    next_id: u64,
}

struct Pending {
    id: u64,
    batch: Option<WriteBatch>, // taken by the leader that commits it
    size: usize,
    cv: Arc<Condvar>, // this writer's own wake-up signal (used with `state`)
}

impl SharedDb {
    /// Open (and recover) the database at `dir`.
    pub fn open<P: AsRef<Path>>(dir: P) -> Result<SharedDb> {
        let db = Db::open(dir)?;
        let wal_writer = db.wal_writer()?;
        let state = State {
            db,
            queue: VecDeque::new(),
            done: HashMap::new(),
            poisoned: None,
            next_id: 0,
        };
        Ok(SharedDb {
            inner: Arc::new(Inner {
                state: Mutex::new(state),
                wal_writer,
            }),
        })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.write_batch(batch)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.delete(key);
        self.write_batch(batch)
    }

    /// Reads see only durably committed writes, and never half of a batch.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.lock().db.get(key)
    }

    /// Atomically and durably apply `batch`. Returns Ok only after the batch
    /// is on disk (fsync succeeded). On Err the outcome is unknown: the batch
    /// may or may not appear after a reopen.
    pub fn write_batch(&self, batch: WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(()); // no queue, no fsync
        }
        batch.check_size()?; // an oversized batch fails alone, never in a group

        let cv = Arc::new(Condvar::new());
        let mut st = self.lock();
        if let Some(p) = &st.poisoned {
            return Err(poison_error(p));
        }
        let id = st.next_id;
        st.next_id += 1;
        let size = batch.payload_len();
        st.queue.push_back(Pending {
            id,
            batch: Some(batch),
            size,
            cv: Arc::clone(&cv),
        });

        loop {
            if let Some(result) = st.done.remove(&id) {
                return result; // a leader committed (or failed) my batch
            }
            if st.queue.front().map(|p| p.id) == Some(id) {
                break; // I am the leader
            }
            st = cv.wait(st).unwrap_or_else(|p| p.into_inner());
        }

        // Leader. If anything below panics, poison the database and fail every
        // queued writer so none of them waits forever, then keep unwinding.
        match panic::catch_unwind(AssertUnwindSafe(|| self.lead(st))) {
            Ok(result) => result,
            Err(payload) => {
                let mut st = self.lock();
                let msg = "a group commit leader panicked".to_string();
                st.poisoned.get_or_insert((io::ErrorKind::Other, msg));
                fail_all_queued(&mut st);
                drop(st);
                panic::resume_unwind(payload)
            }
        }
    }

    /// Commit one group. Called with the lock held, by the writer at the
    /// front of the queue.
    fn lead(&self, mut st: MutexGuard<'_, State>) -> Result<()> {
        // 1. Choose the group: a FIFO prefix of the queue, within the cap.
        let lead_size = st.queue[0].size;
        let cap = if lead_size <= SMALL_BATCH_BYTES {
            lead_size + SMALL_BATCH_BYTES
        } else {
            MAX_GROUP_BYTES
        };
        let mut total = 0;
        let mut n = 0;
        for p in &st.queue {
            if n > 0 && total + p.size > cap {
                break;
            }
            total += p.size;
            n += 1;
        }
        let batches: Vec<WriteBatch> = st
            .queue
            .iter_mut()
            .take(n)
            .map(|p| p.batch.take().expect("batch"))
            .collect();

        // 2. Reserve contiguous seqs (queue order) and encode one frame per batch.
        let (first_seq, frames) = match st.db.prepare_group(&batches) {
            Ok(v) => v,
            Err(e) => {
                // Nothing was written. Sizes were checked before queueing, so
                // this is not expected; fail the group without poisoning.
                let followers: Vec<Pending> = st.queue.drain(1..n).collect();
                for f in &followers {
                    st.done.insert(f.id, Err(copy_error(&e)));
                    f.cv.notify_one();
                }
                self.hand_off(&mut st);
                return Err(e);
            }
        };

        // 3. One write + one fsync for the whole group, without the lock.
        drop(st);
        let io_result = self.inner.wal_writer.append(&frames);
        let mut st = self.lock();

        // 4. Publish results. The group is entries 0..n; this leader is entry 0
        //    (nobody else removes entries while a leader is active).
        let followers: Vec<Pending> = st.queue.drain(1..n).collect();
        let flush_result = match &io_result {
            Ok(()) => {
                st.db.apply_group(batches, first_seq); // visible only once durable
                for f in &followers {
                    st.done.insert(f.id, Ok(()));
                    f.cv.notify_one();
                }
                // Flush while still leader: flush truncates the WAL, so no
                // other leader may append until it is finished.
                st.db.maybe_flush()
            }
            Err(e) => {
                for f in &followers {
                    st.done.insert(f.id, Err(copy_error(e)));
                    f.cv.notify_one();
                }
                // Poison, and fail everyone still queued: no further appends
                // after a WAL failure (see docs/GROUP_COMMIT.md, Errors).
                st.poisoned = Some(error_parts(e));
                fail_all_queued_after_leader(&mut st);
                Ok(())
            }
        };

        // 5. Hand leadership to the next queued writer.
        self.hand_off(&mut st);
        drop(st);
        io_result?;
        flush_result
    }

    /// Remove the leader (queue front) and wake the next writer, if any.
    fn hand_off(&self, st: &mut State) {
        st.queue.pop_front();
        if let Some(next) = st.queue.front() {
            next.cv.notify_one();
        }
    }

    /// Lock the state. A poisoned std mutex is recovered rather than
    /// propagated: the only code that mutates state while it could panic is
    /// the leader, and its panic handler poisons the database explicitly.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    // ---- Test and tuning hooks (public so integration tests can use them) ----

    /// Set the memtable flush threshold in bytes.
    pub fn set_flush_threshold_for_test(&self, bytes: usize) {
        self.lock().db.set_flush_threshold_for_test(bytes);
    }

    /// Make the next group commit's fsync fail (after its write).
    pub fn fail_next_wal_sync_for_test(&self) {
        self.inner.wal_writer.fail_next_sync();
    }

    /// Make the next leader park right after its successful fsync, still
    /// holding leadership, until `release_wal_hold_for_test` is called.
    pub fn hold_after_next_wal_sync_for_test(&self) {
        self.inner.wal_writer.hold_after_next_sync();
    }

    /// Wait until a leader is parked by the hold. False on timeout.
    pub fn wait_for_wal_hold_for_test(&self, timeout: Duration) -> bool {
        self.inner.wal_writer.wait_until_held(timeout)
    }

    pub fn release_wal_hold_for_test(&self) {
        self.inner.wal_writer.release_hold();
    }

    /// Number of writers currently queued (including an active leader).
    pub fn queued_writers_for_test(&self) -> usize {
        self.lock().queue.len()
    }

    /// Number of group commit fsyncs so far.
    pub fn group_commits_for_test(&self) -> u64 {
        self.inner.wal_writer.sync_count()
    }
}

/// Fail and wake every queued writer (used after a leader panic).
fn fail_all_queued(st: &mut State) {
    let err = st.poisoned.clone().expect("poisoned");
    for p in st.queue.drain(..) {
        st.done.insert(p.id, Err(poison_error(&err)));
        p.cv.notify_one();
    }
}

/// Fail and wake every queued writer behind the leader (entry 0).
fn fail_all_queued_after_leader(st: &mut State) {
    let err = st.poisoned.clone().expect("poisoned");
    let rest: Vec<Pending> = st.queue.drain(1..).collect();
    for p in rest {
        st.done.insert(p.id, Err(poison_error(&err)));
        p.cv.notify_one();
    }
}

fn error_parts(e: &Error) -> (io::ErrorKind, String) {
    match e {
        Error::Io(io) => (io.kind(), io.to_string()),
        Error::Corruption(msg) => (io::ErrorKind::InvalidData, msg.clone()),
    }
}

/// `Error` is not Clone (io::Error is not), so each follower gets a copy with
/// the same kind and message.
fn copy_error(e: &Error) -> Error {
    match e {
        Error::Io(io) => Error::Io(io::Error::new(io.kind(), io.to_string())),
        Error::Corruption(msg) => Error::Corruption(msg.clone()),
    }
}

fn poison_error((kind, msg): &(io::ErrorKind, String)) -> Error {
    Error::Io(io::Error::new(
        *kind,
        format!("database is poisoned by an earlier WAL failure, reopen to recover: {msg}"),
    ))
}
