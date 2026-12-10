//! Write-Ahead Log: an append-only, fsync-on-append file of encoded records.
//! Every mutation is durably recorded here BEFORE it is applied anywhere else,
//! so a crash can always be recovered by replaying this log.

use crate::batch::read_wal_entry;
use crate::error::Result;
use crate::record::Record;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

pub struct Wal {
    file: File,
    path: PathBuf,
    /// Number of fsyncs issued through this handle. Lets tests assert how many
    /// fsyncs an operation cost (e.g. an empty batch must cost zero).
    syncs: u64,
}

impl Wal {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Wal> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Wal {
            file,
            path,
            syncs: 0,
        })
    }

    // Append one record and make it durable before returning.
    pub fn append(&mut self, record: &Record) -> Result<()> {
        let bytes = record.encode();
        self.file.write_all(&bytes)?; // hand bytes to the OS
        self.file.sync_all()?; // Force them to the physical device (fsync)
        self.syncs += 1;
        Ok(())
    }

    /// Append one pre-encoded frame (e.g. a whole WriteBatch) with a single
    /// write and a single fsync. The frame carries its own checksum, so a
    /// crash part-way through leaves a torn tail that replay ignores.
    pub fn append_frame(&mut self, frame: &[u8]) -> Result<()> {
        self.file.write_all(frame)?;
        self.file.sync_all()?;
        self.syncs += 1;
        Ok(())
    }

    // Replay every valid record from the start of the log, in order.
    // Reads both legacy single-record frames and batch frames; a batch's
    // records are returned only if its entire frame is intact.
    pub fn replay(&self) -> Result<Vec<Record>> {
        Ok(self.replay_with_valid_len()?.0)
    }

    /// Replay for recovery: return every valid record, then cut off any torn
    /// tail so the next append starts right after the last intact entry.
    ///
    /// Without the cut, a new write would be appended AFTER the torn bytes;
    /// on the next replay the torn entry's length field would swallow the new
    /// entry, its checksum would fail, and the database would not open.
    pub fn recover(&mut self) -> Result<Vec<Record>> {
        let (records, valid_len) = self.replay_with_valid_len()?;
        if valid_len < self.file.metadata()?.len() {
            self.file.set_len(valid_len)?; // O_APPEND: later writes land at the new end
            self.file.sync_all()?; // make the truncation durable before any new append
            self.syncs += 1;
        }
        Ok(records)
    }

    /// Records from every intact entry, plus the byte offset where the last
    /// intact entry ends (everything after it is a torn tail).
    fn replay_with_valid_len(&self) -> Result<(Vec<Record>, u64)> {
        let file = File::open(&self.path)?;
        let mut reader = CountingReader {
            inner: BufReader::new(file),
            count: 0,
        };
        let mut records = Vec::new();
        let mut valid_len = 0;
        while let Some(entry) = read_wal_entry(&mut reader)? {
            records.extend(entry);
            valid_len = reader.count;
        }
        Ok((records, valid_len))
    }

    /// Number of fsyncs issued through this handle so far.
    pub fn sync_count(&self) -> u64 {
        self.syncs
    }

    /// A second handle to the same open WAL file, for appending without
    /// holding a `&mut Wal` (used by the group commit leader). The duplicated
    /// descriptor shares the file's O_APPEND state, so appends always land at
    /// the current end, even after `reset` truncates the file.
    pub fn try_clone_writer(&self) -> Result<WalWriter> {
        Ok(WalWriter {
            file: self.file.try_clone()?,
            syncs: AtomicU64::new(0),
            fail_next_sync: AtomicBool::new(false),
            hold: Mutex::new(Hold::Off),
            hold_cv: Condvar::new(),
        })
    }

    pub fn reset(&mut self) -> Result<()> {
        self.file.set_len(0)?;
        self.file.seek(SeekFrom::Start(0))?;
        self.file.sync_all()?;
        self.syncs += 1;
        Ok(())
    }
}

/// Append-only handle to the WAL used by the group commit leader. Only one
/// thread (the current leader) may append at a time; `SharedDb` guarantees it.
pub struct WalWriter {
    file: File,
    syncs: AtomicU64,
    // Test hooks (see SharedDb's *_for_test methods).
    fail_next_sync: AtomicBool,
    hold: Mutex<Hold>,
    hold_cv: Condvar,
}

#[derive(PartialEq)]
enum Hold {
    Off,
    Armed, // hold after the next successful sync
    Held,  // a leader is parked after its sync
}

impl WalWriter {
    /// Write all frames with one write and make them durable with one fsync.
    pub fn append(&self, frames: &[u8]) -> Result<()> {
        (&self.file).write_all(frames)?;
        if self.fail_next_sync.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("injected fsync failure (test hook)").into());
        }
        self.file.sync_all()?;
        self.syncs.fetch_add(1, Ordering::Relaxed);

        // Test hook: park here, after the sync, until released.
        let mut hold = self.hold.lock().unwrap_or_else(|p| p.into_inner());
        if *hold == Hold::Armed {
            *hold = Hold::Held;
            self.hold_cv.notify_all();
            while *hold == Hold::Held {
                hold = self.hold_cv.wait(hold).unwrap_or_else(|p| p.into_inner());
            }
        }
        Ok(())
    }

    /// Number of fsyncs issued through this writer.
    pub fn sync_count(&self) -> u64 {
        self.syncs.load(Ordering::Relaxed)
    }

    pub(crate) fn fail_next_sync(&self) {
        self.fail_next_sync.store(true, Ordering::SeqCst);
    }

    pub(crate) fn hold_after_next_sync(&self) {
        *self.hold.lock().unwrap_or_else(|p| p.into_inner()) = Hold::Armed;
    }

    /// Block until a leader is parked by the hold (or `timeout` passes).
    pub(crate) fn wait_until_held(&self, timeout: Duration) -> bool {
        let hold = self.hold.lock().unwrap_or_else(|p| p.into_inner());
        let (hold, _) = self
            .hold_cv
            .wait_timeout_while(hold, timeout, |h| *h != Hold::Held)
            .unwrap_or_else(|p| p.into_inner());
        *hold == Hold::Held
    }

    pub(crate) fn release_hold(&self) {
        *self.hold.lock().unwrap_or_else(|p| p.into_inner()) = Hold::Off;
        self.hold_cv.notify_all();
    }
}

/// Counts bytes actually consumed by the decoder (it wraps the BufReader, so
/// read-ahead buffering is not counted).
struct CountingReader<R> {
    inner: R,
    count: u64,
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.count += n as u64;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::Kind;
    use std::path::PathBuf;

    // Give each test its own file path so they don't collide when run in parallel.
    fn temp_path(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "storagekv_wal_test_{name}_{}.log",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&p); // start clean
        p
    }

    fn rec(seq: u64, key: &str, val: &str) -> Record {
        Record {
            seq,
            kind: Kind::Put,
            key: key.into(),
            value: val.into(),
        }
    }

    #[test]
    fn append_then_replay() {
        let path = temp_path("append_then_replay");
        let recs = vec![rec(1, "a", "1"), rec(2, "b", "2"), rec(3, "c", "3")];

        {
            let mut wal = Wal::open(&path).unwrap();
            for r in &recs {
                wal.append(r).unwrap();
            }
        } // wal dropped -> file closed

        let wal = Wal::open(&path).unwrap();
        assert_eq!(wal.replay().unwrap(), recs);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn reopen_and_append_is_cumulative() {
        let path = temp_path("reopen");
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&rec(1, "a", "1")).unwrap();
        }
        {
            let mut wal = Wal::open(&path).unwrap(); // reopen appends, not truncates
            wal.append(&rec(2, "b", "2")).unwrap();
        }
        let wal = Wal::open(&path).unwrap();
        assert_eq!(
            wal.replay().unwrap(),
            vec![rec(1, "a", "1"), rec(2, "b", "2")]
        );
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn replay_stops_at_torn_tail() {
        let path = temp_path("torn");
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&rec(1, "a", "1")).unwrap();
            wal.append(&rec(2, "b", "2")).unwrap();
        }
        // Simulate a crash mid-write: chop the last few bytes off the file.
        let data = std::fs::read(&path).unwrap();
        std::fs::write(&path, &data[..data.len() - 3]).unwrap();

        let wal = Wal::open(&path).unwrap();
        // The first record survives; the torn second one is silently dropped.
        assert_eq!(wal.replay().unwrap(), vec![rec(1, "a", "1")]);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn recover_truncates_torn_tail_so_new_appends_are_readable() {
        let path = temp_path("recover_torn");
        let first_len = rec(1, "a", "1").encode().len() as u64;
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&rec(1, "a", "1")).unwrap();
            wal.append(&rec(2, "b", "2")).unwrap();
        }
        let data = std::fs::read(&path).unwrap();
        std::fs::write(&path, &data[..data.len() - 3]).unwrap(); // torn second record

        let mut wal = Wal::open(&path).unwrap();
        assert_eq!(wal.recover().unwrap(), vec![rec(1, "a", "1")]);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            first_len,
            "torn tail removed"
        );
        wal.append(&rec(3, "c", "3")).unwrap();
        drop(wal);

        let wal = Wal::open(&path).unwrap();
        assert_eq!(
            wal.replay().unwrap(),
            vec![rec(1, "a", "1"), rec(3, "c", "3")]
        );
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn recover_leaves_intact_log_untouched() {
        let path = temp_path("recover_intact");
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&rec(1, "a", "1")).unwrap();
        }
        let before = std::fs::read(&path).unwrap();
        let mut wal = Wal::open(&path).unwrap();
        assert_eq!(wal.recover().unwrap(), vec![rec(1, "a", "1")]);
        assert_eq!(wal.sync_count(), 0, "no truncation, no fsync");
        assert_eq!(std::fs::read(&path).unwrap(), before);
        std::fs::remove_file(&path).unwrap();
    }
}
