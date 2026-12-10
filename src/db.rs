//! The database: owns the WAl adn memtable, routes all writes WAL-first,
//! and rebuilds in-memory state by replaying the WAL on open.

use crate::batch::WriteBatch;
use crate::error::Result;
use crate::manifest::{Manifest, SstEntry, fsync_dir};
use crate::memtable::MemTable;
use crate::record::{Kind, Record};
use crate::sstable::{self, SSTable};
use crate::wal::{Wal, WalWriter};
use std::fs;
use std::path::{Path, PathBuf};

// Flush when the memtable exceeds this many bytes.
const DEFAULT_FLUSH_THRESHOLD: usize = 1024; // Intentionally small for testing.
const COMPACTION_TRIGGER: usize = 4;

pub struct Db {
    dir: PathBuf,
    wal: Wal,
    memtable: MemTable,
    sstables: Vec<SSTable>,
    manifest: Manifest,
    next_seq: u64,
    next_sst_number: u64,
    flush_threshold: usize,
}

impl Db {
    /// Open a database directory, recovering to the exact committed pre-crash state.
    ///
    /// Recovery procedure (order matters):
    ///   1. Load the MANIFEST — the authoritative set of live SSTables and the
    ///      sequence/SSTable counters as of the last flush. A missing manifest
    ///      means a brand-new database.
    ///   2. Open exactly the SSTables the manifest names (oldest -> newest).
    ///      Files on disk that the manifest does not list are NOT trusted.
    ///   3. Replay the WAL on top. Its records are newer than any SSTable and
    ///      advance the sequence counter past all recovered data. A torn tail
    ///      (crash mid-append) is ignored and truncated away.
    ///   4. Delete crash litter (orphan .tmp files, .sst files not in the manifest)
    ///      — only now, once the live set is known.
    pub fn open<P: AsRef<Path>>(dir: P) -> Result<Db> {
        let dir = dir.as_ref().to_path_buf();
        // A newly created directory (or file) is only durable once the
        // directory containing its entry is fsynced. Without this, a crash
        // soon after creating a database could lose the directory or the WAL
        // file, and with it writes that were acknowledged.
        let dir_existed = dir.exists();
        fs::create_dir_all(&dir)?;
        if !dir_existed {
            fsync_dir(&dir)?; // the new directory's entry in its parent
        }

        let manifest = Manifest::load(manifest_path(&dir))?;

        let mut sstables = Vec::new();
        for entry in &manifest.ssts {
            let sst = SSTable::open(sst_path(&dir, entry.number))?;
            sstables.push(sst);
        }

        let mut next_seq = manifest.next_seq;
        let next_sst_number = manifest.next_sst;

        let wal_existed = wal_path(&dir).exists();
        let mut wal = Wal::open(wal_path(&dir))?;
        if !wal_existed {
            fsync_dir(&wal_path(&dir))?; // the new wal.log's entry in `dir`
        }
        let mut memtable = MemTable::new();
        // recover() also truncates a torn tail, so new writes follow the last
        // intact entry instead of the torn bytes.
        for record in wal.recover()? {
            next_seq = next_seq.max(record.seq + 1);
            memtable.apply(record);
        }

        cleanup_orphans(&dir, &manifest.ssts)?;

        Ok(Db {
            dir,
            wal,
            memtable,
            sstables,
            next_seq,
            next_sst_number,
            manifest,
            flush_threshold: DEFAULT_FLUSH_THRESHOLD,
        })
    }

    fn flush(&mut self) -> Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }

        let num = self.next_sst_number;
        let path = sst_path(&self.dir, num);

        // SSTable Durable
        sstable::write_from_memtable(&path, &self.memtable)?;
        let sst = SSTable::open(&path)?;
        let max_seq = sst.max_seq();
        self.sstables.push(sst);
        self.next_sst_number += 1;

        // Recording in Manifest
        self.manifest.ssts.push(SstEntry {
            number: num,
            max_seq,
        });
        self.manifest.next_sst = self.next_sst_number;
        self.manifest.next_seq = self.next_seq;
        self.manifest.save(manifest_path(&self.dir))?;

        self.wal.reset()?;
        self.memtable = MemTable::new();

        if self.sstables.len() > COMPACTION_TRIGGER {
            self.compact()?;
        }

        Ok(())
    }

    fn compact(&mut self) -> Result<()> {
        if self.sstables.len() < 2 {
            return Ok(()); // Nothing to merge
        }

        let mut inputs: Vec<Vec<Record>> = Vec::new();
        for sst in self.sstables.iter_mut() {
            inputs.push(sst.records()?);
        }

        let merged = crate::compaction::merge(inputs, true);

        let old_numbers: Vec<u64> = self.manifest.ssts.iter().map(|e| e.number).collect();
        let new_num = self.next_sst_number;
        let new_path = sst_path(&self.dir, new_num);
        sstable::write_records(&new_path, &merged)?;
        let new_sst = SSTable::open(&new_path)?;
        let new_max_seq = new_sst.max_seq();
        self.next_sst_number += 1;

        self.manifest.ssts = vec![SstEntry {
            number: new_num,
            max_seq: new_max_seq,
        }];
        self.manifest.next_sst = self.next_sst_number;
        self.manifest.next_seq = self.next_seq;
        self.manifest.save(manifest_path(&self.dir))?;

        self.sstables = vec![new_sst];

        for num in old_numbers {
            let _ = std::fs::remove_file(sst_path(&self.dir, num));
        }

        Ok(())
    }

    /// Single put: a one-operation batch, so there is exactly one write path.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.write_batch(batch)
    }

    /// Single delete: a one-operation batch (writes a tombstone).
    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.delete(key);
        self.write_batch(batch)
    }

    /// Atomically and durably apply every operation in `batch`, in order.
    ///
    /// The whole batch is written to the WAL as one checksummed frame and
    /// made durable with ONE fsync; only then is it applied to the memtable.
    /// Operations get contiguous sequence numbers, so a later operation on
    /// the same key wins. After a crash, recovery replays all of the batch or
    /// none of it. An empty batch is a no-op and does not touch the disk.
    pub fn write_batch(&mut self, batch: WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        // A group of one: the same helpers the group commit leader uses.
        let (first_seq, frames) = self.prepare_group(std::slice::from_ref(&batch))?;
        self.wal.append_frame(&frames)?;
        self.apply_group(vec![batch], first_seq);
        self.maybe_flush()
    }

    // ---- Commit helpers shared by write_batch and SharedDb's group commit ----

    /// Encode `batches` as consecutive WAL frames with contiguous sequence
    /// numbers, in order, and reserve those numbers. Returns the first seq and
    /// the concatenated frames.
    ///
    /// Encoding (which validates sizes) finishes before any number is reserved.
    /// Numbers are reserved before the WAL write: if the write or fsync then
    /// fails, its bytes may still reach disk and be replayed later, and burning
    /// the numbers guarantees they are never reused for a different write.
    pub(crate) fn prepare_group(&mut self, batches: &[WriteBatch]) -> Result<(u64, Vec<u8>)> {
        let first_seq = self.next_seq;
        let mut seq = first_seq;
        let mut frames = Vec::new();
        for batch in batches {
            frames.extend_from_slice(&batch.encode_frame(seq)?);
            seq += batch.len() as u64;
        }
        self.next_seq = seq;
        Ok((first_seq, frames))
    }

    /// Apply durably committed batches to the memtable, in the same order and
    /// with the same sequence numbers `prepare_group` gave them.
    pub(crate) fn apply_group(&mut self, batches: Vec<WriteBatch>, first_seq: u64) {
        let mut seq = first_seq;
        for batch in batches {
            let n = batch.len() as u64;
            for record in batch.into_records(seq) {
                self.memtable.apply(record);
            }
            seq += n;
        }
    }

    /// Flush if the memtable has reached the threshold.
    pub(crate) fn maybe_flush(&mut self) -> Result<()> {
        if self.memtable.approx_size_bytes() >= self.flush_threshold {
            self.flush()?;
        }
        Ok(())
    }

    /// A second append handle to this database's WAL (see `Wal::try_clone_writer`).
    pub(crate) fn wal_writer(&self) -> Result<WalWriter> {
        self.wal.try_clone_writer()
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some((kind, value)) = self.memtable.lookup(key) {
            return Ok(match kind {
                Kind::Put => Some(value),
                Kind::Tombstone => None,
            });
        }

        for sst in self.sstables.iter_mut().rev() {
            if let Some(record) = sst.get(key)? {
                return Ok(match record.kind {
                    Kind::Put => Some(record.value),
                    Kind::Tombstone => None,
                });
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    fn sstables_contains_number(&self, num: u64) -> bool {
        self.manifest.ssts.iter().any(|e| e.number == num)
    }

    /// Test/tuning hook: set the memtable flush threshold in bytes.
    /// Exposed so tests can force frequent flushes and compaction.
    pub fn set_flush_threshold_for_test(&mut self, bytes: usize) {
        self.flush_threshold = bytes;
    }
}

fn wal_path(dir: &Path) -> PathBuf {
    dir.join("wal.log")
}

fn sst_path(dir: &Path, num: u64) -> PathBuf {
    dir.join(format!("{:06}.sst", num))
}

fn manifest_path(dir: &Path) -> PathBuf {
    dir.join("MANIFEST")
}

fn parse_sst_number(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".sst")?;
    stem.parse::<u64>().ok()
}

/// Remove crash litter
fn cleanup_orphans(dir: &Path, live: &[SstEntry]) -> Result<()> {
    let live_numbers: std::collections::HashSet<u64> = live.iter().map(|e| e.number).collect();

    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();

        let is_orphan = if name.ends_with(".tmp") {
            true // any temp file is leftover from an interrupted atomic write
        } else if let Some(num) = parse_sst_number(&name) {
            !live_numbers.contains(&num) // an .sst not in the manifest
        } else {
            false
        };

        if is_orphan {
            let _ = fs::remove_file(entry.path());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("storagekv_db_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        p
    }

    #[test]
    fn put_get_delete() {
        let dir = temp_dir("put_get_delete");
        let mut db = Db::open(&dir).unwrap();
        db.put(b"name", b"alice").unwrap();
        assert_eq!(db.get(b"name").unwrap(), Some(b"alice".to_vec()));
        db.put(b"name", b"alicia").unwrap();
        assert_eq!(db.get(b"name").unwrap(), Some(b"alicia".to_vec()));
        db.delete(b"name").unwrap();
        assert_eq!(db.get(b"name").unwrap(), None);
        assert_eq!(db.get(b"never").unwrap(), None);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn survives_reopen_memtable_only() {
        let dir = temp_dir("reopen_mem");
        {
            let mut db = Db::open(&dir).unwrap();
            db.put(b"a", b"1").unwrap();
            db.put(b"a", b"11").unwrap();
            db.delete(b"b").unwrap();
        }
        let mut db = Db::open(&dir).unwrap();
        assert_eq!(db.get(b"a").unwrap(), Some(b"11".to_vec()));
        assert_eq!(db.get(b"b").unwrap(), None);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn flush_happens_and_data_is_readable_from_sstable() {
        let dir = temp_dir("flush");
        let mut db = Db::open(&dir).unwrap();
        db.flush_threshold = 256; // force early flushes

        // Write enough distinct keys to trigger at least one flush.
        for i in 0..100u64 {
            let k = format!("key{:04}", i);
            db.put(k.as_bytes(), format!("val{}", i).as_bytes())
                .unwrap();
        }
        // At least one SSTable should now exist on disk.
        let sst_count = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| parse_sst_number(&e.unwrap().file_name().to_string_lossy()))
            .count();
        assert!(sst_count >= 1, "expected at least one flushed SSTable");

        // Every key still reads correctly, whether it's in an SSTable or the memtable.
        for i in 0..100u64 {
            let k = format!("key{:04}", i);
            assert_eq!(
                db.get(k.as_bytes()).unwrap(),
                Some(format!("val{}", i).into_bytes())
            );
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn survives_reopen_after_flush() {
        let dir = temp_dir("reopen_flush");
        {
            let mut db = Db::open(&dir).unwrap();
            db.flush_threshold = 256;
            for i in 0..100u64 {
                let k = format!("key{:04}", i);
                db.put(k.as_bytes(), format!("v{}", i).as_bytes()).unwrap();
            }
            db.delete(b"key0005").unwrap();
        } // drop == crash; data lives across SSTables + WAL

        let mut db = Db::open(&dir).unwrap();
        assert_eq!(db.get(b"key0000").unwrap(), Some(b"v0".to_vec()));
        assert_eq!(db.get(b"key0099").unwrap(), Some(b"v99".to_vec()));
        assert_eq!(db.get(b"key0005").unwrap(), None); // delete survived across layers
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn newer_sstable_shadows_older() {
        let dir = temp_dir("shadow");
        let mut db = Db::open(&dir).unwrap();
        db.flush_threshold = 1; // flush after essentially every write

        db.put(b"k", b"old").unwrap(); // -> SSTable 1
        db.put(b"k", b"new").unwrap(); // -> SSTable 2 (newer)
        assert_eq!(db.get(b"k").unwrap(), Some(b"new".to_vec())); // newest wins

        db.delete(b"k").unwrap(); // tombstone -> SSTable 3
        assert_eq!(db.get(b"k").unwrap(), None); // newest layer shadows both
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn stray_sstable_not_in_manifest_is_ignored() {
        let dir = temp_dir("stray");
        {
            let mut db = Db::open(&dir).unwrap();
            db.flush_threshold = 256;
            for i in 0..50u64 {
                db.put(format!("key{:04}", i).as_bytes(), b"v").unwrap();
            }
        }
        // Plant a stray SSTable at a number the manifest will never reference.
        // Contents don't matter: recovery must ignore it because it's not in the manifest.
        let stray = sst_path(&dir, 999999);
        std::fs::write(&stray, b"not a real sstable").unwrap();

        let db = Db::open(&dir).unwrap();
        assert!(
            !db.sstables_contains_number(999999),
            "stray SSTable must not be loaded"
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn recovery_deletes_orphan_files() {
        let dir = temp_dir("cleanup");
        {
            let mut db = Db::open(&dir).unwrap();
            db.flush_threshold = 256;
            for i in 0..50u64 {
                db.put(format!("key{:04}", i).as_bytes(), b"v").unwrap();
            }
        }
        // Plant crash litter at numbers/paths the manifest never references.
        let stray_sst = sst_path(&dir, 999999);
        std::fs::write(&stray_sst, b"garbage").unwrap();
        let stray_tmp = dir.join("000123.sst.tmp");
        std::fs::write(&stray_tmp, b"garbage").unwrap();

        let _db = Db::open(&dir).unwrap();
        assert!(!stray_sst.exists(), "orphan .sst should be deleted");
        assert!(!stray_tmp.exists(), "orphan .tmp should be deleted");

        // A manifest-listed SSTable must survive — check whichever number the manifest holds now.
        let live = _db.manifest.ssts.first().map(|e| e.number);
        if let Some(num) = live {
            assert!(
                sst_path(&dir, num).exists(),
                "live SSTable must not be deleted"
            );
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn compaction_reduces_sstable_count_and_preserves_data() {
        let dir = temp_dir("compact");
        let mut db = Db::open(&dir).unwrap();
        db.flush_threshold = 128; // many small flushes -> triggers compaction

        // Write enough to flush several times and cross the compaction trigger.
        for i in 0..300u64 {
            db.put(format!("key{:04}", i).as_bytes(), b"v1").unwrap();
        }
        // Overwrite a subset (creates shadowed old versions to be reclaimed).
        for i in 0..50u64 {
            db.put(format!("key{:04}", i).as_bytes(), b"v2").unwrap();
        }
        // Delete a subset (creates tombstones to be dropped).
        for i in 50..80u64 {
            db.delete(format!("key{:04}", i).as_bytes()).unwrap();
        }
        db.compact().unwrap(); // force a final compaction

        // After compacting all tables, there should be exactly one.
        assert_eq!(db.sstables.len(), 1, "all tables should merge into one");

        // Correctness preserved across the merge:
        assert_eq!(db.get(b"key0000").unwrap(), Some(b"v2".to_vec())); // overwritten
        assert_eq!(db.get(b"key0100").unwrap(), Some(b"v1".to_vec())); // untouched
        assert_eq!(db.get(b"key0060").unwrap(), None); // deleted, tombstone dropped
        assert_eq!(db.get(b"key0299").unwrap(), Some(b"v1".to_vec())); // last key
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn crash_after_new_table_before_manifest_swap_recovers() {
        // Window (a): the merged table exists on disk, but the manifest was never
        // updated to reference it (crash before manifest.save). Recovery must fall
        // back to the OLD tables the manifest still names, lose nothing, and treat
        // the new table as orphan litter.
        let dir = temp_dir("crash_pre_manifest");
        {
            let mut db = Db::open(&dir).unwrap();
            db.flush_threshold = 128;
            for i in 0..200u64 {
                db.put(format!("key{:04}", i).as_bytes(), b"v1").unwrap();
            }
            // Do NOT compact. Manifest currently names several small tables.
        }

        // Simulate the crash-window litter: a plausible new merged table at the next
        // number, which the manifest does not reference.
        let orphan_new = sst_path(&dir, 999999);
        std::fs::write(&orphan_new, b"partial merged table (not in manifest)").unwrap();

        // Recover: must ignore the orphan and read all data from the real tables.
        let mut db = Db::open(&dir).unwrap();
        for i in 0..200u64 {
            assert_eq!(
                db.get(format!("key{:04}", i).as_bytes()).unwrap(),
                Some(b"v1".to_vec())
            );
        }
        assert!(
            !orphan_new.exists(),
            "orphan merged table should be cleaned up"
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn crash_after_manifest_swap_before_old_delete_recovers() {
        // Window (b): compaction completed the manifest swap (new table is now
        // authoritative) but crashed before deleting the old files. Recovery must
        // use the new table, read everything, and clean up the leftover old files.
        let dir = temp_dir("crash_post_manifest");
        let mut db = Db::open(&dir).unwrap();
        db.flush_threshold = 128;
        for i in 0..200u64 {
            db.put(format!("key{:04}", i).as_bytes(), b"v1").unwrap();
        }
        db.compact().unwrap(); // completes fully: new table + manifest + delete old

        // Simulate a leftover old file that a crash would have prevented deleting:
        // plant a stray .sst not referenced by the (post-compaction) manifest.
        let leftover_old = sst_path(&dir, 999998);
        std::fs::write(&leftover_old, b"old table that should have been deleted").unwrap();
        drop(db); // "crash"

        let mut db = Db::open(&dir).unwrap();
        for i in 0..200u64 {
            assert_eq!(
                db.get(format!("key{:04}", i).as_bytes()).unwrap(),
                Some(b"v1".to_vec())
            );
        }
        assert!(
            !leftover_old.exists(),
            "leftover old table should be cleaned up"
        );
        assert_eq!(db.sstables.len(), 1, "exactly the merged table remains");
        fs::remove_dir_all(&dir).unwrap();
    }

    // ---- WriteBatch ----

    fn wal_len(dir: &Path) -> u64 {
        fs::metadata(wal_path(dir)).unwrap().len()
    }

    #[test]
    fn batch_ops_are_visible_after_write() {
        let dir = temp_dir("batch_visible");
        let mut db = Db::open(&dir).unwrap();
        db.put(b"gone", b"x").unwrap();

        let mut batch = WriteBatch::new();
        batch.put(b"a", b"1").put(b"b", b"2").delete(b"gone");
        let syncs_before = db.wal.sync_count();
        db.write_batch(batch).unwrap();

        assert_eq!(
            db.wal.sync_count() - syncs_before,
            1,
            "a batch costs exactly one fsync"
        );
        assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(db.get(b"gone").unwrap(), None);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn batch_later_op_on_same_key_wins() {
        let dir = temp_dir("batch_order");
        {
            let mut db = Db::open(&dir).unwrap();
            let mut batch = WriteBatch::new();
            batch
                .put(b"a", b"1")
                .put(b"a", b"2") // overwrite within batch
                .put(b"b", b"1")
                .delete(b"b") // put then delete
                .delete(b"c")
                .put(b"c", b"3"); // delete then put
            db.write_batch(batch).unwrap();

            assert_eq!(db.get(b"a").unwrap(), Some(b"2".to_vec()));
            assert_eq!(db.get(b"b").unwrap(), None);
            assert_eq!(db.get(b"c").unwrap(), Some(b"3".to_vec()));
        }
        // Same answers after recovery replays the batch frame.
        let mut db = Db::open(&dir).unwrap();
        assert_eq!(db.get(b"a").unwrap(), Some(b"2".to_vec()));
        assert_eq!(db.get(b"b").unwrap(), None);
        assert_eq!(db.get(b"c").unwrap(), Some(b"3".to_vec()));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn empty_batch_is_a_noop_without_fsync() {
        let dir = temp_dir("batch_empty");
        let mut db = Db::open(&dir).unwrap();
        db.put(b"k", b"v").unwrap();

        let syncs = db.wal.sync_count();
        let len = wal_len(&dir);
        let seq = db.next_seq;
        db.write_batch(WriteBatch::new()).unwrap();

        assert_eq!(db.wal.sync_count(), syncs, "empty batch must not fsync");
        assert_eq!(wal_len(&dir), len, "empty batch must not write to the WAL");
        assert_eq!(
            db.next_seq, seq,
            "empty batch must not consume sequence numbers"
        );
        assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn batch_survives_reopen() {
        let dir = temp_dir("batch_reopen");
        {
            let mut db = Db::open(&dir).unwrap();
            db.put(b"old", b"o").unwrap();
            let mut batch = WriteBatch::new();
            for i in 0..20u64 {
                batch.put(
                    format!("key{:04}", i).as_bytes(),
                    format!("v{i}").as_bytes(),
                );
            }
            batch.delete(b"old");
            db.write_batch(batch).unwrap();
        } // drop == crash

        let mut db = Db::open(&dir).unwrap();
        for i in 0..20u64 {
            assert_eq!(
                db.get(format!("key{:04}", i).as_bytes()).unwrap(),
                Some(format!("v{i}").into_bytes())
            );
        }
        assert_eq!(db.get(b"old").unwrap(), None);
        // Sequence numbers continue past the batch: a new write must shadow it.
        db.put(b"key0000", b"newer").unwrap();
        drop(db);
        let mut db = Db::open(&dir).unwrap();
        assert_eq!(db.get(b"key0000").unwrap(), Some(b"newer".to_vec()));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn batch_checks_flush_threshold_after_applying() {
        let dir = temp_dir("batch_flush");
        let mut db = Db::open(&dir).unwrap();
        db.flush_threshold = 256;
        let mut batch = WriteBatch::new();
        for i in 0..50u64 {
            batch.put(format!("key{:04}", i).as_bytes(), b"value");
        }
        db.write_batch(batch).unwrap();

        // One batch crossed the threshold -> exactly one flush, memtable emptied.
        assert_eq!(db.sstables.len(), 1);
        assert!(db.memtable.is_empty());
        drop(db);
        let mut db = Db::open(&dir).unwrap();
        for i in 0..50u64 {
            assert_eq!(
                db.get(format!("key{:04}", i).as_bytes()).unwrap(),
                Some(b"value".to_vec())
            );
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn torn_batch_entry_applies_none_of_its_ops() {
        // Crash while the batch frame is being written: for EVERY possible cut
        // point inside the frame, recovery must apply none of the batch, while
        // everything committed before it survives.
        let dir = temp_dir("batch_torn");
        let committed_len;
        {
            let mut db = Db::open(&dir).unwrap();
            db.put(b"x", b"before").unwrap();
            db.put(b"y", b"before").unwrap();
            committed_len = wal_len(&dir);

            let mut batch = WriteBatch::new();
            batch
                .put(b"x", b"after")
                .delete(b"y")
                .put(b"new1", b"1")
                .put(b"new2", b"2");
            db.write_batch(batch).unwrap();
        }
        let full = fs::read(wal_path(&dir)).unwrap();
        assert!(full.len() as u64 > committed_len);

        for cut in committed_len as usize..full.len() {
            fs::write(wal_path(&dir), &full[..cut]).unwrap();
            let mut db = Db::open(&dir).unwrap();
            assert_eq!(db.get(b"x").unwrap(), Some(b"before".to_vec()), "cut {cut}");
            assert_eq!(db.get(b"y").unwrap(), Some(b"before".to_vec()), "cut {cut}");
            assert_eq!(db.get(b"new1").unwrap(), None, "cut {cut}");
            assert_eq!(db.get(b"new2").unwrap(), None, "cut {cut}");
        }

        // Control: the intact frame applies all of it.
        fs::write(wal_path(&dir), &full).unwrap();
        let mut db = Db::open(&dir).unwrap();
        assert_eq!(db.get(b"x").unwrap(), Some(b"after".to_vec()));
        assert_eq!(db.get(b"y").unwrap(), None);
        assert_eq!(db.get(b"new2").unwrap(), Some(b"2".to_vec()));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn legacy_single_record_wal_still_recovers() {
        // A WAL written by the old code (one Record frame per write) must
        // still replay, and new batch frames may follow it in the same file.
        let dir = temp_dir("batch_legacy");
        fs::create_dir_all(&dir).unwrap();
        {
            let mut wal = Wal::open(wal_path(&dir)).unwrap();
            let rec = |seq, kind, k: &str, v: &str| Record {
                seq,
                kind,
                key: k.into(),
                value: v.into(),
            };
            wal.append(&rec(1, Kind::Put, "a", "1")).unwrap();
            wal.append(&rec(2, Kind::Put, "b", "2")).unwrap();
            wal.append(&rec(3, Kind::Tombstone, "a", "")).unwrap();
        }
        {
            let mut db = Db::open(&dir).unwrap();
            assert_eq!(db.get(b"a").unwrap(), None);
            assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
            assert_eq!(db.next_seq, 4);
            let mut batch = WriteBatch::new();
            batch.put(b"a", b"again").put(b"c", b"3");
            db.write_batch(batch).unwrap();
        }
        let mut db = Db::open(&dir).unwrap(); // mixed legacy + batch WAL
        assert_eq!(db.get(b"a").unwrap(), Some(b"again".to_vec()));
        assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(db.get(b"c").unwrap(), Some(b"3".to_vec()));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn writes_after_torn_tail_recovery_survive_reopen() {
        // Regression: recovery used to ignore a torn tail without removing it,
        // so the next write landed after the torn bytes and the following
        // open failed with a checksum error. Try every cut inside the last
        // entry, both for an old-format record and for a batch frame.
        for legacy in [true, false] {
            let dir = temp_dir(if legacy {
                "torn_then_write_legacy"
            } else {
                "torn_then_write_batch"
            });
            let committed_len;
            {
                let mut db = Db::open(&dir).unwrap();
                db.put(b"a", b"1").unwrap();
                committed_len = wal_len(&dir);
                if legacy {
                    let seq = db.next_seq;
                    db.wal
                        .append(&Record {
                            seq,
                            kind: Kind::Put,
                            key: b"b".to_vec(),
                            value: b"2".to_vec(),
                        })
                        .unwrap();
                } else {
                    let mut batch = WriteBatch::new();
                    batch.put(b"b", b"2").put(b"b2", b"2");
                    db.write_batch(batch).unwrap();
                }
            }
            let full = fs::read(wal_path(&dir)).unwrap();

            for cut in committed_len as usize..full.len() {
                fs::write(wal_path(&dir), &full[..cut]).unwrap();
                {
                    let mut db = Db::open(&dir).unwrap(); // crash recovery
                    assert_eq!(
                        wal_len(&dir),
                        committed_len,
                        "torn tail truncated (cut {cut})"
                    );
                    db.put(b"c", b"3").unwrap(); // acknowledged after recovery
                }
                let mut db = Db::open(&dir).unwrap(); // must open cleanly
                assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()), "cut {cut}");
                assert_eq!(db.get(b"b").unwrap(), None, "cut {cut}");
                assert_eq!(db.get(b"c").unwrap(), Some(b"3".to_vec()), "cut {cut}");
            }
            fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn open_creates_nested_directories_and_wal_then_reopens() {
        // Exercises the directory fsyncs on a brand-new (nested) database
        // directory and a newly created WAL, then a normal reopen.
        let root = temp_dir("nested_create");
        let dir = root.join("a").join("b");
        {
            let mut db = Db::open(&dir).unwrap();
            assert!(wal_path(&dir).exists());
            db.put(b"k", b"v").unwrap();
        }
        let mut db = Db::open(&dir).unwrap();
        assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
        fs::remove_dir_all(&root).unwrap();
    }
}
