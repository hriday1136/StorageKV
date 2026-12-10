# storagekv

[![CI](https://github.com/hriday1136/StorageKV/actions/workflows/ci.yml/badge.svg)](https://github.com/hriday1136/StorageKV/actions/workflows/ci.yml)

A crash-safe, embedded key-value storage engine built on an **LSM-tree**, written from scratch in Rust with **zero runtime dependencies**.

Every write is durable before it's acknowledged, data outlives memory, and the engine recovers to its exact committed state after a crash at any point — verified by property testing against a reference model across hundreds of randomized operation sequences with interleaved crash-recovery.

## Why this exists

This is a from-scratch implementation of the storage architecture behind RocksDB, LevelDB, and Cassandra, built to understand — and demonstrate understanding of — durability, crash recovery, and the LSM read/write/space tradeoff at the level of the actual on-disk bytes. No storage libraries; the only dependency (`proptest`) is a dev-dependency used for testing and never ships in the engine.

## Architecture

The engine is five components:

- **Write-ahead log (WAL)** — append-only, checksummed. Every mutation is durably logged here (via `fsync`) before it is applied anywhere else, so any acknowledged write survives a crash.
- **Memtable** — an in-memory sorted map (`BTreeMap`) holding recent writes. Flushed to disk when it fills.
- **SSTables** — immutable, sorted on-disk tables with a sparse index and a footer. Reads binary-search the in-memory sparse index, then scan one small block.
- **Manifest** — the authoritative record of which SSTables are live. Recovery trusts the manifest, not the directory listing, so crash litter can't corrupt startup.
- **Compaction** — a k-way merge that collapses SSTables into one, keeping the newest version of each key and reclaiming space from overwritten and deleted keys.

**Write path:** assign sequence number → append to WAL (`fsync`) → apply to memtable → flush to a new SSTable when full → rotate the WAL.

**Read path:** memtable first, then SSTables newest-to-oldest; the first layer holding the key wins, and a tombstone there means "not found."

**Recovery:** load the manifest (checkpoint) → open the SSTables it names → replay the WAL (forward log) on top → garbage-collect any crash litter. This is checkpoint-plus-log recovery, the same architecture as Postgres (checkpoint + WAL) and Raft (snapshot + log).

## Usage

There are two handles over the same on-disk format: `Db` for one thread, and `SharedDb` for many threads with group commit. Both take a `WriteBatch` for atomic multi-key writes.

### `Db` and `WriteBatch`

```rust
use storagekv::batch::WriteBatch;
use storagekv::db::Db;

fn main() -> storagekv::error::Result<()> {
    let mut db = Db::open("data")?; // creates the directory, or recovers it after a crash
    db.put(b"user:1", b"alice")?; // durable (fsynced) before it returns
    db.delete(b"user:2")?;
    assert_eq!(db.get(b"user:1")?, Some(b"alice".to_vec()));

    // Several writes committed atomically, with one fsync.
    let mut batch = WriteBatch::new();
    batch.put(b"user:3", b"carol").put(b"user:4", b"dave").delete(b"user:1");
    db.write_batch(batch)?;
    Ok(())
}
```

A `WriteBatch` is written to the WAL as **one checksummed frame** and made durable with **one `fsync`**, then applied to the memtable:

- **Atomic:** after a crash, recovery replays all of a batch or none of it, never a prefix.
- **Ordered:** operations get consecutive sequence numbers, so a later operation on the same key wins.
- An empty batch is a no-op and does not touch the disk. A batch's encoded size is limited to 64 MiB.
- `put` and `delete` are one-operation batches, so there is a single write path.

### `SharedDb`: concurrent writers with group commit

```rust
use std::thread;
use storagekv::shared::SharedDb;

fn main() -> storagekv::error::Result<()> {
    let db = SharedDb::open("data")?; // cheap to clone; all clones share one database
    let writers: Vec<_> = (0..8)
        .map(|t| {
            let db = db.clone();
            thread::spawn(move || db.put(format!("key{t}").as_bytes(), b"value"))
        })
        .collect();
    for w in writers {
        w.join().unwrap()?; // Ok only once that write is durable
    }
    assert_eq!(db.get(b"key3")?, Some(b"value".to_vec()));
    Ok(())
}
```

`SharedDb` is `Clone + Send + Sync` and has the same `put`, `delete`, `get` and `write_batch` methods, taking `&self`. Concurrent writers queue up; the writer at the front becomes the leader and commits every batch queued behind it with one WAL write and one `fsync`, then wakes the others (leader/follower group commit, as in LevelDB). Design and invariants: [docs/GROUP_COMMIT.md](docs/GROUP_COMMIT.md).

- **Acknowledged means durable:** a write returns `Ok` only after the `fsync` covering it succeeds, and it becomes visible to readers only then.
- **Batches stay atomic** inside a group, and writes are applied in queue order, so a write to a key that starts after another write to it was acknowledged always wins.
- **Reads never wait for an `fsync`:** the leader releases the lock during the WAL write and `fsync`.
- **Errors:** if a commit fails, every writer in that group gets the error, and the outcome is unknown (the write may or may not appear after a reopen). After a WAL write or `fsync` failure the database refuses further writes until it is reopened, because the OS may already have dropped the unsynced data; reads keep working.

Open **one handle per directory**: there is no cross-process lock, so two handles (or processes) writing the same directory could corrupt it. Share one `SharedDb` by cloning it instead.

## Durability and crash-safety

Durability is enforced at the filesystem level, and correctness lives in the **ordering** of operations, not the application logic:

- A write is durable only after `fsync`; a file rename is durable only after the containing directory is `fsync`ed. Both are used deliberately.
- New durable state is always made referenceable *before* old state is discarded ("persist-new-before-discard-old"). This invariant governs every operation that swaps durable state — memtable flush, manifest update, and compaction — so a crash at any point recovers to either the pre- or post-operation state, never a broken hybrid.
- SSTable installs and manifest updates are crash-atomic via write-temp → `fsync` → atomic rename → `fsync` directory.

Crash-safety is tested by enumerating the interruption windows of each multi-step operation and asserting recovery resolves each to a consistent state.

## Correctness testing

- **66 tests**, including unit tests for every component and its crash windows, and concurrency tests for group commit.
- **Property tests** (the correctness centerpiece): the engine is run against a `BTreeMap` reference model over hundreds of randomized sequences of put/delete/get/reopen operations, asserting the two never disagree. A small key alphabet forces frequent overwrite/delete/compaction interactions; interleaved reopens test recovery from arbitrary on-disk states. When a property fails, the framework shrinks it to a minimal reproduction.

## Performance

Measured with `cargo run --release --bin bench` on native Linux (Ubuntu 24.04, Intel Xeon Gold 6148, local ext4 on a SATA SSD RAID1), release build, median of 3 runs after a warm up, from one full session. Writes are 16 byte keys and 100 byte values. This is a shared server, so absolute numbers move between sessions; every speedup below is measured against a baseline from the same session. Method, machine details, raw runs and all sessions are in [BENCHMARKS.md](BENCHMARKS.md).

| | Result |
|---|---|
| Durable `put` (one WAL append + `fsync` each) | 633 writes/s, p50 1.51 ms |
| Cost of durability | durable write p50 is about **10,000x** an in-memory `BTreeMap` insert (151 ns); 6,367x to 10,027x across sessions |
| `WriteBatch`, 256 writes per batch | **103,639 writes/s**, 163.7x the durable `put` rate |
| Group commit, 32 writer threads | **9,075 writes/s**, 14.5x the single thread rate (11.7x to 17.9x across sessions), 16.7 writes per `fsync` |
| `Mutex<Db>` with an `fsync` per write, 32 threads | flat at 628 writes/s; worst wait 15.44 s versus 14.81 ms with group commit |
| Point reads, hits (50,000 random reads, 4 SSTables) | p50 5.84 µs, p99 9.12 µs |
| Point reads, misses (absent keys) | p50 21.90 µs, p99 33.94 µs |

- **Durability costs one `fsync` per commit, not per write.** `fsync` is roughly a fixed cost per call, so batching (`WriteBatch`) and group commit (concurrent writers sharing one `fsync`, see [docs/GROUP_COMMIT.md](docs/GROUP_COMMIT.md)) raise throughput by sharing it. Group commit forms groups of about half the writer count, because one group is always in flight while the next one queues.
- **Reads:** a hit usually needs one block read. A miss reads one block from every SSTable, which is the read amplification that per table Bloom filters would remove.
- **`fsync` versus `fdatasync`:** no measurable difference for the WAL, because every append changes the file size, which both must persist. `fdatasync` was 1.8x faster only when overwriting a preallocated file in place.

## What's next

Deliberately scoped out of the core build, with the architecture designed to accept them:

- **MVCC / snapshot isolation** — the sequence numbers stamped on every record are the foundation; the memtable would become multi-version.
- **Leveled compaction** — bound read/space amplification more tightly than the current size-tiered strategy.
- **Bloom filters per SSTable** — skip tables that definitely lack a key, reducing read amplification.
- **Crash-injection test harness** — subprocess-level kills at instrumented points, a stronger guarantee than the current window-enumeration tests.

## Building and running

```
cargo test # run all tests, including property tests
cargo run --release --bin bench # run the benchmark harness
```

## Design notes

A delete is recorded as a tombstone rather than a physical removal, because the deleted key may still live in an older, immutable SSTable that a delete can't reach in place. During compaction, it is only safe to *drop* a tombstone (and the shadowed values beneath it) when the merge includes the oldest data on disk — otherwise an un-merged older SSTable could still hold a value for that key, and dropping the tombstone would make the deleted key silently reappear. This engine sidesteps the hazard by compacting all tables together, which makes tombstone removal unconditionally safe; the general case is why production engines track the level at which a tombstone becomes droppable.
