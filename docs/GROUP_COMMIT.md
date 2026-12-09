# Group commit design

Status: implemented in `src/shared.rs` (`SharedDb`). Tests: `tests/concurrent.rs`.

Goal: let many threads write concurrently while sharing fsyncs, without
weakening durability or atomicity. Leader/follower writer queue, in the style
of LevelDB.

## Structure

- `SharedDb`: a new `Clone + Send + Sync` handle (`Arc<Inner>`). `Db` keeps its
  single threaded API unchanged.
- `Inner { state: Mutex<State>, wal_writer: WalWriter }`. There is exactly one lock.
- `State { db: Db, queue: VecDeque<Pending>, done: HashMap<id, Result>, poisoned }`.
- `WalWriter`: a `try_clone()` of the WAL file descriptor (shares `O_APPEND`),
  so the leader can write and fsync without holding the lock.
- One commit path: `Db::write_batch` is a group of one, built from the same
  helpers the leader uses (`prepare_group`, `apply_group`, `maybe_flush`).

## Protocol

```
write_batch(batch):
  empty -> return Ok (no fsync); oversized -> Err (alone, never joins a group)
  lock; if poisoned -> Err
  enqueue; wait until (my result is in `done`) or (I am queue front)
  if result: return it                                  // follower
  // leader
  take batches from the queue front, FIFO, up to the cap
  assign contiguous seqs in queue order; encode one frame per batch
  unlock
  write_all(all frames); fsync                          // once for the group
  lock
  ok  -> apply to memtable; followers get Ok
  err -> poison; every writer in the group gets the error
  remove followers, notify them
  flush if memtable is full                             // still leader
  remove self, notify new front                         // hand off leadership
```

Size cap: 1 MiB per group, or leader size + 128 KiB if the leader's batch is
at most 128 KiB, so small writes are not delayed by large groups. No timers: a
group is whatever queued up during the previous fsync, so one thread behaves
exactly like a single `write_batch`.

## Invariants

1. **Ack after durable.** A writer gets `Ok` only after the fsync covering its
   frame succeeds.
2. **Visible implies durable.** Batches are applied to the memtable only after
   fsync, under the lock, so readers never see half a batch or an undurable write.
3. **Per batch atomicity.** Each batch is one checksummed frame. A torn group
   leaves a prefix of whole, unacknowledged batches.
4. **Order.** Seqs follow queue order; a write acknowledged before another
   starts always has the lower seq.
5. **Single WAL user.** Only the current leader touches the WAL, and it keeps
   leadership until any flush (which truncates the WAL) is finished. Because
   the flush also runs under the lock, a new leader could not start its group
   before the flush ends even if handoff came first; the ordering is kept as a
   second line of defense in case flush ever moves outside the lock.

## Errors

- A failed group: every member gets an error; outcome unknown (data may appear
  after reopen). Acknowledged writes are never lost.
- WAL write/fsync failure poisons the DB: further writes fail until reopen;
  reads still work. Reasons: after a failed fsync, Linux may drop dirty pages
  and report the error only once ("fsyncgate"), so a later fsync can succeed
  falsely; and a failed write may leave a partial frame mid-log.
- Flush errors go to the leader only and are not sticky (flush is crash safe
  to retry).
- A panicking leader is handled by a drop guard: poison, fail the group, wake
  the next writer. A poisoned mutex is returned as an error.

## Reads, flush, compaction

- `get` takes the lock and runs the existing read path. It never waits on an
  fsync (the leader releases the lock for IO), only on an apply or a flush.
- The leader flushes inline under the lock, before handing off. Simple and
  keeps today's crash ordering; cost is read/write stalls during flush.

## Deadlock and starvation

- One lock, so no lock ordering cycles. The leader never waits on a condvar.
- All waits are condition loops under the lock (spurious wakeups are harmless);
  every state change that unblocks a writer notifies that writer's condvar.
- FIFO queue and bounded groups: no writer can be overtaken, and no leader does
  unbounded work.

## Testing hooks

Public `*_for_test` methods on `SharedDb`: fail the next WAL fsync, park a
leader after its fsync (so a known set of writers queues into one group), and
read the queue length and fsync count. All concurrent tests run under a
timeout, so a deadlock fails instead of hanging.

## Rejected alternatives

| Alternative | Why not |
|---|---|
| `Mutex<Db>`, fsync per write | Serial fsyncs; throughput capped at one thread. Used as the benchmark baseline. |
| Dedicated WAL thread + channel | Extra thread and a handoff on every write. |
| Timed batching delay | Adds latency when idle. |
| Merge a group into one frame | Group atomicity is not needed; extra copy. |
| `RwLock` for parallel reads | `SSTable::get` needs `&mut` (shared seek); needs positioned reads first. |
| Background flush + immutable memtable | The production answer; needs a second WAL file and recovery changes. Future work. |
