# Benchmarks

All numbers in this file were measured with `cargo run --release --bin bench`.
They are raw measurements, not estimates.

## Test machine

| | |
|---|---|
| OS | Ubuntu 24.04, Linux 7.0.0-43-generic (native Linux) |
| CPU | Intel Xeon Gold 6148 @ 2.40GHz, 80 logical CPUs |
| Filesystem | ext4 on `/tmp` (local), mounted `rw,relatime` |
| Storage | Linux md RAID1 over two SanDisk SD8SB8U5 SATA SSDs (512 GB) |
| Rust | rustc 1.100.1, release profile |

The repository itself lives on an NFS home directory on this machine. Benchmarks
deliberately do **not** run there: every run uses a fresh directory under
`std::env::temp_dir()` (`/tmp`, local ext4), because fsync on NFS is a network
round trip and would not measure the engine.

All numbers below come from the machine above.

## Method

- Release build.
- Each scenario: 1 warm-up run (discarded), then 3 measured runs, each in a
  fresh temp directory. The table reports the median of each metric.
- 10,000 writes, 16 byte keys, 100 byte values, keys written in ascending order.
- Latency is measured per call with `std::time::Instant`.

## Step 0: baseline durable write throughput

Current code: every `put` is one WAL append followed by `sync_all()` (fsync).

| Scenario | Writes/s | p50 latency | p99 latency |
|---|---:|---:|---:|
| Durable put, 64 MiB flush threshold (never flushes) | 616 | 1.50 ms | 4.55 ms |
| Durable put, default 1 KiB flush threshold | 270 | 1.50 ms | 41.28 ms |
| In-memory `BTreeMap` insert (no durability, reference) | 2,083,892 | 236 ns | 425 ns |

Individual runs:

| Scenario | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| Durable, no flush | 616/s, p50 1.50 ms, p99 4.55 ms | 616/s, p50 1.49 ms, p99 4.70 ms | 603/s, p50 1.53 ms, p99 4.51 ms |
| Durable, default threshold | 266/s, p50 1.50 ms, p99 41.28 ms | 270/s, p50 1.49 ms, p99 40.87 ms | 270/s, p50 1.51 ms, p99 41.83 ms |
| In-memory BTreeMap | 1,391,873/s, p50 353 ns, p99 627 ns | 2,083,892/s, p50 236 ns, p99 425 ns | 2,353,116/s, p50 211 ns, p99 400 ns |

Ratios on this machine (from the medians):

- Durable write p50 / in-memory insert p50: **about 6,367x**
- In-memory throughput / durable throughput (no flush): **about 3,382x**

### Reading the numbers

- The **no flush** row isolates the WAL path: about 1.5 ms per write. Each write
  is one 141 byte WAL record, then `sync_all()`. The in-memory reference shows
  the CPU side of a write costs well under a microsecond, so the gap is the
  fsync waiting for the SSDs to report the data as stable. (`write_all` and
  `sync_all` were not timed separately here; Step 6 measures fsync variants.)
- The **default threshold** row has the same p50 (most writes do not flush), but
  the 1 KiB test threshold flushes about every 6 writes. Each flush adds several
  more fsyncs (SSTable, directory, manifest, directory, WAL truncate), and every
  fifth flush compacts all data, so p99 grows to about 41 ms and throughput drops
  by more than half. This threshold is meant for tests, not production.
- Within session 1, the in-memory row varies between runs (211 to 353 ns p50)
  because it is short and sensitive to CPU frequency scaling; the durable rows
  are stable to within about 2%.

### Session 2 (same machine, same code, later the same day)

A second full run, done to verify Step 0. Only the run 3 lines and the median
table were captured for the durable no flush row.

| Scenario | Writes/s | p50 latency | p99 latency |
|---|---:|---:|---:|
| Durable put, 64 MiB flush threshold (never flushes) | 692 | 1.38 ms | 2.02 ms |
| Durable put, default 1 KiB flush threshold | 281 | 1.46 ms | 39.44 ms |
| In-memory `BTreeMap` insert (no durability, reference) | 3,119,982 | 152 ns | 273 ns |

Ratios: durable p50 / in-memory p50 about **9,079x**; in-memory throughput /
durable throughput about **4,512x**.

### Variance between sessions

This is a shared lab server. During session 2, `/proc/pressure/io` reported
other tasks stalled on IO about 17% of the time (5 minute average), so disk
contention from other users is outside our control. Between sessions, durable
throughput moved by about 12% (616 to 692 writes/s) and durable p99 by more
than 2x (4.55 to 2.02 ms). The in-memory reference also moved (236 to 152 ns
p50), which swings the durable/in-memory ratio from about 6,367x to 9,079x.

Consequence for later steps: speedups are only compared between scenarios
measured **in the same bench session**, never across sessions.

## Step 2: WriteBatch

`Db::write_batch` writes a whole batch as one WAL frame with one fsync. Each
scenario writes the same 10,000 puts (16 byte keys, 100 byte values) with the
64 MiB flush threshold (no flushes), grouped into batches of 1, 8, 64 or 256.
Latency is measured **per batch commit** (one `write_batch` call). When 10,000
is not a multiple of the batch size, the last batch is smaller (16 writes for
sizes 64 and 256).

Session 3 (same machine). IO pressure from other users was higher than in
earlier sessions: `/proc/pressure/io` "some" averaged about 31% over the 60
seconds around the run. The baseline was measured in the same session, and the
speedup is computed against it.

Baseline rows from this session:

| Scenario | Writes/s | p50 latency | p99 latency |
|---|---:|---:|---:|
| Durable put, 64 MiB threshold (Step 0 baseline) | 676 | 1.41 ms | 3.14 ms |
| Durable put, default 1 KiB threshold | 296 | 1.34 ms | 37.47 ms |
| In-memory `BTreeMap` insert (reference) | 3,132,521 | 151 ns | 264 ns |

WriteBatch results (medians of 3 runs):

| Batch size | Commits | Writes/s | p50 per commit | p99 per commit | Speedup vs baseline |
|---:|---:|---:|---:|---:|---:|
| 1 | 10,000 | 698 | 1.37 ms | 2.15 ms | 1.0x |
| 8 | 1,250 | 5,172 | 1.47 ms | 2.86 ms | 7.7x |
| 64 | 157 | 35,574 | 1.67 ms | 2.19 ms | 52.7x |
| 256 | 40 | 118,548 | 1.97 ms | 2.48 ms | 175.5x |

Individual runs (writes/s, p50, p99 per commit):

| Batch size | Run 1 | Run 2 | Run 3 |
|---:|---|---|---|
| 1 | 699, 1.37 ms, 1.99 ms | 698, 1.35 ms, 2.38 ms | 691, 1.39 ms, 2.15 ms |
| 8 | 5,172, 1.47 ms, 1.99 ms | 5,266, 1.43 ms, 2.86 ms | 4,699, 1.53 ms, 5.59 ms |
| 64 | 34,180, 1.67 ms, 2.58 ms | 35,574, 1.67 ms, 2.13 ms | 37,744, 1.64 ms, 2.19 ms |
| 256 | 116,063, 2.04 ms, 2.45 ms | 120,026, 1.93 ms, 2.48 ms | 118,548, 1.97 ms, 2.49 ms |

Baseline individual runs: durable put no flush 663 / 680 / 676 writes/s;
default threshold 292 / 304 / 296 writes/s.

### Reading the numbers

- **Batch size 1 matches the baseline** (698 vs 676 writes/s, within run to run
  noise). Since Step 1, `put` is itself a one operation batch, so this is the
  same code path; it confirms the batch frame adds no measurable cost.
- **Throughput scales almost linearly with batch size at first** (7.7x at 8,
  52.7x at 64) because the fsync is a roughly fixed cost per commit, now shared
  by every write in the batch.
- **Scaling flattens at 256** (175.5x, not 256x) because commit latency is not
  perfectly fixed: p50 per commit grows from 1.37 ms (1 write, 145 bytes) to
  1.97 ms (256 writes, about 37 KB). More bytes have to reach the device, and
  encoding and applying 256 operations also costs CPU time (the two parts were
  not timed separately).
- **Throughput versus latency.** Per write, batching is a large win: at size 256
  a commit costs 1.97 ms for 256 writes, about 7.7 µs of commit time per write
  versus 1.37 ms alone. But each individual commit got slower (1.37 ms to
  1.97 ms p50), and the first write placed in a batch also has to wait while the
  rest of the batch is collected before the commit even starts. In this
  benchmark the caller builds the batch itself, so that waiting time is not
  counted here; in a server that collects writes from many clients it would be.
  Bigger batches buy throughput with per request latency.
- **Tail percentiles with few samples.** p99 is taken over the commits of one
  run: 157 commits at size 64 (p99 is the 3rd largest) and 40 commits at size
  256 (p99 is the largest). Treat those p99 values as rough.
- The size 8 runs include one noisy run (p99 5.59 ms); the median is used.

## Step 5: Group commit

N writer threads share one database and write 10,000 puts in total (keys split
evenly; 16 byte keys, 100 byte values, 64 MiB threshold, no flushes). All
threads start together (barrier). Latency is per `put` call.

- **group_commit**: `SharedDb`. Concurrent writers queue; a leader commits the
  queued batches with one WAL write and one fsync (see `docs/GROUP_COMMIT.md`).
- **mutex_db**: the baseline. One `Db` behind a `std::sync::Mutex`; every put
  holds the lock through its own WAL write and fsync, so there is one fsync
  per write and fsyncs run one at a time.

Speedup is writes/s relative to `mutex_db` at 1 thread in the same session.
"writes/fsync" is 10,000 divided by the WAL fsyncs counted during the run.

### Session 5 (with mean and max latency)

Run with `bench group`. IO pressure from other users rose during the run
(`/proc/pressure/io` "some" about 1% at the start, 27% over the last 60 s),
which shows up as spread between the 32 thread group commit runs.

| Threads | Mode | Writes/s | p50 | p99 | Mean | Max | Fsyncs | Writes/fsync | Speedup |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | mutex_db | 791 | 1.17 ms | 1.86 ms | 1.26 ms | 40.26 ms | 10,000 | 1.0 | 1.0x |
| 1 | group_commit | 818 | 1.12 ms | 1.83 ms | 1.22 ms | 26.82 ms | 10,000 | 1.0 | 1.0x |
| 4 | mutex_db | 775 | 1.19 ms | 2.26 ms | 3.23 ms | 9.77 s | 10,000 | 1.0 | 1.0x |
| 4 | group_commit | 1,864 | 2.12 ms | 4.04 ms | 2.06 ms | 17.01 ms | 4,147 | 2.4 | 2.4x |
| 16 | mutex_db | 671 | 1.42 ms | 2.32 ms | 12.92 ms | 13.92 s | 10,000 | 1.0 | 0.8x |
| 16 | group_commit | 4,593 | 3.35 ms | 6.21 ms | 3.34 ms | 16.00 ms | 1,216 | 8.2 | 5.8x |
| 32 | mutex_db | 644 | 1.48 ms | 2.48 ms | 25.55 ms | 14.99 s | 10,000 | 1.0 | 0.8x |
| 32 | group_commit | 9,245 | 3.28 ms | 14.00 ms | 3.40 ms | 16.34 ms | 605 | 16.5 | 11.7x |

Individual runs (writes/s; fsyncs for group commit):

| Threads | mutex_db runs | group_commit runs |
|---:|---|---|
| 1 | 791, 793, 773 | 804, 818, 840 |
| 4 | 773, 775, 846 | 1,735 (4,338), 1,887 (4,147), 1,864 (4,147) |
| 16 | 652, 671, 674 | 4,593 (1,189), 4,488 (1,216), 4,674 (1,221) |
| 32 | 639, 653, 644 | 9,878 (601), 9,245 (609), 8,382 (605) |

### Session 4 (full `bench` run, same day, before mean/max were added)

IO pressure was low during this run (about 2% over 60 s at the end).

| Threads | Mode | Writes/s | p50 | p99 | Fsyncs | Writes/fsync | Speedup |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | mutex_db | 625 | 1.53 ms | 2.21 ms | 10,000 | 1.0 | 1.0x |
| 1 | group_commit | 628 | 1.50 ms | 3.63 ms | 10,000 | 1.0 | 1.0x |
| 4 | mutex_db | 751 | 1.26 ms | 3.23 ms | 10,000 | 1.0 | 1.2x |
| 4 | group_commit | 1,674 | 2.49 ms | 6.80 ms | 4,088 | 2.4 | 2.7x |
| 16 | mutex_db | 756 | 1.27 ms | 1.94 ms | 10,000 | 1.0 | 1.2x |
| 16 | group_commit | 5,735 | 2.68 ms | 5.93 ms | 1,180 | 8.5 | 9.2x |
| 32 | mutex_db | 747 | 1.25 ms | 3.64 ms | 10,000 | 1.0 | 1.2x |
| 32 | group_commit | 11,178 | 2.83 ms | 4.28 ms | 606 | 16.5 | 17.9x |

The same session also re-measured Steps 0 and 2: single thread durable put
626 writes/s (p50 1.52 ms); WriteBatch at sizes 1 / 8 / 64 / 256 gave 634 /
4,669 / 31,601 / 106,543 writes/s (1.0x / 7.5x / 50.5x / 170.2x). These agree
with the Step 0 and Step 2 tables within the session to session variation
already described.

### Reading the numbers

- **Group commit scales with thread count; the mutex baseline does not.**
  At 32 threads group commit reached 11.7x (session 5) and 17.9x (session 4)
  the 1 thread rate. The mutex baseline stays flat (0.8x to 1.2x across the two
  sessions): it always does one fsync per write, one at a time, so extra
  threads only add waiting.
- **Writes per fsync is about half the thread count** (2.4 at 4, 8.2 to 8.5 at
  16, 16.5 at 32, in both sessions). With one fsync in flight at a time, writers
  that finish a commit come back while the *next* group is already in flight,
  so they wait for it and then form the group after it. Two groups alternate,
  each holding about half of the threads. That is also why p50 latency is
  roughly two fsyncs (3.28 ms at 32 threads versus 1.12 ms for one thread).
- **Throughput tracks writes/fsync.** Fsyncs dropped from 10,000 to 605 at
  32 threads (16.5x fewer); throughput rose 11.7x to 17.9x. Session 4 slightly
  beat 16.5x because its multi thread fsyncs were faster than its single
  thread ones (the mutex baseline also gained 1.2x there). Session 5 fell short,
  most likely from slower fsyncs under disk contention from other users and
  larger commits; the parts were not timed separately.
- **The baseline's low p50 hides unfairness.** `std::sync::Mutex` is not fair:
  a thread that releases the lock usually takes it straight back, so one thread
  runs many writes in a row while the others wait. At 32 threads the worst wait
  was 14.99 s in a run of about 15.5 s, and the mean (25.55 ms) is 17x the p50.
  Group commit serves writers in FIFO order: its max is 16.34 ms and its mean
  (3.40 ms) matches Little's law for 32 writers always waiting
  (32 / 9,245 writes/s = 3.46 ms). The mutex mean is about half of that
  estimate (32 / 644 = 49.7 ms) because, under unfair locking, threads finish
  one after another, so on average only about half of them are still waiting.
- **Where scaling stops.** It did not stop within 1 to 32 threads: throughput
  was still roughly proportional to writes/fsync. In this closed loop benchmark
  the group size is limited by the number of writers (about N / 2), not by the
  engine. Step 2 shows the device can absorb far larger commits (256 writes per
  fsync reached 106,543 to 118,548 writes/s from one thread), and the group cap
  (leader size + 128 KiB, about 900 single put batches) is far above 16.5. With
  many more writers, the limits would be the leader's serial work under the lock
  (encoding and applying every batch in the group), larger fsyncs as groups grow,
  and the group cap. Thread counts above 32 were not measured.

## Step 6: `sync_data` (fdatasync) versus `sync_all` (fsync)

Measured with `bench sync`, which uses plain files and no engine code, so the
result is separate from the batching gains. Each case: a fresh file, then
append (or overwrite) a fixed size record and sync after every record.

- **Append** (the WAL pattern): every record grows the file. 145 bytes is one
  `put` frame (10,000 appends); 37,120 bytes is one 256 put batch frame
  (1,000 appends).
- **Overwrite, control case**: the file is first written to full size and
  fsynced, then each 145 byte record overwrites its slot in place, so the file
  size never changes (10,000 writes).

Four back to back sessions; medians of 3 runs each. IO pressure from other
users rose from about 1% to about 40% across them.

| Pattern | Record | Session | sync_all syncs/s (p50) | sync_data syncs/s (p50) | sync_data / sync_all |
|---|---:|---:|---:|---:|---:|
| Append | 145 B | 1 | 665 (1.39 ms) | 652 (1.39 ms) | 0.981 |
| Append | 145 B | 2 | 656 (1.40 ms) | 678 (1.36 ms) | 1.034 |
| Append | 145 B | 3 | 658 (1.40 ms) | 670 (1.40 ms) | 1.018 |
| Append | 145 B | 4 | 680 (1.39 ms) | 667 (1.41 ms) | 0.981 |
| Append | 37,120 B | 1 | 417 (1.88 ms) | 482 (1.80 ms) | 1.155 |
| Append | 37,120 B | 2 | 492 (1.82 ms) | 496 (1.71 ms) | 1.007 |
| Append | 37,120 B | 3 | 492 (1.84 ms) | 512 (1.77 ms) | 1.042 |
| Append | 37,120 B | 4 | 502 (1.78 ms) | 495 (1.81 ms) | 0.986 |
| Overwrite | 145 B | 3 | 685 (1.37 ms) | 1,247 (774 µs) | **1.819** |
| Overwrite | 145 B | 4 | 657 (1.45 ms) | 1,263 (744 µs) | **1.921** |

The 1.155 in session 1 is noise: its three `sync_all` runs slowed steadily
(477, 417, 384 syncs/s) while disk pressure from other users rose, and the
next three sessions show 0.986 to 1.042.

### What each call flushes

- `sync_all` (fsync): the file's data and **all** of its inode metadata,
  including timestamps (mtime, ctime).
- `sync_data` (fdatasync): the file's data and only the metadata needed to read
  that data back: file size and block allocation. It may skip timestamps.

On ext4 both wait for the data blocks and a device cache flush. Whenever the
inode has a change fdatasync must persist, both also wait for a journal commit.

### Why there is no gain for an appending WAL

Every append grows the file, and the new size is exactly the metadata
fdatasync must persist (otherwise the appended bytes could not be read back
after a crash). So on every append both calls commit the same journal
transaction; the timestamp update fsync adds rides along in that same commit.
Measured result: no difference beyond noise for either record size.

The control case is consistent with this. When the size never changes,
fdatasync has no metadata to persist and skips the journal commit, and it ran
about 1.8x to 1.9x faster (p50 about 0.75 ms versus 1.4 ms). fsync still has a
timestamp to persist on every write, so it still commits the journal.

### Is `sync_data` safe for the WAL?

Yes, on Linux. fdatasync(2) guarantees that metadata needed to retrieve the
data, including a changed file size, is flushed, so an appended frame is
recoverable exactly as with fsync. Truncation (`Wal::reset`, torn tail repair)
also changes the size and would be covered too.

### Decision: not adopted

The engine still uses `sync_all` everywhere. The change would be safe, and
every test passes either way, but no test can tell the two calls apart (they
simulate crashes by truncating files, not by losing power), and the measured
gain for this append only WAL is zero. Switching would add a subtle durability
argument for no benefit.

Where fdatasync would pay off: a WAL whose size does not change per write, i.e.
a preallocated (or recycled) log file overwritten in place, as RocksDB does
with log recycling. That needs a format that can find the end of valid data in
a zero filled file and changes to recovery, so it is left as future work. The
control case suggests it could cut per commit latency by about half on this
machine.

## Step 7a: point reads, and one full `cargo run --release --bin bench` session

Session 6: the README command with no arguments (all sections, about 15
minutes). IO pressure from other users: about 8% (60 s average) at the start,
24% at the end.

### Point reads

Setup (not timed): 50,000 keys (16 byte keys, 100 byte values) loaded in
ascending key order, in batches of 1,000, with a 400 KiB flush threshold. At
read time every run had **4 SSTables** on disk. Then 50,000 `get`s in a fixed
pseudo-random order, either of existing keys (hits) or of keys never written
(misses). The SSTables were just written, so they are in the OS page cache:
this measures the engine's read path in memory, not disk reads.

| Scenario | Reads/s | p50 | p99 | Mean |
|---|---:|---:|---:|---:|
| Hit (existing key) | 167,946 | 5.84 µs | 9.12 µs | 5.80 µs |
| Miss (absent key) | 44,374 | 21.90 µs | 33.94 µs | 22.39 µs |

Individual runs (reads/s, p50, p99): hits 168,554 / 5.81 / 9.11 µs, 167,946 /
5.84 / 9.12 µs, 164,579 / 5.92 / 13.78 µs; misses 44,374 / 21.90 / 33.94 µs,
43,961 / 22.28 / 34.18 µs, 45,191 / 21.84 / 25.06 µs.

Why misses cost about 3.7x more: `SSTable::get` skips a table only when the key
sorts below the table's first key (there is no upper bound check). Because the
keys were loaded in ascending order, each newer table holds a higher key range,
so a hit on an older key is rejected by the newer tables without IO and needs
about one block read. A miss sorts above every table's first key, so it reads
and scans one block from each of the 4 tables. This is read amplification;
per SSTable Bloom filters (listed as future work) would let a miss skip tables
that definitely lack the key. With keys loaded in random order, table key
ranges would overlap and hits would also check more tables.

### Rest of session 6 (medians)

| Scenario | Result |
|---|---|
| Durable put, no flush | 633 writes/s, p50 1.51 ms, p99 2.23 ms |
| Durable put, default 1 KiB threshold | 279 writes/s, p99 39.38 ms |
| In-memory BTreeMap insert | 3,210,185 writes/s, p50 151 ns |
| Durable p50 / in-memory p50 | 10,027x |
| WriteBatch 1 / 8 / 64 / 256 | 630 / 4,764 / 33,549 / 103,639 writes/s (1.0x / 7.5x / 53.0x / 163.7x) |
| Group commit 1 / 4 / 16 / 32 threads | 625 / 1,448 / 4,782 / 9,075 writes/s (1.0x / 2.3x / 7.6x / 14.5x); writes/fsync 1.0 / 2.5 / 8.4 / 16.7 |
| Mutex<Db> 1 / 4 / 16 / 32 threads | 627 / 616 / 629 / 628 writes/s; max wait at 32 threads 15.44 s (group commit: 14.81 ms) |
| Raw append, sync_data / sync_all | 1.001 (145 B), 1.006 (37,120 B) |
| Raw overwrite in place, sync_data / sync_all | 1.829 |

All agree with the earlier sessions within the session to session variation
described above.
