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
