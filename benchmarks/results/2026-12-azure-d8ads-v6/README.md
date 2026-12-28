# Write benchmarks: Azure Standard_D8ads_v6, December 2026

Engine-level write benchmarks: the storage engine is called directly from the
benchmark, with no server or network in between. Only writes have been measured so far;
see [Not yet measured](#not-yet-measured).

## Machine

| | |
|---|---|
| VM | Azure `Standard_D8ads_v6` |
| CPU | AMD EPYC 9V74, 8 vCPUs |
| Memory | 31 GB |
| Data disk | local NVMe temp disk (`Microsoft NVMe Direct Disk v2`, 440 GB), XFS |
| OS | Ubuntu 24.04.5 LTS, kernel `7.0.0-1027-azure` |
| Go | 1.25.0 |

Full details are in [`machine.txt`](machine.txt). The benchmark data lived on the local
NVMe disk; the OS disk was not used for it.

## Conditions

- **fsync off** (`wal_should_fsync: false`): writes are acknowledged once they are in
  the WAL buffer and the memtable, before they reach the disk.
- 20-byte keys, 100-byte values (120 bytes per write).
- Default sizes: 64 MB memtables, 64 MB SST files, 64 MB WAL segments; L0 compacts
  into L1 at 4 files; each level holds 10 times more than the one above it.
- Compaction runs on a single background thread, and writes are not slowed down when
  it falls behind.
- Short runs: 20 million writes into an empty database, median of 3 runs.
- Long runs: 500 million writes (about 60 GB of user data) into an empty database,
  1 run each.

## How to read the numbers

Each run reports two throughputs:

- **Accepted** is how fast writes were accepted while the benchmark was writing:
  1 second divided by the average time per write (`ns/op`).
- **Sustained** also counts the work left over when the last write returned: flushes
  and compactions keep running until the backlog is empty (`settle-s`). It is the
  number of writes divided by the writing time plus that catch-up time.

Because writes are never slowed down, compaction can fall behind during a run, so the
accepted rate can be higher than what the engine can keep up with. The sustained rate
is the one to compare.

## Results

### 20 million writes (about 2.4 GB)

| Workload | Writers | Per write | Accepted | Catch-up | Sustained |
|---|---|---|---|---|---|
| Sequential keys | 1 | 3.49 µs | ~287k writes/s | 1.0 s | **~283k writes/s** |
| Random keys | 1 | 5.79 µs | ~173k writes/s | 20.4 s | **~147k writes/s** |
| Random keys | 8 | 4.89 µs | ~205k writes/s | 25.5 s | **~162k writes/s** |

The three runs of each benchmark agree within a few percent.

### 500 million writes (about 60 GB)

Random keys, 1 writer, before and after the compaction picker started choosing the
level that is furthest over its size limit (before, it always took the first level
over its limit, which was nearly always L0).

| | First level over its limit | Highest-scoring level |
|---|---|---|
| Per write | 5.86 µs | 5.87 µs |
| Accepted | ~171k writes/s | ~170k writes/s |
| Writing time | 49 min | 49 min |
| Catch-up | 43.5 min | 42.2 min |
| **Sustained** | **~90k writes/s** | **~91k writes/s** |
| Write amplification | 14.3 | 13.1 |
| Data on disk after catch-up | 72.0 GiB | 69.7 GiB |
| Space amplification | ~1.29 | ~1.25 |
| Files per level at the end (L0…L4) | 1, 4, 39, 452, 588 | 1, 4, 45, 405, 629 |

Write amplification is the bytes the process wrote to files (WAL, SSTs, manifest)
divided by the bytes it was asked to store. Space amplification is the size on disk
divided by the 55.9 GiB of user data.

## Observations

- **The write path holds its speed as the data grows.** At 60 GB, writes are accepted
  at the same ~170k/s as at 2.4 GB, and the progress lines show no slowdown over the
  49 minutes.
- **Compaction is the limit for sustained random writes.** With 2.4 GB of data,
  compaction nearly keeps up (147k sustained out of 173k accepted). At 60 GB, a single
  compaction thread falls far behind: L0 reached about 300 files during the run and
  the catch-up took over 40 minutes, so sustained throughput drops to ~90k writes/s.
- **The picker change mostly moves the backlog.** Choosing the highest-scoring level
  keeps L1 near its limit instead of letting it grow to tens of GB, and it rewrote
  about 9% less data. The total time hardly changed, because one compaction thread
  can't keep up with this write rate either way.
- **Once the data no longer fits in memory, compaction slows down further.** In the
  catch-up phases that merged into a large L2, compaction ran at roughly 40 MB/s,
  against roughly 90 MB/s earlier while its input was still in the OS page cache.
- **The machine was far from its limits.** During the first long run, the VM's
  metrics showed CPU at about 32% of 8 vCPUs and the disk at a few hundred IOPS. The
  limits are single-threaded parts of the engine, not the hardware.
- **More writers help only a little without fsync.** Eight writers sustain ~10% more
  than one, because every write is still applied to the memtable one at a time.

## Not yet measured

- Durable writes (`wal_should_fsync: true`)
- Overwrites on a full database
- Point reads, range scans, mixed reads and writes, reads while writing
- Latency percentiles (p50, p99, p99.9)

## Raw output and commits

| File | Benchmark | Commit |
|---|---|---|
| [`bench-writes.txt`](bench-writes.txt) | `BenchmarkPut`, 20M writes | `909b734` |
| [`bench-parallel.txt`](bench-parallel.txt) | `BenchmarkPutParallel`, 20M writes | `7fc7f0c` |
| [`bench-sustained.txt`](bench-sustained.txt) | `BenchmarkPutSustained/random/writers=1`, first level over its limit | `7fc7f0c` |
| [`bench-sustained-picker.txt`](bench-sustained-picker.txt) | `BenchmarkPutSustained/random/writers=1`, highest-scoring level | `11d9e26` |
| [`machine.txt`](machine.txt) | machine details | |

`bench-writes.txt` comes from before the benchmarks were reorganised: its
`64mb-sst/sequential` and `64mb-sst/random` rows are the results above, now called
`BenchmarkPut/sequential` and `BenchmarkPut/random`. It also contains runs with 2 MB
memtables and SST files, which are no longer part of the benchmarks. That commit's
benchmark setup also used a 10-memtable flush queue, a 5 s WAL buffer flush interval
and a 10 KB index cache, where later runs match `config.yaml` (4, 1 s and 64 MB).

## Reproducing

From the repository root, with the data directory on the disk you want to measure
(the benchmarks create their files under `$TMPDIR`):

```sh
# 20M writes, 1 writer, sequential and random keys
go test ./internal/storage/ -run '^$' -bench 'BenchmarkPut$' \
  -benchtime 20000000x -count 3 -timeout 180m

# 20M writes, 8 writers
go test ./internal/storage/ -run '^$' -bench 'BenchmarkPutParallel' \
  -benchtime 20000000x -count 3 -timeout 180m

# 500M writes, 1 writer, with a progress line every minute
go test ./internal/storage/ -run '^$' -bench 'BenchmarkPutSustained/random/writers=1' \
  -benchtime 500000000x -timeout 6h -bench.progress=1m
```
