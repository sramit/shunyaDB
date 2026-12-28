# Benchmarks

The benchmarks live in [`internal/storage/bench_test.go`](../internal/storage/bench_test.go)
and call the storage engine directly, with no server or network in between.

| Benchmark | What it measures |
|---|---|
| `BenchmarkPut/sequential`, `BenchmarkPut/random` | one writer, keys in order or random |
| `BenchmarkPutParallel` | one writer per CPU, random keys |
| `BenchmarkPutDurable` | writes with the WAL fsynced before each batch is acknowledged, 1 and 8 writers |
| `BenchmarkPutSustained` | long runs that print a progress line (writes per second, files per level, pending work) every `-bench.progress` |

All of them use the default 64 MB memtables, SST files and WAL segments. Besides the
time per write, they report how long flushes and compactions take to finish after the
last write (`settle-s`); the long runs also report the deepest level reached, the data
size on disk and, on Linux, the write amplification.

Run one with, for example:

```sh
go test ./internal/storage/ -run '^$' -bench 'BenchmarkPut$' -benchtime 20000000x -count 3
```

The `$` keeps `BenchmarkPut` from also matching the benchmarks whose names start with it.
The data goes to `$TMPDIR`, so point it at the disk you want to measure.

## Results

- [December 2026: Azure Standard_D8ads_v6, writes](results/2026-12-azure-d8ads-v6/README.md)
