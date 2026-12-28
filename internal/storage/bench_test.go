package storage

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ssg2526/shunyaDB/config"
)

// write benchmarks, all with the default 64 MB memtables, SSTs and WAL segments:
//   go test ./internal/storage/ -run '^$' -bench 'BenchmarkPut$' -benchtime 500000x
//
// The settle metric is the time background flushes and compactions take to catch up
// after the last Put returned.

var (
	benchProgress = flag.Duration("bench.progress", time.Minute, "how often BenchmarkPutSustained prints progress (0 turns it off)")
	benchSettle   = flag.Duration("bench.settle", 2*time.Hour, "how long a benchmark waits for flushes and compactions after the last write")
)

func benchStorage(b *testing.B, walSegment, sstTarget int, fsync ...bool) *Storage {
	b.Helper()
	dir := b.TempDir()
	config.ShunyaConfigs = &config.ShunyaDBConfig{
		WALDir:                       filepath.Join(dir, "wal"),
		DataDir:                      filepath.Join(dir, "data"),
		ManifestDir:                  filepath.Join(dir, "manifest"),
		WALShouldFsync:               len(fsync) > 0 && fsync[0],
		WALBufSyncIntervalMillis:     1000,
		WALMaxSegmentSize:            walSegment,
		WALWriteBufferSize:           1 << 20,
		MemTableType:                 "skiplist",
		SSTWriteBufferSize:           1 << 16,
		FlushQueueSize:               4,
		CompactionQueueSize:          5,
		IdleFlushIntervalMs:          1_800_000,
		ManifestWriteBufferSize:      4096,
		MaxSSTLevel:                  10,
		OpenSstLRUSize:               5000,
		BlockCacheSizeByte:           1 << 30,
		SSTIndexCacheSizeByte:        64 << 20,
		CompactionStrategy:           "level",
		CompactionCleanIntervalMs:    60_000,
		WALRmOldSegmentIntervalMs:    60_000,
		MemTableFlushSizeByte:        max(sstTarget, 417792),
		MaxWriteBatchProcessingCount: 1024,
		MaxWriteBatchProcessingBytes: 1 << 20,
		L0FileThreshold:              4,
		LnSizeThresholdMultiplier:    10,
		SSTableFlushThresholdByte:    sstTarget,
	}
	for _, d := range []string{config.ShunyaConfigs.WALDir, config.ShunyaConfigs.DataDir, config.ShunyaConfigs.ManifestDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			b.Fatal(err)
		}
	}
	s, err := InitStorage()
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		s.compactionCleanTicker.Stop()
		s.cancel()
	})
	return s
}

func settle(b *testing.B, s *Storage) time.Duration {
	start := time.Now()
	for len(*s.mtQPtr.Load()) > 1 || len(*s.compactionQPtr.Load()) > 0 {
		if time.Since(start) > *benchSettle {
			b.Fatalf("background work did not settle within %v (-bench.settle)", *benchSettle)
		}
		time.Sleep(time.Millisecond)
	}
	return time.Since(start)
}

// One writer, default 64 MB memtables and SSTs, keys in order or random.
func BenchmarkPut(b *testing.B) {
	value := make([]byte, 100)
	for _, order := range []string{"sequential", "random"} {
		b.Run(order, func(b *testing.B) {
			s := benchStorage(b, 64<<20, 64<<20)
			r := rand.New(rand.NewPCG(1, 2))
			keys := make([][]byte, b.N)
			for i := range keys {
				n := i
				if order == "random" {
					n = r.IntN(1 << 30)
				}
				keys[i] = fmt.Appendf(nil, "key-%016d", n)
			}

			b.SetBytes(int64(len(keys[0]) + len(value)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				put(s, keys[i], value)
			}
			b.StopTimer()

			b.ReportMetric(settle(b, s).Seconds(), "settle-s")
			files := 0
			for _, level := range s.manifest.currentVersion.Levels {
				files += len(level)
			}
			b.ReportMetric(float64(files), "ssts")
		})
	}
}

// Many writers on different keys, as several client connections would be: one per CPU,
// with the default 64 MB memtables and SSTs.
func BenchmarkPutParallel(b *testing.B) {
	value := make([]byte, 100)
	s := benchStorage(b, 64<<20, 64<<20)
	b.SetBytes(int64(20 + len(value)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewPCG(rand.Uint64(), 0))
		for pb.Next() {
			put(s, fmt.Appendf(nil, "key-%016d", r.IntN(1<<30)), value)
		}
	})
	b.StopTimer()
	b.ReportMetric(settle(b, s).Seconds(), "settle-s")
}

// Durable writes: the WAL is flushed and fsynced before each Put returns.
// writers=1 is one client; writers=8 shows whether concurrent clients share fsyncs.
func BenchmarkPutDurable(b *testing.B) {
	value := make([]byte, 100)
	for _, writers := range []int{1, 8} {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			s := benchStorage(b, 64<<20, 64<<20, true)
			b.SetParallelism(writers)
			b.SetBytes(int64(20 + len(value)))
			b.ResetTimer()
			if writers == 1 {
				for i := 0; i < b.N; i++ {
					put(s, fmt.Appendf(nil, "key-%016d", i), value)
				}
				return
			}
			b.RunParallel(func(pb *testing.PB) {
				r := rand.New(rand.NewPCG(rand.Uint64(), 0))
				for pb.Next() {
					put(s, fmt.Appendf(nil, "key-%016d", r.IntN(1<<30)), value)
				}
			})
		})
	}
}

// Long write runs: enough data for the tree to reach deeper levels, so flushes and
// compaction compete with writes for the whole run. Keys are generated as they are
// written, so memory stays flat however large -benchtime is, and a progress line every
// -bench.progress shows whether throughput holds as the tree grows.
//
//	go test ./internal/storage/ -run '^$' -bench 'BenchmarkPutSustained/random/writers=1' \
//	  -benchtime 500000000x -timeout 6h -bench.progress=1m
//
// Besides ns/op it reports the final catch-up time, the deepest level reached, the data
// size on disk, and on Linux the write amplification: bytes the process wrote to files
// (WAL, SSTs, manifest) divided by the bytes it was asked to store.
func BenchmarkPutSustained(b *testing.B) {
	value := make([]byte, 100)
	const keySize = 20 // "key-" + 16 digits
	cases := []struct {
		order   string
		writers int
	}{
		{"sequential", 1},
		{"random", 1},
		{"random", 8},
	}
	for _, tc := range cases {
		b.Run(fmt.Sprintf("%s/writers=%d", tc.order, tc.writers), func(b *testing.B) {
			s := benchStorage(b, 64<<20, 64<<20)
			var written atomic.Int64
			stopProgress := startProgress(s, &written)
			defer stopProgress()
			wcharBefore := processWriteBytes()

			b.SetBytes(int64(keySize + len(value)))
			b.ResetTimer()
			var nextKey atomic.Int64
			var wg sync.WaitGroup
			for w := range tc.writers {
				n := b.N / tc.writers
				if w == 0 {
					n += b.N % tc.writers
				}
				wg.Go(func() {
					r := rand.New(rand.NewPCG(uint64(w)+1, 2))
					key := make([]byte, 0, 32)
					for range n {
						k := nextKey.Add(1)
						if tc.order == "random" {
							k = r.Int64N(1 << 40)
						}
						// safe to reuse: Put copies the key into the WAL encoding
						key = fmt.Appendf(key[:0], "key-%016d", k)
						if err := s.Put(key, value); err != nil {
							b.Error(err)
							return
						}
						written.Add(1)
					}
				})
			}
			wg.Wait()
			b.StopTimer()

			b.ReportMetric(settle(b, s).Seconds(), "settle-s")
			b.ReportMetric(float64(deepestLevel(s)), "deepest-level")
			b.ReportMetric(float64(dirSize(s.dataDir))/(1<<30), "data-GB")
			if wcharAfter := processWriteBytes(); wcharBefore >= 0 && wcharAfter >= 0 {
				b.ReportMetric(float64(wcharAfter-wcharBefore)/float64(int64(b.N)*int64(keySize+len(value))), "write-amp")
			}
		})
	}
}

// startProgress prints one line every -bench.progress: writes so far, the rate over the
// last interval, SST files per level, memtables waiting to be flushed and compactions
// running. It keeps printing during the final catch-up until stop is called.
func startProgress(s *Storage, written *atomic.Int64) (stop func()) {
	if *benchProgress <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		start := time.Now()
		ticker := time.NewTicker(*benchProgress)
		defer ticker.Stop()
		lastCount, lastTime := int64(0), start
		for {
			select {
			case <-done:
				return
			case now := <-ticker.C:
				count := written.Load()
				rate := float64(count-lastCount) / now.Sub(lastTime).Seconds()
				fmt.Printf("progress %8s  writes=%-11d rate=%8.0f/s  files-per-level=%v  flush-waiting=%d  compactions=%d\n",
					now.Sub(start).Round(time.Second), count, rate, filesPerLevel(s),
					len(*s.mtQPtr.Load())-1, len(*s.compactionQPtr.Load()))
				lastCount, lastTime = count, now
			}
		}
	}()
	return func() { close(done) }
}

func filesPerLevel(s *Storage) []int {
	version := s.manifest.AcquireRef()
	defer s.manifest.ReleaseRef(version)
	counts := make([]int, 0, len(version.Levels))
	for _, level := range version.Levels {
		counts = append(counts, len(level))
	}
	for len(counts) > 1 && counts[len(counts)-1] == 0 {
		counts = counts[:len(counts)-1]
	}
	return counts
}

func deepestLevel(s *Storage) int {
	return len(filesPerLevel(s)) - 1
}

func dirSize(dir string) int64 {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var total int64
	for _, e := range entries {
		if info, err := e.Info(); err == nil && !info.IsDir() {
			total += info.Size()
		}
	}
	return total
}

// processWriteBytes returns the bytes this process has passed to write calls so far
// ("wchar" in /proc/self/io), or -1 where that isn't available (not Linux).
func processWriteBytes() int64 {
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(data), "\n") {
		if v, ok := strings.CutPrefix(line, "wchar: "); ok {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return -1
			}
			return n
		}
	}
	return -1
}
