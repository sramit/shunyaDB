package storage

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ssg2526/shunya/config"
)

// rough write benchmarks:
//   go test ./internal/storage/ -run '^$' -bench Put -benchtime 500000x
//
// The settle metric is the time background flushes and compactions take to catch up
// after the last Put returned.

func benchStorage(b *testing.B, walSegment, sstTarget int, fsync ...bool) *Storage {
	b.Helper()
	dir := b.TempDir()
	config.ShunyaConfigs = &config.ShunyaDBConfig{
		WALDir:                           filepath.Join(dir, "wal"),
		DataDir:                          filepath.Join(dir, "data"),
		ManifestDir:                      filepath.Join(dir, "manifest"),
		WALShouldFsync:                   len(fsync) > 0 && fsync[0],
		WALBufSyncIntervalMillis:         5000,
		WALMaxSegmentSize:                walSegment,
		WALWriteBufferSize:               1 << 20,
		MemTableType:                     "skiplist",
		SSTWriteBufferSize:               1 << 16,
		FlushQueueSize:                   10,
		CompactionQueueSize:              5,
		IdleFlushIntervalMs:              1_800_000,
		ManifestWriteBufferSize:          4096,
		MaxSSTLevel:                      10,
		OpenSstLRUSize:                   5000,
		BlockCacheSizeByte:               1 << 30,
		SSTIndexCacheSizeByte:            10_000,
		CompactionStrategy:               "level",
		CompactionCleanIntervalMs:        60_000,
		WriteBatchCoordinatorMaxInterval: 100_000,
		MaxWriteBatchProcessingCount:     1024,
		MaxWriteBatchProcessingBytes:     1 << 20,
		L0FileThreshold:                  4,
		LnSizeThresholdMultiplier:        10,
		SSTableFlushThresholdByte:        sstTarget,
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
		if time.Since(start) > 5*time.Minute {
			b.Fatal("background work did not settle")
		}
		time.Sleep(time.Millisecond)
	}
	return time.Since(start)
}

func BenchmarkPut(b *testing.B) {
	value := make([]byte, 100)
	setups := []struct {
		name                  string
		walSegment, sstTarget int
	}{
		// the values in config.yaml
		{"config.yaml", 4096, 64 << 10},
		// larger WAL segments and SSTs, closer to what a deployment would use
		{"large-files", 64 << 20, 2 << 20},
		// 64 MB SSTs, the intended production target
		{"64mb-sst", 64 << 20, 64 << 20},
	}
	for _, setup := range setups {
		for _, order := range []string{"sequential", "random"} {
			b.Run(setup.name+"/"+order, func(b *testing.B) {
				s := benchStorage(b, setup.walSegment, setup.sstTarget)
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
}

// Many writers on different keys, as several client connections would be.
func BenchmarkPutParallel(b *testing.B) {
	value := make([]byte, 100)
	s := benchStorage(b, 64<<20, 2<<20)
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
