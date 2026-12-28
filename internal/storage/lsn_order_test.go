package storage

import (
	"cmp"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/ssg2526/shunyaDB/internal/sstable"
)

// runWriters runs writers goroutines doing n puts each, the way concurrent client
// connections do. Writer g's i-th value is "w<g>-<i>". A panic inside a writer is
// reported as a test failure instead of killing the test binary.
func runWriters(t *testing.T, s *Storage, writers, n int, key func(g, i int) string) {
	t.Helper()
	var wg sync.WaitGroup
	for g := range writers {
		wg.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("writer %d panicked: %v", g, r)
				}
			}()
			for i := range n {
				put(s, []byte(key(g, i)), []byte(fmt.Sprintf("w%d-%d", g, i)))
			}
		})
	}
	wg.Wait()
}

// Concurrent writes to one key must reach the memtable in LSN order. Each writer's
// own writes are ordered, so whichever write ends up last must be some writer's
// final one.
func TestConcurrentWritersSameKey(t *testing.T) {
	s := newTestStorage(t)
	const writers, n = 8, 5000
	runWriters(t, s, writers, n, func(int, int) string { return "hot" })
	if t.Failed() {
		return
	}

	got := string(get(t, s, []byte("hot")))
	finals := make([]string, writers)
	for g := range writers {
		finals[g] = fmt.Sprintf("w%d-%d", g, n-1)
	}
	if !slices.Contains(finals, got) {
		t.Fatalf("Get(hot) = %q, want one writer's final value %v", got, finals)
	}
}

// WAL replay starts after the highest LSN already flushed. That is only safe if
// every memtable holds LSNs strictly above the ones before it, so flushed L0
// files, in flush order, must have LSN ranges that do not interleave.
func TestFlushedFilesHaveOrderedLsns(t *testing.T) {
	s := newManualStorage(t) // no compaction, so L0 keeps one file per flushed memtable
	runWriters(t, s, 8, 20_000, func(g, i int) string { return fmt.Sprintf("key-%d-%06d", g, i) })
	waitIdle(t, s)
	if t.Failed() {
		return
	}

	l0 := slices.Clone(levelFiles(s, 0))
	if len(l0) < 2 {
		t.Fatalf("only %d L0 files were flushed; the test needs at least 2", len(l0))
	}
	slices.SortFunc(l0, func(a, b sstable.SSTableMeta) int { return cmp.Compare(a.SstFileNum, b.SstFileNum) })
	for i := 1; i < len(l0); i++ {
		prev, cur := l0[i-1], l0[i]
		if cur.MinLsn <= prev.MaxLsn {
			t.Fatalf("file %d (LSNs %d..%d) was flushed after file %d (LSNs %d..%d) but holds a lower LSN: "+
				"after a crash, WAL replay would start at %d and skip LSN %d",
				cur.SstFileNum, cur.MinLsn, cur.MaxLsn, prev.SstFileNum, prev.MinLsn, prev.MaxLsn,
				prev.MaxLsn+1, cur.MinLsn)
		}
	}
}
