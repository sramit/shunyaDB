package wal

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func writeSegments(t *testing.T, dir string, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func segmentsLeft(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// A segment can go once the segment after it starts at or below the flushed LSN:
// every record in it is then already in an SST. The newest segment always stays.
func TestDeleteFlushedWalSegments(t *testing.T) {
	cases := []struct {
		name    string
		flushed uint64
		want    []string
	}{
		{"nothing flushed", 0, []string{"wal-0000000000000000.log", "wal-0000000000000100.log", "wal-0000000000000200.log", "wal-0000000000000300.log"}},
		{"middle of a segment", 250, []string{"wal-0000000000000200.log", "wal-0000000000000300.log"}},
		{"past every segment start", 10_000, []string{"wal-0000000000000300.log"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeSegments(t, dir, "wal-0000000000000000.log", "wal-0000000000000100.log", "wal-0000000000000200.log", "wal-0000000000000300.log")

			(&WAL{logDir: dir}).DeleteFlushedWalSegments(tc.flushed)

			if got := segmentsLeft(t, dir); !slices.Equal(got, tc.want) {
				t.Fatalf("flushed LSN %d: segments left = %v, want %v", tc.flushed, got, tc.want)
			}
		})
	}
}
