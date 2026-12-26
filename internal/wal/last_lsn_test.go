package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// writeSegment writes records with LSNs first..last into one segment file, in the
// same format AppendToWal produces, and returns the file's path.
func writeSegment(t *testing.T, dir string, first, last uint64) string {
	t.Helper()
	path := filepath.Join(dir, getNewSegmentName(0))
	w := &WAL{lastLSN: first - 1}
	var batch [][]byte
	for i := first; i <= last; i++ {
		// values that contain '\n' bytes, as real keys and values can
		batch = append(batch, fmt.Appendf(nil, "key-%d\nvalue\n%d", i, i))
	}
	data, _ := w.marshalWalEntry(batch)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// lastLsnOf runs getCurrSegment on dir and returns the LSN it reports, failing the
// test instead of crashing or hanging the test binary.
func lastLsnOf(t *testing.T, dir string) uint64 {
	t.Helper()
	type result struct {
		lsn   uint64
		panic any
	}
	done := make(chan result, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- result{panic: r}
			}
		}()
		f, lsn := getCurrSegment(dir)
		f.Close()
		done <- result{lsn: lsn}
	}()
	select {
	case r := <-done:
		if r.panic != nil {
			t.Fatalf("getCurrSegment panicked: %v", r.panic)
		}
		return r.lsn
	case <-time.After(5 * time.Second):
		t.Fatal("getCurrSegment did not return within 5s")
		return 0
	}
}

// On startup the WAL continues numbering after the last record in the newest segment.
func TestLastLsnOfSegmentWithRecords(t *testing.T) {
	dir := t.TempDir()
	writeSegment(t, dir, 1, 50)

	if got := lastLsnOf(t, dir); got != 50 {
		t.Fatalf("last LSN = %d, want 50", got)
	}
}

// A crash can leave the last record half written; the last LSN is that of the last
// complete record, the same one replay stops at.
func TestLastLsnOfSegmentWithTornRecord(t *testing.T) {
	dir := t.TempDir()
	path := writeSegment(t, dir, 1, 50)

	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	w := &WAL{lastLSN: 50}
	next, _ := w.marshalWalEntry([][]byte{[]byte("cut off by a crash")})
	torn := append(full, next[:len(next)-5]...)
	if err := os.WriteFile(path, torn, 0o644); err != nil {
		t.Fatal(err)
	}

	if got := lastLsnOf(t, dir); got != 50 {
		t.Fatalf("last LSN = %d, want 50 (the last complete record)", got)
	}
	// new appends must follow the last complete record, or replay would stop at the
	// torn bytes and never reach them
	if info, err := os.Stat(path); err != nil || info.Size() != int64(len(full)) {
		t.Fatalf("segment size after startup = %v (err %v), want %d: the torn record was not cut off", info.Size(), err, len(full))
	}
}

// A segment created at rotation but not written yet holds no records; its name
// carries the LSN it starts after.
func TestLastLsnOfEmptySegment(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, getNewSegmentName(120)), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	if got := lastLsnOf(t, dir); got != 120 {
		t.Fatalf("last LSN = %d, want 120 (from the segment name)", got)
	}
}
