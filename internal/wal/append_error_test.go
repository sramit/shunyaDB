package wal

import (
	"path/filepath"
	"testing"

	"github.com/ssg2526/shunyaDB/config"
)

// AppendToWal must report a failed write instead of handing out LSNs for records
// that never reached the file.
func TestAppendReportsWriteErrors(t *testing.T) {
	cases := []struct {
		name    string
		fsync   bool
		bufSize int
	}{
		// a buffer smaller than one record: the write itself reaches the file and fails
		{"buffered", false, 16},
		// a normal buffer: the record is buffered, and the flush before fsync fails
		{"fsync", true, 1 << 16},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config.ShunyaConfigs = &config.ShunyaDBConfig{
				WALDir:                   filepath.Join(t.TempDir(), "wal"),
				WALShouldFsync:           tc.fsync,
				WALBufSyncIntervalMillis: 60_000,
				WALMaxSegmentSize:        1 << 20,
				WALWriteBufferSize:       tc.bufSize,
			}
			w := InitWal(0)
			t.Cleanup(w.cancel)

			if _, err := w.AppendToWal([][]byte{[]byte("first record")}); err != nil {
				t.Fatalf("first append: %v", err)
			}

			// the disk "fails": the segment can no longer be written
			w.currSegment.Close()

			lsns, err := w.AppendToWal([][]byte{[]byte("second record")})
			if err == nil {
				t.Fatalf("append to a broken segment succeeded and returned LSNs %v", lsns)
			}
		})
	}
}
