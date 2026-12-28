package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ssg2526/shunyaDB/config"
	"github.com/ssg2526/shunyaDB/internal/storage"
)

func testServer(t *testing.T) net.Conn {
	t.Helper()
	dir := t.TempDir()
	config.ShunyaConfigs = &config.ShunyaDBConfig{
		WALDir:                       filepath.Join(dir, "wal"),
		DataDir:                      filepath.Join(dir, "data"),
		ManifestDir:                  filepath.Join(dir, "manifest"),
		WALBufSyncIntervalMillis:     1000,
		WALMaxSegmentSize:            1 << 20,
		WALWriteBufferSize:           1 << 16,
		MemTableType:                 "skiplist",
		SSTWriteBufferSize:           1 << 16,
		FlushQueueSize:               10,
		CompactionQueueSize:          10,
		IdleFlushIntervalMs:          60_000,
		ManifestWriteBufferSize:      4096,
		MaxSSTLevel:                  10,
		OpenSstLRUSize:               100,
		BlockCacheSizeByte:           8 << 20,
		SSTIndexCacheSizeByte:        1 << 20,
		CompactionStrategy:           "level",
		CompactionCleanIntervalMs:    60_000,
		WALRmOldSegmentIntervalMs:    60_000,
		MemTableFlushSizeByte:        417792,
		MaxWriteBatchProcessingCount: 1024,
		MaxWriteBatchProcessingBytes: 1 << 20,
		L0FileThreshold:              4,
		LnSizeThresholdMultiplier:    10,
		SSTableFlushThresholdByte:    64 << 10,
	}
	for _, d := range []string{config.ShunyaConfigs.WALDir, config.ShunyaConfigs.DataDir, config.ShunyaConfigs.ManifestDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	s, err := storage.InitStorage()
	if err != nil {
		t.Fatal(err)
	}

	client, srv := net.Pipe()
	go handleConnection(srv, s)
	t.Cleanup(func() {
		client.Close()
		s.Close()
	})
	return client
}

func frame(payload string) []byte {
	out := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
	return append(out, payload...)
}

func readReply(t *testing.T, c net.Conn) string {
	t.Helper()
	var header [4]byte
	if _, err := io.ReadFull(c, header[:]); err != nil {
		t.Fatalf("reading reply length: %v", err)
	}
	reply := make([]byte, binary.LittleEndian.Uint32(header[:]))
	if _, err := io.ReadFull(c, reply); err != nil {
		t.Fatalf("reading reply: %v", err)
	}
	return string(reply)
}

func send(t *testing.T, c net.Conn, cmd string) string {
	t.Helper()
	if _, err := c.Write(frame(cmd)); err != nil {
		t.Fatal(err)
	}
	return readReply(t, c)
}

func expectReply(t *testing.T, c net.Conn, cmd, want string) {
	t.Helper()
	if got := send(t, c, cmd); got != want {
		t.Fatalf("%q replied %q, want %q", cmd, got, want)
	}
}

func TestGetSetDel(t *testing.T) {
	c := testServer(t)
	expectReply(t, c, "get k1", "(nil)")
	expectReply(t, c, "set k1 v1", "OK")
	expectReply(t, c, "get k1", "v1")
	expectReply(t, c, "del k1", "OK")
	expectReply(t, c, "get k1", "(nil)")
}

func TestRangePages(t *testing.T) {
	c := testServer(t)
	for i := range 5 {
		expectReply(t, c, fmt.Sprintf("set k%d v%d", i, i), "OK")
	}

	expectReply(t, c, "range k0 2", "k0 v0\nk1 v1\nNEXT k2\n")
	// the token is where the next page starts
	expectReply(t, c, "range k2 2", "k2 v2\nk3 v3\nNEXT k4\n")
	expectReply(t, c, "range k4 2", "k4 v4\nEND\n")
	expectReply(t, c, "range k9 2", "END\n")
}

func TestRangeWithEndKey(t *testing.T) {
	c := testServer(t)
	for i := range 5 {
		expectReply(t, c, fmt.Sprintf("set k%d v%d", i, i), "OK")
	}

	// the end key is exclusive, so k3 is not returned
	expectReply(t, c, "range k1 k3 10", "k1 v1\nk2 v2\nEND\n")
	// the limit still pages within the range
	expectReply(t, c, "range k0 k4 2", "k0 v0\nk1 v1\nNEXT k2\n")
	// a page that fills up right before the end key still hands out a token; the
	// next request then finds nothing left
	expectReply(t, c, "range k2 k4 2", "k2 v2\nk3 v3\nNEXT k4\n")
	expectReply(t, c, "range k4 k4 2", "END\n")
}

func TestInvalidCommands(t *testing.T) {
	c := testServer(t)
	for _, cmd := range []string{
		"range k0",         // no limit
		"range k0 k1 k2 3", // too many parts
		"range k0 k1 x",    // limit is not a number
		"range k0 two",     // limit is not a number
		"range k0 0",       // limit must be positive
		"get",              // no key
		"set k1",           // no value
		"unknowncmd k1 v1", // unknown command
	} {
		if got := send(t, c, cmd); !strings.HasPrefix(got, "command failed") {
			t.Fatalf("%q replied %q, want a failure", cmd, got)
		}
	}
}

// A value much larger than one network read, and larger than the buffer-drop size,
// must arrive whole.
func TestLargeValues(t *testing.T) {
	c := testServer(t)
	for _, size := range []int{2000, 2 << 20} {
		value := strings.Repeat("x", size)
		expectReply(t, c, "set big "+value, "OK")
		if got := send(t, c, "get big"); got != value {
			t.Fatalf("value of %d bytes came back as %d bytes", size, len(got))
		}
	}
	// the connection still works with small requests after the buffer was dropped
	expectReply(t, c, "set k v", "OK")
	expectReply(t, c, "get k", "v")
}

// Requests sent back to back in one write are still handled one by one.
func TestRequestsInOneWrite(t *testing.T) {
	c := testServer(t)
	batch := append(append(frame("set a 1"), frame("set b 2")...), frame("get a")...)
	go c.Write(batch) // net.Pipe blocks the writer until the server has read everything
	for _, want := range []string{"OK", "OK", "1"} {
		if got := readReply(t, c); got != want {
			t.Fatalf("reply %q, want %q", got, want)
		}
	}
}

// A frame longer than the limit closes the connection instead of allocating it.
func TestOversizedFrameClosesConnection(t *testing.T) {
	c := testServer(t)
	header := binary.LittleEndian.AppendUint32(nil, maxMessageSize+1)
	if _, err := c.Write(header); err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("read after an oversized frame: %v, want the connection closed (EOF)", err)
	}
}
