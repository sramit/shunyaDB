package client

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ssg2526/shunyaDB/config"
	"github.com/ssg2526/shunyaDB/internal/server"
	"github.com/ssg2526/shunyaDB/internal/storage"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	os.Exit(m.Run())
}

// startServer runs a real storage and server on a free local port and returns a
// connected client.
func startServer(t *testing.T) *Client {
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
		MemTableFlushSizeByte:        417792,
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
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(ln, s)

	c, err := Dial(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
		ln.Close()
		s.Close()
	})
	return c
}

func mustGet(t *testing.T, c *Client, key string) []byte {
	t.Helper()
	v, err := c.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return v
}

func TestGetSetDel(t *testing.T) {
	c := startServer(t)

	if v := mustGet(t, c, "k"); v != nil {
		t.Fatalf("Get on a missing key = %q, want nil", v)
	}
	if err := c.Set([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if v := mustGet(t, c, "k"); string(v) != "v1" {
		t.Fatalf("Get = %q, want v1", v)
	}
	if err := c.Del([]byte("k")); err != nil {
		t.Fatal(err)
	}
	if v := mustGet(t, c, "k"); v != nil {
		t.Fatalf("Get after Del = %q, want nil", v)
	}
}

// A value returned by Get must stay as it was after later calls reuse the read buffer.
func TestReturnedValuesStayValid(t *testing.T) {
	c := startServer(t)
	c.Set([]byte("a"), []byte("first"))
	c.Set([]byte("b"), []byte("second"))

	a := mustGet(t, c, "a")
	mustGet(t, c, "b")
	if string(a) != "first" {
		t.Fatalf("value of a changed to %q after the next Get", a)
	}
}

func TestLargeValue(t *testing.T) {
	c := startServer(t)
	value := bytes.Repeat([]byte("x"), 2<<20)
	if err := c.Set([]byte("big"), value); err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, c, "big"); !bytes.Equal(got, value) {
		t.Fatalf("value of %d bytes came back as %d bytes", len(value), len(got))
	}
}

func TestRangePages(t *testing.T) {
	c := startServer(t)
	for i := range 5 {
		c.Set(fmt.Appendf(nil, "k%d", i), fmt.Appendf(nil, "v%d", i))
	}

	var keys []string
	start := []byte("k0")
	for pages := 0; start != nil; pages++ {
		if pages > 10 {
			t.Fatal("paging did not end")
		}
		entries, next, err := c.Range(start, nil, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if want := "v" + strings.TrimPrefix(string(e.Key), "k"); string(e.Value) != want {
				t.Fatalf("entry %q = %q, want %q", e.Key, e.Value, want)
			}
			keys = append(keys, string(e.Key))
		}
		start = next
	}
	if got := strings.Join(keys, ","); got != "k0,k1,k2,k3,k4" {
		t.Fatalf("paged keys = %s", got)
	}

	entries, next, err := c.Range([]byte("k1"), []byte("k3"), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || string(entries[0].Key) != "k1" || string(entries[1].Key) != "k2" || next != nil {
		t.Fatalf("range k1..k3 = %v, next %q; want k1, k2 and no next page", entries, next)
	}
}

func TestServerErrorsBecomeErrors(t *testing.T) {
	c := startServer(t)
	if _, _, err := c.Range([]byte("k"), nil, 0); err == nil {
		t.Fatal("Range with limit 0 returned no error")
	}
	// the connection is still usable afterwards
	if err := c.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
}

// Calls from many goroutines on one Client must each get their own reply.
func TestConcurrentCalls(t *testing.T) {
	c := startServer(t)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				key, value := fmt.Appendf(nil, "g%d-%d", g, i), fmt.Appendf(nil, "v%d-%d", g, i)
				if err := c.Set(key, value); err != nil {
					t.Errorf("Set(%s): %v", key, err)
					return
				}
				got, err := c.Get(key)
				if err != nil || !bytes.Equal(got, value) {
					t.Errorf("Get(%s) = %q, %v; want %q", key, got, err, value)
					return
				}
			}
		})
	}
	wg.Wait()
}
