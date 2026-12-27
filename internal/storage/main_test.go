package storage

import (
	"flag"
	"io"
	"log/slog"
	"os"
	"testing"
)

// The engine logs every flush, rotation and startup step; that buries test results,
// so logs are shown only with go test -v.
func TestMain(m *testing.M) {
	flag.Parse()
	if !testing.Verbose() {
		slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	}
	os.Exit(m.Run())
}
