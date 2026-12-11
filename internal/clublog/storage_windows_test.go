package clublog

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestClubLogWindowsReplacementWaitsForCacheReader(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, cacheFile)
	old := identity{Version: diskVersion, Callsign: "N2WQ"}
	newOwner := identity{Version: diskVersion, Callsign: "N3ABC"}
	if err := writeJSON(path, old); err != nil {
		t.Fatal(err)
	}
	// This uses the same open mode as readJSON. Hold the cache file open
	// across the writer's first replacement attempt.
	reader, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- writeJSONReplacing(path, newOwner, func(from, to string) error {
			close(started)
			return replaceDurable(from, to)
		})
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("writer never attempted replacement: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not reach replacement")
	}
	select {
	case err := <-done:
		t.Fatalf("writer gave up while the cache reader remained open: %v", err)
	case <-time.After(35 * time.Millisecond):
	}
	if data, err := io.ReadAll(reader); err != nil || !bytes.Contains(data, []byte(old.Callsign)) {
		t.Fatal("the reader lost the previous contents in flight")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var got identity
	if err := readJSON(path, &got); err != nil || got != newOwner {
		t.Fatal("the writer failed to publish after the reader closed")
	}
}
