package gridstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"dxcluster/internal/rbnlocation"
	"github.com/cockroachdb/pebble"
)

func TestOpenReportsDirectorySetupFailure(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(parent, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Join(parent, "nested", "grids"), Options{})
	if store != nil {
		_ = store.Close()
		t.Fatal("unexpected store under a regular file")
	}
	// Some platforms report the non-directory ancestor in Stat, before MkdirAll.
	if err == nil || (!strings.HasPrefix(err.Error(), "gridstore: ensure directory:") &&
		!strings.HasPrefix(err.Error(), "gridstore: stat path:")) {
		t.Fatalf("expected a directory setup error, got %v", err)
	}
}

func rbnStoreFixture(t *testing.T) rbnlocation.Directory {
	t.Helper()
	stamp := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	d, _, err := (rbnlocation.Directory{}).Merge(rbnlocation.Listing{Nodes: map[string]string{
		"KM3T-1": "FN42ET", "KM3T-2": "FN31PR",
	}}, stamp)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestRBNDirectoryStoredAndCheckpointed(t *testing.T) {
	parent := t.TempDir()
	store, err := Open(filepath.Join(parent, "store"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	d := rbnStoreFixture(t)
	ordinary := Record{Call: "KM3T-1", Grid: sql.NullString{String: "EM19", Valid: true}, GridDerived: true}
	if err := store.Upsert(ordinary); err != nil {
		t.Fatal(err)
	}
	if missing, err := store.ReadRBNDirectory(); err != nil || !missing.ImportedAt.IsZero() {
		t.Fatalf("legacy absent directory = %+v, %v", missing, err)
	}
	if err := store.TryWriteRBNDirectory(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Get("KM3T-1"); err != nil || got == nil || got.Grid != ordinary.Grid || !got.GridDerived {
		t.Fatalf("ordinary grid affected by import: %+v, %v", got, err)
	}
	if count, err := store.Count(); err != nil || count != 1 {
		t.Fatalf("ordinary grid count = %d, %v", count, err)
	}
	if removed, err := store.PurgeOlderThan(time.Now().Add(24 * time.Hour)); err != nil || removed != 1 {
		t.Fatalf("ordinary purge = %d, %v", removed, err)
	}
	checkpoint := filepath.Join(parent, "checkpoint")
	if err := store.Checkpoint(checkpoint); err != nil {
		t.Fatal(err)
	}
	stats, err := VerifyCheckpoint(t.Context(), checkpoint, time.Second)
	if err != nil || stats.Records != 0 || stats.RBNDirectoryErr != nil {
		t.Fatalf("checkpoint verify: %+v, %v", stats, err)
	}
	restored, err := Open(checkpoint, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	committed, err := restored.ReadRBNDirectory()
	if loc, ok := committed.LookupReceiver("KM3T-2-#"); err != nil || !ok || loc.Grid != "FN31PR" || !loc.LastListedAt.Equal(d.ImportedAt) {
		t.Fatalf("checkpoint directory = %+v, %v; match %+v, %v", committed, err, loc, ok)
	}
}

func TestRBNDirectoryOptionalDecodeErrors(t *testing.T) {
	parent := t.TempDir()
	store, err := Open(filepath.Join(parent, "store"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Upsert(Record{Call: "KM3T", Grid: sql.NullString{String: "FN42", Valid: true}}); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		raw  []byte
		want error
	}{
		{[]byte{rbnDirectoryVersion}, ErrMalformedRBNDirectory},
		{[]byte{rbnDirectoryVersion, 0x02, 0x03}, ErrMalformedRBNDirectory},
		{[]byte{0x7f}, ErrUnsupportedRBNDirectory},
		{append([]byte{rbnDirectoryVersion}, make([]byte, rbnDirectoryMaxBytes)...), ErrMalformedRBNDirectory},
	} {
		if err := store.db.Set([]byte(rbnDirectoryKey), tc.raw, pebble.Sync); err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReadRBNDirectory(); !errors.Is(err, tc.want) {
			t.Fatalf("optional decode = %v, want %v", err, tc.want)
		}
		checkpoint := filepath.Join(parent, fmt.Sprintf("checkpoint-%d", i))
		if err := store.Checkpoint(checkpoint); err != nil {
			t.Fatal(err)
		}
		stats, err := VerifyCheckpoint(t.Context(), checkpoint, time.Second)
		if err != nil || stats.Records != 1 || !errors.Is(stats.RBNDirectoryErr, tc.want) {
			t.Fatalf("optional warning changed ordinary verdict: %+v, %v", stats, err)
		}
	}
	_, err = readRBNDirectory(func([]byte) ([]byte, io.Closer, error) {
		return nil, nil, io.ErrUnexpectedEOF
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrMalformedRBNDirectory) {
		t.Fatalf("physical read error classified as application corruption: %v", err)
	}
}

func TestRBNDirectoryCodecMaximumWidth(t *testing.T) {
	nodes := make(map[string]string, rbnlocation.MaxNodes)
	for i := range rbnlocation.MaxNodes {
		nodes[fmt.Sprintf("N0RBN-%09d", i)] = "FN31PR"
	}
	now := rbnStoreFixture(t).ImportedAt
	d, _, err := (rbnlocation.Directory{}).Merge(rbnlocation.Listing{Nodes: nodes}, now)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := encodeRBNDirectory(d)
	if err != nil || len(raw) != 126_987 {
		t.Fatalf("the largest valid v1 image is 126,987 bytes, got %d: %v", len(raw), err)
	}
	reopened, err := decodeRBNDirectory(raw)
	if loc, ok := reopened.LookupReceiver("N0RBN-000004095-#"); err != nil || !ok || loc.Grid != "FN31PR" {
		t.Fatalf("maximum-width receiver missing after decode: %+v, %v, %v", loc, ok, err)
	}
}

func parkRBNStoreWriter(t *testing.T, store *Store) func() {
	t.Helper()
	unread := make(chan writeResult)
	store.writes <- writeRequest{kind: writeUpsertBatch, resp: unread}
	// Queuing a second request proves the writer received the first. A
	// non-nil unbuffered reply fences it until the test explicitly releases.
	store.writes <- writeRequest{kind: writeUpsertBatch}
	var once sync.Once
	release := func() { once.Do(func() { <-unread }) }
	t.Cleanup(release)
	return release
}

func waitRBNStoreCondition(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for actual store writer state")
		}
		runtime.Gosched()
	}
}

func TestRBNDirectorySkipsFullQueueAndContendedLock(t *testing.T) {
	store, err := Open(t.TempDir(), Options{WriteQueueDepth: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	release := parkRBNStoreWriter(t, store)
	d := rbnStoreFixture(t)
	tryBusy := func() {
		t.Helper()
		result := make(chan error, 1)
		go func() { result <- store.TryWriteRBNDirectory(t.Context(), d) }()
		select {
		case err := <-result:
			if !errors.Is(err, ErrRBNDirectoryBusy) || len(store.writes) != 1 {
				t.Fatalf("optional admission = %v with %d queued", err, len(store.writes))
			}
		case <-time.After(3 * time.Second):
			t.Fatal("optional RBN admission waited on the shared writer")
		}
	}
	tryBusy()
	ordinary := make(chan error, 1)
	go func() { ordinary <- store.Upsert(Record{Call: "KM3T"}) }()
	waitRBNStoreCondition(t, func() bool {
		if !store.mu.TryLock() {
			return true
		}
		store.mu.Unlock()
		return false
	})
	tryBusy()
	release()
	if err := <-ordinary; err != nil {
		t.Fatal(err)
	}
	if got, err := store.ReadRBNDirectory(); err != nil || !got.ImportedAt.IsZero() {
		t.Fatalf("a skipped request wrote the directory: %+v, %v", got, err)
	}
}

func TestRBNDirectoryAdmittedWriteDrainsAfterCancellation(t *testing.T) {
	path := t.TempDir()
	store, err := Open(path, Options{WriteQueueDepth: 1})
	if err != nil {
		t.Fatal(err)
	}
	var closeOnce sync.Once
	closeStore := func() { closeOnce.Do(func() { _ = store.Close() }) }
	t.Cleanup(closeStore)
	release := parkRBNStoreWriter(t, store)
	<-store.writes // Remove the queue-full witness while the writer stays parked.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d := rbnStoreFixture(t)
	result := make(chan error, 1)
	go func() { result <- store.TryWriteRBNDirectory(ctx, d) }()
	waitRBNStoreCondition(t, func() bool { return len(store.writes) == 1 })
	cancel()
	closed := make(chan struct{})
	go func() { closeStore(); close(closed) }()
	waitRBNStoreCondition(t, func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.closed
	})
	select {
	case err := <-result:
		t.Fatalf("accepted writer escaped before commit: %v", err)
	case <-closed:
		t.Fatal("store closed before admitted write drained")
	default:
	}
	release()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	<-closed
	reopened, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	committed, err := reopened.ReadRBNDirectory()
	if loc, ok := committed.LookupReceiver("KM3T-1-#"); err != nil || !ok || loc.Grid != "FN42ET" {
		t.Fatalf("admitted write did not survive reopen: %+v, %v", committed, err)
	}
}
