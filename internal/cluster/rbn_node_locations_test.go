package cluster

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/gridstore"
	"dxcluster/internal/rbnlocation"
	"dxcluster/rbn"
	"github.com/cockroachdb/pebble"
	"gopkg.in/yaml.v3"
)

func newRBNDirectoryRuntime(t *testing.T, present, enabled bool) *clusterRuntime {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(filepath.Join("..", "..", "data", "config"))); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "data.yaml")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := yaml.Unmarshal(body, &settings); err != nil {
		t.Fatal(err)
	}
	if present {
		settings["rbn_node_locations"] = map[string]bool{"enabled": enabled}
	} else {
		delete(settings, "rbn_node_locations")
	}
	body, err = yaml.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.GridDBPath = filepath.Join(t.TempDir(), "grid")
	cfg.GridBlockCacheMB, cfg.GridMemTableSizeMB = 1, 1
	r := &clusterRuntime{ctx: t.Context(), cfg: cfg, gridStoreHandle: newGridStoreHandle(nil)}
	t.Cleanup(r.retireGridStore)
	return r
}

type rbnDirectoryClock struct {
	now    time.Time
	delays chan time.Duration
	wake   chan time.Time
}

func newRBNDirectoryClock(now time.Time) *rbnDirectoryClock {
	return &rbnDirectoryClock{now: now, delays: make(chan time.Duration), wake: make(chan time.Time)}
}

func (c *rbnDirectoryClock) ops(fetch func(context.Context) (rbnlocation.Listing, error)) rbnDirectoryOps {
	return rbnDirectoryOps{now: func() time.Time { return c.now }, fetch: fetch, wait: func(ctx context.Context, delay time.Duration) bool {
		select {
		case c.delays <- delay:
		case <-ctx.Done():
			return false
		}
		select {
		case c.now = <-c.wake:
			return true
		case <-ctx.Done():
			return false
		}
	}}
}

func (c *rbnDirectoryClock) expect(t *testing.T, want time.Duration) {
	t.Helper()
	select {
	case delay := <-c.delays:
		if delay != want {
			t.Fatalf("wait = %v, want %v", delay, want)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for next directory schedule")
	}
}

func (c *rbnDirectoryClock) advance(t *testing.T, now time.Time) {
	t.Helper()
	select {
	case c.wake <- now:
	case <-time.After(4 * time.Second):
		t.Fatal("directory worker did not wait")
	}
}

func TestRBNDirectoryRuntimeImportAndLookup(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "rbn", "testdata", "node_locations.html"))
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		if requests.Add(1) == 2 {
			_, _ = w.Write([]byte("<tr><td>partial"))
			return
		}
		_, _ = w.Write(fixture)
	}))
	defer server.Close()
	fetch := func(ctx context.Context) (rbnlocation.Listing, error) {
		return rbn.FetchNodeLocations(ctx, server.URL, "test")
	}
	slot := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	for _, present := range []bool{false, true} {
		r := newRBNDirectoryRuntime(t, present, false)
		if !r.initializeGridStoreWithRBNDirectory(newRBNDirectoryClock(slot).ops(fetch)) || r.rbnDirectoryDone != nil {
			t.Fatal("disabled or older config unexpectedly started the importer")
		}
		r.retireGridStore()
	}
	if requests.Load() != 0 {
		t.Fatal("disabled importer contacted source")
	}
	r := newRBNDirectoryRuntime(t, true, true)
	clock := newRBNDirectoryClock(slot.Add(-time.Second))
	if !r.initializeGridStoreWithRBNDirectory(clock.ops(fetch)) || r.rbnDirectoryDone == nil {
		t.Fatal("enabled grid startup omitted importer")
	}
	clock.expect(t, time.Second)
	if got := requests.Load(); got != 0 {
		t.Fatalf("startup issued %d requests", got)
	}
	for _, ordinary := range []gridstore.Record{
		{Call: "KM3T-1", Grid: sql.NullString{String: "EM19", Valid: true}, GridDerived: true},
		{Call: "KM3T-3", Grid: sql.NullString{String: "EM32", Valid: true}},
	} {
		if err := r.gridStoreHandle.Store().Upsert(ordinary); err != nil {
			t.Fatal(err)
		}
	}
	clock.advance(t, slot)
	clock.expect(t, 24*time.Hour)
	clock.advance(t, slot.Add(24*time.Hour)) // This response is malformed.
	clock.expect(t, 24*time.Hour)
	if got := requests.Load(); got != 2 {
		t.Fatalf("scheduled requests = %d, want 2", got)
	}
	r.retireGridStore()
	waitGridRetirement(t, r.rbnDirectoryDone)
	reopened, err := gridstore.Open(r.cfg.GridDBPath, gridRetirementStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	directory, err := reopened.ReadRBNDirectory()
	if err != nil || !directory.ImportedAt.Equal(slot) || len(directory.Locations) != 7 {
		t.Fatalf("persisted image after failed refresh = %+v, %v", directory, err)
	}
	for wire, grid := range map[string]string{
		"KM3T-1-#": "FN42ET", " km3t-2-# ": "FN31PR", "KM3T-2-#": "FN31PR", "KM3T": "FN20",
		"KM3T/P-#": "FM19", "KM3T/P": "FM19", "DG6FL": "JN49DW", "DL9NDV-RP-#": "JO31AB",
		"EA8/KM3T-123456-#": "IL38BP",
	} {
		loc, ok := directory.LookupReceiver(wire)
		if !ok || loc.Grid != grid || !loc.LastListedAt.Equal(slot) {
			t.Errorf("LookupReceiver(%q) = %+v, %v, want %s at %s", wire, loc, ok, grid, slot)
		}
	}
	for _, wire := range []string{"KM3T-3-#", "KM3T-1-#-#", "KM3T-1-#-2", "KM3T-1 -#", "EA8/KM3T-1234567-#"} {
		if loc, ok := directory.LookupReceiver(wire); ok {
			t.Errorf("LookupReceiver(%q) = %+v, want miss", wire, loc)
		}
	}
	for call, grid := range map[string]string{"KM3T-1": "EM19", "KM3T-3": "EM32"} {
		rec, err := reopened.Get(call)
		if err != nil || rec == nil || !rec.Grid.Valid || rec.Grid.String != grid || rec.GridDerived != (call == "KM3T-1") {
			t.Errorf("ordinary Get(%s) = %+v, %v", call, rec, err)
		}
	}
	if count, err := reopened.Count(); err != nil || count != 2 {
		t.Fatalf("ordinary count = %d, %v", count, err)
	}
}

func TestRBNDirectorySchedulerBackwardAndMissedDays(t *testing.T) {
	r := newRBNDirectoryRuntime(t, true, true)
	slot := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	clock := newRBNDirectoryClock(slot.Add(-30 * time.Second))
	var calls atomic.Int32
	if !r.initializeGridStoreWithRBNDirectory(clock.ops(func(context.Context) (rbnlocation.Listing, error) {
		calls.Add(1)
		return rbnlocation.Listing{}, io.ErrUnexpectedEOF
	})) {
		t.Fatal("grid initialization failed")
	}
	clock.expect(t, 30*time.Second)
	clock.advance(t, slot)
	clock.expect(t, 24*time.Hour)
	clock.advance(t, slot.Add(-10*time.Second))
	clock.expect(t, 24*time.Hour+10*time.Second)
	clock.advance(t, slot.Add(4*24*time.Hour+time.Minute))
	clock.expect(t, 24*time.Hour-time.Minute)
	if calls.Load() != 1 {
		t.Fatalf("expected only the first logical attempt, got %d", calls.Load())
	}
	r.retireGridStore()
	waitGridRetirement(t, r.rbnDirectoryDone)
}

func TestRBNDirectorySchedulerWaitsForAvailableStore(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	slot := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	clock := newRBNDirectoryClock(slot.Add(-time.Second))
	var requests atomic.Int32
	handle := newGridStoreHandle(nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runRBNDirectoryScheduler(ctx, handle, clock.ops(func(context.Context) (rbnlocation.Listing, error) {
			requests.Add(1)
			return rbnlocation.Listing{Nodes: map[string]string{"KM3T-1": "FN42ET"}}, nil
		}))
	}()
	clock.expect(t, time.Second)
	clock.advance(t, slot)
	clock.expect(t, 24*time.Hour)
	if requests.Load() != 0 {
		t.Fatal("unavailable store initiated an HTTP attempt")
	}
	store, err := gridstore.Open(t.TempDir(), gridRetirementStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		<-done
		_ = store.Close()
	}()
	handle.Set(store)
	clock.advance(t, slot.Add(24*time.Hour))
	clock.expect(t, 24*time.Hour)
	directory, err := store.ReadRBNDirectory()
	if err != nil || len(directory.Locations) != 1 || requests.Load() != 1 {
		t.Fatalf("next slot after store publication: %+v, %v; requests %d", directory, err, requests.Load())
	}
}

func TestRBNDirectoryRuntimeCancelsFetch(t *testing.T) {
	r := newRBNDirectoryRuntime(t, true, true)
	slot := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	clock := newRBNDirectoryClock(slot.Add(-time.Second))
	entered, ended := make(chan struct{}), make(chan struct{})
	fetchCanceled, releaseFetch := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFetch) }) }
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		close(entered)
		<-req.Context().Done()
		close(ended)
	}))
	defer server.Close()
	defer r.retireGridStore()
	defer release()
	if !r.initializeGridStoreWithRBNDirectory(clock.ops(func(ctx context.Context) (rbnlocation.Listing, error) {
		listing, err := rbn.FetchNodeLocations(ctx, server.URL, "test")
		close(fetchCanceled)
		<-releaseFetch
		return listing, err
	})) {
		t.Fatal("grid initialization failed")
	}
	clock.expect(t, time.Second)
	clock.advance(t, slot)
	waitGridRetirement(t, entered)
	retired := make(chan struct{})
	go func() { r.retireGridStore(); close(retired) }()
	waitGridRetirement(t, ended)
	waitGridRetirement(t, fetchCanceled)
	// Retirement uses the same receive for each grid owner. Rule out earlier
	// joins before attributing a parked receive to the held directory fetch.
	waitGridRetirement(t, r.gridCheckpointDone)
	waitGridRetirement(t, r.gridIntegrityDone)
	if r.gridRecoveryDone != nil {
		waitGridRetirement(t, r.gridRecoveryDone)
	}
	assertGridRetirementBlocked(t, retired)
	if _, err := r.gridStoreHandle.Store().ReadRBNDirectory(); err != nil {
		t.Fatalf("grid store unreadable while fetch owner still active: %v", err)
	}
	release()
	waitGridRetirement(t, retired)
	waitGridRetirement(t, r.rbnDirectoryDone)
}

type readFaultRBNDirectoryStore struct {
	*gridstore.Store
}

func (s readFaultRBNDirectoryStore) ReadRBNDirectory() (rbnlocation.Directory, error) {
	return rbnlocation.Directory{}, io.ErrUnexpectedEOF
}

func TestRBNDirectoryRefreshPreservesCommittedTime(t *testing.T) {
	store, err := gridstore.Open(t.TempDir(), gridRetirementStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	stamp := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	listing := rbnlocation.Listing{Nodes: map[string]string{"KM3T-1": "FN42ET"}}
	original, _, err := (rbnlocation.Directory{}).Merge(listing, stamp)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.TryWriteRBNDirectory(t.Context(), original); err != nil {
		t.Fatal(err)
	}
	ops := rbnDirectoryOps{
		now: func() time.Time { return stamp.Add(-time.Second) },
		fetch: func(context.Context) (rbnlocation.Listing, error) {
			t.Error("backward clock or physical read error initiated a fetch")
			return listing, nil
		},
	}
	if _, prev, err := refreshRBNDirectory(t.Context(), store, ops); err == nil || !prev.Equal(stamp) {
		t.Fatalf("backward update = %v, %v", prev, err)
	}
	if _, _, err := refreshRBNDirectory(t.Context(), readFaultRBNDirectoryStore{store}, ops); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("physical read failure = %v", err)
	}
	if got, err := store.ReadRBNDirectory(); err != nil || !reflect.DeepEqual(got, original) {
		t.Fatalf("skipped refresh changed the stored image: %+v, %v", got, err)
	}
}

func TestRBNDirectoryOptionalErrorsAllowOrdinaryRecovery(t *testing.T) {
	active := filepath.Join(t.TempDir(), "grid")
	root := gridCheckpointRoot(active)
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	opts := gridRetirementStoreOptions()
	stamp := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	for i, item := range []struct {
		grid, damagedKey string
	}{
		{"EM21", ""},
		{"EM22", "meta|rbn-directory"},
		{"EM23", "c|KM3T"},
	} {
		path := filepath.Join(root, stamp.Add(time.Duration(i)*time.Hour).Format(gridCheckpointNameLayoutUTC))
		store, err := gridstore.Open(path, opts)
		if err != nil {
			t.Fatal(err)
		}
		err = store.Upsert(gridstore.Record{Call: "KM3T", Grid: sql.NullString{String: item.grid, Valid: true}})
		closeErr := store.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("write checkpoint: %v, %v", err, closeErr)
		}
		if item.damagedKey != "" {
			writeRawDirectoryTestKey(t, path, item.damagedKey, []byte{1})
		}
	}
	reopened, selected, err := restoreGridStoreFromCheckpoint(t.Context(), active, opts)
	want := filepath.Join(root, stamp.Add(time.Hour).Format(gridCheckpointNameLayoutUTC))
	if err != nil || selected != want {
		t.Fatalf("selected checkpoint %q, %v; want %q", selected, err, want)
	}
	ordinary, err := reopened.Get("KM3T")
	if err != nil || ordinary == nil || ordinary.Grid.String != "EM22" {
		t.Fatalf("ordinary value from selected checkpoint = %+v, %v", ordinary, err)
	}
	if _, err := reopened.ReadRBNDirectory(); !errors.Is(err, gridstore.ErrMalformedRBNDirectory) {
		t.Fatalf("restored optional error = %v", err)
	}
	ops := rbnDirectoryOps{now: func() time.Time { return stamp }, fetch: func(context.Context) (rbnlocation.Listing, error) {
		return rbnlocation.Listing{Nodes: map[string]string{"KM3T-1": "FN42ET"}}, nil
	}}
	if _, _, err := refreshRBNDirectory(t.Context(), reopened, ops); err != nil {
		t.Fatalf("good import could not rebuild optional value: %v", err)
	}
	if repaired, err := reopened.ReadRBNDirectory(); err != nil || len(repaired.Locations) != 1 {
		t.Fatalf("repaired directory = %+v, %v", repaired, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	writeRawDirectoryTestKey(t, active, "meta|rbn-directory", []byte{127})
	reopened, err = gridstore.Open(active, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, _, err := refreshRBNDirectory(t.Context(), reopened, ops); !errors.Is(err, gridstore.ErrUnsupportedRBNDirectory) {
		t.Fatalf("unknown version refresh = %v", err)
	}
	if _, err := reopened.ReadRBNDirectory(); !errors.Is(err, gridstore.ErrUnsupportedRBNDirectory) {
		t.Fatalf("unknown optional value was replaced: %v", err)
	}
}

func writeRawDirectoryTestKey(t *testing.T, path, key string, value []byte) {
	t.Helper()
	db, err := pebble.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Set([]byte(key), value, pebble.Sync); err != nil {
		t.Fatal(err)
	}
}
