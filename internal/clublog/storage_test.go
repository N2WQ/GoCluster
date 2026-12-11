package clublog

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestClubLogScratchRecoveryPreservesOtherFiles(t *testing.T) {
	dir := t.TempDir()
	neighbor := filepath.Join(dir, "operator-owned")
	scratch := filepath.Join(dir, scratchName)
	state := filepath.Join(dir, stateFile)
	const contents = "keep these bytes"
	if err := os.WriteFile(neighbor, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(neighbor, scratch); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(state, identity{Version: diskVersion, Callsign: "N2WQ"}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(neighbor)
	if err != nil || string(data) != contents {
		t.Fatal("recovering the reserved name altered the linked file")
	}
	if err := os.Mkdir(scratch, 0o700); err != nil {
		t.Fatal(err)
	}
	unsafe := filepath.Join(scratch, "untouched")
	if err := os.WriteFile(unsafe, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(state, identity{Version: diskVersion, Callsign: "N3ABC"}); err == nil {
		t.Fatal("replaced state despite an unexpected entry at the reserved name")
	}
	data, err = os.ReadFile(unsafe)
	if err != nil || string(data) != contents {
		t.Fatal("a refusal damaged the unexpected entry")
	}
	var owner identity
	if err := readJSON(state, &owner); err != nil || owner.Callsign != "N2WQ" {
		t.Fatal("a refusal changed the published state")
	}
}

func TestClubLogCacheReaderLeavesJournalForFetcher(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, _ *http.Request, _ int) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	dir := t.TempDir()
	writer := fixtureCycle(t, p, dir)
	path := filepath.Join(dir, stateFile)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := Open(Options{Directory: dir, Callsign: "N2WQ", Token: "invalid"})
	if err != nil {
		t.Fatal(err)
	}
	// Even a future accidental startup can only reach this fixture origin.
	reader.origin = p.server.URL
	reader.transport.TLSClientConfig.RootCAs = writer.transport.TLSClientConfig.RootCAs
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader.Run(ctx)
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) || len(p.calls()) != 0 {
		t.Fatal("read-only startup sent a request or changed durable state")
	}
	if ctx.Err() != nil || reader.Status().Reason != "credential unavailable" {
		t.Fatal("cache-only startup did not exit with the expected pause reason")
	}
	if _, err := os.Stat(filepath.Join(dir, lockName)); !os.IsNotExist(err) {
		t.Fatalf("the reader created a directory lock: %v", err)
	}
	// The authenticated startup must reach the provider and persist its 401,
	// rather than pausing behind a cache reader or treating the stop as local.
	run, stop := context.WithCancel(t.Context())
	defer stop()
	writer.delay = func(context.Context, time.Time) bool {
		stop()
		return false
	}
	writer.Run(run)
	saved, err := loadJournal(dir, writer.owner)
	if err != nil || saved.Stop != stopAuth || saved.Quota.DayUsed != 1 || len(p.calls()) != 1 {
		t.Fatal("the legitimate fetcher could not use the directory or retain the charged 401")
	}
}

func TestClubLogCacheReaderDoesNotCreateStateOnEmptyStartup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing", "clublog")
	reader, err := Open(Options{Directory: dir, Callsign: "N2WQ"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader.Run(ctx)
	if _, err := os.Stat(filepath.Dir(dir)); !errors.Is(err, os.ErrNotExist) || ctx.Err() != nil {
		t.Fatalf("empty cache-only startup created state or waited: %v, %v", err, ctx.Err())
	}
	if rank, _ := reader.Rank(1, "20m", "CW"); rank != 0 {
		t.Fatal("empty cache unexpectedly supplied a rank")
	}
}
