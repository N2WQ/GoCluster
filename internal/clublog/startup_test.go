package clublog

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestClubLogStartupRecreatesMissingStore(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "missing", "clublog")
	for _, name := range []string{"first start", "after directory removal"} {
		t.Run(name, func(t *testing.T) {
			if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected a missing state directory, got %v", err)
			}
			owner, err := checkedOwner("N2WQ")
			if err != nil {
				t.Fatal(err)
			}
			p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
				if count == 1 {
					state, err := loadJournal(dir, owner)
					if err != nil || !state.Pending || state.Quota.DayUsed != 1 {
						t.Errorf("first request arrived without its recorded charge: %v", err)
					}
				}
				writeRankFixture(w, r)
			})
			s := fixtureOpen(t, p, dir)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			advance := s.delay
			s.delay = func(ctx context.Context, until time.Time) bool {
				if until.Sub(p.clock.now()) > 24*time.Hour {
					cancel()
					return false
				}
				return advance(ctx, until)
			}
			s.Run(ctx)
			calls := p.calls()
			if len(calls) != 35 || calls[0].path != "/api/v1/me/usage?days=1" || s.Status().Lists != 34 {
				t.Fatalf("startup status=%+v, requests=%d", s.Status(), len(calls))
			}
			if rank, world := s.Rank(291, "20m", "CW"); rank != 1 || world {
				t.Fatalf("published rank=(%d,%t), want (1,false)", rank, world)
			}
			// Move the directory after the worker has released its lock.
			if err := os.Rename(dir, filepath.Join(root, name)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestClubLogStartupPausesBeforeNetwork(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		reason string
	}{
		{"blocked path", "state directory unavailable"},
		{"missing journal", "request journal unavailable or rejected"},
		{"corrupt journal", "request journal unavailable or rejected"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "parent", "clublog")
			p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) { writeRankFixture(w, r) })
			s := fixtureOpen(t, p, dir)
			if scenario.name == "blocked path" {
				if err := os.WriteFile(filepath.Dir(dir), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := writeJSON(filepath.Join(dir, ownerFile), s.owner); err != nil {
					t.Fatal(err)
				}
				if scenario.name == "corrupt journal" {
					if err := os.WriteFile(filepath.Join(dir, stateFile), []byte("invalid"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan struct{})
			go func() { defer close(done); s.Run(ctx) }()
			waitForStartupPause(t, s, cancel, done)
			if s.Status().Reason != scenario.reason || len(p.calls()) != 0 {
				t.Fatalf("startup status=%+v, requests=%d", s.Status(), len(p.calls()))
			}
		})
	}
}

func waitForStartupPause(t *testing.T, s *Service, cancel context.CancelFunc, done <-chan struct{}) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for s.Status().State != "paused" {
		select {
		case <-deadline.C:
			t.Fatalf("worker did not pause: %+v", s.Status())
		case <-done:
			t.Fatalf("worker exited before pause: %+v", s.Status())
		case <-ticker.C:
		}
	}
	cancel()
	select {
	case <-done:
	case <-deadline.C:
		t.Fatal("paused worker did not stop")
	}
}
