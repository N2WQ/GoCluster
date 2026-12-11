package clublog

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	crashFixtureDirectory     = "GOCLUSTER_CLUBLOG_CRASH_FIXTURE_DIR"
	crashFixtureURL           = "GOCLUSTER_CLUBLOG_CRASH_FIXTURE_URL"
	crashFixtureAuthority     = "GOCLUSTER_CLUBLOG_CRASH_FIXTURE_CA"
	crashFixtureBeforeReplace = "GOCLUSTER_CLUBLOG_CRASH_FIXTURE_BEFORE_REPLACE"
)

func TestClubLogCrashChild(t *testing.T) {
	dir := os.Getenv(crashFixtureDirectory)
	if dir == "" {
		return
	}
	origin, err := url.Parse(os.Getenv(crashFixtureURL))
	if err != nil || origin.Scheme != "https" || origin.Hostname() != "127.0.0.1" || origin.Port() == "" ||
		origin.User != nil || origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" {
		t.Fatal("expected local synthetic Club Log endpoint")
	}
	cert, err := os.ReadFile(os.Getenv(crashFixtureAuthority)) // #nosec G304 -- The supervisor passes the generated loopback fixture certificate.
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		t.Fatal("invalid local fixture authority")
	}
	s, err := Open(Options{Directory: dir, Callsign: "N2WQ", Token: "cl_synthetic", Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	clock := &wireClock{at: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)}
	s.now, s.origin = clock.now, origin.String()
	s.transport.TLSClientConfig.RootCAs = roots
	s.delay = func(ctx context.Context, until time.Time) bool {
		if until.After(clock.now()) {
			clock.set(until)
		}
		return ctx.Err() == nil
	}
	if marker := os.Getenv(crashFixtureBeforeReplace); marker != "" {
		s.write = func(path string, value any) error {
			if state, ok := value.(*journal); ok && state.Pending && filepath.Base(path) == stateFile {
				return writeJSONReplacing(path, value, func(_, _ string) error {
					if err := os.WriteFile(marker, []byte("ready"), 0o600); err != nil {
						return err
					}
					<-t.Context().Done()
					return t.Context().Err()
				})
			}
			return writeJSON(path, value)
		}
	}
	s.Run(t.Context())
	t.Fatal("child returned before the supervisor killed it")
}

func TestClubLogKillAfterWireSendPreservesChargeAcrossProcessRestart(t *testing.T) {
	onWire := make(chan struct{})
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
		switch count {
		case 1, 2:
			writeRankFixture(w, r)
		case 3:
			// The server read the actual TLS request. Withhold every HTTP
			// response byte until the child is killed.
			close(onWire)
			<-r.Context().Done()
		default:
			w.WriteHeader(444)
			_, _ = io.WriteString(w, "invalid provider body")
		}
	})
	dir := t.TempDir()
	child, done, childContext, output := startCrashFixture(t, p, dir, "")
	select {
	case err := <-done:
		t.Fatalf("child quit before the crash point: %v\n%s", err, output.String())
	case <-childContext.Done():
		<-done
		t.Fatalf("child never reached the crash point: %s", output.String())
	case <-onWire:
		if err := child.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err == nil {
			t.Fatal("child completed without the forced termination")
		}
	}
	owner := identity{Version: diskVersion, Callsign: "N2WQ"}
	before, err := loadJournal(dir, owner)
	if err != nil {
		t.Fatal(err)
	}
	calls := p.calls()
	firstOptional, _ := cellKey(160, modeCW)
	if len(calls) != 3 || calls[2].path != "/api/v1/most-wanted?mode=1&band=160&club=0" ||
		!before.Pending || before.AttemptKey != firstOptional+1 || before.Quota.DayUsed != 3 ||
		!before.LastFailure.IsZero() {
		t.Fatal("the third request or its unknown journal outcome was missing at child termination")
	}

	startup := fixtureCycle(t, p, dir)
	firstAllowed := p.clock.now().Add(6 * time.Hour)
	if startup.state.Pending || startup.state.ResumeKey != firstOptional+1 ||
		startup.state.Quota.DayUsed != 3 || !startup.state.DeferUntil.Equal(firstAllowed) {
		t.Fatal("restart did not recover the unresolved request and its charge")
	}
	if rank, world := startup.Rank(291, "160m", "CW"); rank != 10 || !world {
		t.Fatal("restart did not restore the durably fetched world ranking")
	}
	run, stop := context.WithCancel(t.Context())
	defer stop()
	startup.delay = func(_ context.Context, until time.Time) bool {
		if !until.Equal(firstAllowed) {
			t.Errorf("until=%v want %v", until, firstAllowed)
		}
		stop()
		return false
	}
	if err := startup.run(run); err != nil || len(p.calls()) != 3 {
		t.Fatalf("launch sent before the persisted backoff: %v", err)
	}

	p.clock.set(firstAllowed)
	eligible := fixtureCycle(t, p, dir)
	if err := eligible.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	final := fixtureCycle(t, p, dir)
	calls = p.calls()
	if len(calls) != 4 || calls[3].path != calls[2].path || final.state.Stop != 444 || final.state.Quota.DayUsed != 4 {
		t.Fatal("did not resume only the original request or retain its subsequent stop")
	}
}

// The child uses the same implementation and loopback provider as the parent.
func startCrashFixture(t *testing.T, p *fixtureProvider, dir, marker string) (*exec.Cmd, <-chan error, context.Context, *bytes.Buffer) {
	t.Helper()
	authority := filepath.Join(dir, "local-fixture.pem")
	if err := os.WriteFile(authority, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.server.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	childContext, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	child := exec.CommandContext(childContext, executable, "-test.run=^TestClubLogCrashChild$", "-test.timeout=20s") // #nosec G204 -- Stable runner executable; exact test and arguments.
	child.Env = append(child.Environ(), crashFixtureDirectory+"="+dir, crashFixtureURL+"="+p.server.URL,
		crashFixtureAuthority+"="+authority, crashFixtureBeforeReplace+"="+marker)
	output := new(bytes.Buffer)
	child.Stdout, child.Stderr = output, output
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- child.Wait() }()
	return child, done, childContext, output
}

func TestClubLogKillBeforeReplacementBoundsScratchWithoutCharging(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, _ *http.Request, _ int) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	dir := t.TempDir()
	base := fixtureCycle(t, p, dir)
	// Preseed the cycle marker so the comparison isolates the charge write,
	// not the legitimate cycle-start write that precedes it.
	base.state.CycleID = requestID{1}
	if err := base.saveState(); err != nil {
		t.Fatal(err)
	}
	journalPath := filepath.Join(dir, stateFile)
	before, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	// Keep the supervisor signal outside the state directory.
	marker := filepath.Join(t.TempDir(), "scratch-synced")
	for range 2 {
		child, done, ctx, output := startCrashFixture(t, p, dir, marker)
		tick := time.NewTicker(10 * time.Millisecond)
	waitForScratch:
		for {
			select {
			case err := <-done:
				tick.Stop()
				t.Fatalf("child exited before replacement: %v: %s", err, output)
			case <-ctx.Done():
				tick.Stop()
				<-done
				t.Fatalf("child did not reach durable scratch: %s", output)
			case <-tick.C:
				if _, err := os.Stat(marker); err == nil {
					break waitForScratch
				}
			}
		}
		tick.Stop()
		if err := child.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err == nil {
			t.Fatal("child completed without forced termination")
		}
		if err := os.Remove(marker); err != nil {
			t.Fatal(err)
		}
		entries, err := filepath.Glob(filepath.Join(dir, ".clublog-*"))
		if err != nil || len(entries) != 1 || filepath.Base(entries[0]) != scratchName {
			t.Fatalf("unexpected replacement residue: %v: %v", entries, err)
		}
		after, err := os.ReadFile(journalPath)
		if err != nil || !bytes.Equal(before, after) || len(p.calls()) != 0 {
			t.Fatal("interrupted replacement changed the previous charge or put a request on the wire")
		}
	}
	if err := base.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	after, err := loadJournal(dir, base.owner)
	if err != nil || after.Quota.DayUsed != 1 || after.Stop != stopAuth || len(p.calls()) != 1 {
		t.Fatal("the next writer did not persist exactly one charge and the provider rejection")
	}
	if _, err := os.Stat(filepath.Join(dir, scratchName)); !os.IsNotExist(err) {
		t.Fatalf("successful recovery left a scratch file: %v", err)
	}
}

func TestClubLogOwnershipRecoversOnlyAPristineUnmarkedJournal(t *testing.T) {
	owner := identity{Version: diskVersion, Callsign: "N2WQ"}
	t.Run("initial marker write interrupted", func(t *testing.T) {
		dir := t.TempDir()
		pristine := journal{identity: owner}
		if err := writeJSON(filepath.Join(dir, stateFile), &pristine); err != nil {
			t.Fatal(err)
		}
		got, err := prepareJournal(dir, owner)
		if err != nil || *got != pristine {
			t.Fatalf("pristine recovery failed: %v", err)
		}
		var recorded identity
		if err := readJSON(filepath.Join(dir, ownerFile), &recorded); err != nil || recorded != owner {
			t.Fatalf("ownership did not persist: %v", err)
		}
		// A lost journal after recording ownership is never a fresh start,
		// even if no successful request has produced a ranking cache yet.
		if err := os.Remove(filepath.Join(dir, stateFile)); err != nil {
			t.Fatal(err)
		}
		if _, err := prepareJournal(dir, owner); err == nil {
			t.Fatal("missing journal was reset after recording ownership")
		}
	})
	t.Run("unmarked non-pristine journal", func(t *testing.T) {
		dir := t.TempDir()
		old := journal{identity: owner, Quota: allowance{DayUsed: 3}}
		if err := writeJSON(filepath.Join(dir, stateFile), &old); err != nil {
			t.Fatal(err)
		}
		if _, err := prepareJournal(dir, owner); err == nil {
			t.Fatal("unmarked journal with a prior charge was treated as pristine")
		}
	})
	t.Run("unmarked pristine journal with prior cache", func(t *testing.T) {
		dir := t.TempDir()
		if err := writeJSON(filepath.Join(dir, stateFile), &journal{identity: owner}); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, cacheFile), []byte("previous cache"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := prepareJournal(dir, owner); err == nil {
			t.Fatal("unmarked directory with a cache was treated as pristine")
		}
	})
}

func TestClubLogModeGroupsCoverTheShippedTaxonomy(t *testing.T) {
	source, err := os.ReadFile(filepath.Join("..", "..", "data", "config", "spot_taxonomy.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Modes []struct {
			Name string
		}
	}
	if err := yaml.Unmarshal(source, &config); err != nil {
		t.Fatal(err)
	}
	expected := map[string]int{
		"CW":  1,
		"SSB": 2, "USB": 2, "LSB": 2,
		"RTTY": 3, "PSK": 3, "FT8": 3, "FT4": 3, "FT2": 3, "JS8": 3, "MSK144": 3, "WSPR": 3,
		"SSTV": 0, "UNKNOWN": 0,
	}
	for _, mode := range config.Modes {
		group, known := expected[mode.Name]
		if !known || modeGroup(mode.Name) != group {
			t.Errorf("mode %q has no independently specified Club Log group (got %d, expected %d)", mode.Name, modeGroup(mode.Name), group)
		}
		delete(expected, mode.Name)
	}
	if len(expected) != 0 {
		t.Fatalf("expected mode names missing from shipped taxonomy: %v", expected)
	}

	var snapshot Snapshot
	now := time.Now().UTC()
	snapshot.lists[0].Fetched, snapshot.lists[0].Ranks[291] = now, 40
	dataKey, _ := cellKey(20, 3)
	snapshot.lists[dataKey].Fetched, snapshot.lists[dataKey].Ranks[291] = now, 12
	for _, unknown := range []string{"AM", "FM", "DIGI", ""} {
		if rank, world := snapshot.Rank(291, "20m", unknown); rank != 40 || !world {
			t.Errorf("unrecognized mode %q rank=(%d,%t), expected world rank", unknown, rank, world)
		}
	}
	if rank, world := snapshot.Rank(291, "20m", "FT2"); rank != 12 || world {
		t.Errorf("FT2 rank=(%d,%t), expected Data rank", rank, world)
	}
}
