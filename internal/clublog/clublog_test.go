package clublog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type wireClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *wireClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *wireClock) set(at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = at
}

type fixtureConnectionKey struct{}

type wireEvidence struct {
	path, agent, remote, proto string
	connID                     uint64
	at                         time.Time
}

type fixtureProvider struct {
	server *httptest.Server
	clock  *wireClock
	mu     sync.Mutex
	wires  []wireEvidence
}

func newFixtureProvider(t testing.TB, respond func(http.ResponseWriter, *http.Request, int)) *fixtureProvider {
	t.Helper()
	p := &fixtureProvider{clock: &wireClock{at: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)}}
	p.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := p.clock.now()
		connID, _ := r.Context().Value(fixtureConnectionKey{}).(uint64)
		p.mu.Lock()
		p.wires = append(p.wires, wireEvidence{
			path: r.URL.RequestURI(), agent: r.UserAgent(), remote: r.RemoteAddr, proto: r.Proto,
			connID: connID, at: now,
		})
		count := len(p.wires)
		p.mu.Unlock()
		w.Header().Set("X-RateLimit-Scope", "general")
		w.Header().Set("X-RateLimit-Limit", "60")
		w.Header().Set("X-RateLimit-Remaining", "50")
		w.Header().Set("X-RateLimit-Limit-Day", "500")
		w.Header().Set("X-RateLimit-Remaining-Day", fmt.Sprint(500-count))
		w.Header().Set("X-RateLimit-Reset", fmt.Sprint((now.Unix()/60+1)*60))
		respond(w, r, count)
	}))
	// A later TCP connection may reuse the same remote port. ConnContext runs
	// once per accept and every request on a persistent connection shares its ID.
	var accepted atomic.Uint64
	p.server.Config.ConnContext = func(ctx context.Context, _ net.Conn) context.Context {
		return context.WithValue(ctx, fixtureConnectionKey{}, accepted.Add(1))
	}
	// Exercise the client protocol choice even when the server offers H2.
	p.server.EnableHTTP2 = true
	p.server.StartTLS()
	t.Cleanup(p.server.Close)
	return p
}

func (p *fixtureProvider) calls() []wireEvidence {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]wireEvidence(nil), p.wires...)
}

func fixtureOpen(t testing.TB, p *fixtureProvider, directory string) *Service {
	t.Helper()
	service, err := Open(Options{Directory: directory, Callsign: "N2WQ", Token: "cl_synthetic", Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	service.now, service.origin = p.clock.now, p.server.URL
	service.transport.TLSClientConfig.RootCAs = p.server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	service.delay = func(ctx context.Context, until time.Time) bool {
		if until.After(p.clock.now()) {
			p.clock.set(until)
		}
		return ctx.Err() == nil
	}
	return service
}

func fixtureCycle(t testing.TB, p *fixtureProvider, directory string) *Service {
	t.Helper()
	s := fixtureOpen(t, p, directory)
	var err error
	s.state, err = prepareJournal(directory, s.owner)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.recoverStartup(p.clock.now(), s.current.Load()); err != nil {
		t.Fatal(err)
	}
	return s
}

func writeRankFixture(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/api/v1/me/usage" {
		_, _ = io.WriteString(w, "{}")
		return
	}
	if r.URL.Query().Get("band") == "20" && r.URL.Query().Get("mode") == "1" {
		_, _ = io.WriteString(w, `{"1":291,"2":223}`)
		return
	}
	_, _ = io.WriteString(w, `{"10":291,"20":223,"30":227}`)
}

func checkFreshConnections(requests []wireEvidence) error {
	first := make(map[uint64]int, len(requests))
	for i, request := range requests {
		if request.connID == 0 {
			return fmt.Errorf("request %d missing accepted connection ID", i+1)
		}
		if previous, ok := first[request.connID]; ok {
			return fmt.Errorf("requests %d and %d reused connection %d (%s)", previous+1, i+1, request.connID, request.remote)
		}
		first[request.connID] = i
	}
	return nil
}

func TestClubLogConnectionIdentity(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) { writeRankFixture(w, r) })
	transport := newTransport()
	transport.TLSClientConfig.RootCAs = p.server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	transport.DisableKeepAlives = false
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	for i := range 3 {
		if i == 2 {
			client.CloseIdleConnections()
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, p.server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	calls := p.calls()
	if len(calls) != 3 || calls[0].connID != calls[1].connID || calls[1].connID == calls[2].connID {
		t.Fatalf("expected two requests on one connection then a new accept: %+v", calls)
	}
	if err := checkFreshConnections(calls[:2]); err == nil {
		t.Fatal("keep-alive reuse was accepted")
	}
	// Model port recycling without depending on the OS ephemeral port selection.
	calls[2].remote = calls[1].remote
	if err := checkFreshConnections(calls[1:]); err != nil {
		t.Fatal(err)
	}
}

func TestClubLogFullGridUsesFreshSerialHTTP1AndKeepsCachedRanks(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) { writeRankFixture(w, r) })
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	if err := s.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	requests := p.calls()
	if len(requests) != 35 {
		t.Fatalf("wire requests=%d, want 35", len(requests))
	}
	if requests[0].path != "/api/v1/me/usage?days=1" {
		t.Fatalf("expected usage first, got %q", requests[0].path)
	}
	if err := checkFreshConnections(requests); err != nil {
		t.Fatal(err)
	}
	paths := make(map[string]bool)
	for i, request := range requests {
		if request.proto != "HTTP/1.1" {
			t.Fatalf("request %d protocol=%q, want HTTP/1.1", i+1, request.proto)
		}
		if request.agent != "GoCluster/test (N2WQ)" {
			t.Fatalf("request %d user agent=%q, want GoCluster/test (N2WQ)", i+1, request.agent)
		}
		if paths[request.path] {
			t.Fatalf("request %d repeated path %q", i+1, request.path)
		}
		if i > 0 && request.at.Sub(requests[i-1].at) < 2*time.Second {
			t.Fatalf("request %d spacing=%v, want at least 2s", i+1, request.at.Sub(requests[i-1].at))
		}
		paths[request.path] = true
	}
	for _, band := range []int{160, 80, 60, 40, 30, 20, 17, 15, 12, 10, 6} {
		for _, mode := range []int{1, 2, 3} {
			if !paths[fmt.Sprintf("/api/v1/most-wanted?mode=%d&band=%d&club=0", mode, band)] {
				t.Errorf("missing band=%d mode=%d", band, mode)
			}
		}
	}
	if !paths["/api/v1/most-wanted?mode=0&band=0&club=0"] {
		t.Fatal("world ranking missing")
	}
	if rank, fallback := s.Rank(291, "20m", "CW"); rank != 1 || fallback {
		t.Fatalf("20m CW=(%d,%t)", rank, fallback)
	}
	if rank, world := s.Rank(227, "20m", "CW"); rank != 0 || world {
		t.Fatalf("missing entity in a present list received fallback (%d,%t)", rank, world)
	}
	if rank, fallback := s.Rank(227, "70cm", "CW"); rank != 30 || !fallback {
		t.Fatalf("out-of-scope band=(%d,%t)", rank, fallback)
	}
	if err := os.Remove(filepath.Join(dir, stateFile)); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(Options{Directory: dir, Callsign: "N2WQ"})
	if err != nil {
		t.Fatal(err)
	}
	if rank, _ := reopened.Rank(291, "20m", "CW"); rank != 1 {
		t.Fatal("missing credential or journal discarded the saved rank")
	}
	if _, err := prepareJournal(dir, s.owner); err == nil {
		t.Fatal("known account with a missing journal was initialized as new")
	}
}

func TestClubLogRejectsDuplicateOrUnusableRankingDocuments(t *testing.T) {
	for _, text := range []string{
		`[]`, `{}`, `{"01":291}`, `{"0":291}`, `{"1":"291"}`, `{"1":1024}`, `{"1":0}`,
		`{"1":291,"1":223}`, `{"1":291,"2":291}`, `{"1":291} null`, `{"1":291`,
		`{"65536":291}`, `{"1":291.0}`,
	} {
		if _, err := parseRanking(strings.NewReader(text)); err == nil {
			t.Errorf("accepted %s", text)
		}
	}
	parsed, err := parseRanking(strings.NewReader(`{"7":291,"2":223}`))
	if err != nil || parsed[291] != 7 || parsed[223] != 2 || parsed[227] != 0 {
		t.Fatalf("legitimate sparse ranks: (%d,%d,%d) %v", parsed[291], parsed[223], parsed[227], err)
	}
}

func TestClubLogMonthlyCyclesCoalesceAllThirtyFourRankings(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) { writeRankFixture(w, r) })
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	if err := s.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	first := p.calls()
	if len(first) != 35 || !s.state.NextCycle.Equal(p.clock.now().Add(30*24*time.Hour)) {
		t.Fatalf("initial cycle: %d calls; next %v", len(first), s.state.NextCycle)
	}
	old := s.current.Load()
	if !old.lists[cellCount-1].Fetched.After(old.lists[0].Fetched) {
		t.Fatal("fixture did not produce different per-list fetch times")
	}

	next := s.state.NextCycle
	p.clock.set(next.Add(-time.Second))
	waiter := fixtureOpen(t, p, dir)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waits, done := make(chan time.Time, 1), make(chan struct{})
	waiter.delay = func(ctx context.Context, deadline time.Time) bool {
		waits <- deadline
		<-ctx.Done()
		return false
	}
	go func() {
		waiter.Run(ctx)
		close(done)
	}()
	select {
	case wake := <-waits:
		if !wake.Equal(next) {
			t.Errorf("reopened worker scheduled wake at %v, want %v", wake, next)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not wait for the durable cycle deadline")
	}
	cancel()
	<-done
	if len(p.calls()) != 35 {
		t.Fatal("reopened worker did not remain idle before the next cycle")
	}
	s = fixtureCycle(t, p, dir)
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 35 {
		t.Fatalf("refresh started before durable deadline: %v, %d calls", err, len(p.calls()))
	}
	p.clock.set(next)
	if err := s.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := p.calls(); len(got) != 70 {
		t.Fatalf("first rollover used %d requests, want 35", len(got)-35)
	}
	if s.current.Load().Digest() != old.Digest() {
		t.Fatal("cycle IDs or fetch times changed the effective rankings digest")
	}
	for key, entry := range s.current.Load().lists {
		if !entry.Fetched.After(old.lists[key].Fetched) {
			t.Fatalf("list %d was skipped on healthy rollover", key)
		}
	}
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 70 {
		t.Fatalf("scheduler started an immediate follow-up run: %v, %d calls", err, len(p.calls()))
	}
	p.clock.set(s.state.NextCycle.Add(2 * refreshEvery))
	s = fixtureCycle(t, p, dir)
	if err := s.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := p.calls()
	if len(got) != 105 {
		t.Fatalf("after missing scheduled slots used %d requests, want 35", len(got)-70)
	}
	for i := 35; i < len(got); i++ {
		if got[i].path != first[i%35].path {
			t.Fatalf("request %d=%q, want %q", i, got[i].path, first[i%35].path)
		}
	}
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 105 {
		t.Fatalf("missed slots generated catch-up traffic: %v, %d calls", err, len(p.calls()))
	}
}

func TestClubLogAcceptedAttemptRecoveryRequiresExactDurableProof(t *testing.T) {
	for _, match := range []bool{true, false} {
		t.Run(fmt.Sprintf("attempt-match=%t", match), func(t *testing.T) {
			var p *fixtureProvider
			p = newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
				if count == 3 {
					p.clock.set(p.clock.now().Add(time.Second))
				}
				writeRankFixture(w, r)
			})
			dir := t.TempDir()
			s := fixtureCycle(t, p, dir)
			optional, _ := cellKey(160, modeCW)
			interrupted := errors.New("simulated stop after cache commit")
			s.write = func(path string, value any) error {
				if state, ok := value.(*journal); ok && !state.Pending && state.AttemptKey == optional+1 {
					return interrupted
				}
				return writeJSON(path, value)
			}
			if err := s.refresh(t.Context()); !errors.Is(err, interrupted) {
				t.Fatalf("interruption not injected: %v", err)
			}
			before, err := loadJournal(dir, s.owner)
			if err != nil || !before.Pending || before.Quota.DayUsed != 3 || len(p.calls()) != 3 {
				t.Fatalf("missing durable reservation: journal=%v requests=%d err=%v", before, len(p.calls()), err)
			}
			cache, err := loadCache(dir, s.owner)
			if err != nil || cache.lists[optional].AttemptID != before.AttemptID ||
				cache.lists[optional].CycleID != before.CycleID {
				t.Fatalf("cache did not record the accepted attempt: %v", err)
			}
			if !match {
				// An indistinguishable acceptance timestamp and the same cycle
				// cannot prove that this particular attempt was successful.
				cache.lists[optional].AttemptID[0] ^= 1
				data := cacheFileData{identity: s.owner, Lists: cache.lists}
				if err := writeJSON(filepath.Join(dir, cacheFile), &data); err != nil {
					t.Fatal(err)
				}
			}

			s = fixtureCycle(t, p, dir)
			if s.state.Pending || s.state.Quota.DayUsed != 3 || s.state.CycleID != before.CycleID {
				t.Fatal("restart lost its durable charge or active cycle")
			}
			if !match {
				if s.state.ResumeKey != optional+1 || !s.state.DeferUntil.Equal(p.clock.now().Add(recoveryDelay)) {
					t.Fatal("an unrelated cache entry was accepted as proof")
				}
				if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 3 {
					t.Fatalf("outcome-unknown attempt escaped backoff: %v", err)
				}
				p.clock.set(s.state.DeferUntil)
			} else if s.state.ResumeKey != 0 || !s.state.DeferUntil.IsZero() ||
				!s.state.LastFinish.Equal(cache.lists[optional].Fetched) {
				t.Fatal("a durably accepted attempt was classified as unknown")
			}
			if err := s.refresh(t.Context()); err != nil {
				t.Fatal(err)
			}
			calls := p.calls()
			wanted := 1
			if !match {
				wanted = 2
			}
			repeats := 0
			for _, call := range calls {
				if call.path == calls[2].path {
					repeats++
				}
			}
			if repeats != wanted || s.state.CycleID != (requestID{}) || len(calls) != 36 {
				t.Fatalf("recovered attempts=%d, cycle finished=%t, total requests=%d",
					repeats, s.state.CycleID == (requestID{}), len(calls))
			}
		})
	}
}

func TestClubLogInterruptedCycleMarkerRetainsActualFinishDeadline(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) { writeRankFixture(w, r) })
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	interrupted := errors.New("simulated stop before persisting cycle completion")
	s.write = func(path string, value any) error {
		if state, ok := value.(*journal); ok && !state.NextCycle.IsZero() {
			return interrupted
		}
		return writeJSON(path, value)
	}
	if err := s.refresh(t.Context()); !errors.Is(err, interrupted) || len(p.calls()) != 35 {
		t.Fatalf("did not interrupt a completed refresh: %v requests=%d", err, len(p.calls()))
	}
	actualNext := p.clock.now().Add(refreshEvery)
	p.clock.set(actualNext.Add(3 * refreshEvery))
	s = fixtureCycle(t, p, dir)
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 35 || !s.state.NextCycle.Equal(actualNext) {
		t.Fatalf("restart shifted the original deadline or replayed the completed cycle: %v next=%v requests=%d",
			err, s.state.NextCycle, len(p.calls()))
	}
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 70 {
		t.Fatalf("overdue cycle did not run once: %v requests=%d", err, len(p.calls()))
	}
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 70 {
		t.Fatalf("overdue cycle triggered repeated catch-up: %v requests=%d", err, len(p.calls()))
	}
}

func TestClubLogAcceptedCacheRecoveryRetainsExhaustedAllowance(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
		if count == 3 {
			w.Header().Set("X-RateLimit-Remaining-Day", "0")
		}
		writeRankFixture(w, r)
	})
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	key, _ := cellKey(160, modeCW)
	interrupted := errors.New("simulated stop after cache commit")
	s.write = func(path string, value any) error {
		if state, ok := value.(*journal); ok && !state.Pending && state.AttemptKey == key+1 {
			return interrupted
		}
		return writeJSON(path, value)
	}
	if err := s.refresh(t.Context()); !errors.Is(err, interrupted) {
		t.Fatalf("interruption not injected: %v", err)
	}
	before, err := loadJournal(dir, s.owner)
	if err != nil || !before.Pending || before.Quota.DayUsed != 500 || len(p.calls()) != 3 {
		t.Fatalf("accepted cache outran its exhausted allowance record: %v, requests=%d", err, len(p.calls()))
	}

	s = fixtureCycle(t, p, dir)
	if s.state.Pending || s.state.ResumeKey != 0 || s.state.Quota.DayUsed != 500 {
		t.Fatal("recovered success lost its accounting or retained an uncertain outcome")
	}
	nextUTC := utcDayAfter(p.clock.now())
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 3 || !s.state.DeferUntil.Equal(nextUTC) {
		t.Fatalf("recovered cache spent before quota rollover: %v, next=%v, requests=%d",
			err, s.state.DeferUntil, len(p.calls()))
	}
	p.clock.set(nextUTC.Add(-time.Second))
	s = fixtureCycle(t, p, dir)
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 3 {
		t.Fatalf("restarted worker sent before quota rollover: %v", err)
	}
	p.clock.set(nextUTC)
	if err := s.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := p.calls()
	if len(got) != 36 || !got[3].at.Equal(nextUTC) || got[3].path != "/api/v1/me/usage?days=1" {
		t.Fatalf("new UTC day did not resume the unfinished cycle: %d requests", len(got))
	}
	for _, call := range got[3:] {
		if call.path == got[2].path {
			t.Fatal("rollover reissued the already accepted rank")
		}
	}
}

func TestClubLogNeedsDurableChargeBeforeAnyWireRequest(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) { writeRankFixture(w, r) })
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	s.write = func(path string, value any) error {
		if state, ok := value.(*journal); ok && state.Pending {
			return errors.New("simulated reservation write failure")
		}
		return writeJSON(path, value)
	}
	if err := s.refresh(context.Background()); err == nil || len(p.calls()) != 0 {
		t.Fatalf("unrecorded send or missing error: %v, %d", err, len(p.calls()))
	}
}

func dropWire(w http.ResponseWriter) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

func TestClubLogRepeatedUnknownRecoveryAndDurableStop(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
		if count <= 2 {
			writeRankFixture(w, r)
		} else if count <= 5 {
			dropWire(w)
		} else {
			w.WriteHeader(444)
			_, _ = io.WriteString(w, "malformed provider body")
		}
	})
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	draft := new(Snapshot)
	dirty := false
	for _, key := range []int{usageKey, 0} {
		if got, err := s.fetch(context.Background(), key, draft, &dirty); err != nil || got != fetchSuccess {
			t.Fatalf("setup fetch=%v %v", got, err)
		}
	}
	key, _ := cellKey(20, 1)
	// Reserve durably and simulate process loss between the wire event and
	// outcome persistence. No test code writes a replacement journal.
	if _, ok, err := s.reserve(context.Background(), key); err != nil || !ok {
		t.Fatalf("reservation %t %v", ok, err)
	}
	if response := s.request(context.Background(), key, s.now().UTC()); response.status != 0 || !response.uncertain {
		t.Fatalf("no-response socket was misclassified: %d/%t", response.status, response.uncertain)
	}
	for attempt := 0; attempt < 3; attempt++ {
		s = fixtureCycle(t, p, dir)
		if s.state.Stop != 0 || !s.state.DeferUntil.Equal(p.clock.now().Add(6*time.Hour)) {
			t.Fatalf("unknown attempt %d state: stop=%d deadline=%v now=%v", attempt, s.state.Stop, s.state.DeferUntil, p.clock.now())
		}
		p.clock.set(s.state.DeferUntil)
		if err := s.refresh(context.Background()); err != nil {
			t.Fatalf("attempt=%d error=%v", attempt, err)
		}
	}
	s = fixtureCycle(t, p, dir)
	if s.state.Stop != 444 || s.state.Quota.DayUsed != 6 || s.state.Pending {
		t.Fatalf("stop was not latched or charges lost: stop=%d dayUsed=%d pending=%t",
			s.state.Stop, s.state.Quota.DayUsed, s.state.Pending)
	}
	calls := p.calls()
	for i := 3; i < len(calls); i++ {
		if calls[i].at.Sub(calls[i-1].at) != 6*time.Hour || calls[i].path != calls[2].path {
			t.Errorf("retry %d violated original request or interval", i)
		}
	}
	s.options.Token = "cl_replacement"
	if err := s.recoverStartup(p.clock.now(), s.current.Load()); err != nil || s.pausedReason(p.clock.now()) == "" || len(p.calls()) != 6 {
		t.Fatalf("restart/rotation allowed wire traffic after 444: %v", err)
	}
}

func TestClubLogSecond429DefersUsingFullRetryAfter(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
		if count == 1 {
			writeRankFixture(w, r)
			return
		}
		if count == 4 {
			w.WriteHeader(stopProvider)
			return
		}
		after := "1800"
		if count == 3 {
			after = "32400"
		}
		w.Header().Set("Retry-After", after)
		w.WriteHeader(429)
		_, _ = io.WriteString(w, "{")
	})
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	if err := s.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	initialDeadline := p.clock.now().Add(30 * time.Minute)
	originalCycle := s.state.CycleID
	if originalCycle == (requestID{}) {
		t.Fatal("first refusal lost the open cycle")
	}
	if s.state.RetryKey != 1 || !s.state.DeferUntil.Equal(initialDeadline) || len(p.calls()) != 2 {
		t.Fatal("first rate limit was not durably deferred")
	}
	p.clock.set(initialDeadline)
	s = fixtureCycle(t, p, dir)
	if err := s.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	s = fixtureCycle(t, p, dir)
	finalDeadline := p.clock.now().Add(9 * time.Hour)
	if len(p.calls()) != 3 || s.state.RetryKey != 0 || s.state.CycleID != (requestID{}) ||
		!s.state.RetryDeadline.Equal(finalDeadline) || !s.state.DeferUntil.Equal(finalDeadline) {
		t.Fatal("second rate limit did not close the cycle and preserve the provider's longer deadline")
	}
	p.clock.set(finalDeadline.Add(-time.Second))
	if err := s.refresh(t.Context()); err != nil || len(p.calls()) != 3 {
		t.Fatalf("refresh attempted before the second deadline: %v", err)
	}
	p.clock.set(finalDeadline)
	if err := s.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	s = fixtureCycle(t, p, dir)
	calls := p.calls()
	if len(calls) != 4 || calls[3].path != "/api/v1/me/usage?days=1" ||
		s.state.CycleID == (requestID{}) || s.state.CycleID == originalCycle || s.state.Stop != stopProvider {
		t.Fatal("the next eligible cycle did not start independently with a new usage check")
	}
}

func TestClubLogOverflowingRetryAfterRemainsDeferredAfterRestart(t *testing.T) {
	end := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	for _, header := range []string{"9223372036854775808", "9999999999999999999999999999999999999999", end.Format(http.TimeFormat)} {
		t.Run(header, func(t *testing.T) {
			p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
				if count == 1 {
					writeRankFixture(w, r)
					return
				}
				w.Header().Set("Retry-After", header)
				w.WriteHeader(http.StatusTooManyRequests)
			})
			dir := t.TempDir()
			s := fixtureCycle(t, p, dir)
			if err := s.refresh(t.Context()); err != nil {
				t.Fatal(err)
			}
			reopened := fixtureCycle(t, p, dir)
			if reopened.state.RetryKey != 1 || !reopened.state.RetryDeadline.Equal(end) ||
				!reopened.state.DeferUntil.Equal(end) {
				t.Fatalf("far-future Retry-After was shortened: %v", reopened.state.DeferUntil)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reopened.delay = func(_ context.Context, until time.Time) bool {
				if !until.Equal(end) {
					t.Errorf("waiting until %v, want %v", until, end)
				}
				cancel()
				return false
			}
			if err := reopened.run(ctx); err != nil || len(p.calls()) != 2 {
				t.Fatalf("restart sent before saturated delay: %v", err)
			}
		})
	}
}

func TestClubLogRedirectWithInvalidLocationNeverRedialsAndHoldsWorld(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
		if count == 1 {
			writeRankFixture(w, r)
			return
		}
		w.Header().Set("Location", "https://[bad")
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	if err := s.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	s = fixtureCycle(t, p, dir)
	var notices bytes.Buffer
	original := log.Writer()
	log.SetOutput(&notices)
	defer log.SetOutput(original)
	state := s.pausedReason(p.clock.now())
	s.delay = func(context.Context, time.Time) bool { return false }
	if state == "" || s.state.Holds[0] != 307 || len(p.calls()) != 2 {
		t.Fatal("redirect was followed, retried, misclassified or discarded on restart")
	}
	for i := 0; i < 2; i++ {
		if err := s.pauseNotice(context.Background(), p.clock.now(), state); err != nil {
			t.Fatal(err)
		}
	}
	p.clock.set(p.clock.now().Add(2 * refreshEvery))
	if err := s.pauseNotice(context.Background(), p.clock.now(), state); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(notices.String(), "Club Log fetching paused"); got != 2 {
		t.Fatalf("pause notices=%d", got)
	}
	if err := ClearHold(dir, "N2WQ", 0, 0); err != nil {
		t.Fatal(err)
	}
	recovered := fixtureCycle(t, p, dir)
	if recovered.state.Holds[0] != 0 || len(p.calls()) != 2 {
		t.Fatal("manual clear sent traffic or failed to clear the single redirect")
	}
}

func TestClubLogSnapshotLeasesDeferThirdPublication(t *testing.T) {
	var s Service
	s.wake = make(chan struct{}, 1)
	create := func(rank uint16) *Snapshot {
		snap := new(Snapshot)
		snap.lists[0].Fetched = time.Now()
		snap.lists[0].Ranks[291] = rank
		snap.qualify()
		return snap
	}
	s.pending = create(11)
	s.publishPending()
	a, releaseA := s.Acquire()
	s.pending = create(22)
	s.publishPending()
	b, releaseB := s.Acquire()
	s.pending = create(33)
	if s.publishPending() {
		t.Fatal("publication retired a second leased generation")
	}
	if rank, _ := s.Rank(291, "20m", "CW"); rank != 22 {
		t.Fatalf("pending candidate leaked into live ranks: %d", rank)
	}
	releaseA()
	releaseA()
	if !s.publishPending() {
		t.Fatal("release did not make the pending snapshot publishable")
	}
	if value, _ := a.Rank(291, "20m", "CW"); value != 11 {
		t.Fatal("old snapshot mutated")
	}
	if value, _ := b.Rank(291, "20m", "CW"); value != 22 {
		t.Fatal("leased view mutated")
	}
	if value, _ := s.Rank(291, "20m", "CW"); value != 33 {
		t.Fatal("wrong generation published")
	}
	releaseB()
}

func TestClubLogConcurrentLookupsAndLeasedSnapshotsAcrossPublications(t *testing.T) {
	var s Service
	s.wake = make(chan struct{}, 1)
	newRanking := func(rank uint16) *Snapshot {
		snapshot := new(Snapshot)
		snapshot.lists[0].Fetched = time.Now()
		snapshot.lists[0].Ranks[291] = rank
		snapshot.qualify()
		return snapshot
	}
	s.pending = newRanking(1)
	s.publishPending()
	done := make(chan struct{})
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				rank, world := s.Rank(291, "20m", "FT8")
				if rank == 0 || !world {
					t.Error("incomplete ranking view became visible to live lookup")
				}
				snapshot, release := s.Acquire()
				before, _ := snapshot.Rank(291, "20m", "FT8")
				_ = s.Status()
				after, _ := snapshot.Rank(291, "20m", "FT8")
				if before != after || before == 0 {
					t.Error("leased ranking changed during publication")
				}
				release()
			}
		})
	}
	defer func() {
		close(done)
		readers.Wait()
	}()
	timeout := time.After(5 * time.Second)
	for i := uint16(2); i <= 100; i++ {
		s.pending = newRanking(i)
		for !s.publishPending() {
			select {
			case <-s.wake:
			case <-timeout:
				t.Fatal("snapshot did not publish after readers released earlier views")
			}
		}
	}
	if rank, _ := s.Rank(291, "20m", "FT8"); rank != 100 {
		t.Fatalf("lost final snapshot, rank=%d", rank)
	}
}

func TestClubLogWorkerCancelsRequestAndReleasesLock(t *testing.T) {
	attempt := make(chan struct{}, 1)
	p := newFixtureProvider(t, func(_ http.ResponseWriter, r *http.Request, _ int) {
		select {
		case attempt <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	})
	dir := filepath.Join(t.TempDir(), "missing", "clublog")
	s := fixtureOpen(t, p, dir)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	select {
	case <-attempt:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not reach wire")
	}
	if competing, err := lockDirectory(dir); err == nil {
		_ = competing.Close()
		t.Fatal("an active fetch worker did not own the state lock")
	}
	contender := fixtureOpen(t, p, dir)
	contenderCtx, stopContender := context.WithCancel(t.Context())
	defer stopContender()
	contenderDone := make(chan struct{})
	go func() { defer close(contenderDone); contender.Run(contenderCtx) }()
	waitForStartupPause(t, contender, stopContender, contenderDone)
	if status := contender.Status(); status.Reason != "state directory unavailable or another fetcher owns it" || len(p.calls()) != 1 {
		t.Fatalf("competing worker status=%+v, requests=%d", status, len(p.calls()))
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not cancel the request")
	}
	lock, err := lockDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	_ = lock.Close()
}

func FuzzClubLogRankings(f *testing.F) {
	f.Add([]byte(`{"1":291,"4":522}`))
	f.Add([]byte(`{"1":291,"1":222}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 256<<10 {
			return
		}
		parsed, err := parseRanking(bytes.NewReader(data))
		if err != nil {
			return
		}
		ranks := make(map[uint16]bool)
		for entity, rank := range parsed {
			if rank == 0 {
				continue
			}
			if entity == 0 || ranks[rank] {
				t.Fatal("invalid or duplicate rank was admitted")
			}
			ranks[rank] = true
		}
		if len(ranks) == 0 {
			t.Fatal("empty ranking was admitted")
		}
	})
}

func BenchmarkClubLogSnapshotRank(b *testing.B) {
	snapshot := new(Snapshot)
	key, _ := cellKey(20, 1)
	snapshot.lists[key].Fetched = time.Now()
	snapshot.lists[key].Ranks[291] = 25
	b.ReportAllocs()
	for b.Loop() {
		rank, fallback := snapshot.Rank(291, "20m", "CW")
		if rank != 25 || fallback {
			b.Fatal("wrong rank")
		}
	}
}

func TestClubLogOrdinaryFailuresAbortAndRetainPublishedRanks(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		status int
		body   string
	}{
		{"server error", http.StatusServiceUnavailable, "not json"},
		{"invalid JSON", http.StatusOK, "{"},
		{"oversized rankings", http.StatusOK, strings.Repeat(" ", 256<<10) + "{}"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
				if count >= 35+2 {
					w.WriteHeader(scenario.status)
					_, _ = io.WriteString(w, scenario.body)
					return
				}
				writeRankFixture(w, r)
			})
			dir := t.TempDir()
			s := fixtureCycle(t, p, dir)
			if err := s.refresh(context.Background()); err != nil {
				t.Fatal(err)
			}
			original := s.current.Load()
			p.clock.set(p.clock.now().Add(refreshEvery))
			if err := s.refresh(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(p.calls()) != 37 || !s.state.DeferUntil.Equal(p.clock.now().Add(6*time.Hour)) ||
				s.state.ResumeKey != 0 || s.current.Load() != original {
				t.Fatal("ordinary failure leaked a partial ranked result or retried immediately")
			}
			reopened := fixtureCycle(t, p, dir)
			if reopened.current.Load().Digest() != original.Digest() ||
				!reopened.state.DeferUntil.Equal(s.state.DeferUntil) {
				t.Fatal("ordinary failure recovery did not survive restart")
			}
		})
	}
}

func TestClubLogOptionalRefusalsStayHeldWithoutResending(t *testing.T) {
	const (
		refusedPath         = "/api/v1/most-wanted?mode=1&band=160&club=0"
		redirectDestination = "/same-host-redirect-destination"
	)
	for _, status := range []int{http.StatusConflict, http.StatusUnprocessableEntity, http.StatusTemporaryRedirect} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) {
				// Keep server accounting from filling in a missing local charge.
				if r.URL.Path != "/api/v1/me/usage" {
					w.Header().Del("X-RateLimit-Remaining-Day")
				}
				if r.URL.RequestURI() == refusedPath {
					if status == http.StatusTemporaryRedirect {
						w.Header().Set("Location", redirectDestination)
					}
					w.WriteHeader(status)
					return
				}
				writeRankFixture(w, r)
			})
			dir := t.TempDir()
			s := fixtureCycle(t, p, dir)
			if err := s.refresh(t.Context()); err != nil {
				t.Fatal(err)
			}

			initial := p.calls()
			if len(initial) != 35 || initial[2].path != refusedPath {
				t.Fatalf("expected the optional refusal followed by the rest of the grid, got %d requests", len(initial))
			}
			reopened := fixtureCycle(t, p, dir)
			key, _ := cellKey(160, modeCW)
			if reopened.state.Holds[key] != status || reopened.state.Quota.DayUsed != 35 || reopened.state.Pending {
				t.Fatalf("reopened journal: hold=%d, daily charges=%d, pending=%t",
					reopened.state.Holds[key], reopened.state.Quota.DayUsed, reopened.state.Pending)
			}

			p.clock.set(reopened.state.NextCycle)
			if err := reopened.refresh(t.Context()); err != nil {
				t.Fatal(err)
			}
			requests := p.calls()
			for i, request := range requests {
				if request.path == redirectDestination || (request.path == refusedPath && i != 2) {
					t.Errorf("unexpected request %d to %s", i+1, request.path)
				}
			}
			if got := len(requests) - len(initial); got != 34 {
				t.Fatalf("next cycle sent %d requests, want 34", got)
			}
		})
	}
}

func TestClubLogSecondNewRefusalAbortsButDoesNotResendHeldCells(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
		if count == 3 {
			w.WriteHeader(404)
			return
		}
		if count == 4 {
			w.Header().Set("Location", "https://example.invalid")
			w.WriteHeader(308)
			return
		}
		writeRankFixture(w, r)
	})
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	s.state.Holds[1] = 422 // Previously refused 160m CW.
	if err := s.saveState(); err != nil {
		t.Fatal(err)
	}
	if err := s.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(p.calls()) != 4 || s.state.Holds[2] != 404 || s.state.Holds[3] != 308 {
		t.Fatal("run did not stop on the second new refusal")
	}
	p.clock.set(s.state.DeferUntil)
	s = fixtureCycle(t, p, dir)
	if err := s.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	recovery := p.calls()[4:]
	if len(recovery) != 31 || recovery[0].path != "/api/v1/me/usage?days=1" {
		t.Fatalf("recovery skipped eligible lists or re-sent a held list: %d requests", len(recovery))
	}
	for _, request := range recovery[1:] {
		if strings.Contains(request.path, "band=160&") || strings.Contains(request.path, "band=0&") {
			t.Fatalf("held or fresh list requested: %s", request.path)
		}
	}
	if err := ClearHold(dir, "N2WQ", 160, modeCW); err == nil {
		t.Fatal("operator clearance reopened a terminal refusal")
	}
}

func TestClubLogUnauthorizedVsForbiddenDuringCredentialReplacement(t *testing.T) {
	for _, status := range []int{401, 403} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			p := newFixtureProvider(t, func(w http.ResponseWriter, _ *http.Request, _ int) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, "invalid body")
			})
			dir := t.TempDir()
			s := fixtureCycle(t, p, dir)
			if err := s.refresh(context.Background()); err != nil {
				t.Fatal(err)
			}
			s = fixtureCycle(t, p, dir)
			s.options.Token = "cl_replacement"
			if err := s.recoverStartup(p.clock.now(), s.current.Load()); err != nil {
				t.Fatal(err)
			}
			if len(p.calls()) != 1 || s.state.Quota.DayUsed != 1 ||
				(s.pausedReason(p.clock.now()) != "") != (status == 403) {
				t.Fatal("accounting or stop policy changed after credential replacement")
			}
		})
	}
}

func TestClubLogPacesWireRequestsDespiteVariableReservationDelay(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) {
		writeRankFixture(w, r)
	})
	s := fixtureCycle(t, p, t.TempDir())
	s.write = func(path string, value any) error {
		if state, ok := value.(*journal); ok && state.Pending && state.AttemptKey == usageKey+1 {
			p.clock.set(p.clock.now().Add(1900 * time.Millisecond))
		}
		return writeJSON(path, value)
	}
	var draft Snapshot
	var dirty bool
	for _, key := range []int{usageKey, 0} {
		if result, err := s.fetch(context.Background(), key, &draft, &dirty); err != nil || result != fetchSuccess {
			t.Fatalf("fetch=%d/%v", result, err)
		}
	}
	calls := p.calls()
	if len(calls) != 2 || calls[1].at.Sub(calls[0].at) != 2*time.Second {
		t.Fatal("reservation timestamps hid a shorter interval between actual wire sends")
	}
}

func TestClubLogDispatchRejectsExpiredDurableReservation(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, _ int) { writeRankFixture(w, r) })
	dir := t.TempDir()
	s := fixtureCycle(t, p, dir)
	reserved, ok, err := s.reserve(t.Context(), usageKey)
	if err != nil || !ok {
		t.Fatalf("could not reserve the fixture request: %v", err)
	}
	charged, err := loadJournal(dir, s.owner)
	if err != nil || !charged.Pending || charged.Quota.DayUsed != 1 {
		t.Fatal("the fixture never persisted a wire charge")
	}
	// A valid reservation becomes unusable while waiting for dispatch.
	p.clock.set(utcMinuteAfter(reserved))
	if got := s.request(t.Context(), usageKey, reserved); got.status != 0 || len(p.calls()) != 0 {
		t.Fatalf("sent an expired reservation: response=%+v", got)
	}
}

func TestClubLogDefersPastUTCWindowBoundaryBeforeSending(t *testing.T) {
	p := newFixtureProvider(t, func(w http.ResponseWriter, r *http.Request, count int) {
		writeRankFixture(w, r)
	})
	now := time.Date(2026, 12, 10, 23, 59, 55, 0, time.UTC)
	p.clock.set(now)
	s := fixtureCycle(t, p, t.TempDir())
	s.state.Quota = allowance{Day: now.Unix() / 86400, Minute: now.Unix() / 60, DayMax: 500, DayUsed: 499}
	if got, err := s.fetch(context.Background(), usageKey, new(Snapshot), new(bool)); got != fetchSuccess || err != nil {
		t.Fatalf("fetch=%v/%v", got, err)
	}
	calls := p.calls()
	if len(calls) != 1 || !calls[0].at.Equal(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)) ||
		s.state.Quota.DayUsed != 1 || s.state.Quota.MinuteUsed != 10 {
		t.Fatal("send or quota accounting crossed its reserved UTC window")
	}
}
