// A private connector intercepts real SQLite results between the driver and
// database/sql. No global driver registration or changes to production queries.
package uls

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lookupGate struct {
	driver          driver.Driver
	path            string
	target          int32
	queries, closed atomic.Int32
	ready, release  chan struct{}
}

func (g *lookupGate) Driver() driver.Driver { return g.driver }
func (g *lookupGate) Connect(context.Context) (driver.Conn, error) {
	conn, err := g.driver.Open(g.path + "?mode=ro&_pragma=query_only(1)")
	if err != nil {
		return nil, err
	}
	return &gatedConnection{conn, g}, nil
}

type gatedConnection struct {
	driver.Conn
	gate *lookupGate
}

func (c *gatedConnection) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	g := c.gate
	n := g.queries.Add(1)
	if _, limited := ctx.Deadline(); limited || ctx.Done() != nil {
		return nil, errors.New("SQLite inherited a cancellable context")
	}
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err != nil {
		return nil, err
	}
	if n == g.target {
		close(g.ready)
		<-g.release
	}
	return &countedLookupRows{rows, g}, nil
}

type countedLookupRows struct {
	driver.Rows
	gate *lookupGate
}

func (r *countedLookupRows) Close() error {
	if err := r.Rows.Close(); err != nil {
		return err
	}
	r.gate.closed.Add(1)
	return nil
}

// Exercise each statement separately. The Canadian lookup checks ordinary
// calls and then special events. Both statements must outlive the caller.
func TestBoundedLookupInFlightCancellation(t *testing.T) {
	for _, tc := range boundedSources() {
		queries := int32(1)
		if tc.source.id == canadianSource {
			queries = 2
		}
		for target := int32(1); target <= queries; target++ {
			t.Run(fmt.Sprintf("%s/statement%d", tc.name, target), func(t *testing.T) {
				for attempt := 0; attempt < 2; attempt++ {
					if checkLookupRelease(t, tc, target, queries) {
						return
					}
					t.Log("Canadian eligibility date changed during observation")
				}
				t.Fatal("no stable UTC day for cancellation control")
			})
		}
	}
}

func checkLookupRelease(t *testing.T, tc boundedSource, target, queries int32) bool {
	t.Helper()
	path := boundedFixture(t, tc)
	boundedOpen(t, tc)
	s := tc.source
	g := &lookupGate{driver: s.db.Driver(), path: path, target: target, ready: make(chan struct{}), release: make(chan struct{})}
	state := s.stateCapable.Load()
	s.reset() // Drop the warm answer as well as the original connection.
	db := sql.OpenDB(g)
	db.SetMaxOpenConns(1)
	s.mu.Lock()
	s.db = db
	s.stateCapable.Store(state)
	s.mu.Unlock()
	release := sync.OnceFunc(func() { close(g.release) })
	defer func() { release(); waitDetached(t, s) }()

	expired, cancel := context.WithTimeout(t.Context(), 0)
	_, status := QueryForADIF(expired, tc.adif, tc.licensed)
	cancel()
	if status != BoundedStopped || g.queries.Load() != 0 || s.detached.Load() != 0 {
		t.Fatal("expired caller started database work or did not stop")
	}
	if _, status := LookupCachedForADIF(tc.adif, tc.licensed); status != BoundedMiss {
		t.Fatal("expected cold fixture")
	}
	day := s.lookupDay(time.Now())
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	call := startLookup(ctx, tc, tc.licensed)
	defer func() { stop(); release(); call.wait(t) }()
	select {
	case <-g.ready:
	case <-call.done:
		t.Fatalf("caller returned before SQLite rows were held: %d", call.status)
	case <-time.After(5 * time.Second):
		t.Fatal("SQLite never returned rows")
	}
	if ctx.Err() != nil || db.Stats().InUse != 1 || s.detached.Load() != 1 {
		t.Fatal("expected one active lookup with live caller")
	}
	stop()
	if status := call.wait(t); status != BoundedStopped || s.detached.Load() != 1 || g.closed.Load() != target-1 {
		t.Fatalf("caller did not stop independently of statement %d: status=%d", target, status)
	}
	release()
	waitDetached(t, s)
	if g.queries.Load() != queries || g.closed.Load() != queries || db.Stats().InUse != 0 || s.loggedError.Load() {
		t.Fatalf("lookup cleanup: queries=%d closed=%d pool=%+v", g.queries.Load(), g.closed.Load(), db.Stats())
	}
	answer, cached := LookupCachedForADIF(tc.adif, tc.licensed)
	stable := day == s.lookupDay(time.Now())
	if stable && (cached != BoundedAnswer || !answer.Available || !answer.Found) {
		t.Fatalf("missing late license: %+v status=%d", answer, cached)
	}
	if stable {
		result, status := boundedQuery(t, tc, time.Second, tc.absent)
		stable = day == s.lookupDay(time.Now())
		if stable && (status != BoundedAnswer || !result.Available || result.Found) {
			t.Fatalf("connection reuse: %+v status=%d", result, status)
		}
	}
	if g.queries.Load() != g.closed.Load() || s.loggedError.Load() {
		t.Fatal("connection reuse failed or left rows open")
	}
	s.setPath("")
	if db.Stats().OpenConnections != 0 {
		t.Fatal("database still has open connections")
	}
	requireFileReleased(t, path)
	return stable
}

// A stale entry may still occupy a slot. It must never escape through the
// public lookup, even when the cache's retention time has not expired.
func TestBoundedLookupRejectsPreviousCanadianDay(t *testing.T) {
	tc := boundedSources()[1]
	if tc.source != canadianSnapshot {
		t.Fatal("expected Canadian fixture")
	}
	boundedFixture(t, tc)
	now := time.Now().UTC()
	key := licenseCacheKey{source: canadianSource, call: tc.licensed}
	licenseCache.Load().set(key, tc.source.generation.Load(), canadianLookupDay(now.Add(-24*time.Hour)), LookupResult{Available: true, Found: true}, now)
	if _, ok := licenseCache.Load().get(key, tc.source.generation.Load(), canadianLookupDay(now.Add(-24*time.Hour)), now); !ok {
		t.Fatal("missing prior-day control")
	}
	if _, status := LookupCachedForADIF(tc.adif, tc.licensed); status != BoundedMiss {
		t.Fatalf("previous Canadian date supplied evidence: %d", status)
	}
}
