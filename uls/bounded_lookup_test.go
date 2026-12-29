// File role: Proves bounded peer-publication lookups never wait past the
// caller's allowance for a database, pool, snapshot or cache in use elsewhere.
package uls

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"modernc.org/sqlite"
)

type boundedSource struct {
	name             string
	source           *licenseSnapshot
	adif             int
	licensed, absent string
	path             func(testing.TB) string
}

func boundedSources() []boundedSource {
	return []boundedSource{
		{"fcc", fccSnapshot, 291, "K1ABC", "K1ZZZ", func(t testing.TB) string { return fixtureDB(t, false) }},
		{"ised", canadianSnapshot, 1, "VE3ABC", "VE3ZZZ", canadianLookupFixture},
	}
}

func boundedFixture(t *testing.T, tc boundedSource) string {
	t.Helper()
	path := tc.path(t)
	tc.source.refreshing.Store(false)
	tc.source.setPath(path)
	t.Cleanup(func() { tc.source.setPath(""); tc.source.refreshing.Store(false) })
	return path
}

func boundedOpen(t *testing.T, tc boundedSource) {
	t.Helper()
	for attempt := 0; ; attempt++ {
		day := tc.source.lookupDay(time.Now())
		got := LookupForADIF(tc.adif, tc.licensed)
		if attempt == 0 && day != tc.source.lookupDay(time.Now()) && !tc.source.loggedError.Load() {
			continue
		}
		if !got.Available || !got.Found {
			t.Fatalf("ordinary lookup did not open the fixture: %+v", got)
		}
		return
	}
}

// boundedQuery fails if the call outlives a generous margin over its allowance.
func boundedQuery(t *testing.T, tc boundedSource, allowance time.Duration, call string) (LookupResult, BoundedStatus) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), allowance)
	defer cancel()
	start := time.Now()
	result, status := QueryForADIF(ctx, tc.adif, call)
	if elapsed := time.Since(start); elapsed > allowance+100*time.Millisecond {
		t.Fatalf("lookup took %s against an allowance of %s", elapsed, allowance)
	}
	return result, status
}

// A file locked by another connection is busy: there is no retry, and it
// leaves the source's one failure message unused.
func TestBoundedLookupLockedDatabaseIsBusy(t *testing.T) {
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			path := boundedFixture(t, tc)
			boundedOpen(t, tc)
			writer, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			conn, err := writer.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err := conn.ExecContext(t.Context(), "BEGIN EXCLUSIVE"); err != nil {
				t.Fatal(err)
			}
			defer func() { _, _ = conn.ExecContext(context.Background(), "ROLLBACK") }()
			start := time.Now()
			_, status := boundedQuery(t, tc, 5*time.Second, tc.absent)
			if elapsed := time.Since(start); status != BoundedUnavailable || elapsed > time.Second {
				t.Fatalf("locked database status=%d after %s", status, elapsed)
			}
			if tc.source.loggedError.Load() {
				t.Fatal("a locked file was reported as a database failure")
			}
		})
	}
}

func TestBoundedLookupAnswersAndSharesCache(t *testing.T) {
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			boundedFixture(t, tc)
			// An unopened database stays unopened: opening is ordinary admission's job.
			if _, status := boundedQuery(t, tc, time.Second, tc.absent); status != BoundedUnavailable || tc.source.db != nil {
				t.Fatalf("unopened database: status=%d opened=%t", status, tc.source.db != nil)
			}
			boundedOpen(t, tc)
			if _, status := LookupCachedForADIF(tc.adif, tc.absent); status != BoundedMiss {
				t.Fatalf("uncached call: status=%d", status)
			}
			for range 2 { // The second pass must come from the cache the first filled.
				if result, status := boundedQuery(t, tc, time.Second, tc.absent); status != BoundedAnswer || !result.Available || result.Found {
					t.Fatalf("absent call: %+v status=%d", result, status)
				}
				if result, status := LookupCachedForADIF(tc.adif, tc.absent); status != BoundedAnswer || !result.Available || result.Found {
					t.Fatalf("cached absence: %+v status=%d", result, status)
				}
			}
			if result, status := boundedQuery(t, tc, time.Second, tc.licensed); status != BoundedAnswer || !result.Found {
				t.Fatalf("licensed call: %+v status=%d", result, status)
			}
			tc.source.refreshing.Store(true)
			if _, status := LookupCachedForADIF(tc.adif, tc.licensed); status != BoundedUnavailable {
				t.Fatalf("refreshing source supplied a cached fact: %d", status)
			}
			if _, status := boundedQuery(t, tc, time.Second, tc.licensed); status != BoundedUnavailable {
				t.Fatalf("refreshing source supplied a database fact: %d", status)
			}
			tc.source.refreshing.Store(false)
			tc.source.reset() // A replaced file closes the old handle and its cached facts.
			if _, status := LookupCachedForADIF(tc.adif, tc.licensed); status != BoundedMiss {
				t.Fatalf("replaced snapshot kept a cached fact: %d", status)
			}
			if _, status := boundedQuery(t, tc, time.Second, tc.licensed); status != BoundedUnavailable {
				t.Fatalf("replaced snapshot was reopened: %d", status)
			}
		})
	}
	if _, status := QueryForADIF(t.Context(), 230, "DL1ABC"); status != BoundedUnavailable {
		t.Fatalf("country without a license source: %d", status)
	}
}

// The caller under test may block until its own test releases a resource.
// Break that cycle independently, and always fail if the watchdog intervened.
func guardLookupRelease(t *testing.T, release func()) func() {
	t.Helper()
	released := make(chan struct{})
	fallback := time.AfterFunc(5*time.Second, func() { release(); close(released) })
	return sync.OnceFunc(func() {
		if fallback.Stop() {
			release()
			return
		}
		<-released
		t.Error("lookup blocked until watchdog released the test resource")
	})
}

func withHeldLookupLock(t *testing.T, mu *sync.Mutex, check func()) {
	t.Helper()
	mu.Lock()
	defer guardLookupRelease(t, mu.Unlock)()
	check()
}

// Another owner holds each in-process lock for the whole call. Only a design
// that never waits for them can return before the holder lets go.
func TestBoundedLookupNeverWaitsForLocks(t *testing.T) {
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			boundedFixture(t, tc)
			boundedOpen(t, tc)
			cache := licenseCache.Load()
			var cached, status BoundedStatus
			var result LookupResult
			withHeldLookupLock(t, &cache.mu, func() {
				_, cached = LookupCachedForADIF(tc.adif, tc.licensed)
				// Canadian evidence can become unavailable between the query
				// and the freshness check at UTC midnight. Keep the lock held.
				day := tc.source.lookupDay(time.Now())
				result, status = boundedQuery(t, tc, time.Second, tc.absent)
				if status == BoundedUnavailable && day != tc.source.lookupDay(time.Now()) && !tc.source.loggedError.Load() {
					result, status = boundedQuery(t, tc, time.Second, tc.absent)
				}
			})
			if cached != BoundedMiss || status != BoundedAnswer || !result.Available || result.Found {
				t.Fatalf("busy cache: cached=%d status=%d result=%+v", cached, status, result)
			}
			withHeldLookupLock(t, &tc.source.mu, func() {
				_, status = boundedQuery(t, tc, time.Second, tc.absent)
				tc.source.tryLogGenerationError(context.Canceled, tc.source.generation.Load())
			})
			if status != BoundedUnavailable || tc.source.loggedError.Load() {
				t.Fatalf("busy snapshot: status=%d logged=%t", status, tc.source.loggedError.Load())
			}
		})
	}
}

// holdPool takes every connection, so the next query waits inside database/sql.
func holdPool(t *testing.T, source *licenseSnapshot) (release func()) {
	t.Helper()
	source.db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := source.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	release = guardLookupRelease(t, func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(func() { release(); waitDetached(t, source) })
	return release
}

func waitDetached(t *testing.T, source *licenseSnapshot) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); source.detached.Load() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("late lookups never finished")
		}
	}
}

// duringLookup, when set, runs once inside the next statement that reads a table
// wrapped by hookTable.
var duringLookup atomic.Pointer[func()]

var registerLookupHook = sync.OnceValue(func() error {
	return sqlite.RegisterScalarFunction("test_during_lookup", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
		if hook := duringLookup.Swap(nil); hook != nil {
			(*hook)()
		}
		return int64(1), nil
	})
})

// hookTable puts a view that calls the hook in front of a license table.
func hookTable(t *testing.T, path, table string) {
	t.Helper()
	if err := registerLookupHook(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, statement := range []string{
		"ALTER TABLE " + table + " RENAME TO " + table + "_rows",
		"CREATE VIEW " + table + " AS SELECT * FROM " + table + "_rows WHERE test_during_lookup()",
	} {
		if _, err := db.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
}

// requireFileReleased fails while this process still has path open. Windows
// refuses to remove such a file; Linux allows it but lists the open file.
func requireFileReleased(t *testing.T, path string) {
	t.Helper()
	if runtime.GOOS == "linux" {
		want, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		open, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range open {
			if got, err := os.Stat("/proc/self/fd/" + entry.Name()); err == nil && os.SameFile(want, got) {
				t.Fatal("license file is still open")
			}
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatalf("license file is still open: %v", err)
	}
}

// The caller stops waiting while its statement is running. The statement must
// still finish, keep its answer for the next spot and release the file.
func TestBoundedLookupTimeoutReleasesDatabase(t *testing.T) {
	tables := map[string]string{"fcc": "AM", "ised": "CA"}
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			path := boundedFixture(t, tc)
			hookTable(t, path, tables[tc.name])
			boundedOpen(t, tc)
			for attempt := 0; ; attempt++ {
				day := tc.source.lookupDay(time.Now())
				licenseCache.Load().removeSource(tc.source.id) // Only the late answer may refill it.
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				returned := make(chan struct{})
				stop := func() {
					cancel()
					select {
					case <-returned:
					case <-time.After(5 * time.Second):
						t.Error("the caller waited for a lookup it had stopped")
					}
					time.Sleep(20 * time.Millisecond) // A driver that can see the stop must see it before its answer.
				}
				duringLookup.Store(&stop)
				defer duringLookup.Store(nil)
				_, status := QueryForADIF(ctx, tc.adif, tc.licensed)
				close(returned)
				canceled := ctx.Err() == context.Canceled
				cancel()
				waitDetached(t, tc.source)
				if !canceled || status != BoundedStopped || duringLookup.Load() != nil {
					t.Fatalf("lookup was not stopped while running: status=%d", status)
				}
				result, cached := LookupCachedForADIF(tc.adif, tc.licensed)
				if attempt == 0 && day != tc.source.lookupDay(time.Now()) && !tc.source.loggedError.Load() {
					continue
				}
				if cached != BoundedAnswer || !result.Found {
					t.Errorf("the late answer was not kept: status=%d result=%+v", cached, result)
				}
				break
			}
			tc.source.setPath("")
			requireFileReleased(t, path)
		})
	}
}

// Keep the unwrapped driver stress case. Scheduler speed determines which
// calls finish in time. TestBoundedLookupInFlightCancellation forces the
// cancellation path independently of this distribution.
func TestBoundedLookupDeadlineSweep(t *testing.T) {
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			path := boundedFixture(t, tc)
			boundedOpen(t, tc)
			stopped := 0
			for i := range 400 {
				day := tc.source.lookupDay(time.Now())
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(i)*time.Microsecond)
				result, status := QueryForADIF(ctx, tc.adif, fmt.Sprintf("%s%d", tc.licensed[:3], i))
				cancel()
				waitDetached(t, tc.source)
				switch status {
				case BoundedStopped:
					stopped++
				case BoundedAnswer:
					if !result.Available || result.Found {
						t.Fatalf("unexpected answer %d: %+v", i, result)
					}
				case BoundedUnavailable:
					if day == tc.source.lookupDay(time.Now()) || tc.source.loggedError.Load() {
						t.Fatalf("unexpected unavailable lookup %d", i)
					}
				default:
					t.Fatalf("unexpected lookup %d status %d", i, status)
				}
			}
			t.Logf("%d of 400 callers stopped", stopped)
			if tc.source.loggedError.Load() || tc.source.db.Stats().InUse != 0 {
				t.Fatal("failed or outstanding statement after deadline sweep")
			}
			tc.source.setPath("")
			requireFileReleased(t, path)
		})
	}
}

// The buffered result of QueryForADIF is internal. This signal joins our
// caller, while waitDetached separately observes the database work retiring.
type lookupCall struct {
	done   chan struct{}
	status BoundedStatus
}

func startLookup(ctx context.Context, tc boundedSource, call string) *lookupCall {
	c := &lookupCall{done: make(chan struct{})}
	go func() { defer close(c.done); _, c.status = QueryForADIF(ctx, tc.adif, call) }()
	return c
}
func (c *lookupCall) wait(t *testing.T) BoundedStatus {
	t.Helper()
	select {
	case <-c.done:
		return c.status
	case <-time.After(5 * time.Second):
		t.Fatal("lookup caller never returned")
	}
	return BoundedUnavailable
}

// The pool remains held until the caller has joined the queue. A scheduled
// cancellation by itself could happen before the worker even starts.
func waitingLookup(t *testing.T, tc boundedSource) (*lookupCall, context.CancelFunc) {
	t.Helper()
	db := tc.source.db
	before := db.Stats().WaitCount
	ctx, cancel := context.WithCancel(t.Context())
	c := startLookup(ctx, tc, tc.absent)
	t.Cleanup(func() { cancel(); c.wait(t) })
	for deadline := time.Now().Add(5 * time.Second); db.Stats().WaitCount == before; time.Sleep(time.Millisecond) {
		select {
		case <-c.done:
			t.Fatalf("caller exited before joining pool: %d", c.status)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("no pool wait: %+v", db.Stats())
		}
	}
	return c, cancel
}

func TestBoundedLookupStallCancellationAndLaterError(t *testing.T) {
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			boundedFixture(t, tc)
			boundedOpen(t, tc)
			release := holdPool(t, tc.source)
			if _, status := boundedQuery(t, tc, 30*time.Millisecond, tc.absent); status != BoundedStopped {
				t.Fatalf("stalled database: status=%d", status)
			}
			release()
			waitDetached(t, tc.source)
			// Exercise the slot limit independently of when the real deadline expired.
			for attempt := 0; attempt < 2; attempt++ {
				licenseCache.Load().removeSource(tc.source.id)
				day := tc.source.lookupDay(time.Now())
				release = holdPool(t, tc.source)
				before := tc.source.db.Stats().WaitCount
				for range 2 {
					c, cancel := waitingLookup(t, tc)
					cancel()
					if status := c.wait(t); status != BoundedStopped {
						t.Fatalf("canceled lookup: status=%d", status)
					}
				}
				if tc.source.loggedError.Load() {
					t.Fatal("running out of time used the shared license-error message")
				}
				if _, status := boundedQuery(t, tc, time.Second, tc.absent); status != BoundedUnavailable || tc.source.db.Stats().WaitCount != before+2 || tc.source.detached.Load() != 2 {
					t.Fatalf("lookups piled up behind a stalled database: status=%d waiting=%d", status, tc.source.db.Stats().WaitCount-before)
				}
				release()
				waitDetached(t, tc.source)
				if tc.source.loggedError.Load() {
					t.Fatal("late answer consumed the license error message")
				}
				result, status := LookupCachedForADIF(tc.adif, tc.absent)
				if day != tc.source.lookupDay(time.Now()) {
					if attempt != 0 {
						t.Fatal("no stable day for pool control")
					}
					continue
				}
				if status != BoundedAnswer || !result.Available || result.Found {
					t.Fatalf("late absence not cached: %+v status=%d", result, status)
				}
				break
			}
			release = holdPool(t, tc.source)
			c, _ := waitingLookup(t, tc)
			// A snapshot replaced while the query waits must not supply evidence.
			tc.source.generation.Add(1)
			release()
			if status := c.wait(t); status != BoundedUnavailable {
				t.Fatalf("answer from a replaced snapshot: status=%d", status)
			}
			if tc.source.loggedError.Load() {
				t.Fatal("stale generation consumed the license error message")
			}
			if err := tc.source.db.Close(); err != nil {
				t.Fatal(err)
			}
			if _, status := boundedQuery(t, tc, time.Second, tc.absent); status != BoundedUnavailable || !tc.source.loggedError.Load() {
				t.Fatalf("real failure after a timeout: status=%d logged=%t", status, tc.source.loggedError.Load())
			}
		})
	}
}
