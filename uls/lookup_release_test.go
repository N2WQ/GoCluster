// File role: Proves that an ordinary license lookup which runs out of time, or
// an opening check that does, never leaves the license file open.
package uls

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"modernc.org/sqlite"
)

const fccTestQuery = "SELECT state FROM AM WHERE call_sign=? LIMIT 1;"

// ordinaryQuery is the database part of an ordinary lookup, with the test's
// context in place of the five-second one.
func ordinaryQuery(ctx context.Context, tc boundedSource, db *sql.DB, call string) (LookupResult, error) {
	if tc.source == canadianSnapshot {
		return queryCanadianLicense(ctx, db, call, time.Now())
	}
	return queryFCCOnce(ctx, db, fccTestQuery, call)
}

func openedFixture(t *testing.T, tc boundedSource) *sql.DB {
	t.Helper()
	db, _ := tc.source.getDatabase(t.Context())
	if db == nil {
		t.Fatal("fixture did not open")
	}
	return db
}

var (
	eventRowsRead     atomic.Int32
	registerEventRows = sync.OnceValue(func() error {
		return sqlite.RegisterScalarFunction("test_event_row", 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
			eventRowsRead.Add(1)
			if hook := duringLookup.Swap(nil); hook != nil {
				(*hook)()
			}
			return args[0], nil
		})
	})
)

// hookEvents adds four matching events and calls the hook while a row's values
// are collected. It must stay a plain column: hookTable's condition, or a CASE,
// adds a jump at which SQLite notices the cancellation and cleans up by itself.
func hookEvents(t *testing.T, path string) {
	t.Helper()
	if err := registerEventRows(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(t.Context(), `
		WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4)
		INSERT INTO Events(special,start_day,end_day,trustee,use_by,uncertain,prefix_kind)
		SELECT 'VE3ABC','2000-01-01','2999-12-31','','',0,0 FROM n;
		ALTER TABLE Events RENAME TO Events_rows;
		CREATE VIEW Events AS SELECT id,special,test_event_row(start_day) AS start_day,
			end_day,trustee,use_by,uncertain,prefix_kind FROM Events_rows;`)
	if closeErr := db.Close(); err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
}

// The driver sees the cancellation while each statement is running, which is
// when it could abandon the statement with the file still open.
func TestCanceledLookupReleasesDatabase(t *testing.T) {
	sources := boundedSources()
	for _, tc := range []struct {
		boundedSource
		table string
	}{{sources[0], "AM"}, {sources[1], "CA"}, {sources[1], "Events"}} {
		t.Run(tc.name+"/"+tc.table, func(t *testing.T) {
			path := boundedFixture(t, tc.boundedSource)
			if tc.table == "Events" {
				hookEvents(t, path)
			} else {
				hookTable(t, path, tc.table)
			}
			db := openedFixture(t, tc.boundedSource)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stop := func() {
				cancel()
				time.Sleep(20 * time.Millisecond) // A driver that can see the stop must see it before its answer.
			}
			duringLookup.Store(&stop)
			defer duringLookup.Store(nil)
			result, err := ordinaryQuery(ctx, tc.boundedSource, db, tc.licensed)
			if duringLookup.Load() != nil {
				t.Fatal("the statement never read the hooked table")
			}
			if !errors.Is(err, context.Canceled) || result != (LookupResult{}) {
				t.Errorf("canceled lookup: %+v err=%v", result, err)
			}
			tc.source.setPath("")
			requireFileReleased(t, path)
		})
	}
}

// Both public lookups get their answer after the real five-second limit.
func TestLateLookupIsUnavailableAndReleasesDatabase(t *testing.T) {
	tables := map[string]string{"fcc": "AM", "ised": "CA"}
	type late struct {
		boundedSource
		path   string
		result chan LookupResult
	}
	var lookups []late
	for _, tc := range boundedSources() {
		path := boundedFixture(t, tc)
		hookTable(t, path, tables[tc.name])
		openedFixture(t, tc)
		lookups = append(lookups, late{tc, path, make(chan LookupResult, 1)})
	}
	defer duringLookup.Store(nil)
	for _, l := range lookups {
		running := make(chan struct{})
		delay := func() { close(running); time.Sleep(5*time.Second + 100*time.Millisecond) }
		duringLookup.Store(&delay)
		go func() { l.result <- LookupForADIF(l.adif, l.licensed) }()
		select {
		case <-running:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s lookup never started", l.name)
		}
	}
	for _, l := range lookups {
		if got := <-l.result; got != (LookupResult{}) {
			t.Errorf("%s late answer was used: %+v", l.name, got)
		}
		if !l.source.loggedError.Load() {
			t.Errorf("%s late answer was not reported", l.name)
		}
		if _, status := LookupCachedForADIF(l.adif, l.licensed); status != BoundedMiss {
			t.Errorf("%s late answer was cached: %d", l.name, status)
		}
		l.source.setPath("")
		requireFileReleased(t, l.path)
	}
}

// signalContext records who asks for its cancellation signal. A statement that
// can be canceled must ask, either itself or by deriving another context.
type signalContext struct {
	context.Context
	mu     sync.Mutex
	askers []string
}

func (c *signalContext) Done() <-chan struct{} {
	pcs := make([]uintptr, 1)
	runtime.Callers(2, pcs)
	frame, _ := runtime.CallersFrames(pcs).Next()
	// Waiting for a pool connection and between lock retries should be canceled.
	if !strings.HasPrefix(frame.Function, "database/sql.(*DB).conn") && !strings.HasPrefix(frame.Function, "dxcluster/uls.") {
		c.mu.Lock()
		c.askers = append(c.askers, frame.Function)
		c.mu.Unlock()
	}
	return c.Context.Done()
}

func (c *signalContext) take() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	askers := c.askers
	c.askers = nil
	return askers
}

// Covers the statements that no SQL function can interrupt: PRAGMA and LIMIT 0.
func TestLicenseStatementsCannotBeCanceled(t *testing.T) {
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			boundedFixture(t, tc)
			limited, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			ctx := &signalContext{Context: limited}
			db, _ := tc.source.getDatabase(ctx)
			if db == nil {
				t.Fatal("fixture did not open")
			}
			if askers := ctx.take(); len(askers) != 0 {
				t.Errorf("opening can be canceled: %v", askers)
			}
			if result, err := ordinaryQuery(ctx, tc, db, tc.licensed); err != nil || !result.Found {
				t.Errorf("lookup: %+v err=%v", result, err)
			}
			if askers := ctx.take(); len(askers) != 0 {
				t.Errorf("lookup can be canceled: %v", askers)
			}
			if tc.source == fccSnapshot {
				if !fccColumnsReady(ctx, db) {
					t.Error("fixture columns not ready")
				}
				if askers := ctx.take(); len(askers) != 0 {
					t.Errorf("readiness check can be canceled: %v", askers)
				}
			}
			// Control: a query that can be canceled must be noticed.
			var version int
			if err := db.QueryRowContext(ctx, "PRAGMA user_version;").Scan(&version); err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(ctx.take(), func(asker string) bool { return strings.HasPrefix(asker, "modernc.org/sqlite.") }) {
				t.Fatal("a cancelable query went unnoticed")
			}
		})
	}
}

// Work that has not started when time runs out must not start.
func TestCanadianLookupStopsBetweenSteps(t *testing.T) {
	tc := boundedSources()[1]
	for _, step := range []struct {
		table string
		rows  int32
	}{{"CA", 0}, {"Events", 1}} {
		t.Run(step.table, func(t *testing.T) {
			path := boundedFixture(t, tc)
			hookEvents(t, path)
			if step.table == "CA" {
				hookTable(t, path, "CA")
			}
			db := openedFixture(t, tc)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stop := func() {
				cancel()
				time.Sleep(20 * time.Millisecond)
			}
			duringLookup.Store(&stop)
			defer duringLookup.Store(nil)
			eventRowsRead.Store(0)
			if _, err := ordinaryQuery(ctx, tc, db, "VE3ABC"); !errors.Is(err, context.Canceled) {
				t.Errorf("canceled lookup: %v", err)
			}
			if rows := eventRowsRead.Load(); rows != step.rows {
				t.Errorf("read %d event rows, want %d", rows, step.rows)
			}
			eventRowsRead.Store(0) // Control: without a limit all four are read.
			if _, err := ordinaryQuery(t.Context(), tc, db, "VE3ABC"); err != nil || eventRowsRead.Load() != 4 {
				t.Errorf("control: rows=%d err=%v", eventRowsRead.Load(), err)
			}
		})
	}
}

// scriptedDB answers each query from the test, with no file or real driver.
type scriptedDB struct {
	query func(attempt int) (driver.Rows, error)
	count int
}

func (s *scriptedDB) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s *scriptedDB) Driver() driver.Driver                        { return nil }
func (s *scriptedDB) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (s *scriptedDB) Begin() (driver.Tx, error) { return nil, errors.New("unexpected transaction") }
func (s *scriptedDB) Close() error              { return nil }
func (s *scriptedDB) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	s.count++
	return s.query(s.count)
}

type stateRow struct{ read bool }

func (*stateRow) Columns() []string { return []string{"state"} }
func (*stateRow) Close() error      { return nil }
func (r *stateRow) Next(dest []driver.Value) error {
	if r.read {
		return io.EOF
	}
	r.read, dest[0] = true, "CA"
	return nil
}

var errLockedFile = errors.New("database is locked (5) (SQLITE_BUSY)")

func TestLookupRetriesLockedDatabase(t *testing.T) {
	fccSnapshot.loggedError.Store(false)
	script := &scriptedDB{query: func(attempt int) (driver.Rows, error) {
		if attempt < 3 {
			return nil, errLockedFile
		}
		return &stateRow{}, nil
	}}
	db := sql.OpenDB(script)
	defer db.Close()
	got := queryLicenseContext(t.Context(), db, fccTestQuery, "K1ABC", fccSnapshot.generation.Load())
	if want := (LookupResult{Available: true, Found: true, State: "CA"}); got != want || script.count != 3 || fccSnapshot.loggedError.Load() {
		t.Fatalf("result=%+v attempts=%d logged=%t", got, script.count, fccSnapshot.loggedError.Load())
	}
}

// A lock that outlasts the limit stays a lock: it is not a database failure and
// must not use up the source's one failure message.
func TestLockedDatabaseAtLimitIsNotReported(t *testing.T) {
	fccSnapshot.loggedError.Store(false)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	script := &scriptedDB{query: func(int) (driver.Rows, error) {
		cancel()
		return nil, errLockedFile
	}}
	db := sql.OpenDB(script)
	defer db.Close()
	got := queryLicenseContext(ctx, db, fccTestQuery, "K1ABC", fccSnapshot.generation.Load())
	if got != (LookupResult{}) || script.count != 1 || fccSnapshot.loggedError.Load() {
		t.Fatalf("result=%+v attempts=%d logged=%t", got, script.count, fccSnapshot.loggedError.Load())
	}
}

// A late "not found" is no answer either: it could reject a licensed station.
func TestLateNotFoundIsNotAnAnswer(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := sql.OpenDB(&scriptedDB{query: func(int) (driver.Rows, error) {
		cancel()
		return &stateRow{read: true}, nil
	}})
	defer db.Close()
	if got, err := queryFCCOnce(ctx, db, fccTestQuery, "K1ABC"); !errors.Is(err, context.Canceled) || got != (LookupResult{}) {
		t.Fatalf("late not found: %+v err=%v", got, err)
	}
}

// The spot pipeline recovers from a panic, so a lookup must pass it on. Closing
// a connection that panicked would wait forever instead.
func TestLookupPassesOnDriverPanic(t *testing.T) {
	for _, tc := range boundedSources() {
		t.Run(tc.name, func(t *testing.T) {
			db := sql.OpenDB(&scriptedDB{query: func(int) (driver.Rows, error) { panic("driver fault") }})
			defer db.Close()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			recovered := make(chan any, 1)
			go func() {
				defer func() { recovered <- recover() }()
				_, _ = ordinaryQuery(ctx, tc, db, tc.licensed)
			}()
			select {
			case got := <-recovered:
				if got != "driver fault" {
					t.Fatalf("recovered %v", got)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("lookup never returned after a driver panic")
			}
		})
	}
}

func TestCanadianPoolWaitHonorsQueryBudget(t *testing.T) {
	db := sql.OpenDB(&scriptedDB{query: func(int) (driver.Rows, error) { return nil, errors.New("unexpected query") }})
	defer db.Close()
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := queryCanadianLicense(ctx, db, "VE3ABC", time.Now())
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pool wait: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("pool wait ignored the lookup budget")
	}
}
