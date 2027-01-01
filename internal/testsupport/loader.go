// File role: Isolate database/sql loader faults without registering a driver
// or replacing a process-wide production factory.
package testsupport

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
)

// LoaderFixture describes the query and row shape owned by a command.
type LoaderFixture struct {
	Query         string
	Columns       []string
	Good, BadScan []driver.Value
}

type loaderConnector struct {
	input                                      LoaderFixture
	nextErr, closeErr                          error
	scanFault                                  bool
	queries, nextCalls, rowsClosed, connClosed atomic.Int32
}

// Open supplies one valid row followed by EOF and checks retirement.
func (f LoaderFixture) Open(t *testing.T) *sql.DB {
	t.Helper()
	return (&loaderConnector{input: f}).open(t)
}

// CheckFailures injects an iteration error, an EOF close error, and a scan
// error with a second close error. The caller also checks for partial results.
func (f LoaderFixture) CheckFailures(t *testing.T, load func(*testing.T, *sql.DB) error, iterate, scan, closeRows, badValue string) {
	t.Helper()
	nextFault := errors.New("fixture row Next failure")
	closeFault := errors.New("fixture row Close failure")
	for _, tc := range []struct {
		name      string
		connector *loaderConnector
		cause     error
		wants     []string
	}{
		{"next", &loaderConnector{input: f, nextErr: nextFault}, nextFault, []string{iterate}},
		// database/sql records automatic EOF Close failure in Rows.Err.
		{"eof-close", &loaderConnector{input: f, closeErr: closeFault}, closeFault, []string{iterate}},
		{"scan-and-close", &loaderConnector{input: f, scanFault: true, closeErr: closeFault}, closeFault, []string{scan, closeRows, badValue}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := load(t, tc.connector.open(t))
			if !errors.Is(err, tc.cause) {
				t.Fatalf("lost %v: %v", tc.cause, err)
			}
			for _, want := range tc.wants {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("causal error %q missing: %v", want, err)
				}
			}
		})
	}
}

func (c *loaderConnector) open(t *testing.T) *sql.DB {
	t.Helper()
	db := sql.OpenDB(c)
	t.Cleanup(func() {
		// Observe row retirement before closing the pool.
		if c.queries.Load() != 1 || c.nextCalls.Load() != 2 || c.rowsClosed.Load() != 1 {
			t.Errorf("queries=%d next=%d rows closed=%d", c.queries.Load(), c.nextCalls.Load(), c.rowsClosed.Load())
		}
		if err := db.Close(); err != nil || c.connClosed.Load() != 1 {
			t.Errorf("connections closed=%d err=%v", c.connClosed.Load(), err)
		}
	})
	return db
}

func (c *loaderConnector) Connect(context.Context) (driver.Conn, error) { return loaderConn{c}, nil }
func (*loaderConnector) Driver() driver.Driver                          { return loaderDriver{} }

type loaderDriver struct{}

func (loaderDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fixture requires its isolated connector")
}

type loaderConn struct{ state *loaderConnector }

func (loaderConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("fixture does not prepare statements")
}
func (c loaderConn) Close() error { c.state.connClosed.Add(1); return nil }
func (loaderConn) Begin() (driver.Tx, error) {
	return nil, errors.New("fixture does not begin transactions")
}
func (c loaderConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if !strings.Contains(query, c.state.input.Query) {
		return nil, errors.New("fixture did not reach loader query: " + query)
	}
	c.state.queries.Add(1)
	return &loaderRows{state: c.state}, nil
}

type loaderRows struct {
	state *loaderConnector
	step  int
}

func (r *loaderRows) Columns() []string { return r.state.input.Columns }
func (r *loaderRows) Close() error      { r.state.rowsClosed.Add(1); return r.state.closeErr }
func (r *loaderRows) Next(values []driver.Value) error {
	r.state.nextCalls.Add(1)
	r.step++
	if r.step == 1 {
		copy(values, r.state.input.Good)
		return nil
	}
	if r.state.nextErr != nil {
		return r.state.nextErr
	}
	if r.step == 2 && r.state.scanFault {
		copy(values, r.state.input.BadScan)
		return nil
	}
	return io.EOF
}
