package netutil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

type acceptTestListener struct {
	next func() (net.Conn, error)
}

func (l acceptTestListener) Accept() (net.Conn, error) { return l.next() }
func (acceptTestListener) Addr() net.Addr              { return nil }
func (acceptTestListener) Close() error                { return nil }

func TestAcceptWithBackoffDelayAndReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		left, right := net.Pipe()
		defer left.Close()
		defer right.Close()

		want := []time.Duration{0, 5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000, 0, 5}
		for i := range want {
			want[i] *= time.Millisecond
		}
		var waits []time.Duration
		last := time.Now()
		listener := acceptTestListener{next: func() (net.Conn, error) {
			now := time.Now()
			waits = append(waits, now.Sub(last))
			last = now
			switch len(waits) {
			case 11, 13:
				return left, nil
			default:
				return nil, errors.New("resource unavailable")
			}
		}}
		for range 2 {
			conn, _, err := AcceptWithBackoff(listener, nil, nil, func(int64, error) {})
			if err != nil || conn != left {
				t.Fatalf("AcceptWithBackoff returned (%v, %v)", conn, err)
			}
		}
		if !slices.Equal(waits, want) {
			t.Fatalf("waits = %v, want %v", waits, want)
		}
	})
}

func TestAcceptWithBackoffReportsOnFailuresAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		left, right := net.Pipe()
		defer left.Close()
		defer right.Close()

		type reportEvent struct {
			at    time.Duration
			count int64
			cause string
		}
		start := time.Now()
		attempts := 0
		reports := make(chan reportEvent, 10)
		listener := acceptTestListener{next: func() (net.Conn, error) {
			attempts++
			switch attempts {
			case 1:
				return nil, errors.New("first")
			case 2:
				time.Sleep(130 * time.Second) // Accept itself is blocked across two reporting intervals.
				return nil, errors.New("latest after block")
			case 3:
				return nil, errors.New("suppressed")
			case 4:
				time.Sleep(time.Minute - 70*time.Millisecond)
				return nil, errors.New("just before log deadline")
			case 5:
				return nil, errors.New("latest before recovery")
			case 6, 8:
				return left, nil
			case 7:
				return nil, errors.New("new streak")
			default:
				return nil, net.ErrClosed
			}
		}}
		report := func(count int64, err error) {
			event := reportEvent{at: time.Since(start), count: count}
			if err != nil {
				event.cause = err.Error()
			}
			reports <- event
			if err == nil {
				time.Sleep(500 * time.Millisecond) // A slow recovery report must not rebase acceptedAt.
			}
		}
		type accepted struct {
			conn net.Conn
			at   time.Time
			err  error
		}
		got := make(chan accepted, 1)
		go func() {
			conn, at, err := AcceptWithBackoff(listener, nil, nil, report)
			got <- accepted{conn, at, err}
		}()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if len(reports) != 1 {
			t.Fatalf("got %d reports while accept is blocked, want first failure only", len(reports))
		}
		first := <-got
		if first.err != nil || first.conn != left || time.Since(first.at) != 500*time.Millisecond {
			t.Fatalf("first accept = %+v, timestamp age %v", first, time.Since(first.at))
		}
		conn, _, err := AcceptWithBackoff(listener, nil, nil, report)
		if err != nil || conn != left {
			t.Fatalf("next accept returned (%v, %v)", conn, err)
		}
		want := []reportEvent{
			{0, 1, "first"},
			{130*time.Second + 5*time.Millisecond, 2, "latest after block"},
			{190*time.Second + 5*time.Millisecond, 5, "latest before recovery"},
			{190*time.Second + 85*time.Millisecond, 5, ""},
			{190*time.Second + 585*time.Millisecond, 1, "new streak"},
			{190*time.Second + 590*time.Millisecond, 1, ""},
		}
		close(reports)
		var observed []reportEvent
		for event := range reports {
			observed = append(observed, event)
		}
		if !slices.Equal(observed, want) {
			t.Fatalf("reports = %v, want %v", observed, want)
		}
	})
}

func TestAcceptWithBackoffStopsDuringCappedWait(t *testing.T) {
	for _, name := range []string{"listener stop", "parent cancellation"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stop := make(chan struct{})
				parent := make(chan struct{})
				attempts, reports := 0, 0
				listener := acceptTestListener{next: func() (net.Conn, error) {
					attempts++
					if attempts > 9 {
						return nil, net.ErrClosed
					}
					return nil, errors.New("unavailable")
				}}
				done := make(chan error, 1)
				go func() {
					_, _, err := AcceptWithBackoff(listener, stop, parent, func(int64, error) {
						reports++
					})
					done <- err
				}()
				time.Sleep(1275 * time.Millisecond)
				synctest.Wait()
				stoppedAt := time.Now()
				if name == "listener stop" {
					close(stop)
				} else {
					close(parent)
				}
				if err := <-done; !errors.Is(err, context.Canceled) || attempts != 9 || reports != 1 || time.Since(stoppedAt) != 0 {
					t.Fatalf("stop = %v, attempts = %d, reports = %d, delay = %v", err, attempts, reports, time.Since(stoppedAt))
				}
			})
		})
	}
}

func TestAcceptWithBackoffReturnsWrappedClosure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		closed := fmt.Errorf("closed listener: %w", net.ErrClosed)
		attempts := 0
		listener := acceptTestListener{next: func() (net.Conn, error) {
			attempts++
			return nil, closed
		}}
		conn, _, err := AcceptWithBackoff(listener, nil, nil, func(int64, error) {
			t.Error("terminal closure reported as a retry or recovery")
		})
		if conn != nil || !errors.Is(err, closed) || attempts != 1 {
			t.Fatalf("returned (%v, %v) after %d attempts", conn, err, attempts)
		}
	})
}
