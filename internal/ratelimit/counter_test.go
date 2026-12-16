package ratelimit

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestCounterNilSafe(t *testing.T) {
	var counter *Counter
	if total, ok := counter.Inc(); ok || total != 0 {
		t.Fatalf("expected nil counter Inc to return (0,false), got (%d,%t)", total, ok)
	}
	if got := counter.Total(); got != 0 {
		t.Fatalf("expected nil counter total to be 0, got %d", got)
	}
}

func TestCounterAlwaysLogsWhenIntervalDisabled(t *testing.T) {
	counter := NewCounter(0)
	for i := 1; i <= 3; i++ {
		total, ok := counter.Inc()
		if !ok {
			t.Fatalf("expected logging enabled for call %d", i)
		}
		if total != uint64(i) {
			t.Fatalf("expected total %d, got %d", i, total)
		}
	}
	if got := counter.Total(); got != 3 {
		t.Fatalf("expected total 3, got %d", got)
	}
}

func TestCounterThrottlesByInterval(t *testing.T) {
	checkCounterInterval(t, NewCounter)
}

func TestCounterWithRetryMatchesBaseSemantics(t *testing.T) {
	checkCounterInterval(t, NewCounterWithRetry)
}

func checkCounterInterval(t *testing.T, newCounter func(time.Duration) Counter) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Millisecond
		counter := newCounter(interval)
		check := func(wantTotal uint64, wantLog bool) {
			t.Helper()
			if total, ok := counter.Inc(); total != wantTotal || ok != wantLog {
				t.Fatalf("Inc() = (%d,%t), want (%d,%t)", total, ok, wantTotal, wantLog)
			}
		}
		check(1, true)
		check(2, false)
		time.Sleep(12 * time.Millisecond)
		check(3, true)

		// A suppressed increment must not move the next interval boundary.
		time.Sleep(interval - time.Nanosecond)
		check(4, false)
		time.Sleep(time.Nanosecond)
		check(5, true)
	})
}
