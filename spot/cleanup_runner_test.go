package spot

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestPeriodicCleanupStartStopIdempotent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const interval = 2 * time.Millisecond

		var mu sync.Mutex
		var quit chan struct{}
		var ticks atomic.Uint64
		defer stopPeriodicCleanup(&mu, &quit)

		startPeriodicCleanup(&mu, &quit, interval, func() {
			ticks.Add(1)
		})
		if quit == nil {
			t.Fatalf("expected cleanup loop to set quit channel")
		}
		firstQuit := quit

		startPeriodicCleanup(&mu, &quit, interval, func() {
			t.Error("second cleanup callback ran")
		})
		if quit != firstQuit {
			t.Fatalf("expected second start call to be ignored")
		}

		checkFirstCleanupTick(t, &ticks, interval)

		stopPeriodicCleanup(&mu, &quit)
		if quit != nil {
			t.Fatalf("expected stop to clear quit channel")
		}
		stopPeriodicCleanup(&mu, &quit)
	})
}

func TestPeriodicCleanupStopHaltsTicks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const interval = 2 * time.Millisecond

		var mu sync.Mutex
		var quit chan struct{}
		var ticks atomic.Uint64
		defer stopPeriodicCleanup(&mu, &quit)

		startPeriodicCleanup(&mu, &quit, interval, func() {
			ticks.Add(1)
		})

		checkFirstCleanupTick(t, &ticks, interval)
		time.Sleep(interval)
		synctest.Wait()
		if got := ticks.Load(); got != 2 {
			t.Fatalf("ticks after two intervals = %d, want 2", got)
		}

		stopPeriodicCleanup(&mu, &quit)
		synctest.Wait()
		for i := 1; i <= 8; i++ {
			time.Sleep(interval)
			synctest.Wait()
			if got := ticks.Load(); got != 2 {
				t.Fatalf("ticks %d intervals after stop = %d, want 2", i, got)
			}
		}
	})
}

func checkFirstCleanupTick(t *testing.T, ticks *atomic.Uint64, interval time.Duration) {
	t.Helper()
	// Let the worker install its ticker before advancing the clock.
	synctest.Wait()
	time.Sleep(interval - time.Nanosecond)
	synctest.Wait()
	if got := ticks.Load(); got != 0 {
		t.Fatalf("ticks before first interval = %d, want 0", got)
	}
	time.Sleep(time.Nanosecond)
	synctest.Wait()
	if got := ticks.Load(); got != 1 {
		t.Fatalf("ticks at first interval = %d, want 1", got)
	}
}
