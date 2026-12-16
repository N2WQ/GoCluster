package cluster

import (
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/spot"
)

func TestTelnetSpotStabilizerDelayBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTelnetSpotStabilizer(time.Second, 1)
		s.Start()
		defer s.Stop()
		sp := spot.NewSpot("K1ABC", "W1XYZ", 7010.0, "CW")
		for checks := range 2 {
			if !s.EnqueueWithChecks(sp, checks, "retry") {
				t.Fatalf("enqueue %d refused", checks)
			}
			time.Sleep(time.Second - time.Nanosecond)
			synctest.Wait()
			if s.Pending() != 1 || len(s.ReleaseChan()) != 0 {
				t.Fatalf("early release on check %d", checks)
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			select {
			case got := <-s.ReleaseChan():
				if got == nil || got.spot != sp || got.checksCompleted != checks || s.Pending() != 0 {
					t.Fatalf("wrong release on check %d: %+v", checks, got)
				}
			default:
				t.Fatalf("missing release at one second on check %d", checks)
			}
		}
	})
}

func TestTelnetSpotStabilizerReleasesAfterDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stab := newTelnetSpotStabilizer(25*time.Millisecond, 8)
		stab.Start()
		defer stab.Stop()

		s := spot.NewSpot("K1ABC", "W1XYZ", 7010.0, "CW")
		if ok := stab.Enqueue(s); !ok {
			t.Fatalf("expected enqueue to succeed")
		}

		select {
		case got := <-stab.ReleaseChan():
			if got == nil || got.spot != s {
				t.Fatalf("expected released spot pointer to match enqueued spot")
			}
			if got.checksCompleted != 0 {
				t.Fatalf("expected checksCompleted=0 for first release, got %d", got.checksCompleted)
			}
			if got.delayReason != "" {
				t.Fatalf("expected empty delay reason for default enqueue, got %q", got.delayReason)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("timed out waiting for delayed release")
		}
	})
}

func TestTelnetSpotStabilizerEnqueueRespectsMaxPending(t *testing.T) {
	stab := newTelnetSpotStabilizer(100*time.Millisecond, 1)
	// Intentionally do not start the scheduler: this keeps pending at the cap.

	first := spot.NewSpot("K1AAA", "W1XYZ", 7010.0, "CW")
	if ok := stab.Enqueue(first); !ok {
		t.Fatalf("expected first enqueue to succeed")
	}

	second := spot.NewSpot("K1BBB", "W1XYZ", 7011.0, "CW")
	if ok := stab.Enqueue(second); ok {
		t.Fatalf("expected second enqueue to fail at max pending")
	}
	if pending := stab.Pending(); pending != 1 {
		t.Fatalf("expected pending count 1, got %d", pending)
	}
}

func TestTelnetSpotStabilizerReleasesInEnqueueOrderForSameDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stab := newTelnetSpotStabilizer(20*time.Millisecond, 8)
		stab.Start()
		defer stab.Stop()

		// With two equal deadlines the heap stays FIFO even without a tie-break.
		// A third forces reordering after the first pop.
		want := []*spot.Spot{
			spot.NewSpot("K1AAA", "W1XYZ", 7010.0, "CW"),
			spot.NewSpot("K1BBB", "W1XYZ", 7011.0, "CW"),
			spot.NewSpot("K1CCC", "W1XYZ", 7012.0, "CW"),
		}
		for i, sp := range want {
			if !stab.Enqueue(sp) {
				t.Fatalf("enqueue %d failed", i)
			}
		}
		synctest.Wait()
		time.Sleep(stab.delay - time.Nanosecond)
		synctest.Wait()
		if int(stab.Pending()) != len(want) || len(stab.ReleaseChan()) != 0 {
			t.Fatal("released before shared deadline")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if len(stab.ReleaseChan()) != len(want) || stab.Pending() != 0 {
			t.Fatal("all releases must be ready at the same deadline")
		}
		for i, sp := range want {
			if got := <-stab.ReleaseChan(); got == nil || got.spot != sp {
				t.Fatalf("FIFO release %d = %+v, want spot %p", i, got, sp)
			}
		}
	})
}

func TestTelnetSpotStabilizerReleaseCarriesChecksCompleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stab := newTelnetSpotStabilizer(20*time.Millisecond, 8)
		stab.Start()
		defer stab.Stop()

		s := spot.NewSpot("K1CHK", "W1XYZ", 7010.0, "CW")
		if ok := stab.EnqueueWithChecks(s, 2, "ambiguous_resolver"); !ok {
			t.Fatalf("expected enqueue with checks to succeed")
		}

		select {
		case got := <-stab.ReleaseChan():
			if got == nil || got.spot != s {
				t.Fatalf("expected released spot pointer to match enqueued spot")
			}
			if got.checksCompleted != 2 {
				t.Fatalf("expected checksCompleted=2, got %d", got.checksCompleted)
			}
			if got.delayReason != "ambiguous_resolver" {
				t.Fatalf("expected delayReason to round-trip, got %q", got.delayReason)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("timed out waiting for delayed release")
		}
	})
}

func TestTelnetSpotStabilizerReleaseCarriesResolverContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stab := newTelnetSpotStabilizer(20*time.Millisecond, 8)
		stab.Start()
		defer stab.Stop()

		s := spot.NewSpot("K1CTX", "W1XYZ", 7010.0, "CW")
		key := spot.NewResolverSignalKey(7010.0, "40m", "CW", 500)
		if ok := stab.EnqueueWithContext(s, 1, "unknown_or_nonrecent", key, true, true); !ok {
			t.Fatalf("expected enqueue with context to succeed")
		}

		select {
		case got := <-stab.ReleaseChan():
			if got == nil || got.spot != s {
				t.Fatalf("expected released spot pointer to match enqueued spot")
			}
			if !got.hasResolverKey {
				t.Fatalf("expected hasResolverKey=true")
			}
			if got.resolverKey != key {
				t.Fatalf("expected resolver key %q, got %q", key.String(), got.resolverKey.String())
			}
			if !got.evidenceEnqueued {
				t.Fatalf("expected evidenceEnqueued=true")
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("timed out waiting for delayed release")
		}
	})
}
