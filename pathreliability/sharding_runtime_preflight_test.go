package pathreliability

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/internal/testsupport"
)

// Only the short runtime preflight uses these gates. Each Compact releases
// a fresh batch before its API clock starts. Roles are eligible to run, even
// on one CPU; this is not evidence of simultaneous lock contention. Reserve
// a real operation after each call so a fast role cannot retire too early.
type pathShardPreflight struct {
	launch   [2]chan struct{}
	finished [2]chan struct{}
	midpoint chan struct{}
}

func newPathShardPreflight() *pathShardPreflight {
	p := &pathShardPreflight{midpoint: make(chan struct{}, 4)}
	for phase := range p.launch {
		p.launch[phase] = make(chan struct{})
		p.finished[phase] = make(chan struct{})
	}
	return p
}

func awaitPathShardRoles(ctx context.Context, ready <-chan struct{}) bool {
	for range 4 {
		select {
		case <-ctx.Done():
			return false
		case <-ready:
		}
	}
	return true
}

// advance executes the original workload up to an exclusive iteration limit.
// The first successful operation signals active, as in the fixed workload.
func (p *pathShardPreflight) run(ctx context.Context, operations int, maintenance bool, advance func(int) error) error {
	if err := advance(1); err != nil {
		return err
	}
	for phase, end := range [2]int{operations / 2, operations} {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.launch[phase]:
		}
		if !maintenance {
			return advance(operations)
		}
		if err := advance(end - 1); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.finished[phase]:
		}
		if err := advance(end); err != nil {
			return err
		}
		if phase == 0 {
			// Exactly one slot per role. No owner can be stranded on cancellation.
			p.midpoint <- struct{}{}
		}
	}
	return nil
}

func (p *pathShardPreflight) compact(ctx context.Context, phase int, measure func()) bool {
	if p == nil {
		measure()
		return true
	}
	if phase == 1 && !awaitPathShardRoles(ctx, p.midpoint) {
		return false
	}
	close(p.launch[phase])
	measure()
	close(p.finished[phase])
	return true
}

// Hold the simulated API open until all runnable work has drained. A schedule
// which merely parks every role across Compact fails the in-call checks.
func TestPathShardPreflightSchedule(t *testing.T) {
	for _, maintenance := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			p := newPathShardPreflight()
			ready := make(chan struct{}, 4)
			var progress [4]int
			joined := make(chan struct{}, 4)
			start := func(role int) {
				go func() {
					defer func() { joined <- struct{}{} }()
					err := p.run(t.Context(), 16, maintenance, func(end int) error {
						progress[role] = end
						if end == 1 {
							ready <- struct{}{}
						}
						return nil
					})
					if err != nil {
						t.Error(err)
					}
				}()
			}
			for role := range 3 {
				start(role)
			}
			go func() {
				if !awaitPathShardRoles(t.Context(), ready) {
					return
				}
				if !maintenance {
					close(p.launch[0])
					return
				}
				for phase := range 2 {
					if !p.compact(t.Context(), phase, func() {
						synctest.Wait()
						for role, n := range progress {
							if n != 7+phase*8 {
								t.Errorf("phase %d role %d reached %d during Compact", phase, role, n)
							}
						}
					}) {
						t.Error("unexpected cancellation")
					}
				}
			}()
			// A late fourth worker must hold the first three at the first call.
			// No other goroutine may call Wait while this one is waiting.
			synctest.Wait()
			if progress != [4]int{1, 1, 1, 0} {
				t.Fatalf("early release: %v", progress)
			}
			start(3)
			for range 4 {
				<-joined
			}
			if progress != [4]int{16, 16, 16, 16} {
				t.Fatalf("missing post-call work: %v", progress)
			}
		})
	}
}

func TestPathShardPreflightCancellation(t *testing.T) {
	for stop := range 4 {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p := newPathShardPreflight()
			gates := []chan struct{}{p.launch[0], p.finished[0], p.launch[1], p.finished[1]}
			for _, gate := range gates[:stop] {
				close(gate)
			}
			var progress int
			done := make(chan error, 1)
			go func() { done <- p.run(ctx, 16, true, func(end int) error { progress = end; return nil }) }()
			synctest.Wait()
			if progress != [4]int{1, 7, 8, 15}[stop] {
				t.Fatalf("wait %d reached %d", stop, progress)
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("wait %d: %v", stop, err)
			}
			if awaitPathShardRoles(ctx, p.midpoint) {
				t.Fatal("incomplete barrier passed")
			}
		})
	}
}

func TestPathShardPreflightWorkerFailure(t *testing.T) {
	f := newPathShardFixture(t, ReceiverContributionOff, true)
	f.prepareMaintenance(t)
	f.predictor = nil
	f.preflight = newPathShardPreflight()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var result pathShardRunResult
	var clocks [4]*testsupport.Clock
	for i := range clocks {
		clocks[i] = testsupport.NewClock(t)
		result.Roles[i].latencies = make([]int64, 16)
	}
	clock := testsupport.NewClock(t)
	e := f.prepareExecution(ctx, cancel, "ContendedMaintenance", 16, clocks, clock, &result)
	defer e.stop()
	e.run(clock.NowNS())
	err := e.err()
	if err == nil || (!strings.Contains(err.Error(), "rejected input") && !strings.Contains(err.Error(), "lost observed")) ||
		!e.maintenanceRetired || e.rolesRetired != [4]bool{true, true, true, true} {
		t.Fatalf("original failure or owner retirement lost: %v, roles=%v maintenance=%v", err, e.rolesRetired, e.maintenanceRetired)
	}
}

func TestPathShardPreflightOverlap(t *testing.T) {
	role := pathShardRoleResult{StartNS: 10, EndNS: 20}
	for _, tt := range []struct {
		start, end int64
		want       bool
	}{{1, 10, false}, {20, 21, false}, {21, 22, false}, {9, 11, true}, {12, 14, true}} {
		interval := pathShardAPIInterval{StartNS: tt.start, EndNS: tt.end}
		if interval.overlapsRole(role) != tt.want {
			t.Errorf("bad overlap for %+v", interval)
		}
	}
}
