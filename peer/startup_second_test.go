//go:build !qualification

package peer

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Only the initial startup reading is shifted in selected session tests.
// Manager.Start must still enter the gate, observe a later second and then
// use real timestamps. Retry budgets and all elapsed clocks are untouched.
func startSessionFixture(ctx context.Context, m *Manager, advance bool) error {
	if !advance {
		return m.Start(ctx)
	}
	prior := time.Now().Add(-time.Second)
	var reads atomic.Uint64
	m.protocol.wallNow = func() time.Time {
		if reads.Add(1) == 1 {
			return prior
		}
		return time.Now()
	}
	if err := m.Start(ctx); err != nil {
		return err
	}
	if m.protocol.startupSecond != prior.Unix() || reads.Load() < 2 || m.pc9xGated.Load() {
		m.Stop()
		return fmt.Errorf("startup clock gate: second=%d want=%d reads=%d gated=%t",
			m.protocol.startupSecond, prior.Unix(), reads.Load(), m.pc9xGated.Load())
	}
	return nil
}

func TestPeerStartupSecondBoundary(t *testing.T) {
	for _, scenario := range []string{"advance", "cancel", "stall"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				p := &protocolController{manager: &Manager{}, wallNow: time.Now}
				if scenario == "stall" {
					p.wallNow = func() time.Time { return start }
				}
				done := make(chan error, 1)
				go func() { done <- p.waitStartupSecond(ctx) }()
				bound := time.Second
				if scenario == "stall" {
					bound = 5 * time.Second
				}
				time.Sleep(bound - time.Nanosecond)
				synctest.Wait()
				// The controller owns clockGate until the result is received.
				if len(done) != 0 || p.manager.pc9xGated.Load() {
					t.Fatalf("startup finished or gated before %v", bound)
				}
				var wantErr error
				if scenario == "cancel" {
					cancel()
					wantErr = context.Canceled
				} else {
					time.Sleep(time.Nanosecond)
				}
				synctest.Wait()
				select {
				case err := <-done:
					wantGate := scenario == "stall"
					if !errors.Is(err, wantErr) || p.startupSecond != start.Unix() || p.clockGate != wantGate || p.manager.pc9xGated.Load() != wantGate {
						t.Fatalf("startup err=%v second=%d gates=%t/%t", err, p.startupSecond, p.clockGate, p.manager.pc9xGated.Load())
					}
				default:
					t.Fatal("startup failed to return at boundary")
				}
			})
		})
	}
}
