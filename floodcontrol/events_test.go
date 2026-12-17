package floodcontrol

import (
	"bytes"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/spot"
)

func reportFixture(cfg config.FloodControlConfig, capacity, limit int) (*Controller, *report, *[]string) {
	var lines []string
	c := New(cfg, nil, nil, func(string) {})
	c.SetAdmissionSink(func(*spot.Spot) bool { return true })
	c.SetEventLog(nil, func(_ time.Time, line []byte) bool {
		lines = append(lines, string(line))
		return true
	})
	c.events.start = time.Now()
	return c, newReport(c.events, c.rails, capacity, limit), &lines
}

// Drive the real admission decision and supply an independent serialized clock.
// No controller goroutines run in these boundary tests.
func submit(c *Controller, s *spot.Spot, policy, elapsed time.Duration, n int) {
	for range n {
		c.Admit(time.Unix(0, 0).Add(policy), s)
		b := c.events.pending
		b.items[b.used-1].at = elapsed
	}
}

func checkLine(t *testing.T, lines []string, fields ...string) {
	t.Helper()
	for _, line := range lines {
		match := true
		for _, field := range fields {
			if !strings.Contains(" "+line+" ", " "+field+" ") {
				match = false
				break
			}
		}
		if match {
			return
		}
	}
	t.Fatalf("missing %v in %v", fields, lines)
}

func TestFloodEventOverlapAndQuietInterval(t *testing.T) {
	c, r, lines := reportFixture(shippedFloodPolicy(t), 150, 10)
	s := testSpot("W1ABC", spot.SourcePeer)
	submit(c, s, 0, 0, 87)
	c.cleanup(time.Unix(240, 0))
	submit(c, s, 240*time.Second, 240*time.Second, 20)
	r.consume(c.events.pending, 301*time.Second, false)
	// The reporter wins the 37 simultaneous DX breaches. Each burst has
	// twelve passes. Cleanup between bursts must not lose the first 87.
	if len(*lines) != 2 || c.suppressed.Load() != 83 {
		t.Fatal(*lines, c.suppressed.Load())
	}
	checkLine(t, *lines, "rule=decall", "actor=W1ABC", "observed=107", "peak=87", "breaches=83", "suppressed=83")
	checkLine(t, *lines, "rule=dxcall", "observed=107", "peak=87", "breaches=37", "suppressed=0")
}

func TestFloodEventInclusivePeakAcrossIntervals(t *testing.T) {
	cfg := testFloodConfig(config.FloodActionSuppress, 4)
	c, r, lines := reportFixture(cfg, 8, 4)
	s := testSpot("W1ABC", spot.SourcePeer)
	submit(c, s, 0, 0, 1)
	submit(c, s, time.Minute, time.Minute, 1)
	submit(c, s, time.Minute, time.Minute+1, 1)
	r.consume(c.events.pending, 90*time.Second, false)
	if len(*lines) != 1 {
		t.Fatal(*lines)
	}
	checkLine(t, *lines, "observed=2", "peak=2", "breaches=2", "suppressed=2")
	// The caller timestamp moves backwards while processing time advances.
	// The actual verdict remains authoritative even with a low measured peak.
	c.events.pending.used = 0
	submit(c, s, 0, 130*time.Second, 1)
	r.consume(c.events.pending, 131*time.Second, true)
	checkLine(t, *lines, "observed=1", "peak=1", "breaches=1", "suppressed=1")
}

func TestFloodEventOverloadAndRecovery(t *testing.T) {
	cfg := testFloodConfig(config.FloodActionSuppress, 8)
	cfg.LogIntervalSeconds = 120
	c, r, lines := reportFixture(cfg, 2, 1)
	s := testSpot("W1ABC", spot.SourcePeer)
	submit(c, s, 0, 0, 4)
	submit(c, testSpot("W2ABC", spot.SourcePeer), 0, 0, 3)
	submit(c, s, 80*time.Second, 80*time.Second, 2)
	r.consume(c.events.pending, 120*time.Second, false)
	checkLine(t, *lines, "actor=W1ABC", "peak>=2", "observed=6", "suppressed=4", "incomplete=true")
	checkLine(t, *lines, "unattributed_arrivals=3", "suppressed=2")
	c.events.pending.used = 0
	submit(c, s, 150*time.Second, 150*time.Second, 2)
	r.consume(c.events.pending, 240*time.Second, false)
	checkLine(t, *lines, "actor=W1ABC", "peak=2", "incomplete=false", "suppressed=1")
	if len(r.rules[0].rows) != 0 || r.rules[0].n != 0 {
		t.Fatal("stale diagnostic history")
	}
}

func TestFloodEventHistoryEvictionAndCutoff(t *testing.T) {
	c, r, lines := reportFixture(testFloodConfig(config.FloodActionObserve, 4), 2, 4)
	s := testSpot("W1ABC", spot.SourcePeer)
	submit(c, s, 0, 0, 3)
	submit(c, s, 30*time.Second, 30*time.Second, 1)
	submit(c, s, 91*time.Second, 91*time.Second, 2)
	r.consume(c.events.pending, 120*time.Second, false)
	if len(*lines) != 3 {
		t.Fatal(*lines)
	}
	checkLine(t, *lines, "peak>=2", "observe_only=2", "observed=3")
	checkLine(t, *lines, "peak>=2", "observe_only=1", "observed=1")
	checkLine(t, *lines, "peak=2", "incomplete=false", "observed=2")
}

func TestFloodEventOverflowAndSanitization(t *testing.T) {
	c, r, lines := reportFixture(testFloodConfig(config.FloodActionDrop, 2), 10, 4)
	for _, name := range []string{"W1\nABC", strings.Repeat("X", actorBytes+1), "W3ABC"} {
		submit(c, testSpot(name, spot.SourcePeer), 0, 0, 2)
	}
	r.consume(c.events.pending, time.Second, true)
	checkLine(t, *lines, "actor=W1%0AABC", "dropped=1")
	checkLine(t, *lines, "tracking_overflow=2", "unattributed_arrivals=2", "dropped=1")
	if len(*lines) != 2 || c.dropped.Load() != 2 || c.overflow.Load() != 2 {
		t.Fatal(*lines)
	}
}

func TestFloodEventPrecedenceAndNativeExemption(t *testing.T) {
	cfg := shippedFloodPolicy(t)
	cfg.Rails.DXCall.Action = config.FloodActionDrop
	cfg.Rails.DXCall.ActiveMode = "moderate"
	c, r, lines := reportFixture(cfg, 128, 10)
	c.SetAdmissionSink(func(*spot.Spot) bool { return false })
	submit(c, testSpot("W1ABC", spot.SourcePeer), 0, 0, 20)
	submit(c, testSpot("W1ABC", spot.SourceRBN), 0, 0, 20)
	r.consume(c.events.pending, time.Second, true)
	if len(*lines) != 2 {
		t.Fatal(*lines)
	}
	checkLine(t, *lines, "source=PEER", "rule=decall", "breaches=8", "suppressed=3")
	checkLine(t, *lines, "source=PEER", "rule=dxcall", "threshold=15", "breaches=5", "dropped=5")
}

func TestFloodEventBatchPressure(t *testing.T) {
	c, r, lines := reportFixture(testFloodConfig(config.FloodActionSuppress, 1), 10, 4)
	s := testSpot("W1ABC", spot.SourcePeer)
	for range batchSize + 7 {
		c.Admit(time.Now(), s)
	}
	r.consume(c.events.pending, time.Since(c.events.start), true)
	checkLine(t, *lines, "reason=batch_full", "unattributed_arrivals=7", "suppressed=7")
	checkLine(t, *lines, fmt.Sprintf("suppressed=%d", batchSize-1), "incomplete=true")
}

func TestFloodEventQueuedAndDirectStop(t *testing.T) {
	var warnings bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&warnings)
	defer log.SetOutput(previous)
	cfg := testFloodConfig(config.FloodActionSuppress, 4)
	c := New(cfg, nil, nil, func(string) {})
	admitted := make(chan struct{}, 1)
	c.SetAdmissionSink(func(*spot.Spot) bool { admitted <- struct{}{}; return true })
	var lines []string
	c.SetEventLog(nil, func(_ time.Time, line []byte) bool { lines = append(lines, string(line)); return false })
	c.Start()
	defer c.Stop()
	s := testSpot("W1ABC", spot.SourcePeer)
	c.Input() <- s
	select {
	case <-admitted:
	case <-time.After(time.Second):
		t.Fatal("queued input not processed")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() { c.Admit(time.Now(), s) })
	}
	wg.Wait()
	for range 3 {
		wg.Go(c.Stop)
	}
	wg.Wait()
	checkLine(t, lines, "observed=33", "suppressed=32", "peak=33")
	if !strings.Contains(warnings.String(), "1 summary records rejected") {
		t.Fatal(warnings.String())
	}
	if len(lines) != 1 {
		t.Fatal(lines)
	}
}

func TestEventLargeWindowDeadline(t *testing.T) {
	const largest = time.Duration(1<<63 - 1)
	q := reportRule{rail: &railState{window: largest.Truncate(time.Second)}}
	if got := q.horizon(2 * time.Second); got != largest {
		t.Fatalf("wrapped deadline %s", got)
	}
}

func TestFloodEventRecoveryWithinNextInterval(t *testing.T) {
	for _, second := range []int{350, 500} {
		cfg := testFloodConfig(config.FloodActionSuppress, 4)
		cfg.LogIntervalSeconds = 300
		c, r, lines := reportFixture(cfg, 10, 4)
		submit(c, testSpot(strings.Repeat("X", actorBytes+1), spot.SourcePeer), 299*time.Second, 299*time.Second, 2)
		at := time.Duration(second) * time.Second
		submit(c, testSpot("W1ABC", spot.SourcePeer), at, at, 2)
		r.consume(c.events.pending, 600*time.Second, false)
		checkLine(t, *lines, "actor=W1ABC", fmt.Sprintf("incomplete=%t", second == 350))
	}
}
