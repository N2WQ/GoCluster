//go:build qualification

// File role: Decides whether a qualification run delivered its planned spots and
// says why when it did not. Timing is judged elsewhere.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"strings"
	"time"

	"dxcluster/config"
)

// errQualificationBlocked ends a long run whose spots flood control is refusing.
var errQualificationBlocked = errors.New("flood control blocked spots")

// observeQualificationFlood counts every arrival without refusing any. One
// generated spotter sends the whole load, far above the shipped limits.
func observeQualificationFlood(cfg *config.Config) {
	rails := &cfg.FloodControl.Rails
	for _, rail := range []*config.FloodRailConfig{&rails.DECall, &rails.SourceNode, &rails.SpotterIP, &rails.DXCall} {
		rail.Action = config.FloodActionObserve
	}
}

type qualificationFloodTotals struct {
	Arrivals, OverLimit, Blocked uint64
	TableFull                    uint64 // Limits skipped because the table had no room for a new sender.
	NextQueueFull                uint64 // Includes arrivals still waiting when a run stops early.
	FreeCopies, UntrackedCopies  uint64
	PartnerQueueRefused          uint64 // Refused before flood control saw them.
}

func qualificationFloodCounts(r *clusterRuntime) *qualificationFloodTotals {
	arrivals, observed, suppressed, dropped, overflow, _ := r.floodController.GetStats()
	totals := &qualificationFloodTotals{Arrivals: arrivals, OverLimit: observed + suppressed + dropped, Blocked: suppressed + dropped, TableFull: overflow,
		FreeCopies: r.statsTracker.FloodFreeCopies(), UntrackedCopies: r.statsTracker.FloodCopyFallback(), PartnerQueueRefused: r.peerIngress.Refusals()}
	if admitted, _, _ := r.deduplicator.GetStats(); arrivals > totals.Blocked+admitted {
		totals.NextQueueFull = arrivals - totals.Blocked - admitted
	}
	return totals
}

type qualificationDeliveryPlan struct {
	NewSpots, Repeats, UserDeliveries, PartnerDeliveries int
}

// planQualificationDelivery follows the declared schedule, not what a run did.
func planQualificationDelivery(p qualificationProfile) qualificationDeliveryPlan {
	var plan qualificationDeliveryPlan
	interval, repeats, senders := 6*time.Millisecond, 10, uint64(1)
	if p.copies {
		interval, repeats, senders = qualificationCopyInterval, qualificationCopySenders-1, uint64(1)<<qualificationCopySenders-1
	}
	all := ^uint64(0) >> uint(64-p.peers)
	for at := time.Duration(0); at < p.load; at += interval {
		spots := 1
		if !p.copies {
			spots = qualificationNewPerTick(p, at)
		}
		plan.NewSpots += spots
		plan.Repeats += repeats
		plan.UserDeliveries += spots * 100
		plan.PartnerDeliveries += spots * bits.OnesCount64(all&^(qualificationFaultMask(p, at)|senders))
	}
	return plan
}

type qualificationDeliveryReport struct {
	Planned                          qualificationDeliveryPlan
	OfferedNewSpots, OfferedRepeats  int
	UserRequired, UserReceived       int
	PartnerRequired, PartnerReceived int
	ShippedFloodSettings             bool
	FloodIncludesOtherFeeds          bool
	Flood                            *qualificationFloodTotals
	Failure                          string // Empty when every planned spot arrived.
}

func newQualificationDeliveryReport(p qualificationProfile, newSpots, repeats int, rows []qualificationRecipientResult, clients int, flood *qualificationFloodTotals) qualificationDeliveryReport {
	d := qualificationDeliveryReport{Planned: planQualificationDelivery(p), OfferedNewSpots: newSpots, OfferedRepeats: repeats,
		ShippedFloodSettings: p.shippedFlood, FloodIncludesOtherFeeds: p.mixed, Flood: flood}
	for i, row := range rows {
		if i < clients {
			d.UserRequired += row.RequiredSpots
			d.UserReceived += row.ReceivedSpots
		} else {
			d.PartnerRequired += row.RequiredSpots
			d.PartnerReceived += row.ReceivedSpots
		}
	}
	d.Failure = d.failure(p)
	return d
}

func (d *qualificationDeliveryReport) failure(p qualificationProfile) string {
	var reasons []string
	add := func(format string, args ...any) { reasons = append(reasons, fmt.Sprintf(format, args...)) }
	for _, side := range []struct {
		name                        string
		planned, required, received int
	}{
		{"users", d.Planned.UserDeliveries, d.UserRequired, d.UserReceived},
		{"partners", d.Planned.PartnerDeliveries, d.PartnerRequired, d.PartnerReceived},
	} {
		if side.received != side.planned {
			add("%s received %d of %d required spots", side.name, side.received, side.planned)
		} else if side.required != side.planned {
			add("%s were due %d required spots but the plan has %d", side.name, side.required, side.planned)
		}
	}
	if d.OfferedNewSpots != d.Planned.NewSpots {
		add("%d of %d planned new spots were sent", d.OfferedNewSpots, d.Planned.NewSpots)
	}
	if d.OfferedRepeats != d.Planned.Repeats {
		add("%d of %d planned repeats were sent", d.OfferedRepeats, d.Planned.Repeats)
	}
	f := d.Flood
	if f == nil {
		add("flood control totals are missing")
		return "DELIVERY FAILED: " + strings.Join(reasons, "; ")
	}
	if f.Blocked != 0 {
		add("flood control blocked %d arrivals", f.Blocked)
	}
	switch {
	case p.copies:
		if f.OverLimit != 0 || f.TableFull != 0 {
			add("%d arrivals were over a flood limit and %d checks found a full flood table, but this load must fit", f.OverLimit, f.TableFull)
		}
		if f.UntrackedCopies != 0 {
			add("%d copies could not be tracked", f.UntrackedCopies)
		}
		// A copy refused at the partner queue is neither charged nor free, so
		// only the charged count has a fixed expected value.
		if charged := int64(f.Arrivals) - int64(f.FreeCopies); charged != int64(d.OfferedNewSpots) {
			add("%d arrivals were charged for %d spots", charged, d.OfferedNewSpots)
		}
	case !p.shippedFlood && f.OverLimit == 0:
		add("flood control found nothing over a limit, so it was off or not counting")
	}
	if len(reasons) == 0 {
		return ""
	}
	if f.NextQueueFull != 0 {
		add("the queue after flood control turned away %d", f.NextQueueFull)
	}
	add("the partner queue refused %d", f.PartnerQueueRefused)
	return "DELIVERY FAILED: " + strings.Join(reasons, "; ")
}

// lead records a failure ahead of all others, because it usually explains them.
func (o *qualificationOracle) lead(message string) {
	o.failures.Add(1)
	o.failureMu.Lock()
	defer o.failureMu.Unlock()
	o.examples = append([]string{message}, o.examples[:min(len(o.examples), 31)]...)
}

// sampleMinute stops a run that flood control is emptying. Other losses continue
// to the end, where the missing spot numbers are evidence.
func (d *qualificationDriver) sampleMinute(minute int) error {
	state, err := d.service.QualificationSnapshot(d.ctx)
	if err != nil {
		return err
	}
	d.samples = append(d.samples, state)
	d.t.Logf("%s minute%d new=%d dup=%d PC92=%d checker_failures=%d", d.profile.name, minute, d.newSpots, d.duplicates, d.pc92Count, d.oracle.failures.Load())
	flood, err := d.service.floodTotals(d.ctx)
	if err != nil {
		return err
	}
	if flood.Blocked != 0 {
		return fmt.Errorf("%w: %d arrivals by minute %d", errQualificationBlocked, flood.Blocked, minute)
	}
	if state.SpotRefused+state.PC92Refused+state.PC93Refused+state.PC93InputRefused+state.BulletinRefused != 0 || state.ClockGated || state.PublicationGated {
		return fmt.Errorf("unexpected capacity/clock gate: %+v", state)
	}
	return nil
}

func (s *qualificationService) floodTotals(ctx context.Context) (*qualificationFloodTotals, error) {
	reply, err := s.call(ctx, qualificationRequest{Kind: "flood"})
	if err == nil && reply.Flood == nil {
		err = errors.New("service returned no flood control totals")
	}
	return reply.Flood, err
}

// qualificationDurations returns the time really spent under load and the drain
// still to do. Nothing useful arrives after flood control has emptied a run.
func qualificationDurations(p qualificationProfile, elapsed time.Duration, loadErr error) (load, drain time.Duration) {
	load, drain = p.load, p.drain
	if loadErr != nil {
		load = min(elapsed, p.load)
	}
	if errors.Is(loadErr, errQualificationBlocked) {
		drain = 0
	}
	return load, drain
}
