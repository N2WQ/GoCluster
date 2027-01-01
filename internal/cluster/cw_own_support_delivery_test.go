//go:build !qualification

package cluster

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

// ownSupportLiveResolver is selectiveLiveResolver with a configurable
// reporter cap, so an original can hold more than eight receivers.
func ownSupportLiveResolver(t *testing.T, cfg config.CallCorrectionConfig, reporters int) (*spot.SignalResolver, *spot.SignalResolverDriver, spot.ResolverSignalKey) {
	t.Helper()
	r := spot.NewSignalResolver(spot.SignalResolverConfig{QueueSize: 128, MaxActiveKeys: 8,
		MaxCandidatesPerKey: 16, MaxReportersPerCand: reporters, HysteresisWindows: 1,
		EvalMinInterval: time.Nanosecond, SweepInterval: time.Nanosecond, InactiveTTL: 5 * time.Minute,
		MaxEditDistance: cfg.MaxEditDistance, DistanceModelCW: cfg.DistanceModelCW, DistanceModelRTTY: cfg.DistanceModelRTTY})
	t.Cleanup(r.Stop)
	driver, err := spot.NewSignalResolverDriver(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := driver.SetProcessElapsed(0); err != nil {
		t.Fatal(err)
	}
	return r, driver, spot.NewResolverSignalKey(14020, "20m", "CW", cfg.FrequencyToleranceHz)
}

func ownSupportReceiver(prefix string, i int) string {
	return fmt.Sprintf("%s%c%c", prefix, 'A'+i/26, 'A'+i%26)
}

// TestCWOwnSupportRetentionDelivery drives the guard through live delivery:
// the reason reaches the decision emitter as retained and the tracker as a
// rejection, the veto reaches the family suppressor, the stabilizer release
// re-evaluates it, and an abstention lets the rename through.
func TestCWOwnSupportRetentionDelivery(t *testing.T) {
	temporalDeliveryDirectory(t)
	newFixture := serialAmbiguityDelivery(t)
	for _, tc := range []struct {
		name         string
		enabled      bool
		separation   bool
		original     int     // Original receivers other than the focal one.
		originalKHz  float64 // Their frequency.
		neighborLoss bool    // Overflow the next bucket with original reports.
		release      string
		family       bool
		want         string
		wantReason   string
		otherReason  string // A non-own-support reason expected once.
	}{
		{name: "switch_off", original: 9, originalKHz: 14020, want: "K1ABD"},
		{name: "immediate", enabled: true, original: 9, originalKHz: 14020, family: true, want: "K1ABC", wantReason: correctionflow.CWOwnSupportRetained},
		{name: "stabilizer", enabled: true, original: 9, originalKHz: 14020, release: "stabilizer", family: true, want: "K1ABC", wantReason: correctionflow.CWOwnSupportRetained},
		// A held call whose release sees fewer than eight receivers is renamed.
		{name: "stabilizer_seven", enabled: true, original: 7, originalKHz: 14020, release: "stabilizer", want: "K1ABD"},
		{name: "immediate_seven", enabled: true, original: 7, originalKHz: 14020, want: "K1ABD"},
		{name: "gap", enabled: true, original: 4, originalKHz: 14020.3, want: "K1ABC", wantReason: correctionflow.CWOwnSupportGapRetained},
		// The guard abstains on lost evidence; the ordinary resolver's own loss
		// rule is what keeps the call, under its own reason.
		{name: "neighbor_loss_abstains", enabled: true, original: 9, originalKHz: 14020, neighborLoss: true, release: "stabilizer", want: "K1ABC", otherReason: "resolver_evidence_loss"},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			cfg := selectiveLiveConfig()
			cfg.SelectiveRescueEnabled = false
			cfg.CWFrequencySeparationEnabled = tc.separation
			cfg.CWOwnSupportEnabled = tc.enabled
			cfg.ResolverNeighborhoodEnabled, cfg.ResolverNeighborhoodBucketRadius, cfg.ResolverNeighborhoodMaxDistance = true, 1, 1
			at := time.Now().UTC().Add(-3 * time.Second)
			r, driver, key := ownSupportLiveResolver(t, cfg, 16)
			for i := 0; i < tc.original; i++ {
				ambiguityDeliveryAdd(t, r, key, "K1ABC", ownSupportReceiver("N1O", i), tc.originalKHz, at)
			}
			for i := 0; i < 14; i++ {
				ambiguityDeliveryAdd(t, r, key, "K1ABD", ownSupportReceiver("N2W", i), 14020, at)
			}
			if tc.neighborLoss {
				neighbor := key
				neighbor.Bucket++
				for i := 0; i < 20; i++ {
					ambiguityDeliveryAdd(t, r, neighbor, "K1ABC", ownSupportReceiver("N3L", i), 14020.5, at)
				}
			}
			driver.Drain()
			driver.Sweep(at.Add(time.Millisecond))
			if tc.neighborLoss {
				sources := correctionflow.ReadFrequencySources(r, key, cfg, time.Now().UTC())
				if sources[2].Snapshot.EvidenceLoss || !sources[3].Present || !sources[3].Snapshot.EvidenceLoss {
					t.Fatalf("fixture: decision slot loss=%v neighbor present=%v loss=%v",
						sources[2].Snapshot.EvidenceLoss, sources[3].Present, sources[3].Snapshot.EvidenceLoss)
				}
			}
			f := newFixture(t, r, cfg)
			if tc.family {
				seedCWRetentionFamilyOffer(t, f, key, 14020)
			}
			events := b32CaptureDecisions(t, f.pipeline, "ui")
			s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
			s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, at
			if tc.release == "stabilizer" {
				f.pipeline.handleStabilizerRelease(holdCWRetentionForStabilizer(t, f.pipeline, s, key))
			} else {
				f.pipeline.processSpotBody(s, nil)
			}
			rows := f.ring.GetRecent(2)
			if len(rows) != 1 || rows[0].DXCallNorm != tc.want || s.DXCallNorm != tc.want {
				t.Fatalf("delivered %d rows, spot=%s, want %s (%v)", len(rows), s.DXCallNorm, tc.want, f.pipeline.tracker.CorrectionDecisionReasons())
			}
			reasons := f.pipeline.tracker.CorrectionDecisionReasons()
			for _, r := range []string{correctionflow.CWOwnSupportRetained, correctionflow.CWOwnSupportGapRetained} {
				want := uint64(0)
				if r == tc.wantReason {
					want = 1
				}
				if reasons[r] != want {
					t.Fatalf("reason %s=%d want %d (%v)", r, reasons[r], want, reasons)
				}
			}
			if tc.otherReason != "" && reasons[tc.otherReason] != 1 {
				t.Fatalf("reason %s missing: %v", tc.otherReason, reasons)
			}
			if (tc.want == "K1ABD") != (f.pipeline.tracker.CallCorrections() != 0) {
				t.Fatalf("correction count=%d", f.pipeline.tracker.CallCorrections())
			}
			if tc.wantReason != "" {
				found := false
				for _, line := range events() {
					found = found || strings.Contains(line, "outcome=retained reason="+tc.wantReason+" input=K1ABC call=K1ABC proposed=K1ABD")
				}
				if !found {
					t.Fatalf("decision lines lack the retention: %q", events())
				}
			}
			if tc.family {
				assertCWRetentionTCP(t, f, tc.want, true)
			}
		}) {
			return
		}
	}
}

// TestCWOwnSupportFollowsSeparation: when frequency separation and own
// support both keep the original, separation's reason is reported.
func TestCWOwnSupportFollowsSeparation(t *testing.T) {
	evaluate := func(separation, own bool) string {
		cfg := selectiveLiveConfig()
		cfg.SelectiveRescueEnabled = false
		cfg.CWFrequencySeparationEnabled, cfg.CWOwnSupportEnabled = separation, own
		at := time.Now().UTC().Add(-3 * time.Second)
		r, driver, key := selectiveLiveResolver(t, cfg)
		for _, receiver := range []string{"N0BBB", "N0CCC", "N0GGG"} {
			ambiguityDeliveryAdd(t, r, key, "K1ABC", receiver, 14020, at)
		}
		for _, receiver := range []string{"N0BBB", "N0CCC", "N0DDD", "N0EEE", "N0FFF"} {
			ambiguityDeliveryAdd(t, r, key, "K1ABD", receiver, 14020.3, at)
		}
		driver.Drain()
		driver.Sweep(at.Add(time.Millisecond))
		p := &outputPipeline{correctionCfg: cfg, signalResolver: r, recentBandStore: spot.NewRecentBandStore(time.Minute)}
		s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
		s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, at
		req := cwRetentionRequest{pipeline: p, context: &outputSpotContext{spot: s, cwDecayPrior: r.CaptureCWDecayPrior(key)}, immediate: true, admittedAt: time.Now().UTC()}
		return req.evaluate(key, "K1ABC", "K1ABD", time.Now().UTC())
	}
	for _, tc := range []struct {
		separation, own bool
		want            string
	}{
		{true, false, cwFrequencyRetained},
		{false, true, correctionflow.CWOwnSupportGapRetained},
		{true, true, cwFrequencyRetained},
		{false, false, ""},
	} {
		if got := evaluate(tc.separation, tc.own); got != tc.want {
			t.Fatalf("separation=%t own=%t: reason %q want %q", tc.separation, tc.own, got, tc.want)
		}
	}
}

// cwOwnSupportDifferentialFixture holds original receivers (other than the
// focal N0AAA) at originalKHz and fourteen winner receivers at 14020, with a
// reporter cap of 16.
func cwOwnSupportDifferentialFixture(original int, originalKHz float64) func(*testing.T, bool, bool, bool) (*outputPipeline, spot.ResolverSignalKey, time.Time, func(string) *spot.Spot, spot.CWDecayPrior) {
	return func(t *testing.T, cfgFrequency, cfgBurst, rescue bool) (*outputPipeline, spot.ResolverSignalKey, time.Time, func(string) *spot.Spot, spot.CWDecayPrior) {
		t.Helper()
		cfg := selectiveLiveConfig()
		cfg.CWFrequencySeparationEnabled, cfg.CWBurstWPMEnabled, cfg.SelectiveRescueEnabled = cfgFrequency, cfgBurst, rescue
		at := time.Now().UTC().Add(-3 * time.Second)
		r, driver, key := ownSupportLiveResolver(t, cfg, 16)
		for i := 0; i < original; i++ {
			ambiguityDeliveryAdd(t, r, key, "K1ABC", ownSupportReceiver("N1O", i), originalKHz, at)
		}
		for i := 0; i < 14; i++ {
			ambiguityDeliveryAdd(t, r, key, "K1ABD", ownSupportReceiver("N2W", i), 14020, at)
		}
		driver.Drain()
		driver.Sweep(at.Add(time.Millisecond))
		p := &outputPipeline{correctionCfg: cfg, signalResolver: r, cwBursts: correctionflow.NewCWBurstHistory(),
			recentBandStore: spot.NewRecentBandStore(time.Minute)}
		report := func(string) *spot.Spot {
			s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
			s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, at
			return s
		}
		return p, key, time.Now().UTC(), report, r.CaptureCWDecayPrior(key)
	}
}

// frozenPrototypeOwnSupport is the replay prototype's guard at commit
// 2bfbc7d1 (cmd/rbn_replay ownSupportRetention/ownSupportFromSources), kept
// as the V2 oracle. It reads maps; the shipped code sorts. Evidence loss in
// any present slot abstains.
func frozenPrototypeOwnSupport(sources [5]correctionflow.FrequencySource, focal, original, winner string, k int, gapHz float64, gapK int) string {
	type latest struct {
		at  time.Time
		khz float64
		ok  bool
	}
	originalKey, winnerKey := spot.CorrectionVoteKey(original), spot.CorrectionVoteKey(winner)
	orig, win := map[string]latest{}, map[string]latest{}
	for slot := range sources {
		src := &sources[slot]
		if !src.Present {
			continue
		}
		if src.Snapshot.EvidenceLoss {
			return ""
		}
		src.Evidence.Range(func(call string, o spot.ResolverReceiverObservation) bool {
			if o.WeightMilli <= 0 {
				return true
			}
			var into map[string]latest
			switch spot.CorrectionVoteKey(call) {
			case originalKey:
				if o.Receiver == focal {
					return true
				}
				into = orig
			case winnerKey:
				into = win
			default:
				return true
			}
			known := !o.FrequencyConflict && o.FrequencyKHz > 0
			prev, seen := into[o.Receiver]
			switch {
			case !seen:
				into[o.Receiver] = latest{at: o.ObservedAt, khz: o.FrequencyKHz, ok: known}
			case known && (!prev.ok || o.ObservedAt.After(prev.at)):
				into[o.Receiver] = latest{at: o.ObservedAt, khz: o.FrequencyKHz, ok: true}
			}
			return true
		})
	}
	median := func(values []float64) float64 {
		sorted := append([]float64(nil), values...)
		sort.Float64s(sorted)
		n := len(sorted)
		if n%2 == 1 {
			return sorted[n/2]
		}
		return (sorted[n/2-1] + sorted[n/2]) / 2
	}
	var origKHz, winKHz []float64
	for _, v := range orig {
		if v.ok {
			origKHz = append(origKHz, v.khz)
		}
	}
	for _, v := range win {
		if v.ok {
			winKHz = append(winKHz, v.khz)
		}
	}
	if k > 0 && len(orig) >= k {
		return correctionflow.CWOwnSupportRetained
	}
	if gapHz > 0 && len(orig) >= gapK && len(origKHz) >= gapK && len(winKHz) > 0 {
		gap := median(origKHz) - median(winKHz)
		if gap < 0 {
			gap = -gap
		}
		if gap*1000 >= gapHz {
			return correctionflow.CWOwnSupportGapRetained
		}
	}
	return ""
}

// TestCWOwnSupportMatchesLegacyAndPrototype: with the switch off the live
// adapter equals the frozen pre-change safeguards; with it on, it equals
// them where they retain and otherwise the frozen prototype, applied to the
// same population, license rule, current read and intact evidence.
func TestCWOwnSupportMatchesLegacyAndPrototype(t *testing.T) {
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(cwDifferentialCTY))
	if err != nil {
		t.Fatal(err)
	}
	fixtures := []struct {
		name   string
		build  func(*testing.T, bool, bool, bool) (*outputPipeline, spot.ResolverSignalKey, time.Time, func(string) *spot.Spot, spot.CWDecayPrior)
		speeds []string
	}{
		{"frequency", cwDifferentialFrequencyFixture, []string{""}},
		{"burst", cwDifferentialBurstFixture, []string{"26 WPM", "20 WPM"}},
		{"own_nine", cwOwnSupportDifferentialFixture(9, 14020), []string{""}},
		{"own_seven", cwOwnSupportDifferentialFixture(7, 14020), []string{""}},
		{"own_gap", cwOwnSupportDifferentialFixture(4, 14020.3), []string{""}},
	}
	seen := map[string]int{}
	cases := 0
	for _, fx := range fixtures {
		for cfgMask := 0; cfgMask < 4; cfgMask++ {
			cfgFrequency, cfgBurst := cfgMask&1 != 0, cfgMask&2 != 0
			p, key, at, report, prior := fx.build(t, cfgFrequency, cfgBurst, false)
			for _, own := range []bool{false, true} {
				p.correctionCfg.CWOwnSupportEnabled = own
				for variant := 0; variant < 4; variant++ {
					wired, human := variant&1 != 0, variant&2 != 0
					var licenseDB *cty.CTYDatabase
					if wired {
						licenseDB = db
					}
					for _, speed := range fx.speeds {
						base := report(speed)
						base.IsHuman = human
						for _, winner := range []string{"K1ABD", "W9ZZZ"} {
							for mask := 0; mask < 4; mask++ {
								immediate, held := mask&1 != 0, mask&2 != 0
								for _, delta := range []time.Duration{0, -time.Hour} {
									mk := func() *cwRetentionRequest {
										s := base.Clone()
										s.CWBurstFocal = base.CWBurstFocal
										ctx := &outputSpotContext{spot: s, cwDecayPrior: prior, stabilizerHeld: held, ctyDB: licenseDB}
										return &cwRetentionRequest{pipeline: p, context: ctx, immediate: immediate, admittedAt: at.Add(delta)}
									}
									gotReq, wantReq := mk(), mk()
									decisionAt := at.Add(delta)
									got := gotReq.evaluate(key, "K1ABC", winner, decisionAt)
									want := wantReq.legacyEvaluate(key, "K1ABC", winner, decisionAt)
									if !own && got != want {
										t.Fatalf("%s switch off cfg=%02b variant=%d winner=%s mask=%02b delta=%s: new %q legacy %q",
											fx.name, cfgMask, variant, winner, mask, delta, got, want)
									}
									s := wantReq.context.spot
									if own && want == "" && !human && s.SourceType == spot.SourceRBN && !s.RBNCQReceivedAt.IsZero() && !s.IsBeacon &&
										(licenseDB == nil || !cwOriginalLicenseRejected(licenseDB, p.metaCache, s, "K1ABC")) {
										sources := correctionflow.ReadFrequencySources(p.signalResolver, key, p.correctionCfg, decisionAt)
										current := true
										for i := range sources {
											if sources[i].Present && sources[i].Snapshot.EvaluatedAt.After(decisionAt) {
												current = false
											}
										}
										if current {
											want = frozenPrototypeOwnSupport(sources, "N0AAA", "K1ABC", winner, 8, 150, 3)
										}
									}
									if own && got != want {
										t.Fatalf("%s switch on cfg=%02b variant=%d winner=%s mask=%02b delta=%s: new %q oracle %q",
											fx.name, cfgMask, variant, winner, mask, delta, got, want)
									}
									cases++
									seen[got]++
								}
							}
						}
					}
				}
			}
		}
	}
	for _, r := range []string{"", cwFrequencyRetained, cwBurstRetained, correctionflow.CWOwnSupportRetained, correctionflow.CWOwnSupportGapRetained} {
		if seen[r] == 0 {
			t.Fatalf("differential missed %q over %d cases: %v", r, cases, seen)
		}
	}
	t.Logf("%d cases: %v", cases, seen)
}

// TestCWOwnSupportAllocations: the guard adds no allocation beyond the
// frequency read that separation already makes.
func TestCWOwnSupportAllocations(t *testing.T) {
	measure := func(separation, own bool, original int) float64 {
		p, key, at, report, prior := cwOwnSupportDifferentialFixture(original, 14020)(t, separation, false, false)
		p.correctionCfg.CWOwnSupportEnabled = own
		ctx := &outputSpotContext{spot: report(""), cwDecayPrior: prior}
		req := &cwRetentionRequest{pipeline: p, context: ctx, immediate: true, admittedAt: at}
		return testing.AllocsPerRun(100, func() { _ = req.evaluate(key, "K1ABC", "K1ABD", at) })
	}
	separationOnly := measure(true, false, 9)
	for _, original := range []int{7, 9} {
		if own := measure(false, true, original); own > separationOnly {
			t.Fatalf("original=%d: own support %.1f allocations, separation alone %.1f", original, own, separationOnly)
		}
		if both := measure(true, true, original); both > separationOnly {
			t.Fatalf("original=%d: both %.1f allocations, separation alone %.1f", original, both, separationOnly)
		}
	}
	t.Logf("separation alone: %.1f allocations", separationOnly)
}

// TestCWOwnSupportFollowsBurst: when burst/WPM and own support both keep the
// original, burst/WPM is reported with its confidence and decay outcome.
func TestCWOwnSupportFollowsBurst(t *testing.T) {
	k2 := correctionflow.CWOwnSupportThresholds{K: 2} // The burst fixture's original has two other receivers.
	evaluate := func(burst bool) (string, correctionflow.CWDecayOutcome, *spot.Spot) {
		p, key, at, report, prior := cwDifferentialBurstFixture(t, false, burst, false)
		s := report("26 WPM").Clone()
		s.CWBurstFocal = report("26 WPM").CWBurstFocal
		s.Confidence = ""
		ctx := &outputSpotContext{spot: s, cwDecayPrior: prior}
		in := p.cwRetentionInput(ctx, key, at)
		in.Original, in.Winner, in.Immediate, in.AdmittedAt = "K1ABC", "K1ABD", true, at
		in.OwnSupportOverride = &k2
		reason, outcome := correctionflow.EvaluateCWRetention(in)
		return reason, outcome, s
	}
	if reason, _, s := evaluate(false); reason != correctionflow.CWOwnSupportRetained || s.Confidence != "" {
		t.Fatalf("control: own support alone gave %q confidence %q", reason, s.Confidence)
	}
	reason, outcome, s := evaluate(true)
	if reason != cwBurstRetained || outcome != correctionflow.CWDecayRetained || s.Confidence == "" {
		t.Fatalf("both: reason %q outcome %d confidence %q", reason, outcome, s.Confidence)
	}
}
