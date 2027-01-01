//go:build !qualification

package cluster

import (
	"strings"
	"testing"
	"time"

	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

const cwRetentionTCPBarrier = "K1BAR"

const (
	cwFrequencyRetained = correctionflow.CWFrequencySeparationRetained
	cwBurstRetained     = correctionflow.CWBurstWPMDecayRetained
)

// Exercise a genuine eligible ordinary rename through the real TCP output.
// The same two nonfocal receivers hear the original and winner 300 Hz apart.
func TestCWFrequencyRetentionDelivery(t *testing.T) {
	temporalDeliveryDirectory(t)
	newFixture := serialAmbiguityDelivery(t)
	for _, tc := range []struct {
		name    string
		enabled bool
		burst   bool
		release string
		family  bool
		want    string
	}{
		{"ordinary", false, false, "", false, "K1ABD"},
		{"immediate", true, false, "", true, "K1ABC"},
		{"temporal", true, false, "temporal", true, "K1ABC"},
		{"stabilizer", true, false, "stabilizer", true, "K1ABC"},
		{"stabilizer_rehold", true, false, "rehold", true, "K1ABC"},
		{"both_enabled", true, true, "", false, "K1ABC"},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			cfg := selectiveLiveConfig()
			cfg.CWFrequencySeparationEnabled = tc.enabled
			cfg.CWBurstWPMEnabled = tc.burst
			cfg.SelectiveRescueEnabled = false
			if tc.release == "temporal" {
				cfg.TemporalDecoder = temporalDeliveryConfig().TemporalDecoder
			}
			if tc.release == "rehold" {
				cfg.MinAdvantage = 3
				cfg.StabilizerEnabled = true
				cfg.StabilizerPDelayConfidencePercent, cfg.StabilizerPDelayMaxChecks = 99, 2
				cfg.StabilizerTimeoutAction = stabilizerTimeoutRelease
			}
			at := time.Now().UTC().Add(-3 * time.Second)
			r, driver, key := selectiveLiveResolver(t, cfg)
			for _, receiver := range []string{"N0BBB", "N0CCC"} {
				ambiguityDeliveryAdd(t, r, key, "K1ABC", receiver, 14020, at)
			}
			for _, receiver := range []string{"N0BBB", "N0CCC", "N0DDD", "N0EEE", "N0FFF"} {
				ambiguityDeliveryAdd(t, r, key, "K1ABD", receiver, 14020.3, at)
			}
			driver.Drain()
			driver.Sweep(at.Add(time.Millisecond))
			f := newFixture(t, r, cfg)
			if tc.family {
				seedCWRetentionFamilyOffer(t, f, key, 14020.3)
			}
			s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
			s.SourceType = spot.SourceRBN
			s.IsHuman = false
			s.RBNCQReceivedAt = at
			switch tc.release {
			case "stabilizer", "rehold":
				f.pipeline.handleStabilizerRelease(holdCWRetentionForStabilizer(t, f.pipeline, s, key))
				if tc.release == "rehold" {
					s = finishCWRetentionRehold(t, f, driver, key, at)
				}
			case "temporal":
				controller := newRuntimeTemporalController(cfg)
				f.pipeline.temporal = controller
				selection := f.pipeline.selectFamilyEvidenceAt(&outputSpotContext{stabilizerResolverKey: key, hasStabilizerResolverKey: true}, s, time.Now().UTC())
				temporalDeliveryObserve(t, controller, at, key, s, selection)
				release := temporalDeliveryDrainApply(t, controller, time.Now().UTC(), "K1ABD")
				f.pipeline.processSpot(s, &release)
			default:
				f.pipeline.processSpotBody(s, nil)
			}
			rows := f.ring.GetRecent(2)
			if len(rows) != 1 || rows[0].DXCallNorm != tc.want || s.DXCallNorm != tc.want {
				t.Fatalf("delivered %d rows, spot=%s, want %s", len(rows), s.DXCallNorm, tc.want)
			}
			if tc.enabled != (f.pipeline.tracker.CallCorrections() == 0) {
				t.Fatalf("correction count=%d", f.pipeline.tracker.CallCorrections())
			}
			reasons := f.pipeline.tracker.CorrectionDecisionReasons()
			if tc.enabled && reasons[cwFrequencyRetained] != 1 ||
				!tc.enabled && reasons[cwFrequencyRetained] != 0 || reasons[cwBurstRetained] != 0 {
				t.Fatalf("unexpected retention reasons: %v", reasons)
			}
			wireCall := tc.want
			if tc.release == "rehold" {
				wireCall = cwRetentionTCPBarrier
			}
			assertCWRetentionTCP(t, f, wireCall, tc.family)
		}) {
			return
		}
	}
}

func TestCWBurstWPMRetentionDelivery(t *testing.T) {
	temporalDeliveryDirectory(t)
	newFixture := serialAmbiguityDelivery(t)
	for _, tc := range []struct {
		name, incoming, want string
		frequency, burst     bool
		rescue               bool
		freshWinner          bool
		retained             uint64
	}{
		{"both_off", "26 WPM", "K1ABD", false, false, false, false, 0},
		{"frequency_only_cochannel", "26 WPM", "K1ABD", true, false, false, false, 0},
		{"burst_only", "26 WPM", "K1ABC", false, true, false, false, 1},
		{"both_on_cochannel", "26 WPM", "K1ABC", true, true, false, false, 1},
		{"agrees_with_older_replacement", "20 WPM", "K1ABD", false, true, false, false, 0},
		{"method_c_disables_burst", "26 WPM", "K1ABD", false, true, true, false, 0},
		{"decay_confirms_rename", "26 WPM", "K1ABD", false, true, false, true, 0},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			cfg := selectiveLiveConfig()
			cfg.CWFrequencySeparationEnabled = tc.frequency
			cfg.CWBurstWPMEnabled, cfg.SelectiveRescueEnabled = tc.burst, tc.rescue
			cfg.RecencySeconds = 300
			comparison := cwBurstComparisonEnabled(&cfg)
			r := spot.NewSignalResolver(spot.SignalResolverConfig{
				CWDecayComparison: comparison, QueueSize: 32, MaxActiveKeys: 4,
				MaxCandidatesPerKey: 4, MaxReportersPerCand: 8, HysteresisWindows: 1,
				InactiveTTL: 5 * time.Minute, EvalMinInterval: time.Nanosecond,
				SweepInterval: time.Nanosecond, MaxEditDistance: cfg.MaxEditDistance,
			})
			t.Cleanup(r.Stop)
			driver, err := spot.NewSignalResolverDriver(r)
			if err != nil {
				t.Fatal(err)
			}
			key := spot.NewResolverSignalKey(14020, "20m", "CW", cfg.FrequencyToleranceHz)
			at := time.Now().UTC().Add(-time.Second)
			var history *correctionflow.CWBurstHistory
			if comparison {
				history = correctionflow.NewCWBurstHistory()
			}
			report := func(call, receiver, speed string, age time.Duration) *spot.Spot {
				arrival := at.Add(-age)
				s := newDeliveryTestSpot(call, receiver, arrival)
				s.IsHuman, s.SourceType = false, spot.SourceRBN
				s.RBNCQReceivedAt, s.RBNCQRawKHz = arrival, 14020
				s.CWSpeeds = []string{speed}
				history.Observe(s)
				return s
			}
			for i, receiver := range []string{"N0BBB", "N0CCC", "N0DDD", "N0FFF", "N0GGG", "N0HHH", "N0III"} {
				call, speed, age := "K1ABD", "20 WPM", 240*time.Second
				if i >= 5 {
					call, speed, age = "K1ABC", "26 WPM", 2*time.Second
				}
				s := report(call, receiver, speed, age)
				evidence, ok := buildResolverEvidenceSnapshot(s, cfg, nil, s.RBNCQReceivedAt)
				if !ok || !r.Enqueue(evidence) {
					t.Fatal("independent receiver evidence was refused")
				}
			}
			if tc.freshWinner {
				// Refresh the resolver's winning evidence without changing the
				// arrival history. The real resolver sees reports from outside
				// the burst predictor cohort.
				for _, receiver := range []string{"N0BAD", "N0BAI", "N0BAJ"} {
					fresh := newDeliveryTestSpot("K1ABD", receiver, at.Add(-2*time.Second))
					fresh.IsHuman, fresh.SourceType = false, spot.SourceRBN
					fresh.RBNCQReceivedAt, fresh.RBNCQRawKHz = at.Add(-2*time.Second), 14020
					fresh.CWSpeeds = []string{"20 WPM"}
					history.Observe(fresh)
					if fresh.CWBurstFocal.Sequence != 0 {
						t.Fatal("fresh control receiver unexpectedly entered burst history")
					}
					evidence, ok := buildResolverEvidenceSnapshot(fresh, cfg, nil, fresh.RBNCQReceivedAt)
					if !ok || !r.Enqueue(evidence) {
						t.Fatal("fresh winner evidence was refused")
					}
				}
			}
			driver.Drain()
			driver.Sweep(at.Add(-time.Second))
			ordinary, ok := r.Lookup(key)
			if !ok || ordinary.Winner != "K1ABD" {
				t.Fatalf("ordinary majority missing: %+v", ordinary)
			}
			if tc.freshWinner {
				decayed, ok := r.LookupCWDecayEligible(key, at)
				if !ok || decayed.Winner != "K1ABD" || decayed.EvidenceLoss {
					t.Fatalf("expected decayed majority for replacement: %+v", decayed)
				}
			}
			f := newFixture(t, r, cfg)
			f.pipeline.cwBursts = history
			withRival := tc.name == "burst_only"
			if withRival {
				seedCWRetentionFamilyOffer(t, f, key, 14020)
			}
			s := report("K1ABC", "N0TTT", tc.incoming, 0)
			if tc.freshWinner && !history.Retain(s.CWBurstFocal, "K1ABD") {
				t.Fatal("expected burst and WPM to agree even with fresh decayed winner evidence")
			}
			f.pipeline.processSpotBody(s, nil)
			rows := f.ring.GetRecent(2)
			if len(rows) != 1 || rows[0].DXCallNorm != tc.want {
				t.Fatalf("delivered %d rows, spot=%s, want %s", len(rows), s.DXCallNorm, tc.want)
			}
			reasons := f.pipeline.tracker.CorrectionDecisionReasons()
			if reasons[cwBurstRetained] != tc.retained || reasons[cwFrequencyRetained] != 0 {
				t.Fatalf("unexpected retention reasons: %v", reasons)
			}
			assertCWRetentionTCP(t, f, tc.want, withRival)
		}) {
			return
		}
	}
}

func holdCWRetentionForStabilizer(t *testing.T, p *outputPipeline, s *spot.Spot, key spot.ResolverSignalKey) *telnetStabilizerEnvelope {
	t.Helper()
	p.telnetStabilizer = newTelnetSpotStabilizer(time.Nanosecond, 4)
	t.Cleanup(p.telnetStabilizer.Stop)
	if !p.telnetStabilizer.enqueueWithTemporalResult(s, 0, "", key, true, true, nil, captureOriginalPeerPublication(s), s.Confidence, stabilizerConfidenceUnknown) {
		t.Fatal("fixture failed to admit stabilizer spot")
	}
	p.telnetStabilizer.Start()
	return receiveStabilizerMatrixEnvelope(t, p.telnetStabilizer)
}

func finishCWRetentionRehold(t *testing.T, f ambiguityDeliveryFixture, driver *spot.SignalResolverDriver, key spot.ResolverSignalKey, at time.Time) *spot.Spot {
	t.Helper()
	p := f.pipeline
	if p.tracker.StabilizerHeld() != 1 || p.tracker.CorrectionDecisionReasons()[cwFrequencyRetained] != 1 || f.ring.GetCount() != 0 {
		t.Fatalf("first veto did not actually re-hold: held=%d ring=%d reasons=%v",
			p.tracker.StabilizerHeld(), f.ring.GetCount(), p.tracker.CorrectionDecisionReasons())
	}
	retry := receiveStabilizerMatrixEnvelope(t, p.telnetStabilizer)
	if retry.checksCompleted != 1 || retry.spot.DXCallNorm != "K1ABC" {
		t.Fatalf("unexpected stabilizer retry: %+v", retry)
	}
	// The third original report takes the winner below the rename advantage
	// threshold. The exact unchanged rival still leads in display percentage.
	ambiguityDeliveryAdd(t, p.signalResolver, key, "K1ABC", "N0DDD", 14020, at.Add(time.Second))
	driver.Drain()
	driver.Sweep(time.Now().UTC())
	ctx := outputSpotContext{stabilizerResolverKey: key, hasStabilizerResolverKey: true}
	if mask, recovered := p.familySuppressor.handoff(retry.spot, p.correctionCfg, time.Time{}, familyLanes{true, true, true}, "",
		func(now time.Time) correctionflow.ResolverPrimarySelection {
			return p.selectFamilyEvidenceAt(&ctx, retry.spot, now)
		}, func(familyLanes) bool { t.Error("old rival no longer blocks the retry"); return false }); mask.any() || recovered {
		t.Fatalf("retry precondition lacks the original blocker: %+v", mask)
	}
	p.handleStabilizerRelease(retry)
	if p.tracker.CorrectionDecisionReasons()[resolverGateDecisionReason("advantage")] != 1 {
		t.Fatalf("retry did not reject the rename at the advantage gate: %v", p.tracker.CorrectionDecisionReasons())
	}
	return retry.spot
}

func seedCWRetentionFamilyOffer(t *testing.T, f ambiguityDeliveryFixture, key spot.ResolverSignalKey, frequency float64) {
	t.Helper()
	p := f.pipeline
	p.correctionCfg.FamilyPolicy.TelnetSuppression.EditNeighborEnabled = true
	p.familySuppressor = newTelnetFamilySuppressor(time.Minute, 8, spot.CorrectionFamilyPolicy{}, p.correctionCfg.FrequencyToleranceHz)
	rival := spot.NewSpot("K1ABD", "N0BBB", frequency, "CW").SealForAsync()
	all := familyLanes{true, true, true}
	if got, recovered := p.familySuppressor.handoff(rival, p.correctionCfg, time.Time{}, all, "", nil, func(lanes familyLanes) bool {
		return p.telnet.TryBroadcastSpotOwned(rival, lanes.fast, lanes.med, lanes.slow)
	}); got != all || recovered || p.familySuppressor.totalEntries != 1 {
		t.Fatal("fixture did not record an admitted earlier rival on all lanes")
	}
	if line := correctionEvidenceReadDX(t, f.normalConn, f.normalReader); len(line) < 39 || strings.TrimSpace(line[27:39]) != "K1ABD" {
		t.Fatalf("ordinary TCP did not receive seed rival: %q", line)
	}
	selection := correctionflow.SelectResolverPrimarySnapshotForCallAt(p.signalResolver, key, p.correctionCfg, "K1ABC", time.Now().UTC())
	base, baseOK := familyPercent(selection.Snapshot, "K1ABC")
	strong, strongOK := familyPercent(selection.Snapshot, "K1ABD")
	if !selection.SnapshotOK || selection.NeighborhoodSplit || selection.Snapshot.EvidenceLoss || !baseOK || !strongOK || strong <= base ||
		(selection.Snapshot.State != spot.ResolverStateConfident && selection.Snapshot.State != spot.ResolverStateProbable) {
		t.Fatalf("fixture does not establish stronger fresh family evidence: %d/%d (%+v)", base, strong, selection)
	}
}

func assertCWRetentionTCP(t *testing.T, f ambiguityDeliveryFixture, want string, withRival bool) {
	t.Helper()
	if withRival {
		tail := spot.NewSpot(cwRetentionTCPBarrier, "N0BBB", 14080, "CW").SealForAsync()
		if !f.pipeline.telnet.TryBroadcastSpotOwned(tail, true, true, true) {
			t.Fatal("broadcast queue refused the TCP barrier")
		}
		if q, c, w := f.pipeline.telnet.BroadcastMetricSnapshot(); q != 0 || c != 0 || w != 0 {
			t.Fatalf("unexpected drop before TCP barrier: %d/%d/%d", q, c, w)
		}
	}
	if line := correctionEvidenceReadDX(t, f.normalConn, f.normalReader); len(line) < 39 || strings.TrimSpace(line[27:39]) != want {
		t.Fatalf("ordinary TCP got %q, want %s", line, want)
	}
	var recovered uint64
	if withRival && want != cwRetentionTCPBarrier {
		recovered = 1
		if line := correctionEvidenceReadDX(t, f.normalConn, f.normalReader); len(line) < 39 || strings.TrimSpace(line[27:39]) != cwRetentionTCPBarrier {
			t.Fatalf("ordinary TCP did not receive the trailing barrier: %q", line)
		}
	}
	if withRival {
		if q, c, w := f.pipeline.telnet.BroadcastMetricSnapshot(); q != 0 || c != 0 || w != 0 {
			t.Fatalf("unexpected drop through TCP barrier: %d/%d/%d", q, c, w)
		}
	}
	if got := f.pipeline.tracker.CWRetentionRecoveredOffers(); got != recovered {
		t.Fatalf("recovered offers = %d, want %d", got, recovered)
	}
}
