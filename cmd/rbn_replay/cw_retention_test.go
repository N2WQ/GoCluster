// File role: Checks ordinary replay's wiring of the live CW retention
// safeguards and the replay-only own-support experiment guards.
package main

import (
	"math"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/correctionflow"
	rbnfeed "dxcluster/rbn"
	"dxcluster/spot"
)

func TestRBNHistoryCSVParsesSpeedColumn(t *testing.T) {
	parser := newTestRBNHistoryCSV(t, strings.Join([]string{
		"callsign,freq,band,dx,db,date,speed,mode,tx_mode",
		"K1ABC,3547.0,80m,OZ4ADX,5,2026-04-26 03:18:00,28,CQ,CW",
		"K1ABC,3547.0,80m,OZ4ADX,5,2026-04-26 03:18:01,,CQ,CW",
		"K1ABC,3547.0,80m,OZ4ADX,5,2026-04-26 03:18:02,2x,CQ,CW",
		"K1ABC,3547.0,80m,OZ4ADX,5,2026-04-26 03:18:03,-5,CQ,CW",
		"K1ABC,3547.0,80m,OZ4ADX,5,2026-04-26 03:18:04,99999,CQ,CW",
	}, "\n"))
	for i, want := range []int{28, 0, 0, 0, 0} {
		row, ok, err := parser.Read()
		if err != nil || !ok {
			t.Fatalf("row %d: ok=%v err=%v", i, ok, err)
		}
		if row.SpeedWPM != want {
			t.Fatalf("row %d speed=%d want %d", i, row.SpeedWPM, want)
		}
	}
	noSpeed := newTestRBNHistoryCSV(t, "callsign,freq,band,dx,db,date,mode,tx_mode\nK1ABC,3547.0,80m,OZ4ADX,5,2026-04-26 03:18:00,CQ,CW")
	if row, ok, err := noSpeed.Read(); err != nil || !ok || row.SpeedWPM != 0 {
		t.Fatalf("archive without speed column: row=%+v ok=%v err=%v", row, ok, err)
	}
}

func TestNewReplaySpotMarksOnlyCQCWRowsAsSkimmerReports(t *testing.T) {
	at := time.Date(2026, 9, 26, 12, 0, 5, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		class  rbnfeed.SpotClass
		mode   string
		speed  int
		marked bool
		speeds []string
	}{
		{"cq_cw", rbnfeed.SpotClassCQ, "CW", 26, true, []string{"26 WPM"}},
		{"cq_cw_no_speed", rbnfeed.SpotClassCQ, "CW", 0, true, nil},
		{"cq_cw_speed_too_high", rbnfeed.SpotClassCQ, "CW", 201, true, nil},
		{"cq_cw_speed_200", rbnfeed.SpotClassCQ, "CW", 200, true, []string{"200 WPM"}},
		{"cq_rtty", rbnfeed.SpotClassCQ, "RTTY", 45, false, nil},
		{"dx_cw", rbnfeed.SpotClassDX, "CW", 26, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newReplaySpot(rbnHistoryRow{Time: at, FreqKHz: 14025.1, DXCall: "K1ABC", Spotter: "N0AAA",
				Mode: tc.mode, SpotClass: tc.class, SpeedWPM: tc.speed})
			if tc.marked {
				if s.IsHuman || !s.RBNCQReceivedAt.Equal(at) || s.RBNCQRawKHz != 14025.1 || !equalStrings(s.CWSpeeds, tc.speeds) {
					t.Fatalf("CQ CW fields: human=%v at=%v raw=%v speeds=%v", s.IsHuman, s.RBNCQReceivedAt, s.RBNCQRawKHz, s.CWSpeeds)
				}
				return
			}
			if !s.IsHuman || !s.RBNCQReceivedAt.IsZero() || s.RBNCQRawKHz != 0 || s.CWSpeeds != nil {
				t.Fatalf("non-CQ-CW row was marked: %+v", s)
			}
		})
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestReplayCWExperimentValidation(t *testing.T) {
	for _, tc := range []struct {
		exp  replayCWExperiment
		want string
	}{
		{replayCWExperiment{}, ""},
		{replayCWExperiment{OwnSupportK: 8}, ""},
		{replayCWExperiment{OwnSupportGapHz: 150, OwnSupportGapK: 3}, ""},
		{replayCWExperiment{OwnSupportK: -1}, "negative"},
		{replayCWExperiment{OwnSupportGapHz: 150}, "together"},
		{replayCWExperiment{OwnSupportGapK: 3}, "together"},
		{replayCWExperiment{OwnSupportGapHz: math.Inf(1), OwnSupportGapK: 3}, "finite"},
		{replayCWExperiment{OwnSupportGapHz: math.NaN()}, "finite"},
	} {
		err := tc.exp.validate()
		if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Fatalf("%+v: err=%v want %q", tc.exp, err, tc.want)
		}
	}
}

func TestSetupCWRetentionFollowsConfigAndRefusesStudyExperiments(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		cc                   config.CallCorrectionConfig
		study                bool
		exp                  replayCWExperiment
		wantErr              string
		wantEnabled, wantHis bool
	}{
		{"keys_false", config.CallCorrectionConfig{Enabled: true}, false, replayCWExperiment{}, "", false, false},
		{"separation_only", config.CallCorrectionConfig{Enabled: true, CWFrequencySeparationEnabled: true}, false, replayCWExperiment{}, "", true, false},
		{"burst", config.CallCorrectionConfig{Enabled: true, CWBurstWPMEnabled: true}, false, replayCWExperiment{}, "", true, true},
		{"burst_with_rescue", config.CallCorrectionConfig{Enabled: true, CWBurstWPMEnabled: true, SelectiveRescueEnabled: true}, false, replayCWExperiment{}, "", true, false},
		{"correction_off", config.CallCorrectionConfig{CWFrequencySeparationEnabled: true, CWBurstWPMEnabled: true}, false, replayCWExperiment{}, "", false, false},
		{"study_ignores_live_keys", config.CallCorrectionConfig{Enabled: true, CWFrequencySeparationEnabled: true, CWBurstWPMEnabled: true}, true, replayCWExperiment{}, "", false, false},
		{"study_refuses_experiment", config.CallCorrectionConfig{Enabled: true}, true, replayCWExperiment{OwnSupportK: 8}, "ordinary replay", false, false},
		{"experiment_needs_correction", config.CallCorrectionConfig{}, false, replayCWExperiment{OwnSupportK: 8}, "ordinary replay", false, false},
		{"all_families_needs_burst", config.CallCorrectionConfig{Enabled: true}, false, replayCWExperiment{BurstAllFamilies: true}, "cw_burst_wpm_enabled", false, false},
		{"own_support_alone", config.CallCorrectionConfig{Enabled: true}, false, replayCWExperiment{OwnSupportK: 8}, "", true, false},
		{"shipped_keys_with_guard", config.CallCorrectionConfig{Enabled: true, CWFrequencySeparationEnabled: true, CWBurstWPMEnabled: true}, false, replayCWExperiment{OwnSupportK: 8, BurstAllFamilies: true}, "", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &replayRunner{cfg: &config.Config{CallCorrection: tc.cc}, request: replayRequest{study: tc.study, cwExperiment: tc.exp}}
			err := r.setupCWRetention()
			if (tc.wantErr == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err=%v want %q", err, tc.wantErr)
			}
			if r.cwRetention.enabled != tc.wantEnabled || (r.cwRetention.bursts != nil) != tc.wantHis || r.cwDecayComparison() != tc.wantHis {
				t.Fatalf("enabled=%v history=%v", r.cwRetention.enabled, r.cwRetention.bursts != nil)
			}
			key := spot.NewResolverSignalKey(14020, "20m", "CW", 500)
			if hook := r.cwRetentionHook(spot.NewSpotNormalized("K1ABC", "N0AAA", 14020, "CW"), key, time.Now(), replayRetentionImmediate); (hook != nil) != tc.wantEnabled {
				t.Fatalf("hook present=%v want %v", hook != nil, tc.wantEnabled)
			}
			if (r.cwRetentionManifest() != nil) != tc.wantEnabled {
				t.Fatalf("manifest present=%v want %v", r.cwRetentionManifest() != nil, tc.wantEnabled)
			}
			// The seed check uses the configuration-derived signature, before
			// runtime state exists; it must equal what this run's manifest records.
			before := (&replayRunner{cfg: r.cfg, request: r.request}).cwRetentionSignature()
			if err == nil && before != r.cwRetentionManifest().signature() {
				t.Fatalf("seed signature %+v differs from manifest %+v", before, r.cwRetentionManifest().signature())
			}
		})
	}
}

// The three decision sites must hand live's caller facts to the shared code.
func TestCWRetentionInputSiteFacts(t *testing.T) {
	cc := config.CallCorrectionConfig{Enabled: true, CWBurstWPMEnabled: true, StabilizerEnabled: true}
	r := &replayRunner{cfg: &config.Config{CallCorrection: cc}, recentBandStore: spot.NewRecentBandStore(time.Minute)}
	if err := r.setupCWRetention(); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 9, 26, 12, 0, 5, 0, time.UTC)
	s := spot.NewSpotNormalized("K1ABD", "N0AAA", 14020, "CW")
	other := spot.NewSpotNormalized("K1ABD", "N0BBB", 14020, "CW")
	key := spot.NewResolverSignalKey(14020, "20m", "CW", 500)
	r.cwRetention.prior, r.cwRetention.priorSpot = spot.CWDecayPrior{}, s
	for _, tc := range []struct {
		site                                replayRetentionSite
		spot                                *spot.Spot
		immediate, temporalResult, overflow bool
	}{
		{replayRetentionImmediate, s, true, false, false},
		{replayRetentionOverflow, s, true, true, true},
		{replayRetentionTemporalRelease, s, false, true, true},
		{replayRetentionImmediate, other, true, false, false},
	} {
		in, _ := r.cwRetentionInput(tc.spot, key, now, tc.site, "K1ABC")
		if in.Immediate != tc.immediate || in.TemporalResultPresent != tc.temporalResult || in.OverflowRelease != tc.overflow {
			t.Fatalf("site %d facts: %+v", tc.site, in)
		}
		if want := now.Add(time.Millisecond); !in.At.Equal(want) || !in.AdmittedAt.Equal(want) {
			t.Fatalf("site %d clock at=%v admitted=%v want %v", tc.site, in.At, in.AdmittedAt, want)
		}
		if !in.StabilizerVOnly || in.StabilizerHeld || in.Original != "K1ABD" || in.Winner != "K1ABC" || in.Bursts == nil || in.SetConfidence == nil {
			t.Fatalf("site %d input: %+v", tc.site, in)
		}
	}
	r.recentBandStore = nil
	if in, _ := r.cwRetentionInput(s, key, now, replayRetentionImmediate, "K1ABC"); in.StabilizerVOnly {
		t.Fatal("V-only rule without a recent-band store")
	}
}

// ownSupportFixture adds N0EEE for the original and N0FFF/N0GGG/N0HHH for the
// winner to the fresh runner's evidence (winner K1ABC from N0AAA/N0BBB/N0CCC,
// original K1ABD from N0DDD): six winner receivers at 14020.0 and two original
// receivers at 14020.2.
func ownSupportFixture(t *testing.T, exp replayCWExperiment) (*replayRunner, spot.ResolverSignalKey, time.Time) {
	t.Helper()
	at := time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)
	cfg := replayTemporalFreshConfig()
	cfg.TemporalDecoder.Enabled = false
	r, key := replayTemporalFreshRunner(t, cfg, at, 2*time.Minute)
	for _, ev := range []struct{ call, receiver string }{{"K1ABD", "N0EEE"}, {"K1ABC", "N0FFF"}, {"K1ABC", "N0GGG"}, {"K1ABC", "N0HHH"}} {
		if !r.resolver.Enqueue(spot.ResolverEvidence{ObservedAt: at, Key: key, DXCall: ev.call, Spotter: ev.receiver,
			FrequencyKHz: map[string]float64{"K1ABC": 14020, "K1ABD": 14020.2}[ev.call], RecencyWindow: 2 * time.Minute}) {
			t.Fatal("fixture receiver was not admitted")
		}
	}
	if r.driver.Drain() != 4 {
		t.Fatal("fixture receivers were not drained")
	}
	r.driver.Sweep(at.Add(3 * time.Nanosecond))
	r.request.cwExperiment = exp
	if err := r.setupCWRetention(); err != nil {
		t.Fatal(err)
	}
	return r, key, at.Add(time.Second)
}

func ownSupportDecision(r *replayRunner, key spot.ResolverSignalKey, at time.Time, focal string, skimmer bool) (*spot.Spot, replayResolverApplyOutcome) {
	s := spot.NewSpotNormalized("K1ABD", focal, 14020.2, "CW")
	s.Time = at
	if skimmer {
		s.SourceType, s.IsHuman, s.RBNCQReceivedAt, s.RBNCQRawKHz = spot.SourceRBN, false, at, 14020.2
	}
	out := maybeApplyResolverCorrectionReplayDiagnosticCore(s, r.resolver, spot.ResolverEvidence{Key: key}, true, r.cfg.CallCorrection,
		r.ctyDB, r.tracker, nil, nil, at, nil, nil, r.cwRetentionHook(s, key, at, replayRetentionImmediate))
	return s, out
}

func TestOwnSupportGuardKeepsOriginal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		exp    replayCWExperiment
		focal  string
		reason string
		human  bool
	}{
		{"k2_two_other_receivers", replayCWExperiment{OwnSupportK: 2}, "N0ZZZ", replayOwnSupportRetained, false},
		{"k3_positive_control", replayCWExperiment{OwnSupportK: 3}, "N0ZZZ", "", false},
		{"focal_receiver_excluded", replayCWExperiment{OwnSupportK: 2}, "N0DDD", "", false},
		{"gap_200hz_retains", replayCWExperiment{OwnSupportGapHz: 150, OwnSupportGapK: 2}, "N0ZZZ", replayOwnSupportGapRetained, false},
		{"gap_too_small", replayCWExperiment{OwnSupportGapHz: 250, OwnSupportGapK: 2}, "N0ZZZ", "", false},
		{"gap_too_few_frequencies", replayCWExperiment{OwnSupportGapHz: 150, OwnSupportGapK: 3}, "N0ZZZ", "", false},
		{"either_guard", replayCWExperiment{OwnSupportK: 5, OwnSupportGapHz: 150, OwnSupportGapK: 2}, "N0ZZZ", replayOwnSupportGapRetained, false},
		{"not_a_skimmer_report", replayCWExperiment{OwnSupportK: 2}, "N0ZZZ", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, at := ownSupportFixture(t, tc.exp)
			s, out := ownSupportDecision(r, key, at, tc.focal, !tc.human)
			if tc.reason == "" {
				if !out.Applied || s.DXCallNorm != "K1ABC" || out.retainReason != "" {
					t.Fatalf("positive control did not correct: %+v", out)
				}
				return
			}
			if out.Applied || out.Suppress || out.replacementRejected || out.retainReason != tc.reason || s.DXCallNorm != "K1ABD" {
				t.Fatalf("retention outcome=%+v call=%s", out, s.DXCallNorm)
			}
			if r.cwRetention.reasons[tc.reason] != 1 {
				t.Fatalf("reason counter=%v", r.cwRetention.reasons)
			}
		})
	}
}

func TestOwnSupportAbstainsOnEvidenceLoss(t *testing.T) {
	sources := [5]correctionflow.FrequencySource{2: {Present: true, Snapshot: spot.ResolverSnapshot{EvidenceLoss: true}}}
	if got := ownSupportFromSources(sources, "N0ZZZ", "K1ABD", "K1ABC"); !got.lost {
		t.Fatalf("evidence loss not reported: %+v", got)
	}
}

func TestMedianKHz(t *testing.T) {
	for _, tc := range []struct {
		in   []float64
		want float64
	}{
		{[]float64{3}, 3},
		{[]float64{5, 1, 3}, 3},
		{[]float64{4, 1, 3, 2}, 2.5},
	} {
		if got := medianKHz(tc.in); got != tc.want {
			t.Fatalf("median %v=%v want %v", tc.in, got, tc.want)
		}
	}
}

func TestCustomSCPSeedRejectsDifferentCWRetention(t *testing.T) {
	day := time.Date(2026, 5, 31, 0, 0, 0, 0, time.UTC)
	current := replayCWRetentionSignature{FrequencySeparation: true, BurstWPM: true, Experiment: replayCWExperiment{OwnSupportK: 8}}
	for _, tc := range []struct {
		name   string
		source *replayCWRetentionManifest
		ok     bool
	}{
		{"same", &replayCWRetentionManifest{FrequencySeparation: true, BurstWPM: true, Experiment: replayCWExperiment{OwnSupportK: 8}}, true},
		{"other_k", &replayCWRetentionManifest{FrequencySeparation: true, BurstWPM: true, Experiment: replayCWExperiment{OwnSupportK: 5}}, false},
		{"burst_off", &replayCWRetentionManifest{FrequencySeparation: true, Experiment: replayCWExperiment{OwnSupportK: 8}}, false},
		{"absent", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			m := validSeedManifest(day)
			m.CWRetention = tc.source
			writeSeedManifest(t, dir, m)
			err := validateCustomSCPSeedSource(dir, day, seedTestHashes(), current)
			if tc.ok != (err == nil) {
				t.Fatalf("err=%v want ok=%v", err, tc.ok)
			}
		})
	}
	dir := t.TempDir()
	writeSeedManifest(t, dir, validSeedManifest(day))
	if err := validateCustomSCPSeedSource(dir, day, seedTestHashes(), replayCWRetentionSignature{}); err != nil {
		t.Fatalf("both runs without retention: %v", err)
	}
}

// B8: a retained call is terminal; the replay method may not rescue it.
func TestRetainedCallSkipsMethodRescue(t *testing.T) {
	r, key := methodApplyOwner(t, "K1ABC", "K1ABD")
	s := replayTemporalFreshSpot("K1ABD", methodApplyAt)
	retained := replayResolverApplyOutcome{retainReason: correctionflow.CWBurstWPMDecayRetained}
	out := r.applyMethodRescue(s, methodApplyEvidence(key), true, methodApplyAt, retained, "K1ABC", nil)
	if out.Applied || out.retainReason != retained.retainReason || s.DXCallNorm != "K1ABD" {
		t.Fatalf("retained outcome changed: %+v call=%s", out, s.DXCallNorm)
	}
	if receipts := methodApplyReceipts(t, r); len(receipts) != 0 {
		t.Fatalf("method assessed a retained call: %+v", receipts)
	}
	// Control: the same call without a retention reaches the method.
	r.applyMethodRescue(s, methodApplyEvidence(key), true, methodApplyAt, replayResolverApplyOutcome{}, "K1ABC", nil)
	if receipts := methodApplyReceipts(t, r); len(receipts) != 1 {
		t.Fatalf("control did not reach the method: %d receipts", len(receipts))
	}
}

// V3: a receiver heard in two read buckets counts once, at its latest known
// frequency. (The resolver drops reports without a frequency, so an unknown
// frequency reaches the guard only as a resolver frequency conflict.)
func TestOwnSupportCountsDistinctReceiversAcrossBuckets(t *testing.T) {
	at := time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)
	cfg := replayTemporalFreshConfig()
	cfg.TemporalDecoder.Enabled = false
	cfg.ResolverNeighborhoodEnabled, cfg.ResolverNeighborhoodBucketRadius = true, 1
	r, key := replayTemporalFreshRunner(t, cfg, at, 2*time.Minute)
	neighbor := key
	neighbor.Bucket++
	for _, ev := range []struct {
		key      spot.ResolverSignalKey
		receiver string
		khz      float64
		age      time.Duration
	}{
		{key, "N0EEE", 14020.2, time.Second},
		{neighbor, "N0EEE", 14020.7, 2 * time.Second}, // same receiver, later, in the neighbor
	} {
		if !r.resolver.Enqueue(spot.ResolverEvidence{ObservedAt: at.Add(ev.age), Key: ev.key, DXCall: "K1ABD",
			Spotter: ev.receiver, FrequencyKHz: ev.khz, RecencyWindow: 2 * time.Minute}) {
			t.Fatal("fixture receiver was not admitted")
		}
	}
	if r.driver.Drain() != 2 {
		t.Fatal("fixture receivers were not drained")
	}
	r.driver.Sweep(at.Add(2*time.Second + time.Nanosecond))
	sources := correctionflow.ReadFrequencySources(r.resolver, key, cfg, at.Add(3*time.Second))
	if !sources[3].Present {
		t.Fatal("neighbor bucket was not read")
	}
	got := ownSupportFromSources(sources, "N0ZZZ", "K1ABD", "K1ABC")
	// N0DDD (fixture) and N0EEE once, at its later neighbor frequency.
	if got.lost || got.original != 2 || len(got.winnerKHz) != 3 || medianKHz(got.originalKHz) != (14020.2+14020.7)/2 {
		t.Fatalf("support=%+v", got)
	}
	if focal := ownSupportFromSources(sources, "N0EEE", "K1ABD", "K1ABC"); focal.original != 1 {
		t.Fatalf("focal receiver counted across buckets: %+v", focal)
	}
}
